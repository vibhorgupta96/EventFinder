from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
import pytest
from eventfinder.models import DigestDelivery, DigestRun, Event, EventChange
from eventfinder.policy import assess_candidate
from eventfinder.repository import upsert_candidate
from eventfinder.telegram import (
    DigestService,
    TelegramHTTPClient,
    _digest_chunks,
    _format_event,
    _urgency,
    split_message,
)
from sqlmodel import select

BASE = datetime(2026, 9, 23, 3, tzinfo=UTC)


@pytest.fixture
def candidate(candidate):
    candidate.starts_at = BASE + timedelta(days=8)
    candidate.evidence.observed_at = BASE
    return candidate


class Sender:
    def __init__(self, fail_once: bool = False):
        self.bodies: list[str] = []
        self.fail_once = fail_once

    async def send(self, body: str) -> str:
        if self.fail_once:
            self.fail_once = False
            raise RuntimeError("temporary Telegram failure")
        self.bodies.append(body)
        return str(len(self.bodies))


@pytest.mark.asyncio
async def test_digest_is_silent_when_no_changes(session):
    service = DigestService(lambda: session, Sender())
    assert (await service.send_daily_digest())["status"] == "silent"


def _seed_format_changes(session, current_format: str, changes: list[tuple[str, str, str]]):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/format-flip",
        normalized_key="format-flip",
        price_text="Free admission",
        title="Bengaluru Systems Meetup",
        starts_at=BASE + timedelta(days=8),
        venue="Bengaluru Innovation Center",
        format=current_format,
    )
    session.add(event)
    session.flush()
    rows = [
        EventChange(
            event_id=event.id,
            change_type=kind,
            old_value=old_value,
            new_value=new_value,
            observed_at=datetime(2026, 9, 27, index, tzinfo=UTC),
        )
        for index, (kind, old_value, new_value) in enumerate(changes)
    ]
    session.add_all(rows)
    session.commit()
    return rows


def _seed_registration_changes(session, current_state: str, changes: list[tuple[str, str]]):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/registration-flip",
        normalized_key="registration-flip",
        price_text="Free admission",
        title="Bengaluru Systems Meetup",
        starts_at=BASE + timedelta(days=8),
        registration_state=current_state,
    )
    session.add(event)
    session.flush()
    rows = [
        EventChange(
            event_id=event.id,
            change_type="registration_state",
            old_value=old_value,
            new_value=new_value,
            observed_at=datetime(2026, 9, 27, index, tzinfo=UTC),
        )
        for index, (old_value, new_value) in enumerate(changes)
    ]
    session.add_all(rows)
    session.commit()
    return rows


def _seed_schedule_changes(session, starts_at, ends_at, changes):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/schedule-flip",
        normalized_key="schedule-flip",
        price_text="Free admission",
        title="Bengaluru Systems Meetup",
        starts_at=starts_at,
        ends_at=ends_at,
        venue="Bengaluru Innovation Center",
    )
    session.add(event)
    session.flush()
    rows = [
        EventChange(
            event_id=event.id,
            change_type="schedule",
            old_value=old,
            new_value=new,
            observed_at=datetime(2026, 9, 27, index, tzinfo=UTC),
        )
        for index, (old, new) in enumerate(changes)
    ]
    session.add_all(rows)
    session.commit()
    return event, rows


def _seed_registration_url_changes(session, current_url, changes):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/registration-link",
        normalized_key="registration-link",
        price_text="Free admission",
        title="Bengaluru Systems Meetup",
        starts_at=BASE + timedelta(days=8),
        registration_url=current_url,
    )
    session.add(event)
    session.flush()
    rows = [
        EventChange(
            event_id=event.id,
            change_type="registration_url",
            old_value=old,
            new_value=new,
            observed_at=datetime(2026, 9, 27, index, tzinfo=UTC),
        )
        for index, (old, new) in enumerate(changes)
    ]
    session.add_all(rows)
    session.commit()
    return rows


@pytest.mark.asyncio
async def test_pending_meetup_tracking_url_backlog_is_silent_and_cleared(session):
    base = "https://www.meetup.com/python-bengaluru/events/310000001/"
    first = base + "?recId=first"
    second = base + "?recSource=search&searchId=second"
    third = base + "?eventOrigin=home_page"
    rows = _seed_registration_url_changes(
        session, third, [(first, second), (second, third), (third, first), (first, third)]
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "silent"
    assert sender.bodies == []
    assert all(row.digested_at is not None for row in rows)
    assert (await service.send_daily_digest(now=datetime(2026, 9, 29, 3, tzinfo=UTC)))["status"] == "silent"


@pytest.mark.asyncio
async def test_pending_tracking_change_keeps_first_and_functional_registration_links(session):
    base = "https://www.meetup.com/python-bengaluru/events/310000001/"
    first = base + "?recId=first"
    tracked = base + "?recSource=search"
    functional = base + "?recSource=search&ticket=vip"
    rows = _seed_registration_url_changes(
        session, functional, [(None, first), (first, tracked), (tracked, functional)]
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "sent"
    assert session.exec(select(DigestRun)).one().event_change_ids == [rows[0].id, rows[2].id]
    assert "Updated: registration url" in sender.bodies[0]
    assert all(row.digested_at is not None for row in rows)


@pytest.mark.asyncio
async def test_reverted_schedule_chain_is_silent_and_cleared(session):
    start = BASE + timedelta(days=8)
    alternate = start + timedelta(hours=1)
    _, rows = _seed_schedule_changes(
        session,
        start,
        None,
        [
            (start.isoformat(), alternate.isoformat()),
            (alternate.isoformat(), start.isoformat()),
            (start.isoformat(), alternate.isoformat()),
            (alternate.isoformat(), start.isoformat()),
        ],
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "silent"
    assert sender.bodies == []
    assert all(row.digested_at is not None for row in rows)
    assert (await service.send_daily_digest(now=datetime(2026, 9, 29, 3, tzinfo=UTC)))["status"] == "silent"


@pytest.mark.asyncio
async def test_reverted_start_does_not_hide_lasting_end_change(session):
    start = BASE + timedelta(days=8)
    alternate = start + timedelta(hours=1)
    old_end = start + timedelta(hours=3)
    new_end = old_end + timedelta(hours=1)
    _, rows = _seed_schedule_changes(
        session,
        start,
        new_end,
        [
            (start.isoformat(), alternate.isoformat()),
            (alternate.isoformat(), start.isoformat()),
            (old_end.isoformat(), new_end.isoformat()),
        ],
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    result = await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC))
    assert result["status"] == "sent"
    assert "Updated: schedule" in sender.bodies[0]
    run = session.exec(select(DigestRun)).one()
    assert run.event_change_ids == [rows[2].id]
    assert all(row.digested_at is not None for row in rows)


@pytest.mark.asyncio
async def test_crossing_start_end_values_are_not_mistaken_for_reversion(session):
    old_start = BASE + timedelta(days=8)
    old_end = old_start + timedelta(hours=1)
    _, rows = _seed_schedule_changes(
        session,
        old_start,
        old_end,
        [
            (old_end.isoformat(), old_start.isoformat()),
            (old_start.isoformat(), old_end.isoformat()),
        ],
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "sent"
    assert session.exec(select(DigestRun)).one().event_change_ids == [row.id for row in rows]
    assert "Updated: schedule" in sender.bodies[0]


@pytest.mark.asyncio
async def test_unfinished_schedule_delivery_keeps_saved_body_after_reversion(session):
    old_start = BASE + timedelta(days=8)
    new_start = old_start + timedelta(hours=1)
    event, rows = _seed_schedule_changes(
        session, new_start, None, [(old_start.isoformat(), new_start.isoformat())]
    )
    sender = Sender(fail_once=True)
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "partial"
    run = session.exec(select(DigestRun)).one()
    saved_body = session.exec(select(DigestDelivery)).one().body
    event.starts_at = old_start
    session.add(event)
    session.add(EventChange(
        event_id=event.id,
        change_type="schedule",
        old_value=new_start.isoformat(),
        new_value=old_start.isoformat(),
    ))
    session.commit()

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, 3, tzinfo=UTC)))["status"] == "sent"
    assert sender.bodies == [saved_body]
    assert "Updated: schedule" in saved_body
    assert run.event_change_ids == [rows[0].id]


@pytest.mark.asyncio
async def test_reverted_format_only_digest_is_silent_and_clears_pending_changes(session):
    rows = _seed_format_changes(
        session,
        "in_person",
        [("format", "in_person", "online"), ("format", "online", "in_person")],
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "silent"
    assert sender.bodies == []
    assert all(row.digested_at is not None for row in rows)
    assert (await service.send_daily_digest(now=datetime(2026, 9, 29, 3, tzinfo=UTC)))["status"] == "silent"


@pytest.mark.asyncio
async def test_reverted_format_does_not_hide_real_change(session):
    rows = _seed_format_changes(
        session,
        "in_person",
        [
            ("format", "in_person", "online"),
            ("format", "online", "in_person"),
            ("schedule", "2026-10-10T04:30:00+00:00", "2026-10-11T04:30:00+00:00"),
        ],
    )
    sender = Sender()
    service = DigestService(lambda: session, sender)

    result = await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC))
    assert result["status"] == "sent"
    assert len(sender.bodies) == 1
    assert "Updated: schedule" in sender.bodies[0]
    assert "Updated: format" not in sender.bodies[0]
    run = session.exec(select(DigestRun)).one()
    assert run.event_change_ids == [rows[2].id]
    assert all(row.digested_at is not None for row in rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("starting, middle", [("waitlist", "open"), ("open", "sold_out")])
async def test_reverted_registration_state_only_digest_is_silent(session, starting, middle):
    rows = _seed_registration_changes(session, starting, [(starting, middle), (middle, starting)])
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "silent"
    assert sender.bodies == []
    assert all(row.digested_at is not None for row in rows)


@pytest.mark.asyncio
async def test_reverted_registration_chain_keeps_unrelated_update(session):
    rows = _seed_registration_changes(
        session,
        "waitlist",
        [("waitlist", "open"), ("open", "waitlist")],
    )
    session.add(EventChange(
        event_id=rows[0].event_id,
        change_type="schedule",
        old_value="2026-10-10T10:00:00+00:00",
        new_value="2026-10-11T10:00:00+00:00",
        observed_at=datetime(2026, 9, 27, 3, tzinfo=UTC),
    ))
    session.commit()
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "sent"
    assert "Updated: schedule" in sender.bodies[0]
    assert "Updated: registration state" not in sender.bodies[0]
    assert all(row.digested_at is not None for row in rows)


@pytest.mark.asyncio
async def test_lasting_registration_reopen_is_sent(session):
    rows = _seed_registration_changes(session, "open", [("waitlist", "open")])
    sender = Sender()
    service = DigestService(lambda: session, sender)

    assert (await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC)))["status"] == "sent"
    assert "Updated: registration state" in sender.bodies[0]
    assert rows[0].digested_at is not None


@pytest.mark.asyncio
async def test_real_format_change_is_sent(session):
    rows = _seed_format_changes(session, "hybrid", [("format", "in_person", "hybrid")])
    sender = Sender()
    service = DigestService(lambda: session, sender)

    result = await service.send_daily_digest(now=datetime(2026, 9, 28, 3, tzinfo=UTC))
    assert result["status"] == "sent"
    assert "Updated: format" in sender.bodies[0]
    assert rows[0].digested_at is not None


@pytest.mark.asyncio
async def test_partial_delivery_retries_only_unsent_chunk(session, candidate, config, organizers):
    assessment = await assess_candidate(candidate, config, organizers, now=BASE)
    upsert_candidate(session, candidate, assessment, now=BASE)
    sender = Sender(fail_once=True)
    service = DigestService(lambda: session, sender)
    first = await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC))
    assert first["status"] == "partial"
    second = await service.send_daily_digest(now=datetime(2026, 9, 23, 3, 3, tzinfo=UTC))
    assert second["status"] == "sent"
    assert len(sender.bodies) == 1
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC)))["status"] == "already_sent"


def test_telegram_splitting_preserves_limit():
    chunks = split_message("\n\n".join(["event\n" + "x" * 1000 for _ in range(10)]), limit=1500)
    assert len(chunks) > 1
    assert all(len(chunk) <= 1500 for chunk in chunks)


def test_past_registration_deadline_has_no_telegram_urgency():
    past = Event(
        canonical_url="https://events.example.test/past-deadline",
        normalized_key="past-deadline",
        title="AI workshop",
        registration_deadline=datetime.now(UTC) - timedelta(minutes=1),
    )
    upcoming = Event(
        canonical_url="https://events.example.test/upcoming-deadline",
        normalized_key="upcoming-deadline",
        title="AI workshop",
        registration_deadline=datetime.now(UTC) + timedelta(days=3),
    )
    assert _urgency(past) == 0
    assert _urgency(upcoming) == 2


@pytest.mark.asyncio
async def test_cross_midnight_resume_sends_only_failed_digest_chunks(session, candidate, config, organizers):
    for index in range(10):
        item = candidate.model_copy(deep=True)
        item.title = f"AI engineering event {index} " + ("x" * 600)
        item.canonical_url = f"https://events.example.test/multi-{index}"
        item.source_url = item.canonical_url
        upsert_candidate(session, item, await assess_candidate(item, config, organizers, now=BASE), now=BASE)

    class FailSecondChunk:
        def __init__(self):
            self.calls = 0
            self.sent: list[str] = []

        async def send(self, body: str) -> str:
            self.calls += 1
            if self.calls == 2:
                raise RuntimeError("temporary Telegram failure")
            self.sent.append(body)
            return str(self.calls)

    sender = FailSecondChunk()
    service = DigestService(lambda: session, sender)
    first = await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC))
    assert first["status"] == "partial"
    run = session.exec(select(DigestRun)).one()
    deliveries = list(
        session.exec(
            select(DigestDelivery)
            .where(DigestDelivery.digest_run_id == run.id)
            .order_by(DigestDelivery.chunk_index)
        )
    )
    successful_before = {
        delivery.id: delivery.telegram_message_id for delivery in deliveries if delivery.sent_at
    }
    assert len(deliveries) > 1
    assert successful_before

    resumed = await service.send_daily_digest(now=datetime(2026, 9, 24, 3, 3, tzinfo=UTC))
    assert resumed["status"] == "sent"
    deliveries = list(
        session.exec(
            select(DigestDelivery)
            .where(DigestDelivery.digest_run_id == run.id)
            .order_by(DigestDelivery.chunk_index)
        )
    )
    assert sender.calls == len(deliveries) + 1
    assert {
        delivery.id: delivery.telegram_message_id
        for delivery in deliveries
        if delivery.id in successful_before
    } == successful_before
    assert all(delivery.sent_at for delivery in deliveries)


@pytest.mark.asyncio
async def test_digest_lock_serializes_concurrent_same_day_delivery(session, candidate, config, organizers):
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers, now=BASE), now=BASE)
    sender = Sender()
    service = DigestService(lambda: session, sender)
    results = await asyncio.gather(
        service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC)),
        service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC)),
    )
    assert sorted(result["status"] for result in results) == ["already_sent", "sent"]
    assert len(sender.bodies) == 1


@pytest.mark.asyncio
async def test_exhausted_digest_is_observable_and_does_not_block_a_new_day(session, candidate, config, organizers):
    class AlwaysFail:
        async def send(self, _body: str) -> str:
            raise RuntimeError("Telegram unavailable")

    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers, now=BASE), now=BASE)
    service = DigestService(lambda: session, AlwaysFail())
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC)))["status"] == "partial"
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, 3, tzinfo=UTC)))["status"] == "partial"
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, 7, tzinfo=UTC)))["status"] == "failed"
    assert session.exec(select(DigestRun).where(DigestRun.digest_date == "2026-09-23")).one().status == "failed"

    changed = candidate.model_copy(deep=True)
    changed.canonical_url = "https://events.example.test/new-day"
    changed.source_url = changed.canonical_url
    changed.title = "Bengaluru AI new day workshop"
    upsert_candidate(session, changed, await assess_candidate(changed, config, organizers, now=BASE), now=BASE)
    assert (await service.send_daily_digest(now=datetime(2026, 9, 24, 3, tzinfo=UTC)))["status"] == "partial"
    assert len(list(session.exec(select(DigestRun)))) == 2


@pytest.mark.asyncio
async def test_failed_run_does_not_drop_changes(session, candidate, config, organizers):
    """A permanently failed run must leave EventChanges un-digested so they roll forward."""

    class AlwaysFail:
        async def send(self, _body: str) -> str:
            raise RuntimeError("Telegram unavailable")

    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers, now=BASE), now=BASE)
    service = DigestService(lambda: session, AlwaysFail())
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC)))["status"] == "partial"
    assert (await service.send_daily_digest(now=datetime(2026, 9, 23, 3, 3, tzinfo=UTC)))["status"] == "partial"
    failed = await service.send_daily_digest(now=datetime(2026, 9, 23, 3, 7, tzinfo=UTC))
    assert failed["status"] == "failed"

    still_pending = list(session.exec(select(EventChange)))
    assert still_pending
    assert all(change.digested_at is None for change in still_pending)
    pending_ids = {change.id for change in still_pending}

    service.sender = Sender()
    resumed = await service.send_daily_digest(now=datetime(2026, 9, 24, 3, tzinfo=UTC))
    assert resumed["status"] == "sent"

    next_run = session.exec(select(DigestRun).where(DigestRun.digest_date == "2026-09-24")).one()
    assert pending_ids <= set(next_run.event_change_ids)

    digested = list(session.exec(select(EventChange)))
    assert all(change.digested_at is not None for change in digested)


@pytest.mark.asyncio
async def test_telegram_send_never_leaks_bot_token(session, candidate, config, organizers):
    token = "123456789:AA-Secret-Bot-Token-Value"  # noqa: S105 - fixture value, not a real credential

    def handler(request: httpx.Request) -> httpx.Response:
        assert token in str(request.url)
        return httpx.Response(400, json={"ok": False, "description": f"chat-id {token} not found"})

    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers, now=BASE), now=BASE)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = TelegramHTTPClient(token, "chat-id", client)

        with pytest.raises(RuntimeError) as exc_info:
            await sender.send("hello")
        message = str(exc_info.value)
        assert token not in message
        assert "chat-id" not in message
        assert "400" in message
        assert "chat not found" not in message

        service = DigestService(lambda: session, sender)
        result = await service.send_daily_digest(now=datetime(2026, 9, 23, 3, tzinfo=UTC))

    assert result["status"] == "partial"
    delivery = session.exec(select(DigestDelivery)).one()
    assert delivery.error is not None
    assert token not in delivery.error
    assert "chat-id" not in delivery.error
    assert "400" in delivery.error


def test_split_message_hard_slices_newline_less_over_long_block():
    block = "x" * 5000
    chunks = split_message(block, limit=1000)
    assert len(chunks) == 5
    assert all(len(chunk) == 1000 for chunk in chunks)
    assert "".join(chunks) == block


def test_format_event_truncates_overlong_fields():
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/overlong",
        normalized_key="overlong",
        title="T" * 500,
        venue="V" * 400,
        price_text="P" * 300,
        price_status="paid",
    )
    body = _format_event(event, [])
    assert "T" * 500 not in body
    assert "V" * 400 not in body
    assert "P" * 300 not in body
    assert "…" in body
    first_line = body.splitlines()[0]
    assert len(first_line) <= len("• ") + 301


def _seed_long_digest_events(session, count: int = 8):
    rows = []
    for index in range(count):
        event = Event(
        city="Bengaluru",
            canonical_url=f"https://events.example.test/long-{index}",
            normalized_key=f"long-{index}",
            title=f"Long event {index} " + "T" * 300,
            venue="V" * 200,
            price_status="free",
            price_text="Free admission; " + "P" * 104,
            registration_url=f"https://events.example.test/register/{index}?ticket=" + "X" * 550,
            starts_at=BASE + timedelta(days=8),
        )
        session.add(event)
        session.flush()
        change = EventChange(event_id=event.id, change_type="new", new_value="discovered")
        session.add(change)
        rows.append(change)
    session.commit()
    return rows


@pytest.mark.asyncio
async def test_exhausted_three_chunk_digest_carries_only_unsent_bodies(session):
    rows = _seed_long_digest_events(session)

    class FirstOnly:
        def __init__(self):
            self.calls: list[str] = []
            self.recovered = False

        async def send(self, body: str) -> str:
            self.calls.append(body)
            if len(self.calls) > 1 and not self.recovered:
                raise RuntimeError("Telegram unavailable")
            return str(len(self.calls))

    sender = FirstOnly()
    service = DigestService(lambda: session, sender)
    day1 = datetime(2026, 9, 23, 3, tzinfo=UTC)
    assert (await service.send_daily_digest(now=day1))["status"] == "partial"
    first_run = session.exec(select(DigestRun)).one()
    chunks = list(session.exec(select(DigestDelivery).order_by(DigestDelivery.chunk_index)))
    assert len(chunks) == 3
    first_body = chunks[0].body
    assert chunks[0].sent_at is not None
    assert all(row.digested_at is not None for row in rows if row.id in chunks[0].event_change_ids)
    assert all(row.digested_at is None for row in rows if row.id in chunks[1].event_change_ids + chunks[2].event_change_ids)
    assert (await service.send_daily_digest(now=day1 + timedelta(minutes=3)))["status"] == "partial"
    assert (await service.send_daily_digest(now=day1 + timedelta(minutes=7)))["status"] == "failed"
    assert session.get(DigestRun, first_run.id).status == "failed"

    carried_event_count = len({row.event_id for row in rows if row.digested_at is None})
    sender.recovered = True
    result = await service.send_daily_digest(now=day1 + timedelta(days=1))
    assert result["status"] == "sent"
    assert result["events"] == carried_event_count
    assert sender.calls.count(first_body) == 1
    next_run = session.exec(select(DigestRun).where(DigestRun.digest_date == "2026-09-24")).one()
    carried = list(session.exec(
        select(DigestDelivery).where(DigestDelivery.digest_run_id == next_run.id)
        .order_by(DigestDelivery.chunk_index)
    ))
    assert [delivery.body for delivery in carried] == [chunk.body for chunk in chunks[1:]]
    assert all(session.get(EventChange, row.id).digested_at is not None for row in rows)


@pytest.mark.asyncio
async def test_event_change_spanning_chunks_clears_only_after_final_chunk(session):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/spanning",
        normalized_key="spanning",
        price_text="Free admission",
        title="Spanning event",
        starts_at=BASE + timedelta(days=8),
        registration_url="https://events.example.test/register?ticket=" + "X" * 8500,
    )
    session.add(event)
    session.flush()
    change = EventChange(event_id=event.id, change_type="new", new_value="discovered")
    session.add(change)
    session.commit()

    class FailLast:
        def __init__(self):
            self.calls = 0
            self.bodies: list[str] = []
            self.recovered = False

        async def send(self, body: str) -> str:
            self.calls += 1
            self.bodies.append(body)
            if self.calls >= 3 and not self.recovered:
                raise RuntimeError("last chunk failed")
            return str(self.calls)

    sender = FailLast()
    service = DigestService(lambda: session, sender)
    day1 = datetime(2026, 9, 23, 3, tzinfo=UTC)
    assert (await service.send_daily_digest(now=day1))["status"] == "partial"
    deliveries = list(session.exec(select(DigestDelivery).order_by(DigestDelivery.chunk_index)))
    assert len(deliveries) >= 3
    assert all(change.id in delivery.event_change_ids for delivery in deliveries[1:])
    assert change.digested_at is None
    assert (await service.send_daily_digest(now=day1 + timedelta(minutes=3)))["status"] == "partial"
    assert (await service.send_daily_digest(now=day1 + timedelta(minutes=7)))["status"] == "failed"
    sender.recovered = True
    assert (await service.send_daily_digest(now=day1 + timedelta(days=1)))["status"] == "sent"
    assert all(sender.bodies.count(delivery.body) == 1 for delivery in deliveries if delivery.sent_at)
    assert session.get(EventChange, change.id).digested_at is not None


@pytest.mark.asyncio
async def test_legacy_failed_chunks_carry_frozen_unsent_body_across_failed_days(session):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/legacy",
        normalized_key="legacy",
        price_text="Free admission",
        title="Old title",
        starts_at=BASE + timedelta(days=8),
    )
    session.add(event)
    session.flush()
    old = EventChange(event_id=event.id, change_type="new", new_value="discovered")
    session.add(old)
    session.flush()
    legacy = DigestRun(digest_date="2026-09-23", status="failed", event_change_ids=[old.id])
    session.add(legacy)
    session.flush()
    session.add_all([
        DigestDelivery(
            digest_run_id=legacy.id, chunk_index=0, body="OLD SENT BODY",
            sent_at=datetime.now(UTC), telegram_message_id="100",
        ),
        DigestDelivery(
            digest_run_id=legacy.id, chunk_index=1, body="OLD UNSENT BODY",
            attempt_count=3,
        ),
    ])
    event.title = "Changed title"
    session.add(event)
    fresh_event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/fresh-after-legacy",
        normalized_key="fresh-after-legacy",
        price_text="Free admission",
        title="Fresh event",
        starts_at=BASE + timedelta(days=8),
    )
    session.add(fresh_event)
    session.flush()
    fresh_change = EventChange(event_id=fresh_event.id, change_type="new", new_value="discovered")
    session.add(fresh_change)
    session.commit()

    class FailFrozen:
        def __init__(self):
            self.calls: list[str] = []
            self.recovered = False

        async def send(self, body: str) -> str:
            self.calls.append(body)
            if body == "OLD UNSENT BODY" and not self.recovered:
                raise RuntimeError("still unavailable")
            return str(len(self.calls))

    sender = FailFrozen()
    service = DigestService(lambda: session, sender, limit=2)
    day2 = datetime(2026, 9, 24, 3, tzinfo=UTC)
    first = await service.send_daily_digest(now=day2)
    assert first["status"] == "partial"
    assert first["events"] == 2
    assert sum("Fresh event" in body for body in sender.calls) == 1
    assert session.get(EventChange, fresh_change.id).digested_at is not None
    retry = await service.send_daily_digest(now=day2 + timedelta(minutes=3))
    assert retry["status"] == "partial"
    assert retry["events"] == first["events"]
    exhausted = await service.send_daily_digest(now=day2 + timedelta(minutes=7))
    assert exhausted["status"] == "failed"
    assert exhausted["events"] == first["events"]
    assert old.digested_at is None
    sender.recovered = True
    carry_only = await service.send_daily_digest(now=day2 + timedelta(days=2))
    assert carry_only["status"] == "sent"
    assert carry_only["events"] == 1
    assert sender.calls.count("OLD SENT BODY") == 0
    assert sender.calls.count("OLD UNSENT BODY") == 4
    assert all("Changed title" not in body for body in sender.calls)
    assert sum("Fresh event" in body for body in sender.calls) == 1
    assert session.get(EventChange, old.id).digested_at is not None


@pytest.mark.parametrize("state", ["cancelled", "postponed", "sold_out", "closed"])
def test_digest_displays_current_terminal_registration_state(state):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/terminal",
        normalized_key="terminal",
        title="Terminal event",
        registration_state=state,
    )
    assert f"Registration: {state.replace('_', ' ')}" in _format_event(event, [])


@pytest.mark.asyncio
async def test_cancelled_event_digest_states_cancellation_explicitly(session):
    event = Event(
        city="Bengaluru",
        canonical_url="https://events.example.test/cancelled",
        normalized_key="cancelled",
        price_text="Free admission",
        title="Cancelled event",
        starts_at=BASE + timedelta(days=8),
        registration_state="cancelled",
        status="ineligible",
    )
    session.add(event)
    session.flush()
    prior = EventChange(event_id=event.id, change_type="new_event", new_value="qualified",
                        observed_at=datetime(2026, 9, 22, 3, tzinfo=UTC),
                        digested_at=datetime(2026, 9, 22, 3, tzinfo=UTC))
    session.add(prior)
    session.flush()
    history = DigestRun(digest_date="2026-09-22", status="sent", event_change_ids=[prior.id])
    session.add(history)
    session.flush()
    session.add(DigestDelivery(digest_run_id=history.id, chunk_index=0, body="PREVIOUS EVENT",
                              event_change_ids=[prior.id], sent_at=prior.digested_at))
    session.add(EventChange(
        event_id=event.id,
        change_type="registration_state",
        old_value="open",
        new_value="cancelled",
    ))
    session.commit()
    sender = Sender()
    result = await DigestService(lambda: session, sender).send_daily_digest(
        now=datetime(2026, 9, 23, 3, tzinfo=UTC)
    )
    assert result["status"] == "sent"
    assert "Registration: cancelled" in sender.bodies[0]


def test_digest_chunk_mapping_preserves_existing_split_text(session):
    rows = _seed_long_digest_events(session)
    grouped = [(session.get(Event, row.event_id), [row]) for row in rows]
    grouped[0][0].title = "A\n\nB " + "T" * 300
    text = "EventFinder: new or changed technical events\n\n" + "\n\n".join(
        _format_event(event, changes) for event, changes in grouped
    )
    assert [body for body, _ in _digest_chunks(grouped)] == split_message(text)


@pytest.mark.asyncio
async def test_uncertain_chunks_are_not_retried_or_rebuilt(session, candidate, config, organizers):
    now = datetime.now(UTC)
    changes = []
    for index in range(3):
        item = candidate.model_copy(deep=True)
        item.title = f"Bengaluru AI workshop {index}"
        item.canonical_url = f"https://events.example.test/uncertain-{index}"
        item.source_url = item.canonical_url
        item.starts_at = now + timedelta(days=8)
        _, rows, _ = upsert_candidate(session, item, await assess_candidate(item, config, organizers, now=now), now=now)
        changes.append(rows[0])
    run = DigestRun(digest_date=now.astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat(), event_change_ids=[c.id for c in changes])
    session.add(run)
    session.flush()
    session.add_all([DigestDelivery(digest_run_id=run.id, chunk_index=i, body=f"body {i}", event_change_ids=[c.id]) for i, c in enumerate(changes[:2])])
    session.commit()

    class MixedSender:
        def __init__(self):
            self.calls = []

        async def send(self, body):
            self.calls.append(body)
            if body == "body 0":
                raise httpx.ReadTimeout("reply lost")
            if body == "body 1" and self.calls.count(body) == 1:
                raise RuntimeError("definite rejection")
            return "123"

    sender = MixedSender()
    service = DigestService(lambda: session, sender)
    assert (await service.send_daily_digest(now=now))["status"] == "partial"
    assert (await service.send_daily_digest(now=now + timedelta(minutes=3)))["status"] == "unknown"
    assert sender.calls == ["body 0", "body 1", "body 1"]
    assert changes[0].digested_at is None
    assert session.get(EventChange, changes[1].id).digested_at is not None
    assert (await service.send_daily_digest(now=now + timedelta(days=1)))["status"] == "sent"
    assert sender.calls.count("body 0") == 1
    assert changes[0].digested_at is None
    assert session.get(EventChange, changes[2].id).digested_at is not None


@pytest.mark.asyncio
async def test_malformed_success_and_inflight_restart_are_unknown(session, candidate, config, organizers):
    now = datetime.now(UTC)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, text="not json"))) as client:
        sender = TelegramHTTPClient("secret", "private-chat", client)
        from eventfinder.telegram import UnknownDeliveryError, uncertain_deliveries
        with pytest.raises(UnknownDeliveryError):
            await sender.send("body")

        item = candidate.model_copy(deep=True)
        item.starts_at = now + timedelta(days=8)
        _, changes, _ = upsert_candidate(session, item, await assess_candidate(item, config, organizers, now=now), now=now)
        run = DigestRun(digest_date=now.astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat(), event_change_ids=[changes[0].id])
        session.add(run)
        session.flush()
        session.add(DigestDelivery(digest_run_id=run.id, chunk_index=0, body="private body", event_change_ids=[changes[0].id], outcome="in_flight", attempt_started_at=now, attempt_count=1))
        session.commit()
        assert (await DigestService(lambda: session, sender).send_daily_digest(now=now))["status"] == "unknown"
        diagnostic = uncertain_deliveries(session)
        assert len(diagnostic) == 1
        assert "secret" not in str(diagnostic) and "private-chat" not in str(diagnostic)
        assert changes[0].digested_at is None


@pytest.mark.asyncio
async def test_silent_decision_prevents_noon_catchup(session, candidate, config, organizers):
    now = datetime.now(UTC).astimezone(ZoneInfo("Asia/Kolkata")).replace(hour=9, minute=0, second=0, microsecond=0).astimezone(UTC)
    sender = Sender()
    service = DigestService(lambda: session, sender)
    assert (await service.resume_or_catch_up(now=now))["status"] == "silent"
    item = candidate.model_copy(deep=True)
    item.starts_at = now + timedelta(days=8)
    upsert_candidate(session, item, await assess_candidate(item, config, organizers, now=now), now=now)
    assert (await service.resume_or_catch_up(now=now + timedelta(hours=3)))["status"] == "silent"
    assert not sender.bodies
    assert (await service.resume_or_catch_up(now=now + timedelta(days=1)))["status"] == "sent"


@pytest.mark.asyncio
async def test_operator_reconciliation_and_first_start_catchup(session, candidate, config, organizers):
    from eventfinder.telegram import reconcile_uncertain_delivery

    now = BASE + timedelta(hours=1)
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers, now=now), now=now)
    calls = []

    def malformed(_request):
        calls.append("accepted")
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(malformed)) as client:
        service = DigestService(lambda: session, TelegramHTTPClient("token", "chat", client))
        assert (await service.resume_or_catch_up(now=now))["status"] == "unknown"
        delivery = session.exec(select(DigestDelivery)).one()
        assert delivery.outcome == "unknown"
        assert (await service.resume_or_catch_up(now=now + timedelta(minutes=15)))["status"] == "unknown"
        assert calls == ["accepted"]
        reconcile_uncertain_delivery(session, delivery.id, confirmed=True, now=now)
        assert (await service.resume_or_catch_up(now=now + timedelta(minutes=16)))["status"] == "sent"
        assert session.exec(select(EventChange)).one().digested_at is not None
        assert calls == ["accepted"]


@pytest.mark.asyncio
async def test_catchup_timezone_boundary_and_unconfigured_sender(session):
    service = DigestService(lambda: session, Sender())
    midnight_ist = datetime(2026, 9, 23, 18, 30, tzinfo=UTC)
    assert (await service.resume_or_catch_up(now=midnight_ist))["status"] == "not_due"
    assert (await service.resume_or_catch_up(now=midnight_ist + timedelta(hours=9)))["status"] == "silent"
    assert session.exec(select(DigestRun)).one().digest_date == "2026-09-24"
    session.delete(session.exec(select(DigestRun)).one())
    session.commit()
    assert (await DigestService(lambda: session, None).resume_or_catch_up(now=midnight_ist + timedelta(hours=9)))["status"] == "not_configured"
    assert session.exec(select(DigestRun)).first() is None


@pytest.mark.asyncio
async def test_reconciliation_of_exhausted_uncertain_attempt_allows_retry(session, candidate, config, organizers):
    from eventfinder.telegram import MAX_DELIVERY_ATTEMPTS, reconcile_uncertain_delivery

    now = BASE + timedelta(hours=1)
    _, changes, _ = upsert_candidate(
        session, candidate, await assess_candidate(candidate, config, organizers, now=now), now=now
    )
    run = DigestRun(digest_date="2026-09-23", status="unknown", event_change_ids=[changes[0].id])
    session.add(run)
    session.flush()
    delivery = DigestDelivery(digest_run_id=run.id, chunk_index=0, body="saved", event_change_ids=[changes[0].id],
                              outcome="unknown", attempt_count=MAX_DELIVERY_ATTEMPTS, attempt_started_at=now)
    session.add(delivery)
    session.commit()
    reconcile_uncertain_delivery(session, delivery.id, confirmed=False, now=now)
    sender = Sender()
    assert (await DigestService(lambda: session, sender).send_daily_digest(now=now))["status"] == "sent"
    assert sender.bodies == ["saved"]


@pytest.mark.asyncio
@pytest.mark.parametrize("message_id", [None, True, False, 0, -1, "123", {}, []])
async def test_malformed_telegram_message_id_is_uncertain(message_id):
    from eventfinder.telegram import UnknownDeliveryError

    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda _request: httpx.Response(200, json={"ok": True, "result": {"message_id": message_id}})
    )) as client:
        with pytest.raises(UnknownDeliveryError):
            await TelegramHTTPClient("token", "chat", client).send("body")


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", [True, False])
async def test_failed_carry_rebuilds_nonuncertain_overlap_once(session, candidate, config, organizers, confirmed):
    from eventfinder.telegram import reconcile_uncertain_delivery

    now = BASE + timedelta(hours=1)
    changes = []
    for index in range(3):
        item = candidate.model_copy(deep=True)
        item.title = f"Bengaluru AI overlap workshop {index}"
        item.canonical_url = f"https://events.example.test/overlap-{index}"
        item.source_url = item.canonical_url
        _, rows, _ = upsert_candidate(
            session, item, await assess_candidate(item, config, organizers, now=now), now=now
        )
        changes.append(rows[0])
    prior = DigestRun(digest_date="2026-09-23", status="failed", event_change_ids=[c.id for c in changes])
    session.add(prior)
    session.flush()
    session.add_all([
        DigestDelivery(digest_run_id=prior.id, chunk_index=0, body="UNKNOWN X", event_change_ids=[changes[0].id],
                       outcome="unknown", attempt_count=1, attempt_started_at=now),
        DigestDelivery(digest_run_id=prior.id, chunk_index=1, body="MIXED X AND Y",
                       event_change_ids=[changes[0].id, changes[1].id], outcome="failed", attempt_count=3),
        DigestDelivery(digest_run_id=prior.id, chunk_index=2, body="ONLY Z", event_change_ids=[changes[2].id],
                       outcome="failed", attempt_count=3),
    ])
    session.commit()
    sender = Sender()
    service = DigestService(lambda: session, sender)
    assert (await service.send_daily_digest(now=now + timedelta(days=1)))["status"] == "sent"
    assert sender.bodies.count("ONLY Z") == 1
    assert not any(body in sender.bodies for body in ("UNKNOWN X", "MIXED X AND Y"))
    assert sum("overlap workshop 1" in body for body in sender.bodies) == 1
    assert session.get(EventChange, changes[0].id).digested_at is None
    assert session.get(EventChange, changes[1].id).digested_at is not None
    assert session.get(EventChange, changes[2].id).digested_at is not None
    assert (await service.send_daily_digest(now=now + timedelta(days=2)))["status"] == "silent"
    assert sender.bodies.count("ONLY Z") == 1
    assert sum("overlap workshop 1" in body for body in sender.bodies) == 1
    unknown = session.exec(select(DigestDelivery).where(DigestDelivery.outcome == "unknown")).one()
    reconcile_uncertain_delivery(session, unknown.id, confirmed=confirmed, now=now + timedelta(days=2))
    assert (await service.send_daily_digest(now=now + timedelta(days=2, minutes=1)))["status"] == "sent"
    assert sender.bodies.count("ONLY Z") == 1
    assert "MIXED X AND Y" not in sender.bodies
    assert sum("overlap workshop 1" in body for body in sender.bodies) == 1


@pytest.mark.asyncio
async def test_catchup_after_due_checks_unfinished_once(session, monkeypatch):
    service = DigestService(lambda: session, Sender())
    original = service._oldest_unfinished
    calls = []

    def counted(db):
        calls.append(1)
        return original(db)

    monkeypatch.setattr(service, "_oldest_unfinished", counted)
    now = datetime(2026, 9, 23, 4, tzinfo=UTC)
    await service.resume_or_catch_up(now=now)
    assert len(calls) == 1
