"""Idempotent, send-only Telegram delivery with durable cross-midnight recovery."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo

import httpx
from sqlmodel import Session, select

from eventfinder.config import FileConfig, OrganizersRegistry, Settings, get_file_config
from eventfinder.location import local_region_decision
from eventfinder.models import DigestDelivery, DigestRun, Event, EventChange, utcnow
from eventfinder.repository import (
    mark_changes_digested,
    notification_allowed,
    pending_changes,
    revalidate_notification_policy,
)
from eventfinder.urls import safe_outbound_url, same_event_destination

IST = ZoneInfo("Asia/Kolkata")
TELEGRAM_SAFE_LIMIT = 4000
MAX_DELIVERY_ATTEMPTS = 3


class UnknownDeliveryError(Exception):
    """The request may have been accepted, but confirmation was lost."""


class TelegramSender(Protocol):
    async def send(self, body: str) -> str: ...


class TelegramHTTPClient:
    def __init__(self, token: str, chat_id: str, client: httpx.AsyncClient):
        self.token, self.chat_id, self.client = token, chat_id, client

    async def send(self, body: str) -> str:
        try:
            response = await self.client.post(f"https://api.telegram.org/bot{self.token}/sendMessage", json={"chat_id": self.chat_id, "text": body, "disable_web_page_preview": True}, timeout=20)
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            if error.response.status_code >= 500:
                raise UnknownDeliveryError("Telegram server response did not confirm delivery") from None
            message = f"Telegram request failed (status {error.response.status_code})"
            raise RuntimeError(message) from None
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as error:
            status = getattr(getattr(error, "response", None), "status_code", None)
            message = "Telegram request failed" + (f" (status {status})" if status else "")
            raise RuntimeError(message.replace(self.token, "***")) from None
        except httpx.HTTPError:
            raise UnknownDeliveryError("Telegram response was not confirmed") from None
        try:
            payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get("ok"), bool):
                raise ValueError("invalid response")
        except (ValueError, TypeError):
            raise UnknownDeliveryError("Telegram returned an invalid response") from None
        if not payload.get("ok"):
            raise RuntimeError("Telegram rejected the message")
        try:
            message_id = payload["result"]["message_id"]
            if type(message_id) is not int or message_id <= 0:
                raise ValueError("invalid message ID")
            return str(message_id)
        except (KeyError, TypeError, ValueError):
            raise UnknownDeliveryError("Telegram returned an invalid confirmation") from None


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _urgency(event: Event, now: datetime | None = None) -> int:
    if not event.registration_deadline:
        return 0
    seconds = (_as_utc(event.registration_deadline) - _as_utc(now or utcnow())).total_seconds()
    if seconds < 0:
        return 0
    return 4 if seconds <= 2 * 86400 else 2 if seconds <= 7 * 86400 else 0


def _event_order(item: tuple[Event, list[EventChange]], now: datetime | None, config: FileConfig) -> tuple:
    event, _ = item
    local = event.format != "online" and local_region_decision(
        config.policy, event.city, event.venue, event.starts_at, event.ends_at, country=event.country
    )[1] is None
    return (-_urgency(event, now), -int(local), -event.score, _as_utc(event.starts_at).timestamp() if event.starts_at else float("inf"), event.title.casefold())


def _previous_location_allowed(event: Event, change: EventChange, config: FileConfig) -> bool:
    """Check the facts that a frozen message may still display after a reversal."""
    if event.format == "online":
        return True
    city, venue, start, end = event.city, event.venue, event.starts_at, event.ends_at
    if change.change_type == "schedule":
        try:
            previous = datetime.fromisoformat(change.old_value) if change.old_value else None
        except ValueError:
            return False
        if start and _as_utc(start).isoformat() == change.new_value:
            start = previous
        elif (end and _as_utc(end).isoformat() == change.new_value) or change.new_value is None:
            end = previous
        else:
            return False
    elif change.new_value == city:
        city = change.old_value
    elif change.new_value == venue:
        venue = change.old_value
    else:
        return False
    return local_region_decision(config.policy, city, venue, start, end, country=event.country)[1] is None


def _time(value: datetime | None) -> str:
    return _as_utc(value).astimezone(IST).strftime("%a, %d %b · %-I:%M %p IST") if value else "Time not stated"


def _capped(value: str | None, limit: int) -> str | None:
    """Truncate a scraped field so one pathological value can't dominate a chunk."""

    if value is None or len(value) <= limit:
        return value
    return value[:limit].rstrip() + "…"


def _format_event(event: Event, changes: list[EventChange]) -> str:
    title = _capped(event.title, 300)
    venue = _capped(event.venue or event.city, 200) if event.format != "online" else None
    price_text = _capped(event.price_text, 120)
    mode = "Online" if event.format == "online" else event.format.replace("_", " ")
    lines = [f"• {title}", f"  {_time(event.starts_at)} · {mode}"]
    if event.format == "online":
        if organizer := _capped(event.organizer, 160):
            lines.append(f"  {organizer}")
        if subject := _capped(" ".join((event.description or "").split()), 240):
            lines.append(f"  {subject}")
    if event.registration_state != "unknown":
        lines.append(f"  Registration: {event.registration_state.replace('_', ' ')}")
    if venue:
        lines.append(f"  {venue}")
    if event.registration_deadline:
        lines.append(f"  Register by {_time(event.registration_deadline)}")
    if event.approval_required:
        lines.append("  Approval required")
    lines.append("  Price not stated" if event.price_status == "not_stated" else "  Free" if event.price_status == "free" else f"  {price_text or 'Paid'}")
    lines.append("  Updated: " + ", ".join(sorted({c.change_type.replace("_", " ") for c in changes})))
    if link := safe_outbound_url(event.registration_url) or safe_outbound_url(event.canonical_url):
        lines.append(f"  {link}")
    return "\n".join(lines)


def split_message(text: str, limit: int = TELEGRAM_SAFE_LIMIT) -> list[str]:
    if len(text) <= limit:
        return [text]
    chunks, current = [], ""
    for block in text.split("\n\n"):
        proposed = f"{current}\n\n{block}".strip() if current else block
        if len(proposed) <= limit:
            current = proposed
            continue
        if current:
            chunks.append(current)
        while len(block) > limit:
            point = block.rfind("\n", 0, limit)
            point = limit if point <= 0 else point
            chunks.append(block[:point])
            block = block[point:].lstrip("\n")
        current = block
    if current:
        chunks.append(current)
    return chunks


def _digest_chunks(grouped: list[tuple[Event, list[EventChange]]]) -> list[tuple[str, list[int]]]:
    """Split a digest while retaining the changes present in each chunk."""

    header = "EventFinder: new or changed technical events"
    rendered: list[str] = []
    spans: list[tuple[int, int, set[int]]] = []
    offset = len(header) + 2
    for event, changes in grouped:
        body = _format_event(event, changes)
        ids = {change.id for change in changes if change.id is not None}
        spans.append((offset, offset + len(body), ids))
        rendered.append(body)
        offset += len(body) + 2

    text = header + "\n\n" + "\n\n".join(rendered)
    blocks: list[tuple[str, set[int]]] = []
    offset = 0
    for block in text.split("\n\n"):
        end = offset + len(block)
        ids = set().union(*(change_ids for start, stop, change_ids in spans if start < end and stop > offset))
        blocks.append((block, ids))
        offset = end + 2

    chunks: list[tuple[str, list[int]]] = []
    current, current_ids = "", set()
    for original, ids in blocks:
        block = original
        proposed = f"{current}\n\n{block}".strip() if current else block
        if len(proposed) <= TELEGRAM_SAFE_LIMIT:
            current = proposed
            current_ids.update(ids)
            continue
        if current:
            chunks.append((current, sorted(current_ids)))
        while len(block) > TELEGRAM_SAFE_LIMIT:
            point = block.rfind("\n", 0, TELEGRAM_SAFE_LIMIT)
            point = TELEGRAM_SAFE_LIMIT if point <= 0 else point
            chunks.append((block[:point], sorted(ids)))
            block = block[point:].lstrip("\n")
        current, current_ids = block, set(ids)
    if current:
        chunks.append((current, sorted(current_ids)))
    return chunks


def _digest_date(now: datetime) -> str:
    return _as_utc(now).astimezone(IST).date().isoformat()


def uncertain_deliveries(session: Session) -> list[dict[str, object]]:
    """Return safe operator diagnostics without message bodies or destinations."""
    rows = session.exec(select(DigestDelivery).where(DigestDelivery.outcome.in_(["in_flight", "unknown"]))).all()
    return [{"delivery_id": row.id, "run_id": row.digest_run_id,
             "chunk_index": row.chunk_index, "attempted_at": row.attempt_started_at,
             "reason": "Telegram acceptance could not be confirmed"} for row in rows]


def reconcile_uncertain_delivery(session: Session, delivery_id: int, *, confirmed: bool,
                                 now: datetime | None = None) -> None:
    """Record an operator's external determination, with the service stopped."""
    delivery = session.get(DigestDelivery, delivery_id)
    if not delivery or delivery.outcome not in {"unknown", "in_flight"}:
        raise ValueError("delivery is not uncertain")
    run = session.get(DigestRun, delivery.digest_run_id)
    if not run:
        raise ValueError("delivery run is missing")
    delivery.outcome = "confirmed" if confirmed else "failed"
    delivery.sent_at = _as_utc(now or utcnow()) if confirmed else None
    if not confirmed:
        delivery.attempt_count = 0
    delivery.error, delivery.next_attempt_at = None, None
    if run.status == "unknown":
        run.status, run.completed_at = "pending", None
    session.add(delivery)
    session.add(run)
    session.commit()


class DigestService:
    def __init__(self, session_factory, sender: TelegramSender | None, limit: int = 10, *,
                 config: FileConfig | None = None, organizers: OrganizersRegistry | None = None):
        self.session_factory, self.sender, self.limit = session_factory, sender, limit
        self.config, self.organizers = config or get_file_config(), organizers
        self._delivery_lock = asyncio.Lock()

    def _notification_allowed(self, session, event, change, now):
        return notification_allowed(session, event, change, now, config=self.config, organizers=self.organizers)

    @staticmethod
    def _retain_committed_entities(session: Session) -> None:
        """Keep digest records usable by callers after an idempotent commit.

        DigestService accepts an injected factory, including a shared session in
        embedding code. SQLAlchemy's default expiration would otherwise detach a
        just-created DigestRun as the service closes that injected session.
        """

        session.expire_on_commit = False

    @staticmethod
    def _oldest_unfinished(session: Session) -> DigestRun | None:
        return session.exec(
            select(DigestRun)
            .where(DigestRun.status.in_(["pending", "partial"]))
            .order_by(DigestRun.started_at)
        ).first()

    @staticmethod
    def _run_for_date(session: Session, digest_date: str) -> DigestRun | None:
        return session.exec(select(DigestRun).where(DigestRun.digest_date == digest_date)).first()

    @staticmethod
    def _run_pairs(session: Session, run: DigestRun) -> list[tuple[EventChange, Event]]:
        pairs = []
        for change_id in run.event_change_ids:
            change = session.get(EventChange, change_id, populate_existing=True)
            event = session.get(Event, change.event_id, populate_existing=True) if change else None
            if change and event:
                pairs.append((change, event))
        return pairs

    def _group(self, pairs: list[tuple[EventChange, Event]], limit: int, now: datetime | None = None,
               *, carried_formats: frozenset[bool] = frozenset()) -> list[tuple[Event, list[EventChange]]]:
        by_event: dict[int, tuple[Event, list[EventChange]]] = {}
        for change, event in pairs:
            by_event.setdefault(event.id, (event, []))[1].append(change)
        def is_update(item):
            return all(change.change_type != "new_event" for change in item[1])

        ordered = sorted(by_event.values(), key=lambda item: (not is_update(item), _event_order(item, now, self.config)))
        selected = ordered[:limit]
        if not selected or (limit < 2 and not carried_formats):
            return selected
        present_formats = carried_formats | {event.format == "online" for event, _ in selected}
        if len(present_formats) == 1:
            alternate = next((item for item in ordered[limit:] if (item[0].format == "online") not in present_formats), None)
            if alternate and (not is_update(selected[-1]) or is_update(alternate)):
                selected[-1] = alternate
        return selected

    @staticmethod
    def _suppress_equivalent_registration_urls(
        session: Session, pairs: list[tuple[EventChange, Event]]
    ) -> list[tuple[EventChange, Event]]:
        """Clear old pending URL changes caused solely by known tracking keys."""

        suppressed = [
            change for change, _ in pairs
            if change.change_type == "registration_url"
            and same_event_destination(change.old_value, change.new_value)
        ]
        if suppressed:
            mark_changes_digested(session, suppressed)
        suppressed_ids = {change.id for change in suppressed}
        return [(change, event) for change, event in pairs if change.id not in suppressed_ids]

    @staticmethod
    def _suppress_reverted_formats(
        session: Session, pairs: list[tuple[EventChange, Event]]
    ) -> list[tuple[EventChange, Event]]:
        """Drop pending format flips whose final value is the original value."""

        by_event: dict[int, list[tuple[EventChange, Event]]] = {}
        for change, event in pairs:
            if change.change_type == "format":
                by_event.setdefault(event.id, []).append((change, event))
        suppressed_ids: set[int] = set()
        suppressed: list[EventChange] = []
        for format_pairs in by_event.values():
            oldest = min(
                format_pairs,
                key=lambda pair: (_as_utc(pair[0].observed_at), pair[0].id or 0),
            )[0]
            if oldest.old_value != format_pairs[0][1].format:
                continue
            for change, _ in format_pairs:
                suppressed.append(change)
                if change.id is not None:
                    suppressed_ids.add(change.id)
        if suppressed:
            mark_changes_digested(session, suppressed)
        return [(change, event) for change, event in pairs if change.id not in suppressed_ids]

    @staticmethod
    def _suppress_reverted_registration_states(
        session: Session, pairs: list[tuple[EventChange, Event]], now: datetime
    ) -> list[tuple[EventChange, Event]]:
        """Drop pending registration flips when the event returned to its start state."""

        by_event: dict[int, list[tuple[EventChange, Event]]] = {}
        for change, event in pairs:
            if change.change_type == "registration_state":
                by_event.setdefault(event.id, []).append((change, event))
        # A sold-out transition can explain a pending round trip, but it must
        # never enter the delivery list. If the digest already had a chance to
        # observe that state, a later reopening is a lasting update.
        if by_event:
            last_decision = session.exec(
                select(DigestRun.started_at).where(
                    DigestRun.status.in_(["sent", "silent", "suppressed"]),
                    DigestRun.started_at <= now,
                ).order_by(DigestRun.started_at.desc()).limit(1)
            ).first()
            sold_out = select(EventChange).where(
                EventChange.event_id.in_(list(by_event)), EventChange.digested_at.is_(None),
                EventChange.change_type == "registration_state", EventChange.new_value == "sold_out",
                EventChange.observed_at <= now,
            )
            if last_decision is not None:
                sold_out = sold_out.where(EventChange.observed_at > last_decision)
            for change in session.exec(sold_out):
                state_pairs = by_event[change.event_id]
                for following, event in state_pairs:
                    if following.old_value == "sold_out" and (
                        _as_utc(change.observed_at), change.id or 0
                    ) < (_as_utc(following.observed_at), following.id or 0):
                        state_pairs.append((change, event))
                        break
        suppressed_ids: set[int] = set()
        suppressed: list[EventChange] = []
        for state_pairs in by_event.values():
            oldest = min(
                state_pairs,
                key=lambda pair: (_as_utc(pair[0].observed_at), pair[0].id or 0),
            )[0]
            if oldest.old_value != state_pairs[0][1].registration_state:
                continue
            for change, _ in state_pairs:
                suppressed.append(change)
                if change.id is not None:
                    suppressed_ids.add(change.id)
        if suppressed:
            mark_changes_digested(session, suppressed)
        return [(change, event) for change, event in pairs if change.id not in suppressed_ids]

    @staticmethod
    def _suppress_reverted_schedules(
        session: Session, pairs: list[tuple[EventChange, Event]]
    ) -> list[tuple[EventChange, Event]]:
        """Drop closed date-change cycles only when one current field confirms them.

        Both starts_at and ends_at are recorded as ``schedule``. Keep a
        connected group when both current fields occur in it, since that can
        represent two real changes with crossing values.
        """

        by_event: dict[int, list[EventChange]] = {}
        events: dict[int, Event] = {}
        for change, event in pairs:
            if change.change_type == "schedule":
                by_event.setdefault(event.id, []).append(change)
                events[event.id] = event
        suppressed: list[EventChange] = []
        for event_id, changes in by_event.items():
            event = events[event_id]
            current = [
                _as_utc(value).isoformat()
                for value in (event.starts_at, event.ends_at)
                if value is not None
            ]
            remaining = changes.copy()
            while remaining:
                values = {remaining[0].old_value, remaining[0].new_value}
                component: list[EventChange] = []
                while connected := [
                    change for change in remaining
                    if change.old_value in values or change.new_value in values
                ]:
                    for change in connected:
                        remaining.remove(change)
                        component.append(change)
                        values.update((change.old_value, change.new_value))
                if None in values:
                    continue
                balance: dict[str, int] = {}
                for change in component:
                    assert change.old_value is not None and change.new_value is not None
                    balance[change.old_value] = balance.get(change.old_value, 0) - 1
                    balance[change.new_value] = balance.get(change.new_value, 0) + 1
                oldest = min(
                    component,
                    key=lambda change: (_as_utc(change.observed_at), change.id or 0),
                )
                if (
                    all(delta == 0 for delta in balance.values())
                    and current.count(oldest.old_value) == 1
                    and not any(value in values for value in current if value != oldest.old_value)
                ):
                    suppressed.extend(component)
        if suppressed:
            mark_changes_digested(session, suppressed)
        suppressed_ids = {change.id for change in suppressed}
        return [(change, event) for change, event in pairs if change.id not in suppressed_ids]

    def _create_run(self, session: Session, now: datetime, changes: list[EventChange]) -> DigestRun:
        run = DigestRun(digest_date=_digest_date(now), started_at=now,
                        event_change_ids=[c.id for c in changes if c.id])
        session.add(run)
        # The run and its frozen delivery bodies must be committed together.
        session.flush()
        return run

    def _failed_carry(
        self, session: Session, digest_date: str, now: datetime
    ) -> tuple[list[DigestDelivery], list[EventChange], set[int]]:
        """Recover unsent frozen chunks from the newest unresolved failed day.

        All failed-run IDs are excluded from fresh rendering until their saved
        chunks have been recovered. A legacy chunk has no attribution, so its
        unsent copies conservatively depend on every unresolved ID in that run.
        """

        excluded: set[int] = set()
        selected: tuple[list[DigestDelivery], list[EventChange]] | None = None
        for prior in session.exec(
            select(DigestRun)
            .where(DigestRun.status == "failed", DigestRun.digest_date < digest_date)
            .order_by(DigestRun.digest_date.desc())
        ):
            pending = [
                change for change_id in prior.event_change_ids
                if (change := session.get(EventChange, change_id)) and change.digested_at is None
            ]
            if not pending:
                continue
            deliveries = list(session.exec(
                select(DigestDelivery)
                .where(DigestDelivery.digest_run_id == prior.id)
                .order_by(DigestDelivery.chunk_index)
            ))
            if not deliveries:
                # Nothing was frozen or sent; the pending changes can be rendered.
                continue
            self._sanitize_deliveries(session, prior, deliveries, now)
            uncertain_ids = self._uncertain_change_ids(session)
            self._mark_completed_changes(session, prior, deliveries)
            pending_ids = {change.id for change in pending if change.digested_at is None}
            unsent = [delivery for delivery in deliveries if not delivery.sent_at and delivery.body
                      and delivery.outcome not in {"unknown", "in_flight"}
                      and not set(delivery.event_change_ids if delivery.event_change_ids is not None
                                  else prior.event_change_ids) & uncertain_ids
                      and set(delivery.event_change_ids if delivery.event_change_ids is not None
                              else prior.event_change_ids) & pending_ids]
            if not unsent:
                prior.status = "unknown" if uncertain_ids.intersection(prior.event_change_ids) else (
                    "suppressed" if any(not delivery.body for delivery in deliveries) else "sent")
                prior.completed_at = now
                session.add(prior)
                session.commit()
                continue
            allowed = {change.id for change, event in self._run_pairs(session, prior)
                       if self._notification_allowed(session, event, change, now)}
            # Freeze only IDs actually represented by a carryable chunk. A
            # mixed chunk overlapping an unknown ID cannot be resent, but its
            # other IDs may be safely rendered afresh on their own.
            carried_ids = {change_id for delivery in unsent for change_id in (
                delivery.event_change_ids if delivery.event_change_ids is not None else prior.event_change_ids
            )}
            pending = [change for change in pending if change.id in allowed & carried_ids
                       and change.id not in uncertain_ids and change.digested_at is None]
            if not pending:
                # Invalid IDs remain undigested for future factual verification,
                # but cannot keep already-recovered frozen valid bodies alive.
                prior.status, prior.completed_at = "suppressed", now
                session.add(prior)
                session.commit()
                continue
            excluded.update(change.id for change in pending if change.id is not None)
            if unsent and selected is None:
                selected = (unsent, pending)
        if selected:
            return selected[0], selected[1], excluded
        return [], [], excluded

    @staticmethod
    def _uncertain_change_ids(session: Session) -> set[int]:
        ids: set[int] = set()
        for delivery in session.exec(select(DigestDelivery).where(
            DigestDelivery.outcome.in_(["in_flight", "unknown"])
        )):
            run = session.get(DigestRun, delivery.digest_run_id)
            ids.update(delivery.event_change_ids if delivery.event_change_ids is not None
                       else (run.event_change_ids if run else []))
        return ids

    @staticmethod
    def _mark_completed_changes(
        session: Session, run: DigestRun, deliveries: list[DigestDelivery]
    ) -> None:
        if not deliveries or any(delivery.event_change_ids is None for delivery in deliveries):
            # Legacy attribution is unknowable unless every saved chunk succeeds.
            if deliveries and all(delivery.sent_at for delivery in deliveries):
                mark_changes_digested(session, [change for change, _ in DigestService._run_pairs(session, run)])
            return
        required: dict[int, list[DigestDelivery]] = {}
        for delivery in deliveries:
            for change_id in delivery.event_change_ids or []:
                required.setdefault(change_id, []).append(delivery)
        completed = [
            change for change_id, chunks in required.items()
            if all(chunk.sent_at for chunk in chunks)
            and change_id not in DigestService._uncertain_change_ids(session)
            and (change := session.get(EventChange, change_id))
            and change.digested_at is None
        ]
        if completed:
            mark_changes_digested(session, completed)

    def _deliveries(
        self, session: Session, run: DigestRun,
        grouped: list[tuple[Event, list[EventChange]]],
        carry: list[DigestDelivery] | None = None,
        carry_ids: list[int] | None = None,
    ) -> list[DigestDelivery]:
        deliveries = list(session.exec(select(DigestDelivery).where(DigestDelivery.digest_run_id == run.id).order_by(DigestDelivery.chunk_index)).all())
        if deliveries:
            return deliveries
        frozen = [
            (delivery.body, delivery.event_change_ids if delivery.event_change_ids is not None else carry_ids or [])
            for delivery in (carry or [])
        ]
        chunks = frozen + (_digest_chunks(grouped) if grouped else [])
        deliveries = [
            DigestDelivery(digest_run_id=run.id, chunk_index=index, body=body, event_change_ids=ids)
            for index, (body, ids) in enumerate(chunks)
        ]
        session.add_all(deliveries)
        session.commit()
        return deliveries

    async def _resume(
        self, session: Session, run: DigestRun, grouped: list[tuple[Event, list[EventChange]]],
        now: datetime, carry: list[DigestDelivery] | None = None,
        carry_ids: list[int] | None = None,
    ) -> dict[str, object]:
        event_count = len({event.id for change, event in self._run_pairs(session, run)
                           if self._notification_allowed(session, event, change, now)})
        if run.status == "sent":
            return {"status": "already_sent", "events": event_count, "chunks": 0}
        deliveries = self._deliveries(session, run, grouped, carry, carry_ids)
        # A process can stop after Telegram accepted a request and before its
        # confirmation was saved. Such attempts must never be sent again.
        for delivery in deliveries:
            if delivery.outcome == "in_flight":
                delivery.outcome = "unknown"
                delivery.error = "Telegram acceptance could not be confirmed after restart"
                session.add(delivery)
        session.commit()
        self._sanitize_deliveries(session, run, deliveries, now)
        self._mark_completed_changes(session, run, deliveries)
        sent = failures = 0
        for delivery in deliveries:
            if not delivery.body or delivery.sent_at or delivery.outcome == "unknown" or delivery.attempt_count >= MAX_DELIVERY_ATTEMPTS or (
                delivery.next_attempt_at and _as_utc(delivery.next_attempt_at) > now
            ):
                continue
            if set(delivery.event_change_ids if delivery.event_change_ids is not None
                   else run.event_change_ids) & self._uncertain_change_ids(session):
                continue
            delivery.outcome, delivery.attempt_started_at = "in_flight", now
            delivery.attempt_count += 1
            session.add(delivery)
            session.commit()
            try:
                delivery.telegram_message_id = await self.sender.send(delivery.body)  # type: ignore[union-attr]
                delivery.sent_at, delivery.error, delivery.next_attempt_at = now, None, None
                delivery.outcome = "confirmed"
                sent += 1
            except (UnknownDeliveryError, httpx.ReadTimeout, httpx.WriteTimeout, httpx.ReadError, httpx.WriteError):
                delivery.outcome, delivery.error, delivery.next_attempt_at = (
                    "unknown", "Telegram acceptance could not be confirmed", None)
                failures += 1
            except (httpx.HTTPError, RuntimeError) as error:
                delivery.outcome = "failed"
                delivery.error = str(error)
                delivery.next_attempt_at = now + timedelta(minutes=min(60, 2 ** delivery.attempt_count))
                failures += 1
            except Exception:
                delivery.outcome, delivery.error, delivery.next_attempt_at = (
                    "unknown", "Telegram acceptance could not be confirmed", None)
                failures += 1
            session.add(delivery)
            session.commit()
            self._mark_completed_changes(session, run, deliveries)
            # A discovery refresh can commit while the Telegram request is
            # in flight. Recheck remaining chunks against the latest rows.
            self._sanitize_deliveries(session, run, deliveries, now)
        uncertain_ids = self._uncertain_change_ids(session)
        pending = [d for d in deliveries if not d.sent_at and d.body and d.outcome != "unknown"
                   and not set(d.event_change_ids if d.event_change_ids is not None
                               else run.event_change_ids) & uncertain_ids]
        if pending:
            if all(delivery.attempt_count >= MAX_DELIVERY_ATTEMPTS for delivery in pending):
                # Permanent failure: leave the underlying EventChanges un-digested so
                # they roll into the next day's digest instead of being silently dropped.
                run.status, run.completed_at = "failed", now
                session.add(run)
                session.commit()
                return {
                    "status": "failed",
                    "events": event_count,
                    "chunks": len(deliveries),
                    "sent": sent,
                    "failures": failures,
                }
            run.status = "partial"
            session.add(run)
            session.commit()
            return {"status": "partial", "events": event_count, "chunks": len(deliveries), "sent": sent, "failures": failures}
        if any(delivery.outcome == "unknown" for delivery in deliveries):
            run.status, run.completed_at = "unknown", now
            session.add(run)
            session.commit()
            return {"status": "unknown", "events": event_count, "chunks": len(deliveries), "sent": sent}
        if deliveries and all(not delivery.body and not delivery.sent_at for delivery in deliveries):
            run.status, run.completed_at = "suppressed", now
            session.add(run)
            session.commit()
            return {"status": "suppressed", "events": 0, "chunks": 0, "sent": 0}
        run.status, run.completed_at = "sent", now
        session.add(run)
        self._mark_completed_changes(session, run, deliveries)
        session.commit()
        return {"status": "sent", "events": event_count, "chunks": len(deliveries), "sent": sent}

    async def _send_daily_digest_locked(self, now: datetime) -> dict[str, object]:
        with self.session_factory() as session:
            self._retain_committed_entities(session)
            revalidate_notification_policy(session, self.config, now, organizers=self.organizers)
            if self.sender is None:
                return {"status": "not_configured", "events": 0, "chunks": 0}
            digest_date = _digest_date(now)
            unfinished = self._oldest_unfinished(session)
            if unfinished:
                return await self._resume(
                    session,
                    unfinished,
                    self._group([
                        (change, event) for change, event in self._run_pairs(session, unfinished)
                        if change.digested_at is None and self._notification_allowed(session, event, change, now)
                    ], self.limit, now),
                    now,
                )
            current_run = self._run_for_date(session, digest_date)
            if current_run and current_run.status == "sent":
                return {"status": "already_sent", "events": 0, "chunks": 0}
            if current_run and current_run.status == "suppressed":
                return {"status": "suppressed", "events": 0, "chunks": 0}
            if current_run and current_run.status == "failed":
                return {"status": "failed", "events": 0, "chunks": 0}
            if current_run and current_run.status in {"silent", "unknown"}:
                return {"status": current_run.status, "events": 0, "chunks": 0}
            carry, carried_changes, excluded = self._failed_carry(session, digest_date, now)
            excluded.update(self._uncertain_change_ids(session))
            pairs = [(change, event) for change, event in pending_changes(session, now, config=self.config, organizers=self.organizers) if change.id not in excluded]
            pairs = self._suppress_equivalent_registration_urls(session, pairs)
            pairs = self._suppress_reverted_formats(session, pairs)
            pairs = self._suppress_reverted_registration_states(session, pairs, now)
            pairs = self._suppress_reverted_schedules(session, pairs)
            carried_event_ids = {change.event_id for change in carried_changes}
            carried_formats = frozenset(
                event.format == "online" for event_id in carried_event_ids
                if (event := session.get(Event, event_id)) is not None
            )
            grouped = self._group(pairs, max(0, self.limit - len(carried_event_ids)), now,
                                  carried_formats=carried_formats)
            selected = [change for _, changes in grouped for change in changes]
            if not selected and not carry:
                run = current_run or self._create_run(session, now, [])
                run.status, run.started_at, run.completed_at = "silent", now, now
                session.add(run)
                session.commit()
                return {"status": "silent", "events": 0, "chunks": 0}
            run = current_run or self._create_run(session, now, carried_changes + selected)
            return await self._resume(
                session, run, grouped, now, carry,
                [change.id for change in carried_changes if change.id is not None],
            )

    def _sanitize_deliveries(self, session: Session, run: DigestRun,
                             deliveries: list[DigestDelivery], now: datetime) -> None:
        """Refresh frozen chunks that contain invalid or already delivered changes."""

        pairs = self._run_pairs(session, run)
        allowed = {change.id for change, event in pairs
                   if change.digested_at is None and self._notification_allowed(session, event, change, now)}
        uncertain_ids = self._uncertain_change_ids(session)
        unsent = [delivery for delivery in deliveries if not delivery.sent_at and delivery.body
                  and delivery.outcome not in {"unknown", "in_flight"}
                  and not set(delivery.event_change_ids if delivery.event_change_ids is not None
                              else run.event_change_ids) & uncertain_ids]
        invalid = any(set(delivery.event_change_ids if delivery.event_change_ids is not None
                          else run.event_change_ids) - allowed for delivery in unsent)
        attributed_ids = {change_id for delivery in unsent for change_id in (
            delivery.event_change_ids if delivery.event_change_ids is not None else run.event_change_ids
        )}
        events = {event.id: event for change, event in pairs if change.id in attributed_ids & allowed}
        reversals = {(change.event_id, change.change_type, change.new_value, change.old_value)
                     for change, _ in pairs if change.id in attributed_ids}
        moves = session.exec(select(EventChange).where(
            EventChange.event_id.in_(events), EventChange.change_type.in_(["venue", "schedule"]),
            EventChange.id > max(run.event_change_ids, default=0),
        )).all() if events else []
        moved = any(
            (change.event_id, change.change_type, change.old_value, change.new_value) not in reversals
            or not _previous_location_allowed(events[change.event_id], change, self.config)
            for change in moves
        )
        if not (invalid or moved or self.config.policy.travel_windows):
            return
        ids = {change_id for delivery in unsent for change_id in (
            delivery.event_change_ids if delivery.event_change_ids is not None else run.event_change_ids
        )}
        valid = [(change, event) for change, event in pairs
                 if change.id in ids & allowed]
        chunks = _digest_chunks(self._group(valid, len({event.id for _, event in valid}), now)) if valid else []
        for index, delivery in enumerate(unsent):
            updated = chunks[index] if index < len(chunks) else ("", [])
            if (delivery.body, delivery.event_change_ids) == updated:
                continue
            previous_ids = delivery.event_change_ids if delivery.event_change_ids is not None else run.event_change_ids
            membership_changed = set(previous_ids) != set(updated[1])
            delivery.body, delivery.event_change_ids = updated
            delivery.error = "Revalidated notification policy"
            if membership_changed:
                delivery.attempt_count, delivery.next_attempt_at = 0, None
            session.add(delivery)
        next_index = max((delivery.chunk_index for delivery in deliveries), default=-1) + 1
        for index, (body, change_ids) in enumerate(chunks[len(unsent):]):
            delivery = DigestDelivery(digest_run_id=run.id, chunk_index=next_index + index,
                                      body=body, event_change_ids=change_ids)
            session.add(delivery)
            deliveries.append(delivery)
        session.commit()

    async def send_daily_digest(self, now: datetime | None = None) -> dict[str, object]:
        now = _as_utc(now or utcnow())
        async with self._delivery_lock:
            return await self._send_daily_digest_locked(now)

    async def resume_or_catch_up(self, now: datetime | None = None, digest_hour_ist: int = 9) -> dict[str, object]:
        now = _as_utc(now or utcnow())
        async with self._delivery_lock:
            if now.astimezone(IST).hour >= digest_hour_ist:
                return await self._send_daily_digest_locked(now)
            with self.session_factory() as session:
                self._retain_committed_entities(session)
                unfinished = self._oldest_unfinished(session)
            if unfinished:
                return await self._send_daily_digest_locked(now)
            return {"status": "not_due", "events": 0, "chunks": 0}


def make_digest_service(settings: Settings, session_factory, client: httpx.AsyncClient, limit: int, *,
                        config: FileConfig | None = None, organizers: OrganizersRegistry | None = None) -> DigestService:
    sender = TelegramHTTPClient(settings.telegram_bot_token, settings.telegram_chat_id, client) if settings.telegram_bot_token and settings.telegram_chat_id else None
    return DigestService(session_factory, sender, limit, config=config, organizers=organizers)
