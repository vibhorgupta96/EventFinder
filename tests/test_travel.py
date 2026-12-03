from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from eventfinder.config import (
    FileConfig,
    PolicyConfig,
    SourcesRegistry,
    TravelWindow,
    get_sources_registry,
)
from eventfinder.domain import EventFormat, RegistrationState
from eventfinder.location import discovery_region_active, local_region_decision
from eventfinder.migrations import upgrade_database
from eventfinder.models import DigestDelivery, DigestRun, Event, EventChange, EventSource
from eventfinder.policy import assess_candidate
from eventfinder.repository import upsert_candidate
from eventfinder.service import DiscoveryService
from eventfinder.sources import parse_event_page
from eventfinder.telegram import DigestService
from eventfinder.urls import URLSafety
from eventfinder.web import create_app
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlmodel import Session, select

NOW = datetime(2031, 1, 5, 2, tzinfo=UTC)
FIXTURES = Path(__file__).parent / "fixtures" / "travel"


def _at(day, hour=12, minute=0):
    return datetime(2031, 1, day, hour, minute, tzinfo=UTC)


@pytest.fixture
def travel(config):
    return FileConfig.model_validate({
        **config.model_dump(),
        "policy": {
            **config.policy.model_dump(),
            "travel_windows": [{"start_date": "2031-01-08", "end_date": "2031-01-28", "region": "delhi_ncr"}],
        },
    })


@pytest.mark.parametrize(("start", "region"), [
    (_at(7, 18, 29), "bengaluru"),
    (_at(7, 18, 30), "delhi_ncr"),
    (_at(28, 18, 29), "delhi_ncr"),
    (_at(28, 18, 30), "bengaluru"),
])
def test_ist_cutovers(travel, start, region):
    for city, expected in (("BLR", "bengaluru"), ("Greater Noida", "delhi_ncr")):
        assert (local_region_decision(travel.policy, city, None, start, None)[1] is None) == (region == expected)


@pytest.mark.parametrize("venue", ["New Delhi", "Delhi", "Gurugram", "Gurgaon", "Noida",
                                   "Greater Noida", "Ghaziabad", "Faridabad"])
def test_ncr_whole_city_aliases(travel, venue):
    assert local_region_decision(travel.policy, None, f"Tech Centre, {venue}", _at(10), None) == ("delhi_ncr", None)
    assert local_region_decision(travel.policy, None, f"Old{venue}ville", _at(10), None)[1]


def test_intervals_and_discovery_horizon(travel, config):
    policy = travel.policy
    assert local_region_decision(policy, "Bangalore", None, _at(6), _at(7, 18, 30))[1] is None
    assert local_region_decision(policy, "Bangalore", None, _at(6), _at(7, 18, 31))[1]
    assert local_region_decision(policy, "Bangalore", None, _at(6), _at(30))[1]
    assert local_region_decision(policy, "Delhi", None, _at(10), _at(28, 18, 30))[1] is None
    assert local_region_decision(policy, "Delhi", None, _at(10), _at(28, 18, 31))[1]
    assert local_region_decision(policy, "Delhi", None, None, None)[1]
    assert local_region_decision(policy, "Delhi", "Tech Centre, Bengaluru", _at(10), None)[1]
    assert local_region_decision(policy, "Jaipur", "Delhi Public School", _at(10), None)[1]
    assert local_region_decision(policy, None, "Delhi Public School, Jaipur", _at(10), None)[1]
    assert local_region_decision(policy, "Delhi", None, _at(10), None, country="US")[1]
    assert discovery_region_active("delhi_ncr", policy, NOW)
    assert not discovery_region_active("delhi_ncr", policy, _at(28, 18, 30))
    assert not discovery_region_active("delhi_ncr", config.policy, NOW)
    assert local_region_decision(config.policy, "Bengaluru", None, _at(10), None)[1] is None


def test_itinerary_validation():
    visit = {"start_date": "2031-01-08", "end_date": "2031-01-28", "region": "delhi_ncr"}
    with pytest.raises(ValidationError, match="must not follow"):
        TravelWindow.model_validate({**visit, "start_date": "2031-01-29"})
    with pytest.raises(ValidationError, match="delhi_ncr"):
        TravelWindow.model_validate({**visit, "region": "unknown"})
    with pytest.raises(ValidationError, match="must not overlap"):
        PolicyConfig(travel_windows=[visit, {**visit, "start_date": "2031-01-28", "end_date": "2031-01-31"}])


@pytest.mark.asyncio
async def test_hybrid_requires_attendance_evidence(candidate, travel, organizers):
    candidate.starts_at = _at(10)
    candidate.format = EventFormat.HYBRID
    candidate.organizer = "Delhi AI Organizers"
    candidate.description = "A workshop on AI engineering organized by the Delhi chapter."
    candidate.city, candidate.venue = None, "Tech Centre"
    assert (await assess_candidate(candidate, travel, organizers, now=NOW)).status == "rejected"
    candidate.venue = "Tech Centre, Gurgaon"
    assert (await assess_candidate(candidate, travel, organizers, now=NOW)).status == "eligible"


@pytest.mark.asyncio
async def test_trusted_online_and_conflicting_structured_locations(travel, organizers):
    url = "https://developer.microsoft.com/en-us/reactor/events/debugging/"
    node = {
        "@type": "Event", "name": "Debugging OpenTelemetry span propagation",
        "description": "A technical talk on how to debug OpenTelemetry context across a gRPC service.",
        "startDate": _at(10).isoformat(), "eventAttendanceMode": "https://schema.org/OnlineEventAttendanceMode",
        "organizer": {"name": "Microsoft Reactor"}, "offers": {"price": 0},
    }

    def parse():
        return parse_event_page(f'<script type="application/ld+json">{json.dumps(node)}</script>',
                                url, "microsoft_reactor", NOW, platform="official")[0]

    assert (await assess_candidate(parse(), travel, organizers, now=NOW)).status == "eligible"
    node["eventAttendanceMode"] = "https://schema.org/MixedEventAttendanceMode"
    node["location"] = [
        {"@type": "VirtualLocation"},
        {"@type": "Place", "name": "Tech Centre", "address": {"addressLocality": "Noida"}},
        {"@type": "Place", "name": "Tech Park", "address": {"addressLocality": "Bengaluru"}},
    ]
    assert (await assess_candidate(parse(), travel, organizers, now=NOW)).status == "rejected"


class Sender:
    def __init__(self):
        self.bodies = []

    async def send(self, body):
        self.bodies.append(body)
        return str(len(self.bodies))


def _candidate(base, title, day, city, **updates):
    return base.model_copy(update={
        "title": title, "canonical_url": "https://events.example.test/" + title.casefold().replace(" ", "-"),
        "city": city, "venue": f"Tech Centre, {city}", "starts_at": _at(day),
        **updates,
    })


@pytest.mark.asyncio
async def test_discovery_web_and_fresh_digest_agree(tmp_path, monkeypatch, candidate, config, travel, organizers):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz)

    listing_url = "https://luma.com/noida-tech-calendar"

    class SearchFixture:
        def __init__(self, **kwargs):
            pass

        def text(self, query, **kwargs):
            assert query == "Luma Delhi developer workshop"
            return [{"href": listing_url}]

    requests = []

    def handler(request):
        requests.append(str(request.url))
        pages = {"/noida-tech-calendar": "noida_listing.html", "/noida-ai": "noida_detail.html"}
        return httpx.Response(200, text=(
            "User-agent: *\nAllow: /" if request.url.path == "/robots.txt" else
            (FIXTURES / pages[request.url.path]).read_text()
        ))

    async def resolver(hostname):
        assert hostname == "luma.com"
        return ["93.184.216.34"]

    monkeypatch.setattr("eventfinder.sources.DDGS", SearchFixture)
    monkeypatch.setattr("eventfinder.sources.datetime", FrozenDateTime)
    monkeypatch.setattr("eventfinder.service.datetime", FrozenDateTime)
    registry = SourcesRegistry(sources=[
        definition.model_copy(update={"rate_limit_seconds": 0})
        for definition in get_sources_registry().sources if definition.name == "luma_delhi_ncr_search"
    ])
    database_url = f"sqlite:///{tmp_path / 'travel.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False, file_config=travel, clock=lambda: NOW)

    def session_factory():
        return Session(app.state.engine)

    with session_factory() as session:
        for item, rules in (
            (_candidate(candidate, "Bengaluru trip workshop", 10, "Bengaluru"), config),
            (_candidate(candidate, "Bengaluru return workshop", 30, "Bengaluru"), config),
            (_candidate(candidate, "Delhi outside trip", 30, "Delhi"), travel),
            (_candidate(candidate, "Delhi sold out", 10, "Delhi", registration_state=RegistrationState.SOLD_OUT), travel),
        ):
            upsert_candidate(session, item, await assess_candidate(item, rules, organizers, now=NOW), rules, now=NOW)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        discovery = DiscoveryService(session_factory, travel, registry, organizers, client, safety=URLSafety(resolver))
        assert (await discovery.run_discovery(force=True))["accepted"] == 1
    assert requests == ["https://luma.com/robots.txt", listing_url, "https://luma.com/noida-ai"]

    titles = {"Noida AI Workshop", "Bengaluru return workshop"}
    with TestClient(app) as client:
        results = client.get("/api/events", params={"section": "local"}).json()["events"]
        assert {row["title"] for row in results} == titles
        noida = next(row for row in results if row["city"] == "Noida")
        assert (noida["venue"], noida["price_status"]) == ("Sector 62 Tech Centre", "free")
        assert [row["title"] for row in client.get("/api/events", params={"section": "bengaluru"}).json()["events"]] == [
            "Bengaluru return workshop"
        ]
        dashboard = client.get("/").text
        assert "Local events" in dashboard
        assert all(title in dashboard for title in titles)
        assert "Bengaluru trip workshop" not in dashboard
    sender = Sender()
    result = await DigestService(session_factory, sender, config=travel, organizers=organizers).send_daily_digest(NOW)
    assert result["events"] == 2
    assert all(title in sender.bodies[0] for title in titles)
    assert not any(title in sender.bodies[0] for title in ("Bengaluru trip workshop", "Delhi outside trip", "Delhi sold out"))


@pytest.mark.asyncio
@pytest.mark.parametrize("run_status", ["partial", "failed"])
async def test_saved_digest_revalidates_moves_and_restores_ncr(session, candidate, config, travel, organizers, run_status):
    blr = _candidate(candidate, "Bengaluru rescheduled workshop", 30, "Bengaluru")
    ncr = _candidate(candidate, "Retained NCR workshop", 12, "Noida")
    entries = []
    for item in (blr, ncr):
        event, changes, _ = upsert_candidate(
            session, item, await assess_candidate(item, config, organizers, now=NOW), config, now=NOW
        )
        entries.append((event.id, changes[0].id))
    assert session.get(Event, entries[1][0]).status == "rejected"
    run = DigestRun(digest_date="2031-01-04", status=run_status, started_at=NOW - timedelta(hours=4),
                    event_change_ids=[change_id for _, change_id in entries])
    session.add(run)
    session.flush()
    session.add(DigestDelivery(digest_run_id=run.id, chunk_index=0, body="Frozen mix including the Bengaluru workshop",
                               event_change_ids=run.event_change_ids, attempt_count=1))
    session.commit()

    changed = blr.model_copy(update={"starts_at": _at(10)})
    event, _, created = upsert_candidate(
        session, changed, await assess_candidate(changed, travel, organizers, now=NOW), travel, now=NOW
    )
    assert not created and event.id == entries[0][0]
    sender = Sender()
    result = await DigestService(lambda: session, sender, config=travel, organizers=organizers).send_daily_digest(NOW)
    assert (result["status"], result["events"]) == ("sent", 1)
    assert len(sender.bodies) == 1 and ncr.title in sender.bodies[0] and blr.title not in sender.bodies[0]
    assert session.get(Event, entries[1][0]).status == "eligible"
    assert session.get(EventChange, entries[1][1]).digested_at is not None
    assert len(session.exec(select(Event).where(Event.canonical_url == blr.canonical_url)).all()) == 1


@pytest.mark.asyncio
async def test_read_only_activation_filters_before_pagination(session, candidate, config, travel, organizers):
    blocked = _candidate(candidate, "High scoring Bengaluru workshop", 10, "Bengaluru")
    restored = _candidate(candidate, "Legacy NCR workshop", 11, "Noida")
    home = _candidate(candidate, "Home workshop after trip", 30, "Bengaluru")
    expired_deadline = _candidate(candidate, "Closed deadline workshop", 12, "Noida")
    ambiguous = _candidate(candidate, "Conflicting venues workshop", 13, "Noida")
    ids = {}
    for item, policy in [(blocked, config), (restored, config), (home, config),
                         (expired_deadline, travel), (ambiguous, travel)]:
        item.source_url = item.canonical_url
        event, _, _ = upsert_candidate(
            session, item, await assess_candidate(item, policy, organizers, now=NOW), policy, now=NOW
        )
        ids[item.title] = event.id
    session.get(Event, ids[blocked.title]).score = 100
    session.get(Event, ids[restored.title]).relevance_reason = "Not Bengaluru or trusted global online"
    session.get(Event, ids[expired_deadline.title]).registration_deadline = NOW - timedelta(hours=1)
    source = session.exec(select(EventSource).where(EventSource.event_id == ids[ambiguous.title])).one()
    source.observed_at = NOW
    source.evidence = {"event": {"location": [
        {"@type": "Place", "address": {"addressLocality": "Noida"}},
        {"@type": "Place", "address": {"addressLocality": "Bengaluru"}},
    ]}}
    session.commit()
    travel.policy.dashboard_limit = 1
    app = create_app(database_url=str(session.get_bind().url), start_scheduler=False, file_config=travel, clock=lambda: NOW)
    with TestClient(app) as client:
        for section in ("upcoming", "local"):
            page = client.get("/api/events", params={"section": section}).json()
            assert page["next_offset"] == 1
            next_page = client.get("/api/events", params={"section": section, "offset": 1}).json()
            assert next_page["next_offset"] is None
            assert {row["title"] for row in page["events"] + next_page["events"]} == {restored.title, home.title}
    session.expire_all()
    assert session.get(Event, ids[restored.title]).status == "rejected"
    assert session.get(Event, ids[blocked.title]).status == "eligible"


@pytest.mark.asyncio
async def test_frozen_schedule_reversal_rebuilds_stale_travel_date(session, candidate, config, travel, organizers):
    old = _candidate(candidate, "Bengaluru moving workshop", 30, "Bengaluru")
    moved = old.model_copy(update={"starts_at": _at(10)})
    for item, stamp in ((old, NOW - timedelta(days=2)), (moved, NOW - timedelta(days=1))):
        event, changes, _ = upsert_candidate(
            session, item, await assess_candidate(item, config, organizers, now=stamp), config, now=stamp
        )
    schedule = changes[0]
    run = DigestRun(digest_date="2031-01-04", status="partial", started_at=NOW - timedelta(hours=4),
                    event_change_ids=[schedule.id])
    session.add(run)
    session.flush()
    session.add(DigestDelivery(digest_run_id=run.id, chunk_index=0, body="Bengaluru workshop on 10 Jan",
                               event_change_ids=[schedule.id]))
    session.commit()
    event, _, _ = upsert_candidate(
        session, old, await assess_candidate(old, travel, organizers, now=NOW), travel, now=NOW
    )
    sender = Sender()
    assert (await DigestService(lambda: session, sender, config=travel).send_daily_digest(NOW))["status"] == "sent"
    assert len(sender.bodies) == 1
    assert "30 Jan" in sender.bodies[0] and "10 Jan" not in sender.bodies[0]
