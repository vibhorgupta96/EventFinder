from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from eventfinder.config import SourceDefinition
from eventfinder.discovery_store import (
    get_cursor,
    list_calendars,
    mark_calendar_attempt,
    upsert_calendar,
)
from eventfinder.domain import EventCandidate
from eventfinder.models import Event, EventSource
from eventfinder.service import (
    DiscoveryService,
    _auto_calendar_definition,
    _refresh_definition,
    _refresh_origin,
)
from eventfinder.sources import SourceFetchError
from eventfinder.urls import URLSafety

NOW = datetime.now(UTC)


def test_search_profile_refresh_clears_search_only_detail_options(candidate):
    definition = SourceDefinition(
        name="meetup_bengaluru_search",
        adapter="search",
        platform="meetup",
        query="Bengaluru AI meetup",
        allowed_domains=["meetup.com"],
        search_detail_pages=4,
    )
    refreshed = _refresh_definition(
        definition,
        Event(canonical_url=candidate.canonical_url, normalized_key="event", title="Event"),
    )
    assert refreshed.adapter == "public_page"
    assert refreshed.search_detail_pages == 0
    assert refreshed.registration_detail_domains == []


async def _public_resolver(_hostname: str) -> list[str]:
    return ["93.184.216.34"]


def _candidate(candidate: EventCandidate, *, url: str, **updates) -> EventCandidate:
    value = candidate.model_copy(deep=True)
    value.canonical_url = url
    value.source_url = url
    value.source_name = "luma_bengaluru_search"
    value.starts_at = NOW + timedelta(days=8)
    value.description = "Build and code an AI agent with Python."
    value.title = "Bengaluru AI Hackathon"
    value.city = "Bengaluru"
    value.topics = ["AI", "Python", "hackathon"]
    value.evidence.source_name = value.source_name
    value.evidence.source_url = url
    value.evidence.observed_at = NOW
    for key, item in updates.items():
        setattr(value, key, item)
    return value


def _hint(slug: str, event_url: str) -> dict[str, str]:
    return {
        "url": f"https://luma.com/{slug}",
        "event_url": event_url,
        "source_url": event_url,
        "parser": "luma:embedded_calendar",
    }


def _service(session, config, organizers, monkeypatch) -> DiscoveryService:
    service = DiscoveryService(
        lambda: session,
        config,
        type("Registry", (), {"sources": []})(),
        organizers,
        None,  # These unit tests replace the only network method before use.
        safety=URLSafety(_public_resolver),
    )
    return service


@pytest.mark.asyncio
async def test_only_relevant_upcoming_bengaluru_events_can_discover_calendars(
    session, candidate, config, organizers, monkeypatch
):
    service = _service(session, config, organizers, monkeypatch)
    definition = SourceDefinition(
        name="luma_bengaluru_search",
        adapter="search",
        platform="luma",
        query="Luma Bengaluru hackathon",
        allowed_domains=["luma.com"],
        discover_calendars=True,
    )
    relevant = _candidate(candidate, url="https://luma.com/eventaaa")
    irrelevant = _candidate(
        candidate,
        url="https://luma.com/eventbbb",
        title="Bengaluru networking dinner",
        description="A casual social gathering.",
        topics=[],
    )
    foreign = _candidate(
        candidate,
        url="https://luma.com/eventccc",
        city="Singapore",
        venue="Singapore",
    )
    missing_time = _candidate(
        candidate,
        url="https://luma.com/eventddd",
        starts_at=None,
    )
    calls: list[str] = []

    async def verify(_calendar_url: str, event_url: str) -> bool:
        calls.append(event_url)
        return True

    monkeypatch.setattr(service, "_calendar_links_event", verify)
    admitted, rejected, capacity_rejected = await service._persist_verified_calendar_hints(
        definition,
        [
            _hint("calendarone", relevant.canonical_url),
            _hint("calendartwo", irrelevant.canonical_url),
            _hint("calendartri", foreign.canonical_url),
            _hint("calendarfour", missing_time.canonical_url),
        ],
        {item.canonical_url: item for item in (relevant, irrelevant, foreign, missing_time)},
    )

    assert (admitted, rejected, capacity_rejected) == (1, 3, 0)
    assert calls == [relevant.canonical_url]
    calendars = list_calendars(session)
    assert len(calendars) == 1
    assert calendars[0].discovered_from == relevant.canonical_url
    assert calendars[0].parent_source == definition.name
    assert calendars[0].enabled is True


@pytest.mark.asyncio
async def test_calendar_verification_network_attempts_are_bounded_even_on_failure(
    session, candidate, config, organizers, monkeypatch
):
    service = _service(session, config, organizers, monkeypatch)
    definition = SourceDefinition(
        name="luma_bengaluru_search",
        adapter="search",
        platform="luma",
        query="Luma Bengaluru hackathon",
        allowed_domains=["luma.com"],
        discover_calendars=True,
    )
    event = _candidate(candidate, url="https://luma.com/eventaaa")
    calls: list[str] = []

    async def reject(_calendar_url: str, event_url: str) -> bool:
        calls.append(event_url)
        return False

    monkeypatch.setattr(service, "_calendar_links_event", reject)
    hints = [_hint(f"calendar{i:02d}", event.canonical_url) for i in range(10)]
    admitted, rejected, capacity_rejected = await service._persist_verified_calendar_hints(
        definition, hints, {event.canonical_url: event}
    )

    assert capacity_rejected == 0
    assert admitted == 0
    assert rejected == 10
    assert len(calls) == 3
    assert service._calendar_verification_budget == 0


def test_due_discovered_calendars_rotate_fairly_and_have_fixed_boundaries(
    session, config, organizers, monkeypatch
):
    for index in range(4):
        upsert_calendar(
            session,
            url=f"https://luma.com/calendar{index:02d}",
            event_url="https://luma.com/eventaaa",
            parent_source="luma_bengaluru_search",
            observed_at=NOW + timedelta(minutes=index),
        )
    calendars = list_calendars(session, limit=25)
    definition = _auto_calendar_definition(calendars[0])

    assert len(calendars) == 4
    assert definition.name.startswith("auto_luma_")
    assert definition.allowed_domains == ["luma.com"]
    assert definition.max_detail_pages == 4
    assert definition.rotate_details
    assert not definition.discover_calendars
    assert definition.cadence_hours == 6

    mark_calendar_attempt(session, calendars[0].url, NOW)
    ordered = list_calendars(session, limit=25)
    assert ordered[0].url != calendars[0].url


def test_legacy_luma_event_keeps_exact_page_refresh_origin(candidate):
    event_url = "https://luma.com/azuhrzuj"
    event = Event(
        canonical_url=event_url,
        normalized_key="cashfree sarvam buildathon 2026-11-21",
        title="Cashfree × Sarvam AI Buildathon",
        starts_at=NOW + timedelta(days=12),
        city="Bengaluru",
        format="in_person",
        event_type="hackathon",
        registration_state="open",
        registration_url=event_url,
    )
    source = EventSource(
        event_id=1,
        source_name="luma_sarvam",
        source_url=event_url,
        evidence={"parser": "json_ld", "event": {"url": event_url}},
        observed_at=NOW,
    )

    origin = _refresh_origin(event, [source], {})
    assert origin is not None
    assert origin[1].url == event_url
    assert origin[1].allowed_domains == ["luma.com"]

    other_source = source.model_copy(update={"source_name": "unknown_calendar"})
    assert _refresh_origin(event, [other_source], {}) is None


@pytest.mark.asyncio
async def test_unavailable_search_persists_query_cursor_for_a_new_service(
    session, config, organizers, monkeypatch
):
    service = _service(session, config, organizers, monkeypatch)
    definition = SourceDefinition(
        name="luma_bengaluru_search",
        adapter="search",
        platform="luma",
        query="Luma Bengaluru hackathon",
        search_queries=["Luma Bangalore workshop"],
        allowed_domains=["luma.com"],
    )
    cursors: list[int] = []

    class FailedSource:
        async def fetch(self):
            raise SourceFetchError(
                "all search providers unavailable",
                coverage={"next_cursor": 1, "provider_attempts": [{"status": "unavailable"}]},
            )

    def make_failed(_definition, *_args, discovery_cursor=0, **_kwargs):
        cursors.append(discovery_cursor)
        return FailedSource()

    monkeypatch.setattr("eventfinder.service.make_source", make_failed)
    assert (await service._run_source(definition)) == {"errors": 1}

    restarted = _service(session, config, organizers, monkeypatch)
    assert cursors == [0]
    assert get_cursor(session, definition.name) == 1
    assert restarted._discovered_source_definitions() == []


@pytest.mark.asyncio
async def test_auto_calendar_cycle_runs_at_most_three_oldest_due_entries(
    session, config, organizers, monkeypatch
):
    for index in range(5):
        upsert_calendar(
            session,
            url=f"https://luma.com/duecal{index:02d}",
            event_url="https://luma.com/eventaaa",
            parent_source="luma_bengaluru_search",
            observed_at=NOW + timedelta(minutes=index),
        )
    service = _service(session, config, organizers, monkeypatch)
    attempts: list[str] = []

    async def no_candidates(definition):
        attempts.append(definition.name)
        return {"fetched": 0, "accepted": 0, "review": 0, "rejected": 0, "errors": 0}

    monkeypatch.setattr(service, "_run_source", no_candidates)
    result = await service._run_discovered_calendars(force=False)

    assert result["sources"] == 3
    assert len(attempts) == 3
    attempted_rows = [row for row in list_calendars(session) if row.last_attempt_at]
    assert len(attempted_rows) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_source", [False, True])
async def test_discovered_calendar_events_use_dynamic_exact_event_refresh(
    session, candidate, config, organizers, legacy_source
):
    event_url = "https://luma.com/azuhrzuj" if legacy_source else "https://luma.com/futurehack"
    event_node = {
        "@type": "Event",
        "name": "Bengaluru AI Hackathon",
        "url": event_url,
        "description": "Build and code an AI agent with Python.",
        "startDate": (NOW + timedelta(days=8)).isoformat(),
        "eventAttendanceMode": "https://schema.org/OfflineEventAttendanceMode",
        "location": {"@type": "Place", "name": "Bengaluru", "address": {"addressLocality": "Bengaluru"}},
        "registrationStatus": "open",
        "offers": {"@type": "Offer", "price": 0, "priceCurrency": "USD"},
    }
    calendar = None
    if not legacy_source:
        calendar = upsert_calendar(
            session,
            url="https://luma.com/futurehackers",
            event_url=event_url,
            parent_source="luma_bengaluru_search",
            observed_at=NOW,
        )
    persisted = _candidate(candidate, url=event_url)
    persisted.source_name = calendar.source_name if calendar else "luma_sarvam"
    persisted.evidence.source_name = persisted.source_name
    persisted.evidence.facts = {"parser": "json_ld", "event": event_node}
    service = DiscoveryService(
        lambda: session,
        config,
        type("Registry", (), {"sources": []})(),
        organizers,
        httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200,
                    text="User-agent: *\nAllow: /\n" if request.url.path == "/robots.txt"
                    else '<script type="application/ld+json">'
                    + json.dumps(event_node)
                    + "</script>",
                    request=request,
                )
            )
        ),
        safety=URLSafety(_public_resolver),
    )
    try:
        assert await service._persist_candidate(session, persisted) == "eligible"
        first = await service.refresh_known_events()
        second = await service.refresh_known_events()
    finally:
        await service.client.aclose()

    assert first == {"refreshed": 1, "errors": 0, "skipped": 0}
    assert second == {"refreshed": 0, "errors": 0, "skipped": 0}
