from __future__ import annotations

from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

import httpx
import pytest
from eventfinder.config import SourceDefinition, SourcesRegistry, get_sources_registry
from eventfinder.discovery_store import mark_calendar_attempt, upsert_calendar
from eventfinder.migrations import upgrade_database
from eventfinder.models import Event, SourceRun
from eventfinder.policy import assess_candidate
from eventfinder.repository import finish_source_run, start_source_run, upsert_candidate
from eventfinder.web import create_app
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlmodel import Session, select


@pytest.mark.asyncio
async def test_read_only_dashboard_and_event_filters(tmp_path, candidate, config, organizers):
    database_url = f"sqlite:///{tmp_path / 'web.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    assessment = await assess_candidate(candidate, config, organizers)
    with Session(app.state.engine) as session:
        upsert_candidate(session, candidate, assessment)
    with TestClient(app) as client:
        dashboard = client.get("/")
        response = client.get("/api/events", params={"topic": "ai", "format": "in_person"})
        assert dashboard.status_code == 200
        assert "Bengaluru AI Systems Meetup" in dashboard.text
        assert response.status_code == 200
        assert response.json()["events"][0]["title"] == candidate.title
        assert client.post("/api/events").status_code == 405


def _dated_app(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'date-filter.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    day = datetime.now(UTC).date() + timedelta(days=10)
    midnight = datetime.combine(day, time.min, ZoneInfo("Asia/Kolkata"))
    times = {
        "before": midnight - timedelta(microseconds=1),
        "start": midnight,
        "middle": midnight + timedelta(hours=12),
        "last": midnight + timedelta(days=1, microseconds=-1),
        "next": midnight + timedelta(days=1),
    }
    with Session(app.state.engine) as session:
        for title, starts_at in times.items():
            session.add(Event(
                title=title, canonical_url=f"https://events.example.test/{title}",
                normalized_key=title, starts_at=starts_at, city="Bengaluru", price_text="Free admission", status="eligible",
            ))
        session.commit()
    return app, day, midnight


def test_date_filters_cover_the_entire_ist_day(tmp_path):
    app, day, _ = _dated_app(tmp_path)
    with TestClient(app) as client:
        response = client.get("/api/events", params={"start_after": day.isoformat(), "start_before": day.isoformat()})
    assert response.status_code == 200
    assert {event["title"] for event in response.json()["events"]} == {"start", "middle", "last"}


def test_aware_timestamp_filters_are_normalized_and_inclusive(tmp_path):
    app, _, midnight = _dated_app(tmp_path)
    timestamp = midnight.astimezone(ZoneInfo("America/Los_Angeles")).isoformat()
    with TestClient(app) as client:
        response = client.get("/api/events", params={"start_after": timestamp, "start_before": timestamp})
    assert response.status_code == 200
    assert [event["title"] for event in response.json()["events"]] == ["start"]


@pytest.mark.parametrize("value", ["not-a-date", "2026-02-30", "2026-10-12T18:00:00", "2026-10-12T18:00:00+25:00", "9999-12-31"])
def test_malformed_date_filter_returns_422(tmp_path, value):
    database_url = f"sqlite:///{tmp_path / 'bad-date.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with TestClient(app) as client:
        assert client.get("/api/events", params={"start_before": value}).status_code == 422


@pytest.mark.asyncio
async def test_healthz_reports_503_when_scheduler_and_priority_sources_are_stale(tmp_path):
    """With no scheduler running and no recorded source runs, the service is
    genuinely degraded, so /healthz must not lie by returning 200."""
    database_url = f"sqlite:///{tmp_path / 'healthz-degraded.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with TestClient(app) as client:
        health = client.get("/healthz")
    assert health.status_code == 503
    body = health.json()
    assert body["status"] == "degraded"
    assert body["scheduler"] is False


@pytest.mark.asyncio
async def test_healthz_returns_200_when_scheduler_and_priority_sources_are_healthy(tmp_path, monkeypatch):
    database_url = f"sqlite:///{tmp_path / 'healthz-healthy.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        for source in get_sources_registry().sources:
            if source.enabled and source.priority:
                run = start_source_run(session, source.name)
                finish_source_run(session, run, fetched_count=3, accepted_count=1)
    monkeypatch.setattr(type(app.state.scheduler), "running", property(lambda self: True))
    with TestClient(app) as client:
        health = client.get("/healthz")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"


@pytest.mark.parametrize(("total", "fresh", "expected"), [(10, 1, 503), (10, 5, 200), (11, 5, 503), (11, 6, 200), (1, 1, 200), (0, 0, 200)])
def test_healthz_requires_priority_source_quorum(tmp_path, monkeypatch, total, fresh, expected):
    definitions = [SourceDefinition(name=f"priority_{index}", adapter="public_page", url=f"https://source{index}.example.test/", priority=True) for index in range(total)]
    monkeypatch.setattr("eventfinder.web.get_sources_registry", lambda: SourcesRegistry(sources=definitions))
    database_url = f"sqlite:///{tmp_path / 'quorum.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        for source in definitions[:fresh]:
            run = start_source_run(session, source.name)
            finish_source_run(session, run, fetched_count=1)
    monkeypatch.setattr(type(app.state.scheduler), "running", property(lambda self: True))
    with TestClient(app) as client:
        response = client.get("/healthz")
    assert response.status_code == expected
    payload = response.json()
    assert payload["priority_sources_total"] == total
    assert payload["priority_sources_fresh"] == fresh
    assert payload["priority_sources_required"] == (total + 1) // 2
    assert len(payload["priority_sources"]) == total


def test_source_health_shows_missing_search_and_discovered_calendar_profiles(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'discovery-coverage.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        calendar = upsert_calendar(
            session,
            url="https://luma.com/newbuilders",
            event_url="https://luma.com/eventbuilders",
            parent_source="luma_bengaluru_search",
            observed_at=datetime.now(UTC),
        )
    with TestClient(app) as client:
        sources_response = client.get("/api/sources")
        health_response = client.get("/healthz")

    payload = sources_response.json()
    profiles = {item["source_name"]: item for item in payload["sources"]}
    assert sources_response.status_code == 200
    assert profiles["luma_bengaluru_search"]["status"] == "missing"
    assert profiles["luma_bengaluru_search"]["active"] is True
    assert profiles[calendar.source_name]["status"] == "missing"
    assert profiles[calendar.source_name]["calendar_url"] == calendar.url
    assert profiles[calendar.source_name]["calendar_parent_source"] == "luma_bengaluru_search"
    assert profiles[calendar.source_name]["calendar_discovered_from"] == "https://luma.com/eventbuilders"
    assert payload["discovery_coverage"]["status"] == "degraded"
    assert payload["discovery_coverage"]["calendar_status"] == "degraded"
    assert payload["discovery_coverage"]["organizer_calendar_queue"] == {
        "tracked": 1,
        "limit": 25,
        "due_now": 1,
        "due_next_cycle": 1,
        "deferred_by_budget": 0,
        "attempted": 0,
    }
    assert "discovery_coverage" in health_response.json()


def test_calendar_cooldown_limits_queue_to_calendars_due_now(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'calendar-cooldown.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    now = datetime.now(UTC)
    with Session(app.state.engine) as session:
        calendars = [
            upsert_calendar(
                session,
                url=f"https://luma.com/builders{index}",
                event_url=f"https://luma.com/event{index}",
                parent_source="luma_bengaluru_search",
                observed_at=now - timedelta(days=index),
            )
            for index in range(3)
        ]
        mark_calendar_attempt(session, calendars[0].url, now - timedelta(hours=2))
        mark_calendar_attempt(session, calendars[1].url, now - timedelta(hours=7))
    with TestClient(app) as client:
        coverage = client.get("/api/sources").json()["discovery_coverage"]

    queue = coverage["organizer_calendar_queue"]
    assert queue["tracked"] == 3
    assert queue["attempted"] == 2
    assert queue["due_now"] == 2
    assert queue["due_next_cycle"] == 2
    assert queue["deferred_by_budget"] == 0


def test_discovered_calendar_fetch_error_is_reflected_in_coverage_health(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'calendar-error.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        calendar = upsert_calendar(
            session,
            url="https://luma.com/builderserror",
            event_url="https://luma.com/eventerror",
            parent_source="luma_bengaluru_search",
            observed_at=datetime.now(UTC),
        )
        source_name, calendar_url = calendar.source_name, calendar.url
        run = start_source_run(session, calendar.source_name)
        finish_source_run(session, run, error="public calendar unavailable")
    with TestClient(app) as client:
        coverage = client.get("/api/sources").json()["discovery_coverage"]

    assert coverage["status"] == "degraded"
    assert coverage["calendar_status"] == "degraded"
    assert coverage["calendar_profiles_errors"] == 1
    profile = coverage["calendar_profiles"][0]
    assert profile["source_name"] == source_name
    assert profile["state"] == "error"
    assert profile["calendar_url"] == calendar_url
    assert profile["parent_source"] == "luma_bengaluru_search"
    assert profile["discovered_from"] == "https://luma.com/eventerror"


def test_search_coverage_exposes_provider_outcomes_and_marks_removed_profiles_historical(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'search-health.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    profile = next(
        source for source in get_sources_registry().sources
        if source.name == "luma_bengaluru_search"
    )
    with Session(app.state.engine) as session:
        run = start_source_run(session, profile.name)
        finish_source_run(
            session,
            run,
            fetched_count=0,
            error="public search providers unavailable",
            coverage={
                "search_query": profile.query,
                "next_cursor": 1,
                "provider_attempts": [
                    {"provider": "serper", "status": "quota_or_payment", "status_code": 402,
                     "exception_type": "HTTPStatusError"}
                ],
            },
        )
        historical = start_source_run(session, "luma_sarvam")
        finish_source_run(session, historical, fetched_count=1, accepted_count=1)
    with TestClient(app) as client:
        response = client.get("/api/sources")
        dashboard = client.get("/")

    payload = response.json()
    profiles = {item["source_name"]: item for item in payload["sources"]}
    assert profiles[profile.name]["coverage"]["provider_attempts"] == [
        {"provider": "serper", "status": "quota_or_payment", "status_code": 402,
         "exception_type": "HTTPStatusError"}
    ]
    assert profiles["luma_sarvam"]["status"] == "inactive"
    assert profiles["luma_sarvam"]["active"] is False
    luma_coverage = next(
        item for item in payload["discovery_coverage"]["search_profiles"]
        if item["source_name"] == profile.name
    )
    assert luma_coverage["state"] == "error"
    assert luma_coverage["providers"] == [
        {"provider": "serper", "status": "quota_or_payment", "status_code": 402,
         "exception_type": "HTTPStatusError"}
    ]
    assert "luma_sarvam" in dashboard.text
    assert "historical" in dashboard.text


def test_healthz_freshness_uses_each_enabled_source_cadence(tmp_path, monkeypatch):
    definitions = [
        SourceDefinition(name="frequent", adapter="public_page", url="https://fast.example.test/", priority=True, cadence_hours=3),
        SourceDefinition(name="slow", adapter="public_page", url="https://slow.example.test/", priority=True, cadence_hours=12),
        SourceDefinition(name="disabled", adapter="public_page", url="https://off.example.test/", priority=True, enabled=False),
    ]
    monkeypatch.setattr("eventfinder.web.get_sources_registry", lambda: SourcesRegistry(sources=definitions))
    database_url = f"sqlite:///{tmp_path / 'cadence.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    old = datetime.now(UTC) - timedelta(hours=10)
    with Session(app.state.engine) as session:
        session.add_all([SourceRun(source_name=source.name, started_at=old, finished_at=old, fetched_count=1) for source in definitions])
        session.commit()
    monkeypatch.setattr(type(app.state.scheduler), "running", property(lambda self: True))
    with TestClient(app) as client:
        response = client.get("/healthz")
    assert response.status_code == 200
    payload = response.json()
    assert payload["priority_sources_total"] == 2
    assert payload["priority_sources_fresh"] == 1
    assert {item["source_name"]: item["state"] for item in payload["priority_sources"]} == {"frequent": "stale", "slow": "fresh"}


@pytest.mark.asyncio
async def test_healthz_does_not_leak_database_error_detail(tmp_path, monkeypatch):
    database_url = f"sqlite:///{tmp_path / 'healthz-db-error.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)

    def _broken_source_health(_session):
        raise RuntimeError("secret-internal-path=/etc/eventfinder/db.sqlite3")

    monkeypatch.setattr("eventfinder.web.source_health", _broken_source_health)
    with TestClient(app) as client:
        health = client.get("/healthz")
    assert health.status_code == 503
    assert "secret-internal-path" not in health.text
    body = health.json()
    assert body["status"] == "degraded"
    assert body["database"] == "error"


def test_discovery_client_disables_keepalive_reuse_for_pinned_connections(tmp_path):
    """URLSafeTransport pins every discovery request to a validated IP, but
    httpcore keys keepalive pool reuse by (scheme, host, port) using that
    pinned IP and ignores the ``sni_hostname`` extension. Two distinct source
    hostnames sharing an IP (e.g. a common CDN) could otherwise reuse a
    keepalive TLS connection verified for one host on a request to the
    other. Keepalive reuse must be disabled on the pinned discovery
    transport (not merely passed as an ``AsyncClient(limits=...)`` kwarg,
    which is silently ignored once a custom ``transport=`` is supplied)."""
    database_url = f"sqlite:///{tmp_path / 'discovery-limits.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    pool = app.state.discovery.client._transport.inner._pool
    assert pool._max_keepalive_connections == 0
    assert pool._max_connections == 20


@pytest.mark.asyncio
async def test_injected_fetch_client_is_preserved_and_not_closed(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'injected-client.sqlite3'}"
    upgrade_database(database_url)
    fetch_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200)))
    app = create_app(database_url=database_url, start_scheduler=False, fetch_client=fetch_client)
    with TestClient(app):
        assert app.state.discovery.client is fetch_client
    assert not fetch_client.is_closed
    await fetch_client.aclose()


def test_clean_temp_database_is_created_by_alembic_only(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'nested' / 'migrated.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        assert session.exec(text("SELECT version_num FROM alembic_version")).one()[0] == "0007_calendar_retirement"


def test_pagination_reaches_tied_events_once(tmp_path):
    app, _, midnight = _dated_app(tmp_path)
    with Session(app.state.engine) as session:
        for number in range(210):
            session.add(Event(title=f"Tie {number}", canonical_url=f"https://events.example.test/tie/{number}",
                              normalized_key=f"tie-{number}", starts_at=midnight, city="Bengaluru", price_text="Free admission", status="eligible"))
        session.commit()
    with TestClient(app) as client:
        seen = []
        offset = 0
        while offset is not None:
            payload = client.get('/api/events', params={'offset': offset, 'text': 'Tie'}).json()
            seen.extend(event['id'] for event in payload['events'])
            offset = payload['next_offset']
    assert len(seen) == 210
    assert len(set(seen)) == 210


def test_degraded_health_keeps_success_and_serializes_nested_times(tmp_path, monkeypatch):
    now = datetime.now(UTC)
    search = SourceDefinition(name="search", adapter="search",
                              query="bengaluru ai workshop", allowed_domains=["example.test"], cadence_hours=3, priority=True)
    database_url = f"sqlite:///{tmp_path / 'health-attempts.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False,
                     sources_registry=SourcesRegistry(sources=[search]))
    with Session(app.state.engine) as session:
        calendar = upsert_calendar(session, url="https://luma.com/builders",
                                   event_url="https://luma.com/builder-event",
                                   parent_source=search.name, observed_at=now)
        mark_calendar_attempt(session, calendar.url, now)
        session.add(SourceRun(source_name=search.name, started_at=now - timedelta(hours=3),
                              finished_at=now - timedelta(hours=2),
                              coverage={"explicit_empty": True, "search_query": search.query}))
        attempt = SourceRun(source_name=search.name, started_at=now - timedelta(minutes=5))
        session.add(attempt)
        session.commit()
        attempt_id = attempt.id
    with TestClient(app) as client:
        response = client.get("/healthz")
        assert response.status_code == 503
        body = response.json()
        assert body["priority_sources_fresh"] == 1
        assert body["priority_sources"][0]["attempt_state"] == "running"
        assert body["discovery_coverage"]["calendar_profiles"][0]["last_attempt_at"]
        monkeypatch.setattr(type(app.state.scheduler), "running", property(lambda self: True))
        with Session(app.state.engine) as session:
            finish_source_run(session, session.get(SourceRun, attempt_id), error="unexpected empty page")
        response = client.get("/healthz")
        assert response.status_code == 200
        assert response.json()["priority_sources"][0]["attempt_state"] == "error"
        with Session(app.state.engine) as session:
            successful = session.exec(
                select(SourceRun).where(SourceRun.source_name == search.name, SourceRun.error.is_(None))
            ).one()
            successful.finished_at = now - timedelta(hours=7)
            session.add(successful)
            session.commit()
        response = client.get("/healthz")
        assert response.status_code == 503
        assert response.json()["priority_sources"][0]["state"] == "stale"


def test_opened_section_uses_explicit_date_and_configured_window(tmp_path, config):
    now = datetime.now(UTC)
    config = config.model_copy(deep=True)
    config.policy.registration_opened_days = 3
    database_url = f"sqlite:///{tmp_path / 'opened.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False, file_config=config)
    with Session(app.state.engine) as session:
        for title, opened, observed in [
            ("Opens tomorrow", now + timedelta(days=1), now - timedelta(days=1)),
            ("Opened last week", now - timedelta(days=5), None),
            ("First observed yesterday", None, now - timedelta(days=1)),
        ]:
            session.add(Event(title=title, canonical_url=f"https://example.test/{title.replace(' ', '-')}",
                              normalized_key=title, city="Bengaluru", price_text="Free admission", starts_at=now + timedelta(days=8),
                              registration_opened_at=opened, first_observed_open_at=observed))
        session.commit()
    with TestClient(app) as client:
        page = client.get("/api/events", params={"section": "opened"}).json()
    assert [event["title"] for event in page["events"]] == ["First observed yesterday"]


def test_legacy_generated_summary_is_not_rendered(tmp_path):
    now = datetime.now(UTC)
    database_url = f"sqlite:///{tmp_path / 'summaries.sqlite3'}"
    upgrade_database(database_url)
    app = create_app(database_url=database_url, start_scheduler=False)
    with Session(app.state.engine) as session:
        session.add(Event(title="AI Engineering Workshop", canonical_url="https://example.test/workshop",
                          normalized_key="workshop", city="Bengaluru", price_text="Free admission", starts_at=now + timedelta(days=8),
                          description="An engineering workshop using source evidence.",
                          concise_summary="Fictional Plaza with Asha Fake, entry ₹999"))
        session.commit()
    with TestClient(app) as client:
        payload = client.get("/api/events").json()
        dashboard = client.get("/").text
    assert payload["events"][0]["summary"] == "An engineering workshop using source evidence."
    assert "Fictional Plaza" not in dashboard
    assert "An engineering workshop using source evidence." in dashboard
