from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest
from eventfinder.config import SourcesRegistry, get_sources_registry
from eventfinder.domain import RegistrationState
from eventfinder.models import DigestDelivery, DigestRun, Event, EventChange, EventSource, SourceRun
from eventfinder.policy import assess_candidate
from eventfinder.repository import list_events, revalidate_notification_policy, upsert_candidate
from eventfinder.service import DiscoveryService
from eventfinder.sources import PublicPageEventSource, RobotsPolicy, parse_event_page
from eventfinder.telegram import DigestService
from eventfinder.urls import URLSafety
from eventfinder.web import create_app
from fastapi.testclient import TestClient
from sqlmodel import Session, select

FIXTURES = Path(__file__).parent / "fixtures"
CNCF_PATH = "/events/details/cncf-cncf-online-programs-presents-"
CNCF_LIVE = CNCF_PATH + "cloud-native-live-ai-inference-with-crossplane-amp-modelplane/"
CNCF_RECORDING = CNCF_PATH + "cncf-on-demand-certificate-rotation-without-acme/"
SCYLLA_LIVE = "/university-live-2026-12-register"
REACTOR = "https://developer.microsoft.com/en-us/reactor/events/debugging/"
NOW = datetime(2026, 12, 2, tzinfo=UTC)


class Sender:
    def __init__(self):
        self.bodies = []

    async def send(self, body):
        self.bodies.append(body)
        return str(len(self.bodies))


class NoAI:
    async def classify(self, candidate):
        pytest.fail(f"AI should not classify {candidate.title}")


async def _public_dns(_host):
    return ["93.184.216.34"]


def _online(**overrides):
    return {
        "@type": "Event",
        "name": "Debugging OpenTelemetry span propagation",
        "description": "A technical talk on how to debug OpenTelemetry context across a gRPC service.",
        "startDate": "2026-12-09T20:30:00Z",
        "eventAttendanceMode": "https://schema.org/OnlineEventAttendanceMode",
        "organizer": {"name": "Microsoft Reactor"},
        "offers": {"price": 0, "availability": "https://schema.org/InStock"},
        **overrides,
    }


def _parse(node, url=REACTOR, **kwargs):
    html = f'<script type="application/ld+json">{json.dumps(node)}</script>'
    return parse_event_page(html, url, "microsoft_reactor", NOW, platform="official", **kwargs)[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("overrides, expected, reason", [
    ({}, "eligible", "Technical event matching location and time policy"),
    ({"startDate": "2026-12-09T20:30:00"}, "needs_review", "Online attendance and start time are not verified"),
    ({"startDate": "2026-12-09"}, "needs_review", "Online attendance and start time are not verified"),
    ({"startDate": "2026-12-09T20:30:00", "timeZone": "Europe/London"}, "eligible", "Technical event matching location and time policy"),
    ({"offers": {"url": REACTOR}}, "needs_review", "Free admission is not verified"),
    ({"name": "On-demand: debugging OpenTelemetry"}, "rejected", "Recording or self-paced material"),
    ({"name": "AI transformation webinar"}, "rejected", "Promotional online event"),
    ({"eligibility": "Attendance is restricted to residents of Canada."}, "rejected", "Online attendance excludes India"),
    ({"eligibility": "To attend, you must reside in Canada."}, "rejected", "Online attendance excludes India"),
    ({"eligibility": "To enter the giveaway, you must reside in Canada."}, "eligible",
     "Technical event matching location and time policy"),
    ({"description": "In this technical talk, the Kubernetes pods must be located in the same cluster."}, "eligible",
     "Technical event matching location and time policy"),
    ({"eligibility": "India and US residents only."}, "eligible", "Technical event matching location and time policy"),
    ({"name": "Hands-on AI Agents Workshop", "description": "Hands-on learning for all skill levels."}, "needs_review",
     "Online agenda lacks a concrete engineering subject or activity"),
    ({"name": "Developer Workshop", "description": "Build your Kubernetes skills."}, "needs_review",
     "Online agenda lacks a concrete engineering subject or activity"),
    ({"organizer": {"name": "Fake Microsoft Reactor"}}, "rejected", "Not Bengaluru or trusted global online"),
    ({"organizer": None}, "rejected", "Not Bengaluru or trusted global online"),
    ({"eventAttendanceMode": None, "location": {"@type": "VirtualLocation"}}, "eligible",
     "Technical event matching location and time policy"),
    ({"eventAttendanceMode": None, "location": [
        {"@type": "VirtualLocation"}, {"@type": "Place", "address": {"addressLocality": "Toronto"}},
    ]}, "rejected", "Local venue or attendance dates are not verified"),
])
async def test_online_admission_before_ai(overrides, expected, reason, config, organizers):
    assessment = await assess_candidate(_parse(_online(**overrides)), config, organizers, NoAI(), NOW)
    assert (assessment.status, assessment.reason) == (expected, reason)


def test_sidebar_location_and_registration_do_not_establish_remote_attendance():
    html = """
      <nav><dl><dt>Location</dt><dd>Online</dd></dl></nav>
      <main><h1>Debugging OpenTelemetry</h1>
        <aside><dl><dt>Format</dt><dd>Online</dd></dl></aside>
        <time datetime="2026-12-09T20:30:00Z">9 December</time>
        <a href="/register">Register</a>
      </main>
    """
    candidate = parse_event_page(html, REACTOR, "microsoft_reactor", NOW, platform="official")[0]
    assert candidate.format.value == "unknown"
    assert "online_start" not in candidate.evidence.facts


@pytest.mark.asyncio
@pytest.mark.parametrize("profile, listing, detail_files, now, expected_title, detail_links, rejected", [
    ("cncf_online_programs", "cncf_online_listing.html", {
        CNCF_LIVE: "cncf_online_live.html", CNCF_RECORDING: "cncf_online_recording.html",
    }, datetime(2026, 10, 20, tzinfo=UTC), "Cloud Native Live: AI Inference with Crossplane & Modelplane", 2, 1),
    ("scylladb_university", "scylladb_university_listing.html", {SCYLLA_LIVE: "scylladb_university_event.html"},
     NOW, "ScyllaDB University LIVE", 1, 0),
])
async def test_pilots_discover_refresh_display_and_notify_once(
    profile, listing, detail_files, now, expected_title, detail_links, rejected,
    monkeypatch, session, config, organizers,
):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now.replace(tzinfo=None)

    monkeypatch.setattr("eventfinder.sources.datetime", FrozenDateTime)
    monkeypatch.setattr("eventfinder.service.datetime", FrozenDateTime)
    definition = next(source for source in get_sources_registry().sources if source.name == profile)
    definition = definition.model_copy(update={"rate_limit_seconds": 0})
    routes = {urlsplit(definition.url).path: listing, **detail_files}
    requested = []

    def handler(request):
        requested.append(request.url.path)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        return httpx.Response(200, text=(FIXTURES / routes[request.url.path]).read_text())

    def factory():
        return Session(session.get_bind())

    safety = URLSafety(_public_dns)
    sender = Sender()
    digest = DigestService(factory, sender, config=config, organizers=organizers)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        discovery = DiscoveryService(factory, config, SourcesRegistry(sources=[definition]),
                                     organizers, client, classifier=NoAI(), safety=safety)
        result = await discovery.run_discovery(force=True)
        assert (result["fetched"], result["accepted"], result["rejected"]) == (detail_links, 1, rejected)
        assert session.exec(select(SourceRun)).one().coverage["detail_links_found"] == detail_links
        events = list_events(session, event_format="online", now=now)
        assert [event.title for event in events] == [expected_title]
        assert list_events(session, bengaluru_only=True, now=now) == []
        # Legacy saved rows may lack this observation field. Verify that they
        # can recover by refreshing the known canonical URL.
        saved = session.exec(select(EventSource)).one()
        saved.evidence = {key: value for key, value in saved.evidence.items() if key != "online_start"}
        session.add(saved)
        session.commit()
        assert revalidate_notification_policy(session, config, now, organizers=organizers)["needs_review"] == 1
        assert await discovery.refresh_known_events() == {"refreshed": 1, "errors": 0, "skipped": 0}
        assert len(list_events(session, event_format="online", now=now)) == 1
        assert (await digest.send_daily_digest(now))["events"] == 1
        await discovery.run_discovery(force=True)
        assert (await digest.send_daily_digest(now + timedelta(days=1)))["status"] == "silent"
    assert requested.count(next(iter(detail_files))) == 3
    assert len(sender.bodies) == 1
    assert f"• {expected_title}" in sender.bodies[0]
    assert "IST · Online" in sender.bodies[0]
    assert "https://" in sender.bodies[0]
    assert len(list(session.exec(select(EventChange).where(EventChange.change_type == "new_event")))) == 1


@pytest.mark.asyncio
async def test_cross_listed_occurrence_and_recurring_edition_keep_distinct_alert_history(session, config, organizers):
    first = _parse(_online(location={"city": "Bengaluru"}))
    cross_list = _parse(
        _online(organizer="Microsoft", startDate="2026-12-09T20:30:33Z"),
        "https://events.microsoft.com/debugging/",
    )
    second = _parse(_online(startDate="2026-12-10T20:30:00Z"), REACTOR.replace("debugging", "debugging-2"))
    sender = Sender()

    async def persist(candidate):
        outcome = await assess_candidate(candidate, config, organizers, NoAI(), NOW)
        assert outcome.status == "eligible"
        return upsert_candidate(session, candidate, outcome, config, now=NOW, organizers=organizers)

    event, _, _ = await persist(first)
    copy, changes, created = await persist(cross_list)
    assert (copy.id, changes, created) == (event.id, [], False)
    assert (await persist(second))[2]
    assert (await persist(first))[1] == (await persist(cross_list))[1] == []
    assert len(list_events(session, event_format="online", now=NOW)) == 2
    assert len(list(session.exec(select(EventSource)))) == 3
    assert len(list(session.exec(select(EventChange)))) == 2
    app = create_app(database_url=str(session.get_bind().url), start_scheduler=False, clock=lambda: NOW)
    with TestClient(app) as client:
        events = client.get("/api/events", params={"section": "online"}).json()["events"]
        assert [item["format"] for item in events] == ["online", "online"]
        assert events[0]["city"] == "Bengaluru"
        assert events[0]["starts_at_ist"] == "Thu, 10 Dec · 2:00 AM IST"
        assert events[0]["official_url"] == first.canonical_url
        assert client.get("/api/events", params={"section": "bengaluru"}).json()["events"] == []
        assert "Online" in client.get("/").text
    digest = DigestService(lambda: Session(session.get_bind()), sender, config=config, organizers=organizers)
    assert (await digest.send_daily_digest(NOW))["events"] == 2
    assert sender.bodies[0].count("IST · Online") == 2
    assert "Bengaluru" not in sender.bodies[0]


@pytest.mark.asyncio
async def test_stored_online_evidence_is_required_before_delivery(session, config, organizers):
    candidate = _parse(_online())
    assessment = await assess_candidate(candidate, config, organizers, NoAI(), NOW)
    event, _, _ = upsert_candidate(session, candidate, assessment, now=NOW, organizers=organizers)
    source = session.exec(select(EventSource)).one()
    source.evidence = {key: value for key, value in source.evidence.items() if key != "online_start"}
    session.add(source)
    session.commit()
    sender = Sender()
    digest = DigestService(lambda: Session(session.get_bind()), sender, config=config, organizers=organizers)
    assert (await digest.send_daily_digest(NOW))["status"] == "silent"
    assert sender.bodies == []
    session.expire_all()
    assert session.get(Event, event.id).status == "needs_review"


@pytest.mark.asyncio
@pytest.mark.parametrize("source_name, files, detail_links, upcoming, reasons", [
    ("microsoft_reactor", {"/en-us/reactor/": "microsoft_reactor_event.html"}, 0, 1,
     ["Free admission is not verified"]),
    ("nvidia_developer", {
        "/content/dam/en-zz/Solutions/about-nvidia/webinar/webinarJSONData.json": "nvidia_webinars.json",
    }, 0, 2, ["Excluded event category", "Excluded event category"]),
    ("databricks_events", {
        "/resources/webinar/databricks-apac-learning-festival": "databricks_webinar_event.html",
    }, 1, 0, ["Online agenda lacks a concrete engineering subject or activity"]),
])
async def test_original_online_fixture_baseline(source_name, files, detail_links, upcoming, reasons, config, organizers):
    now = datetime(2026, 10, 10, tzinfo=UTC)
    definition = next(source for source in get_sources_registry().sources if source.name == source_name)
    definition = definition.model_copy(update={"rate_limit_seconds": 0})

    def handler(request):
        path = request.url.path
        if path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        if path == urlsplit(definition.url).path and path not in files:
            return httpx.Response(200, text="".join(f'<a href="{detail}">Event</a>' for detail in files))
        return httpx.Response(200, text=(FIXTURES / files[path]).read_text())

    safety = URLSafety(_public_dns)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        fetched = await PublicPageEventSource(definition, client, RobotsPolicy(client, safety), safety).fetch()
    assert fetched.coverage["detail_links_found"] == detail_links
    assert sum(candidate.format.value == "online" and candidate.starts_at is not None
               and candidate.starts_at >= now for candidate in fetched.candidates) == upcoming
    assessments = [await assess_candidate(candidate, config, organizers, NoAI(), now)
                   for candidate in fetched.candidates]
    assert [result.reason for result in assessments] == reasons
    assert all(result.status != "eligible" for result in assessments)


@pytest.mark.asyncio
async def test_digest_reserves_space_for_local_without_displacing_a_reopening(session, candidate, config, organizers):
    sender = Sender()
    digest = DigestService(lambda: Session(session.get_bind()), sender, limit=2, config=config, organizers=organizers)

    async def persist(item, now):
        assessment = await assess_candidate(item, config, organizers, NoAI(), now)
        return upsert_candidate(session, item, assessment, now=now, organizers=organizers)[0]

    reopened = _parse(_online(name="Debugging an OpenTelemetry pipeline", registrationStatus="open"))
    await persist(reopened, NOW)
    assert (await digest.send_daily_digest(NOW))["events"] == 1
    next_day = NOW + timedelta(days=1)
    reopened.registration_state = RegistrationState.SOLD_OUT
    await persist(reopened, next_day)
    assert (await digest.send_daily_digest(next_day))["status"] == "silent"
    next_day += timedelta(days=1)
    reopened.registration_state = RegistrationState.OPEN
    await persist(reopened, next_day)
    local = candidate.model_copy(update={"starts_at": NOW + timedelta(days=7), "first_observed_open_at": None})
    await persist(local, next_day)
    for index in range(3):
        online = _parse(_online(
            name=f"Debugging a Kubernetes pipeline {index}",
            registrationDeadline="2026-12-04T20:00:00Z",
        ), REACTOR.replace("debugging/", f"debugging-{index}/"))
        assert (await persist(online, next_day)).status == "eligible"
    assert (await digest.send_daily_digest(next_day))["events"] == 2
    message = sender.bodies[-1]
    assert "Registration: open" in message
    assert "registration state" in message
    assert message.index(reopened.title) < message.index(local.title)
    assert "sold out" not in message
    assert "Debugging a Kubernetes pipeline" not in message


@pytest.mark.parametrize("offset, expected_hour, expected_minute", [("GMT-05:00", 22, 0), ("GMT -05:00", 22, 0), ("UTC+05:30", 11, 30), ("UTC +05:30", 11, 30)])
def test_semantic_online_numeric_offsets_keep_their_sign(offset, expected_hour, expected_minute):
    html = f"""<main><h1>Debugging OpenTelemetry</h1>
    <dl><dt>Format</dt><dd>Online</dd><dt>Date and time</dt><dd>December 9, 2026 5:00 PM {offset}</dd></dl>
    </main>"""
    candidate = parse_event_page(html, REACTOR, "microsoft_reactor", NOW, platform="official")[0]
    assert candidate.starts_at == datetime(2026, 12, 9, expected_hour, expected_minute, tzinfo=UTC)


@pytest.mark.asyncio
async def test_one_shared_series_page_does_not_turn_two_dates_into_one_alert(config, organizers):
    first = _online(url=REACTOR)
    second = _online(url=REACTOR, startDate="2026-12-10T20:30:00Z")
    candidate = _parse([first, second])
    result = await assess_candidate(candidate, config, organizers, NoAI(), NOW)
    assert (result.status, result.reason) == ("needs_review", "Multiple online occurrences share one event link")


@pytest.mark.asyncio
@pytest.mark.parametrize("change, expected", [
    ("<p>Registration closed</p>", "rejected"),
    ("<p>Sold out</p>", "rejected"),
    ("<p>US residents only</p>", "rejected"),
    ("Virtual training event", "needs_review"),
])
async def test_scylla_refresh_with_current_restriction_invalidates_online_record(session, config, organizers, change, expected):
    html = (FIXTURES / "scylladb_university_event.html").read_text()
    url = "https://lp.scylladb.com" + SCYLLA_LIVE

    async def observe(content):
        parsed = parse_event_page(content, url, "scylladb_university", NOW, platform="official")[0]
        outcome = await assess_candidate(parsed, config, organizers, NoAI(), NOW)
        event, _, _ = upsert_candidate(session, parsed, outcome, now=NOW, organizers=organizers)
        return event

    assert (await observe(html)).status == "eligible"
    updated = html.replace("</h3>", f"</h3>{change}") if change.startswith("<p>") else html.replace(
        "FREE VIRTUAL TRAINING EVENT", change
    )
    assert (await observe(updated)).status == expected
    sender = Sender()
    digest = DigestService(lambda: Session(session.get_bind()), sender, config=config, organizers=organizers)
    assert (await digest.send_daily_digest(NOW))["status"] == "silent"
    assert not sender.bodies


@pytest.mark.asyncio
async def test_failed_online_carry_and_one_fresh_slot_leave_room_for_local(session, candidate, config, organizers):
    async def persist(item):
        outcome = await assess_candidate(item, config, organizers, NoAI(), NOW)
        return upsert_candidate(session, item, outcome, now=NOW, organizers=organizers)

    _, changes, _ = await persist(_parse(_online(name="Debugging OpenTelemetry carry")))
    run = DigestRun(digest_date="2026-12-02", status="failed", event_change_ids=[changes[0].id])
    session.add(run)
    session.flush()
    session.add(DigestDelivery(digest_run_id=run.id, chunk_index=0, body="carried workshop",
                               event_change_ids=[changes[0].id], attempt_count=8, outcome="failed"))
    session.commit()

    candidate.starts_at = NOW + timedelta(days=8)
    await persist(candidate)
    fresh = _parse(_online(name="Debugging Kubernetes fresh", registrationDeadline="2026-12-04T20:00:00Z"),
                   REACTOR.replace("debugging/", "fresh/"))
    await persist(fresh)
    sender = Sender()
    digest = DigestService(lambda: Session(session.get_bind()), sender, limit=2, config=config, organizers=organizers)
    assert (await digest.send_daily_digest(NOW + timedelta(days=1)))["events"] == 2
    assert sender.bodies[0] == "carried workshop"
    assert candidate.title in sender.bodies[1]
    assert fresh.title not in sender.bodies[1]
