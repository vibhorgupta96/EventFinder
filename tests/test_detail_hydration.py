from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from eventfinder.config import SourceDefinition
from eventfinder.domain import RegistrationState, SourceEvidence, candidate_admission_status
from eventfinder.models import Event, EventSource
from eventfinder.policy import assess_candidate
from eventfinder.repository import event_policy_violation, pending_changes, upsert_candidate
from eventfinder.sources import SearchEventSource
from eventfinder.urls import URLSafety
from sqlmodel import select

START = datetime.now(UTC) + timedelta(days=10)
MEETUP = "https://www.meetup.com/bengaluru-ai/events/123456789/"
LUMA = "https://luma.com/agentv-31xl"
TITLE = "Agentversity AI Hackathon: Build the Agentic Future"


async def public_resolver(_hostname: str) -> list[str]:
    return ["93.184.216.34"]


def schema(name: str, url: str, *, offer=None, **extra) -> dict:
    event = {
        "@type": "Event",
        "name": name,
        "url": url,
        "startDate": START.isoformat(),
        "eventAttendanceMode": "https://schema.org/OfflineEventAttendanceMode",
        "location": {"@type": "Place", "address": {"addressLocality": "Bengaluru"}},
        **extra,
    }
    if offer is not None:
        event["offers"] = offer
    return event


def html(payload) -> str:
    return f'<script type="application/ld+json">{json.dumps(payload)}</script>'


def meetup_definition(**updates) -> SourceDefinition:
    return SourceDefinition.model_validate({
        "name": "meetup_search", "adapter": "search", "platform": "meetup",
        "query": "Bengaluru AI", "allowed_domains": ["meetup.com"],
        "allowed_registration_domains": ["meetup.com", "luma.com"],
        "registration_detail_domains": ["luma.com"], "search_detail_pages": 4,
        "rate_limit_seconds": 0, **updates,
    })


async def fetch(monkeypatch, definition, pages, results, *, cursor=0):
    requests: list[str] = []

    class FakeDDGS:
        def __init__(self, **_kwargs):
            pass

        def text(self, *_args, **_kwargs):
            return [{"href": result} for result in results]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requests.append(url)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /", request=request)
        value = pages.get(url)
        if value is None:
            raise AssertionError(f"unexpected request {url}")
        if isinstance(value, tuple):
            return httpx.Response(value[0], headers={"location": value[1]}, request=request)
        return httpx.Response(200, text=value, request=request)

    monkeypatch.setattr("eventfinder.sources.DDGS", FakeDDGS)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = SearchEventSource(definition, client, safety=URLSafety(public_resolver))
        source.hydration_cursor = cursor
        result = await source.fetch()
    return result, requests


def group_pages(external, *, primary_offer=None, description=None, primary_status=None):
    group = "https://www.meetup.com/bengaluru-ai/events/"
    description = description or f"Apply through our official Luma event: [{LUMA}]({LUMA})"
    primary = schema(TITLE, MEETUP, offer=primary_offer, description=description)
    if primary_status:
        primary["registrationStatus"] = primary_status
    listing = html({"@type": "ItemList", "itemListElement": [{"@type": "ListItem", "item": primary}]})
    pages = {group: listing, MEETUP: html(primary), LUMA: html(external)}
    return group, pages


@pytest.mark.asyncio
async def test_listing_detail_hydration_rejects_eventbrite_navigation(monkeypatch):
    listing_url = "https://www.eventbrite.com/d/india--bangalore/tech/"
    event_url = "https://www.eventbrite.com/e/ai-build-tickets-123456"
    category_url = "https://www.eventbrite.com/d/india--bangalore/tech-conferences/"
    listing = html({"@type": "ItemList", "itemListElement": [
        {"@type": "ListItem", "item": schema("1 . Tech conferences", category_url)},
        {"@type": "ListItem", "item": schema("AI Buildathon", event_url)},
    ]})
    detail = html(schema("AI Buildathon", event_url, offer={"price": 0, "priceCurrency": "USD"}))
    definition = SourceDefinition(name="events", adapter="search", platform="eventbrite", query="AI",
                                  allowed_domains=["eventbrite.com"], search_detail_pages=4,
                                  rate_limit_seconds=0)
    result, requests = await fetch(monkeypatch, definition, {listing_url: listing, event_url: detail}, [listing_url])
    assert [candidate.title for candidate in result.candidates] == ["AI Buildathon"]
    assert result.candidates[0].source_url == event_url
    assert candidate_admission_status(result.candidates[0]) == "free"
    assert category_url not in requests
    assert result.coverage["listing_candidates"] == 1
    assert result.coverage["secondary_detail_attempted"] == 1


@pytest.mark.asyncio
async def test_direct_event_result_does_not_import_recommended_other_event(monkeypatch):
    event_url = "https://www.eventbrite.com/e/ai-build-tickets-123"
    other_url = "https://www.eventbrite.com/e/other-tickets-456"
    page = html([schema("AI Buildathon", event_url), schema("Other Event", other_url)])
    definition = SourceDefinition(name="events", adapter="search", platform="eventbrite", query="AI",
                                  allowed_domains=["eventbrite.com"], search_detail_pages=4,
                                  rate_limit_seconds=0)
    result, _ = await fetch(monkeypatch, definition, {event_url: page}, [event_url])
    assert [candidate.canonical_url for candidate in result.candidates] == [event_url]


@pytest.mark.asyncio
async def test_past_luma_event_is_skipped_but_future_calendar_children_are_kept(monkeypatch):
    past_url = "https://luma.com/hackathons"
    calendar_url = "https://luma.com/developer-calendar"
    future_url = "https://luma.com/future-buildathon"
    past = schema("Hackathons", past_url, startDate="2024-04-13T04:00:00+05:30",
                  endDate="2024-04-13T05:00:00+05:30")
    future = schema("Future AI Buildathon", future_url, offer={"price": 0})
    listing = {"@type": "ItemList", "itemListElement": [{"@type": "ListItem", "item": future}]}
    definition = SourceDefinition(name="events", adapter="search", platform="luma", query="AI",
                                  allowed_domains=["luma.com"], search_detail_pages=4,
                                  rate_limit_seconds=0)
    result, _ = await fetch(monkeypatch, definition,
                            {past_url: html(past), calendar_url: html(listing), future_url: html(future)},
                            [past_url, calendar_url])
    assert [candidate.canonical_url for candidate in result.candidates] == [future_url]


@pytest.mark.asyncio
async def test_secondary_details_rotate_and_exclude_explicit_past_meetup_card(monkeypatch):
    group = "https://www.meetup.com/bengaluru-ai/events/"
    urls = [f"https://www.meetup.com/bengaluru-ai/events/{123456780 + index}/" for index in range(5)]
    past_url = "https://www.meetup.com/bengaluru-ai/events/123456799/?eventOrigin=group_past_events"
    listing = html({"@type": "ItemList", "itemListElement": [
        {"@type": "ListItem", "item": schema(f"AI Workshop {index}", url)}
        for index, url in enumerate(urls)
    ]}) + f'<div data-event-id="past"><a href="{past_url}"><h3>Old AI event</h3></a></div>'
    pages = {group: listing, **{url: html(schema(f"AI Workshop {index}", url)) for index, url in enumerate(urls)}}
    definition = meetup_definition(search_detail_pages=2, registration_detail_domains=[])
    first, first_requests = await fetch(monkeypatch, definition, pages, [group])
    second, second_requests = await fetch(monkeypatch, definition, pages, [group], cursor=first.coverage["detail_next_cursor"])
    first_details = {url for url in first_requests if url in urls}
    second_details = {url for url in second_requests if url in urls}
    assert len(first_details) == len(second_details) == 2
    assert first_details.isdisjoint(second_details)
    assert first.coverage["secondary_detail_links_found"] == 5
    assert first.coverage["secondary_detail_remaining"] == 3
    assert second.coverage["detail_next_cursor"] == 4
    assert all("123456799" not in candidate.canonical_url for candidate in first.candidates)
    assert past_url not in first_requests


@pytest.mark.asyncio
async def test_meetup_official_luma_link_is_verified_and_persisted(monkeypatch, session, config, organizers):
    external = schema(TITLE, LUMA, offer={"price": 0, "priceCurrency": "USD", "availability": "https://schema.org/InStock"})
    group, pages = group_pages(external)
    result, requests = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    assert candidate.canonical_url == MEETUP
    assert candidate.registration_url == LUMA
    assert candidate_admission_status(candidate) == "free"
    assert candidate.evidence.facts.get("registration_corroboration", {}).get("source_url") == LUMA or any(
        observation.get("facts", {}).get("registration_corroboration", {}).get("source_url") == LUMA
        for observation in candidate.evidence.facts.get("merged_observations", [])
    )
    assessment = await assess_candidate(candidate, config, organizers)
    assert assessment.status == "eligible"
    event, _, _ = upsert_candidate(session, candidate, assessment, config)
    assert event is not None
    event_id = event.id
    session.commit()
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None and stored.price_status == "free"
    assert event_policy_violation(session, stored, config) is None
    source = session.exec(select(EventSource).where(EventSource.event_id == event_id)).first()
    assert source is not None
    assert LUMA in json.dumps(source.evidence)
    assert len([url for url in requests if url == LUMA]) == 1


@pytest.mark.asyncio
async def test_paid_external_registration_overrides_prior_free_after_reload(monkeypatch, session, config, organizers):
    external = schema(TITLE, LUMA, offer=[{"price": 0}, {"price": 300, "priceCurrency": "INR"}])
    group, pages = group_pages(external, primary_offer={"price": 0})
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    assert candidate_admission_status(candidate) == "paid"
    initial = candidate.model_copy(deep=True)
    initial.price_text, initial.is_explicitly_paid = "0", False
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None and event.price_status == "free"
    event_id = event.id
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.commit()
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None and stored.price_status == "paid"
    assert event_policy_violation(session, stored, config)[0] == "rejected"


@pytest.mark.asyncio
async def test_sold_out_external_registration_suppresses_saved_event(monkeypatch, session, config, organizers):
    external = schema(TITLE, LUMA, offer={"price": 0, "availability": "https://schema.org/OutOfStock"})
    group, pages = group_pages(external, primary_offer={"price": 0}, primary_status="open")
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    assert candidate.registration_state == RegistrationState.SOLD_OUT
    initial = candidate.model_copy(deep=True)
    initial.registration_state = RegistrationState.OPEN
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None
    event_id = event.id
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.commit()
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None and stored.registration_state == "sold_out"
    assert all(row.id != event_id for _, row in pending_changes(session))


@pytest.mark.asyncio
@pytest.mark.parametrize("existing_url", [LUMA, "https://luma.com/different"])
async def test_higher_trust_registration_link_does_not_accept_unrelated_paid_evidence(
    monkeypatch, session, config, organizers, existing_url
):
    external = schema(TITLE, LUMA, offer={"price": 300, "priceCurrency": "INR"})
    group, pages = group_pages(external, primary_offer={"price": 0})
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    initial = candidate.model_copy(deep=True)
    initial.price_text, initial.is_explicitly_paid = "0", False
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None
    event.organizer_trust = "high"
    event.registration_url = existing_url
    session.add(event)
    session.commit()
    event_id = event.id
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.commit()
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None
    if existing_url == LUMA:
        assert stored.price_status == "paid"
        source = session.exec(select(EventSource).where(EventSource.event_id == event_id)).first()
        assert source is not None
        assert "price_text" in source.evidence["applied_registration_restrictions"]
        assert "price_text" not in source.evidence.get("unmerged_facts", {})
    else:
        assert stored.price_status == "free"


@pytest.mark.asyncio
@pytest.mark.parametrize("existing_url", [LUMA, "https://luma.com/different"])
async def test_higher_trust_registration_link_restricts_only_matching_sold_out_event(
    monkeypatch, session, config, organizers, existing_url
):
    external = schema(TITLE, LUMA, offer={"price": 0, "availability": "https://schema.org/OutOfStock"})
    group, pages = group_pages(external, primary_offer={"price": 0}, primary_status="open")
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    initial = candidate.model_copy(deep=True)
    initial.registration_state = RegistrationState.OPEN
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None
    event.organizer_trust = "high"
    event.registration_url = existing_url
    session.add(event)
    session.commit()
    event_id = event.id
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.commit()
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None
    if existing_url == LUMA:
        assert stored.registration_state == "sold_out"
        assert all(row.id != event_id for _, row in pending_changes(session))
        source = session.exec(select(EventSource).where(EventSource.event_id == event_id)).first()
        assert source is not None
        assert "registration_state" in source.evidence["applied_registration_restrictions"]
    else:
        assert stored.registration_state == "open"


@pytest.mark.asyncio
@pytest.mark.parametrize("mismatch", ["title", "start", "missing_registration_url"])
async def test_higher_trust_restrictions_require_preexisting_event_identity(
    monkeypatch, session, config, organizers, mismatch
):
    external = schema(TITLE, LUMA, offer={"price": 300, "priceCurrency": "INR"})
    group, pages = group_pages(external, primary_offer={"price": 0})
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    initial = candidate.model_copy(deep=True)
    initial.price_text, initial.is_explicitly_paid = "0", False
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None
    event.organizer_trust = "high"
    event.registration_url = None if mismatch == "missing_registration_url" else LUMA
    if mismatch == "title":
        event.title = "A different existing event"
    if mismatch == "start":
        event.starts_at = START + timedelta(hours=1)
    session.add(event)
    session.commit()
    event_id = event.id
    # Repeated lower-trust observations must not bootstrap their own authority.
    for _ in range(2):
        upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None and stored.price_status == "free"
    if mismatch == "missing_registration_url":
        assert stored.registration_url is None


@pytest.mark.asyncio
async def test_lower_trust_free_open_cannot_relax_trusted_paid_closed(monkeypatch, session, config, organizers):
    external = schema(TITLE, LUMA, offer={"price": 0, "availability": "https://schema.org/InStock"})
    group, pages = group_pages(external, primary_offer={"price": 0}, primary_status="open")
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    event, _, _ = upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    assert event is not None
    event.organizer_trust = "high"
    event.registration_url = LUMA
    event.price_status, event.price_text = "paid", "INR 300"
    event.registration_state, event.status = "closed", "rejected"
    session.add(event)
    session.commit()
    event_id = event.id
    upsert_candidate(session, candidate, await assess_candidate(candidate, config, organizers), config)
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None
    assert stored.registration_state == "closed"
    assert stored.price_status == "paid"
    assert stored.price_text == "INR 300"


@pytest.mark.asyncio
async def test_unverified_lower_trust_link_cannot_bootstrap_later_restrictions(
    monkeypatch, session, config, organizers
):
    external = schema(TITLE, LUMA, offer={"price": 300, "priceCurrency": "INR"})
    group, pages = group_pages(external, primary_offer={"price": 0})
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    paid = result.candidates[0]
    initial = paid.model_copy(deep=True)
    initial.price_text, initial.is_explicitly_paid = "0", False
    initial.registration_url = None
    initial.evidence = SourceEvidence(source_name=initial.source_name, source_url=initial.source_url,
                                      observed_at=datetime.now(UTC), facts={"parser": "meetup:apollo"})
    event, _, _ = upsert_candidate(session, initial, await assess_candidate(initial, config, organizers), config)
    assert event is not None
    event.organizer_trust = "high"
    session.add(event)
    session.commit()
    event_id = event.id
    # The first lower-trust observation advertises Luma but has no verified
    # corroboration (for example, its detail request was rate-limited).
    unverified = initial.model_copy(deep=True)
    unverified.registration_url = LUMA
    upsert_candidate(session, unverified, await assess_candidate(unverified, config, organizers), config)
    session.expunge_all()
    assert session.get(Event, event_id).registration_url is None
    # A subsequent verified paid observation may not turn that newly
    # introduced link into authority over the existing high-trust record.
    upsert_candidate(session, paid, await assess_candidate(paid, config, organizers), config)
    session.expunge_all()
    stored = session.get(Event, event_id)
    assert stored is not None and stored.registration_url is None
    assert stored.price_status == "free"


@pytest.mark.asyncio
@pytest.mark.parametrize("difference", ["title", "start", "missing_price"])
async def test_external_price_requires_matched_event_and_explicit_price(monkeypatch, difference):
    external = schema(TITLE, LUMA, offer={"price": 0})
    if difference == "title":
        external["name"] = "Different Workshop"
    elif difference == "start":
        external["startDate"] = (START + timedelta(hours=1)).isoformat()
    else:
        del external["offers"]
    group, pages = group_pages(external)
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    candidate = result.candidates[0]
    assert candidate.price_text is None
    assert candidate_admission_status(candidate) == "not_stated"


@pytest.mark.asyncio
@pytest.mark.parametrize(("external_status", "primary_status", "expected"), [
    ("https://schema.org/OutOfStock", "open", RegistrationState.SOLD_OUT),
    ("https://schema.org/InStock", "waitlist", RegistrationState.WAITLIST),
    ("https://schema.org/InStock", "closed", RegistrationState.CLOSED),
])
async def test_registration_state_only_becomes_more_restrictive(monkeypatch, external_status, primary_status, expected):
    external = schema(TITLE, LUMA, offer={"price": 0, "availability": external_status})
    group, pages = group_pages(external, primary_status=primary_status)
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    assert result.candidates[0].registration_state == expected


@pytest.mark.asyncio
async def test_generic_waitlist_prose_does_not_change_primary_open_state(monkeypatch):
    external = schema(TITLE, LUMA, offer={"price": 0}, description="We may use a waitlist if demand is high.")
    group, pages = group_pages(external, primary_status="open")
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    assert result.candidates[0].registration_state == RegistrationState.OPEN


@pytest.mark.asyncio
@pytest.mark.parametrize("related", [False, True])
async def test_current_registration_widget_excludes_related_event_widgets(monkeypatch, related):
    external = schema(TITLE, LUMA, offer={"price": 0})
    group, pages = group_pages(external, primary_status="open")
    widget = '<div class="registration-widget"><button>Sold Out</button></div>'
    pages[LUMA] += f'<aside class="related-events">{widget}</aside>' if related else widget
    result, _ = await fetch(monkeypatch, meetup_definition(), pages, [group])
    expected = RegistrationState.OPEN if related else RegistrationState.SOLD_OUT
    assert result.candidates[0].registration_state == expected


@pytest.mark.asyncio
async def test_unrelated_luma_sponsor_link_is_not_fetched(monkeypatch):
    external = schema(TITLE, LUMA, offer={"price": 0})
    group, pages = group_pages(external, description=f"Our sponsor is {LUMA}.")
    result, requests = await fetch(monkeypatch, meetup_definition(), pages, [group])
    assert LUMA not in requests
    assert candidate_admission_status(result.candidates[0]) == "not_stated"


@pytest.mark.asyncio
async def test_luma_registration_redirect_cannot_leave_exact_host(monkeypatch):
    group, pages = group_pages(schema(TITLE, LUMA, offer={"price": 0}))
    pages[LUMA] = (302, "https://evil.luma.com/agentv-31xl")
    result, requests = await fetch(monkeypatch, meetup_definition(), pages, [group])
    assert not any("evil.luma.com" in url for url in requests)
    assert result.coverage["secondary_detail_failed"] == 1
    assert candidate_admission_status(result.candidates[0]) == "not_stated"
