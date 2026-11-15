from __future__ import annotations

from datetime import UTC, datetime, timedelta

from eventfinder.config import get_sources_registry
from eventfinder.models import Event, EventSource
from eventfinder.service import _refresh_origin


def test_discovery_profiles_use_broad_plain_queries_and_verified_platform_boundaries():
    sources = {source.name: source for source in get_sources_registry().sources}
    luma = sources["luma_bengaluru_search"]
    meetup = sources["meetup_bengaluru_search"]
    hackathons = sources["hackathons_bengaluru_search"]

    assert luma.adapter == meetup.adapter == hackathons.adapter == "search"
    assert luma.discover_calendars is True
    assert luma.platform == "luma" and luma.allowed_domains == ["luma.com"]
    assert meetup.platform == "meetup" and meetup.allowed_domains == ["meetup.com"]
    assert set(hackathons.allowed_domains) == {"devfolio.co", "unstop.com"}
    assert all(
        "site:" not in query.casefold()
        for source in (luma, meetup, hackathons, sources["eventbrite_search"])
        for query in (source.query, *source.search_queries)
    )
    assert len(luma.search_queries) >= 3


def test_removed_organizer_sources_keep_exact_saved_luma_event_refresh():
    event_url = "https://luma.com/azuhrzuj"
    event = Event(
        canonical_url=event_url,
        normalized_key="cashfree sarvam buildathon 2026-11-21",
        title="Cashfree × Sarvam AI Buildathon",
        starts_at=datetime.now(UTC) + timedelta(days=8),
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
        observed_at=datetime.now(UTC),
    )

    origin = _refresh_origin(event, [source], {})

    assert origin is not None
    assert origin[1].url == event_url
    assert origin[1].allowed_domains == ["luma.com"]

    unrelated = source.model_copy(update={"source_name": "removed_other_source"})
    assert _refresh_origin(event, [unrelated], {}) is None
