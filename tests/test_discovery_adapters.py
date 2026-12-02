from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest
from eventfinder.config import SourceDefinition, SourcesRegistry
from eventfinder.models import SourceRun
from eventfinder.service import DiscoveryService
from eventfinder.sources import (
    PublicPageEventSource,
    RobotsPolicy,
    SearchEventSource,
    SourceFetchError,
    _luma_calendar_hints,
    parse_event_page,
)
from eventfinder.urls import URLSafety
from sqlmodel import Session, select


async def _resolver(_hostname: str) -> list[str]:
    return ["93.184.216.34"]


def _ld_event(slug: str) -> dict:
    return {"@type": "Event", "url": f"https://luma.com/{slug}",
            "name": f"AI hackathon {slug}", "startDate": "2026-12-21T11:30:00+05:30"}


def _luma_event(slug: str = "event-123", calendar_slug: str = "builders") -> str:
    data = {"props": {"pageProps": {"initialData": {"kind": "event", "data": {
        "event": {"url": slug, "calendar_api_id": "cal-1"},
        "calendar": {"api_id": "cal-1", "slug": calendar_slug,
                     "access_level": "public", "is_personal": False},
    }}}}}
    return (f'<script type="application/ld+json">{json.dumps(_ld_event(slug))}</script>'
            f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script>')


@pytest.mark.asyncio
async def test_detail_windows_rotate_and_expose_failures():
    definition = SourceDefinition(
        name="city", adapter="public_page", platform="luma", url="https://luma.com/city",
        allowed_domains=["luma.com"], detail_link_selectors=["a.event-link"],
        max_detail_pages=2, rotate_details=True, rate_limit_seconds=0,
    )
    listing = "".join(f'<a class="event-link" href="/event{i}">Event</a>' for i in range(5))
    listing += '<a class="event-link" href="https://outside.test/bad">Bad</a>'
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        if request.url.path == "/city":
            return httpx.Response(200, text=listing)
        requested.append(request.url.path)
        if request.url.path == "/event3":
            return httpx.Response(403)
        return httpx.Response(200, text=(
            '<script type="application/ld+json">'
            + json.dumps(_ld_event(request.url.path[1:])) + "</script>"
        ))

    safety = URLSafety(_resolver)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        robot = RobotsPolicy(client, safety)
        first = await PublicPageEventSource(definition, client, robot, safety, discovery_cursor=0).fetch()
        second = await PublicPageEventSource(
            definition, client, robot, safety, discovery_cursor=first.coverage["next_cursor"]
        ).fetch()
        third = await PublicPageEventSource(
            definition, client, robot, safety, discovery_cursor=second.coverage["next_cursor"]
        ).fetch()

    assert requested == ["/event0", "/event1", "/event2", "/event3", "/event4", "/event0"]
    assert first.coverage == {"next_cursor": 2, "detail_links_found": 5, "detail_attempted": 2,
                              "detail_failed": 0, "detail_remaining": 3, "explicit_empty": False}
    assert second.coverage["detail_failed"] == 1
    assert third.coverage["next_cursor"] == 1
    assert len(second.candidates) == 1


def test_public_calendar_hint_requires_matching_explicit_event_and_calendar():
    html = _luma_event()
    url = "https://luma.com/event-123"
    candidates = parse_event_page(html, url, "search", platform="luma")
    assert _luma_calendar_hints(html, url, candidates) == [{
        "url": "https://luma.com/builders", "event_url": url, "source_url": url,
        "parser": "luma:embedded_calendar",
    }]
    for mutated in (
        html.replace('"calendar_api_id": "cal-1"', '"calendar_api_id": "cal-other"'),
        html.replace('"access_level": "public"', '"access_level": "private"'),
        html.replace('"is_personal": false', '"is_personal": true'),
        html.replace('"slug": "builders"', '"slug": null'),
        html.replace('"slug": "builders"', '"slug": "../evil"'),
    ):
        assert _luma_calendar_hints(mutated, url, candidates) == []
    assert _luma_calendar_hints(html, "https://luma.com/unrelated", candidates) == []
    assert _luma_calendar_hints(html, url, []) == []
    assert _luma_calendar_hints('<a href="/builders">Presented by</a>', url, candidates) == []


@pytest.mark.asyncio
async def test_query_rotation_and_provider_failure_report_are_safe(monkeypatch):
    from eventfinder import sources

    class FailedSearch:
        def __init__(self, *, timeout):
            assert timeout == 15

        def text(self, *_args, **_kwargs):
            raise TimeoutError("secret ddgs output")

    monkeypatch.setattr(sources, "DDGS", FailedSearch)
    monkeypatch.setattr(sources, "get_settings", lambda: SimpleNamespace(
        serper_api_key="secret-key", brave_search_api_key=None,
        tavily_api_key=None, exa_api_key="another-secret",
    ))
    definition = SourceDefinition(
        name="broad", adapter="search", platform="luma", query="Luma Bengaluru AI",
        search_queries=["Luma Bangalore hackathon"], allowed_domains=["luma.com"],
        rate_limit_seconds=0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "google.serper.dev":
            return httpx.Response(400, json={"message": "Not enough credits", "secret": "secret-key"})
        return httpx.Response(402, text="another-secret")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = SearchEventSource(definition, client, discovery_cursor=1)
        with pytest.raises(SourceFetchError) as caught:
            await source.fetch()
    assert caught.value.coverage["search_query"] == "Luma Bangalore hackathon"
    assert caught.value.coverage["next_cursor"] == 0
    assert caught.value.coverage["provider_attempts"] == [
        {"provider": "ddgs", "status": "timeout", "exception_type": "TimeoutError"},
        {"provider": "serper", "status": "quota_or_payment", "status_code": 400, "exception_type": "HTTPStatusError"},
        {"provider": "exa", "status": "quota_or_payment", "status_code": 402, "exception_type": "HTTPStatusError"},
    ]
    assert "secret" not in str(caught.value)
    assert "secret" not in str(caught.value.coverage)


@pytest.mark.asyncio
async def test_search_parses_calendar_only_from_hydrated_event(monkeypatch):
    from eventfinder import sources

    class Results:
        def __init__(self, *, timeout):
            pass

        def text(self, query, **kwargs):
            return [
                {"href": "https://luma.com/event-123", "body": "untrusted snippet"},
                {"href": "https://outside.example/other"},
                {"href": "not-a-valid-url"},
            ]

    monkeypatch.setattr(sources, "DDGS", Results)
    safety = URLSafety(_resolver)
    definition = SourceDefinition(
        name="broad", adapter="search", platform="luma", query="Luma Bengaluru hackathon",
        allowed_domains=["luma.com"], discover_calendars=True, rate_limit_seconds=0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        return httpx.Response(200, text=_luma_event())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await SearchEventSource(definition, client, RobotsPolicy(client, safety), safety).fetch()

    assert result.candidates[0].canonical_url == "https://luma.com/event-123"
    assert result.calendar_hints[0]["url"] == "https://luma.com/builders"
    assert result.coverage["provider_attempts"] == [{"provider": "ddgs", "status": "success"}]
    assert result.coverage["detail_attempted"] == 1
    assert result.coverage["detail_failed"] == 0
    assert result.coverage["search_results_skipped"] == 2


@pytest.mark.asyncio
async def test_discovery_cooldown_is_shared_across_profiles_and_restart(session, config, organizers):
    source = SourceDefinition(
        name="city", adapter="public_page", platform="luma", url="https://luma.com/city",
        allowed_domains=["luma.com"], detail_link_selectors=["a.event-link"],
        max_detail_pages=3, rotate_details=True, rate_limit_seconds=0,
    )
    sibling = source.model_copy(update={"name": "sibling", "url": "https://luma.com/sibling"})
    other = SourceDefinition(name="other", adapter="public_page", url="https://events.example.test/list",
                             allowed_domains=["events.example.test"], rate_limit_seconds=0)
    registry = SourcesRegistry(sources=[source, sibling, other])
    calls = []
    rate_limited = True
    listing = "".join(f'<a class="event-link" href="/event{i}">Event</a>' for i in range(3))

    def handler(request):
        calls.append((request.url.host, request.url.path))
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        if request.url.host != "luma.com":
            return httpx.Response(200, text="No upcoming events scheduled")
        if request.url.path == "/city":
            return httpx.Response(200, text=listing)
        if request.url.path == "/event0" and rate_limited:
            return httpx.Response(429, headers={"Retry-After": "3600"})
        return httpx.Response(200, text=_luma_event(request.url.path[1:]))

    engine = session.get_bind()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        def service():
            return DiscoveryService(lambda: Session(engine), config, registry, organizers,
                                    client, safety=URLSafety(_resolver))

        await service().run_discovery(force=True)
        assert [path for host, path in calls if host == "luma.com"] == ["/robots.txt", "/city", "/event0"]
        assert ("events.example.test", "/list") in calls
        with Session(engine) as lookup:
            run = lookup.exec(select(SourceRun).where(SourceRun.source_name == source.name)).one()
            assert run.coverage["detail_attempted"] == 1
            assert run.coverage["detail_remaining"] == 2
        calls.clear()
        restarted = service()
        await restarted.run_discovery(force=True)
        assert not any(host == "luma.com" for host, _ in calls)
        rate_limited = False
        restarted.limiter.cooldown_set(source.url, 1)
        await restarted.run_discovery(force=True)
        assert [path for host, path in calls if host == "luma.com" and path.startswith("/event")] == [
            "/event0", "/event1", "/event2",
        ]
