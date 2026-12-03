"""Respectful public-source adapters with URL safety, robots, and factual extraction."""

from __future__ import annotations

import asyncio
import json
import math
import re
import time
import warnings
from abc import ABC, abstractmethod
from datetime import UTC, datetime, timedelta, timezone
from html import unescape
from math import isfinite
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from bs4 import BeautifulSoup, Tag
from dateutil import parser as date_parser
from ddgs import DDGS
from ddgs.exceptions import DDGSException
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from eventfinder.config import SourceDefinition, get_settings
from eventfinder.domain import (
    MEETUP_NO_FEE_TEXT,
    EventCandidate,
    EventFormat,
    EventType,
    FetchResult,
    RegistrationState,
    SourceEvidence,
    candidate_admission_status,
    free_admission_statement,
    has_explicit_paid_price,
    mentions_payment_terms,
    normalize_price,
    observation_facts,
)
from eventfinder.location import city_from_venue
from eventfinder.robots import RobotsRules
from eventfinder.urls import (
    UnsafeURL,
    URLSafety,
    event_identity_url,
    same_event_destination,
    validate_url_syntax,
)

USER_AGENT = "EventFinder/0.1 (+local read-only technical event discovery)"
# robots.txt groups match this RFC 9309 product token, not the full user agent.
ROBOTS_PRODUCT_TOKEN = USER_AGENT.split("/", 1)[0]
ROBOTS_TTL = timedelta(hours=6)
# A failed/unreachable robots.txt still fails closed (disallow), but caching
# that failure for a shorter, distinct TTL stops every subsequent page fetch
# from re-hammering an already-struggling or misconfigured origin.
NEGATIVE_ROBOTS_TTL = timedelta(minutes=15)
MAX_REDIRECTS = 5
# Bound the terminal (non-redirect) response body read from the network so a
# malicious or misbehaving origin cannot exhaust memory via an oversized or
# decompression-bomb response. Applied to the decoded byte stream as it is
# read, which also caps inflated (gzip/deflate/br) payload sizes.
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_ROBOTS_BYTES = 512 * 1024
NVIDIA_WEBINAR_FEED_URL = "https://www.nvidia.com/content/dam/en-zz/Solutions/about-nvidia/webinar/webinarJSONData.json"
CNCF_ONLINE_DETAIL_PREFIX = "/events/details/cncf-cncf-online-programs-presents-"
NVIDIA_WEBINAR_PORTAL_URL = "https://www.nvidia.com/en-us/about-nvidia/webinar-portal/"
PLATFORM_CARD_SELECTORS = {
    "luma": "[data-event], [class*='event-card'], a[href*='/event/']",
    "meetup": "[data-event-id], [data-testid*='event'], [class*='event-card']",
    "hasgeek": "article, [class*='event-card'], [data-event]",
    "devfolio": "[data-hackathon], [class*='hackathon-card'], [class*='event-card']",
    "unstop": "[data-opportunity-id], [class*='opportunity-card'], [class*='event-card']",
    "eventbrite": "[data-event-id], [class*='event-card'], article",
    "official": "[data-event], [class*='event-card'], article",
}


class SourceFetchError(RuntimeError):
    def __init__(self, message: str, status_code: int | None = None, *, coverage: dict[str, Any] | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.coverage = coverage or {}


class RequestLimiter:
    """Injectable per-origin cadence limiter for every source page request."""

    def __init__(self, sleeper=asyncio.sleep, clock=time.monotonic):
        self.sleeper = sleeper
        self.clock = clock
        self._next_allowed: dict[str, float] = {}
        self._cooldowns: dict[str, int] = {}
        self.cooldown_get = None
        self.cooldown_set = None

    @staticmethod
    def _origin(url: str) -> str:
        parts = urlsplit(url)
        return f"{parts.scheme}://{parts.netloc}"

    def check_cooldown(self, url: str) -> None:
        deadline = self.cooldown_get(url) if self.cooldown_get else self._cooldowns.get(self._origin(url), 0)
        if deadline > datetime.now(UTC).timestamp():
            raise SourceFetchError("rate limited; source paused", status_code=429)

    def pause(self, url: str, retry_after: str | None) -> None:
        from email.utils import parsedate_to_datetime
        now = datetime.now(UTC)
        retry = (retry_after or "").strip()
        try:
            if retry.isascii() and retry.isdecimal():
                deadline = now + timedelta(seconds=int(retry))
            else:
                deadline = parsedate_to_datetime(retry).astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            deadline = now + timedelta(hours=1)
        epoch = math.ceil(deadline.timestamp())
        if self.cooldown_set:
            self.cooldown_set(url, epoch)
        else:
            self._cooldowns[self._origin(url)] = epoch

    async def wait(self, url: str, seconds: float) -> None:
        if seconds <= 0:
            return
        origin = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
        now = self.clock()
        delay = max(0.0, self._next_allowed.get(origin, now) - now)
        if delay:
            await self.sleeper(delay)
        self._next_allowed[origin] = self.clock() + seconds


def _allowed_destination(url: str, allowed_domains: set[str] | None) -> bool:
    if not allowed_domains:
        return False
    hostname = (urlsplit(url).hostname or "").casefold()
    return any(hostname == domain or hostname.endswith(f".{domain}") for domain in allowed_domains)


def _closed_modal(node: Tag) -> bool:
    classes = set(node.get("class") or [])
    if "modal" not in classes or classes & {"show", "in"} or node.get("aria-modal") == "true":
        return False
    # Script may reveal a modal through its inline style.
    display = re.search(r"display\s*:\s*([a-z-]+)", node.get("style") or "", re.I)
    return display is None or display.group(1).casefold() == "none"


def _dormant_form_widget(widget: Tag) -> bool:
    """A contact-form CAPTCHA inside a closed modal is not a page challenge."""
    form = widget.find_parent("form")
    return form is not None and any(_closed_modal(p) for p in form.parents if getattr(p, "name", None))


def _is_interstitial(text: str) -> bool:
    soup = BeautifulSoup(text, "html.parser")
    # Shared bundles and feature flags commonly mention CAPTCHA even on
    # normal event calendars. Only inspect content a visitor can see.
    for node in soup.select("script, style, template, [hidden], [aria-hidden='true']"):
        node.decompose()
    for node in list(soup.select("[style]")):
        if node.attrs is not None and re.search(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)", node.get("style", ""), re.I):
            node.decompose()
    visible_text = soup.get_text(" ", strip=True)
    if re.search(
        r"\b(?:verify (?:that )?you are human|access denied|checking your browser"
        r"|(?:complete|solve|enter)\s+(?:(?:the|a)\s+)?captcha"
        r"|captcha\s+(?:challenge|verification|required))\b",
        visible_text,
        re.I,
    ):
        return True
    if any(re.fullmatch(r"\s*(?:re)?captcha\s*", node.get_text(" ", strip=True), re.I) for node in soup.select("title, h1, h2")):
        return True
    # A rendered challenge widget may have no text until its iframe loads.
    widgets = soup.select(".g-recaptcha, .h-captcha, iframe[src*='/recaptcha/'], iframe[src*='hcaptcha.com']")
    return any(not _dormant_form_widget(widget) for widget in widgets)


class EventSource(ABC):
    def __init__(
        self,
        definition: SourceDefinition,
        client: httpx.AsyncClient,
        robots_policy: RobotsPolicy | None = None,
        safety: URLSafety | None = None,
        limiter: RequestLimiter | None = None,
        *,
        discovery_cursor: int = 0,
    ):
        self.definition = definition
        self.client = client
        self.safety = safety or URLSafety()
        self.robots_policy = robots_policy or RobotsPolicy(client, self.safety)
        self.limiter = limiter or RequestLimiter()
        self.discovery_cursor = max(0, discovery_cursor)
        # The service persists this separately per source and search query.
        self.hydration_cursor = 0
        self.allowed_domains = {domain.casefold() for domain in definition.allowed_domains}
        if definition.url and (hostname := urlsplit(definition.url).hostname):
            self.allowed_domains.add(hostname.casefold())
        # The fetch boundary can include a redirect transport host. Do not let
        # that broaden displayable registrations: public-page defaults are the
        # configured source origin, while search sources have no source URL and
        # therefore use their required, explicitly configured result boundary.
        source_owned_domains = (
            {urlsplit(definition.url).hostname.casefold()}
            if definition.url and urlsplit(definition.url).hostname
            else {domain.casefold() for domain in definition.allowed_domains}
        )
        self.allowed_registration_domains = source_owned_domains | {
            domain.casefold() for domain in definition.allowed_registration_domains
        }

    @abstractmethod
    async def fetch(self) -> FetchResult:
        raise NotImplementedError

    async def validated_candidates(self, candidates: list[EventCandidate]) -> list[EventCandidate]:
        """Keep only candidates whose displayed destinations are public and robots-allowed."""
        safe: list[EventCandidate] = []
        for candidate in candidates:
            try:
                candidate.canonical_url = await self.safety.validate(candidate.canonical_url)
                # A source listing may link elsewhere for registration, but its
                # event page must stay on the configured public source boundary.
                # Registration URLs are display-only and handled separately.
                if not _allowed_destination(candidate.canonical_url, self.allowed_domains):
                    continue
                if not await self.robots_policy.allows(
                    candidate.canonical_url, self.allowed_domains
                ):
                    continue
                if candidate.registration_url:
                    try:
                        normalized_registration_url = validate_url_syntax(candidate.registration_url)
                        if not _allowed_destination(
                            normalized_registration_url, self.allowed_registration_domains
                        ):
                            candidate.registration_url = None
                        else:
                            candidate.registration_url = await self.safety.validate(
                                normalized_registration_url
                            )
                    except UnsafeURL:
                        # Keep the factual event, but never expose a destination that
                        # failed the public URL safety boundary. Registration may be
                        # a configured third-party provider, but not an arbitrary link.
                        candidate.registration_url = None
            except UnsafeURL:
                continue
            safe.append(candidate)
        return safe


class RobotsPolicy:
    """Caches RFC 9309 robots rules by origin and checks every requested path."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        safety: URLSafety | None = None,
        ttl: timedelta = ROBOTS_TTL,
        negative_ttl: timedelta = NEGATIVE_ROBOTS_TTL,
        *,
        exact_hosts: bool = False,
    ):
        self.client = client
        self.safety = safety or URLSafety()
        self.ttl = ttl
        self.negative_ttl = negative_ttl
        self.exact_hosts = exact_hosts
        # (rules or None on failure, cache expiry, discovered crawl-delay seconds)
        self._cache: dict[str, tuple[RobotsRules | None, datetime, float]] = {}

    async def allows(
        self,
        url: str,
        allowed_domains: set[str] | None = None,
        limiter: RequestLimiter | None = None,
        rate_limit_seconds: float = 0,
    ) -> bool:
        safe_url = await self.safety.validate(url)
        if allowed_domains is not None:
            hostname = (urlsplit(safe_url).hostname or "").casefold()
            if self.exact_hosts and hostname not in allowed_domains:
                return False
            if not _allowed_destination(safe_url, allowed_domains):
                return False
        parsed = urlsplit(safe_url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        cached = self._cache.get(origin)
        if cached is None or cached[1] <= datetime.now(UTC):
            rules, crawl_delay = await self._load(
                origin, allowed_domains, limiter, rate_limit_seconds
            )
            ttl = self.ttl if rules is not None else self.negative_ttl
            self._cache[origin] = (rules, datetime.now(UTC) + ttl, crawl_delay)
        rules = self._cache[origin][0]
        if rules is None:
            return False
        return rules.allows(safe_url)

    def crawl_delay(self, url: str) -> float:
        """Return the origin's declared Crawl-delay, or 0 if unknown/unset."""

        parsed = urlsplit(url)
        cached = self._cache.get(f"{parsed.scheme}://{parsed.netloc}")
        return cached[2] if cached else 0.0

    async def _load(
        self,
        origin: str,
        allowed_domains: set[str] | None,
        limiter: RequestLimiter | None,
        rate_limit_seconds: float,
    ) -> tuple[RobotsRules | None, float]:
        try:
            # The robots.txt fetch itself must observe the same per-origin
            # cadence as every other request; it is never a free first hit.
            response = await _request_redirect_checked(
                self.client,
                f"{origin}/robots.txt",
                self.safety,
                allowed_domains=allowed_domains,
                limiter=limiter, rate_limit_seconds=rate_limit_seconds,
                max_bytes=MAX_ROBOTS_BYTES,
                exact_hosts=self.exact_hosts,
            )
        except httpx.HTTPStatusError as error:
            if error.response.status_code != 404:
                return None, 0.0
            return RobotsRules.allow_all(), 0.0
        except SourceFetchError as error:
            if error.status_code == 429:
                raise
            return None, 0.0
        except (httpx.HTTPError, UnsafeURL):
            return None, 0.0
        rules = RobotsRules.parse(response.text, ROBOTS_PRODUCT_TOKEN)
        return rules, rules.crawl_delay


class _CappedResponse:
    """Lightweight terminal-response facade: exactly the attributes downstream
    parsing needs, decoupled from the transport response's streamed/consumed
    lifecycle once the size-capped body has been read."""

    __slots__ = ("status_code", "headers", "url", "text")

    def __init__(self, status_code: int, headers: httpx.Headers, url: httpx.URL, text: str) -> None:
        self.status_code = status_code
        self.headers = headers
        self.url = url
        self.text = text


async def _read_capped_text(response: httpx.Response, max_bytes: int) -> str:
    """Stream a terminal response body up to ``max_bytes`` decoded bytes,
    guarding against decompression bombs and unbounded downloads."""

    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > max_bytes:
            await response.aclose()
            raise SourceFetchError("response exceeded max size")
        chunks.append(chunk)
    data = b"".join(chunks)
    encoding = response.charset_encoding
    if encoding:
        try:
            return data.decode(encoding)
        except (LookupError, UnicodeDecodeError):
            pass
    return data.decode("utf-8", errors="replace")


@retry(
    retry=retry_if_exception_type(httpx.TransportError),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=5),
    stop=stop_after_attempt(3),
    reraise=True,
)
async def _request_redirect_checked(
    client: httpx.AsyncClient,
    url: str,
    safety: URLSafety,
    robots_policy: RobotsPolicy | None = None,
    allowed_domains: set[str] | None = None,
    limiter: RequestLimiter | None = None,
    rate_limit_seconds: float = 0,
    max_bytes: int = MAX_RESPONSE_BYTES,
    *,
    exact_hosts: bool = False,
) -> _CappedResponse:
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        current = await safety.validate(current)
        if exact_hosts and allowed_domains is not None and (
            (urlsplit(current).hostname or "").casefold() not in allowed_domains
            or urlsplit(current).scheme != "https"
        ):
            raise SourceFetchError("destination is outside this source's exact HTTPS hosts")
        if allowed_domains is not None and not _allowed_destination(current, allowed_domains):
            raise SourceFetchError("destination is outside this source's allowed domains")
        if limiter:
            limiter.check_cooldown(current)
        if robots_policy and not await robots_policy.allows(
            current, allowed_domains, limiter, rate_limit_seconds
        ):
            raise SourceFetchError("robots policy disallows this URL")
        if limiter:
            # A declared Crawl-delay is a floor, never a ceiling: it can only
            # slow this source down further than its configured cadence.
            effective_rate_limit = (
                max(rate_limit_seconds, robots_policy.crawl_delay(current))
                if robots_policy
                else rate_limit_seconds
            )
            await limiter.wait(current, effective_rate_limit)
            limiter.check_cooldown(current)
        request = client.build_request("GET", current, headers={"User-Agent": USER_AGENT})
        response = await client.send(request, stream=True, follow_redirects=False)
        try:
            if response.status_code == 429:
                if limiter:
                    limiter.pause(current, response.headers.get("retry-after"))
                raise SourceFetchError("rate limited; source paused", status_code=429)
            if response.status_code in {401, 403}:
                raise SourceFetchError("source denied public access", status_code=response.status_code)
            if response.is_redirect:
                location = response.headers.get("location")
                if not location:
                    raise SourceFetchError("redirect missing location", status_code=response.status_code)
                current = urljoin(current, location)
                continue
            response.raise_for_status()
            text = await _read_capped_text(response, max_bytes)
        finally:
            await response.aclose()
        return _CappedResponse(response.status_code, response.headers, response.url, text)
    raise SourceFetchError("too many redirects")


def _listing_urls(definition: SourceDefinition) -> list[str]:
    assert definition.url
    urls = [definition.url]
    if definition.max_pages > 1 and definition.pagination_param:
        parsed = urlsplit(definition.url)
        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        for page in range(2, definition.max_pages + 1):
            urls.append(
                urlunsplit(
                    (
                        parsed.scheme,
                        parsed.netloc,
                        parsed.path,
                        urlencode({**query, definition.pagination_param: str(page)}),
                        "",
                    )
                )
            )
    return urls


def _matches_detail_prefix(url: str, prefix: str) -> bool:
    parsed = urlsplit(url)
    if prefix.startswith("/"):
        return parsed.path.startswith(prefix)
    return url.startswith(prefix)


def _configured_detail_urls(
    html: str, listing_url: str, definition: SourceDefinition
) -> list[str]:
    """Return only explicitly configured, deduplicated detail links.

    Link selection is intentionally declarative and never follows inferred
    pagination or every anchor on a listing. When both selectors and prefixes
    are configured, a link has to satisfy both rules.
    """

    if not definition.max_detail_pages:
        return []
    soup = BeautifulSoup(html, "html.parser")
    selected_hrefs: set[str] = set()
    if definition.detail_link_selectors:
        try:
            selected_nodes = [
                node
                for selector in definition.detail_link_selectors
                for node in soup.select(selector)
            ]
        except (ValueError, SyntaxError) as error:
            raise SourceFetchError(f"invalid configured detail selector: {error}") from error
        for node in selected_nodes:
            anchor = node if node.name == "a" and node.get("href") else node.select_one("a[href]")
            if anchor and (href := anchor.get("href")):
                selected_hrefs.add(href)

    detail_urls: list[str] = []
    seen: set[str] = set()
    for anchor in soup.select("a[href]"):
        href = anchor.get("href")
        if not href:
            continue
        if definition.detail_link_selectors and href not in selected_hrefs:
            continue
        resolved = urlsplit(urljoin(listing_url, href))
        destination = urlunsplit(
            (resolved.scheme, resolved.netloc, resolved.path, resolved.query, "")
        )
        if definition.detail_link_prefixes and not any(
            _matches_detail_prefix(destination, prefix)
            for prefix in definition.detail_link_prefixes
        ):
            continue
        if destination not in seen:
            detail_urls.append(destination)
            seen.add(destination)
    # Rotation needs the entire explicit link set before selecting a bounded
    # window. Static sources retain their previous per-listing limit.
    return detail_urls if definition.rotate_details else detail_urls[: definition.max_detail_pages]


def _luma_calendar_hints(
    html: str, page_url: str, candidates: list[EventCandidate]
) -> list[dict[str, str]]:
    """Read Luma's public event/calendar join; no other page links are hints.

    The page provides matching event.calendar_api_id and calendar.api_id, a
    public non-personal calendar slug, and the event slug. The service must
    still verify that the public calendar links back to this exact event.
    """
    try:
        if (urlsplit(page_url).hostname or "").casefold() != "luma.com":
            return []
        script = BeautifulSoup(html, "html.parser").find("script", id="__NEXT_DATA__")
        if script is None:
            return []
        initial = json.loads(script.get_text())["props"]["pageProps"]["initialData"]
        if not isinstance(initial, dict) or initial.get("kind") != "event":
            return []
        data = initial["data"]
        event, calendar = data["event"], data["calendar"]
        if not isinstance(event, dict) or not isinstance(calendar, dict):
            return []
        event_slug, calendar_slug = event.get("url"), calendar.get("slug")
        if not (isinstance(event_slug, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,100}", event_slug)):
            return []
        if not (isinstance(calendar_slug, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,100}", calendar_slug)):
            return []
        if (calendar.get("access_level") != "public" or calendar.get("is_personal") is not False
                or not calendar.get("api_id") or calendar.get("api_id") != event.get("calendar_api_id")):
            return []
        event_url = f"https://luma.com/{event_slug}"
        if event_identity_url(page_url) != event_identity_url(event_url):
            return []
        if not any(event_identity_url(c.canonical_url) == event_identity_url(event_url) for c in candidates):
            return []
        calendar_url = f"https://luma.com/{calendar_slug}"
        return [{"url": calendar_url, "event_url": event_url, "source_url": page_url,
                 "parser": "luma:embedded_calendar"}]
    except (KeyError, TypeError, ValueError, UnsafeURL):
        return []


class PublicPageEventSource(EventSource):
    async def fetch(self) -> FetchResult:
        observed_at = datetime.now(UTC)
        candidates: list[EventCandidate] = []
        evidence: list[SourceEvidence] = []
        detail_urls: list[str] = []
        seen_detail_urls: set[str] = set()
        calendar_hints: list[dict[str, str]] = []
        for listing_url in _listing_urls(self.definition):
            response = await _request_redirect_checked(
                self.client,
                listing_url,
                self.safety,
                self.robots_policy,
                self.allowed_domains,
                self.limiter,
                self.definition.rate_limit_seconds,
            )
            if _is_interstitial(response.text):
                raise SourceFetchError("source returned CAPTCHA or interstitial")
            parsed = parse_event_page(
                response.text,
                str(response.url),
                self.definition.name,
                observed_at,
                self.definition.platform,
                self.definition.source_timezone,
                self.definition.date_dayfirst,
            )
            if self.definition.max_detail_pages:
                # Listing metadata describes the group/calendar, not an event.
                parsed = [c for c in parsed if c.evidence.facts.get("parser") != "opengraph"]
            validated = await self.validated_candidates(parsed)
            candidates.extend(validated)
            if self.definition.discover_calendars:
                calendar_hints.extend(_luma_calendar_hints(response.text, str(response.url), validated))
            for detail_url in _configured_detail_urls(
                response.text, str(response.url), self.definition
            ):
                if self.definition.rotate_details:
                    try:
                        detail_url = validate_url_syntax(detail_url)
                    except UnsafeURL:
                        continue
                    if not _allowed_destination(detail_url, self.allowed_domains):
                        continue
                if detail_url not in seen_detail_urls:
                    detail_urls.append(detail_url)
                    seen_detail_urls.add(detail_url)
            evidence.append(
                SourceEvidence(
                    source_name=self.definition.name,
                    source_url=str(response.url),
                    observed_at=observed_at,
                    facts={
                        "parser": f"{self.definition.platform or 'generic'}:json+html",
                        "page_kind": "listing",
                        "candidate_count": len(parsed),
                        "explicit_empty": bool(re.search(r"\bno upcoming events scheduled\b", BeautifulSoup(response.text, "html.parser").get_text(" ", strip=True), re.I)),
                    },
                )
            )
        offset = 0
        if self.definition.rotate_details and detail_urls:
            detail_urls.sort()
            offset = self.discovery_cursor % len(detail_urls)
        count = min(self.definition.max_detail_pages, len(detail_urls))
        deferred_cursor = None
        detail_failed = detail_attempted = walked = 0
        for step in range(len(detail_urls)):
            if detail_attempted >= count:
                break
            cursor = (offset + step) % len(detail_urls)
            walked += 1
            detail_url = detail_urls[cursor]
            try:
                self.limiter.check_cooldown(detail_url)
            except SourceFetchError:
                if deferred_cursor is None:
                    deferred_cursor = cursor
                continue
            detail_attempted += 1
            try:
                response = await _request_redirect_checked(
                    self.client,
                    detail_url,
                    self.safety,
                    self.robots_policy,
                    self.allowed_domains,
                    self.limiter,
                    self.definition.rate_limit_seconds,
                )
            except (httpx.HTTPError, SourceFetchError, UnsafeURL) as error:
                detail_failed += 1
                evidence.append(
                    SourceEvidence(
                        source_name=self.definition.name,
                        source_url=detail_url,
                        observed_at=observed_at,
                        facts={
                            "parser": f"{self.definition.platform or 'generic'}:json+html",
                            "page_kind": "detail",
                            "rejected": str(error),
                        },
                    )
                )
                if isinstance(error, SourceFetchError) and error.status_code == 429 and deferred_cursor is None:
                    deferred_cursor = cursor
                continue
            if _is_interstitial(response.text):
                detail_failed += 1
                evidence.append(
                    SourceEvidence(
                        source_name=self.definition.name,
                        source_url=str(response.url),
                        observed_at=observed_at,
                        facts={
                            "parser": f"{self.definition.platform or 'generic'}:json+html",
                            "page_kind": "detail",
                            "rejected": "captcha or interstitial",
                        },
                    )
                )
                continue
            parsed = parse_event_page(
                response.text,
                str(response.url),
                self.definition.name,
                observed_at,
                self.definition.platform,
                self.definition.source_timezone,
                self.definition.date_dayfirst,
            )
            validated = await self.validated_candidates(parsed)
            candidates.extend(validated)
            if self.definition.discover_calendars:
                calendar_hints.extend(_luma_calendar_hints(response.text, str(response.url), validated))
            evidence.append(
                SourceEvidence(
                    source_name=self.definition.name,
                    source_url=str(response.url),
                    observed_at=observed_at,
                    facts={
                        "parser": f"{self.definition.platform or 'generic'}:json+html",
                        "page_kind": "detail",
                        "candidate_count": len(parsed),
                    },
                )
            )
        next_cursor = 0
        if self.definition.rotate_details and detail_urls:
            next_cursor = deferred_cursor if deferred_cursor is not None else (offset + walked) % len(detail_urls)
        coverage = {
            "explicit_empty": bool(not candidates and evidence and all(
                item.facts.get("explicit_empty") is True for item in evidence
                if item.facts.get("page_kind") == "listing"
            )),
            "next_cursor": next_cursor,
            "detail_links_found": len(detail_urls),
            "detail_attempted": detail_attempted,
            "detail_failed": detail_failed,
            "detail_remaining": max(0, len(detail_urls) - detail_attempted),
        }
        return FetchResult(candidates=_dedupe_candidates(candidates), source_evidence=evidence,
                           coverage=coverage, calendar_hints=calendar_hints)


def _search_error_status(error: Exception) -> tuple[str, int | None]:
    """Return bounded diagnostics without copying provider bodies or credentials."""
    # ddgs 9.x uses this exact sentinel both when engines return no results
    # and when its backends return non-200 responses or finish too late to be
    # collected. It is an uncertain failure, not a completed empty query.
    if type(error) is DDGSException and error.args == ("No results found.",):
        return "empty_or_unavailable", None
    if isinstance(error, SourceFetchError) and error.status_code == 429:
        return "rate_limited", 429
    if isinstance(error, httpx.TimeoutException) or "timeout" in type(error).__name__.casefold():
        return "timeout", None
    if isinstance(error, httpx.HTTPStatusError):
        code = error.response.status_code
        if code in {401, 403}:
            return "authentication_or_access", code
        if code == 402:
            return "quota_or_payment", code
        if code == 400 and any(phrase in error.response.text[:4096].casefold() for phrase in (
            "not enough credits", "insufficient credits", "credits exhausted", "no_more_credits",
        )):
            return "quota_or_payment", code
        if code == 429:
            return "rate_limited", code
        return ("request_rejected" if 400 <= code < 500 else "provider_error"), code
    if isinstance(error, (KeyError, TypeError, ValueError, AttributeError)):
        return "invalid_response", None
    return "error", None


def _exception_type(error: Exception) -> str:
    """Keep provider diagnostics useful without exposing messages or paths."""

    name = type(error).__name__
    return name if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", name) else "Exception"


def _search_result_links(payload: Any, path: tuple[str, ...], field: str) -> list[dict[str, str]]:
    current = payload
    for part in path:
        if not isinstance(current, dict):
            raise ValueError("malformed search response")
        if part not in current:
            raise ValueError("missing search results")
        current = current[part]
    if not isinstance(current, list):
        raise ValueError("malformed search results")
    links = [{"href": item[field]} for item in current
             if isinstance(item, dict) and isinstance(item.get(field), str) and item[field]]
    if current and not links:
        raise ValueError("malformed search results")
    return links


_MEETUP_DETAIL_PATH = re.compile(r"/[^/]+/events/\d+/?\Z", re.I)
_EVENTBRITE_DETAIL_PATH = re.compile(r"/e/[^/]+/?\Z", re.I)
_LUMA_EVENT_PATH = re.compile(r"/[a-z0-9_-]{2,100}/?\Z", re.I)
_LUMA_LINK = re.compile(r"https://luma\.com/[a-z0-9_-]{2,100}(?=$|[\s)\]>\"',])", re.I)
_LUMA_ACTION = re.compile(r"\b(?:apply|application|register|registration)\b", re.I)
_OFFICIAL_LUMA = re.compile(r"\b(?:official\s+)?luma\s+(?:event|application|registration)\b", re.I)
_APPLY_HERE = re.compile(r"\bapply\s+here\s*:?\s*\[?\s*$", re.I)


def _known_event_detail_url(url: str, platform: str | None) -> bool:
    """Recognize documented event paths where platform navigation is common."""

    parsed = urlsplit(url)
    if platform == "eventbrite":
        return bool(_EVENTBRITE_DETAIL_PATH.fullmatch(parsed.path))
    if platform == "meetup":
        return bool(_MEETUP_DETAIL_PATH.fullmatch(parsed.path))
    return False


def _is_past_meetup_card(candidate: EventCandidate) -> bool:
    """Do not turn an undated card explicitly marked as past into an event."""

    return candidate.starts_at is None and any(
        key.casefold() == "eventorigin" and "past" in value.casefold()
        for key, value in parse_qsl(urlsplit(candidate.canonical_url).query)
    )


def _is_clearly_past(candidate: EventCandidate, observed_at: datetime) -> bool:
    # Date-only feeds can parse to midnight before today's actual event. Keep
    # a day's tolerance; the event policy remains the final visibility gate.
    visibility_end = candidate.ends_at or candidate.starts_at
    return bool(visibility_end and visibility_end < observed_at - timedelta(days=1))


def _is_direct_event_result(
    url: str, candidates: list[EventCandidate], platform: str | None
) -> bool:
    if _known_event_detail_url(url, platform):
        return True
    for candidate in candidates:
        if not same_event_destination(candidate.canonical_url, url):
            continue
        for observation in _flattened_observations(candidate.evidence):
            facts = observation.get("facts", {})
            event = facts.get("event") if isinstance(facts, dict) else None
            if (
                isinstance(event, dict)
                and facts.get("parser") == "json_ld"
                and "event" in str(event.get("@type", "")).casefold()
            ):
                return True
    return False


def _explicit_luma_registration_urls(candidate: EventCandidate) -> list[str]:
    """Use only an explicit official application link in this event's data."""

    links: list[str] = []
    if candidate.registration_url:
        links.append(candidate.registration_url)
    description = candidate.description or ""
    for match in _LUMA_LINK.finditer(description):
        context = description[max(0, match.start() - 120):match.start()]
        if (_LUMA_ACTION.search(context) and _OFFICIAL_LUMA.search(context)) or _APPLY_HERE.search(context):
            links.append(match.group())
    urls: list[str] = []
    for link in links:
        try:
            normalized = validate_url_syntax(link)
            parsed = urlsplit(normalized)
            if (
                parsed.scheme != "https"
                or parsed.hostname != "luma.com"
                or parsed.port is not None
                or parsed.query
                or parsed.fragment
                or not _LUMA_EVENT_PATH.fullmatch(parsed.path)
            ):
                continue
        except UnsafeURL:
            continue
        if normalized not in urls:
            urls.append(normalized)
    return urls


def _identity_title(title: str) -> str:
    return re.sub(r"[^\w]+", "", title.casefold())


def _external_registration_restriction(
    external: EventCandidate, page_text: str
) -> RegistrationState:
    """Read restrictive structured/current status, never general page prose."""

    restrictions: list[RegistrationState] = []
    for observation in _flattened_observations(external.evidence):
        facts = observation.get("facts", {})
        node = facts.get("event") if isinstance(facts, dict) else None
        if not isinstance(node, dict) or facts.get("parser") != "json_ld":
            continue
        event_status = _schema_registration_state(node.get("eventStatus"), None)
        if event_status not in {RegistrationState.UNKNOWN, RegistrationState.OPEN}:
            restrictions.append(event_status)
        explicit = _text(node.get("registrationStatus") or node.get("registration_state"))
        if explicit:
            state = _registration_state(explicit)
            if state not in {RegistrationState.UNKNOWN, RegistrationState.OPEN}:
                restrictions.append(state)
        offers = _as_list(node.get("offers"))
        availability = [
            _schema_registration_state(None, _text(offer.get("availability")))
            for offer in offers if isinstance(offer, dict) and offer.get("availability")
        ]
        if availability and all(
            state not in {RegistrationState.UNKNOWN, RegistrationState.OPEN}
            for state in availability
        ):
            restrictions.extend(availability)
    # Restrict visible labels to the registration widget itself. A description
    # saying waitlisting is possible is not the current registration state.
    soup = BeautifulSoup(page_text, "html.parser")
    for scope in soup.select("[data-event-registration], [data-testid*='registration'], [class*='registration']"):
        if scope.find_parent(["aside", "nav", "footer"]) or scope.find_parent(
            class_=re.compile(r"(?:related|recommend|event-card)", re.I)
        ):
            continue
        labels = [_label_value(scope, ("registration status", "registration", "status"))]
        labels.extend(node.get_text(" ", strip=True) for node in scope.select("button, [role='status']"))
        for label in labels:
            if not label or len(label) > 60:
                continue
            state = _registration_state(label)
            if state not in {RegistrationState.UNKNOWN, RegistrationState.OPEN}:
                restrictions.append(state)
    return max(restrictions, key=lambda state: _REGISTRATION_STATE_SEVERITY[state], default=RegistrationState.UNKNOWN)


def _corroborate_registration(
    candidate: EventCandidate, external: EventCandidate, url: str, page_text: str
) -> EventCandidate | None:
    if (
        not candidate.starts_at
        or not external.starts_at
        or candidate.starts_at != external.starts_at
        or not _identity_title(candidate.title)
        or _identity_title(candidate.title) != _identity_title(external.title)
        or not same_event_destination(external.canonical_url, url)
    ):
        return None
    updated = candidate.model_copy(deep=True)
    restriction = _external_registration_restriction(external, page_text)
    updated.registration_state = max(
        (updated.registration_state, restriction),
        key=lambda state: _REGISTRATION_STATE_SEVERITY[state],
    )
    external_admission = candidate_admission_status(external)
    updated.price_text = _combined_text(updated.price_text, external.price_text)
    updated.is_explicitly_paid = (
        updated.is_explicitly_paid
        or external.is_explicitly_paid
        or external_admission == "paid"
        or _is_paid(updated.price_text)
    )
    updated.registration_url = url
    structured: list[dict[str, Any]] = []
    for observation in _flattened_observations(external.evidence):
        facts = observation.get("facts", {})
        node = facts.get("event") if isinstance(facts, dict) else None
        if not isinstance(node, dict) or facts.get("parser") != "json_ld":
            continue
        item = {
            key: node[key]
            for key in ("eventStatus", "registrationStatus", "registration_state", "isAccessibleForFree")
            if key in node and isinstance(node[key], (str, bool, int, float))
        }
        offers = [
            {
                key: offer[key]
                for key in ("price", "priceCurrency", "availability")
                if key in offer and isinstance(offer[key], (str, bool, int, float))
            }
            for offer in _as_list(node.get("offers"))[:12]
            if isinstance(offer, dict)
        ]
        if offers:
            item["offers"] = offers
        structured.append(item)
    # Do not replace the primary Meetup event node with a different canonical
    # URL. Preserve an auditable, event-matched external observation separately.
    corroboration = {
        "source_url": url,
        "title": external.title,
        "starts_at": external.starts_at.isoformat(),
        "admission_price": external.price_text,
        "admission_status": external_admission,
        "is_explicitly_paid": external.is_explicitly_paid or external_admission == "paid",
        "registration_restriction": restriction.value,
        "parser": external.evidence.facts.get("parser"),
        "structured": structured,
    }
    if external_admission == "paid" and external.description:
        corroboration["admission_description"] = external.description
    observations = _flattened_observations(updated.evidence)
    observations.append({
        "source_url": url,
        "observed_at": external.evidence.observed_at.isoformat(),
        "facts": {
            "parser": "registration_corroboration",
            "admission_price": external.price_text,
            "registration_corroboration": corroboration,
        },
    })
    updated.evidence.facts["registration_corroboration"] = corroboration
    updated.evidence.facts["merged_observations"] = observations
    return updated


def _is_secondary_event_candidate(candidate: EventCandidate, platform: str | None) -> bool:
    if platform in {"meetup", "eventbrite"}:
        return _known_event_detail_url(candidate.canonical_url, platform)
    if candidate.starts_at is None:
        return False
    return any(
        isinstance(facts := observation.get("facts"), dict)
        and facts.get("parser") in {"json_ld", "embedded_json", "meetup:apollo"}
        and isinstance(facts.get("event"), dict)
        and "event" in str(facts["event"].get("@type", "")).casefold()
        for observation in _flattened_observations(candidate.evidence)
    )


class SearchEventSource(EventSource):
    """Hydrates each safe destination; a search snippet never becomes an event by itself."""

    async def fetch(self) -> FetchResult:
        if not self.definition.query:
            return FetchResult()
        queries = [self.definition.query, *self.definition.search_queries]
        query_index = self.discovery_cursor % len(queries)
        query = queries[query_index]
        coverage: dict[str, Any] = {
            "search_query": query,
            "next_cursor": (query_index + 1) % len(queries),
            "provider_attempts": [],
        }
        self._provider_attempts = coverage["provider_attempts"]
        ddgs_error: Exception | None = None
        try:
            results = await asyncio.to_thread(
                lambda: list(DDGS(timeout=15).text(query, max_results=12))
            )
            if results and not any(isinstance(row, dict) and isinstance(row.get("href") or row.get("url"), str) and (row.get("href") or row.get("url")) for row in results):
                raise ValueError("malformed search results")
            self._provider_attempts.append({"provider": "ddgs", "status": "success" if results else "empty"})
        except Exception as error:  # ddgs has no stable typed exception surface
            ddgs_error = error
            self._provider_attempts.append({
                "provider": "ddgs", "status": _search_error_status(error)[0],
                "exception_type": _exception_type(error),
            })
            results = []
        if not results:
            try:
                results = await self._fallback_results(query, ddgs_error)
            except SourceFetchError as error:
                error.coverage.update(coverage)
                raise
        coverage["explicit_empty"] = not results and any(item.get("status") == "empty" for item in self._provider_attempts)
        observed_at = datetime.now(UTC)
        candidates: list[EventCandidate] = []
        evidence: list[SourceEvidence] = []
        calendar_hints: list[dict[str, str]] = []
        seen: set[str] = set()
        indexes: dict[str, int] = {}
        visited_pages: set[str] = set()
        attempted = failed = skipped = deferred = 0
        for result in results[:12]:
            if not isinstance(result, dict):
                continue
            destination = result.get("href") or result.get("url")
            if not isinstance(destination, str) or not destination:
                continue
            try:
                normalized = validate_url_syntax(destination)
                if not _allowed_destination(normalized, self.allowed_domains):
                    raise UnsafeURL("destination is outside this source's allowed domains")
            except UnsafeURL:
                # Search is intentionally broader than each fetch boundary;
                # off-platform results are expected, not network failures.
                skipped += 1
                evidence.append(SourceEvidence(
                    source_name=self.definition.name,
                    source_url=destination,
                    observed_at=observed_at,
                    facts={"parser": "search_hydration", "rejected": "unsafe or outside source domain"},
                ))
                continue
            destination = normalized
            try:
                self.limiter.check_cooldown(destination)
            except SourceFetchError:
                deferred += 1
                continue
            attempted += 1
            try:
                response = await _request_redirect_checked(
                    self.client,
                    destination,
                    self.safety,
                    self.robots_policy,
                    self.allowed_domains,
                    self.limiter,
                    self.definition.rate_limit_seconds,
                )
            except (httpx.HTTPError, SourceFetchError, UnsafeURL) as error:
                failed += 1
                evidence.append(
                    SourceEvidence(
                        source_name=self.definition.name,
                        source_url=destination,
                        observed_at=observed_at,
                        facts={"parser": "search_hydration", "rejected": str(error)},
                    )
                )
                continue
            if _is_interstitial(response.text):
                failed += 1
                evidence.append(
                    SourceEvidence(
                        source_name=self.definition.name,
                        source_url=str(response.url),
                        observed_at=observed_at,
                        facts={"parser": "search_hydration", "rejected": "captcha or interstitial"},
                    )
                )
                continue
            visited_pages.add(event_identity_url(str(response.url)))
            parsed = parse_event_page(
                response.text,
                str(response.url),
                self.definition.name,
                observed_at,
                self.definition.platform,
                self.definition.source_timezone,
                self.definition.date_dayfirst,
            )
            if self.definition.search_detail_pages:
                if _is_direct_event_result(str(response.url), parsed, self.definition.platform):
                    parsed = [c for c in parsed if same_event_destination(c.canonical_url, str(response.url))]
                parsed = [c for c in parsed if not _is_clearly_past(c, observed_at)]
                if self.definition.platform == "eventbrite":
                    parsed = [c for c in parsed if _known_event_detail_url(c.canonical_url, "eventbrite")]
                if self.definition.platform == "meetup":
                    parsed = [c for c in parsed if not _is_past_meetup_card(c)]
            validated = await self.validated_candidates(parsed)
            if self.definition.discover_calendars:
                calendar_hints.extend(_luma_calendar_hints(response.text, str(response.url), validated))
            for candidate in validated:
                identity = event_identity_url(candidate.canonical_url)
                if self.definition.search_detail_pages and identity in indexes:
                    index = indexes[identity]
                    candidates[index] = _merge_candidates(candidates[index], candidate)
                elif candidate.canonical_url not in seen:
                    candidates.append(candidate)
                    seen.add(candidate.canonical_url)
                    indexes[identity] = len(candidates) - 1
            evidence.append(
                SourceEvidence(
                    source_name=self.definition.name,
                    source_url=str(response.url),
                    observed_at=observed_at,
                    facts={"parser": "search_hydration", "candidate_count": len(parsed)},
                )
            )
        coverage.update(search_results=len(results), search_results_skipped=skipped,
                        detail_attempted=attempted, detail_failed=failed)
        if deferred:
            coverage["detail_deferred"] = deferred
        if self.definition.search_detail_pages:
            candidates, details, detail_evidence, detail_hints = await self._hydrate_search_details(
                candidates, visited_pages, observed_at
            )
            coverage.update(details)
            evidence.extend(detail_evidence)
            calendar_hints.extend(detail_hints)
        return FetchResult(candidates=candidates, source_evidence=evidence,
                           coverage=coverage, calendar_hints=calendar_hints)

    async def _hydrate_search_details(
        self,
        candidates: list[EventCandidate],
        visited_pages: set[str],
        observed_at: datetime,
    ) -> tuple[list[EventCandidate], dict[str, int], list[SourceEvidence], list[dict[str, str]]]:
        """Hydrate a rotating, capped set of observed event/registration links."""

        listing_candidates = sum(
            not same_event_destination(candidate.source_url, candidate.canonical_url)
            for candidate in candidates
        )
        # One fetch may corroborate more than one candidate, but never changes
        # any candidate without an exact URL or strict cross-platform identity.
        tasks: dict[tuple[str, str], dict[str, Any]] = {}
        for index, candidate in enumerate(candidates):
            if _is_clearly_past(candidate, observed_at):
                continue
            priority = (0, candidate.starts_at) if candidate.starts_at else (1, datetime.max.replace(tzinfo=UTC))
            if (
                event_identity_url(candidate.canonical_url) not in visited_pages
                and not same_event_destination(candidate.source_url, candidate.canonical_url)
                and _is_secondary_event_candidate(candidate, self.definition.platform)
            ):
                key = ("event", candidate.canonical_url)
                task = tasks.setdefault(key, {"kind": "event", "url": candidate.canonical_url, "indexes": [], "priority": priority})
                task["indexes"].append(index)
                task["priority"] = min(task["priority"], priority)
            if self.definition.registration_detail_domains:
                for url in _explicit_luma_registration_urls(candidate):
                    key = ("registration", url)
                    task = tasks.setdefault(key, {"kind": "registration", "url": url, "indexes": [], "priority": priority})
                    task["indexes"].append(index)
                    task["priority"] = min(task["priority"], priority)
        ordered = sorted(tasks.values(), key=lambda task: (
            *task["priority"], 0 if task["kind"] == "registration" else 1, task["url"]
        ))
        offset = self.hydration_cursor % len(ordered) if ordered else 0
        count = min(self.definition.search_detail_pages, len(ordered))
        evidence: list[SourceEvidence] = []
        hints: list[dict[str, str]] = []
        attempts = failures = walked = 0
        deferred_cursor = None
        exact_robots = RobotsPolicy(self.client, self.safety, exact_hosts=True)
        for step in range(len(ordered)):
            if attempts >= count:
                break
            cursor = (offset + step) % len(ordered)
            walked += 1
            task = ordered[cursor]
            target = task["url"]
            try:
                self.limiter.check_cooldown(target)
            except SourceFetchError:
                if deferred_cursor is None:
                    deferred_cursor = cursor
                continue
            attempts += 1
            external = task["kind"] == "registration"
            allowed = set(self.definition.registration_detail_domains) if external else self.allowed_domains
            try:
                response = await _request_redirect_checked(
                    self.client,
                    target,
                    self.safety,
                    exact_robots if external else self.robots_policy,
                    allowed,
                    self.limiter,
                    self.definition.rate_limit_seconds,
                    exact_hosts=external,
                )
                if _is_interstitial(response.text):
                    raise SourceFetchError("source returned CAPTCHA or interstitial")
                final_url = str(response.url)
                if external:
                    parts = urlsplit(final_url)
                    if parts.query or parts.fragment or not _LUMA_EVENT_PATH.fullmatch(parts.path):
                        raise SourceFetchError("registration redirect is not a canonical event page")
                parsed = parse_event_page(
                    response.text, final_url, self.definition.name, observed_at,
                    "luma" if external else self.definition.platform,
                    self.definition.source_timezone, self.definition.date_dayfirst,
                )
                matching = [c for c in parsed if same_event_destination(c.canonical_url, final_url)]
                if not matching:
                    raise SourceFetchError("event page did not identify the requested event")
                if not external:
                    matching = await self.validated_candidates(matching)
                    if not matching:
                        raise SourceFetchError("event page had no valid in-scope candidate")
                    if self.definition.discover_calendars:
                        hints.extend(_luma_calendar_hints(response.text, final_url, matching))
                applied = 0
                for index in task["indexes"]:
                    original = candidates[index]
                    for found in matching:
                        if external:
                            merged = _corroborate_registration(original, found, final_url, response.text)
                        elif same_event_destination(original.canonical_url, found.canonical_url):
                            merged = _merge_candidates(original, found)
                            # A later parse of the Meetup detail page may
                            # default its registration link back to Meetup.
                            # Keep the independently verified external URL.
                            if original.registration_url and any(
                                isinstance(observation.get("facts"), dict)
                                and observation["facts"].get("registration_corroboration")
                                for observation in _flattened_observations(original.evidence)
                            ):
                                merged.registration_url = original.registration_url
                        else:
                            merged = None
                        if merged is not None:
                            candidates[index] = merged
                            original = merged
                            applied += 1
                if not applied:
                    raise SourceFetchError("registration page did not match the source event")
                facts = {"parser": "search_detail_hydration", "page_kind": "search_detail", "candidate_count": applied}
                source_url = final_url
            except (httpx.HTTPError, SourceFetchError, UnsafeURL) as error:
                failures += 1
                facts = {"parser": "search_detail_hydration", "page_kind": "search_detail", "rejected": str(error)}
                source_url = target
            evidence.append(SourceEvidence(
                source_name=self.definition.name, source_url=source_url, observed_at=observed_at, facts=facts
            ))
        details = {
            "listing_candidates": listing_candidates,
            "secondary_detail_links_found": len(ordered),
            "secondary_detail_attempted": attempts,
            "secondary_detail_failed": failures,
            "secondary_detail_remaining": max(0, len(ordered) - attempts),
            "detail_next_cursor": deferred_cursor if deferred_cursor is not None else (offset + walked) % len(ordered) if ordered else 0,
        }
        return candidates, details, evidence, hints

    async def _fallback_results(
        self, query: str, ddgs_error: Exception | None = None
    ) -> list[dict[str, str]]:
        settings = get_settings()
        providers = (
            ("serper", settings.serper_api_key, self._search_serper),
            ("brave", settings.brave_search_api_key, self._search_brave),
            ("tavily", settings.tavily_api_key, self._search_tavily),
            ("exa", settings.exa_api_key, self._search_exa),
        )
        errors = [f"ddgs: {_search_error_status(ddgs_error)[0]}"] if ddgs_error is not None else []
        search_succeeded = ddgs_error is None
        attempts = getattr(self, "_provider_attempts", [])
        provider_origins = {"serper": "https://google.serper.dev", "brave": "https://api.search.brave.com",
                            "tavily": "https://api.tavily.com", "exa": "https://api.exa.ai"}
        for provider, key, search in providers:
            if not key:
                continue
            try:
                self.limiter.check_cooldown(provider_origins[provider])
                results = await search(query, key)
            except (httpx.HTTPError, SourceFetchError, KeyError, TypeError, ValueError, AttributeError) as error:
                status, code = _search_error_status(error)
                if isinstance(error, httpx.HTTPStatusError) and status in {"quota_or_payment", "rate_limited"}:
                    self.limiter.pause(provider_origins[provider], error.response.headers.get("retry-after"))
                attempts.append({
                    "provider": provider, "status": status,
                    "exception_type": _exception_type(error),
                    **({"status_code": code} if code else {}),
                })
                errors.append(f"{provider}: {status}" + (f" ({code})" if code else ""))
                continue
            search_succeeded = True
            attempts.append({"provider": provider, "status": "success" if results else "empty"})
            if results:
                return results
        if errors and not search_succeeded:
            raise SourceFetchError("search unavailable: " + "; ".join(errors))
        return []

    async def _search_serper(self, query: str, key: str) -> list[dict[str, str]]:
        response = await self.client.post("https://google.serper.dev/search", headers={"X-API-KEY": key}, json={"q": query, "num": 12})
        response.raise_for_status()
        return _search_result_links(response.json(), ("organic",), "link")

    async def _search_brave(self, query: str, key: str) -> list[dict[str, str]]:
        response = await self.client.get("https://api.search.brave.com/res/v1/web/search", headers={"X-Subscription-Token": key}, params={"q": query, "count": 12})
        response.raise_for_status()
        return _search_result_links(response.json(), ("web", "results"), "url")

    async def _search_tavily(self, query: str, key: str) -> list[dict[str, str]]:
        response = await self.client.post(
            "https://api.tavily.com/search",
            headers={"Authorization": f"Bearer {key}"},
            json={"query": query, "max_results": 12},
        )
        response.raise_for_status()
        return _search_result_links(response.json(), ("results",), "url")

    async def _search_exa(self, query: str, key: str) -> list[dict[str, str]]:
        response = await self.client.post("https://api.exa.ai/search", headers={"x-api-key": key}, json={"query": query, "numResults": 12})
        response.raise_for_status()
        return _search_result_links(response.json(), ("results",), "url")


def make_source(
    definition: SourceDefinition,
    client: httpx.AsyncClient,
    robots_policy: RobotsPolicy | None = None,
    safety: URLSafety | None = None,
    limiter: RequestLimiter | None = None,
    *,
    discovery_cursor: int = 0,
) -> EventSource:
    if definition.adapter == "public_page":
        return PublicPageEventSource(definition, client, robots_policy, safety, limiter,
                                     discovery_cursor=discovery_cursor)
    if definition.adapter == "search":
        return SearchEventSource(definition, client, robots_policy, safety, limiter,
                                 discovery_cursor=discovery_cursor)
    raise ValueError(f"unsupported source adapter: {definition.adapter}")


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else [value] if value is not None else []


def _first_present(mapping: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def _text(value: Any) -> str | None:
    if isinstance(value, str):
        return " ".join(value.split()) or None
    if isinstance(value, dict):
        return _text(value.get("name") or value.get("title") or value.get("@id"))
    return None


def _localized(naive: datetime, tz: str, *, strict: bool) -> datetime | None:
    zone = ZoneInfo(tz)
    localized = naive.replace(tzinfo=zone)
    # A missing offset cannot disambiguate a DST fold or a skipped clock time.
    if strict and localized.utcoffset() != localized.replace(fold=1).utcoffset():
        return None
    return localized.astimezone(UTC)


def _event_timezone(value: Any) -> str | None:
    name = _text(value)
    if name:
        try:
            ZoneInfo(name)
        except (ZoneInfoNotFoundError, ValueError):
            return None
    return name


def _parse_time(value: Any, tz: str | None = "Asia/Kolkata", *, require_clock: bool = False) -> datetime | None:
    text = _text(value)
    if not text or (require_clock and not re.match(r"^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:?\d{2}", text)):
        return None
    try:
        parsed = date_parser.isoparse(text)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        return _localized(parsed, tz, strict=require_clock) if tz else None
    return parsed.astimezone(UTC)


def _json_nodes(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, dict):
        nodes = [value]
        for key in ("@graph", "events", "data", "results", "items", "edges", "itemListElement"):
            child = value.get(key)
            if isinstance(child, (dict, list)):
                nodes.extend(_json_nodes(child))
        if "ListItem" in str(value.get("@type", "")) and isinstance(value.get("item"), (dict, list)):
            nodes.extend(_json_nodes(value["item"]))
        return nodes
    if isinstance(value, list):
        return [node for item in value for node in _json_nodes(item)]
    return []


def _location(value: Any) -> tuple[str | None, str | None, str | None]:
    if isinstance(value, str):
        return value, city_from_venue(value), None
    if not isinstance(value, dict):
        return None, None, None
    address = value.get("address") if isinstance(value.get("address"), dict) else value
    street = _text(address.get("streetAddress"))
    name = _text(value.get("name"))
    city = _text(address.get("addressLocality") or address.get("city"))
    return (name or street, city or city_from_venue(street),
            _text(address.get("addressCountry") or address.get("country")))


def _event_type(title: str, description: str) -> EventType:
    text = f"{title} {description}".casefold()
    pairs = (("buildathon", EventType.BUILDATHON), ("hackathon", EventType.HACKATHON), ("competition", EventType.COMPETITION), ("challenge", EventType.COMPETITION), ("workshop", EventType.WORKSHOP), ("hands-on", EventType.WORKSHOP), ("conference", EventType.CONFERENCE), ("summit", EventType.CONFERENCE), ("meetup", EventType.MEETUP))
    for needle, event_type in pairs:
        if needle in text:
            return event_type
    return EventType.TALK if any(x in text for x in ("talk", "speaker", "session", "webinar")) else EventType.UNKNOWN


def _registration_state(text: str) -> RegistrationState:
    lowered = text.casefold()
    if lowered.strip() in {"open", "registration_open", "registration open"}:
        return RegistrationState.OPEN
    if re.search(r"\bcancel(?:led|ed|lation)?\b", lowered):
        return RegistrationState.CANCELLED
    if "postpon" in lowered:
        return RegistrationState.POSTPONED
    if "sold out" in lowered:
        return RegistrationState.SOLD_OUT
    if "almost full" in lowered:
        return RegistrationState.OPEN
    if "waitlist" in lowered:
        return RegistrationState.WAITLIST
    if re.search(r"\b(?:registration(?:s)? (?:are|have|is) )?closed\b", lowered) or "ended" in lowered:
        return RegistrationState.CLOSED
    return (
        RegistrationState.OPEN
        if re.search(
            r"\b(register|registration(?:s)? (?:are )?(?:now )?open(?:ed)?|rsvp|apply now|tickets? available)\b",
            lowered,
        )
        else RegistrationState.UNKNOWN
    )


def _offer_values(
    offers: Any, tz: str | None = None
) -> tuple[str | None, str | None, str | None, datetime | None, bool]:
    prices: list[str] = []
    registration_url: str | None = None
    availability: str | None = None
    valid_from: datetime | None = None
    has_paid_offer = False
    for offer in _as_list(offers):
        if isinstance(offer, (str, int, float)) and not isinstance(offer, bool):
            if price := normalize_price(offer):
                prices.append(price)
                has_paid_offer = has_paid_offer or has_explicit_paid_price(price)
            continue
        if not isinstance(offer, dict):
            continue
        price = normalize_price(_first_present(offer, "price", "amount", "fee"))
        currency = _text(offer.get("priceCurrency") or offer.get("currency"))
        if price:
            offer_price = f"{currency or ''} {price}".strip()
            prices.append(offer_price)
            has_paid_offer = has_paid_offer or has_explicit_paid_price(price) or has_explicit_paid_price(offer_price)
        registration_url = registration_url or _text(offer.get("url") or offer.get("checkoutUrl"))
        availability = availability or _text(offer.get("availability"))
        valid_from = valid_from or _parse_time(offer.get("validFrom"), tz)
    # A multi-tier offer may include free admission and a paid pass/workshop.
    # Retain every explicitly displayed price so policy can reject any paid tier.
    return "; ".join(dict.fromkeys(prices)) or None, registration_url, availability, valid_from, has_paid_offer


def _schema_registration_state(event_status: Any, availability: str | None) -> RegistrationState:
    status = _text(event_status) or ""
    availability_text = availability or ""
    combined = f"{status} {availability_text}".casefold()
    if "eventcancelled" in combined or "cancel" in combined:
        return RegistrationState.CANCELLED
    if "postpon" in combined:
        return RegistrationState.POSTPONED
    if "soldout" in combined or "outofstock" in combined:
        return RegistrationState.SOLD_OUT
    if "discontinued" in combined or "closed" in combined or "ended" in combined:
        return RegistrationState.CLOSED
    if "instock" in combined or "preorder" in combined:
        return RegistrationState.OPEN
    return RegistrationState.UNKNOWN


def _is_paid(price: str | None) -> bool:
    return has_explicit_paid_price(price)


def _format(value: Any, venue: str | None, is_online: Any = None) -> EventFormat:
    # An event's explicit attendance mode outranks venue and online flags.
    # In particular, a venue or unrelated page prose must not turn an
    # OfflineEventAttendanceMode event into an online one.
    mode = (_text(value) or "").casefold()
    in_person = "offline" in mode or "in person" in mode or "in-person" in mode
    online = bool(re.fullmatch(
        r"(?:https?://schema\.org/onlineeventattendancemode|onlineeventattendancemode|"
        r"(?:live )?(?:online|virtual)(?: (?:event|only|training|workshop|webinar|meetup))?(?: \(virtual\))?)",
        mode,
    ))
    if "hybrid" in mode or "mixed" in mode or (in_person and re.search(r"\b(?:online|virtual)\b", mode)):
        return EventFormat.HYBRID
    if in_person:
        return EventFormat.IN_PERSON
    if online:
        return EventFormat.ONLINE
    if str(is_online).casefold() == "true":
        return EventFormat.ONLINE
    venue_text = (venue or "").casefold()
    if re.fullmatch(r"(?:live )?(?:online|virtual)(?: event| only)?", venue_text):
        return EventFormat.ONLINE
    return EventFormat.IN_PERSON if venue else EventFormat.UNKNOWN


def _local_datetime(node: dict[str, Any], prefix: str) -> str | None:
    """Combine documented Meetup-style local date/time fields when present."""

    date = _text(node.get(f"{prefix}_date") or node.get(f"{prefix}Date"))
    time = _text(node.get(f"{prefix}_time") or node.get(f"{prefix}Time"))
    return f"{date}T{time}" if date and time else date


def _candidate_from_mapping(
    node: dict[str, Any],
    page_url: str,
    source_name: str,
    observed_at: datetime,
    parser_name: str,
    tz: str | None = None,
) -> EventCandidate | None:
    title = _text(node.get("name") or node.get("title") or node.get("eventName"))
    raw_start = (
        node.get("startDate")
        or node.get("start_time")
        or node.get("startTime")
        or node.get("starts_at")
        or node.get("start_at")
        or node.get("startAt")
        or node.get("start")
        or _local_datetime(node, "local")
    )
    kind = node.get("@type") or node.get("type") or ""
    description = _text(node.get("description") or node.get("summary") or node.get("about") or node.get("blurb")) or ""
    event_url = _text(node.get("url") or node.get("eventUrl") or node.get("event_url") or node.get("permalink") or node.get("link")) or page_url
    venue, city, country = _location(
        node.get("location") or node.get("venue") or node.get("geo_address_info") or {"city": node.get("city")}
    )
    location = node.get("location")
    virtual_location = any(
        isinstance(place, dict) and "VirtualLocation" in _as_list(place.get("@type"))
        for place in _as_list(location)
    )
    mode = node.get("eventAttendanceMode") or node.get("format") or node.get("event_format") or node.get("mode")
    physical_location = any(
        isinstance(place, dict) and "Place" in _as_list(place.get("@type"))
        for place in _as_list(location)
    )
    if not mode and virtual_location and physical_location:
        mode = "hybrid"
    ambiguous_physical_location = False
    if isinstance(location, list):
        physical = {
            _location(place) for place in location
            if isinstance(place, str) or (isinstance(place, dict)
                                         and "VirtualLocation" not in _as_list(place.get("@type")))
        }
        if len(physical) == 1:
            venue, city, country = next(iter(physical))
        elif len(physical) > 1:
            ambiguous_physical_location = True
            venue = city = country = None
    event_format = _format(mode, venue, node.get("isOnline") or node.get("is_online") or virtual_location)
    online = event_format == EventFormat.ONLINE
    tz = (_event_timezone(node.get("timeZone") or node.get("timezone")) or tz) if online else tz or "Asia/Kolkata"
    start = _parse_time(raw_start, tz, require_clock=online)
    if not title or not ("event" in str(kind).casefold() or start or node.get("registrationDeadline")):
        return None
    price, offer_url, offer_availability, offer_valid_from, has_paid_offer = _offer_values(
        node.get("offers") or node.get("ticket") or node.get("pricing") or node.get("tickets"), tz
    )
    price = price or normalize_price(_first_present(node, "price", "fee", "price_text"))
    if not price and node.get("isAccessibleForFree") is True:
        price = "Free admission"
    admission_statement = free_admission_statement(description)
    price = price or admission_statement
    registration_url = _text(node.get("registrationUrl") or node.get("registration_url") or node.get("registrationLink") or node.get("registerUrl") or node.get("applyUrl") or node.get("actionUrl")) or offer_url or event_url
    eligibility = _text(node.get("eligibility") or node.get("eligibility_text") or node.get("eligibilityText") or node.get("audience") or node.get("requirements"))
    speakers = [name for item in _as_list(node.get("performer") or node.get("speakers") or node.get("speaker") or node.get("presenters")) if (name := _text(item))]
    explicit_registration_status = _text(
        node.get("registrationStatus") or node.get("registration_state") or node.get("eventStatus")
    )
    if explicit_registration_status is None and node.get("isRegistrationOpen") is True:
        explicit_registration_status = "open"
    state_text = " ".join(
        filter(
            None,
            [
                title,
                description,
                explicit_registration_status,
                price,
            ],
        )
    )
    evidence = SourceEvidence(source_name=source_name, source_url=page_url, observed_at=observed_at, raw_id=_text(node.get("@id") or node.get("id")), facts={"parser": parser_name, "event": node, "source_timezone": tz})
    if isinstance(location, list) and not online:
        evidence.facts["ambiguous_physical_location"] = ambiguous_physical_location
    if online and start:
        evidence.facts["online_start"] = start.isoformat()
    if admission_statement:
        evidence.facts["admission_statement"] = admission_statement
    schema_state = _schema_registration_state(node.get("eventStatus"), offer_availability)
    parsed_state = _registration_state(explicit_registration_status) if explicit_registration_status else _registration_state(state_text)
    return EventCandidate(
        title=title, canonical_url=urljoin(page_url, event_url), source_url=page_url, source_name=source_name,
        organizer=_text(node.get("organizer") or node.get("host") or node.get("organization") or node.get("organizerName")), description=description,
        starts_at=start, ends_at=_parse_time(node.get("endDate") or node.get("end_time") or node.get("endTime") or node.get("ends_at") or node.get("end_at") or node.get("endAt") or _local_datetime(node, "local_end"), tz),
        venue=venue, city=city, country=country, format=event_format,
        event_type=_event_type(title, description), registration_state=(
            schema_state if schema_state != RegistrationState.UNKNOWN else parsed_state
        ), registration_url=urljoin(page_url, registration_url),
        registration_deadline=_parse_time(node.get("registrationDeadline") or node.get("registration_deadline") or node.get("registration_closes_at") or node.get("applicationDeadline") or node.get("deadline"), tz),
        registration_opened_at=_parse_time(node.get("registrationOpenedAt") or node.get("registration_opened_at") or node.get("registration_opened") or node.get("registrationOpenDate") or node.get("registrationDate"), tz) or offer_valid_from,
        price_text=price, is_explicitly_paid=has_paid_offer or _is_paid(price), eligibility_text=eligibility, speakers=speakers,
        topics=[topic for topic in _as_list(node.get("topics") or node.get("tags") or node.get("categories")) if isinstance(topic, str)], evidence=evidence,
    )


def _html_card_candidates(
    soup: BeautifulSoup,
    page_url: str,
    source_name: str,
    observed_at: datetime,
    platform: str | None,
    tz: str | None = None,
) -> list[EventCandidate]:
    selector = PLATFORM_CARD_SELECTORS.get(platform or "", "[data-event], [class*='event-card'], article")
    candidates: list[EventCandidate] = []
    for card in soup.select(selector):
        anchor = card.select_one("a[href]")
        title_node = card.select_one("[data-event-title], [class*='title'], h1, h2, h3, h4") or anchor
        title = title_node.get_text(" ", strip=True) if title_node else ""
        if not title or not anchor:
            continue
        attrs = card.attrs
        mapping: dict[str, Any] = {
            "@type": "Event", "name": title, "url": anchor.get("href"), "description": card.get_text(" ", strip=True)[:2000],
            "startDate": attrs.get("data-start") or attrs.get("data-start-date") or attrs.get("data-start-time"),
            "endDate": attrs.get("data-end") or attrs.get("data-end-date"), "registrationDeadline": attrs.get("data-registration-deadline") or attrs.get("data-deadline"),
            "registrationUrl": attrs.get("data-registration-url") or attrs.get("data-register-url"), "price": attrs.get("data-price"),
            "registrationStatus": attrs.get("data-registration-state") or attrs.get("data-registration-status"),
            "registrationOpenedAt": attrs.get("data-registration-opened-at") or attrs.get("data-registration-open-date"),
            "eligibility": attrs.get("data-eligibility"), "location": {"name": attrs.get("data-venue"), "city": attrs.get("data-city")}, "format": attrs.get("data-format"),
        }
        candidate = _candidate_from_mapping(mapping, page_url, source_name, observed_at, f"{platform or 'generic'}:html", tz)
        if candidate:
            candidates.append(candidate)
    return candidates


def _label_value(soup: BeautifulSoup, labels: tuple[str, ...]) -> str | None:
    """Read documented label/value adjacency without guessing from page prose."""

    normalized_labels = {label.casefold() for label in labels}
    for text_node in soup.find_all(string=True):
        label = " ".join(text_node.strip().split()).casefold()
        if label.rstrip(":") not in normalized_labels:
            continue
        parent = text_node.parent
        sibling = parent.find_next_sibling()
        if sibling:
            value = sibling.get_text(" ", strip=True)
            if value:
                return value
        if parent.name in {"dt", "th"}:
            sibling = parent.find_next_sibling(["dd", "td"])
            if sibling:
                value = sibling.get_text(" ", strip=True)
                if value:
                    return value
        container = parent.parent
        if container:
            value = container.get_text(" ", strip=True)
            value = re.sub(rf"^{re.escape(text_node.strip())}\s*:?[\s-]*", "", value, flags=re.I)
            if value and value != text_node.strip():
                return value
    return None


_MONTH_NAME_PATTERN = re.compile(
    r"\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?"
    r"|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\b",
    re.I,
)
_YEAR_LAST_NUMERIC_DATE_PATTERN = re.compile(r"\b\d{1,2}[-/]\d{1,2}[-/]20\d{2}\b")
_NAMED_MONTH_DAY_PATTERN = re.compile(
    rf"(?:\b\d{{1,2}}(?:st|nd|rd|th)?[\s,/-]+{_MONTH_NAME_PATTERN.pattern}"
    rf"|{_MONTH_NAME_PATTERN.pattern}[\s,/-]+\d{{1,2}}(?:st|nd|rd|th)?(?!\d))",
    re.I,
)
# An explicit year-first numeric date (e.g. "2026-10-11") is already
# unambiguous: the two-digit fields that follow are month-then-day. The
# source's dayfirst preference must only disambiguate genuinely ambiguous,
# year-last numeric dates (e.g. "03/04/2026"); dateutil's dayfirst otherwise
# also reorders an already-unambiguous year-first date's month/day pair.
_YEAR_FIRST_NUMERIC_DATE_PATTERN = re.compile(r"\b20\d{2}[-/]\d{1,2}[-/]\d{1,2}\b")


def _label_time(value: str | None, tz: str | None = "Asia/Kolkata", dayfirst: bool = True, *, require_clock: bool = False) -> datetime | None:
    """Parse an explicitly labelled full date only; never supply a missing month/day/year."""

    if not value or not re.search(r"\b20\d{2}\b", value):
        return None
    if not (
        _NAMED_MONTH_DAY_PATTERN.search(value)
        or _YEAR_FIRST_NUMERIC_DATE_PATTERN.search(value)
        or _YEAR_LAST_NUMERIC_DATE_PATTERN.search(value)
    ):
        return None
    if require_clock and not re.search(r"\b(?:\d{1,2}:\d{2}|\d{1,2}\s*[ap]m)\b", value, re.I):
        return None
    effective_dayfirst = False if _YEAR_FIRST_NUMERIC_DATE_PATTERN.search(value) else dayfirst
    if require_clock:
        # dateutil interprets GMT+/- as a POSIX-style offset with the sign
        # reversed. Published numeric offsets use their ordinary ISO sign.
        value = re.sub(r"\b(?:GMT|UTC)\s*(?=[+-]\d{1,2}(?::?\d{2})?\b)", "", value, flags=re.I)
    try:
        with warnings.catch_warnings():
            if require_clock:
                warnings.simplefilter("error", date_parser.UnknownTimezoneWarning)
            parsed = date_parser.parse(value, fuzzy=True, dayfirst=effective_dayfirst)
    except (TypeError, ValueError, OverflowError, date_parser.UnknownTimezoneWarning):
        return None
    if parsed.tzinfo is None:
        return _localized(parsed, tz, strict=require_clock) if tz else None
    return parsed.astimezone(UTC)


def _semantic_candidate(
    soup: BeautifulSoup,
    page_url: str,
    source_name: str,
    observed_at: datetime,
    platform: str | None,
    tz: str | None = None,
    dayfirst: bool = True,
) -> EventCandidate | None:
    """Platform-detail fallback for public pages whose facts are semantic labels."""

    title_node = soup.select_one("h1, main h2")
    title = title_node.get_text(" ", strip=True) if title_node else ""
    if not title:
        return None
    event_container = title_node.find_parent(["main", "article"])
    # Scope detail facts to the event, excluding navigation and neighboring cards.
    price_scope = BeautifulSoup(str(event_container or soup), "html.parser")
    for unrelated in price_scope.select(
        "aside, nav, footer, header:not(:has(h1)), .event-card, [data-event-id], "
        "[class*='related'], [class*='recommend']"
    ):
        if unrelated.name is None:
            continue
        heading = unrelated.select_one("h1")
        if heading and heading.get_text(" ", strip=True) == title:
            continue
        unrelated.decompose()
    venue = _label_value(price_scope, ("venue", "location", "address", "where"))
    format_text = _label_value(price_scope, ("format", "event format", "mode", "how to attend"))
    event_format = _format(format_text, venue)
    online = event_format == EventFormat.ONLINE
    scope = price_scope if online else soup
    tz = (_event_timezone(_label_value(scope, ("time zone", "timezone"))) or tz) if online else tz or "Asia/Kolkata"
    starts_text = _label_value(scope, ("starts", "runs from", "happening", "date and time", "date & time", "date"))
    starts_at = _label_time(starts_text, tz, dayfirst, require_clock=online)
    if starts_at is None:
        time_node = scope.select_one("time[datetime]")
        starts_at = _parse_time(time_node.get("datetime") if time_node else None, tz, require_clock=online)
    if not starts_at and not online:
        return None
    ends_at = _label_time(_label_value(scope, ("ends", "ends at", "runs until")), tz, dayfirst, require_clock=online)
    city = city_from_venue(venue)
    organizer = _label_value(scope, ("presented by", "hosted by", "host", "organizer"))
    registration_state_text = _label_value(
        scope, ("registration", "registration status", "applications", "application status", "status"),
    )
    page_text = scope.get_text(" ", strip=True)
    # Generic Meetup prose can describe a possible waitlist rather than current RSVP.
    registration_state = _registration_state(
        registration_state_text if registration_state_text else ("" if platform == "meetup" or online else page_text)
    )
    deadline = _label_time(
        _label_value(scope, ("registration deadline", "apply by", "sales end", "applications close")),
        tz, dayfirst, require_clock=online,
    )
    eligibility = _label_value(scope, ("eligibility", "who can participate", "who can apply"))
    price = _label_value(price_scope, ("fee", "cost", "price", "entry fee"))
    registration_anchor = scope.find(
        "a",
        href=True,
        string=re.compile(r"register|registration|rsvp|apply|ticket", re.I),
    )
    registration_url = urljoin(page_url, registration_anchor["href"]) if registration_anchor else page_url
    speakers_value = _label_value(scope, ("speakers", "speaker"))
    speakers = [speakers_value] if speakers_value else []
    evidence = SourceEvidence(
        source_name=source_name,
        source_url=page_url,
        observed_at=observed_at,
        facts={"parser": f"{platform or 'generic'}:semantic_labels", "admission_price": price},
    )
    if online and starts_at:
        evidence.facts["online_start"] = starts_at.isoformat()
    description = _label_value(scope, ("agenda", "description", "about this event")) if online else None
    return EventCandidate(
        title=title,
        canonical_url=page_url,
        source_url=page_url,
        source_name=source_name,
        organizer=organizer,
        description=description or "",
        starts_at=starts_at,
        ends_at=ends_at,
        venue=venue,
        city=city,
        format=event_format,
        event_type=_event_type(title, page_text),
        registration_state=registration_state,
        registration_url=registration_url,
        registration_deadline=deadline,
        registration_opened_at=_label_time(
            _label_value(
                soup,
                ("registration opened", "registration open date", "applications opened"),
            ),
            tz,
            dayfirst,
        ),
        price_text=price,
        is_explicitly_paid=_is_paid(price),
        eligibility_text=eligibility,
        speakers=speakers,
        evidence=evidence,
    )


_MEETUP_MODES = {"PHYSICAL": "offline", "ONLINE": "online", "HYBRID": "mixed"}
_MEETUP_RSVP_STATES = {
    "JOIN_OPEN": RegistrationState.OPEN,
    "CLOSED": RegistrationState.CLOSED,
    "WAITLIST": RegistrationState.WAITLIST,
}


def _first_path_segment(url: str) -> str:
    return urlsplit(url).path.strip("/").split("/")[0].casefold()


def _meetup_apollo_candidates(
    soup: BeautifulSoup,
    page_url: str,
    source_name: str,
    observed_at: datetime,
    tz: str | None = None,
) -> list[EventCandidate] | None:
    """Read a Meetup page's own public Apollo state, scoped to the page's group."""
    script = soup.select_one("script#__NEXT_DATA__")
    if script is None:
        return None
    try:
        state = json.loads(script.get_text())["props"]["pageProps"]["__APOLLO_STATE__"]
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(state, dict):
        return None
    root = state.get("ROOT_QUERY")
    root = root if isinstance(root, dict) else {}
    slug = _first_path_segment(page_url)

    def in_scope_group(ref: Any) -> dict[str, Any] | None:
        group = state.get(ref.get("__ref", "")) if isinstance(ref, dict) else None
        if not isinstance(group, dict) or str(group.get("urlname") or "").casefold() != slug:
            return None
        return None if group.get("isPrivate") is True else group

    refs: list[Any] = []
    for key, value in root.items():
        if key.startswith("groupByUrlname:"):
            group = in_scope_group(value)
            for group_key, connection in (group or {}).items():
                if group_key.startswith("events(") and '"afterDateTime"' in group_key and isinstance(connection, dict):
                    refs.extend(
                        edge["node"].get("__ref")
                        for edge in connection.get("edges") or []
                        if isinstance(edge, dict) and isinstance(edge.get("node"), dict)
                    )
        elif key.startswith("event(") and isinstance(value, dict):
            refs.append(value.get("__ref"))

    candidates: list[EventCandidate] = []
    for ref in dict.fromkeys(ref for ref in refs if isinstance(ref, str)):
        node = state.get(ref)
        if not isinstance(node, dict):
            continue
        event_url = node.get("eventUrl")
        if (
            not isinstance(event_url, str)
            or _first_path_segment(event_url) != slug
            or (urlsplit(event_url).hostname or "").casefold() not in {"meetup.com", "www.meetup.com"}
        ):
            continue
        group = in_scope_group(node.get("group"))
        if group is None or node.get("status") not in {"ACTIVE", "CANCELLED"}:
            continue
        online = node.get("eventType") == "ONLINE" or node.get("isOnline") is True
        mapping: dict[str, Any] = {
            "@type": "Event", "name": node.get("title"), "url": event_url,
            "description": node.get("description"), "startDate": node.get("dateTime"),
            "endDate": node.get("endTime"), "organizer": group.get("name"),
            "eventAttendanceMode": _MEETUP_MODES.get(node.get("eventType")),
            "isOnline": node.get("isOnline"),
        }
        venue = state.get(node["venue"].get("__ref", "")) if isinstance(node.get("venue"), dict) else None
        if isinstance(venue, dict) and not online:
            mapping["location"] = {
                "name": venue.get("name"),
                "address": {"streetAddress": venue.get("address"), "addressLocality": venue.get("city")},
            }
        fee_present = "feeSettings" in node
        fee = node.get("feeSettings")
        unresolved_ref = False
        if isinstance(fee, dict) and isinstance(fee.get("__ref"), str):
            fee = state.get(fee["__ref"])
            unresolved_ref = not isinstance(fee, dict)
        paid = False
        sanitized_fee = None
        suppressed = False
        # Only a literal null fee on a confirmed non-network event is free evidence.
        if node.get("feeSettings", False) is None and node.get("isNetworkEvent") is False:
            if mentions_payment_terms(f"{mapping['name'] or ''} {mapping['description'] or ''}"):
                suppressed = True
            else:
                mapping["price"] = MEETUP_NO_FEE_TEXT
        elif isinstance(fee, dict):
            amount = fee.get("amount")
            sanitized_fee = {key: fee.get(key) for key in ("amount", "currency", "accepts")}
            if isinstance(amount, (int, float)) and not isinstance(amount, bool) and isfinite(amount) and amount > 0:
                mapping["price"] = f"{fee.get('currency') or ''} {normalize_price(amount)}".strip()
                paid = True
        candidate = _candidate_from_mapping(mapping, page_url, source_name, observed_at, "meetup:apollo", tz)
        if candidate is None:
            continue
        candidate.is_explicitly_paid = candidate.is_explicitly_paid or paid
        rsvp_state = node.get("rsvpState")
        rsvp_settings = node.get("rsvpSettings")
        if node.get("status") == "CANCELLED":
            candidate.registration_state = RegistrationState.CANCELLED
        elif isinstance(rsvp_settings, dict) and rsvp_settings.get("rsvpsClosed") is True and rsvp_state != "WAITLIST":
            candidate.registration_state = RegistrationState.CLOSED
        else:
            candidate.registration_state = _MEETUP_RSVP_STATES.get(rsvp_state, RegistrationState.UNKNOWN)
        candidate.evidence.raw_id = str(node["id"]) if node.get("id") else None
        # Only sanitized facts are kept; the raw node carries member data.
        if unresolved_ref:
            candidate.evidence.facts["meetup_fee_settings"] = {"unresolved_ref": True}
        elif fee_present:
            candidate.evidence.facts["meetup_fee_settings"] = (
                sanitized_fee if fee is None or isinstance(fee, dict) else {"unparsed_type": type(fee).__name__}
            )
        if mapping.get("price") == MEETUP_NO_FEE_TEXT:
            candidate.evidence.facts["admission_evidence"] = "meetup_fee_settings_null"
        elif suppressed:
            candidate.evidence.facts["admission_evidence"] = "meetup_fee_settings_null_suppressed_by_payment_terms"
        if isinstance(node.get("status"), str):
            candidate.evidence.facts["meetup_status"] = node["status"]
        if isinstance(rsvp_state, str):
            candidate.evidence.facts["meetup_rsvp_state"] = rsvp_state
        candidates.append(candidate)
    return candidates


OCG_APPROVAL_TEXT = "Attendee approval required"
_OCG_ATTENDANCE_ATTRS = {
    "data-canceled": "canceled",
    "data-event-timezone": "event_timezone",
    "data-registration-window-open": "registration_window_open",
    "data-registration-window-message": "registration_window_message",
    "data-is-simple-rsvp": "is_simple_rsvp",
    "data-paid-capable": "paid_capable",
    "data-ticket-is-free-only": "ticket_is_free_only",
    "data-has-sold-out-ticket-types": "has_sold_out_ticket_types",
    "data-attendee-approval-required": "attendee_approval_required",
    "data-starts": "starts",
    "data-waitlist-enabled": "waitlist_enabled",
}
_OCG_FULL_DATE = re.compile(r"[A-Z][a-z]+ \d{1,2}, 20\d{2}")
_OCG_TIME_RANGE = re.compile(r"(\d{1,2}:\d{2} [AP]M) - (\d{1,2}:\d{2} [AP]M) [A-Z]{2,5}")
_OCG_GROUP_PATH = re.compile(r"/[a-z0-9-]+/group/[a-z0-9]+")
_OCG_EVENT_PATH = re.compile(r"/[a-z0-9-]+/group/[a-z0-9]+/event/[a-z0-9]+/?")


def _ocg_text(node: Tag | None) -> str | None:
    return (" ".join(node.get_text(" ", strip=True).split()) or None) if node is not None else None


def _ocg_end_time(panel: Tag | None, starts_at: datetime, event_timezone: str | None) -> datetime | None:
    """Displayed end time, used only when the same panel's start matches data-starts."""
    if panel is None or not event_timezone:
        return None
    try:
        zone = ZoneInfo(event_timezone)
    except (ZoneInfoNotFoundError, ValueError):
        return None
    texts = [_ocg_text(child) or "" for child in panel.find_all("div", recursive=False)]
    day = next((text for text in texts if _OCG_FULL_DATE.fullmatch(text)), None)
    hours = next((match for text in texts if (match := _OCG_TIME_RANGE.fullmatch(text))), None)
    if day is None or hours is None:
        return None
    try:
        start = date_parser.parse(f"{day} {hours.group(1)}").replace(tzinfo=zone)
        end = date_parser.parse(f"{day} {hours.group(2)}").replace(tzinfo=zone)
    except (TypeError, ValueError, OverflowError):
        return None
    if start.astimezone(UTC) != starts_at or end <= start:
        return None
    return end.astimezone(UTC)


def _ocg_event_candidates(
    soup: BeautifulSoup,
    page_url: str,
    source_name: str,
    observed_at: datetime,
    tz: str | None = None,
) -> list[EventCandidate] | None:
    """Read an Open Community Groups event page's own public attendance attributes."""
    container = soup.select_one("div#attendance-container-main[data-attendance-container]")
    if container is None:
        if _OCG_EVENT_PATH.fullmatch(urlsplit(page_url).path):
            return []  # Event URL whose widget markup drifted: fail closed, no page-prose fallback.
        return None  # Not an OCG event page (e.g. group listing): existing parsers apply.
    attendance = {
        key: " ".join(str(container.get(attr)).split())
        for attr, key in _OCG_ATTENDANCE_ATTRS.items()
        if container.get(attr) is not None
    }
    header = container.find_parent("div", class_="grid")
    heading = header.select_one("h1") if header is not None else None
    title = _ocg_text(heading)
    if heading is None or not title:
        return []  # The page owns its widget; never fall back to page-wide prose.
    organizer = None
    group_anchor = heading.find_previous_sibling("a", href=True)
    if group_anchor is not None:
        try:
            group_path = urlsplit(urljoin(page_url, group_anchor["href"])).path.rstrip("/")
        except ValueError:
            group_path = ""
        if _OCG_GROUP_PATH.fullmatch(group_path) and urlsplit(page_url).path.startswith(f"{group_path}/event/"):
            organizer = _ocg_text(group_anchor)
    venue = None
    for label in soup.find_all("div", string=re.compile(r"^\s*Location\s*$")):
        card = label.parent.parent if label.parent is not None else None
        if card is None or label.find_parent(attrs={"role": "dialog"}) is not None:
            continue
        venue = next((text for pill in card.select("div.absolute.bottom-2.left-2")
                      if pill.find_parent(attrs={"role": "dialog"}) is None and (text := _ocg_text(pill))), None)
        break
    city = city_from_venue(venue)
    badge = _ocg_text(header.select_one("span.custom-badge")) if header is not None else None
    mode = badge if badge and badge.casefold() in {"in-person", "virtual", "hybrid"} else None
    event_format = _format(mode, venue)
    online = event_format == EventFormat.ONLINE
    event_zone = _event_timezone(attendance.get("event_timezone"))
    starts_at = _parse_time(attendance.get("starts"), event_zone or tz or (
        None if online else "Asia/Kolkata"), require_clock=online)
    if not starts_at and not online:
        return []
    tickets = [
        {
            "price_minor": " ".join(str(ticket.get("data-ticket-price-minor", "")).split()),
            "sold_out": " ".join(str(ticket.get("data-ticket-sold-out", "")).split()),
            "purchasable": " ".join(str(ticket.get("data-ticket-purchasable", "")).split()),
        }
        for ticket in container.select("input[data-attendance-role='ticket-type-option']")
    ]
    badges = [_ocg_text(node) or "" for node in container.select("[data-attendance-role='ticket-type-price-badge']")]
    paid = any(ticket["price_minor"].isdecimal() and int(ticket["price_minor"]) > 0 for ticket in tickets)
    free = (
        not paid
        and attendance.get("ticket_is_free_only") == "true"
        and attendance.get("paid_capable") != "true"
        and bool(tickets)
        and all(ticket["price_minor"] == "0" for ticket in tickets)
        and bool(badges)
        and all(text.casefold() == "free" for text in badges)
    )
    price = "Free" if free else (next((text for text in badges if text and text.casefold() != "free"), None) if paid else None)
    if attendance.get("canceled") == "true":
        state = RegistrationState.CANCELLED
    elif tickets and all(ticket["sold_out"] == "true" for ticket in tickets):
        state = RegistrationState.WAITLIST if attendance.get("waitlist_enabled") == "true" else RegistrationState.SOLD_OUT
    elif attendance.get("registration_window_open") == "true":
        state = RegistrationState.OPEN
    elif attendance.get("registration_window_open") == "false" and attendance.get(
        "registration_window_message", ""
    ).casefold().startswith("registration closed"):
        state = RegistrationState.CLOSED
    else:
        state = RegistrationState.UNKNOWN
    about = next((node for node in soup.find_all("div", string=re.compile(r"^\s*About this event\s*$"))), None)
    description = (_ocg_text(about.find_next_sibling("div")) if about is not None else None) or ""
    description = description[:2000]
    page_view = soup.select_one("[data-page-view][data-entity-type='event'][data-entity-id]")
    facts: dict[str, Any] = {
        "parser": "ocg:attendance",
        "source_timezone": tz,
        "ocg_attendance": attendance,
        "ocg_tickets": tickets,
        "admission_price": price,
    }
    if online and starts_at:
        facts["online_start"] = starts_at.isoformat()
    return [EventCandidate(
        title=title, canonical_url=page_url, source_url=page_url, source_name=source_name,
        organizer=organizer, description=description, starts_at=starts_at,
        ends_at=_ocg_end_time(soup.select_one("[data-registration-window-date-panel]"), starts_at,
                              attendance.get("event_timezone")) if starts_at else None,
        venue=venue, city=city, format=event_format, event_type=_event_type(title, description),
        registration_state=state, registration_url=page_url, price_text=price, is_explicitly_paid=paid,
        eligibility_text=OCG_APPROVAL_TEXT if attendance.get("attendee_approval_required") == "true" else None,
        evidence=SourceEvidence(
            source_name=source_name, source_url=page_url, observed_at=observed_at,
            raw_id=page_view.get("data-entity-id") if page_view is not None else None, facts=facts,
        ),
    )]


def _scylladb_university_event(
    soup: BeautifulSoup, page_url: str, source_name: str, observed_at: datetime
) -> EventCandidate | None:
    """Read the public University LIVE schedule and agenda, never the RSVP widget."""
    url = urlsplit(page_url)
    if url.hostname != "lp.scylladb.com" or not re.fullmatch(
        r"/university-live-20\d{2}-\d{2}-register/?", url.path
    ):
        return None
    panel = soup.select_one("#text-above-form")
    intro = soup.select_one("#section-2-left")
    agenda = soup.select_one("#section-7b")
    intro_text = intro.get_text(" ", strip=True) if intro else ""
    if "ScyllaDB University LIVE" not in intro_text:
        return None
    panel_text = panel.get_text("\n", strip=True) if panel else ""
    label = panel.select_one("h3") if panel else None
    attendance_label = label.get_text(" ", strip=True) if label else ""
    online = bool(re.fullmatch(r"(?:(?:free|paid) )?(?:virtual|online) training event", attendance_label, re.I))
    price = _label_value(panel, ("fee", "cost", "price", "entry fee")) if panel else None
    if not price and attendance_label.casefold() == "free virtual training event":
        price = "Free"
    day = clock = None
    for text in panel.stripped_strings if panel else ():
        if _OCG_FULL_DATE.fullmatch(text):
            day = text
        if match := re.search(r"\b(\d{1,2}(?::\d{2})?\s*[AP]M)\s*[-–]\s*(\d{1,2}(?::\d{2})?\s*[AP]M)\s+(GMT|UTC)\b", text, re.I):
            clock = match
    starts_at = _label_time(f"{day} {clock[1]} {clock[3]}", None, False, require_clock=True) if day and clock else None
    ends_at = _label_time(f"{day} {clock[2]} {clock[3]}", None, False, require_clock=True) if day and clock else None
    agenda_text = agenda.get_text(" ", strip=True)[:3000] if agenda else ""
    status_label = _label_value(panel, ("registration", "registration status", "status")) if panel else None
    if not status_label and panel:
        status_label = next((text for text in panel.stripped_strings if re.fullmatch(
            r"(?:(?:registration|tickets?) (?:is |are |now )?)?"
            r"(?:sold out|closed|open|waitlist|cancelled|canceled|postponed)[.!]?",
            text, re.I,
        )), None)
    return EventCandidate(
        title="ScyllaDB University LIVE", canonical_url=page_url, source_url=page_url, source_name=source_name,
        organizer="ScyllaDB", description=agenda_text, starts_at=starts_at, ends_at=ends_at,
        format=EventFormat.ONLINE if online else EventFormat.UNKNOWN, event_type=EventType.WORKSHOP,
        price_text=price, is_explicitly_paid=_is_paid(price), eligibility_text=panel_text,
        registration_state=_registration_state((status_label or "").rstrip(".!")),
        registration_url=page_url, evidence=SourceEvidence(
            source_url=page_url, source_name=source_name, observed_at=observed_at, facts={
                "parser": "scylladb_university:schedule",
                "attendance_label": attendance_label,
                "schedule": panel_text,
                "online_start": starts_at.isoformat() if online and starts_at else None,
                "online_admission_unverified": price is None,
            }
        ),
    )


def _cncf_online_agenda(soup: BeautifulSoup, page_url: str) -> str | None:
    url = urlsplit(page_url)
    if url.hostname != "community2.cncf.io" or not url.path.startswith(CNCF_ONLINE_DETAIL_PREFIX):
        return None
    # The official detail's About block expands the truncated JSON-LD blurb.
    if len(blocks := soup.select('[data-testid="dynamic-text"]')) == 1:
        return blocks[0].get_text(" ", strip=True)[:3000] or None
    return None


def parse_event_page(
    html: str,
    page_url: str,
    source_name: str,
    observed_at: datetime | None = None,
    platform: str | None = None,
    tz: str | None = None,
    dayfirst: bool = True,
) -> list[EventCandidate]:
    """Extract JSON-LD, embedded public JSON, and platform card markup without invented facts."""
    observed_at = observed_at or datetime.now(UTC)
    if platform == "nvidia_webinar":
        return _nvidia_webinar_candidates(html, page_url, source_name, observed_at)
    soup = BeautifulSoup(html, "html.parser")
    if source_name == "scylladb_university":
        candidate = _scylladb_university_event(soup, page_url, source_name, observed_at)
        return [candidate] if candidate else []
    cncf_online = source_name == "cncf_online_programs"
    if cncf_online and not urlsplit(page_url).path.startswith(CNCF_ONLINE_DETAIL_PREFIX):
        return []  # Only the configured upcoming-card links enter this pilot.
    cncf_agenda = _cncf_online_agenda(soup, page_url) if cncf_online else None
    if platform == "ocg" and (ocg := _ocg_event_candidates(soup, page_url, source_name, observed_at, tz)) is not None:
        return ocg
    candidates: list[EventCandidate] = []
    for script in soup.select("script[type='application/ld+json'], script[type='application/json'], script#__NEXT_DATA__"):
        try:
            payload = json.loads(script.get_text(strip=True))
        except json.JSONDecodeError:
            continue
        parser_name = "json_ld" if script.get("type") == "application/ld+json" else "embedded_json"
        for node in _json_nodes(payload):
            candidate = _candidate_from_mapping(node, page_url, source_name, observed_at, parser_name, tz)
            if candidate:
                if cncf_online and (parser_name != "json_ld" or not same_event_destination(candidate.canonical_url, page_url)):
                    continue
                if cncf_agenda and parser_name == "json_ld" and same_event_destination(candidate.canonical_url, page_url):
                    candidate.title = unescape(candidate.title)
                    candidate.description = cncf_agenda
                    candidate.event_type = _event_type(candidate.title, cncf_agenda)
                    candidate.evidence.facts["event_agenda"] = cncf_agenda
                # Some Meetup pages expose JSON-LD alongside Apollo. Generic
                # description prose can look like a current state to the
                # shared schema parser; keep it unknown when Meetup supplied
                # no structured registration evidence.
                if platform == "meetup" and parser_name in {"json_ld", "embedded_json"}:
                    explicit_state = _text(
                        node.get("registrationStatus") or node.get("registration_state") or node.get("eventStatus")
                    )
                    offers = _as_list(node.get("offers") or node.get("ticket") or node.get("pricing") or node.get("tickets"))
                    _, _, availability, _, _ = _offer_values(offers, tz or "Asia/Kolkata")
                    structured_state = (
                        _registration_state(explicit_state or "") != RegistrationState.UNKNOWN
                        or _schema_registration_state(node.get("eventStatus"), availability)
                        != RegistrationState.UNKNOWN
                        or node.get("isRegistrationOpen") is True
                    )
                    if not structured_state:
                        candidate.registration_state = RegistrationState.UNKNOWN
                candidates.append(candidate)
    if cncf_online:
        return _dedupe_candidates(candidates)
    candidates.extend(_html_card_candidates(soup, page_url, source_name, observed_at, platform, tz))
    if semantic := _semantic_candidate(soup, page_url, source_name, observed_at, platform, tz, dayfirst):
        candidates.append(semantic)
    apollo = _meetup_apollo_candidates(soup, page_url, source_name, observed_at, tz) if platform == "meetup" else None
    candidates.extend(apollo or [])
    if candidates:
        return _dedupe_candidates(candidates)
    if apollo is not None:
        return []  # Meetup state present but no in-scope events: no OpenGraph group junk.
    title_tag = soup.find("meta", property="og:title") or soup.title
    title = title_tag.get("content", "").strip() if title_tag and title_tag.name == "meta" else (title_tag.get_text(strip=True) if title_tag else None)
    if not title:
        return []
    description_tag = soup.find("meta", property="og:description")
    description = description_tag.get("content", "").strip() if description_tag else ""
    canonical = soup.find("link", rel="canonical")
    canonical_url = canonical.get("href") if canonical else page_url
    evidence_text = " ".join(filter(None, [title, description, soup.get_text(" ", strip=True)]))[:3000]
    evidence = SourceEvidence(source_name=source_name, source_url=page_url, observed_at=observed_at, facts={"parser": "opengraph", "title": title, "description": description})
    return [EventCandidate(title=title, canonical_url=urljoin(page_url, canonical_url), source_url=page_url, source_name=source_name, description=description, event_type=_event_type(title, description), registration_state=_registration_state(evidence_text), evidence=evidence)]


def _utc_epoch_milliseconds(value: Any) -> datetime | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        return None
    try:
        return datetime.fromtimestamp(value / 1000, UTC)
    except (ValueError, OverflowError, OSError):
        return None


def _nvidia_displayed_start(value: Any) -> datetime | None:
    """Parse only complete portal dates with a published, explicit fixed zone."""

    if not isinstance(value, str) or not re.search(r"\b20\d{2}\b", value):
        return None
    if not (
        _NAMED_MONTH_DAY_PATTERN.search(value)
        or _YEAR_FIRST_NUMERIC_DATE_PATTERN.search(value)
        or _YEAR_LAST_NUMERIC_DATE_PATTERN.search(value)
    ):
        return None
    zone = re.search(r"\b(CET|PST)\s*$", value, re.I)
    if not zone or not re.search(r"\b\d{1,2}(?::\d{2}|\s*(?:AM|PM)\b)", value, re.I):
        return None
    normalized = value[: zone.start()] + zone.group(1).upper()
    try:
        parsed = date_parser.parse(
            normalized,
            tzinfos={"CET": timezone(timedelta(hours=1)), "PST": timezone(timedelta(hours=-8))},
        )
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else None


def _nvidia_webinar_candidates(
    text: str, page_url: str, source_name: str, observed_at: datetime
) -> list[EventCandidate]:
    """Read the public portal's feed and its published numeric HashRouter route."""

    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        return []
    candidates = []
    for row in payload["data"]:
        if not isinstance(row, dict) or row.get("type") != "Upcoming":
            continue
        event_id = row.get("eventId")
        if isinstance(event_id, bool) or not isinstance(event_id, (int, str)):
            continue
        if not re.fullmatch(r"[0-9]+", str(event_id)) or not str(event_id).strip("0"):
            continue
        title = _text(row.get("title"))
        if not title:
            continue
        live_start = _utc_epoch_milliseconds(row.get("liveStartTimeInUTC"))
        has_displayed_date = row.get("eventStartDate") is not None and row.get("eventStartDate") != ""
        starts_at = _nvidia_displayed_start(row.get("eventStartDate")) if has_displayed_date else live_start
        ends_at = _utc_epoch_milliseconds(row.get("liveEndTimeInUTC"))
        if starts_at is None or (ends_at is not None and ends_at < starts_at):
            ends_at = None
        description = BeautifulSoup(_text(row.get("eventAbstract")) or "", "html.parser").get_text(" ", strip=True) or None
        canonical_url = f"{NVIDIA_WEBINAR_PORTAL_URL}#/webinar/{event_id}"
        evidence = SourceEvidence(
            source_name=source_name,
            source_url=page_url,
            observed_at=observed_at,
            raw_id=str(event_id),
            facts={
                "parser": "nvidia_webinar_feed",
                "event": row,
                "source_timezone": "UTC",
                "portal_url": NVIDIA_WEBINAR_PORTAL_URL,
                "portal_route": "/webinar/:webinarId",
                "scheduled_start_field": "eventStartDate" if has_displayed_date else "liveStartTimeInUTC",
            },
        )
        if starts_at and row.get("mediaType") == "Webcast":
            evidence.facts["online_start"] = starts_at.isoformat()
        if has_displayed_date and starts_at is None:
            evidence.facts["start_time_error"] = "displayed eventStartDate has no complete date with a recognized explicit timezone"
        if has_displayed_date and starts_at is not None and live_start is not None and starts_at != live_start:
            evidence.facts["start_time_disagreement"] = {
                "displayed_start": starts_at.isoformat(),
                "live_start": live_start.isoformat(),
            }
        candidates.append(
            EventCandidate(
                title=title,
                canonical_url=canonical_url,
                source_url=page_url,
                source_name=source_name,
                organizer="NVIDIA" if page_url == NVIDIA_WEBINAR_FEED_URL else None,
                description=description,
                starts_at=starts_at,
                ends_at=ends_at,
                format=EventFormat.ONLINE if row.get("mediaType") == "Webcast" else EventFormat.UNKNOWN,
                event_type=_event_type(title, description or ""),
                evidence=evidence,
            )
        )
    return _dedupe_candidates(candidates)


_REGISTRATION_STATE_SEVERITY = {
    RegistrationState.UNKNOWN: 0,
    RegistrationState.OPEN: 1,
    RegistrationState.WAITLIST: 2,
    RegistrationState.CLOSED: 3,
    RegistrationState.SOLD_OUT: 4,
    RegistrationState.POSTPONED: 5,
    RegistrationState.CANCELLED: 6,
}


def _combined_text(first: str | None, second: str | None) -> str | None:
    values = [value for value in (first, second) if value]
    return "; ".join(dict.fromkeys(values)) or None


def _earliest(first: datetime | None, second: datetime | None) -> datetime | None:
    if first is None:
        return second
    if second is None:
        return first
    return min(first, second)


def _merged_evidence(first: SourceEvidence, second: SourceEvidence) -> SourceEvidence:
    """Keep detail provenance primary and retain every flattened observation."""

    evidence = second.model_copy(deep=True)
    observations = [
        *_flattened_observations(first),
        *_flattened_observations(second),
    ]
    evidence.facts["merged_observations"] = observations
    first_urls = first.facts.get("merged_source_urls", [first.source_url])
    second_urls = second.facts.get("merged_source_urls", [second.source_url])
    urls = list(dict.fromkeys([*first_urls, *second_urls]))
    if len(urls) > 1:
        evidence.facts["merged_source_urls"] = urls
    return evidence


def _flattened_observations(evidence: SourceEvidence) -> list[dict[str, Any]]:
    """Return auditable evidence payloads without nesting prior merge payloads."""

    merged = evidence.facts.get("merged_observations")
    if isinstance(merged, list):
        return [item.copy() for item in merged if isinstance(item, dict)]
    facts = {
        key: value
        for key, value in evidence.facts.items()
        if key not in {"merged_observations", "merged_source_urls"}
    }
    return [
        {
            "source_url": evidence.source_url,
            "raw_id": evidence.raw_id,
            "observed_at": evidence.observed_at.isoformat(),
            "facts": facts,
        }
    ]


def _explicit_json_ld_format(candidate: EventCandidate) -> EventFormat | None:
    """Keep schema attendance evidence ahead of weaker HTML observations."""

    # Flattened observations are chronological within a merged candidate.
    # A later detail page can correct an earlier listing's schema mode.
    for observation in reversed(_flattened_observations(candidate.evidence)):
        facts = observation.get("facts", {})
        if not isinstance(facts, dict) or facts.get("parser") != "json_ld":
            continue
        event = facts.get("event")
        if not isinstance(event, dict) or not event.get("eventAttendanceMode"):
            continue
        event_format = _format(event["eventAttendanceMode"], None)
        if event_format != EventFormat.UNKNOWN:
            return event_format
    return None


def _explicit_json_ld_time(candidate: EventCandidate, field: str) -> datetime | None:
    """Use event-specific schema dates ahead of page-wide semantic labels."""

    for observation in reversed(_flattened_observations(candidate.evidence)):
        facts = observation.get("facts", {})
        if not isinstance(facts, dict) or facts.get("parser") != "json_ld":
            continue
        event = facts.get("event")
        if not isinstance(event, dict) or not event.get(field):
            continue
        raw_value = event[field]
        # A schema calendar date parses as midnight, but cannot override a
        # semantic label that supplies the event's actual clock time.
        if not isinstance(raw_value, str) or not re.search(r"^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}", raw_value):
            continue
        parsed = _parse_time(raw_value, facts.get("source_timezone", "Asia/Kolkata"))
        if parsed is not None:
            return parsed
    return None


def _merge_candidates(existing: EventCandidate, candidate: EventCandidate) -> EventCandidate:
    """Merge complementary observations without weakening policy-relevant facts."""

    merged = candidate.model_copy(deep=True)
    merged.title = candidate.title or existing.title
    merged.source_url = candidate.source_url or existing.source_url
    merged.organizer = candidate.organizer or existing.organizer
    merged.description = _combined_text(existing.description, candidate.description)
    merged.starts_at = (
        _explicit_json_ld_time(candidate, "startDate")
        or _explicit_json_ld_time(existing, "startDate")
        or candidate.starts_at
        or existing.starts_at
    )
    merged.ends_at = (
        _explicit_json_ld_time(candidate, "endDate")
        or _explicit_json_ld_time(existing, "endDate")
        or candidate.ends_at
        or existing.ends_at
    )
    merged.venue = candidate.venue or existing.venue
    merged.city = candidate.city or existing.city
    merged.country = candidate.country or existing.country
    merged.format = (
        _explicit_json_ld_format(candidate)
        or _explicit_json_ld_format(existing)
        or (candidate.format if candidate.format != EventFormat.UNKNOWN else existing.format)
    )
    if merged.format == EventFormat.ONLINE:
        # Complementary markup can carry a local fallback time. Prefer the
        # parse that actually verified the remote occurrence's clock/offset.
        verified = next((item for item in (candidate, existing) if item.starts_at and any(
            fact.get("online_start") == item.starts_at.isoformat()
            for fact in observation_facts(item.evidence.facts)
        )), None)
        if verified and merged.starts_at != verified.starts_at:
            merged.starts_at, merged.ends_at = verified.starts_at, verified.ends_at
    merged.event_type = (
        candidate.event_type if candidate.event_type != EventType.UNKNOWN else existing.event_type
    )
    merged.registration_state = max(
        (existing.registration_state, candidate.registration_state),
        key=lambda state: _REGISTRATION_STATE_SEVERITY[state],
    )
    merged.registration_url = candidate.registration_url or existing.registration_url
    # An earlier deadline/opening must not be silently replaced with a more
    # permissive observation. Detail end/start values still supply missing facts.
    merged.registration_deadline = _earliest(
        existing.registration_deadline, candidate.registration_deadline
    )
    merged.registration_opened_at = _earliest(
        existing.registration_opened_at, candidate.registration_opened_at
    )
    merged.first_observed_open_at = _earliest(
        existing.first_observed_open_at, candidate.first_observed_open_at
    )
    merged.price_text = _combined_text(existing.price_text, candidate.price_text)
    merged.is_explicitly_paid = (
        existing.is_explicitly_paid
        or candidate.is_explicitly_paid
        or has_explicit_paid_price(merged.price_text)
    )
    merged.eligibility_text = _combined_text(existing.eligibility_text, candidate.eligibility_text)
    merged.speakers = list(dict.fromkeys([*existing.speakers, *candidate.speakers]))
    merged.topics = list(dict.fromkeys([*existing.topics, *candidate.topics]))
    merged.evidence = _merged_evidence(existing.evidence, candidate.evidence)
    return merged


def _dedupe_candidates(candidates: list[EventCandidate]) -> list[EventCandidate]:
    deduped: dict[str, EventCandidate] = {}
    for candidate in candidates:
        identity = event_identity_url(candidate.canonical_url)
        existing = deduped.get(identity)
        if existing is None:
            deduped[identity] = candidate
            continue
        if existing.evidence.facts.get("ambiguous_online_occurrences") is True:
            continue
        if (existing.format == candidate.format == EventFormat.ONLINE
                and existing.starts_at and candidate.starts_at
                and existing.starts_at.replace(second=0, microsecond=0) != candidate.starts_at.replace(second=0, microsecond=0)
                and existing.source_url == candidate.source_url
                and existing.evidence.facts.get("parser") == candidate.evidence.facts.get("parser")):
            # A series link shared by multiple occurrences is not a stable
            # deliverable event identity. Retain the observations for review.
            evidence = _merged_evidence(existing.evidence, candidate.evidence)
            evidence.facts["ambiguous_online_occurrences"] = True
            deduped[identity] = existing.model_copy(update={"starts_at": None, "ends_at": None, "evidence": evidence})
            continue
        deduped[identity] = _merge_candidates(existing, candidate)
    return list(deduped.values())
