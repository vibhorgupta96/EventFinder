"""Discovery orchestration: fetch public sources, apply policy, persist provenance."""

from __future__ import annotations

import hashlib
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

import httpx
from loguru import logger
from sqlmodel import Session, select

from eventfinder.ai import AIClassifier
from eventfinder.config import FileConfig, OrganizersRegistry, SourceDefinition, SourcesRegistry
from eventfinder.discovery_store import (
    INITIAL_BACKFILL_REVISION,
    backfill_progress,
    backfill_state_key,
    get_cursor,
    list_calendars,
    mark_calendar_attempt,
    save_cursor,
    upsert_calendar,
)
from eventfinder.domain import EventCandidate
from eventfinder.models import DiscoveredCalendar, Event, EventSource, SourceRun
from eventfinder.policy import (
    _excluded,
    _ineligible,
    _topic_match,
    _within_window,
    assess_candidate,
    is_bengaluru,
)
from eventfinder.repository import (
    expire_past_events,
    find_existing,
    finish_source_run,
    revalidate_notification_policy,
    start_source_run,
    upsert_candidate,
)
from eventfinder.sources import RequestLimiter, RobotsPolicy, SourceFetchError, make_source
from eventfinder.urls import (
    UnsafeURL,
    URLSafety,
    nvidia_webinar_identity_url,
    same_event_destination,
    validate_url_syntax,
)

_MAX_CALENDAR_VERIFICATIONS_PER_RUN = 3
_MAX_AUTO_CALENDARS_PER_RUN = 3
_AUTO_CALENDAR_CADENCE_HOURS = 6
_AUTO_CALENDAR_DETAIL_LIMIT = 4


def _auto_calendar_definition(calendar: DiscoveredCalendar) -> SourceDefinition:
    """Build a read-only Luma calendar source with the same bounded parser."""

    return SourceDefinition(
        name=calendar.source_name,
        adapter="public_page",
        platform="luma",
        url=calendar.url,
        allowed_domains=["luma.com"],
        detail_link_selectors=["a.event-link[href^='/']"],
        max_detail_pages=_AUTO_CALENDAR_DETAIL_LIMIT,
        enabled=calendar.enabled,
        priority=False,
        cadence_hours=_AUTO_CALENDAR_CADENCE_HOURS,
        rate_limit_seconds=3,
        rotate_details=True,
        discover_calendars=False,
    )


def _canonical_luma_page(url: str, *, event: bool = False) -> bool:
    """Accept a plain canonical public Luma page without query or fragment."""

    try:
        normalized = validate_url_syntax(url)
    except (UnsafeURL, TypeError):
        return False
    parsed = urlsplit(normalized)
    path = parsed.path.rstrip("/")
    return (
        parsed.scheme == "https"
        and parsed.hostname == "luma.com"
        and parsed.port is None
        and not parsed.query
        and not parsed.fragment
        and path.startswith("/")
        and (event or len(path) > 1)
    )


def _calendar_discovery_relevant(candidate: EventCandidate, config: FileConfig, now: datetime) -> bool:
    """Require an upcoming, local, technical event before expanding coverage."""

    starts_at = candidate.starts_at
    if starts_at is None:
        return False
    starts_at = starts_at.replace(tzinfo=UTC) if starts_at.tzinfo is None else starts_at.astimezone(UTC)
    visibility_end = candidate.ends_at or starts_at
    visibility_end = (
        visibility_end.replace(tzinfo=UTC)
        if visibility_end.tzinfo is None
        else visibility_end.astimezone(UTC)
    )
    return (
        visibility_end >= now
        and _within_window(candidate, config, now)
        and is_bengaluru(candidate)
        and _topic_match(candidate, config)
        and not _excluded(candidate, config)
        and not _ineligible(candidate)
    )


def _detail_hydration_error(result) -> tuple[str | None, int]:
    """Summarize bounded detail-page failures without failing other sources."""

    reasons = [
        str(evidence.facts["rejected"])
        for evidence in result.source_evidence
        if evidence.facts.get("page_kind") == "detail" and evidence.facts.get("rejected")
    ]
    if not reasons:
        return None, 0
    counts = Counter(reasons)
    rendered = "; ".join(f"{count} {reason}" for reason, count in sorted(counts.items()))
    pages = "page" if len(reasons) == 1 else "pages"
    return f"detail hydration rejected {len(reasons)} {pages}: {rendered}", len(reasons)


def _source_domains(definition: SourceDefinition, *, registration: bool = False) -> set[str]:
    hostname = urlsplit(definition.url).hostname if definition.url else None
    if registration:
        owned = {hostname.casefold()} if hostname else set(definition.allowed_domains)
        return owned | set(definition.allowed_registration_domains)
    return set(definition.allowed_domains) | ({hostname.casefold()} if hostname else set())


def _within_source(url: str, domains: set[str]) -> bool:
    try:
        hostname = urlsplit(validate_url_syntax(url)).hostname or ""
    except UnsafeURL:
        return False
    return any(hostname.casefold() == domain or hostname.casefold().endswith(f".{domain}") for domain in domains)


def _refresh_definition(original: SourceDefinition, event: Event) -> SourceDefinition:
    """Convert a source profile into a one-page fetch without search-only options."""
    return SourceDefinition.model_validate({
        **original.model_dump(),
        "adapter": "public_page",
        "url": original.url if original.platform == "nvidia_webinar" else event.canonical_url,
        "query": None,
        "allowed_domains": sorted(_source_domains(original)),
        "allowed_registration_domains": sorted(_source_domains(original, registration=True)),
        "max_pages": 1,
        "pagination_param": None,
        "detail_link_prefixes": [],
        "detail_link_selectors": [],
        "max_detail_pages": 0,
        "search_queries": [],
        "search_detail_pages": 0,
        "registration_detail_domains": [],
        "rotate_details": False,
        "discover_calendars": False,
    })


def _observed_event_provenance(source: EventSource, definition: SourceDefinition, canonical_url: str) -> bool:
    parser = source.evidence.get("parser")
    if source.evidence.get("rejected"):
        return False
    if definition.platform == "nvidia_webinar" or parser == "nvidia_webinar_feed":
        portal_identity = nvidia_webinar_identity_url(canonical_url)
        portal = urlsplit(portal_identity) if portal_identity else None
        webinar_id = portal.fragment.removeprefix("/webinar/") if portal else None
        observed_event = source.evidence.get("event")
        return (
            parser == "nvidia_webinar_feed"
            and definition.platform == "nvidia_webinar"
            and definition.url == "https://www.nvidia.com/content/dam/en-zz/Solutions/about-nvidia/webinar/webinarJSONData.json"
            and source.source_url == definition.url
            and portal is not None
            and not portal.query
            and webinar_id is not None
            and int(webinar_id) > 0
            and source.raw_id == webinar_id
            and isinstance(observed_event, dict)
            and str(observed_event.get("eventId")) == webinar_id
        )
    return isinstance(parser, str) and (
        parser in {"json_ld", "embedded_json", "opengraph", "meetup:apollo", "ocg:attendance"}
        or parser.endswith((":semantic_labels", ":html"))
    )


def _refresh_origin(event: Event, sources: list[EventSource],
                    definitions: dict[str, SourceDefinition]) -> tuple[EventSource, SourceDefinition] | None:
    attributed = sorted(
        sources,
        key=lambda source: ({"low": 0, "medium": 1, "high": 2}.get(source.evidence.get("organizer_trust"), 0), source.observed_at),
        reverse=True,
    )
    for source in attributed:
        definition = definitions.get(source.source_name)
        if (
            definition is not None
            and _observed_event_provenance(source, definition, event.canonical_url)
            and _within_source(source.source_url, _source_domains(definition))
            and _within_source(event.canonical_url, _source_domains(definition))
        ):
            return source, definition
        # The earlier Luma calendar entries are being replaced by discovery.
        # Keep refreshing their saved event pages without carrying any
        # organizer trust forward or expanding the allowed fetch boundary.
        if (
            source.source_name.startswith("luma_")
            and source.source_name not in definitions
            and _canonical_luma_page(event.canonical_url, event=True)
            and same_event_destination(source.source_url, event.canonical_url)
            and source.evidence.get("parser") in {"json_ld", "embedded_json"}
            and _observed_event_provenance(
                source,
                SourceDefinition(
                    name=source.source_name,
                    adapter="public_page",
                    platform="luma",
                    url=event.canonical_url,
                    allowed_domains=["luma.com"],
                ),
                event.canonical_url,
            )
        ):
            return source, SourceDefinition(
                name=source.source_name,
                adapter="public_page",
                platform="luma",
                url=event.canonical_url,
                allowed_domains=["luma.com"],
                cadence_hours=6,
            )
    return None


def _review_refresh_at(sources: list[EventSource]) -> datetime | None:
    attempts = []
    for source in sources:
        value = source.evidence.get("admission_review_refresh_at")
        if not isinstance(value, str):
            continue
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            continue
        attempts.append(parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC))
    return max(attempts) if attempts else None


class DiscoveryService:
    def __init__(
        self,
        session_factory: Callable[[], Session],
        config: FileConfig,
        sources: SourcesRegistry,
        organizers: OrganizersRegistry,
        client: httpx.AsyncClient,
        classifier: AIClassifier | None = None,
        safety: URLSafety | None = None,
        limiter: RequestLimiter | None = None,
    ):
        self.session_factory = session_factory
        self.config = config
        self.sources = sources
        self.organizers = organizers
        self.client = client
        self.classifier = classifier
        self.safety = safety or URLSafety()
        self.robots_policy = RobotsPolicy(client, self.safety)
        self.limiter = limiter or RequestLimiter()
        self._calendar_verification_budget = _MAX_CALENDAR_VERIFICATIONS_PER_RUN
        self._cycle_failed_search_queries: dict[str, set[str]] = {}

    def _should_run(self, definition: SourceDefinition, force: bool) -> bool:
        if force:
            return True
        with self.session_factory() as session:
            latest = session.exec(
                select(SourceRun)
                .where(SourceRun.source_name == definition.name)
                .order_by(SourceRun.started_at.desc())
            ).first()
            if latest is None:
                return True
            started_at = latest.started_at
            started_at = started_at.replace(tzinfo=UTC) if started_at.tzinfo is None else started_at.astimezone(UTC)
            elapsed = datetime.now(UTC) - started_at
            return elapsed.total_seconds() >= definition.cadence_hours * 3600

    async def run_discovery(self, force: bool = False) -> dict[str, int]:
        """Discover sources independently: one bad page never stops the rest."""

        totals = {"sources": 0, "fetched": 0, "accepted": 0, "review": 0, "rejected": 0, "errors": 0}
        self._calendar_verification_budget = _MAX_CALENDAR_VERIFICATIONS_PER_RUN
        self._cycle_failed_search_queries = {}
        with self.session_factory() as session:
            revalidate_notification_policy(session, self.config)
            totals["expired"] = expire_past_events(session)
        for definition in self.sources.sources:
            if not definition.enabled or not self._should_run(definition, force):
                continue
            totals["sources"] += 1
            result = await self._run_source(definition)
            for key, value in result.items():
                totals[key] = totals.get(key, 0) + value
        auto_totals = await self._run_discovered_calendars(force=force)
        for key, value in auto_totals.items():
            totals[key] = totals.get(key, 0) + value
        logger.info("Discovery complete: {}", totals)
        return totals

    def initial_backfill_progress(self) -> dict[str, dict[str, int]]:
        """Read progress for the currently configured enabled search sources."""
        progress = {}
        with self.session_factory() as session:
            for definition in self.sources.sources:
                if definition.enabled and definition.adapter == "search" and definition.query:
                    queries = [definition.query, *definition.search_queries]
                    progress[definition.name] = backfill_progress(session, definition.name, queries)
        return progress

    async def run_initial_backfill(
        self, max_queries: int = 12, max_queries_per_source: int = 3, max_seconds: float = 300
    ) -> dict[str, int]:
        """Fetch uncovered search variants in a bounded, resumable round robin."""
        if max_queries < 0 or max_queries_per_source < 0 or max_seconds < 0:
            raise ValueError("backfill limits must be non-negative")
        deadline = time.monotonic() + max_seconds
        attempted = completed = errors = 0
        profiles = [
            (definition, [definition.query, *definition.search_queries])
            for definition in self.sources.sources
            if definition.enabled and definition.adapter == "search" and definition.query
        ]
        # Failures from the immediately preceding normal discovery belong to
        # this invocation only; a later standalone or scheduled invocation retries them.
        cycle_failures = self._cycle_failed_search_queries
        self._cycle_failed_search_queries = {}
        counts = {definition.name: 0 for definition, _ in profiles}
        attempted_indices = {definition.name: set() for definition, _ in profiles}
        while attempted < max_queries and profiles and time.monotonic() < deadline:
            made_attempt = False
            for definition, queries in profiles:
                if attempted >= max_queries or time.monotonic() >= deadline:
                    break
                if counts[definition.name] >= max_queries_per_source:
                    continue
                with self.session_factory() as session:
                    self._bootstrap_backfill_history(session, definition.name, queries)
                    state_name = backfill_state_key(definition.name, queries)
                    mask = get_cursor(session, state_name)
                    start_index = get_cursor(session, definition.name) % len(queries)
                    failed_before_backfill = cycle_failures.get(definition.name, set())
                    ordered_indices = [
                        (start_index + offset) % len(queries) for offset in range(len(queries))
                    ]
                    uncovered = next((
                        index for index in ordered_indices
                        if not mask & (1 << index)
                        and index not in attempted_indices[definition.name]
                        and queries[index] not in failed_before_backfill
                    ), None)
                if uncovered is None:
                    continue
                made_attempt = True
                attempted += 1
                counts[definition.name] += 1
                result = await self._run_source(definition, query_cursor=uncovered)
                errors += result.get("errors", 0)
                attempted_indices[definition.name].add(uncovered)
                with self.session_factory() as session:
                    new_mask = get_cursor(session, state_name)
                    if new_mask & (1 << uncovered):
                        completed += 1
            if not made_attempt:
                break
        remaining = sum(item["remaining"] for item in self.initial_backfill_progress().values())
        summary = {"queries_attempted": attempted, "queries_completed": completed,
                   "queries_remaining": remaining, "errors": errors}
        logger.info("Initial search backfill: {}", summary)
        return summary

    @staticmethod
    def _bootstrap_backfill_history(session: Session, source_name: str, queries: list[str]) -> None:
        """Seed bits only from recent exact-query coverage with a completed provider response."""
        state_name = backfill_state_key(source_name, queries)
        mask = get_cursor(session, state_name)
        # SourceRun history is bounded to avoid an unbounded bootstrap scan.
        rows = session.exec(
            select(SourceRun).where(SourceRun.source_name == source_name)
            .order_by(SourceRun.started_at.desc()).limit(100)
        ).all()
        for row in rows:
            coverage = row.coverage if isinstance(row.coverage, dict) else {}
            if coverage.get("initial_backfill_revision") != INITIAL_BACKFILL_REVISION:
                continue
            query = coverage.get("search_query")
            attempts = coverage.get("provider_attempts", [])
            if query not in queries or not isinstance(attempts, list):
                continue
            if any(isinstance(item, dict) and item.get("status") in {"success", "empty"}
                   for item in attempts):
                mask |= 1 << queries.index(query)
        if mask != get_cursor(session, state_name):
            save_cursor(session, state_name, mask)

    async def _run_discovered_calendars(self, *, force: bool) -> dict[str, int]:
        totals = {"sources": 0, "fetched": 0, "accepted": 0, "review": 0, "rejected": 0, "errors": 0}
        now = datetime.now(UTC)
        with self.session_factory() as session:
            calendars = list_calendars(session, limit=25)
        due: list[DiscoveredCalendar] = []
        for calendar in calendars:
            attempted = calendar.last_attempt_at
            if attempted is not None:
                attempted = attempted.replace(tzinfo=UTC) if attempted.tzinfo is None else attempted.astimezone(UTC)
            if force or attempted is None or now - attempted >= timedelta(hours=_AUTO_CALENDAR_CADENCE_HOURS):
                due.append(calendar)
        for calendar in due[:_MAX_AUTO_CALENDARS_PER_RUN]:
            with self.session_factory() as session:
                mark_calendar_attempt(session, calendar.url, now)
            definition = _auto_calendar_definition(calendar)
            totals["sources"] += 1
            result = await self._run_source(definition)
            for key, value in result.items():
                totals[key] = totals.get(key, 0) + value
        return totals

    def _discovered_source_definitions(self) -> list[SourceDefinition]:
        with self.session_factory() as session:
            calendars = list_calendars(session, limit=25)
        return [_auto_calendar_definition(calendar) for calendar in calendars]

    @staticmethod
    def _record_backfill_query(session: Session, definition: SourceDefinition, coverage: dict) -> None:
        if definition.adapter != "search" or not definition.query:
            return
        queries = [definition.query, *definition.search_queries]
        query = coverage.get("search_query")
        attempts = coverage.get("provider_attempts", [])
        if (coverage.get("initial_backfill_revision") != INITIAL_BACKFILL_REVISION
                or query not in queries or not isinstance(attempts, list)):
            return
        if not any(isinstance(item, dict) and item.get("status") in {"success", "empty"}
                   for item in attempts):
            return
        key = backfill_state_key(definition.name, queries)
        save_cursor(session, key, get_cursor(session, key) | (1 << queries.index(query)))

    def _note_cycle_failed_search_query(self, definition: SourceDefinition, query_index: int) -> None:
        if definition.adapter != "search" or not definition.query:
            return
        queries = [definition.query, *definition.search_queries]
        self._cycle_failed_search_queries.setdefault(definition.name, set()).add(
            queries[query_index % len(queries)]
        )

    async def _run_source(
        self, definition: SourceDefinition, *, query_cursor: int | None = None
    ) -> dict[str, int]:
        with self.session_factory() as session:
            run = start_source_run(session, definition.name)
            cursor = get_cursor(session, definition.name)
            if query_cursor is not None:
                save_cursor(session, definition.name, query_cursor)
            try:
                source = make_source(
                    definition,
                    self.client,
                    self.robots_policy,
                    self.safety,
                    self.limiter,
                    discovery_cursor=cursor if query_cursor is None else query_cursor,
                )
                # Secondary detail rotation is independent per exact search query.
                if definition.adapter == "search" and definition.query:
                    query = [definition.query, *definition.search_queries][
                        (cursor if query_cursor is None else query_cursor) % (1 + len(definition.search_queries))
                    ]
                    detail_key = "detail_cursor_" + definition.name + "_" + hashlib.sha256(query.encode()).hexdigest()[:12]
                    source.hydration_cursor = get_cursor(session, detail_key)
                result = await source.fetch()
            except SourceFetchError as error:
                error_coverage = error.coverage or {}
                error_coverage.update({
                    "new_records": 0, "new_eligible": 0,
                    "known_records": 0, "became_eligible": 0,
                })
                if definition.adapter == "search":
                    error_coverage["initial_backfill_revision"] = INITIAL_BACKFILL_REVISION
                self._record_backfill_query(session, definition, error_coverage)
                if query_cursor is None and definition.adapter == "search" and definition.query:
                    queries = [definition.query, *definition.search_queries]
                    key = backfill_state_key(definition.name, queries)
                    if not get_cursor(session, key) & (1 << (cursor % len(queries))):
                        self._note_cycle_failed_search_query(definition, cursor)
                if isinstance(error_coverage.get("detail_next_cursor"), int) and definition.adapter == "search":
                    query = error_coverage.get("search_query")
                    if isinstance(query, str):
                        key = "detail_cursor_" + definition.name + "_" + hashlib.sha256(query.encode()).hexdigest()[:12]
                        save_cursor(session, key, error_coverage["detail_next_cursor"])
                if isinstance(error_coverage.get("next_cursor"), int):
                    save_cursor(session, definition.name, error_coverage["next_cursor"])
                finish_source_run(
                    session,
                    run,
                    error=str(error),
                    status_code=error.status_code,
                    coverage=error_coverage,
                )
                logger.warning("Source {} unavailable: {}", definition.name, error)
                return {"errors": 1}
            except (httpx.HTTPError, ValueError) as error:
                if query_cursor is None:
                    self._note_cycle_failed_search_query(definition, cursor)
                finish_source_run(session, run, error=str(error), coverage={
                    "new_records": 0, "new_eligible": 0,
                    "known_records": 0, "became_eligible": 0,
                })
                logger.warning("Source {} failed: {}", definition.name, error)
                return {"errors": 1}
            except Exception as error:
                # Deliberately catch only Exception: cancellation, exit, and
                # keyboard interrupts remain supervisor-visible control flow.
                if query_cursor is None:
                    self._note_cycle_failed_search_query(definition, cursor)
                finish_source_run(session, run, error=str(error), coverage={
                    "new_records": 0, "new_eligible": 0,
                    "known_records": 0, "became_eligible": 0,
                })
                logger.exception("Source {} failed unexpectedly: {}", definition.name, error)
                return {"errors": 1}

            if isinstance(result.coverage.get("next_cursor"), int):
                save_cursor(session, definition.name, result.coverage["next_cursor"])
            if definition.adapter == "search":
                result.coverage["initial_backfill_revision"] = INITIAL_BACKFILL_REVISION
            self._record_backfill_query(session, definition, result.coverage)
            if query_cursor is None and definition.adapter == "search" and definition.query:
                queries = [definition.query, *definition.search_queries]
                key = backfill_state_key(definition.name, queries)
                if not get_cursor(session, key) & (1 << (cursor % len(queries))):
                    self._note_cycle_failed_search_query(definition, cursor)
            if isinstance(result.coverage.get("detail_next_cursor"), int) and definition.adapter == "search":
                query = result.coverage.get("search_query")
                if isinstance(query, str):
                    key = "detail_cursor_" + definition.name + "_" + hashlib.sha256(query.encode()).hexdigest()[:12]
                    save_cursor(session, key, result.coverage["detail_next_cursor"])
            accepted = review = rejected = candidate_errors = 0
            persisted: dict[str, EventCandidate] = {}
            initial_status_by_id: dict[int, str | None] = {}
            seen_candidates: set[str] = set()
            for candidate in result.candidates:
                existing_before = find_existing(session, candidate)
                before_id = existing_before.id if existing_before else None
                old_status = existing_before.status if existing_before else None
                try:
                    outcome = await self._persist_candidate(session, candidate)
                except Exception as error:
                    session.rollback()
                    candidate_errors += 1
                    logger.exception("Candidate from {} failed persistence: {}", definition.name, error)
                    continue
                if candidate.canonical_url in seen_candidates:
                    continue
                seen_candidates.add(candidate.canonical_url)
                saved = find_existing(session, candidate)
                if saved is not None and saved.id is not None:
                    if saved.id not in initial_status_by_id:
                        # Classify a merged record from its state before its first
                        # observation in this batch; later aliases cannot reclassify it.
                        initial_status_by_id[saved.id] = old_status if before_id is not None else None
                if outcome in {"eligible", "needs_review"}:
                    persisted[candidate.canonical_url] = candidate
                if outcome == "eligible":
                    accepted += 1
                elif outcome == "needs_review":
                    review += 1
                else:
                    rejected += 1
            verified_calendars, calendar_rejections = await self._persist_verified_calendar_hints(
                definition,
                result.calendar_hints,
                persisted,
            )
            coverage = dict(result.coverage)
            final_statuses = {
                event_id: (session.get(Event, event_id).status if session.get(Event, event_id) else None)
                for event_id in initial_status_by_id
            }
            new_ids = {event_id for event_id, initial in initial_status_by_id.items() if initial is None}
            known_ids = set(initial_status_by_id) - new_ids
            coverage.update({
                "new_records": len(new_ids),
                "new_eligible": sum(final_statuses[event_id] == "eligible" for event_id in new_ids),
                "known_records": len(known_ids),
                "became_eligible": sum(
                    initial_status_by_id[event_id] != "eligible"
                    and final_statuses[event_id] == "eligible"
                    for event_id in known_ids
                ),
            })
            if definition.discover_calendars:
                coverage.update(
                    {
                        "calendar_hints_found": len(result.calendar_hints),
                        "calendars_verified": verified_calendars,
                        "calendar_hints_rejected": calendar_rejections,
                    }
                )
            detail_error, detail_errors = _detail_hydration_error(result)
            zero_parse_error = (
                "priority source returned zero candidates or interstitial page"
                if definition.priority and not result.candidates and not detail_error
                else None
            )
            run_error = "; ".join(
                part
                for part in (
                    detail_error,
                    zero_parse_error,
                    f"{candidate_errors} candidate errors" if candidate_errors else None,
                )
                if part
            ) or None
            finish_source_run(
                session,
                run,
                fetched_count=len(result.candidates),
                accepted_count=accepted,
                rejected_count=rejected,
                error=run_error,
                coverage=coverage,
            )
            return {
                "fetched": len(result.candidates),
                "accepted": accepted,
                "review": review,
                "rejected": rejected,
                "errors": candidate_errors + detail_errors,
            }

    async def _persist_verified_calendar_hints(
        self,
        definition: SourceDefinition,
        hints: list[dict[str, str]],
        persisted: dict[str, EventCandidate],
    ) -> tuple[int, int]:
        """Add only public Luma calendars that link back to a persisted event."""

        if not definition.discover_calendars or definition.platform != "luma":
            return 0, len(hints)
        verified = rejected = 0
        seen: set[str] = set()
        for hint in hints:
            if self._calendar_verification_budget <= 0:
                rejected += 1
                continue
            calendar_url = hint.get("url")
            event_url = hint.get("event_url")
            source_url = hint.get("source_url")
            if (
                not isinstance(calendar_url, str)
                or not _canonical_luma_page(calendar_url)
                or not isinstance(event_url, str)
                or not _canonical_luma_page(event_url, event=True)
                or not isinstance(source_url, str)
                or not _canonical_luma_page(source_url, event=True)
                or hint.get("parser") != "luma:embedded_calendar"
            ):
                rejected += 1
                continue
            candidate = persisted.get(event_url)
            if (
                candidate is None
                or candidate.evidence.source_name != definition.name
                or not same_event_destination(candidate.source_url, source_url)
                or not same_event_destination(candidate.canonical_url, event_url)
                or not _calendar_discovery_relevant(candidate, self.config, datetime.now(UTC))
            ):
                rejected += 1
                continue
            normalized_calendar = calendar_url.rstrip("/")
            if normalized_calendar in seen:
                continue
            seen.add(normalized_calendar)
            self._calendar_verification_budget -= 1
            reverse_linked = await self._calendar_links_event(normalized_calendar, event_url)
            if not reverse_linked:
                rejected += 1
                continue
            try:
                with self.session_factory() as session:
                    upsert_calendar(
                        session,
                        url=normalized_calendar,
                        event_url=event_url,
                        parent_source=definition.name,
                        observed_at=candidate.evidence.observed_at,
                    )
                verified += 1
            except ValueError as error:
                # A full bounded queue or a changed public URL is a coverage
                # signal. It must not prevent ordinary event persistence.
                logger.info("Skipping discovered Luma calendar {}: {}", normalized_calendar, error)
                rejected += 1
        return verified, rejected

    async def _calendar_links_event(self, calendar_url: str, event_url: str) -> bool:
        """Use the public page parser to verify that a calendar lists the event."""

        if not _canonical_luma_page(calendar_url) or not _canonical_luma_page(event_url, event=True):
            return False
        definition = SourceDefinition(
            name="verify_luma_calendar",
            adapter="public_page",
            platform="luma",
            url=calendar_url,
            allowed_domains=["luma.com"],
            enabled=True,
            priority=False,
            cadence_hours=24,
            rate_limit_seconds=3,
        )
        try:
            source = make_source(
                definition,
                self.client,
                self.robots_policy,
                self.safety,
                self.limiter,
            )
            result = await source.fetch()
        except (SourceFetchError, httpx.HTTPError, UnsafeURL, ValueError) as error:
            logger.info("Could not verify public Luma calendar {}: {}", calendar_url, error)
            return False
        return any(
            same_event_destination(candidate.canonical_url, event_url)
            and same_event_destination(candidate.source_url, calendar_url)
            for candidate in result.candidates
        )

    async def _persist_candidate(self, session: Session, candidate: EventCandidate) -> str:
        existing = find_existing(session, candidate)
        if (
            existing
            and existing.registration_state in {"unknown", "closed"}
            and candidate.registration_state.value == "open"
            and candidate.first_observed_open_at is None
        ):
            candidate.first_observed_open_at = candidate.evidence.observed_at
        assessment = await assess_candidate(
            candidate,
            self.config,
            self.organizers,
            classifier=self.classifier,
        )
        upsert_candidate(session, candidate, assessment, self.config)
        return assessment.status

    async def refresh_known_events(self, limit: int = 50) -> dict[str, int]:
        """Refresh factual registration/status fields from known public event pages."""

        now = datetime.now(UTC)
        limit = max(0, min(limit, 50))
        if not limit:
            return {"refreshed": 0, "errors": 0, "skipped": 0}
        definitions = {source.name: source for source in self.sources.sources if source.enabled}
        definitions.update(
            {source.name: source for source in self._discovered_source_definitions() if source.enabled}
        )
        with self.session_factory() as session:
            eligible = list(
                session.exec(
                    select(Event)
                    .where(Event.status == "eligible")
                    .order_by(Event.starts_at)
                    .limit(limit)
                ).all()
            )
            review = list(session.exec(select(Event).where(
                Event.status == "needs_review",
                Event.relevance_reason.in_([
                    "Free admission is not verified",
                    "Legacy free admission lacks event-specific evidence",
                ]),
                Event.starts_at >= now,
                Event.starts_at <= now + timedelta(days=self.config.policy.newly_opened_extended_days),
            )).all())
            provenance = {
                event.id: list(session.exec(select(EventSource).where(EventSource.event_id == event.id)).all())
                for event in [*eligible, *review]
            }
        origins = {event.id: _refresh_origin(event, provenance[event.id], definitions)
                   for event in [*eligible, *review]}
        # Filter cooling rows before applying the cap. Oldest attempts go
        # first so a repeatedly unavailable source cannot starve other rows.
        due = []
        for event in review:
            origin = origins[event.id]
            if origin is None:
                continue
            attempted_at = _review_refresh_at(provenance[event.id])
            if attempted_at and now - attempted_at < timedelta(hours=origin[1].cadence_hours):
                continue
            due.append((attempted_at or datetime.min.replace(tzinfo=UTC), event.id, event))
        review_budget = min(10, max(1, limit // 5))
        if eligible:
            review_budget = min(review_budget, limit - 1)
        recovering = [item[2] for item in sorted(due, key=lambda item: item[:2])[:review_budget]]
        recovery_ids = {event.id for event in recovering}
        events = [*eligible[:limit - len(recovering)], *recovering]
        refreshed = errors = skipped = 0
        for event in events:
            visibility_end = event.ends_at or event.starts_at
            if visibility_end and (
                visibility_end.replace(tzinfo=UTC) if visibility_end.tzinfo is None else visibility_end.astimezone(UTC)
            ) < now:
                continue
            origin = origins[event.id]
            if origin is None:
                logger.info("Skipping refresh without verified source provenance: {}", event.canonical_url)
                skipped += 1
                continue
            attributed_source, original = origin
            if event.id in recovery_ids:
                # This is an operational cooldown, never an admission fact.
                # Save attempts before fetching so denial/error paths respect
                # the same source cadence as successful refreshes.
                with self.session_factory() as session:
                    source_row = session.get(EventSource, attributed_source.id)
                    if source_row is not None:
                        source_row.evidence = {**source_row.evidence,
                                               "admission_review_refresh_at": now.isoformat()}
                        session.add(source_row)
                        session.commit()
            # Preserve source identity, parsing conventions and boundaries;
            # refreshing one event must not crawl its related-event links.
            # NVIDIA's verified HashRouter identities exist only in its feed;
            # refetch that configured feed and filter to this event below.
            definition = _refresh_definition(original, event)
            try:
                source = make_source(
                    definition,
                    self.client,
                    self.robots_policy,
                    self.safety,
                    self.limiter,
                )
                # A permitted redirect host is not automatically a permitted
                # registration host merely because it is the refreshed URL.
                source.allowed_registration_domains = _source_domains(original, registration=True)
                result = await source.fetch()
            except (SourceFetchError, httpx.HTTPError, ValueError) as error:
                logger.info("Could not refresh {}: {}", event.canonical_url, error)
                errors += 1
                continue
            matching = [candidate for candidate in result.candidates if same_event_destination(candidate.canonical_url, event.canonical_url)]
            if not matching:
                skipped += 1
                continue
            with self.session_factory() as session:
                persisted = False
                for candidate in matching:
                    existing = find_existing(session, candidate)
                    if existing is not None and existing.id == event.id:
                        await self._persist_candidate(session, candidate)
                        persisted = True
            if persisted:
                refreshed += 1
            else:
                skipped += 1
        return {"refreshed": refreshed, "errors": errors, "skipped": skipped}
