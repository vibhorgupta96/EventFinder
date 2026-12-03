"""Read-only FastAPI dashboard and JSON interfaces."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, time, timedelta
from math import ceil
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from loguru import logger
from sqlmodel import Session, select

from eventfinder.ai import make_classifier
from eventfinder.config import (
    FileConfig,
    OrganizersRegistry,
    Settings,
    SourcesRegistry,
    get_file_config,
    get_organizers_registry,
    get_settings,
    get_sources_registry,
)
from eventfinder.db import make_engine
from eventfinder.discovery_store import list_calendars
from eventfinder.models import DiscoveredCalendar, Event, utcnow
from eventfinder.repository import list_events, source_health
from eventfinder.scheduler import EventFinderScheduler
from eventfinder.service import DiscoveryService, backfill_progress_for_definitions
from eventfinder.telegram import make_digest_service, uncertain_deliveries
from eventfinder.urls import make_public_fetch_client, safe_outbound_url, same_event_destination

PACKAGE_DIR = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(PACKAGE_DIR / "templates"))


def _date_bound(value: str | None, *, end_of_day: bool = False) -> tuple[datetime | None, bool]:
    """Date controls cover whole IST days; timestamps must state their timezone."""

    if value is None:
        return None, False
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            day = date.fromisoformat(value)
            if end_of_day:
                day += timedelta(days=1)
            return datetime.combine(day, time.min, ZoneInfo("Asia/Kolkata")).astimezone(UTC), end_of_day
        timestamp = datetime.fromisoformat(value)
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("timestamp needs a timezone")
        return timestamp.astimezone(UTC), False
    except (ValueError, OverflowError) as error:
        raise HTTPException(status_code=422, detail="Date filters require YYYY-MM-DD or an ISO timestamp with timezone") from error


def _ist_display(value: datetime | None) -> str | None:
    if value is None:
        return None
    timestamp = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return timestamp.astimezone(ZoneInfo("Asia/Kolkata")).strftime(
        "%a, %d %b · %-I:%M %p IST"
    )


def _event_payload(event: Event) -> dict[str, object]:
    official_url = safe_outbound_url(event.canonical_url)
    registration_url = safe_outbound_url(event.registration_url)
    distinct_registration = registration_url and not same_event_destination(official_url, registration_url)
    return {
        "id": event.id,
        "title": event.title,
        "organizer": event.organizer,
        "summary": event.description,
        "starts_at": event.starts_at,
        "starts_at_ist": _ist_display(event.starts_at),
        "ends_at": event.ends_at,
        "venue": event.venue,
        "city": event.city,
        "format": event.format,
        "event_type": event.event_type,
        "registration_state": event.registration_state,
        "registration_url": registration_url,
        "action_url": registration_url if distinct_registration else official_url,
        "action_label": "View registration" if distinct_registration else "View event page",
        "registration_deadline": event.registration_deadline,
        "registration_deadline_ist": _ist_display(event.registration_deadline),
        "price_text": event.price_text,
        "price_status": event.price_status,
        "eligibility_text": event.eligibility_text,
        "approval_required": event.approval_required,
        "speakers": event.speakers,
        "topics": event.topics,
        "source_urls": [url for value in event.source_urls if (url := safe_outbound_url(value))],
        "official_url": official_url,
        "score": event.score,
        "status": event.status,
        "relevance_reason": event.relevance_reason,
    }


def _sections(session: Session, config: FileConfig, organizers: OrganizersRegistry,
              now: datetime, *, demo: bool) -> dict[str, list[Event]]:
    filters = {"limit": config.policy.dashboard_limit, "now": now, "config": config,
               "organizers": organizers, "demo": demo}
    return {
        "Upcoming": list_events(session, **filters),
        "Registration opened": list_events(
            session, opened_after=now - timedelta(days=config.policy.registration_opened_days),
            opened_before=now, **filters,
        ),
        "Online": list_events(session, event_format="online", **filters),
        "Local events": list_events(session, local_only=True, **filters),
        "Hackathons": list_events(session, event_types=["hackathon", "buildathon", "competition"], **filters),
        "Needs review": list_events(session, status="needs_review", **filters),
    }


def _source_health_view(session: Session, definitions) -> list[dict[str, object]]:
    """Show current profiles, undiscovered-run state, and retained history."""

    rows = source_health(session)
    calendars = list_calendars(session)
    active: dict[str, DiscoveredCalendar | None] = {
        definition.name: None for definition in definitions if definition.enabled
    }
    active.update({calendar.source_name: calendar for calendar in calendars})
    by_name = {str(row["source_name"]): row for row in rows}
    result: list[dict[str, object]] = []
    for name, calendar in active.items():
        row = dict(by_name.pop(name, {}))
        if not row:
            row = {
                "source_name": name,
                "last_started_at": None,
                "last_finished_at": None,
                "last_success_at": None,
                "status": "missing",
                "error": "No collection run recorded yet",
                "fetched_count": 0,
                "accepted_count": 0,
                "coverage": {},
            }
        row["active"] = True
        if calendar is not None:
            row["calendar_url"] = calendar.url
            row["calendar_parent_source"] = calendar.parent_source
            row["calendar_discovered_from"] = calendar.discovered_from
            row["calendar_discovered_at"] = calendar.discovered_at
            row["calendar_last_attempt_at"] = calendar.last_attempt_at
        result.append(row)
    for row in by_name.values():
        historical = dict(row)
        historical.update(active=False, status="inactive", error=None)
        result.append(historical)
    return sorted(result, key=lambda row: (not bool(row["active"]), str(row["source_name"])))


def _attempt_state(row: dict[str, object] | None, cadence_hours: int, now: datetime) -> str:
    if row is None:
        return "missing"
    status = str(row["status"])
    started = row.get("last_started_at")
    if status == "running" and isinstance(started, datetime):
        started = started.replace(tzinfo=UTC) if started.tzinfo is None else started.astimezone(UTC)
        if started < now - timedelta(hours=cadence_hours * 2):
            return "interrupted"
    return status


def _freshness_state(row: dict[str, object] | None, cadence_hours: int, now: datetime) -> str:
    finished = row.get("last_success_at") if row else None
    if isinstance(finished, datetime):
        finished = finished.replace(tzinfo=UTC) if finished.tzinfo is None else finished.astimezone(UTC)
        return "fresh" if finished >= now - timedelta(hours=cadence_hours * 2) else "stale"
    return _attempt_state(row, cadence_hours, now)


def _discovery_coverage(
    session: Session,
    definitions,
    health: list[dict[str, object]],
    now: datetime,
) -> dict[str, object]:
    """Expose search and automatic-calendar coverage separately from liveness."""

    by_name = {str(row["source_name"]): row for row in health}
    searches = [
        definition for definition in definitions
        if definition.enabled and definition.adapter == "search"
    ]
    backfills = backfill_progress_for_definitions(session, searches)
    profiles: list[dict[str, object]] = []
    for definition in searches:
        row = by_name.get(definition.name)
        coverage = row.get("coverage", {}) if row else {}
        if not isinstance(coverage, dict):
            coverage = {}
        attempts = coverage.get("provider_attempts", [])
        if not isinstance(attempts, list):
            attempts = []
        profiles.append(
            {
                "source_name": definition.name,
                "state": _freshness_state(row, definition.cadence_hours, now),
                "last_finished_at": row.get("last_finished_at") if row else None,
                "query": coverage.get("search_query"),
                "queries_total": 1 + len(definition.search_queries),
                "backfill": backfills[definition.name] if definition.query else {"completed": 0, "total": 0, "remaining": 0},
                "query_cursor": coverage.get("next_cursor"),
                "providers": [
                    {
                        key: item[key]
                        for key in ("provider", "status", "status_code", "exception_type")
                        if key in item
                    }
                    for item in attempts
                    if isinstance(item, dict)
                ],
                "results_checked": coverage.get("detail_attempted", 0),
                "results_failed": coverage.get("detail_failed", 0),
            }
        )
    calendars = list_calendars(session)
    ready_searches = sum(profile["state"] == "fresh" for profile in profiles)
    calendar_profiles: list[dict[str, object]] = []
    due_calendars = 0
    for calendar in calendars:
        last_attempt = calendar.last_attempt_at
        if last_attempt is None:
            due_calendars += 1
        else:
            last_attempt = (
                last_attempt.replace(tzinfo=UTC)
                if last_attempt.tzinfo is None
                else last_attempt.astimezone(UTC)
            )
            if now - last_attempt >= timedelta(hours=6):
                due_calendars += 1
        row = by_name.get(calendar.source_name)
        calendar_profiles.append(
            {
                "source_name": calendar.source_name,
                "state": _freshness_state(row, 6, now),
                "calendar_url": calendar.url,
                "parent_source": calendar.parent_source,
                "discovered_from": calendar.discovered_from,
                "last_attempt_at": calendar.last_attempt_at,
                "last_finished_at": row.get("last_finished_at") if row else None,
                "error": row.get("error") if row else None,
            }
        )
    fresh_calendars = sum(profile["state"] == "fresh" for profile in calendar_profiles)
    queue = {
        "tracked": len(calendars),
        "limit": 25,
        "due_now": due_calendars,
        "due_next_cycle": min(3, due_calendars),
        "deferred_by_budget": max(0, due_calendars - 3),
        "attempted": sum(calendar.last_attempt_at is not None for calendar in calendars),
    }
    search_healthy = bool(profiles) and ready_searches == len(profiles)
    calendar_healthy = all(profile["state"] == "fresh" for profile in calendar_profiles)
    return {
        "status": "ok" if search_healthy and calendar_healthy else "degraded",
        "search_status": "ok" if search_healthy else "degraded",
        "search_profiles_total": len(profiles),
        "search_profiles_fresh": ready_searches,
        "search_profiles": profiles,
        "calendar_status": "ok" if calendar_healthy else "degraded",
        "calendar_profiles_total": len(calendar_profiles),
        "calendar_profiles_fresh": fresh_calendars,
        "calendar_profiles_errors": sum(profile["state"] == "error" for profile in calendar_profiles),
        "calendar_profiles_stale": sum(profile["state"] == "stale" for profile in calendar_profiles),
        "calendar_profiles_missing": sum(profile["state"] == "missing" for profile in calendar_profiles),
        "calendar_profiles": calendar_profiles,
        "organizer_calendar_queue": queue,
    }


def create_app(
    *,
    database_url: str | None = None,
    start_scheduler: bool = True,
    client: httpx.AsyncClient | None = None,
    fetch_client: httpx.AsyncClient | None = None,
    settings: Settings | None = None,
    file_config: FileConfig | None = None,
    sources_registry: SourcesRegistry | None = None,
    organizers_registry: OrganizersRegistry | None = None,
    demo_label: str | None = None,
    close_injected_clients: bool = False,
    clock: Callable[[], datetime] = utcnow,
) -> FastAPI:
    settings = settings if settings is not None else get_settings()
    file_config = file_config if file_config is not None else get_file_config()
    sources = sources_registry if sources_registry is not None else get_sources_registry()
    organizers = organizers_registry if organizers_registry is not None else get_organizers_registry()
    engine = make_engine(database_url or settings.sqlalchemy_database_url)
    managed_client = client is None
    managed_fetch_client = fetch_client is None
    # Trusted, fixed-destination integrations (Telegram, Gemini/Groq) never
    # need DNS pinning; only discovery fetches arbitrary public-source URLs
    # and therefore gets the SSRF-hardened, DNS-pinned transport.
    http_client = client or httpx.AsyncClient(timeout=httpx.Timeout(20.0))
    discovery_client = fetch_client or make_public_fetch_client(timeout=httpx.Timeout(20.0))

    def session_factory() -> Session:
        return Session(engine)

    classifier = make_classifier(settings, file_config.ai, http_client)
    discovery = DiscoveryService(session_factory, file_config, sources, organizers, discovery_client, classifier)
    digest = make_digest_service(settings, session_factory, http_client, file_config.ranking.digest_limit,
                                 config=file_config, organizers=organizers)
    scheduler = EventFinderScheduler(discovery, digest, file_config.scheduler)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        startup_task: asyncio.Task[None] | None = None
        if start_scheduler:
            scheduler.start()
            # Let ASGI begin accepting requests before the bounded startup
            # refresh; the scheduler owns subsequent discovery work.
            startup_task = asyncio.create_task(scheduler.startup())
        try:
            yield
        finally:
            if startup_task and not startup_task.done():
                startup_task.cancel()
                try:
                    await startup_task
                except asyncio.CancelledError:
                    pass
            scheduler.shutdown()
            if managed_client or close_injected_clients:
                await http_client.aclose()
            if managed_fetch_client or close_injected_clients:
                await discovery_client.aclose()

    app = FastAPI(title="EventFinder", version="0.1.0", lifespan=lifespan)
    app.state.engine = engine
    app.state.scheduler = scheduler
    app.state.discovery = discovery
    app.state.digest = digest
    app.state.settings = settings
    app.state.file_config = file_config
    app.state.sources_registry = sources
    app.state.organizers_registry = organizers
    app.state.demo_label = demo_label
    app.mount("/static", StaticFiles(directory=str(PACKAGE_DIR / "static")), name="static")

    @app.get("/", response_class=HTMLResponse)
    def dashboard(request: Request):
        with session_factory() as session:
            now = clock()
            sections = _sections(session, file_config, organizers, now, demo=demo_label is not None)
            active = discovery.active_source_definitions(now)
            health = _source_health_view(session, active)
            coverage = _discovery_coverage(session, active, health, now)
        return templates.TemplateResponse(
            request,
            "dashboard.html",
            {
                "section_limit": file_config.policy.dashboard_limit,
                "sections": jsonable_encoder({name: [_event_payload(event) for event in events] for name, events in sections.items()}),
                "source_health": health,
                "discovery_coverage": coverage,
                "demo_label": demo_label,
            },
        )

    @app.get("/api/events")
    def events_api(
        text: str | None = None,
        topic: str | None = None,
        event_type: str | None = None,
        organizer: str | None = None,
        format: str | None = None,
        registration_state: str | None = None,
        source: str | None = None,
        start_after: str | None = None,
        start_before: str | None = None,
        status: str | None = Query(default=None, pattern="^(eligible|needs_review)$"),
        offset: int = Query(default=0, ge=0),
        section: str | None = Query(default=None, pattern="^(upcoming|opened|online|local|bengaluru|hackathons|review)$"),
    ):
        after, _ = _date_bound(start_after)
        before, before_exclusive = _date_bound(start_before, end_of_day=True)
        now = clock()
        with session_factory() as session:
            events = list_events(
                session,
                text=text,
                topic=topic,
                event_type=event_type,
                event_types=["hackathon", "buildathon", "competition"] if section == "hackathons" else None,
                bengaluru_only=section == "bengaluru",
                local_only=section == "local",
                opened_after=now - timedelta(days=file_config.policy.registration_opened_days) if section == "opened" else None,
                opened_before=now if section == "opened" else None,
                organizer=organizer,
                event_format="online" if section == "online" else format,
                registration_state=registration_state,
                source=source,
                start_after=after,
                start_before=before,
                start_before_exclusive=before_exclusive,
                status="needs_review" if section == "review" else status,
                limit=file_config.policy.dashboard_limit + 1,
                offset=offset,
                now=now,
                config=file_config,
                organizers=organizers,
                demo=demo_label is not None,
            )
        page_size = file_config.policy.dashboard_limit
        return {"events": [_event_payload(event) for event in events[:page_size]],
                "next_offset": offset + page_size if len(events) > page_size else None}

    @app.get("/api/sources")
    def sources_api():
        with session_factory() as session:
            now = clock()
            active = discovery.active_source_definitions(now)
            health = _source_health_view(session, active)
            coverage = _discovery_coverage(session, active, health, now)
            return {"sources": health, "discovery_coverage": coverage}

    @app.get("/api/delivery-uncertain")
    def delivery_uncertain_api():
        with session_factory() as session:
            return {"deliveries": uncertain_deliveries(session)}

    @app.get("/healthz")
    def healthz():
        now = clock()
        try:
            with session_factory() as session:
                session.exec(select(Event.id).limit(1)).first()
                active = discovery.active_source_definitions(now)
                health = _source_health_view(session, active)
                discovery_coverage = _discovery_coverage(session, active, health, now)
        except Exception:
            # Never leak internal exception text/paths in a public health
            # response; a static per-component label is sufficient signal.
            logger.exception("Health check database probe failed")
            return JSONResponse(
                status_code=503,
                content={"status": "degraded", "database": "error", "scheduler": scheduler.running},
            )
        priority_sources = [source for source in active if source.priority]
        by_name = {item["source_name"]: item for item in health}
        priority_state = []
        for source in priority_sources:
            item = by_name.get(source.name)
            priority_state.append({
                "source_name": source.name,
                "state": _freshness_state(item, source.cadence_hours, now),
                "attempt_state": _attempt_state(item, source.cadence_hours, now),
                "error": item["error"] if item else None,
                "cadence_hours": source.cadence_hours,
                "freshness_hours": source.cadence_hours * 2,
                "last_finished_at": item["last_finished_at"] if item else None,
                "last_success_at": item["last_success_at"] if item else None,
            })
        fresh_priority = sum(item["state"] == "fresh" for item in priority_state)
        required_priority = ceil(len(priority_sources) / 2)
        healthy = scheduler.running and fresh_priority >= required_priority
        payload = {
            "status": "ok" if healthy else "degraded",
            "database": "ok",
            "scheduler": scheduler.running,
            "priority_sources_fresh": fresh_priority,
            "priority_sources_total": len(priority_sources),
            "priority_sources_required": required_priority,
            "priority_sources": priority_state,
            "discovery_coverage": discovery_coverage,
        }
        return JSONResponse(status_code=200 if healthy else 503, content=jsonable_encoder(payload))

    return app
