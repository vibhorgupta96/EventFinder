"""Durable bounded state for source rotation and discovered public calendars."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

from sqlmodel import Session, select

from eventfinder.models import DiscoveredCalendar, SourceDiscoveryState, SourceRun
from eventfinder.urls import UnsafeURL, validate_url_syntax

MAX_DISCOVERED_CALENDARS = 25
INITIAL_BACKFILL_REVISION = 2
_LUMA_RESERVED_PATHS = {
    "ai",
    "api",
    "bengaluru",
    "calendar",
    "create",
    "discover",
    "event",
    "login",
    "nyc",
    "settings",
    "signup",
    "tech",
}
_LUMA_SLUG = re.compile(r"/[a-z0-9_-]{2,100}\Z", re.IGNORECASE)


def _luma_url(value: str, *, calendar: bool) -> str:
    """Accept only canonical, single-page public Luma links with no parameters."""

    try:
        original = urlsplit(value)
        # `validate_url_syntax` strips arbitrary fragments because event
        # fragments are normalized for deduplication. Discovered source URLs
        # have a narrower contract, so reject them before normalization.
        if original.query or original.fragment:
            raise ValueError("discovered URL must be a canonical public luma.com page")
        normalized = validate_url_syntax(value)
    except (UnsafeURL, TypeError) as error:
        raise ValueError("discovered URL must be a canonical public luma.com page") from error
    parsed = urlsplit(normalized)
    slug = parsed.path.rstrip("/")
    if (
        parsed.scheme != "https"
        or parsed.hostname != "luma.com"
        or parsed.port is not None
        or not _LUMA_SLUG.fullmatch(slug)
        or (calendar and slug[1:].casefold() in _LUMA_RESERVED_PATHS)
    ):
        raise ValueError("discovered URL must be a canonical public luma.com page")
    return f"https://luma.com{slug}"


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def get_cursor(session: Session, source_name: str) -> int:
    """Return the last persisted rotation cursor, or zero for a new source."""

    state = session.get(SourceDiscoveryState, source_name)
    return state.cursor if state is not None else 0


def save_cursor(session: Session, source_name: str, cursor: int) -> None:
    """Persist a non-negative cursor without creating duplicate source state."""

    if not source_name.strip():
        raise ValueError("source name must not be empty")
    if isinstance(cursor, bool) or cursor < 0:
        raise ValueError("cursor must be a non-negative integer")
    state = session.get(SourceDiscoveryState, source_name)
    if state is None:
        state = SourceDiscoveryState(source_name=source_name, cursor=cursor)
    else:
        state.cursor = cursor
        state.updated_at = datetime.now(UTC)
    session.add(state)
    session.commit()


class CalendarCapacityError(ValueError):
    """A verified calendar cannot currently take an active slot."""


def _make_calendar_room(session: Session, now: datetime) -> None:
    active = list(session.exec(
        select(DiscoveredCalendar).where(DiscoveredCalendar.enabled.is_(True))
        .order_by(DiscoveredCalendar.last_seen_at, DiscoveredCalendar.url)
    ))
    if len(active) < MAX_DISCOVERED_CALENDARS:
        return
    for row in active:
        # A reverse-link verification or a recent productive collection protects
        # a calendar. The unproductive streak must extend back at least a week
        # to distinguish sustained inactivity from a transient upstream failure.
        if _as_utc(row.last_seen_at) > now - timedelta(days=45):
            continue
        completed = select(SourceRun).where(SourceRun.source_name == row.source_name,
                                            SourceRun.finished_at.is_not(None))
        latest_productive = session.exec(
            completed.where(SourceRun.fetched_count > 0, SourceRun.error.is_(None))
            .order_by(SourceRun.finished_at.desc()).limit(1)
        ).first()
        recent_cutoff = now - timedelta(days=7)
        if latest_productive and _as_utc(latest_productive.finished_at) > recent_cutoff:
            continue
        unproductive = completed.where(
            (SourceRun.fetched_count == 0) | SourceRun.error.is_not(None),
        )
        if latest_productive:
            unproductive = unproductive.where(SourceRun.finished_at > latest_productive.finished_at)
        older = session.exec(unproductive.where(SourceRun.finished_at <= recent_cutoff).limit(1)).first()
        latest = list(session.exec(
            unproductive.where(SourceRun.finished_at >= now - timedelta(days=30))
            .order_by(SourceRun.finished_at.desc(), SourceRun.id.desc()).limit(3)
        ))
        if older is None or len(latest) != 3 or _as_utc(latest[0].finished_at) < recent_cutoff:
            continue
        row.enabled = False
        row.retired_at = now
        row.retirement_reason = "No verification for 45 days and three unproductive collections spanning a week"
        session.add(row)
        return
    raise CalendarCapacityError("discovered calendar limit reached")


def upsert_calendar(
    session: Session,
    *,
    url: str,
    event_url: str,
    parent_source: str,
    observed_at: datetime,
) -> DiscoveredCalendar:
    """Remember a verified Luma calendar; duplicates preserve first provenance."""

    calendar_url = _luma_url(url, calendar=True)
    event_page = _luma_url(event_url, calendar=False)
    if not parent_source.strip():
        raise ValueError("parent source must not be empty")
    observed_at = _as_utc(observed_at)
    row = session.get(DiscoveredCalendar, calendar_url)
    if row is None:
        _make_calendar_room(session, observed_at)
        source_name = "auto_luma_" + hashlib.sha256(calendar_url.encode("utf-8")).hexdigest()[:12]
        row = DiscoveredCalendar(
            url=calendar_url,
            source_name=source_name,
            discovered_from=event_page,
            parent_source=parent_source,
            discovered_at=observed_at,
            last_seen_at=observed_at,
        )
    else:
        if not row.enabled:
            if row.retired_at is not None and observed_at < _as_utc(row.retired_at) + timedelta(days=30):
                raise CalendarCapacityError("retired calendar is still in its 30-day cooldown")
            _make_calendar_room(session, observed_at)
            row.enabled = True
        row.last_seen_at = max(_as_utc(row.last_seen_at), observed_at)
    session.add(row)
    session.commit()
    session.refresh(row)
    return row


def list_calendars(session: Session, *, limit: int = MAX_DISCOVERED_CALENDARS) -> list[DiscoveredCalendar]:
    """List enabled calendars fairly: never tried, then oldest attempts first."""

    if isinstance(limit, bool) or limit < 0:
        raise ValueError("calendar limit must be a non-negative integer")
    safe_limit = min(limit, MAX_DISCOVERED_CALENDARS)
    return list(
        session.exec(
            select(DiscoveredCalendar)
            .where(DiscoveredCalendar.enabled.is_(True))
            .order_by(
                DiscoveredCalendar.last_attempt_at.asc().nullsfirst(),
                DiscoveredCalendar.discovered_at,
                DiscoveredCalendar.url,
            )
            .limit(safe_limit)
        ).all()
    )


def mark_calendar_attempt(session: Session, url: str, when: datetime) -> None:
    """Record a calendar fetch attempt so other discovered pages get a turn."""

    calendar_url = _luma_url(url, calendar=True)
    row = session.get(DiscoveredCalendar, calendar_url)
    if row is None:
        return
    row.last_attempt_at = _as_utc(when)
    session.add(row)
    session.commit()


def backfill_state_key(source_name: str, queries: list[str], profile: dict | None = None) -> str:
    """Return state identity tied to a source's ordered search-query profile."""

    fingerprint = hashlib.sha256(
        json.dumps([queries, profile] if profile is not None else queries, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:12]
    return f"initial_search_backfill_v{INITIAL_BACKFILL_REVISION}_{source_name}_{fingerprint}"


def backfill_progress(session: Session, source_name: str, queries: list[str], profile: dict | None = None, *, state: SourceDiscoveryState | None = None, history: list[SourceRun] | None = None, batched: bool = False) -> dict[str, int]:
    """Report durable completed-query bits without changing ordinary source rotation."""

    if not batched:
        state = session.get(SourceDiscoveryState, backfill_state_key(source_name, queries, profile))
    mask = max(0, state.cursor) if state else 0
    if history is None:
        history = [] if state else session.exec(
            select(SourceRun).where(SourceRun.source_name == source_name)
            .order_by(SourceRun.started_at.desc()).limit(100)
        ).all()
    for run in history:
        coverage = run.coverage if isinstance(run.coverage, dict) else {}
        if (coverage.get("initial_backfill_revision") != INITIAL_BACKFILL_REVISION
                or coverage.get("profile_fingerprint") != backfill_state_key(source_name, queries, profile)):
            continue
        query = coverage.get("search_query")
        attempts = coverage.get("provider_attempts", [])
        if query in queries and isinstance(attempts, list) and any(
            isinstance(item, dict) and item.get("status") in {"success", "empty"}
            for item in attempts
        ):
            mask |= 1 << queries.index(query)
    completed = sum(bool(mask & (1 << index)) for index in range(len(queries)))
    total = len(queries)
    return {"completed": completed, "total": total, "remaining": total - completed}
