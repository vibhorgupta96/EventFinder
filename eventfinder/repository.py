"""Durable event state: sparse merge, source provenance, lifecycle, and digest changes."""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

from sqlalchemy import func, or_
from sqlmodel import Session, select

from eventfinder.config import (
    FileConfig,
    OrganizersRegistry,
    get_file_config,
    get_organizers_registry,
)
from eventfinder.domain import (
    EventCandidate,
    EventFormat,
    RegistrationState,
    SourceEvidence,
    admission_price_status,
    candidate_admission_statement,
    candidate_admission_status,
    event_facts_match,
    free_only_from_meetup_fee_settings,
    has_explicit_paid_price,
    has_required_admission_charge,
    observation_facts,
)
from eventfinder.location import (
    LEGACY_LOCATION_REJECTION,
    LOCATION_REJECTION,
    UNVERIFIED_LOCATION,
    ambiguous_physical_location,
    city_from_venue,
    local_region_decision,
    venue_region,
)
from eventfinder.models import (
    DigestDelivery,
    DigestRun,
    Event,
    EventChange,
    EventSource,
    SourceRun,
    utcnow,
)
from eventfinder.policy import (
    Assessment,
    local_recovery_score,
    match_organizer,
    notification_policy_violation,
    trusted_online,
)
from eventfinder.urls import (
    meetup_event_identity_url,
    nvidia_webinar_identity_url,
    same_event_destination,
)

LOCATION_HOLDS = (LOCATION_REJECTION, UNVERIFIED_LOCATION, LEGACY_LOCATION_REJECTION)

MATERIAL_FIELDS = {
    "registration_state": "registration_state",
    "registration_url": "registration_url",
    "registration_opened_at": "registration_opened",
    "first_observed_open_at": "registration_opened",
    "starts_at": "schedule",
    "ends_at": "schedule",
    "venue": "venue",
    "city": "venue",
    "format": "format",
    "registration_deadline": "registration_deadline",
    "price_status": "price",
    "status": "lifecycle",
}
TERMINAL_STATES = {"cancelled", "sold_out", "closed", "postponed"}
TRUST_RANK = {"low": 0, "medium": 1, "high": 2}


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def normalized_key(candidate: EventCandidate) -> str:
    title = re.sub(r"[^a-z0-9]+", "", candidate.title.casefold())
    organizer = re.sub(r"[^a-z0-9]+", "", (candidate.organizer or "").casefold())
    starts_at = _as_utc(candidate.starts_at).strftime("%Y%m%d%H%M") if candidate.starts_at else "unknown"
    venue = "" if candidate.format == EventFormat.ONLINE else re.sub(
        r"[^a-z0-9]+", "", (candidate.venue or candidate.city or "").casefold()
    )
    return ":".join((title, organizer, starts_at, venue, candidate.format.value))


def normalized_event_key(event: Event) -> str:
    title = re.sub(r"[^a-z0-9]+", "", event.title.casefold())
    organizer = re.sub(r"[^a-z0-9]+", "", (event.organizer or "").casefold())
    starts_at = _as_utc(event.starts_at).strftime("%Y%m%d%H%M") if event.starts_at else "unknown"
    venue = "" if event.format == "online" else re.sub(
        r"[^a-z0-9]+", "", (event.venue or event.city or "").casefold()
    )
    return ":".join((title, organizer, starts_at, venue, event.format))


def _text_value(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _as_utc(value).isoformat()
    return str(value)


def _price_status(candidate: EventCandidate) -> str:
    return candidate_admission_status(candidate)


def stored_candidate(event: Event) -> EventCandidate:
    fields = EventCandidate.model_fields.keys() & Event.model_fields.keys()
    return EventCandidate(**{field: getattr(event, field) for field in fields},
        source_name="saved_record", source_url=event.canonical_url,
        is_explicitly_paid=event.price_status == "paid",
        evidence=SourceEvidence(source_name="saved_record", source_url=event.canonical_url,
                                observed_at=event.last_seen_at))


def _legacy_unverified_free(session: Session, event: Event, observations: list[EventSource] | None = None) -> bool:
    """Old semantic parsers converted any page-wide 'free' into a fee fact."""

    if admission_price_status(event.price_text) != "free":
        return False
    facts = []
    if observations is None:
        observations = list(session.exec(select(EventSource).where(EventSource.event_id == event.id)))
    for source in observations:
        facts.extend(observation_facts(source.evidence))
    legacy = any(fact.get("legacy_unverified_admission") is True
                 or (str(fact.get("parser", "")).endswith(":semantic_labels")
                     and "admission_price" not in fact) for fact in facts)
    candidate = stored_candidate(event)
    matching_facts = [fact for fact in facts if event_facts_match(candidate, fact)]
    verified = any(admission_price_status(fact.get("admission_price")) == "free"
                   for fact in matching_facts)
    candidate.evidence.facts["merged_observations"] = [{"facts": fact} for fact in matching_facts]
    verified = verified or candidate_admission_statement(candidate) is not None
    for fact in matching_facts:
        node = fact.get("event", {})
        if not isinstance(node, dict):
            continue
        values = [node.get(key) for key in ("price", "fee", "price_text")]
        offers = node.get("offers", [])
        offers = offers if isinstance(offers, list) else [offers]
        values.extend(offer.get("price") if isinstance(offer, dict) else offer for offer in offers)
        verified = verified or node.get("isAccessibleForFree") is True or any(
            admission_price_status(value) == "free" for value in values
        )
    return legacy and not verified


def event_policy_violation(session: Session, event: Event, config: FileConfig | None = None,
                           now: datetime | None = None, *, check_time: bool = True,
                           organizers: OrganizersRegistry | None = None) -> tuple[str, str] | None:
    config = config or get_file_config()
    candidate = stored_candidate(event)
    observations = session.exec(select(EventSource).where(EventSource.event_id == event.id)
                                .execution_options(populate_existing=True)).all()
    candidate.evidence.facts["merged_observations"] = [{"facts": source.evidence} for source in observations]
    violation = notification_policy_violation(candidate, config,
                                              _as_utc(now or utcnow()), check_time=check_time)
    if violation:
        return violation
    if candidate.format != EventFormat.ONLINE:
        if any(
            _as_utc(source.observed_at) >= _as_utc(event.last_seen_at)
            and same_event_destination(source.source_url, event.canonical_url)
            and TRUST_RANK.get(source.evidence.get("organizer_trust", event.organizer_trust), 0)
            >= TRUST_RANK.get(event.organizer_trust, 0)
            and any(ambiguous_physical_location(fact) for fact in observation_facts(source.evidence))
            for source in observations
        ):
            return "rejected", UNVERIFIED_LOCATION
        _, reason = local_region_decision(
            config.policy, event.city, event.venue, event.starts_at, event.ends_at, country=event.country
        )
        if reason:
            return "rejected", reason
    elif not trusted_online(match_organizer(candidate, registry := organizers or get_organizers_registry())):
        # A saved profile alone cannot establish organizer trust. Require an
        # observation that verified this organizer on this same event.
        verified_profile = any(
            source.evidence.get("organizer_identity") is not None
            and (match := match_organizer(
                candidate.model_copy(update={"source_name": source.source_name}), registry
            )).name == source.evidence["organizer_identity"]
            and trusted_online(match)
            for source in observations
        )
        if not verified_profile:
            return "rejected", LEGACY_LOCATION_REJECTION
    if _legacy_unverified_free(session, event, observations):
        return "needs_review", "Legacy free admission lacks event-specific evidence"
    return None


def _location_held(event: Event) -> bool:
    return event.status == "rejected" and event.format != "online" and event.relevance_reason in LOCATION_HOLDS


def _location_held_filter():
    return ((Event.status == "rejected") & (Event.format != "online")
            & Event.relevance_reason.in_(LOCATION_HOLDS))


def _recover_location_score(session: Session, event: Event, config: FileConfig,
                            now: datetime, organizers: OrganizersRegistry | None) -> int | None:
    if event.registration_state in TERMINAL_STATES:
        return None
    if local_region_decision(config.policy, event.city, event.venue, event.starts_at, event.ends_at, country=event.country)[1]:
        return None
    if event_policy_violation(session, event, config, now, organizers=organizers):
        return None
    return local_recovery_score(stored_candidate(event), config, now, event.organizer_trust,
                                classified=bool(event.ai_provenance))


def revalidate_notification_policy(session: Session, config: FileConfig | None = None,
                                   now: datetime | None = None, *,
                                   organizers: OrganizersRegistry | None = None) -> dict[str, int]:
    """Recheck saved facts without fetching sources, classifying, or sending."""

    config = config or get_file_config()
    now = _as_utc(now or utcnow())
    counts = {"checked": 0, "needs_review": 0, "rejected": 0}
    recoverable = _location_held_filter() & (func.coalesce(Event.ends_at, Event.starts_at) >= now)
    for event in session.exec(select(Event).where(or_(Event.status == "eligible", recoverable))).all():
        counts["checked"] += 1
        if _location_held(event):
            score = _recover_location_score(session, event, config, now, organizers)
            if score is not None:
                event.status, event.relevance_reason = "eligible", "Technical event matching location and time policy"
                event.score, event.price_status, event.updated_at = score, "free", now
                session.add(event)
                counts["restored"] = counts.get("restored", 0) + 1
            continue
        violation = event_policy_violation(session, event, config, now, organizers=organizers)
        if not violation:
            if event.price_status != "free":
                event.price_status = "free"
                session.add(event)
            continue
        event.status, event.relevance_reason = violation
        event.price_status = _price_status(stored_candidate(event))
        if _legacy_unverified_free(session, event):
            event.price_status = "not_stated"
        event.updated_at = now or utcnow()
        session.add(event)
        counts[event.status] += 1
    session.commit()
    return counts


def notification_allowed(session: Session, event: Event, change: EventChange,
                         now: datetime | None = None, *, config: FileConfig | None = None,
                         organizers: OrganizersRegistry | None = None) -> bool:
    now = _as_utc(now or utcnow())
    if (event.registration_state == "sold_out"
            or (change.change_type == "registration_state" and change.new_value == "sold_out")):
        return False
    terminal = event.registration_state in TERMINAL_STATES and change.change_type in {
        "registration_state", "lifecycle"
    }
    if terminal:
        if not _previously_notified(session, event):
            return False
    else:
        end = event.ends_at or event.starts_at
        if event.status != "eligible" or (end and _as_utc(end) < now):
            return False
    return event_policy_violation(
        session, event, config, now, check_time=not terminal, organizers=organizers
    ) is None


def _previously_notified(session: Session, event: Event) -> bool:
    """Suppressed changes are not delivery history; require a sent message."""

    change_ids = set(session.exec(select(EventChange.id).where(EventChange.event_id == event.id)))
    if not change_ids:
        return False
    for delivery in session.exec(select(DigestDelivery).where(DigestDelivery.sent_at.is_not(None))):
        if delivery.event_change_ids is not None:
            if change_ids.intersection(delivery.event_change_ids):
                return True
            continue
        # Legacy chunks have no attribution. A wholly delivered run proves
        # its listed changes were sent; a partial run cannot prove which ones.
        run = session.get(DigestRun, delivery.digest_run_id)
        if run and change_ids.intersection(run.event_change_ids):
            chunks = session.exec(select(DigestDelivery).where(DigestDelivery.digest_run_id == run.id)).all()
            if chunks and all(chunk.sent_at is not None for chunk in chunks):
                return True
    return False


def _present(value: object, unknown: str | None = None) -> bool:
    if value is None or value == "" or value == []:
        return False
    return not (isinstance(value, str) and unknown and value == unknown)


def _candidate_trust_wins(event: Event, assessment: Assessment) -> bool:
    return TRUST_RANK.get(assessment.organizer_trust, 0) >= TRUST_RANK.get(event.organizer_trust, 0)


def _corroborated_registration(candidate: EventCandidate) -> list[dict]:
    """Return only observations created by the verified registration parser."""

    return [
        value
        for fact in observation_facts(candidate.evidence.facts)
        if fact.get("parser") == "registration_corroboration"
        and isinstance(value := fact.get("registration_corroboration"), dict)
    ]


def _is_luma_https_url(value: str | None) -> bool:
    try:
        parsed = urlsplit(value or "")
        return parsed.scheme == "https" and (parsed.hostname or "").casefold() == "luma.com"
    except ValueError:
        return False


def _verified_registration_restrictions(
    event: Event, candidate: EventCandidate
) -> tuple[bool, str | None, str | None]:
    """Trust only restrictive facts from this event's pre-existing registration URL.

    The lower-trust cross-post cannot establish that URL: it must already be
    stored, with matching event title and explicit aware start time, before
    any of its registration evidence can restrict a higher-trust event.
    """

    if not event.registration_url or not event.starts_at or not candidate.starts_at:
        return False, None, None
    def normalized_title(value: str) -> str:
        return re.sub(r"[^\w]+", "", value.casefold())
    if not normalized_title(event.title) or normalized_title(event.title) != normalized_title(candidate.title):
        return False, None, None
    if _as_utc(event.starts_at) != _as_utc(candidate.starts_at):
        return False, None, None
    valid_states = {"waitlist", "closed", "sold_out", "postponed", "cancelled"}
    for corroboration in _corroborated_registration(candidate):
        url = corroboration.get("source_url")
        if not isinstance(url, str) or url != event.registration_url or candidate.registration_url != url:
            continue
        try:
            parsed = urlsplit(url)
            if (
                parsed.scheme != "https" or parsed.hostname != "luma.com" or parsed.port is not None
                or parsed.query or parsed.fragment or not re.fullmatch(r"/[a-z0-9_-]{2,100}/?", parsed.path, re.I)
            ):
                continue
            observed = datetime.fromisoformat(str(corroboration.get("starts_at", "")))
        except (TypeError, ValueError):
            continue
        if observed.tzinfo is None or observed.utcoffset() is None or _as_utc(observed) != _as_utc(event.starts_at):
            continue
        title = corroboration.get("title")
        if not isinstance(title, str) or normalized_title(title) != normalized_title(event.title):
            continue
        price = corroboration.get("admission_price")
        description = corroboration.get("admission_description")
        paid = admission_price_status(price) == "paid" or (
            isinstance(description, str) and has_required_admission_charge(description)
        )
        restriction = corroboration.get("registration_restriction")
        return (
            paid,
            price if isinstance(price, str) and paid else None,
            restriction if isinstance(restriction, str) and restriction in valid_states else None,
        )
    return False, None, None


def _meetup_survivor_rank(event: Event) -> tuple[bool, int, int, int]:
    """Keep one eligible row, then prefer more observed facts with stable ties."""

    facts = sum((
        event.starts_at is not None,
        event.ends_at is not None,
        bool(event.venue),
        bool(event.city),
        event.format != "unknown",
        bool(event.organizer),
        bool(event.description),
        event.registration_state != "unknown",
        event.registration_deadline is not None,
    ))
    return (event.status == "eligible", facts, event.score, -(event.id or 0))


def find_existing(session: Session, candidate: EventCandidate, *,
                  organizers: OrganizersRegistry | None = None) -> Event | None:
    meetup_identity = meetup_event_identity_url(candidate.canonical_url)
    if meetup_identity:
        parsed = urlsplit(meetup_identity)
        path_prefix = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        matches = [
            match
            for match in session.exec(select(Event).where(Event.canonical_url.startswith(path_prefix)))
            if meetup_event_identity_url(match.canonical_url) == meetup_identity
        ]
        if matches:
            return max(matches, key=_meetup_survivor_rank)
    event = session.exec(select(Event).where(Event.canonical_url == candidate.canonical_url)).first()
    if event:
        return event
    if candidate.format == EventFormat.ONLINE:
        # Cross-listings can disagree on the host city or use an organizer's
        # alias. Published clocks can round away seconds; use one UTC minute
        # while respecting distinct authoritative platform identities.
        registry = organizers or get_organizers_registry()
        incoming = match_organizer(candidate, registry)
        if not candidate.starts_at or not trusted_online(incoming):
            return None
        title = re.sub(r"[^\w]+", "", candidate.title.casefold())
        minute = candidate.starts_at.replace(second=0, microsecond=0)
        for other in session.exec(select(Event).where(
            Event.format == "online", Event.starts_at >= minute, Event.starts_at < minute + timedelta(minutes=1)
        ).order_by(Event.id)):
            if re.sub(r"[^\w]+", "", other.title.casefold()) != title:
                continue
            first_id = meetup_identity or nvidia_webinar_identity_url(candidate.canonical_url)
            second_id = meetup_event_identity_url(other.canonical_url) or nvidia_webinar_identity_url(other.canonical_url)
            if (first_id and second_id and urlsplit(first_id).hostname == urlsplit(second_id).hostname
                    and first_id != second_id):
                continue
            saved = stored_candidate(other)
            match = match_organizer(saved, registry)
            if match.explicit_identity and match.name == incoming.name:
                return other
            for source in session.exec(select(EventSource).where(EventSource.event_id == other.id)):
                if source.evidence.get("organizer_identity") == incoming.name:
                    match = match_organizer(saved.model_copy(update={"source_name": source.source_name}), registry)
                    if match.explicit_identity and match.name == incoming.name:
                        return other
        return None
    event = session.exec(select(Event).where(Event.normalized_key == normalized_key(candidate))).first()
    if event and meetup_identity:
        existing_meetup_identity = meetup_event_identity_url(event.canonical_url)
        if existing_meetup_identity and existing_meetup_identity != meetup_identity:
            return None
    if event and (nvidia_identity := nvidia_webinar_identity_url(candidate.canonical_url)):
        existing_nvidia_identity = nvidia_webinar_identity_url(event.canonical_url)
        if existing_nvidia_identity and existing_nvidia_identity != nvidia_identity:
            return None
    return event


def _merge_scalar(event: Event, field: str, value: object, assessment: Assessment, unknown: str | None = None) -> None:
    if not _present(value, unknown):
        return
    previous = getattr(event, field)
    if not _present(previous, unknown) or _candidate_trust_wins(event, assessment):
        setattr(event, field, value)


def _merge_registration_state(event: Event, candidate: EventCandidate, assessment: Assessment) -> bool:
    incoming = candidate.registration_state.value
    if incoming == RegistrationState.UNKNOWN.value:
        return True
    existing = event.registration_state
    incoming_terminal = incoming in TERMINAL_STATES
    existing_terminal = existing in TERMINAL_STATES
    # Do not let a weaker cross-posting cancel or close an event confirmed by a
    # more trusted organizer. Equal trust preserves first-observed terminal facts.
    if incoming_terminal and not _candidate_trust_wins(event, assessment):
        return False
    if existing_terminal and not incoming_terminal and not _candidate_trust_wins(event, assessment):
        return False
    if not existing_terminal or _candidate_trust_wins(event, assessment):
        event.registration_state = incoming
        return True
    return False


def _merge_candidate(
    event: Event,
    candidate: EventCandidate,
    assessment: Assessment,
    *,
    now: datetime,
    registration_restrictions: tuple[bool, str | None, str | None] = (False, None, None),
) -> set[str]:
    previous_state = event.registration_state
    online_cross_listing = event.format == "online" and not same_event_destination(
        event.canonical_url, candidate.canonical_url
    )
    trusted_rejection = assessment.status != "rejected" or _candidate_trust_wins(event, assessment)
    applied_restrictions: set[str] = set()
    # A weaker cross-post cannot establish a previously missing trusted
    # registration URL and then use it as authority on its next observation.
    block_new_registration_url = (
        event.id is not None
        and not _candidate_trust_wins(event, assessment)
        and not event.registration_url
        and _is_luma_https_url(candidate.registration_url)
    )
    # Meetup's empty fee setting is weak evidence; it never overrides stored paid facts.
    weak_free = (
        event.id is not None
        and (event.price_status == "paid" or has_explicit_paid_price(event.price_text))
        and free_only_from_meetup_fee_settings(candidate)
    )
    if _candidate_trust_wins(event, assessment) and same_event_destination(event.canonical_url, candidate.canonical_url):
        # Don't inherit a city from the old venue (or a venue from the old
        # city) when the authoritative event page reports a move.
        if candidate.venue and event.venue and candidate.venue != event.venue and not candidate.city:
            event.city = None
        if candidate.city and event.city and candidate.city.casefold() != event.city.casefold() and not candidate.venue:
            event.venue = None
        if (candidate.starts_at and event.starts_at and _as_utc(candidate.starts_at) != _as_utc(event.starts_at)
                and not candidate.ends_at):
            event.ends_at = None
    _merge_scalar(event, "title", candidate.title, assessment)
    for field, value in (
        ("organizer", candidate.organizer), ("description", candidate.description),
        ("venue", candidate.venue),
        ("city", candidate.city), ("country", candidate.country),
        ("registration_url", candidate.registration_url),
        ("registration_deadline", candidate.registration_deadline),
        ("registration_opened_at", candidate.registration_opened_at),
        ("first_observed_open_at", candidate.first_observed_open_at),
    ):
        if field == "registration_url" and (
            block_new_registration_url or (online_cross_listing and event.registration_url)
        ):
            continue
        _merge_scalar(event, field, value, assessment)
    if (assessment.reason == UNVERIFIED_LOCATION
            and _candidate_trust_wins(event, assessment)
            and same_event_destination(event.canonical_url, candidate.canonical_url)
            and any(ambiguous_physical_location(fact) for fact in observation_facts(candidate.evidence.facts))):
        event.city = event.venue = None
    # Rejected weaker evidence cannot fill policy-sensitive gaps in an
    # accepted event while its lifecycle rejection is deliberately ignored.
    if trusted_rejection:
        if not online_cross_listing:
            _merge_scalar(event, "starts_at", candidate.starts_at, assessment)
        if not online_cross_listing or not event.ends_at:
            _merge_scalar(event, "ends_at", candidate.ends_at, assessment)
        if (candidate.evidence.facts.get("online_admission_unverified") is True
                and same_event_destination(event.canonical_url, candidate.canonical_url)
                and _candidate_trust_wins(event, assessment)):
            event.price_text, event.price_status = None, "not_stated"
        elif not weak_free:
            _merge_scalar(event, "price_text", candidate.price_text, assessment)
        _merge_scalar(event, "eligibility_text", candidate.eligibility_text, assessment)
    _merge_scalar(event, "format", candidate.format.value, assessment, RegistrationState.UNKNOWN.value)
    _merge_scalar(event, "event_type", candidate.event_type.value, assessment, "unknown")
    registration_state_accepted = _merge_registration_state(event, candidate, assessment)
    verified_paid, verified_price, verified_state = registration_restrictions
    severity = {"unknown": 0, "open": 1, "waitlist": 2, "closed": 3,
                "sold_out": 4, "postponed": 5, "cancelled": 6}
    if verified_state and severity[verified_state] > severity.get(previous_state, 0):
        event.registration_state = verified_state
        registration_state_accepted = True
        applied_restrictions.add("registration_state")
    if (
        event.id is not None
        and previous_state in {"unknown", "closed"}
        and event.registration_state == "open"
        and event.first_observed_open_at is None
    ):
        event.first_observed_open_at = candidate.first_observed_open_at or candidate.evidence.observed_at
    candidate_price = _price_status(candidate)
    if trusted_rejection and not weak_free and candidate_price != "not_stated" and (event.price_status == "not_stated" or _candidate_trust_wins(event, assessment)):
        event.price_status = candidate_price
    if verified_paid and event.price_status != "paid":
        event.price_status = "paid"
        event.price_text = verified_price or "Paid admission"
        applied_restrictions.update({"price_text", "is_explicitly_paid"})
    event.speakers = sorted(set(event.speakers) | set(candidate.speakers))
    event.topics = sorted(set(event.topics) | set(candidate.topics))
    if assessment.ai_provenance:
        event.ai_provenance = assessment.ai_provenance
    event.organizer_trust = max((event.organizer_trust, assessment.organizer_trust), key=lambda x: TRUST_RANK.get(x, 0))
    event.approval_required = event.approval_required or assessment.approval_required
    if trusted_rejection:
        event.relevance_reason = assessment.reason
    event.score = max(event.score, assessment.score)
    state_conflict = (
        candidate.registration_state.value in TERMINAL_STATES
        or event.registration_state in TERMINAL_STATES
    ) and not registration_state_accepted
    visibility_end = event.ends_at or event.starts_at
    if visibility_end and _as_utc(visibility_end) < now:
        event.status = "expired"
    elif not state_conflict and trusted_rejection:
        # A sparse re-observation should not demote an already-qualified event
        # merely because that cross-posting omitted facts we still retain.
        if event.id is None or not (
            event.status == "eligible" and assessment.status == "needs_review"
        ):
            event.status = assessment.status
    if event.status != "expired":
        if "price_text" in applied_restrictions:
            event.status, event.relevance_reason = "rejected", "Explicitly paid admission"
        elif "registration_state" in applied_restrictions and event.registration_state in TERMINAL_STATES:
            event.status, event.relevance_reason = "rejected", f"Registration is {event.registration_state}"
    event.last_seen_at = now
    event.updated_at = now
    event.normalized_key = normalized_event_key(event)
    return applied_restrictions


def _new_event(candidate: EventCandidate, assessment: Assessment, now: datetime) -> Event:
    event = Event(canonical_url=candidate.canonical_url, normalized_key=normalized_key(candidate), title=candidate.title)
    event.registration_state = "unknown"
    event.price_status = "not_stated"
    event.organizer_trust = "low"
    _merge_candidate(event, candidate, assessment, now=now)
    event.first_seen_at = now
    return event


def _refresh_provenance(
    session: Session,
    event: Event,
    candidate: EventCandidate,
    assessment: Assessment,
    applied_restrictions: set[str] | None = None,
    *, organizers: OrganizersRegistry,
) -> None:
    assert event.id is not None
    source = session.exec(select(EventSource).where(EventSource.event_id == event.id, EventSource.source_url == candidate.source_url, EventSource.source_name == candidate.source_name)).first()
    evidence = {**candidate.evidence.facts, "organizer_trust": assessment.organizer_trust}
    organizer = match_organizer(candidate, organizers)
    evidence["organizer_identity"] = organizer.name if organizer.explicit_identity else None
    if source and any(
        fact.get("legacy_unverified_admission") is True
        or (str(fact.get("parser", "")).endswith(":semantic_labels") and "admission_price" not in fact)
        for fact in observation_facts(source.evidence)
    ):
        evidence["legacy_unverified_admission"] = True
    if source and source.evidence.get("admission_review_refresh_at"):
        evidence["admission_review_refresh_at"] = source.evidence["admission_review_refresh_at"]
    if _candidate_trust_wins(event, assessment):
        statement = candidate_admission_statement(candidate)
        if statement:
            evidence["admission_statement"] = statement
        elif source and source.evidence.get("admission_statement"):
            evidence["admission_statement"] = source.evidence["admission_statement"]
    applied_restrictions = applied_restrictions or set()
    if applied_restrictions:
        evidence["applied_registration_restrictions"] = sorted(applied_restrictions)
    if candidate.price_text and (
        _candidate_trust_wins(event, assessment) or "price_text" in applied_restrictions
    ):
        evidence["admission_price"] = candidate.price_text
    elif (source and source.evidence.get("admission_price")
          and candidate.evidence.facts.get("online_admission_unverified") is not True):
        evidence["admission_price"] = source.evidence["admission_price"]
    if assessment.status == "rejected" and not _candidate_trust_wins(event, assessment):
        unmerged = {
            field: value
            for field, value in (
                ("starts_at", _text_value(candidate.starts_at)),
                ("ends_at", _text_value(candidate.ends_at)),
                ("price_text", candidate.price_text),
                ("is_explicitly_paid", True if candidate.is_explicitly_paid else None),
                ("eligibility_text", candidate.eligibility_text),
            )
            if _present(value) and field not in applied_restrictions
        }
        if unmerged:
            evidence["unmerged_facts"] = unmerged
    if source is None:
        session.add(EventSource(event_id=event.id, source_name=candidate.source_name, source_url=candidate.source_url, raw_id=candidate.evidence.raw_id, evidence=evidence, observed_at=candidate.evidence.observed_at))
    else:
        source.source_name, source.raw_id, source.evidence, source.observed_at = candidate.source_name, candidate.evidence.raw_id, evidence, candidate.evidence.observed_at
        session.add(source)
    event.source_urls = sorted(set([*event.source_urls, candidate.source_url]))


def upsert_candidate(session: Session, candidate: EventCandidate, assessment: Assessment,
                     config: FileConfig | None = None, *, now: datetime | None = None,
                     organizers: OrganizersRegistry | None = None) -> tuple[Event | None, list[EventChange], bool]:
    """Retain location holds for later itinerary changes without notifying."""
    now = _as_utc(now or utcnow())
    organizers = organizers or get_organizers_registry()
    event = find_existing(session, candidate, organizers=organizers)
    if event is None and assessment.status == "rejected" and assessment.reason != LOCATION_REJECTION:
        return None, [], False
    created = event is None
    applied_restrictions: set[str] = set()
    old_values = {}
    if event is None:
        event = _new_event(candidate, assessment, now)
    else:
        old_values = {field: getattr(event, field) for field in MATERIAL_FIELDS}
        restrictions = (
            _verified_registration_restrictions(event, candidate)
            if not _candidate_trust_wins(event, assessment)
            else (False, None, None)
        )
        applied_restrictions = _merge_candidate(
            event, candidate, assessment, now=now, registration_restrictions=restrictions
        )
    session.add(event)
    session.flush()
    assert event.id is not None
    _refresh_provenance(session, event, candidate, assessment, applied_restrictions, organizers=organizers)
    session.flush()
    if event.status == "eligible":
        violation = event_policy_violation(session, event, config, now, organizers=organizers)
        if violation:
            event.status, event.relevance_reason = violation
            if violation[1] == "Legacy free admission lacks event-specific evidence":
                event.price_status = "not_stated"
    changes = []
    if created:
        changes.append(EventChange(event_id=event.id, change_type="new_event", new_value="qualified", observed_at=now))
    else:
        for field, kind in MATERIAL_FIELDS.items():
            old_value = _text_value(old_values[field])
            new_value = _text_value(getattr(event, field))
            if field == "city" and (
                city_from_venue(old_value or _text_value(old_values["venue"]))
                == city_from_venue(new_value or event.venue)
            ):
                continue
            if old_value == new_value or (
                field == "registration_url" and same_event_destination(old_value, new_value)
            ):
                continue
            changes.append(EventChange(
                event_id=event.id, change_type=kind, old_value=old_value, new_value=new_value, observed_at=now
            ))
    session.add(event)
    session.add_all(changes)
    session.commit()
    session.refresh(event)
    return event, changes, created


def expire_past_events(session: Session, now: datetime | None = None) -> int:
    now = now or utcnow()
    expired = 0
    for event in session.exec(select(Event).where(Event.status == "eligible")).all():
        visibility_end = event.ends_at or event.starts_at
        if visibility_end and _as_utc(visibility_end) < now:
            event.status = "expired"
            event.updated_at = now
            session.add(event)
            session.add(EventChange(event_id=event.id, change_type="expired", old_value="eligible", new_value="expired"))
            expired += 1
    if expired:
        session.commit()
    return expired


def start_source_run(session: Session, source_name: str) -> SourceRun:
    run = SourceRun(source_name=source_name)
    session.add(run)
    session.commit()
    session.refresh(run)
    return run


def finish_source_run(
    session: Session,
    run: SourceRun,
    *,
    fetched_count: int = 0,
    accepted_count: int = 0,
    rejected_count: int = 0,
    error: str | None = None,
    status_code: int | None = None,
    coverage: dict[str, object] | None = None,
) -> None:
    run.finished_at, run.fetched_count, run.accepted_count, run.rejected_count = utcnow(), fetched_count, accepted_count, rejected_count
    run.error, run.status_code = error, status_code
    if coverage is not None:
        run.coverage = coverage
    session.add(run)
    session.commit()


def _phrase_match(needle: str, haystack: str) -> bool:
    return bool(re.search(rf"(?<!\w){re.escape(needle.casefold())}(?!\w)", haystack.casefold()))


def list_events(session: Session, *, text: str | None = None, topic: str | None = None, event_type: str | None = None, event_types: list[str] | None = None, organizer: str | None = None, event_format: str | None = None, registration_state: str | None = None, source: str | None = None, start_after: datetime | None = None, start_before: datetime | None = None, start_before_exclusive: bool = False, opened_after: datetime | None = None, opened_before: datetime | None = None, bengaluru_only: bool = False, local_only: bool = False, status: str | None = None, limit: int = 100, offset: int = 0, now: datetime | None = None, config: FileConfig | None = None, organizers: OrganizersRegistry | None = None, demo: bool = False) -> list[Event]:
    now = _as_utc(now or utcnow())
    config = config or get_file_config()
    recommendations = status in (None, "eligible")
    status_filter = Event.status == (status or "eligible")
    if recommendations:
        status_filter = or_(status_filter, _location_held_filter())
    statement = select(Event).where(status_filter)
    if text:
        statement = statement.where((Event.title.ilike(f"%{text}%")) | (Event.description.ilike(f"%{text}%")))
    if event_type:
        statement = statement.where(Event.event_type == event_type)
    if event_types:
        statement = statement.where(Event.event_type.in_(event_types))
    if organizer:
        statement = statement.where(Event.organizer.ilike(f"%{organizer}%"))
    if event_format:
        statement = statement.where(Event.format == event_format)
    if registration_state:
        statement = statement.where(Event.registration_state == registration_state)
    if start_after:
        statement = statement.where(Event.starts_at >= _as_utc(start_after))
    if start_before:
        bound = _as_utc(start_before)
        statement = statement.where(Event.starts_at < bound if start_before_exclusive else Event.starts_at <= bound)
    if opened_after:
        opening = func.coalesce(Event.registration_opened_at, Event.first_observed_open_at)
        statement = statement.where(opening >= _as_utc(opened_after),
                                    opening <= _as_utc(opened_before or now))
    if bengaluru_only or local_only:
        statement = statement.where(Event.format != "online")
    statement = statement.where(or_(func.coalesce(Event.ends_at, Event.starts_at) == None, func.coalesce(Event.ends_at, Event.starts_at) >= now))  # noqa: E711
    if source:
        statement = statement.where(Event.id.in_(select(EventSource.event_id).where(EventSource.source_name.ilike(f"%{source}%"))))
    statement = statement.order_by(Event.score.desc(), Event.starts_at.asc().nulls_last(), Event.id.asc())
    if not (topic or recommendations or bengaluru_only):
        return list(session.exec(statement.offset(offset).limit(limit)).all())
    # Phrase matching retains its exact Python semantics while reading bounded batches.
    matches = []
    scanned = 0
    remaining_offset = offset
    while len(matches) < limit:
        batch = session.exec(statement.offset(scanned).limit(100)).all()
        if not batch:
            break
        scanned += len(batch)
        for event in batch:
            if topic and not _phrase_match(topic, " ".join([event.title, event.description or "", *event.topics])):
                continue
            if bengaluru_only and venue_region(event.city, event.venue) != "bengaluru":
                continue
            if recommendations:
                if event.registration_state in TERMINAL_STATES:
                    continue
                if _location_held(event):
                    score = _recover_location_score(session, event, config, now, organizers)
                    if score is None:
                        continue
                    # Reflect the current itinerary without updating persisted
                    # status from a read-only request.
                    event = event.model_copy(update={
                        "status": "eligible", "price_status": "free", "score": score,
                        "relevance_reason": "Technical event matching location and time policy",
                    })
                elif not demo and event_policy_violation(session, event, config, now, organizers=organizers):
                    continue
            if remaining_offset:
                remaining_offset -= 1
            else:
                matches.append(event)
                if len(matches) == limit:
                    break
    return matches


def source_health(session: Session) -> list[dict[str, object]]:
    from sqlalchemy.orm import aliased

    names = select(SourceRun.source_name).distinct().subquery()
    run = aliased(SourceRun)
    latest_success = aliased(SourceRun)
    success = or_(run.fetched_count > 0, run.coverage["explicit_empty"].as_boolean().is_(True))
    latest_id = (select(run.id).where(run.source_name == names.c.source_name)
                 .order_by(run.started_at.desc(), run.id.desc()).limit(1).correlate(names).scalar_subquery())
    success_id = (select(run.id).where(run.source_name == names.c.source_name,
                                      run.finished_at.is_not(None), run.error.is_(None), success)
                  .order_by(run.finished_at.desc(), run.id.desc()).limit(1).correlate(names).scalar_subquery())
    rows = session.exec(
        select(SourceRun, latest_success).select_from(names)
        .join(SourceRun, SourceRun.id == latest_id)
        .outerjoin(latest_success, latest_success.id == success_id)
        .order_by(names.c.source_name)
    )
    result = []
    for attempt, successful in rows:
        if attempt.finished_at is None:
            state, error = "running", None
        elif attempt.error:
            state, error = "error", attempt.error
        elif attempt.fetched_count or attempt.coverage.get("explicit_empty"):
            state, error = "ok", None
        else:
            state, error = "degraded", "zero candidates without explicit empty evidence"
        result.append({
            "source_name": attempt.source_name,
            "last_started_at": _as_utc(attempt.started_at),
            "last_finished_at": _as_utc(attempt.finished_at) if attempt.finished_at else None,
            "last_success_at": _as_utc(successful.finished_at) if successful else None,
            "status": state,
            "error": error,
            "fetched_count": attempt.fetched_count,
            "accepted_count": attempt.accepted_count,
            "coverage": attempt.coverage or {},
        })
    return result


def pending_changes(session: Session, now: datetime | None = None, *,
                    config: FileConfig | None = None,
                    organizers: OrganizersRegistry | None = None) -> list[tuple[EventChange, Event]]:
    now = _as_utc(now or utcnow())
    result: list[tuple[EventChange, Event]] = []
    for change in session.exec(select(EventChange).where(EventChange.digested_at.is_(None))
                               .order_by(EventChange.observed_at)):
        event = session.get(Event, change.event_id)
        if event and notification_allowed(session, event, change, now, config=config, organizers=organizers):
            result.append((change, event))
    return result


def mark_changes_digested(session: Session, changes: Iterable[EventChange]) -> None:
    for change in changes:
        change.digested_at = utcnow()
        session.add(change)
    session.commit()
