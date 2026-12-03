"""Explicit eligibility policy and deterministic event ranking."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse

from eventfinder.ai import AIClassifier, AIUnavailable
from eventfinder.config import FileConfig, OrganizersRegistry
from eventfinder.domain import (
    EventCandidate,
    EventFormat,
    EventType,
    RegistrationState,
    candidate_admission_status,
    event_facts_match,
    observation_facts,
)
from eventfinder.location import (
    LEGACY_LOCATION_REJECTION,
    UNVERIFIED_LOCATION,
    ambiguous_physical_location,
    local_region_decision,
)

EXCLUDED_TERMS = (
    "product management",
    "product meetup",
    "founder",
    "startup pitch",
    "pitch night",
    "sales",
    "career fair",
    "job fair",
)
# These labels often describe an attendee's role or a speaker's background,
# rather than the event's subject. Apply them to event titles, not every line
# of event-page prose; explicit founder networking formats remain excluded.
PURPOSE_SENSITIVE_EXCLUSIONS = {"product management", "product meetup", "founder", "sales"}
AUDIENCE_RESTRICTION = (
    r"\b(?:students?|employees?|members?|invite(?:d|s)?)[ -]only\b|"
    r"\bprivate event\b|"
    r"\b(?:limited|restricted|exclusive) to (?:current )?(?:students?|employees?|members?)\b|"
    r"\bonly (?:open |available )?to (?:current )?(?:students?|employees?|members?)\b|"
    r"\b(?:current )?(?:students?|employees?|members?) only\b"
)
POSSIBLE_AUDIENCE_RESTRICTION = (
    r"\b(?:priorit(?:y|ized)|preference|reserved (?:seats|spots))\b"
    r".{0,45}\b(?:students?|employees?|members?)\b"
)
APPROVAL_TERMS = ("approval required", "application review", "subject to approval", "apply to attend")


# Online supply is broad. Require an engineering subject and actual work or
# a specific agenda; generic topic and event-type labels are too cheap.
ONLINE_SUBJECT = re.compile(
    r"\b(?:AI agents?|LLMs?|machine learning|neural networks?|inference|APIs?|"
    r"distributed systems?|databases?|storage|networking|Kubernetes|Crossplane|containers?|"
    r"Linux|Rust|Go modules?|Python|JavaScript|TypeScript|Java|SQL|WebAssembly|"
    r"OpenTelemetry|observability|cryptography|security polic(?:y|ies)|GitOps|ScyllaDB|"
    r"CI/CD|[\w-]+ protocols?|[\w-]+ internals?)\b", re.I
)
ONLINE_ACTION = re.compile(
    r"\b(?:implement(?:ing)?|build(?:ing)?|debug(?:ging)?|troubleshoot(?:ing)?|"
    r"instrument(?:ing)?|deploy(?:ing)?|configur(?:e|ing)|investigat(?:e|ing)|"
    r"profil(?:e|ing)|optimi[sz](?:e|ing)|query(?:ing)?|design(?:ing)?|"
    r"model(?:ing)?|walk(?:s|ing)?[ -]?through)\s+"
    r"(?!(?:[\w-]+\s+){0,2}(?:skills?|confidence|knowledge|experience|understanding)\b)"
    r"(?:(?:an?|the|your)\s+)?(?!(?:an?|the|your|solutions?|and|or|with)\b)[\w-]+", re.I
)
ONLINE_ASPECT = re.compile(
    r"\b(?:internals?|architecture|failure modes?|source code|live coding|data modeling)\b", re.I
)
RECORDING_ONLY = (
    r"\b(?:on[ -]demand|recording(?:s)? only|recorded (?:workshop|webinar|talk|session)|replay only|self[ -]paced|"
    r"pre[ -]recorded|watch anytime|watch (?:the )?(?:replay|recording))\b"
)
ONLINE_PROMOTION = (
    r"\b(?:(?:sales|executive|product) (?:briefing|pitch|showcase)|"
    r"AI transformation|product (?:roadmap|launch|overview)|why (?:choose|buy))\b"
)
RESIDENCY_SCOPE = re.compile(
    r"\b(?:(?:only (?:open |available )?to|(?:open|limited|restricted|exclusive|available) to|only for) "
    r"(?:(?:legal|current) )?(?:(?:residents?|citizens?) (?:of|in)|"
    r"(?:people|attendees|participants) (?:based|located|residing) in)\s+(?P<place>[^.!?;\n]+)|"
    r"(?:^|\b(?:you|attendees|participants|registrants|applicants) )"
    r"(?:must|are required to) (?:reside|live|be based|be located) in\s+(?P<required>[^.!?;\n]+)|"
    r"(?P<prefix>[\w .,&/’-]{2,65}?)\s+(?:residents?|citizens?)\s+only\b)", re.I,
)
INDIA_ACCESS = re.compile(
    r"\b(?:India|Indian|global(?:ly)?|worldwide|everywhere|APAC|Asia(?:[ -]Pacific)?)\b", re.I
)


@dataclass(frozen=True)
class OrganizerMatch:
    name: str | None
    trust: str
    online_allowed: bool
    explicit_identity: bool


@dataclass(frozen=True)
class Assessment:
    status: str  # eligible, needs_review, rejected
    reason: str
    score: int
    approval_required: bool
    organizer_trust: str
    ai_provenance: dict[str, str] | None = None


def match_organizer(candidate: EventCandidate, registry: OrganizersRegistry) -> OrganizerMatch:
    organizer_text = (candidate.organizer or "").casefold()
    hostname = (urlparse(candidate.canonical_url).hostname or "").casefold()
    alias_match: OrganizerMatch | None = None
    profile_match: OrganizerMatch | None = None
    for organizer in registry.organizers:
        aliases = [organizer.name, *organizer.aliases]
        matches_alias = any(
            organizer_text.strip() == alias.casefold() if candidate.format == EventFormat.ONLINE else
            re.search(rf"(?<!\w){re.escape(alias.casefold())}(?!\w)", organizer_text)
            for alias in aliases
        )
        # A configured source profile provides provenance, but an online event
        # still needs an organizer identity from its own public facts. A generic
        # listing source is not evidence that every event it hosts is trusted.
        matches_profile = candidate.source_name in organizer.source_profiles
        # An explicit organizer label is more specific than a shared vendor
        # domain (for example, Google developer properties host multiple
        # official programs).
        owned_domain_match = any(
            hostname == domain.casefold() or hostname.endswith(f".{domain.casefold()}")
            for domain in organizer.domains
        )
        if matches_alias and (owned_domain_match or matches_profile):
            return OrganizerMatch(organizer.name, organizer.trust, organizer.online_allowed, True)
        if matches_alias and alias_match is None:
            # A name may be useful display provenance, but on a multi-tenant
            # page it cannot carry the organizer's configured trust or merge
            # authority until a source profile and alias, or an owned domain,
            # verifies that identity.
            alias_match = OrganizerMatch(
                organizer.name,
                "low",
                False,
                False,
            )
        if matches_profile and profile_match is None:
            profile_match = OrganizerMatch(
                organizer.name,
                "low",
                False,
                False,
            )
    for organizer in registry.organizers:
        owned_domain_match = any(
            hostname == domain.casefold() or hostname.endswith(f".{domain.casefold()}")
            for domain in organizer.domains
        )
        if owned_domain_match and candidate.format != EventFormat.ONLINE:
            return OrganizerMatch(organizer.name, organizer.trust, organizer.online_allowed, True)
    return alias_match or profile_match or OrganizerMatch(None, "low", False, False)


def _topic_match(candidate: EventCandidate, config: FileConfig) -> bool:
    haystack = " ".join(
        filter(None, [candidate.title, candidate.description or "", *candidate.topics])
    ).lower()
    return any(
        re.search(rf"(?<!\w){re.escape(term.casefold())}(?!\w)", haystack)
        for term in config.topics.get("include", [])
    )


def _excluded(candidate: EventCandidate, config: FileConfig) -> bool:
    title = candidate.title.casefold()
    description = (candidate.description or "").casefold()
    text = " ".join(filter(None, [title, description]))
    terms = set(EXCLUDED_TERMS) | {term.lower() for term in config.topics.get("exclude", [])}
    # Networking at a technical talk is fine; its purpose must be social-only.
    terms -= {"networking mixer", "networking event"}
    strict_terms = terms - PURPOSE_SENSITIVE_EXCLUSIONS
    if any(re.search(rf"(?<!\w){re.escape(term)}(?!\w)", text) for term in strict_terms):
        return True
    # Preserve clear event-purpose statements in descriptions. A role mention
    # by itself is ambiguous, but these constructions name the event format.
    business_event_purpose = (
        r"\b(?:sales|product management)\s+(?:workshop|training|course|conference|"
        r"seminar|meetup|bootcamp|networking event)\b|"
        r"\bproduct\s+meetup\b"
    )
    if _has_affirmative_event_purpose(description, business_event_purpose):
        return True
    founder_event_purpose = (
        r"\b(?:co[- ]?)?founders?\s+(?:networking|network|social)\s+"
        r"(?:meetup|meet-up|event|mixer|roundtable|night|evening)\b|"
        r"\b(?:founder|founders)\s+(?:meetup|meet-up|networking event|mixer|roundtable)\b"
    )
    if _has_affirmative_event_purpose(description, founder_event_purpose):
        return True
    # "Founder", "sales", and "product management" are broad enough to
    # appear in a technical event's speaker bio or intended audience. Keep
    # rejecting events whose title identifies one of those as the subject.
    role_terms = terms & PURPOSE_SENSITIVE_EXCLUSIONS
    for term in role_terms:
        pattern = _purpose_term_pattern(term)
        if not re.search(pattern, title):
            continue
        if term == "founder" and _technical_founder_audience_title(title):
            continue
        return True
    # The subject of the event matters; an incidental speaker credential does
    # not turn a substantive engineering talk into a certification promotion.
    if re.search(r"\b(?:certifications?|certification exams?|exam prep|exam preparation|"
                 r"credential(?:s)? (?:training|promotion))\b", title):
        return True
    if re.search(r"\b(?:prepare for|pass|earn|obtain) (?:an? |your |the )?"
                 r"(?:[\w-]+\s+){0,5}(?:certification|certification exam|credential)\b", text):
        return True
    social = re.search(r"\b(?:mixer|social gathering|networking social|networking event|social event)\b", text)
    facts = observation_facts(candidate.evidence.facts)
    social_schema = any("SocialEvent" in str(fact.get("event", {}).get("@type", ""))
                        for fact in facts if isinstance(fact.get("event"), dict))
    substantive = re.search(
        r"\b(?:(?:technical|engineering|developer|ai|systems|cloud) (?:talks?|workshops?|tutorials?)|"
        r"hands-on (?:workshop|lab)|live coding|code (?:demo|walkthrough))\b", text
    )
    return bool((social or social_schema) and not substantive)


def _has_affirmative_event_purpose(text: str, pattern: str) -> bool:
    """Match explicit agenda clauses, not negations or speaker work history."""

    clauses = re.split(r"(?<=[.!?])\s+|[;\n]", text)
    for clause in clauses:
        speaker_history = re.match(
            r"\s*(?:our|the|a|featured|guest|keynote)?\s*speaker\b"
            r".{0,60}\b(?:previously|formerly|used to|before)\b",
            clause,
        )
        if speaker_history:
            continue
        for match in re.finditer(pattern, clause):
            prefix = clause[:match.start()]
            if re.search(r"\b(?:not|never|isn't|wasn't|is\s+not|was\s+not)\b[^.!?]{0,40}$", prefix):
                continue
            return True
    return False


def _purpose_term_pattern(term: str) -> str:
    if term == "founder":
        return r"(?<!\w)(?:co[- ]?)?founders?(?!\w)"
    return rf"(?<!\w){re.escape(term)}(?!\w)"


def _technical_founder_audience_title(title: str) -> bool:
    """Allow technical build events aimed at founders, not founder socials."""

    technical_build = re.search(r"\b(?:hackathons?|buildathons?|code jams?)\b", title)
    founder_audience = re.search(
        r"\b(?:for|by)\s+(?:startup\s+)?(?:co[- ]?)?founders?\b|"
        r"\b(?:startup\s+)?(?:co[- ]?)?founders?\s+(?:and|who|building|shipping)\b",
        title,
    )
    social_format = re.search(
        r"\b(?:networking|mixer|social|breakfast|roundtable|fireside|pitch)\b",
        title,
    )
    return bool(technical_build and founder_audience and not social_format)


def _audience_violation(candidate: EventCandidate) -> tuple[str, str] | None:
    fields = (candidate.title, candidate.eligibility_text, candidate.description)
    clauses = [
        clause for field in fields if field
        for clause in re.split(r"[.!?;\n]|\b(?:but|however|yet)\b", field.casefold())
    ]

    def assert_restriction(pattern: str) -> bool:
        return any(
            not re.search(r"\b(?:not|never|isn't|aren't)\s+(?:(?:a|an|strictly)\s+)?$", clause[:match.start()])
            for clause in clauses for match in re.finditer(pattern, clause)
        )

    if assert_restriction(AUDIENCE_RESTRICTION):
        return "rejected", "Explicitly incompatible eligibility"
    if assert_restriction(POSSIBLE_AUDIENCE_RESTRICTION):
        return "needs_review", "Unclear audience restrictions"
    return None


def _online_violation(candidate: EventCandidate) -> tuple[str, str] | None:
    title = candidate.title
    description = candidate.description or ""
    if (re.search(RECORDING_ONLY, title, re.I)
            or _has_affirmative_event_purpose(description.casefold(),
                r"\b(?:this (?:event|session|webinar) is (?:an? )?(?:on[ -]demand|pre[ -]recorded|"
                r"recording|replay)|no live (?:session|event)|available (?:only )?on[ -]demand)\b")):
        return "rejected", "Recording or self-paced material"
    if re.search(ONLINE_PROMOTION, title, re.I) or _has_affirmative_event_purpose(
        description.casefold(), ONLINE_PROMOTION
    ):
        return "rejected", "Promotional online event"
    restrictions = "\n".join(filter(None, (title, candidate.eligibility_text, description)))
    for clause in re.split(r"(?<=[.!?])\s+|[;\n]", restrictions):
        clause = clause.strip()
        # A residency rule attached to a prize doesn't restrict attendance.
        if re.search(r"\b(?:giveaway|prizes?|swag|sweepstakes|raffle)\b", clause, re.I) and not re.search(
            r"\b(?:to attend|attendance|to register|registration)\b", clause, re.I
        ):
            continue
        if re.search(
            r"\b(?:not (?:available|open) (?:in|to) India|excluding India|"
            r"(?:residency|residents?) outside (?:of )?India)\b", clause, re.I
        ):
            return "rejected", "Online attendance excludes India"
        for restriction in RESIDENCY_SCOPE.finditer(clause):
            scope = restriction.group("place") or restriction.group("required") or restriction.group("prefix")
            if not INDIA_ACCESS.search(scope) and not re.search(r"\bnot\b", scope, re.I):
                return "rejected", "Online attendance excludes India"
    facts = [observation for observation in observation_facts(candidate.evidence.facts)
             if event_facts_match(candidate, observation)]
    if any(observation.get("ambiguous_online_occurrences") is True for observation in facts):
        return "needs_review", "Multiple online occurrences share one event link"
    if not candidate.starts_at or not any(
        fact.get("online_start") == candidate.starts_at.isoformat() for fact in facts
    ):
        return "needs_review", "Online attendance and start time are not verified"
    clauses = [title, *re.split(r"(?<=[.!?])\s+|[;\n]", description)]
    if not any(ONLINE_SUBJECT.search(clause) and (
        ONLINE_ACTION.search(clause) or ONLINE_ASPECT.search(clause)
    ) for clause in clauses):
        return "needs_review", "Online agenda lacks a concrete engineering subject or activity"
    return None


def _ineligible(candidate: EventCandidate) -> bool:
    return _audience_violation(candidate) is not None


def trusted_online(organizer: OrganizerMatch) -> bool:
    return organizer.online_allowed and organizer.explicit_identity


def _recently_opened(candidate: EventCandidate, now: datetime, days: int) -> bool:
    opened = candidate.registration_opened_at or candidate.first_observed_open_at
    return opened is not None and now - timedelta(days=days) <= opened <= now


def _approval_required(candidate: EventCandidate) -> bool:
    text = " ".join(filter(None, [candidate.eligibility_text, candidate.description])).lower()
    return any(term in text for term in APPROVAL_TERMS)


def _within_window(candidate: EventCandidate, config: FileConfig, now: datetime) -> bool:
    if not candidate.starts_at:
        return False
    starts_at = candidate.starts_at.astimezone(UTC)
    visibility_end = (candidate.ends_at or candidate.starts_at).astimezone(UTC)
    # A months-long series range is not evidence of a current occurrence.
    # Short ongoing conferences/workshops still retain their real end time.
    if starts_at < now and visibility_end - starts_at > timedelta(days=14):
        return False
    if visibility_end < now - timedelta(days=1):
        return False
    if starts_at <= now + timedelta(days=config.policy.near_future_days):
        return True
    recently_opened = _recently_opened(candidate, now, config.policy.registration_opened_days)
    return bool(
        recently_opened
        and starts_at <= now + timedelta(days=config.policy.newly_opened_extended_days)
    )


def _score(candidate: EventCandidate, trust: str, now: datetime, topic_match: bool, opened_days: int) -> int:
    score = 0
    if topic_match:
        score += 3
    if candidate.event_type != EventType.UNKNOWN:
        score += 2
    if trust == "high":
        score += 2
    elif trust == "medium":
        score += 1
    if candidate.format == EventFormat.ONLINE:
        score += 1
    else:
        # Physical candidates reach ranking only after passing the itinerary.
        score += 2
    if candidate.registration_state == RegistrationState.OPEN:
        score += 2
    elif candidate.registration_state == RegistrationState.WAITLIST:
        score += 1
    if candidate.speakers:
        score += 1
    if candidate.registration_deadline and now <= candidate.registration_deadline <= now + timedelta(days=7):
        score += 2
    if _recently_opened(candidate, now, opened_days):
        score += 1
    return score


def local_recovery_score(candidate: EventCandidate, config: FileConfig, now: datetime,
                         trust: str, *, classified: bool) -> int | None:
    """Rank a location-held row after its saved facts pass notification policy."""
    if (candidate.event_type == EventType.UNKNOWN
            or not (classified or _topic_match(candidate, config))):
        return None
    score = _score(candidate, trust, now, True, config.policy.registration_opened_days)
    return score if score >= config.ranking.minimum_score else None


async def assess_candidate(
    candidate: EventCandidate,
    config: FileConfig,
    organizers: OrganizersRegistry,
    classifier: AIClassifier | None = None,
    now: datetime | None = None,
) -> Assessment:
    """Assess an event without ever letting AI create factual fields."""

    now = now or datetime.now(UTC)
    organizer = match_organizer(candidate, organizers)
    violation = notification_policy_violation(candidate, config, now, check_time=False)
    if (not violation or violation[0] != "rejected") and candidate.format == EventFormat.ONLINE and not trusted_online(organizer):
        return Assessment("rejected", LEGACY_LOCATION_REJECTION, 0, False, organizer.trust)
    if violation:
        return Assessment(*violation, 0, _approval_required(candidate), organizer.trust)
    if candidate.registration_state in {
        RegistrationState.CANCELLED,
        RegistrationState.POSTPONED,
        RegistrationState.SOLD_OUT,
        RegistrationState.CLOSED,
    }:
        return Assessment("rejected", f"Registration is {candidate.registration_state.value}", 0, False, organizer.trust)
    if candidate.registration_deadline and candidate.registration_deadline < now:
        return Assessment("needs_review", "Registration deadline has passed", 0, False, organizer.trust)
    if not _within_window(candidate, config, now):
        return Assessment("needs_review", "Missing or out-of-window start time", 0, False, organizer.trust)
    if candidate.format != EventFormat.ONLINE:
        _, reason = local_region_decision(
            config.policy, candidate.city, candidate.venue, candidate.starts_at, candidate.ends_at, country=candidate.country
        )
        if any(ambiguous_physical_location(fact) for fact in observation_facts(candidate.evidence.facts)):
            reason = UNVERIFIED_LOCATION
        if reason:
            return Assessment("rejected", reason, 0, _approval_required(candidate), organizer.trust)

    topic_match = candidate.format == EventFormat.ONLINE or _topic_match(candidate, config)
    ambiguous = not topic_match or candidate.event_type == EventType.UNKNOWN
    ai_provenance: dict[str, str] | None = None
    if ambiguous:
        if classifier is None:
            return Assessment(
                "needs_review",
                "Ambiguous technical fit",
                0,
                _approval_required(candidate),
                organizer.trust,
            )
        try:
            classification = await classifier.classify(candidate)
        except AIUnavailable:
            return Assessment(
                "needs_review",
                "Ambiguous candidate; AI classification unavailable",
                0,
                _approval_required(candidate),
                organizer.trust,
            )
        if not classification.is_technical or not classification.compatible_eligibility:
            return Assessment("rejected", "AI classification rejected ambiguous candidate", 0, False, organizer.trust)
        if candidate.event_type == EventType.UNKNOWN:
            candidate.event_type = classification.event_type
        source_text = f"{candidate.title} {candidate.description or ''}".casefold()
        supported = {term.casefold(): term for term in config.topics.get("include", [])}
        grounded = {term.casefold(): term for term in candidate.topics}
        for term in classification.topics:
            key = term.strip().casefold()
            if key and re.search(rf"(?<!\w){re.escape(key)}(?!\w)", source_text):
                grounded.setdefault(key, supported.get(key, term.strip()))
        candidate.topics = sorted(grounded.values())
        topic_match = True
        ai_provenance = {
            key: value
            for key, value in {
                "provider": classification.provider,
                "model": classification.model,
            }.items()
            if value
        }

    score = _score(candidate, organizer.trust, now, topic_match, config.policy.registration_opened_days)
    if score < config.ranking.minimum_score:
        return Assessment("needs_review", "Below deterministic ranking threshold", score, _approval_required(candidate), organizer.trust, ai_provenance=ai_provenance)
    return Assessment("eligible", "Technical event matching location and time policy", score, _approval_required(candidate), organizer.trust, ai_provenance=ai_provenance)


def notification_policy_violation(
    candidate: EventCandidate, config: FileConfig, now: datetime, *, check_time: bool = True
) -> tuple[str, str] | None:
    """Non-AI notification gates shared with persisted-row/retry validation."""

    admission = candidate_admission_status(candidate)
    if admission == "paid":
        return "rejected", "Explicitly paid admission"
    if _excluded(candidate, config):
        return "rejected", "Excluded event category"
    if audience := _audience_violation(candidate):
        return audience
    online = _online_violation(candidate) if candidate.format == EventFormat.ONLINE else None
    if online and online[0] == "rejected":
        return online
    if admission != "free":
        return "needs_review", "Free admission is not verified"
    if online:
        return online
    if check_time and not _within_window(candidate, config, now):
        return "needs_review", "Missing or out-of-window start time"
    if check_time and candidate.registration_deadline and candidate.registration_deadline < now:
        return "needs_review", "Registration deadline has passed"
    return None
