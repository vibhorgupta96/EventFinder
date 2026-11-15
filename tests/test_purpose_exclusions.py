from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from eventfinder.domain import EventFormat, EventType, RegistrationState
from eventfinder.policy import _excluded, assess_candidate


def _technical_event(candidate, *, title: str, description: str):
    return candidate.model_copy(
        update={
            "title": title,
            "description": description,
            "city": "Bengaluru",
            "venue": None,
            "format": EventFormat.IN_PERSON,
            "event_type": EventType.HACKATHON,
            "starts_at": datetime.now(UTC) + timedelta(days=14),
            "registration_state": RegistrationState.OPEN,
            "price_text": "Free admission",
            "topics": ["AI", "hackathon"],
        }
    )


@pytest.mark.asyncio
async def test_incidental_startup_founder_audience_does_not_exclude_ai_hackathon(
    candidate, config, organizers
):
    agora = _technical_event(
        candidate,
        title="Build with Agora: Voice AI Hackathon",
        description=(
            "For Indie Hacker, Startup Founder or Product Builder. "
            "Developers can build Voice AI and AI agents."
        ),
    )

    assert not _excluded(agora, config)
    assessment = await assess_candidate(agora, config, organizers)
    assert assessment.status == "eligible"


def test_speaker_biography_does_not_turn_engineering_workshop_into_founder_event(
    candidate, config
):
    workshop = _technical_event(
        candidate,
        title="Practical AI Engineering Workshop",
        description=(
            "Build a working retrieval system. The speaker previously cofounded "
            "two startups and led their sales teams."
        ),
    )

    assert not _excluded(workshop, config)


def test_speaker_work_history_does_not_exclude_ai_engineering_workshop(candidate, config):
    workshop = _technical_event(
        candidate,
        title="Practical AI Engineering Workshop",
        description=(
            "Build and evaluate a retrieval system. Our speaker previously delivered "
            "sales training at Acme before becoming a developer."
        ),
    )

    assert not _excluded(workshop, config)


def test_negated_sales_workshop_phrase_does_not_exclude_voice_ai_event(candidate, config):
    event = _technical_event(
        candidate,
        title="Voice AI Workshop",
        description=(
            "This is not a sales workshop. Build and deploy a voice AI agent with Python."
        ),
    )

    assert not _excluded(event, config)


@pytest.mark.parametrize(
    ("title", "description"),
    [
        (
            "AI Builders Evening",
            "This is a sales workshop for account executives.",
        ),
        (
            "Foundry Night",
            "A founder networking meetup, with an AI workshop demo.",
        ),
        (
            "AI Community Night",
            "This is a product meetup for product managers, with an AI workshop demo.",
        ),
        (
            "Product Team Day",
            "Join our product management training for new managers.",
        ),
        (
            "AI Builders Evening",
            "This is a sales workshop for account executives.",
        ),
        (
            "Foundry Night",
            "A founder networking meetup, with an AI workshop demo.",
        ),
    ],
)
def test_clear_role_focused_description_purpose_stays_excluded(
    candidate, config, title, description
):
    event = _technical_event(candidate, title=title, description=description)

    assert _excluded(event, config)


def test_founder_speaker_bio_does_not_exclude_an_ai_workshop(candidate, config):
    workshop = _technical_event(
        candidate,
        title="AI Engineering Workshop",
        description=(
            "The event covers prompt evaluation and deployment. "
            "Our featured speaker is a startup founder who leads engineering teams."
        ),
    )

    assert not _excluded(workshop, config)


@pytest.mark.parametrize(
    "title",
    [
        "AI Founders Networking Meetup",
        "Startup Founders Roundtable",
        "AI Sales Workshop",
        "Product Management Conference",
        "Founders Product Meetup",
    ],
)
def test_events_about_excluded_business_topics_stay_excluded(candidate, config, title):
    event = _technical_event(candidate, title=title, description="Meet Bengaluru builders.")

    assert _excluded(event, config)


@pytest.mark.asyncio
async def test_technical_build_event_for_founders_remains_eligible(candidate, config, organizers):
    event = _technical_event(
        candidate,
        title="AI Hackathon for Startup Founders",
        description="Form a team and build a working AI application.",
    )

    assessment = await assess_candidate(event, config, organizers)
    assert assessment.status == "eligible"


@pytest.mark.asyncio
async def test_narrower_exclusions_do_not_weaken_price_or_sold_out_checks(
    candidate, config, organizers
):
    unknown_price = _technical_event(
        candidate,
        title="Voice AI Hackathon for Founders",
        description="Build a working voice assistant.",
    ).model_copy(update={"price_text": None})
    sold_out = _technical_event(
        candidate,
        title="Voice AI Hackathon for Founders",
        description="Build a working voice assistant.",
    ).model_copy(update={"registration_state": RegistrationState.SOLD_OUT})

    assert (await assess_candidate(unknown_price, config, organizers)).reason == (
        "Free admission is not verified"
    )
    assert (await assess_candidate(sold_out, config, organizers)).status == "rejected"


def test_unrelated_configured_exclusions_still_apply(candidate, config):
    event = _technical_event(
        candidate,
        title="Voice AI Hackathon",
        description="A sponsor demo is part of the schedule.",
    )
    topics = {**config.topics, "exclude": [*config.topics["exclude"], "sponsor demo"]}
    config_with_custom_exclusion = config.model_copy(update={"topics": topics})

    assert _excluded(event, config_with_custom_exclusion)
