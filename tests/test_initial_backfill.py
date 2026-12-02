from __future__ import annotations

import pytest
from eventfinder.config import SourceDefinition
from eventfinder.discovery_store import (
    INITIAL_BACKFILL_REVISION,
    backfill_progress,
    backfill_state_key,
    get_cursor,
    save_cursor,
)
from eventfinder.domain import FetchResult
from eventfinder.models import Event, SourceRun
from eventfinder.repository import normalized_key
from eventfinder.service import DiscoveryService, _search_profile
from eventfinder.sources import SourceFetchError
from sqlmodel import select


def _definition(name: str, base: str, variants: list[str]) -> SourceDefinition:
    return SourceDefinition(
        name=name,
        adapter="search",
        platform="luma",
        query=base,
        search_queries=variants,
        allowed_domains=["luma.com"],
    )


def _service(session, config, organizers, definitions) -> DiscoveryService:
    return DiscoveryService(
        lambda: session,
        config,
        type("Registry", (), {"sources": definitions})(),
        organizers,
        None,
    )


@pytest.mark.asyncio
async def test_backfill_resumes_and_uses_separate_state_from_normal_cursor(
    session, config, organizers, monkeypatch
):
    definition = _definition("luma_search", "query zero", ["query one", "query two"])
    service = _service(session, config, organizers, [definition])
    chosen: list[int] = []

    async def fetch(source, *, query_cursor=None):
        chosen.append(query_cursor)
        with session:
            service._record_backfill_query(
                session, definition,
                {"search_query": [definition.query, *definition.search_queries][query_cursor],
                 "provider_attempts": [{"status": "success"}],
                 "next_cursor": (query_cursor + 1) % 3,
                 "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
            )
            save_cursor(session, definition.name, (query_cursor + 1) % 3)
        return {"errors": 0}

    monkeypatch.setattr(service, "_run_source", fetch)
    first = await service.run_initial_backfill(max_queries=2, max_queries_per_source=2)
    assert chosen == [0, 1]
    assert first == {"queries_attempted": 2, "queries_completed": 2,
                     "queries_remaining": 1, "errors": 0}
    assert get_cursor(session, definition.name) == 2
    assert get_cursor(session, backfill_state_key(definition.name, [definition.query, *definition.search_queries], _search_profile(definition))) == 3

    # A new service instance resumes from persisted bits and doesn't repeat prior queries.
    resumed = _service(session, config, organizers, [definition])
    async def finish(source, *, query_cursor=None):
        chosen.append(query_cursor)
        with session:
            resumed._record_backfill_query(
                session, definition,
                {"search_query": [definition.query, *definition.search_queries][query_cursor],
                 "provider_attempts": [{"status": "empty"}],
                 "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
            )
        return {"errors": 0}
    monkeypatch.setattr(resumed, "_run_source", finish)
    result = await resumed.run_initial_backfill()
    assert chosen == [0, 1, 2]
    assert result["queries_completed"] == 1
    assert result["queries_remaining"] == 0


@pytest.mark.asyncio
async def test_backfill_respects_global_and_per_source_budgets(session, config, organizers, monkeypatch):
    definitions = [
        _definition("luma_alpha", "alpha 0", ["alpha 1", "alpha 2", "alpha 3"]),
        _definition("luma_beta", "beta 0", ["beta 1", "beta 2", "beta 3"]),
    ]
    service = _service(session, config, organizers, definitions)
    attempted: list[tuple[str, int]] = []

    async def success(source, *, query_cursor=None):
        attempted.append((source.name, query_cursor))
        definition = next(item for item in definitions if item.name == source.name)
        with session:
            service._record_backfill_query(
                session, definition,
                {"search_query": [definition.query, *definition.search_queries][query_cursor],
                 "provider_attempts": [{"status": "success"}],
                 "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
            )
        return {"errors": 0}

    monkeypatch.setattr(service, "_run_source", success)
    result = await service.run_initial_backfill(max_queries=3, max_queries_per_source=2)
    assert attempted == [("luma_alpha", 0), ("luma_beta", 0), ("luma_alpha", 1)]
    assert result["queries_attempted"] == 3
    assert result["queries_completed"] == 3
    assert result["queries_remaining"] == 5
    assert result["errors"] == 0


@pytest.mark.asyncio
async def test_failed_query_is_skipped_while_other_variants_make_progress(
    session, config, organizers, monkeypatch
):
    definition = _definition("luma_search", "query zero", ["query one", "query two", "query three"])
    service = _service(session, config, organizers, [definition])
    attempts: list[int] = []

    async def fetch(source, *, query_cursor=None):
        attempts.append(query_cursor)
        if query_cursor == 1:
            return {"errors": 1}
        with session:
            service._record_backfill_query(
                session,
                definition,
                {
                    "search_query": [definition.query, *definition.search_queries][query_cursor],
                    "provider_attempts": [{"status": "success"}],
                    "initial_backfill_revision": INITIAL_BACKFILL_REVISION,
                },
            )
        return {"errors": 0}

    monkeypatch.setattr(service, "_run_source", fetch)
    save_cursor(session, backfill_state_key(definition.name, [definition.query, *definition.search_queries], _search_profile(definition)), 1)
    result = await service.run_initial_backfill(max_queries=10, max_queries_per_source=3)
    assert attempts == [1, 2, 3]
    assert result == {"queries_attempted": 3, "queries_completed": 2,
                      "queries_remaining": 1, "errors": 1}


@pytest.mark.asyncio
async def test_backfill_uses_normal_cursor_to_reach_variants_after_repeated_failures(
    session, config, organizers, monkeypatch
):
    definition = _definition(
        "luma_search", "query zero", ["query one", "query two", "query three", "query four"]
    )
    attempts: list[int] = []

    async def attempt(source, *, query_cursor=None):
        attempts.append(query_cursor)
        with session:
            save_cursor(session, definition.name, (query_cursor + 1) % 5)
            if query_cursor >= 3:
                source_service._record_backfill_query(
                    session,
                    definition,
                    {"search_query": [definition.query, *definition.search_queries][query_cursor],
                     "provider_attempts": [{"status": "success"}],
                     "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
                )
        return {"errors": 0 if query_cursor >= 3 else 1}

    source_service = _service(session, config, organizers, [definition])
    monkeypatch.setattr(source_service, "_run_source", attempt)
    first = await source_service.run_initial_backfill(max_queries=12, max_queries_per_source=3)
    assert attempts == [0, 1, 2]
    assert first == {"queries_attempted": 3, "queries_completed": 0,
                     "queries_remaining": 5, "errors": 3}

    # A new instance preserves the normal rotation cursor and starts after q2.
    resumed = _service(session, config, organizers, [definition])
    monkeypatch.setattr(resumed, "_run_source", attempt)
    second = await resumed.run_initial_backfill(max_queries=12, max_queries_per_source=3)
    assert attempts == [0, 1, 2, 3, 4, 0]
    assert second == {"queries_attempted": 3, "queries_completed": 2,
                      "queries_remaining": 3, "errors": 1}
    progress = backfill_progress(
        session, definition.name, [definition.query, *definition.search_queries], _search_profile(definition)
    )
    assert progress == {"completed": 2, "total": 5, "remaining": 3}


@pytest.mark.asyncio
async def test_all_failed_variants_are_attempted_once_and_retry_next_invocation(
    session, config, organizers, monkeypatch
):
    definition = _definition("luma_search", "query zero", ["query one", "query two"])
    service = _service(session, config, organizers, [definition])
    attempts: list[int] = []

    async def unavailable(_source, *, query_cursor=None):
        attempts.append(query_cursor)
        return {"errors": 1}

    monkeypatch.setattr(service, "_run_source", unavailable)
    result = await service.run_initial_backfill(max_queries=10, max_queries_per_source=10)
    assert attempts == [0, 1, 2]
    assert result == {"queries_attempted": 3, "queries_completed": 0,
                      "queries_remaining": 3, "errors": 3}

    resumed = _service(session, config, organizers, [definition])
    async def success(source, *, query_cursor=None):
        attempts.append(query_cursor)
        resumed._record_backfill_query(
            session,
            definition,
            {"search_query": definition.query, "provider_attempts": [{"status": "empty"}],
             "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
        )
        return {"errors": 0}

    monkeypatch.setattr(resumed, "_run_source", success)
    result = await resumed.run_initial_backfill(max_queries=1)
    assert attempts == [0, 1, 2, 0]
    assert result["queries_completed"] == 1
    assert result["queries_remaining"] == 2


@pytest.mark.asyncio
async def test_normal_discovery_failure_is_skipped_by_backfill_in_same_cycle(
    session, config, organizers, monkeypatch
):
    definition = _definition("luma_search", "query zero", ["query one"])
    service = _service(session, config, organizers, [definition])

    class FailedSearch:
        async def fetch(self):
            raise SourceFetchError(
                "provider result unavailable",
                coverage={
                    "search_query": definition.query,
                    "provider_attempts": [{"status": "empty_or_unavailable"}],
                },
            )

    monkeypatch.setattr("eventfinder.service.make_source", lambda *_a, **_kw: FailedSearch())
    assert await service._run_source(definition) == {"errors": 1}
    attempted: list[int] = []

    async def success(_source, *, query_cursor=None):
        attempted.append(query_cursor)
        service._record_backfill_query(
            session,
            definition,
            {"search_query": [definition.query, *definition.search_queries][query_cursor],
             "provider_attempts": [{"status": "success"}],
             "initial_backfill_revision": INITIAL_BACKFILL_REVISION},
        )
        return {"errors": 0}

    monkeypatch.setattr(service, "_run_source", success)
    result = await service.run_initial_backfill(max_queries=10)
    assert attempted == [1]
    assert result["queries_completed"] == 1
    assert result["queries_remaining"] == 1
    retry = await service.run_initial_backfill(max_queries=1)
    assert attempted == [1, 0]
    assert retry["queries_completed"] == 1
    assert retry["queries_remaining"] == 0


@pytest.mark.asyncio
async def test_backfill_deadline_is_checked_before_starting_a_query(
    session, config, organizers, monkeypatch
):
    definition = _definition("luma_search", "query zero", ["query one"])
    service = _service(session, config, organizers, [definition])
    monkeypatch.setattr("eventfinder.service.time.monotonic", lambda: 10.0)
    async def should_not_run(*_args, **_kwargs):
        raise AssertionError("backfill started after its deadline")
    monkeypatch.setattr(service, "_run_source", should_not_run)
    result = await service.run_initial_backfill(max_seconds=0)
    assert result == {"queries_attempted": 0, "queries_completed": 0,
                      "queries_remaining": 2, "errors": 0}


@pytest.mark.asyncio
async def test_variant_fingerprint_and_order_changes_start_independent_progress(
    session, config, organizers
):
    old_key = backfill_state_key("luma_search", ["first", "second"])
    save_cursor(session, old_key, 1)
    assert backfill_progress(session, "luma_search", ["first", "second"])["completed"] == 1
    assert backfill_progress(session, "luma_search", ["second", "first"])["completed"] == 0
    assert backfill_progress(session, "luma_search", ["first", "updated"])["completed"] == 0


def test_old_successful_history_does_not_complete_upgraded_backfill(session):
    session.add(SourceRun(
        source_name="luma_search",
        coverage={"search_query": "query zero", "provider_attempts": [{"status": "success"}]},
    ))
    session.commit()
    progress = backfill_progress(session, "luma_search", ["query zero", "query one"])
    assert progress == {"completed": 0, "total": 2, "remaining": 2}


@pytest.mark.asyncio
async def test_yield_stats_use_disjoint_first_state_and_final_merged_status(
    session, candidate, config, organizers, monkeypatch
):
    service = _service(session, config, organizers, [])
    first = candidate.model_copy(deep=True)
    first.canonical_url = "https://luma.com/event-one"
    second = first.model_copy(deep=True)
    second.canonical_url = "https://luma.com/event-two"
    session.add(Event(
        canonical_url="https://luma.com/existing",
        normalized_key=normalized_key(first),
        title=first.title,
        status="needs_review",
    ))
    session.commit()

    class FixtureSource:
        async def fetch(self):
            return FetchResult(candidates=[first, second])

    monkeypatch.setattr("eventfinder.service.make_source", lambda *_a, **_kw: FixtureSource())

    async def persist(active_session, item):
        saved = active_session.exec(
            select(Event).where(Event.normalized_key == normalized_key(item))
        ).one()
        saved.status = "eligible" if item is first else "needs_review"
        active_session.add(saved)
        active_session.commit()
        return saved.status

    monkeypatch.setattr(service, "_persist_candidate", persist)
    await service._run_source(SourceDefinition(
        name="yield_test", adapter="public_page", url="https://luma.com/list"
    ))
    run = session.exec(
        select(SourceRun).where(SourceRun.source_name == "yield_test")
        .order_by(SourceRun.id.desc())
    ).first()
    assert run.coverage["new_records"] == 0
    assert run.coverage["known_records"] == 1
    assert run.coverage["new_eligible"] == 0
    assert run.coverage["became_eligible"] == 0
