from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from alembic import command
from alembic.config import Config
from eventfinder.config import PROJECT_ROOT
from eventfinder.db import create_test_db_and_tables, make_engine
from eventfinder.discovery_store import (
    MAX_DISCOVERED_CALENDARS,
    get_cursor,
    list_calendars,
    mark_calendar_attempt,
    save_cursor,
    upsert_calendar,
)
from sqlalchemy import create_engine, text
from sqlmodel import Session

NOW = datetime(2026, 11, 9, 12, tzinfo=UTC)


def test_cursor_is_durable_and_updates_existing_state(tmp_path):
    engine = make_engine(f"sqlite:///{tmp_path / 'cursor.sqlite3'}")
    create_test_db_and_tables(engine)

    with Session(engine) as session:
        assert get_cursor(session, "luma_city") == 0
        save_cursor(session, "luma_city", 7)
    with Session(engine) as session:
        assert get_cursor(session, "luma_city") == 7
        save_cursor(session, "luma_city", 0)
    with Session(engine) as session:
        assert get_cursor(session, "luma_city") == 0


@pytest.mark.parametrize("cursor", [-1, True])
def test_cursor_rejects_invalid_values(session, cursor):
    with pytest.raises(ValueError, match="non-negative"):
        save_cursor(session, "luma_city", cursor)


def test_calendar_upsert_keeps_first_provenance_and_refreshes_last_seen(session):
    first = upsert_calendar(
        session,
        url="https://luma.com/buildersai/",
        event_url="https://luma.com/eventone",
        parent_source="luma_bengaluru",
        observed_at=NOW,
    )
    second = upsert_calendar(
        session,
        url="https://luma.com/buildersai",
        event_url="https://luma.com/eventtwo",
        parent_source="luma_search",
        observed_at=NOW + timedelta(hours=1),
    )

    assert second.url == "https://luma.com/buildersai"
    assert first.source_name == second.source_name
    assert second.source_name.startswith("auto_luma_")
    assert len(second.source_name.removeprefix("auto_luma_")) == 12
    assert second.discovered_from == "https://luma.com/eventone"
    assert second.parent_source == "luma_bengaluru"
    assert second.discovered_at == NOW
    assert second.last_seen_at == NOW + timedelta(hours=1)
    assert len(session.exec(text("SELECT url FROM discovered_calendars")).all()) == 1


def test_calendar_list_gives_never_attempted_pages_a_turn_and_skips_disabled(session):
    older = upsert_calendar(
        session,
        url="https://luma.com/alphaai",
        event_url="https://luma.com/eventalpha",
        parent_source="luma_bengaluru",
        observed_at=NOW,
    )
    newer = upsert_calendar(
        session,
        url="https://luma.com/betaai",
        event_url="https://luma.com/eventbeta",
        parent_source="luma_search",
        observed_at=NOW + timedelta(minutes=1),
    )
    mark_calendar_attempt(session, older.url, NOW + timedelta(minutes=2))

    rows = list_calendars(session)
    assert [row.url for row in rows] == [newer.url, older.url]

    newer.enabled = False
    session.add(newer)
    session.commit()
    assert [row.url for row in list_calendars(session, limit=1)] == [older.url]
    assert list_calendars(session, limit=100) == [older]


@pytest.mark.parametrize(
    "url",
    [
        "http://luma.com/somecalendar",
        "https://example.com/somecalendar",
        "https://user@luma.com/somecalendar",
        "https://luma.com/somecalendar?token=private",
        "https://luma.com/somecalendar#fragment",
        "https://luma.com/discover",
        "https://luma.com/calendar/private",
    ],
)
def test_calendar_urls_are_narrow_public_canonical_links(session, url):
    with pytest.raises(ValueError, match="canonical public"):
        upsert_calendar(
            session,
            url=url,
            event_url="https://luma.com/eventone",
            parent_source="luma_search",
            observed_at=NOW,
        )


def test_calendar_event_provenance_must_stay_on_luma(session):
    with pytest.raises(ValueError, match="public luma.com"):
        upsert_calendar(
            session,
            url="https://luma.com/somecalendar",
            event_url="https://events.example.com/eventone",
            parent_source="luma_search",
            observed_at=NOW,
        )


def test_discovered_calendar_cap_prevents_unbounded_growth(session):
    for index in range(MAX_DISCOVERED_CALENDARS):
        upsert_calendar(
            session,
            url=f"https://luma.com/community{index:02d}",
            event_url=f"https://luma.com/event{index:02d}",
            parent_source="luma_search",
            observed_at=NOW + timedelta(seconds=index),
        )

    assert len(list_calendars(session)) == MAX_DISCOVERED_CALENDARS
    with pytest.raises(ValueError, match="limit reached"):
        upsert_calendar(
            session,
            url="https://luma.com/extracommunity",
            event_url="https://luma.com/eventextra",
            parent_source="luma_search",
            observed_at=NOW,
        )


def _alembic_config(path):
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.attributes["eventfinder_database_url"] = f"sqlite:///{path}"
    return config


def test_legacy_database_upgrade_preserves_runs_and_digest_rows(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    config = _alembic_config(path)
    command.upgrade(config, "0002_digest_delivery_change_ids")
    engine = create_engine(f"sqlite:///{path}")
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO source_runs
                    (id, source_name, started_at, fetched_count, accepted_count, rejected_count)
                VALUES (1, 'legacy_source', '2026-11-09 10:00:00', 4, 2, 2)
            """)
        )
        connection.execute(
            text("""
                INSERT INTO digest_runs
                    (id, digest_date, started_at, status, event_change_ids)
                VALUES (1, '2026-11-09', '2026-11-09 03:00:00', 'sent', '[1]')
            """)
        )
        connection.execute(
            text("""
                INSERT INTO digest_deliveries
                    (id, digest_run_id, chunk_index, body, event_change_ids, attempt_count)
                VALUES (1, 1, 0, 'saved digest', '[1]', 1)
            """)
        )

    command.upgrade(config, "head")
    with engine.connect() as connection:
        assert connection.execute(
            text("SELECT fetched_count, accepted_count, coverage FROM source_runs WHERE id=1")
        ).one() == (4, 2, "{}")
        assert connection.execute(
            text("SELECT digest_date, status FROM digest_runs WHERE id=1")
        ).one() == ("2026-11-09", "sent")
        assert connection.execute(
            text("SELECT body, event_change_ids FROM digest_deliveries WHERE id=1")
        ).one() == ("saved digest", "[1]")
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one() == (
            "0003_discovery_coverage"
        )


def test_fresh_database_includes_discovery_tables(tmp_path):
    path = tmp_path / "fresh.sqlite3"
    command.upgrade(_alembic_config(path), "head")
    engine = create_engine(f"sqlite:///{path}")
    with engine.connect() as connection:
        tables = {
            row[0]
            for row in connection.execute(
                text("SELECT name FROM sqlite_master WHERE type='table'")
            )
        }
        run_columns = {row[1] for row in connection.execute(text("PRAGMA table_info(source_runs)"))}
    assert {"source_discovery_state", "discovered_calendars"}.issubset(tables)
    assert "coverage" in run_columns
