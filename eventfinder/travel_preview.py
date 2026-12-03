"""Preview itinerary revalidation against a consistent temporary SQLite copy."""

from __future__ import annotations

import argparse
import sqlite3
from collections import defaultdict
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlmodel import Session, select

from eventfinder.config import get_settings, load_file_config
from eventfinder.db import make_engine
from eventfinder.location import IST, local_region_decision
from eventfinder.models import Event
from eventfinder.repository import revalidate_notification_policy


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path, help="Path to the SQLite database to copy")
    parser.add_argument("--itinerary", type=Path, required=True, help="Proposed travel YAML file")
    args = parser.parse_args()
    config = load_file_config(get_settings().config_dir, itinerary=args.itinerary)
    now = datetime.now(UTC)
    with TemporaryDirectory(prefix="eventfinder-travel-") as directory:
        copy = Path(directory) / "preview.sqlite3"
        with (closing(sqlite3.connect(args.database.resolve().as_uri() + "?mode=ro", uri=True)) as source,
              closing(sqlite3.connect(copy)) as snapshot):
            source.backup(snapshot)
        engine = make_engine(f"sqlite:///{copy}")
        try:
            with Session(engine) as session:
                print("Saved policy revalidation:", revalidate_notification_policy(session, config, now))
                days = {
                    date.fromordinal(ordinal)
                    for window in config.policy.travel_windows
                    for ordinal in (window.start_date.toordinal() - 1, window.start_date.toordinal(),
                                    window.end_date.toordinal(), window.end_date.toordinal() + 1)
                    if 1 <= ordinal <= date.max.toordinal()
                }
                groups = defaultdict(list)
                for event in session.exec(select(Event).where(Event.format != "online", Event.starts_at.is_not(None))
                                          .order_by(Event.starts_at, Event.id)):
                    day = event.starts_at.replace(tzinfo=UTC).astimezone(IST).date()
                    if day in days:
                        region, reason = local_region_decision(
                            config.policy, event.city, event.venue, event.starts_at, event.ends_at, country=event.country
                        )
                        groups[day, region or "unverified", "held" if reason else "passes"].append(event.title)
                for day in sorted(days):
                    buckets = [(region, verdict, titles) for (start, region, verdict), titles in groups.items()
                               if start == day]
                    if not buckets:
                        print(f"{day}: no saved local events")
                    for region, verdict, titles in buckets:
                        print(f"{day}: {region} {verdict} location ({len(titles)}): {', '.join(titles[:2])}")
        finally:
            engine.dispose()


if __name__ == "__main__":
    main()
