"""Resolve attendance geography and apply the itinerary in India local time."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from eventfinder.config import PolicyConfig, Region

IST = ZoneInfo("Asia/Kolkata")
CITIES: dict[Region, dict[str, tuple[str, ...]]] = {
    "bengaluru": {"Bengaluru": ("Bengaluru", "Bangalore", "BLR")},
    "delhi_ncr": {
        "Delhi": ("New Delhi", "Delhi"),
        "Gurugram": ("Gurugram", "Gurgaon"),
        "Noida": ("Noida",),
        "Greater Noida": ("Greater Noida",),
        "Ghaziabad": ("Ghaziabad",),
        "Faridabad": ("Faridabad",),
    },
}
ALIASES = {alias.casefold(): (region, city) for region, cities in CITIES.items()
           for city, aliases in cities.items() for alias in aliases}
CITY_PATTERN = re.compile(
    r"(?<!\w)(?:" + "|".join(re.escape(alias) for alias in sorted(ALIASES, key=len, reverse=True)) + r")(?!\w)",
    re.IGNORECASE,
)
LOCATION_REJECTION = "Venue is outside the configured region for the event dates"
UNVERIFIED_LOCATION = "Local venue or attendance dates are not verified"
LEGACY_LOCATION_REJECTION = "Not Bengaluru or trusted global online"


def _cities(value: str | None) -> set[tuple[Region, str]]:
    normalized = " ".join((value or "").split())
    return {ALIASES[match.group().casefold()] for match in CITY_PATTERN.finditer(normalized)}


def _venue_cities(venue: str | None) -> set[tuple[Region, str]]:
    # Venue names can contain an unrelated city (for example Delhi Public
    # School). Prefer address components or a city suffix in the venue label.
    pieces = re.split(r"[,;\n]", venue or "")
    matches = set()
    for index, piece in enumerate(pieces):
        normalized = " ".join(piece.split())
        for match in CITY_PATTERN.finditer(normalized):
            suffix = normalized[match.end():].strip()
            if re.fullmatch(r"(?:(?:NCR|\d{6})(?:\s+|$))*", suffix, re.I) and (
                not normalized[:match.start()].strip() or index == len(pieces) - 1
            ):
                matches.add(ALIASES[match.group().casefold()])
    return matches


def city_from_venue(venue: str | None) -> str | None:
    matches = _venue_cities(venue)
    return next(iter(matches))[1] if len(matches) == 1 else None


def venue_region(city: str | None, venue: str | None) -> Region | None:
    # A named locality outside the supported regions cannot be overridden
    # by a venue name such as "Delhi Public School".
    city_matches = _cities(city)
    if city and city.strip() and not city_matches:
        return None
    regions = {region for region, _ in city_matches | _venue_cities(venue)}
    return next(iter(regions)) if len(regions) == 1 else None


def ambiguous_physical_location(fact: dict) -> bool:
    if "ambiguous_physical_location" in fact:
        return fact["ambiguous_physical_location"] is True
    # Older observations can retain all the published places even though
    # the old parser wrote only the first venue into the event row.
    node = fact.get("event")
    places = node.get("location") if isinstance(node, dict) else None
    if not isinstance(places, list):
        return False
    physical = [place for place in places if isinstance(place, str) or (
        isinstance(place, dict) and "VirtualLocation" not in str(place.get("@type", ""))
    )]
    return bool(physical and any(place != physical[0] for place in physical[1:]))


def _ist(value: datetime) -> datetime:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)  # SQLite stores UTC without the offset.
    return value.astimezone(IST)


def _regions_between(policy: PolicyConfig, first: date, last: date) -> set[Region]:
    regions: set[Region] = set()
    covered_days = 0
    for window in policy.travel_windows:
        first_overlap, last_overlap = max(first, window.start_date), min(last, window.end_date)
        if first_overlap <= last_overlap:
            regions.add(window.region)
            covered_days += (last_overlap - first_overlap).days + 1
    if covered_days < (last - first).days + 1:
        regions.add(policy.home_region)
    return regions


def discovery_region_active(region: Region, policy: PolicyConfig, now: datetime) -> bool:
    horizon = max(policy.near_future_days, policy.newly_opened_extended_days)
    return region in _regions_between(
        policy, _ist(now).date(), _ist(now + timedelta(days=horizon)).date()
    )


def local_region_decision(
    policy: PolicyConfig, city: str | None, venue: str | None,
    starts_at: datetime | None, ends_at: datetime | None,
    *, country: str | None = None,
) -> tuple[Region | None, str | None]:
    """Return the venue region and any reason it cannot be recommended."""
    region = venue_region(city, venue)
    if not region or not starts_at or (country and country.strip().casefold() not in {"in", "ind", "india"}):
        return region, UNVERIFIED_LOCATION
    start = _ist(starts_at)
    end = _ist(ends_at) if ends_at else start
    if end < start:
        return region, UNVERIFIED_LOCATION
    last = (end - timedelta(microseconds=1)).date() if end > start else start.date()
    if _regions_between(policy, start.date(), last) != {region}:
        return region, LOCATION_REJECTION
    return region, None
