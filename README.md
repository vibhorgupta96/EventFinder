# EventFinder

EventFinder is a local, read-only service that finds free technical talks, workshops, conferences, hackathons, and buildathons. It prioritizes Bengaluru in-person/hybrid events and trusted global online events, then exposes them at `http://127.0.0.1:8766` and optionally sends a silent-if-unchanged Telegram digest at 9:00 AM IST.

It never registers for an event, fills a form, writes to a calendar, imports sibling-project credentials, or bypasses robots rules, CAPTCHAs, authentication, or access controls.

## For reviewers

Start with the [engineering walkthrough](docs/engineering.md) for the ingestion, policy, persistence, and delivery design. The credential-free offline smoke check exercises the local pipeline with synthetic data; it does not start the installed service or send notifications.

```sh
make install
make smoke
```

## Offline reviewer demo

![EventFinder dashboard with visibly labeled synthetic demo events](docs/demo-2026-10-08.jpg)

Preview captured on 8 October 2026 from the isolated offline demo; these are fictional events.

Run `make demo` to open the production dashboard at `http://127.0.0.1:18766` with three visibly labeled synthetic events. It uses explicit empty credentials, an empty source registry, a rejecting HTTP transport, and a temporary SQLite database. The demo does not load `.env`, start the scheduler, fetch sources, call a model, or send Telegram messages. Press Ctrl-C to stop it; the temporary database is removed on shutdown.

## Quick start

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
cp .env.example .env
make install
make migrate
make smoke
```

Configure `EVENTFINDER_TELEGRAM_BOT_TOKEN` and `EVENTFINDER_TELEGRAM_CHAT_ID` only after creating a separate bot with BotFather. `EVENTFINDER_GEMINI_API_KEY` and `EVENTFINDER_GROQ_API_KEY` are optional and only classify otherwise ambiguous candidates. No missing secret prevents the dashboard from running.

For foreground development, run:

```sh
uv run eventfinder
```

For the persistent Mac-local service (uses its own `com.eventfinder.app` launchd label, `caffeinate -i`, and `~/Library/Logs/EventFinder` logs), run:

```sh
make start
make status
make logs
make stop
```

`make start` needs the isolated `.venv` created by `make install`; it does not start any sibling project. The launchd template is versioned at `launchd/com.eventfinder.app.plist`; the lifecycle wrapper renders the real local paths during installation.

## Policy

- Includes technical/AI/developer talks, workshops, practitioner conferences, hackathons, buildathons, and engineering competitions.
- Allows events up to 60 days ahead; it allows up to 180 days only when registration opened in the last seven days.
- Keeps Bengaluru/Bangalore in-person and hybrid coverage. An online event can be hosted anywhere, but it needs a verified organizer with `online_allowed` in `config/organizers.yaml`, explicit remote attendance, and a scheduled clock time with an event offset, event timezone, or documented source timezone. A host's city and the time of day in India do not affect online eligibility.
- Online sessions must have free admission and an agenda with a concrete engineering subject and activity, such as debugging telemetry across services or modeling data in a hands-on lab. Recordings, promotional briefings, and events explicitly unavailable to attendees in India are excluded. Incomplete time, price, or agenda evidence stays in `Needs review`.
- Notifications require source evidence of free admission. Unknown prices stay in `Needs review`; incidental free Wi-Fi, discounts or exam offers do not verify admission. Mixed free/paid admission is rejected. For Meetup events, an explicitly empty public fee setting on a non-network event is recorded as `No Meetup fee` and counts as free evidence; a listed Meetup fee, a price or required charge in the event description, or a previously stored paid status always wins, any payment wording or currency amount in the title or description withholds the fee-setting evidence, and a missing fee field stays unverified.
- Rejects student-only, employee-only, private, product/founder/pitch/sales/career events, social-only mixers and certification/exam/credential promotions. An incidental speaker credential does not exclude a substantive technical talk.
- A past-start series lasting more than 14 days needs an actual upcoming occurrence; short ongoing multi-day events remain allowed. Stored rows and unsent retries are checked against these rules before delivery, preserving sent history.
- Candidates with missing dates or ambiguous technical fit go to `Needs review`; an AI outage never turns ambiguity into an accepted event.

## Configuration and public interfaces

- `config/config.yaml` controls schedule, horizon, score threshold, and AI provider order.
- `config/sources.yaml` lists public, unauthenticated source adapters, their per-source cadence/rate limit, optional bounded listing-to-detail rules, and display-only registration-link domains.
- `config/organizers.yaml` controls trust and global-online eligibility.
- `.env` is ignored and is EventFinder-specific; do not copy values from another project.

Choose **Online** on the dashboard or use the format filter to find remote
sessions. Cards show the start in IST, the organizer, the event's subject
and a public link. An online card with a host city still appears as **Online**.
The Telegram digest keeps room for both online and local events when both
are selectable and the cap permits, while prioritizing meaningful updates.

The read-only interfaces are:

- `GET /` — dashboard and client-side filters
- `GET /api/events` — filtered event JSON (`text`, `topic`, `event_type`, `organizer`, `format`, `registration_state`, `source`, `start_after`, `start_before`, `status`)
- `GET /api/sources` — last source-run health
- `GET /healthz` — database, scheduler, and priority-source freshness

No write HTTP routes or Telegram commands are exposed.

Dashboard date filters cover whole days in IST, including the selected end day.
The API also accepts timestamps with an explicit timezone for precise bounds.

Priority-source health requires at least half of the enabled priority sources
(rounded up) to have fresh successful runs. Freshness is measured against twice
each source's configured cadence. The health response exposes the coverage
counts and source states so one working source cannot hide a wider outage.

## Source behavior

The active sources combine curated organizer pages, general event platforms, and rotated public searches for Bengaluru/Bangalore AI, developer, and hackathon events. Search queries are short and rotate through a bounded configured list; results are fetched only from each profile's allowed domains and then pass the same event evidence and eligibility checks as other sources. Luma's city listing can omit public events because its Discover surface is curated; broader searches and verified public organizer-calendar discovery add coverage without maintaining a hand-written company list. Relevant public Luma event pages may point to an organizer calendar; EventFinder verifies the same-domain calendar/event relationship before adding that calendar to a durable queue capped at 25. At most three discovered calendars are visited per discovery cycle, with up to four event details per calendar. Listing detail links rotate across runs using saved cursors rather than starting over at the first links. Coverage, search provider outcomes, rotation progress, and automatic calendar queue counts are exposed in source health. This broadens public discovery but does not guarantee complete coverage: private events, events not indexed by the search provider, and sites without a stable public event listing can still be missed. Notification eligibility continues to require factual event-specific admission and relevance evidence.

At startup and each scheduled discovery cycle, EventFinder also runs a bounded initial search backfill across uncovered query variants (up to 12 queries total and three per profile). Query completion is saved independently from the regular rotation cursor. A failed query stays uncovered; the current cycle moves on to other variants, and a later cycle can retry it. Configuration changes start a fresh pass. The dashboard reports completed and remaining initial queries; this progress measures provider responses, not event or notification counts.

The remaining curated sources use public HTML, JSON feeds, JSON-LD, and OpenGraph metadata; no privileged APIs are used. Eventbrite's public event-search API is retired, Meetup API access is restricted, and Luma's management API requires a Plus subscription and a key scoped to each calendar, so discovery uses public pages and search instead. UiPath, GDG Cloud, Snowflake, MuleSoft and Trailblazer chapter pages hydrate only the chapter's own upcoming event links, and the Atlassian and GDG Bengaluru chapters are limited to their own upcoming events in the same way. The CNCF Cloud Native Bangalore chapter is read from its canonical public Open Community Groups page (ocgroups.dev), because the community.cncf.io vanity URL's robots.txt redirects off-domain and fails closed; only its own upcoming events are hydrated, using each event page's public attendance attributes (cancellation, registration window, ticket prices, attendee approval) rather than page prose. Meetup group pages are read from the page's own public embedded state, scoped to that group, with no API calls. A closed contact-form reCAPTCHA inside a hidden modal is not treated as a challenge; visible challenges still fail the source. Meetup's city search (`/find/?location=`) is disallowed by Meetup's robots.txt, so `meetup_bengaluru` is disabled.

Open Source India, Salesforce Developer Events, Docker Events, and Red Hat Summit Connect remain vetted but disabled source definitions: their current public pages do not expose a stable, bounded event-detail contract. They are deliberately excluded from active coverage until that changes, rather than treating arbitrary provider links or page prose as event facts.

Listing-to-detail hydration is opt-in per source, uses only configured selectors/path prefixes, de-duplicates links, and has a small per-source cap. Every listing and detail request goes through the same URL/DNS safety, configured redirect boundary, robots, rate-limit, access-denial, and CAPTCHA checks. Registration links are shown only when they pass URL safety and the source's separate registration-domain allowlist; opted-in search sources may also fetch explicitly identified canonical HTTPS Luma registration event pages for corroboration, subject to their configured cap, exact-host restrictions, and the same safety checks. A source failure is recorded individually, so a 403, CAPTCHA, 429, or markup change does not stop other sources; a 429 pauses requests to the affected origin until its retry deadline, even across a restart. Provider quotas pause only the affected provider. Robots rules follow RFC 9309: every group naming the `EventFinder` product token (otherwise every `*` group) is merged, `*`/`$` wildcards apply, the longest matching rule wins and Allow wins ties, and Crawl-delay can only slow a source. A missing robots.txt (404) allows crawling; other errors, or a robots redirect outside the source's domains, fail closed.

Known-event refreshes retain the originating source's timezone, date convention,
domain boundaries, and verified organizer attribution. They update only the
known event. Incomplete dates remain unknown rather than borrowing a missing
day from the current date.

Each refresh reserves a small share of its 50-event cap for upcoming records
held only because free admission is unverified. These detail requests retain
the original source's safety boundaries and cadence, including after failures,
and reassess every eligibility rule before any notification becomes available.
An explicit statement such as "The event is free of cost" in the event's own
description counts as admission evidence; incidental free amenities and
sidebar prices do not.

NVIDIA webinars use the public JSON feed linked by NVIDIA's portal script and
the portal's published event routes. Feed timestamps and descriptions remain
source evidence; an upcoming listing does not establish a free price or open
registration. Refresh reads the feed and updates only the matching known event. The
[CNCF Online Programs and ScyllaDB University LIVE pilot notes](docs/online-event-expansion-validation.md)
describe the source boundaries, fixture comparison, and rollout checks.

Both the service and live smoke checks pin public-source connections to validated
public IP addresses. A network that resolves a source to a non-public address
will leave that source unavailable until public DNS resolution is restored.

Digest retries retain their saved message bodies and track which event changes
each chunk contains. If retries are exhausted, a later digest carries only the
unsent chunks; successfully delivered chunks remain complete. Sold-out events
are never included in notifications, including updates and saved retries.
Cancellation, closure, and postponement updates remain available after a previous
successful notification for the event; a record held in review cannot produce
its first notification after registration closes.

If Telegram accepts a message but its confirmation is lost, the affected chunk
is withheld from automatic retries and later digests. This avoids duplicates,
but the message may remain undelivered. The read-only delivery diagnostics
identify the chunk and attempt time without exposing credentials or chat IDs.
To reconcile one, stop the service first, check the Telegram chat independently,
and use the delivery ID with `python -m eventfinder.reconcile_telegram ID
--confirmed` if it arrived, or `--not-delivered` only if non-delivery is certain.
Restart the service afterwards; recovery rechecks eligibility before any retry.
Leave the record uncertain if its outcome cannot be established.

## Verification

```sh
make lint
make test
make smoke
git diff --check
```

Tests are offline and fixture-driven. The smoke command uses a temporary SQLite file and never calls a source, starts launchd, or sends Telegram.

The smoke-live Make target is an opt-in, bounded read-only check of at most two
configured public sources. To target a source (and raise the bound only when needed),
run:

```sh
uv run python -m eventfinder.live_smoke --source foss_united_bengaluru
uv run python -m eventfinder.live_smoke --max-sources 2 --source google_developers --source databricks_events
```

It uses a separate temporary SQLite database, starts no scheduler or Telegram client,
and records robots, access, rate-limit, timeout, and zero-result outcomes as source
observations. A requested name must be enabled and cannot exceed `--max-sources`.

For an upgrade of an existing installation, first stop the service and use
SQLite's backup command against the configured database, for example
`sqlite3 "$eventfinder_db" ".backup '/path/to/eventfinder-before-upgrade.sqlite3'"`.
Verify a restored copy with `PRAGMA integrity_check;` and test the migration on
that copy before upgrading the installed database. Keep the backup with the
previous binary if rollback is needed. Older binaries cannot safely interpret
uncertain Telegram attempts or silent daily completions, and rolling back to
the old source key cannot preserve multiple observations of the same URL.
Before restoring any backup, reconcile messages sent since it was taken so
those changes are not announced twice.

## Travel location

EventFinder uses Bengaluru as home unless configured otherwise. Local and hybrid events use their attendance dates in Asia/Kolkata. The dashboard's **Local events** section and `/api/events?section=local` show the venues that match those dates. `section=bengaluru` still shows eligible Bengaluru events only.

The [example itinerary](config/travel.example.yaml) uses fictional dates and is inactive. To preview its effect before enabling or resuming Telegram, run from the repository root:

```sh
uv run python -m eventfinder.travel_preview data/eventfinder.sqlite3 \
  --itinerary config/travel.example.yaml
```

The command uses a temporary SQLite copy, reports saved rows near both boundaries, and sends nothing. Sparse results may mean the saved database has no coverage on those dates; the NCR search starts when the discovery horizon reaches the trip.

When ready to activate, copy the example to `config/travel.local.yaml`, enter your dates, and restart the service so it loads the new configuration. To amend or cancel it, edit or remove that local file and restart again. Startup discovery and the next digest revalidate saved rows. Keep the existing database: no migration, reset, or deletion of delivery history is needed. Your home region resumes automatically for events starting the day after each window ends.
