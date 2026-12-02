# Online coverage: baseline, pilots, and rollout

The baseline used the existing detail/feed fixtures and a fixed clock of
2026-10-10 UTC. The Reactor fixture can exercise detail extraction, but there
is no Reactor listing fixture or configured detail-link rule. For Databricks,
a minimal listing links to the existing detail fixture through the configured
selector. NVIDIA lists occurrences inline, so its detail-link count is zero
by design.

| Source | Detail links discovered | Unique upcoming online occurrences parsed | Eligible | Leading omission |
| --- | ---: | ---: | ---: | --- |
| Microsoft Reactor | 0 | 1 (direct detail fixture) | 0 | Detail provides no free-admission evidence. |
| NVIDIA Developer | 0 (inline) | 2 | 0 | Both dates are certification promotions. The feed also has no price. |
| Databricks | 1 | 0 | 0 | Detail parses, but the July event is past the comparison clock; it also lacks a concrete technical agenda. |

The live Reactor HTML inspected on December 2 had no public event-detail
anchors in the response and did not establish an empty calendar. This is a
coverage gap, not evidence that Reactor has no events. The Databricks listing
did expose a link via the existing selector. The NVIDIA fixture shows a
working parser and policy exclusions. None of these findings justify guessing
a new fetch endpoint, a price, or a schedule.

A before/after comparison of the 13 original local fixture outputs found no
changes to extracted starts, format, price, registration state, or policy
status, reason, or score. The comparison covered the generic JSON-LD,
Luma, Meetup, Hasgeek, Devfolio, Unstop, Eventbrite, FOSS United, Global AI,
Open Community Groups, Atlassian, GDG, and Google RSVP fixtures. The clock for
each local fixture was seven days before its extracted start.

## New profiles

| Profile | Public contract | Additional eligible occurrence in offline replay | Negative control |
| --- | --- | --- | --- |
| `cncf_online_programs` | [CNCF Online Programs](https://community2.cncf.io/cncf-online-programs/), chapter-specific upcoming links and event JSON-LD; the detail's About block supplies the full agenda. | [Crossplane and Modelplane inference session](https://community2.cncf.io/events/details/cncf-cncf-online-programs-presents-cloud-native-live-ai-inference-with-crossplane-amp-modelplane/), October 28; replayed as of October 20. | [Certificate rotation on demand](https://community2.cncf.io/events/details/cncf-cncf-online-programs-presents-cncf-on-demand-certificate-rotation-without-acme/) has a free offer and a scheduled release but is rejected as a recording. |
| `scylladb_university` | [ScyllaDB company events](https://www.scylladb.com/company/events/), upcoming University LIVE links; the detail exposes a free virtual training label, a GMT schedule, and an agenda. | [University LIVE database labs](https://lp.scylladb.com/university-live-2026-12-register), December 9; replayed as of December 2. | The quickstart link is skipped: its listing gives a date and its registration page supplies no verifiable clock time. |

The public crawl rules allowed the inspected listing and detail paths. The
profiles use explicit selectors, domain boundaries, three-second spacing, and
three or four detail requests per run. Historical replay measures what the
adapter would have admitted at the sampled time. The current CNCF listing
showed on-demand releases; it should yield zero eligible live sessions until
new live details are published.

The offline suite mocks HTTP, AI, and Telegram. It verifies each pilot from
listing through refresh and delivery, then repeats discovery and checks for
silence. It also checks cross-listing deduplication, separate recurring
editions, an overnight IST date conversion, shared-host identity, stored
evidence, and a capped digest with a lasting reopening. An online series
that publishes multiple dates under one event link in the same listing
stays in review until the source supplies edition-specific links.

## Rollout

After an authorized rollout, compare the first seven days of source runs
(detail links, new eligible, known, and became eligible) with the baseline.
Use `GET /api/sources` and filter `GET /api/events` by source and
`format=online`; spot-check accepted items against the public price, time,
attendance, and agenda. Separate an explicitly empty calendar, zero parsed
candidates, and candidates rejected by policy.

If a pilot admits recordings, promotions, or duplicates, pause its source in
`config/sources.yaml`. For policy failures, remove the CNCF pilot's trusted
source-profile association or turn off ScyllaDB's online permission in
`config/organizers.yaml` before the next discovery or digest. Both jobs
recheck stored eligibility; unsent digest chunks are also checked before
delivery. Keep past delivery records intact. Re-enable the source only after
fixtures reproduce the problem and pass with the fix.
