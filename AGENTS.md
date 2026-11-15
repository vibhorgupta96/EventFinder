# EventFinder repository guidance

- This is a standalone local service. Never read, import, copy credentials from, or modify sibling projects.
- Keep public-source collection respectful: no authentication, CAPTCHA bypass, access-control circumvention, or registration automation.
- Preserve factual provenance. AI can classify only ambiguous candidates and must never supply facts absent from source evidence.
- Keep tests offline: use HTTP fixtures and mocked Telegram/AI clients.
- The dashboard and APIs are read-only. Any side-effect belongs only in the explicitly configured Telegram sender.
- Suppress notifications for sold-out events and registration transitions to `sold_out`, even when the event was previously announced as open. Apply the same admission rule to fresh items, retries, failed carry, and saved messages; preserve reopening and other meaningful existing status notifications without weakening their eligibility checks.
- For Meetup registration state, require explicit structured evidence or a current status label rather than generic waitlist prose. Suppress pending registration-status round trips when the final state equals the starting state; preserve lasting reopenings and unrelated meaningful updates.
- Before a release, run `make lint`, `make test`, `make smoke`, and `git diff --check`.

