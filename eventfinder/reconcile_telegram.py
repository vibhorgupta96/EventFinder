"""Local-only reconciliation of an uncertain Telegram delivery."""

from __future__ import annotations

import argparse

from sqlmodel import Session

from eventfinder.db import make_engine
from eventfinder.telegram import reconcile_uncertain_delivery


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("delivery_id", type=int)
    result = parser.add_mutually_exclusive_group(required=True)
    result.add_argument("--confirmed", action="store_true", help="message was delivered")
    result.add_argument("--not-delivered", action="store_true", help="message was definitely not delivered")
    args = parser.parse_args()
    with Session(make_engine()) as session:
        reconcile_uncertain_delivery(session, args.delivery_id, confirmed=args.confirmed)
    print("Delivery reconciled; normal recovery will process the run on startup.")


if __name__ == "__main__":
    main()
