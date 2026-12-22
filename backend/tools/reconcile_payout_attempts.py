#!/usr/bin/env python3
"""Inspect unresolved escrow payouts; --apply settles one attempt locally only."""
import argparse
import hashlib
import io
import json
import os
import sqlite3
import sys
from collections.abc import Mapping
from contextlib import closing, redirect_stderr
from pathlib import Path

if __package__:
    from .reconcile_refund_attempts import open_readonly_snapshot, val
else:
    sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]
    from reconcile_refund_attempts import open_readonly_snapshot, val


def list_transfers(transfer_api):
    # Creates have no transfer_group. Filtering on destination would hide conflicts.
    params: dict[str, object] = {"limit": 100}
    seen = set()
    while True:
        page = transfer_api.list(**params)
        data, more = val(page, "data"), val(page, "has_more")
        if not isinstance(data, (list, tuple)) or type(more) is not bool:
            raise ValueError("Malformed page")
        if not data and (more or seen):
            raise ValueError("Incomplete pagination")
        for item in data:
            identifier = val(item, "id")
            if not isinstance(identifier, str) or not identifier.startswith("tr_") or identifier in seen:
                raise ValueError("Invalid or repeated transfer")
            seen.add(identifier)
            yield item
        if not more:
            return
        params["starting_after"] = val(data[-1], "id")


def matches_attempt(db, item, row, expected, live):
    metadata = val(item, "metadata")
    if not isinstance(metadata, Mapping) or val(item, "livemode") is not live:
        raise ValueError("Malformed transfer or wrong Stripe mode")
    destination = val(item, "destination")
    if not isinstance(destination, str):
        destination = val(destination, "id")
    # A partial binding is conflicting evidence, never proof of absence.
    related = any(str(metadata.get(k)) == expected[k] for k in (
        "payout_release_attempt_id", "request_fingerprint", "hold_id"))
    if not related and not (str(metadata.get("order_id")) == expected["order_id"]
                            and str(metadata.get("milestone_id", "")) == expected["milestone_id"]):
        if ("payout_release_attempt_id" not in metadata and destination == row["destination_account_id"]
                and val(item, "amount") == row["amount_cents"]
                and not db.execute("""SELECT 1 FROM payout_transfers WHERE stripe_transfer_id=? AND order_id<>?""",
                                   [val(item, "id"), row["order_id"]]).fetchone()):  # settled for another order
            raise ValueError("Unattributed transfer")
        return False
    # The processor may drop a key whose value is empty.
    if ({"milestone_id": "", **metadata} != expected or type(val(item, "amount")) is not int
            or val(item, "amount") != row["amount_cents"] or val(item, "currency") != row["currency"]
            or destination != row["destination_account_id"] or val(item, "reversed", False) is not False
            or val(item, "amount_reversed", 0) != 0):
        raise ValueError("Transfer conflict")
    return True


def reconcile(db, api, row, live, apply):
    summary = {"attempt_id": row["id"], "local_status": row["status"]}
    if row["status"] in ("committed", "failed") and not row["manual_review_required"]:
        return dict(summary, action="already_resolved")
    intent_id = api._validate_payout_reconciliation(db, row)
    expected = api._payout_transfer_metadata(row)
    # Evaluate before page one, not after a potentially long scan.
    old_enough = db.execute(
        "SELECT datetime(?) <= datetime('now','-48 hours') AND datetime(?) <= datetime('now','-48 hours')",
        [row["created_at"], row["updated_at"]],
    ).fetchone()[0]
    transfer_id = None
    scanned = 0
    for item in list_transfers(api.stripe.Transfer):
        scanned += 1
        if matches_attempt(db, item, row, expected, live):
            if transfer_id:
                raise ValueError("Multiple transfers")
            transfer_id = val(item, "id")
    if not transfer_id:
        if not old_enough:
            raise ValueError("Too recent to prove absence")
        # An empty list under the wrong platform key is not negative evidence.
        intent = api.stripe.PaymentIntent.retrieve(intent_id)
        if (val(intent, "id") != intent_id or val(intent, "livemode") is not live
                or val(intent, "status") != "succeeded"):
            raise ValueError("Funding not verified in this account")
    if apply:
        api._apply_payout_reconciliation(db, row, transfer_id, {
            "complete": True, "scanned": scanned, "livemode": live,
            "exact_candidate_count": int(bool(transfer_id)), "previous_status": row["status"],
        })
    return dict(summary, exact_candidate=bool(transfer_id), exact_candidate_count=int(bool(transfer_id)),
                action="settle" if transfer_id else "allow_retry",
                processor_transfer_id_sha256_16=hashlib.sha256(transfer_id.encode()).hexdigest()[:16]
                if transfer_id else None)


def open_existing(path):
    database = Path(path).resolve(strict=True)
    db = sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        if Path(db.execute("PRAGMA database_list").fetchone()[2]).resolve() != database:
            raise ValueError("Wrong database")
        return db
    except Exception:
        db.close()
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--database", default=os.environ.get("DATABASE_PATH"))
    parser.add_argument("--attempt-id", type=int)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if not args.database or (args.apply and args.attempt_id is None):
        parser.error("--database or DATABASE_PATH required; --apply requires --attempt-id")
    mode = "apply" if args.apply else "read-only"
    attempt_id = args.attempt_id
    try:
        with redirect_stderr(io.StringIO()):  # api_core startup diagnostics include local paths
            import api_core as api

        live = api.PRODUCTION_MODE
        prefixes = ("sk_live_", "rk_live_") if live else ("sk_test_", "rk_test_")
        if not api.stripe_configured() or not api.STRIPE_SECRET_KEY.startswith(prefixes):
            raise ValueError("Key and environment must agree")
        opener = open_existing if args.apply else open_readonly_snapshot
        with closing(opener(args.database)) as db:
            query = "SELECT * FROM payout_release_attempts "
            if args.attempt_id is None:
                rows = db.execute(query + "WHERE status IN ('unknown','prepared') ORDER BY id LIMIT ?",
                                  [max(1, min(args.limit, 500))]).fetchall()
            else:
                rows = db.execute(query + "WHERE id=?", [args.attempt_id]).fetchall()
                if not rows:
                    raise ValueError("Missing payout attempt")
            reports = []
            for row in rows:
                attempt_id = row["id"]
                try:
                    reports.append(reconcile(db, api, row, live, args.apply))
                except Exception:
                    if args.attempt_id is not None:
                        raise
                    reports.append({"attempt_id": attempt_id, "action": "manual_review_required"})
        print(json.dumps({"mode": mode, "attempts": reports}, sort_keys=True, indent=2))
        return 2 if any(r.get("action") == "manual_review_required" for r in reports) else 0
    except Exception:
        print(json.dumps({"mode": mode, "attempt_id": attempt_id,
                          "error": "manual_review_required"}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
