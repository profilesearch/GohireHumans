import contextlib
import io
import json
import sqlite3
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import stripe
import test_payout_attempt_ledger as ledger
from tools import reconcile_payout_attempts as tool


def page(*items, more=False):
    return {"data": list(items), "has_more": more}


class PayoutReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.case = ledger.PayoutAttemptLedgerTests()
        self.case.setUp()
        self.addCleanup(self.case.tearDown)
        self.api = self.case.api
        self.api.STRIPE_SECRET_KEY = "rk_live_fake_private"
        self.case._seed_release(150, 250, intent_id="pi_private", evidence_source="processor_create")
        self.create = self.case.transfer_create
        self.success = self.create.side_effect
        self.list = mock.Mock()
        self.api.stripe.Transfer.list = self.list
        self.intent = mock.Mock(return_value={"id": "pi_private", "livemode": True, "status": "succeeded"})
        self.api.stripe.PaymentIntent = SimpleNamespace(retrieve=self.intent)

    def approve(self):
        return self.case.request("POST", "/orders/150/approve", "tok-employer", {})[0]

    def freeze(self, prepared=False):
        self.create.side_effect = SystemExit() if prepared else stripe.APIConnectionError("lost")
        if prepared:
            with self.assertRaises(SystemExit):
                self.approve()
        else:
            self.assertEqual(self.approve(), 502)
        self.create.side_effect = self.success
        self.assertEqual(self.approve(), 502)
        self.create.assert_called_once()
        kw = self.create.call_args.kwargs
        self.transfer = {key: kw[key] for key in ("amount", "currency", "destination", "metadata")}
        self.transfer.update(id="tr_private", livemode=True, reversed=False, amount_reversed=0)
        self.list.return_value = page(self.transfer)
        self.assertEqual(self.attempt()["status"], "prepared" if prepared else "unknown")
        self.create.reset_mock()

    def attempt(self):
        with self.api.get_db() as db:
            return db.execute("SELECT * FROM payout_release_attempts WHERE id=1").fetchone()

    def age(self):
        with self.api.get_db() as db:
            db.execute("UPDATE payout_release_attempts SET created_at=datetime('now','-3 days'), updated_at=datetime('now','-3 days')")

    def state(self):
        with self.api.get_db() as db:
            return [db.execute("SELECT * FROM " + table).fetchall() for table in (
                "payout_release_attempts", "payout_release_conflict_evidence", "escrow_holds",
                "payout_transfers", "platform_revenue", "orders", "milestones")]

    def cli(self, *, apply=True, database=None, review=False):
        args = ["--database", str(database or self.case.db_path), "--attempt-id", "1"]
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(sys.modules, {"api_core": self.api}), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = tool.main(args + (["--apply"] if apply else []))
        text = out.getvalue() + err.getvalue()
        for sensitive in ("private", "acct_live_worker", self.attempt()["request_fingerprint"]):
            self.assertNotIn(sensitive, text)
        self.create.assert_not_called()
        if review:
            self.assertNotEqual(code, 0, text)
            self.assertIn("manual_review", text)
            return {}
        else:
            self.assertEqual(code, 0, text)
            return json.loads(out.getvalue())

    def test_connection_error_match_then_approve_without_second_transfer(self):
        self.freeze()
        self.cli()
        row = self.attempt()
        self.assertEqual((row["status"], row["lifecycle_status"]), ("committed", "pending"))
        self.assertEqual(row["processor_transfer_id"], "tr_private")
        self.assertEqual(row["evidence_source"], "processor_list")
        self.assertFalse(row["manual_review_required"])
        self.assertIsNotNone(row["last_reconciled_at"])
        before = self.state()
        self.cli()
        self.assertEqual(self.state(), before)
        self.assertEqual(self.approve(), 200)
        self.create.assert_not_called()
        attempts, _, holds, transfers, revenue, orders, _ = self.state()
        self.assertEqual(attempts[0]["lifecycle_status"], "completed")
        self.assertEqual(holds[0]["stripe_transfer_id"], "tr_private")
        self.assertEqual((len(transfers), len(revenue)), (1, 1))
        self.assertEqual(orders[0]["status"], "completed")

    def test_complete_absence_requires_age_and_evidence_then_one_new_create(self):
        self.freeze()
        self.list.return_value = page()
        before = self.state()
        self.cli(review=True)
        self.assertEqual(self.state(), before)
        self.age()
        self.cli()
        self.intent.assert_called_with("pi_private")
        before = self.state()
        attempts, evidence, holds, transfers, revenue, _, _ = before
        self.assertEqual(attempts[0]["status"], "failed")
        self.assertEqual(attempts[0]["lifecycle_status"], "completed")
        self.assertFalse(attempts[0]["manual_review_required"])
        self.assertEqual(holds[0]["status"], "held")
        self.assertEqual(transfers + revenue, [])
        self.assertEqual(len(evidence), 2)
        self.assertEqual(evidence[-1]["incoming_evidence_source"], "processor_list")
        self.cli()
        self.assertEqual(self.state(), before)
        self.assertEqual(self.approve(), 200)
        self.create.assert_called_once()
        self.assertTrue(self.create.call_args.kwargs["idempotency_key"].endswith(":attempt:2"))
        self.assertEqual(self.state()[5][0]["status"], "completed")

    def test_prepared_after_restart_paginated_match_without_writer(self):
        self.freeze(prepared=True)
        seen = []

        def listing(**kwargs):
            with sqlite3.connect(self.case.db_path, timeout=0) as contender:
                contender.execute("BEGIN IMMEDIATE")
            seen.append(kwargs)
            if len(seen) == 1:
                return page({"id": "tr_other", "metadata": {}, "livemode": True}, more=True)
            return page(stripe.Transfer.construct_from(self.transfer, None))

        self.list.side_effect = listing
        self.cli()
        self.assertEqual(seen, [{"limit": 100}, {"limit": 100, "starting_after": "tr_other"}])
        self.assertEqual(self.approve(), 200)
        self.create.assert_not_called()

    def test_old_prepared_no_match(self):
        self.freeze(prepared=True)
        self.age()
        self.list.return_value = page()
        self.cli()
        self.assertEqual(self.attempt()["status"], "failed")
        self.assertEqual(len(self.state()[1]), 1)

    def test_dry_run_immutable_snapshot_and_wal_rejection(self):
        self.freeze()
        path = Path(self.case.tmp.name) / "snapshot?#&%.db"
        with self.api.get_db() as db, contextlib.closing(sqlite3.connect(path)) as copy:
            db.backup(copy)
        before = path.read_bytes(), path.stat().st_mtime_ns, sorted(path.parent.iterdir())
        report = self.cli(apply=False, database=path)
        self.assertEqual(report["mode"], "read-only")
        self.assertTrue(report["attempts"][0]["exact_candidate"])
        self.assertEqual(before, (path.read_bytes(), path.stat().st_mtime_ns, sorted(path.parent.iterdir())))
        Path(str(path) + "-wal").write_bytes(b"not checkpointed")
        self.cli(apply=False, database=path, review=True)

    def test_duplicate_mismatched_and_incomplete_listings_never_thaw(self):
        self.freeze()
        self.age()
        before = self.state()
        exact = self.transfer
        other = dict(exact, id="tr_other")
        metadata = exact["metadata"]
        cases = [
            [page(exact, more=True), page(other)], [page(exact, dict(other, amount=1))],
            [page(more=True)], [{"data": []}], [{"has_more": False}],
            [page(exact, more=True), page()], [page(exact, more=True), page(exact, more=True)],
            [stripe.APIConnectionError("private")],
            [page(exact, more=True), stripe.APIConnectionError("private")],
        ]
        for changes in (dict(amount=1), dict(amount=1000.0), dict(destination="acct_wrong"),
                        dict(currency="eur"), dict(livemode=False), dict(livemode=None),
                        dict(reversed=True), dict(amount_reversed=5), dict(metadata=None),
                        dict(metadata=dict(metadata, request_fingerprint="wrong")),
                        dict(metadata=dict(metadata, payout_release_attempt_id="wrong")),
                        dict(metadata=dict(metadata, extra="unexpected"))):
            cases.append([page(dict(exact, **changes))])
        for index, responses in enumerate(cases):
            with self.subTest(index=index):
                self.list.side_effect = responses
                self.cli(review=True)
                self.assertEqual(self.state(), before)

    def test_old_transfer_already_recorded_for_another_order_does_not_block(self):
        self.freeze()
        old = dict(self.transfer, id="tr_old", metadata={"order_id": "7", "milestone_id": "8"})
        self.list.return_value = page(self.transfer, old)
        self.cli(review=True)  # unknown locally: still a conflict
        with contextlib.closing(sqlite3.connect(self.case.db_path)) as db, db:
            db.execute("""INSERT INTO payout_transfers (order_id,milestone_id,amount,transfer_type,stripe_transfer_id,
                          idempotency_key,status) VALUES (7,8,1,'escrow_release','tr_old','old-key','recorded')""")
        self.cli()
        self.assertEqual(self.attempt()["processor_transfer_id"], "tr_private")

    def test_processor_may_drop_an_empty_milestone_value(self):
        expected = {"order_id": "150", "milestone_id": "", "hold_id": "1", "payout_release_attempt_id": "1",
                    "request_fingerprint": "f"}
        row = {"amount_cents": 5, "currency": "usd", "destination_account_id": "acct_x"}
        item = {"id": "tr_1", "livemode": True, "amount": 5, "currency": "usd", "destination": "acct_x",
                "metadata": {k: v for k, v in expected.items() if v}}
        self.assertTrue(tool.matches_attempt(None, item, row, expected, True))
        with self.assertRaises(ValueError):
            tool.matches_attempt(None, item, row, dict(expected, milestone_id="9"), True)

    def test_report_lists_every_attempt_when_one_needs_review(self):
        rows = [{"id": 1, "status": "unknown"}, {"id": 2, "status": "prepared"}]
        db = mock.MagicMock()
        db.execute.return_value.fetchall.return_value = rows
        out = io.StringIO()
        with mock.patch.dict(sys.modules, {"api_core": self.api}), contextlib.redirect_stdout(out), \
                mock.patch.object(tool, "open_readonly_snapshot", return_value=db), \
                mock.patch.object(tool, "reconcile", side_effect=[ValueError("private"), {"attempt_id": 2}]):
            code = tool.main(["--database", "x"])
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out.getvalue())["attempts"],
                         [{"attempt_id": 1, "action": "manual_review_required"}, {"attempt_id": 2}])

    def test_wrong_account_or_mode_cannot_prove_absence(self):
        self.freeze()
        self.age()
        before = self.state()
        self.list.return_value = page()
        self.intent.side_effect = stripe.APIConnectionError("private")
        self.cli(review=True)
        self.intent.side_effect = None
        self.intent.return_value["livemode"] = False
        self.cli(review=True)
        self.api.STRIPE_SECRET_KEY = "sk_test_private"
        self.cli(review=True)
        self.assertEqual(self.state(), before)

    def test_existing_local_transfer_blocks_retry_even_after_empty_list(self):
        self.freeze()
        self.age()
        with self.api.get_db() as db:
            self.api.record_payout_transfer(db, 150, 250, 1, 10, "escrow_release", "prior_key",
                                            "acct_live_worker", {"id": "tr_private"})
        self.list.return_value = page()
        before = self.state()
        self.cli(review=True)
        self.assertEqual(self.state(), before)

    def test_settlement_failure_rolls_back_review_clear_and_evidence(self):
        self.freeze()
        before = self.state()
        with mock.patch.object(self.api, "record_payout_transfer", side_effect=ValueError("private")):
            self.cli(review=True)
        self.assertEqual(self.state(), before)

    def test_test_mode_and_explicit_single_attempt_apply(self):
        self.freeze()
        self.api.PRODUCTION_MODE = False
        self.api.STRIPE_SECRET_KEY = "sk_test_private"
        self.transfer["livemode"] = False
        for options in (["--apply"], ["--app", "--attempt-id", "1"]):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                tool.main(["--database", self.case.db_path] + options)
        self.list.assert_not_called()
        self.cli()
        self.assertEqual(self.attempt()["status"], "committed")

    def test_no_match_rechecks_attempt_after_processor_io(self):
        self.freeze()
        self.age()
        self.list.return_value = page()

        def retrieve(intent_id):
            with sqlite3.connect(self.case.db_path, timeout=0) as db:
                db.execute("UPDATE payout_release_attempts SET updated_at=datetime('now')")
            return {"id": intent_id, "status": "succeeded", "livemode": True}

        self.intent.side_effect = retrieve
        self.cli(review=True)
        self.intent.assert_called_once_with("pi_private")
        row = self.attempt()
        self.assertNotEqual(row["created_at"], row["updated_at"])
        self.assertEqual(row["status"], "unknown")
        self.assertEqual(len(self.state()[1]), 1)

    def test_lifecycle_change_during_list_leaves_freeze_intact(self):
        self.freeze()
        before = self.state()

        def listing(**kwargs):
            with sqlite3.connect(self.case.db_path, timeout=0) as db:
                db.execute("UPDATE orders SET status='disputed'")
            return page(self.transfer)

        self.list.side_effect = listing
        self.cli(review=True)
        after = self.state()
        self.assertEqual(after[5][0]["status"], "disputed")
        self.assertEqual(after[:5], before[:5])
