"""Fixed-price job hiring release: worker payout eligibility is proven before any charge.

Processor responses are explicit offline fixtures; no network or live Stripe calls.
"""
import os
import sqlite3
import unittest
from unittest import mock

import test_transaction_lifecycle_regressions as fixtures
from test_deep_audit_regressions import load_api_core


class JobHiringReleaseTests(unittest.TestCase):
    setUp = fixtures.TransactionLifecycleRegressionTests.setUp
    tearDown = fixtures.TransactionLifecycleRegressionTests.tearDown
    _seed = fixtures.TransactionLifecycleRegressionTests._seed
    request = fixtures.TransactionLifecycleRegressionTests.request
    hire_job_one = fixtures.TransactionLifecycleRegressionTests.hire_job_one

    # ── helpers ───────────────────────────────────────────────────────────
    def set_account_retrieve(self, side_effect):
        self.account_retrieve = mock.Mock(side_effect=side_effect)
        self.api.stripe.Account = type("Account", (), {"retrieve": self.account_retrieve})

    def assert_no_hire_side_effects(self):
        self.payment_create.assert_not_called()
        with self.api.get_db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM orders").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM milestones").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM funding_attempts").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM escrow_holds").fetchone()[0], 0)
            self.assertEqual(
                dict(db.execute("SELECT id,status FROM applications WHERE job_id=1").fetchall()),
                {14: "pending", 16: "shortlisted"},
            )
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM notifications WHERE type='job_hired'"
                ).fetchone()[0],
                0,
            )

    # ── release gate ──────────────────────────────────────────────────────
    def test_fixed_job_hiring_fails_closed_unless_explicitly_enabled(self):
        previous = os.environ.pop("GHH_JOB_HIRING_ENABLED", None)
        try:
            self.assertIs(load_api_core().JOB_HIRING_ENABLED, False)
            for value in ("", "0", "false", "no", "enable", "on"):
                os.environ["GHH_JOB_HIRING_ENABLED"] = value
                self.assertIs(load_api_core().JOB_HIRING_ENABLED, False, value)
            for value in ("1", "true", "YES"):
                os.environ["GHH_JOB_HIRING_ENABLED"] = value
                self.assertIs(load_api_core().JOB_HIRING_ENABLED, True, value)
        finally:
            os.environ.pop("GHH_JOB_HIRING_ENABLED", None)
            if previous is not None:
                os.environ["GHH_JOB_HIRING_ENABLED"] = previous

    def test_public_job_detail_mirrors_hiring_gate_for_ui(self):
        self.api.JOB_HIRING_ENABLED = True
        status, job = self.request("GET", "/jobs/1", token="")
        self.assertEqual(status, 200, job)
        self.assertIs(job["hiring_enabled"], True)
        status, hourly = self.request("GET", "/jobs/4", token="")
        self.assertEqual(status, 200, hourly)
        self.assertIs(hourly["hiring_enabled"], False)
        self.api.JOB_HIRING_ENABLED = False
        status, job = self.request("GET", "/jobs/1", token="")
        self.assertIs(job["hiring_enabled"], False)

    def test_kill_switch_blocks_new_fixed_hire_before_any_processor_call(self):
        self.api.JOB_HIRING_ENABLED = False
        status, result = self.hire_job_one()
        self.assertEqual(status, 503, result)
        self.assert_no_hire_side_effects()

    def test_hourly_hiring_stays_paused_even_when_fixed_hiring_is_enabled(self):
        status, result = self.request("POST", "/jobs/4/hire", payload={
            "application_id": 18, "weekly_hour_cap": 10,
        })
        self.assertEqual(status, 503, result)
        self.payment_create.assert_not_called()

    # ── worker payout eligibility before charge ───────────────────────────
    def test_hire_rejects_worker_without_payout_account_before_any_write_or_charge(self):
        with self.api.get_db() as db:
            db.execute("UPDATE worker_profiles SET payout_account_id=NULL,payout_method=NULL WHERE user_id=1")
            db.commit()
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertIn("payout", result["error"].lower())
        self.account_retrieve.assert_not_called()
        self.assert_no_hire_side_effects()

    def test_hire_rejects_worker_without_worker_profile(self):
        with self.api.get_db() as db:
            db.execute("DELETE FROM worker_profiles WHERE user_id=1")
            db.commit()
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assert_no_hire_side_effects()

    def test_hire_rejects_unready_live_connect_account(self):
        def unready(account_id):
            account = fixtures.ready_connect_account(account_id)
            account["payouts_enabled"] = False
            return account

        self.set_account_retrieve(unready)
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.account_retrieve.assert_called_once_with("acct_live_worker")
        self.assert_no_hire_side_effects()

    def test_hire_rejects_inactive_transfers_capability(self):
        def pending_transfers(account_id):
            account = fixtures.ready_connect_account(account_id)
            account["capabilities"] = {"transfers": "pending"}
            return account

        self.set_account_retrieve(pending_transfers)
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assert_no_hire_side_effects()

    def test_hire_rejects_connect_account_identity_mismatch(self):
        self.set_account_retrieve(lambda account_id: fixtures.ready_connect_account("acct_someone_else"))
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assert_no_hire_side_effects()

    def test_hire_fails_closed_when_connect_lookup_errors(self):
        self.set_account_retrieve(RuntimeError("processor unavailable"))
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assert_no_hire_side_effects()

    def test_hire_rejects_simulated_payout_account_in_production(self):
        with self.api.get_db() as db:
            db.execute("UPDATE worker_profiles SET payout_account_id='acct_sim_123' WHERE user_id=1")
            db.commit()
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.account_retrieve.assert_not_called()
        self.assert_no_hire_side_effects()

    def test_hire_rejects_inactive_banned_or_suspended_worker(self):
        for column, value in (("is_active", 0), ("is_banned", 1), ("is_suspended", 1)):
            with self.subTest(column=column):
                with self.api.get_db() as db:
                    db.execute("UPDATE users SET is_active=1,is_banned=0,is_suspended=0 WHERE id=1")
                    db.execute(f"UPDATE users SET {column}=? WHERE id=1", [value])
                    db.commit()
                self.set_account_retrieve(fixtures.ready_connect_account)
                status, result = self.hire_job_one()
                self.assertEqual(status, 409, result)
                self.account_retrieve.assert_not_called()
                self.assert_no_hire_side_effects()

    # ── lock discipline and drift during the processor lookup ─────────────
    def test_payout_lookup_runs_without_sqlite_writer_lock(self):
        observed = []

        def ready_if_writer_free(account_id):
            contender = sqlite3.connect(self.api._get_db_path(), timeout=0.05)
            try:
                contender.execute("BEGIN IMMEDIATE")
                contender.rollback()
                observed.append("writer-free")
            except sqlite3.OperationalError as exc:
                observed.append(f"locked: {exc}")
            finally:
                contender.close()
            return fixtures.ready_connect_account(account_id)

        self.set_account_retrieve(ready_if_writer_free)
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertEqual(observed, ["writer-free"])
        self.assertEqual(self.payment_create.call_count, 1)

    def _drift_during_lookup(self, sql, params=()):
        def drift_then_ready(account_id):
            writer = sqlite3.connect(self.api._get_db_path())
            try:
                writer.execute(sql, list(params))
                writer.commit()
            finally:
                writer.close()
            return fixtures.ready_connect_account(account_id)

        self.set_account_retrieve(drift_then_ready)
        return self.hire_job_one()

    def test_job_canceled_during_payout_lookup_blocks_charge(self):
        status, result = self._drift_during_lookup("UPDATE jobs SET status='canceled' WHERE id=1")
        self.assertEqual(status, 409, result)
        self.payment_create.assert_not_called()
        with self.api.get_db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM orders").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT status FROM jobs WHERE id=1").fetchone()[0], "canceled")

    def test_budget_changed_during_payout_lookup_blocks_charge(self):
        status, result = self._drift_during_lookup("UPDATE jobs SET budget_amount=30 WHERE id=1")
        self.assertEqual(status, 409, result)
        self.payment_create.assert_not_called()

    def test_application_rejected_during_payout_lookup_blocks_charge(self):
        status, result = self._drift_during_lookup("UPDATE applications SET status='rejected' WHERE id=14")
        self.assertEqual(status, 409, result)
        self.payment_create.assert_not_called()

    def test_payout_binding_changed_during_lookup_blocks_charge(self):
        status, result = self._drift_during_lookup(
            "UPDATE worker_profiles SET payout_account_id='acct_replaced' WHERE user_id=1"
        )
        self.assertEqual(status, 409, result)
        self.payment_create.assert_not_called()

    def test_worker_banned_during_lookup_blocks_charge(self):
        status, result = self._drift_during_lookup("UPDATE users SET is_banned=1 WHERE id=1")
        self.assertEqual(status, 409, result)
        self.payment_create.assert_not_called()

    def test_new_application_during_lookup_does_not_block_hire(self):
        # open -> reviewing on another applicant's submission is benign drift.
        with self.api.get_db() as db:
            db.execute("INSERT INTO users (id,email,name,password_hash) VALUES (4,'w4@example.com','W4','x')")
            db.commit()
        status, result = self._drift_during_lookup(
            "INSERT INTO applications (id,job_id,worker_id,status) VALUES (30,1,4,'pending')"
        )
        self.assertEqual(status, 201, result)
        with self.api.get_db() as db:
            self.assertEqual(
                dict(db.execute("SELECT id,status FROM applications WHERE job_id=1").fetchall()),
                {14: "accepted", 16: "rejected", 30: "rejected"},
            )

    def test_worker_banned_after_hold_commit_does_not_activate_hire(self):
        real_commit = self.api._commit_funding_attempt

        def commit_then_ban(db, attempt, processor_intent_id):
            real_commit(db, attempt, processor_intent_id)
            writer = sqlite3.connect(self.api._get_db_path())
            try:
                writer.execute("UPDATE users SET is_banned=1 WHERE id=1")
                writer.commit()
            finally:
                writer.close()

        self.set_account_retrieve(fixtures.ready_connect_account)
        with mock.patch.object(self.api, "_commit_funding_attempt", side_effect=commit_then_ban):
            status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)

        def durable_state():
            with self.api.get_db() as db:
                return (
                    db.execute("SELECT status FROM jobs WHERE id=1").fetchone()[0],
                    db.execute("SELECT status FROM applications WHERE id=14").fetchone()[0],
                    db.execute("SELECT status FROM milestones").fetchone()[0],
                    db.execute("SELECT status FROM escrow_holds").fetchone()[0],
                    db.execute("SELECT COUNT(*) FROM notifications WHERE type='job_hired'").fetchone()[0],
                )

        self.assertEqual(durable_state(), ("open", "pending", "pending", "held", 0))
        # Exact retry stays closed while the worker is ineligible, with no new charge.
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(durable_state(), ("open", "pending", "pending", "held", 0))

    def _funded_hire_with_post_commit_change(self, sql):
        """Run a hire whose funding commits, then apply `sql` from another connection."""
        real_commit = self.api._commit_funding_attempt

        def commit_then_change(db, attempt, processor_intent_id):
            real_commit(db, attempt, processor_intent_id)
            writer = sqlite3.connect(self.api._get_db_path())
            try:
                writer.execute(sql)
                writer.commit()
            finally:
                writer.close()

        self.set_account_retrieve(fixtures.ready_connect_account)
        with mock.patch.object(self.api, "_commit_funding_attempt", side_effect=commit_then_change):
            return self.hire_job_one()

    def _funded_but_unactivated_state(self):
        with self.api.get_db() as db:
            return (
                db.execute("SELECT status FROM jobs WHERE id=1").fetchone()[0],
                db.execute("SELECT status FROM applications WHERE id=14").fetchone()[0],
                db.execute("SELECT status FROM milestones").fetchone()[0],
                db.execute("SELECT status FROM escrow_holds").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM notifications WHERE type='job_hired'").fetchone()[0],
            )

    def test_payout_binding_removed_after_hold_commit_does_not_activate_hire(self):
        # Reviewer reproducer (PR #149 NO-GO): binding cleared after the hold commits.
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE worker_profiles SET payout_account_id=NULL,payout_method='pending_setup' WHERE user_id=1"
        )
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(self._funded_but_unactivated_state(), ("open", "pending", "pending", "held", 0))
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(self._funded_but_unactivated_state(), ("open", "pending", "pending", "held", 0))

    def test_payout_binding_swapped_after_hold_commit_does_not_activate_hire(self):
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE worker_profiles SET payout_account_id='acct_swapped_in' WHERE user_id=1"
        )
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(self._funded_but_unactivated_state(), ("open", "pending", "pending", "held", 0))
        # Exact retry must not activate against the swapped account either.
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertEqual(self._funded_but_unactivated_state(), ("open", "pending", "pending", "held", 0))

    def _install_admin_and_refund_mocks(self):
        from types import SimpleNamespace
        import stripe as stripe_sdk

        with self.api.get_db() as db:
            db.execute(
                "INSERT INTO users (id,email,name,password_hash,is_admin) VALUES (9,'admin@example.com','Admin',?,1)",
                [self.api.hash_password("correct horse")],
            )
            db.execute("INSERT INTO sessions (user_id,token,expires_at) VALUES (9,'tok-admin',datetime('now','+1 day'))")
            db.commit()
        refunds = []

        def create_refund(**kwargs):
            refunds.append(kwargs)
            evidence = {
                "id": f"re_{len(refunds)}", "payment_intent": kwargs["payment_intent"],
                "amount": kwargs["amount"], "currency": "usd",
                "metadata": kwargs["metadata"], "status": "succeeded",
            }
            refund_api.retrieve.return_value = evidence
            return evidence

        refund_api = SimpleNamespace(
            create=mock.Mock(side_effect=create_refund), retrieve=mock.Mock(),
            list=mock.Mock(return_value={"data": []}),
        )
        self.api.stripe = SimpleNamespace(
            PaymentIntent=self.api.stripe.PaymentIntent, Account=self.api.stripe.Account,
            Refund=refund_api, Webhook=SimpleNamespace(construct_event=mock.Mock()),
            StripeError=stripe_sdk.StripeError, APIConnectionError=stripe_sdk.APIConnectionError,
            InvalidRequestError=stripe_sdk.InvalidRequestError,
        )
        self.api.STRIPE_ERROR = stripe_sdk.StripeError
        return refunds

    def _dispute_and_admin_refund(self, order_id):
        status, dispute = self.request("POST", f"/orders/{order_id}/dispute", payload={"reason": "Hire never started"})
        self.assertEqual(status, 200, dispute)
        return self.request("POST", "/admin/resolve-dispute", token="tok-admin", payload={
            "order_id": order_id, "resolution": "refund_to_employer", "admin_password": "correct horse",
        })

    def test_never_activated_hire_refunds_the_full_charge_including_fees(self):
        # Billy 2026-09-25: a buyer whose hire never started gets everything back.
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE users SET is_banned=1 WHERE id=1"
        )
        self.assertEqual(status, 409, result)
        with self.api.get_db() as db:
            order_id = db.execute("SELECT id FROM orders").fetchone()[0]
            hold = db.execute(
                "SELECT base_amount_cents,charged_total_cents,stripe_payment_intent_id FROM escrow_holds"
            ).fetchone()
        self.assertEqual((hold["base_amount_cents"], hold["charged_total_cents"]), (2500, 2600))
        refunds = self._install_admin_and_refund_mocks()

        status, resolved = self._dispute_and_admin_refund(order_id)
        self.assertEqual(status, 200, resolved)
        self.assertEqual(resolved["status"], "succeeded")
        self.assertEqual(resolved["refund_scope"], "full_charge")
        self.assertEqual(resolved["amount_cents"], 2600)
        self.assertEqual(len(refunds), 1)
        self.assertEqual(refunds[0]["payment_intent"], hold["stripe_payment_intent_id"])
        self.assertEqual(refunds[0]["amount"], 2600)
        with self.api.get_db() as db:
            self.assertEqual(db.execute("SELECT amount_cents FROM refund_attempts").fetchone()[0], 2600)
            self.assertEqual(db.execute("SELECT status FROM escrow_holds").fetchone()[0], "refunded")
            self.assertEqual(db.execute("SELECT status FROM orders").fetchone()[0], "canceled")
            self.assertEqual(db.execute("SELECT status FROM jobs WHERE id=1").fetchone()[0], "canceled")
            self.assertEqual(db.execute("SELECT status FROM milestones").fetchone()[0], "pending")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM platform_revenue").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM notifications WHERE type='job_hired'").fetchone()[0], 0
            )
        status, replay = self.request("POST", "/admin/resolve-dispute", token="tok-admin", payload={
            "order_id": order_id, "resolution": "refund_to_employer", "admin_password": "correct horse",
        })
        self.assertEqual(status, 200, replay)
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(replay["refund_scope"], "full_charge")
        self.assertEqual(len(refunds), 1)
        self.assertEqual(self.payment_create.call_count, 1)

    def test_activated_hire_dispute_still_refunds_task_amount_only(self):
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        order_id = result["id"]
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(order_id)
        self.assertEqual(status, 200, resolved)
        self.assertEqual(resolved["refund_scope"], "task_amount")
        self.assertEqual(resolved["amount_cents"], 2500)
        self.assertEqual([r["amount"] for r in refunds], [2500])

    def test_legacy_unbound_stranded_hire_keeps_task_amount_refund(self):
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE users SET is_banned=1 WHERE id=1"
        )
        self.assertEqual(status, 409, result)
        with self.api.get_db() as db:
            order_id = db.execute("SELECT id FROM orders").fetchone()[0]
            db.execute("UPDATE orders SET hire_payout_account_id=NULL WHERE id=?", [order_id])
            db.commit()
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(order_id)
        self.assertEqual(status, 200, resolved)
        self.assertEqual(resolved["refund_scope"], "task_amount")
        self.assertEqual([r["amount"] for r in refunds], [2500])

    def _stranded_order_id(self):
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE users SET is_banned=1 WHERE id=1"
        )
        self.assertEqual(status, 409, result)
        with self.api.get_db() as db:
            return db.execute("SELECT id FROM orders").fetchone()[0]

    def _assert_full_refund_committed(self, order_id, refunds, status, resolved):
        self.assertEqual(status, 200, resolved)
        self.assertEqual((resolved["refund_scope"], resolved["amount_cents"]), ("full_charge", 2600))
        self.assertEqual([r["amount"] for r in refunds], [2600])
        with self.api.get_db() as db:
            attempt = db.execute("SELECT status,lifecycle_status,amount_cents FROM refund_attempts").fetchone()
            self.assertEqual(tuple(attempt), ("committed", "completed", 2600))
            self.assertEqual(db.execute("SELECT status FROM escrow_holds").fetchone()[0], "refunded")

    # Independent review of PR #150 (NO-GO): buyer job edits must not shrink the refund.
    def test_buyer_cancels_unactivated_job_before_dispute_still_gets_full_refund(self):
        order_id = self._stranded_order_id()
        self.assertEqual(self.request("DELETE", "/jobs/1")[0], 200)
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(order_id)
        self._assert_full_refund_committed(order_id, refunds, status, resolved)

    def test_legacy_unactivated_job_hired_before_dispute_still_gets_full_refund(self):
        order_id = self._stranded_order_id()
        # A historical or repaired status must not turn an unactivated hire
        # into a partial refund. The public edit route cannot set status now.
        self.assertEqual(self.request("PUT", "/jobs/1", payload={"status": "hired"})[0], 400)
        with self.api.get_db() as db:
            db.execute("UPDATE jobs SET status='hired' WHERE id=1")
            db.commit()
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(order_id)
        self._assert_full_refund_committed(order_id, refunds, status, resolved)

    def test_buyer_cancel_during_processor_refund_still_settles_full_refund(self):
        order_id = self._stranded_order_id()
        refunds = self._install_admin_and_refund_mocks()
        real_create = self.api.stripe.Refund.create.side_effect

        def refund_then_cancel(**kwargs):
            evidence = real_create(**kwargs)
            cancel_status, cancel_body = self.request("DELETE", "/jobs/1")
            self.assertEqual(cancel_status, 200, cancel_body)
            return evidence

        self.api.stripe.Refund.create.side_effect = refund_then_cancel
        status, resolved = self._dispute_and_admin_refund(order_id)
        self._assert_full_refund_committed(order_id, refunds, status, resolved)

    def test_activated_hire_with_recorded_hire_audit_never_gets_full_refund(self):
        order_id = self._stranded_order_id()
        # Evidence that a hire activated is permanent even if lifecycle rows are later disturbed.
        with self.api.get_db() as db:
            self.api.audit(db, 2, "hire_worker", "order", order_id, {"job_id": 1, "worker_id": 1})
            db.commit()
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(order_id)
        self.assertEqual(status, 200, resolved)
        self.assertEqual((resolved["refund_scope"], resolved["amount_cents"]), ("task_amount", 2500))
        self.assertEqual([r["amount"] for r in refunds], [2500])

    def test_activated_hire_cannot_be_reopened_or_canceled_into_full_refund(self):
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertEqual(self.request("PUT", "/jobs/1", payload={"status": "open"})[0], 409)
        self.assertEqual(self.request("DELETE", "/jobs/1")[0], 409)
        refunds = self._install_admin_and_refund_mocks()
        status, resolved = self._dispute_and_admin_refund(result["id"])
        self.assertEqual(status, 200, resolved)
        self.assertEqual((resolved["refund_scope"], resolved["amount_cents"]), ("task_amount", 2500))
        self.assertEqual([r["amount"] for r in refunds], [2500])

    def test_stranded_hire_blocks_a_second_charge_on_the_same_job(self):
        self._stranded_order_id()
        with self.api.get_db() as db:
            db.execute("UPDATE users SET is_banned=0 WHERE id=1")
            db.commit()
        before = self.payment_create.call_count
        status, result = self.request("POST", "/jobs/1/hire", payload={"application_id": 16})
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, before)
        with self.api.get_db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM orders WHERE job_id=1").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM escrow_holds").fetchone()[0], 1)

    def test_full_refund_processor_amount_mismatch_freezes_for_manual_review(self):
        status, result = self._funded_hire_with_post_commit_change(
            "UPDATE users SET is_banned=1 WHERE id=1"
        )
        self.assertEqual(status, 409, result)
        with self.api.get_db() as db:
            order_id = db.execute("SELECT id FROM orders").fetchone()[0]
        refunds = self._install_admin_and_refund_mocks()
        real_create = self.api.stripe.Refund.create.side_effect

        def short_refund(**kwargs):
            evidence = real_create(**kwargs)
            evidence = {**evidence, "amount": 2500}
            self.api.stripe.Refund.retrieve.return_value = evidence
            return evidence

        self.api.stripe.Refund.create.side_effect = short_refund
        status, resolved = self._dispute_and_admin_refund(order_id)
        self.assertNotEqual(status, 200, resolved)
        with self.api.get_db() as db:
            attempt = db.execute("SELECT status,lifecycle_status,error_code FROM refund_attempts").fetchone()
            self.assertEqual(attempt["lifecycle_status"], "manual_review")
            self.assertEqual(db.execute("SELECT status FROM escrow_holds").fetchone()[0], "held")
        self.assertEqual(len(refunds), 1)

    def test_pending_admin_payout_reset_blocks_new_hire_before_charge(self):
        with self.api.get_db() as db:
            db.execute(
                """INSERT INTO payment_setup_operations
                   (operation_key,operation_kind,user_id,request_fingerprint,request_binding_json,
                    processor_idempotency_key,status)
                   VALUES ('reset:1','admin_payout_binding_reset',1,'fp','{}','reset:1:v1','unknown')"""
            )
            db.commit()
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.account_retrieve.assert_not_called()
        self.assert_no_hire_side_effects()

    def test_new_hire_records_the_payout_account_proven_before_charge(self):
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        with self.api.get_db() as db:
            self.assertEqual(
                db.execute("SELECT hire_payout_account_id FROM orders").fetchone()[0], "acct_live_worker"
            )

    # ── happy path and replay still hold with the new checks ──────────────
    def test_ready_worker_hire_funds_once_and_exact_retry_replays(self):
        self.set_account_retrieve(fixtures.ready_connect_account)
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(self.payment_create.call_args.kwargs["amount"], 2600)
        status, replay = self.hire_job_one()
        self.assertEqual(status, 200, replay)
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(self.payment_create.call_count, 1)
        # Exact replay of a committed hire must not depend on current payout readiness.
        self.set_account_retrieve(RuntimeError("processor unavailable"))
        status, replay = self.hire_job_one()
        self.assertEqual(status, 200, replay)
        self.assertEqual(self.payment_create.call_count, 1)

    # ── a declined card never blocks the job ──────────────────────────────
    def _stripe_error(self, name):
        kind = type(name, (self.api.STRIPE_ERROR,), {})
        return kind("processor refused")

    def _hire_with_processor_error(self, name):
        """One hire attempt that ends in this processor error; later attempts go through."""
        works = self.payment_create.side_effect
        self.payment_create.side_effect = self._stripe_error(name)
        self.set_account_retrieve(fixtures.ready_connect_account)
        outcome = self.hire_job_one()
        self.payment_create.side_effect = works
        return outcome

    def _hire_rows(self):
        with self.api.get_db() as db:
            return {
                "orders": db.execute("SELECT COUNT(*) FROM orders WHERE job_id=1").fetchone()[0],
                "milestones": db.execute("SELECT COUNT(*) FROM milestones").fetchone()[0],
                "attempts": [tuple(r) for r in db.execute(
                    "SELECT attempt_number,status FROM funding_attempts ORDER BY id")],
                "holds": [r[0] for r in db.execute("SELECT status FROM escrow_holds ORDER BY id")],
                "job": db.execute("SELECT status FROM jobs WHERE id=1").fetchone()[0],
                "application": db.execute("SELECT status FROM applications WHERE id=14").fetchone()[0],
            }

    DECLINED = {"orders": 1, "milestones": 1, "attempts": [(1, "failed")], "holds": [],
                "job": "open", "application": "pending"}

    def test_the_same_hire_works_after_a_declined_card(self):
        status, result = self._hire_with_processor_error("CardError")
        self.assertEqual(status, 402, result)
        self.assertEqual(self._hire_rows(), self.DECLINED)

        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertNotIn("idempotent_replay", result)
        self.assertEqual(self._hire_rows(), {
            "orders": 1, "milestones": 1, "attempts": [(1, "failed"), (2, "committed")], "holds": ["held"],
            "job": "hired", "application": "accepted"})
        first, second = (call.kwargs for call in self.payment_create.call_args_list)
        self.assertEqual((first["amount"], second["amount"]), (2600, 2600))
        self.assertNotEqual(first["idempotency_key"], second["idempotency_key"])

        status, replay = self.hire_job_one()
        self.assertEqual(status, 200, replay)
        self.assertEqual(self.payment_create.call_count, 2)

    def test_a_card_can_be_declined_more_than_once(self):
        for number in (1, 2, 3):
            status, result = self._hire_with_processor_error("CardError")
            self.assertEqual(status, 402, result)
            self.assertEqual(self._hire_rows()["attempts"], [(n, "failed") for n in range(1, number + 1)])
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertEqual(self._hire_rows()["holds"], ["held"])

    def test_an_unclear_outcome_is_never_charged_again(self):
        status, result = self._hire_with_processor_error("APIConnectionError")
        self.assertEqual(status, 409, result)
        before = self._hire_rows()
        self.assertEqual(before["attempts"], [(1, "unknown")])
        status, result = self.hire_job_one()
        self.assertEqual(status, 409, result)
        self.assertEqual(self.payment_create.call_count, 1)
        self.assertEqual(self._hire_rows(), before)

    def _refused_after_decline(self, sql=None, payload=None, expected=409):
        self._hire_with_processor_error("CardError")
        if sql:
            with self.api.get_db() as db:
                db.execute(sql)
                db.commit()
        calls = self.payment_create.call_count
        status, result = self.request("POST", "/jobs/1/hire", payload=payload) if payload else self.hire_job_one()
        self.assertEqual(status, expected, result)
        self.assertEqual(self.payment_create.call_count, calls)
        rows = self._hire_rows()
        self.assertEqual((rows["orders"], rows["attempts"], rows["holds"]), (1, [(1, "failed")], []))

    def test_retry_with_another_worker_is_not_charged(self):
        self._refused_after_decline(payload={
            "application_id": 16, "milestones": [{"description": "Delivery", "amount": 25}]})

    def test_retry_with_a_changed_budget_is_not_charged(self):
        self._refused_after_decline("UPDATE jobs SET budget_amount=30 WHERE id=1")

    def test_retry_with_a_changed_fee_is_not_charged(self):
        self._refused_after_decline("UPDATE jobs SET category='gpu_work' WHERE id=1")

    def test_retry_after_the_worker_changed_payout_account_is_not_charged(self):
        self._refused_after_decline("UPDATE worker_profiles SET payout_account_id='acct_replaced' WHERE user_id=1")

    def test_retry_for_a_suspended_worker_is_not_charged(self):
        self._refused_after_decline("UPDATE users SET is_suspended=1 WHERE id=1")

    def test_retry_on_a_canceled_job_is_not_charged(self):
        self._refused_after_decline("UPDATE jobs SET status='canceled' WHERE id=1")

    def test_retry_without_a_card_is_not_charged(self):
        self._refused_after_decline("UPDATE employer_profiles SET payment_method_id=NULL WHERE user_id=2", expected=402)

    def test_retry_waits_while_hiring_is_paused(self):
        self._hire_with_processor_error("CardError")
        self.api.JOB_HIRING_ENABLED = False
        status, result = self.hire_job_one()
        self.assertEqual(status, 503, result)
        self.assertEqual(self.payment_create.call_count, 1)

    def _write(self, sql):
        writer = sqlite3.connect(self.api._get_db_path())
        try:
            writer.execute(sql)
            writer.commit()
        finally:
            writer.close()

    def _assert_retry_left_uncharged(self, outcome):
        self.assertEqual(outcome[0], 409, outcome[1])
        self.assertEqual(self.payment_create.call_count, 1)
        rows = self._hire_rows()
        self.assertEqual((rows["attempts"], rows["holds"]), ([(1, "failed")], []))

    def test_job_edited_just_before_the_retry_is_not_charged(self):
        for change in ("budget_amount=30", "budget_type='hourly'"):
            with self.subTest(change=change):
                self.tearDown()
                self.setUp()
                self._hire_with_processor_error("CardError")
                real, changed = self.api._job_hire_new_operation_snapshot, []

                def edit_first(*args):
                    if not changed:
                        changed.append(True)
                        self._write(f"UPDATE jobs SET {change} WHERE id=1")
                    return real(*args)

                with mock.patch.object(self.api, "_job_hire_new_operation_snapshot", edit_first):
                    self._assert_retry_left_uncharged(self.hire_job_one())
                self.assertTrue(changed)

    def test_order_changed_during_the_payout_lookup_is_not_charged(self):
        for change in ("status='canceled'", "hire_payout_account_id='acct_other'"):
            with self.subTest(change=change):
                self.tearDown()
                self.setUp()
                self._hire_with_processor_error("CardError")

                def change_then_ready(account_id):
                    self._write(f"UPDATE orders SET {change} WHERE job_id=1")
                    return fixtures.ready_connect_account(account_id)

                self.set_account_retrieve(change_then_ready)
                self._assert_retry_left_uncharged(self.hire_job_one())

    def test_hire_finished_in_another_tab_during_the_lookup_is_not_charged_twice(self):
        self._hire_with_processor_error("CardError")
        other = []

        def finish_elsewhere(account_id):
            if not other:
                other.append(None)
                other[0] = self.hire_job_one()[0]
            return fixtures.ready_connect_account(account_id)

        self.set_account_retrieve(finish_elsewhere)
        status, result = self.hire_job_one()
        self.assertEqual(other, [201])
        self.assertIn(status, (200, 201), result)
        self.assertEqual(self.payment_create.call_count, 2)
        self.assertEqual(self._hire_rows()["holds"], ["held"])

    def test_two_retries_at_once_charge_once(self):
        self._hire_with_processor_error("CardError")
        works, second = self.payment_create.side_effect, []

        def retry_during_the_charge(**kwargs):
            self.payment_create.side_effect = works
            second.append(self.hire_job_one()[0])
            return works(**kwargs)

        self.payment_create.side_effect = retry_during_the_charge
        status, result = self.hire_job_one()
        self.assertEqual(status, 201, result)
        self.assertEqual(second, [409])
        self.assertEqual(self.payment_create.call_count, 2)
        self.assertEqual(self._hire_rows()["attempts"], [(1, "failed"), (2, "committed")])
        self.assertEqual(self._hire_rows()["holds"], ["held"])

    # ── applicant list tells the buyer who can actually be hired ──────────
    def test_applicant_list_exposes_payout_ready_boolean_without_account_details(self):
        with self.api.get_db() as db:
            db.execute("UPDATE worker_profiles SET payout_method='stripe_connect_pending' WHERE user_id=3")
            db.commit()
        status, result = self.request("GET", "/jobs/1/applications")
        self.assertEqual(status, 200, result)
        apps = result if isinstance(result, list) else result["applications"]
        readiness = {a["id"]: a["worker_payout_ready"] for a in apps}
        self.assertEqual(readiness, {14: True, 16: False})
        for app in apps:
            self.assertNotIn("payout_account_id", app)
            self.assertNotIn("payout_method", app)
            self.assertIs(type(app["worker_payout_ready"]), bool)


if __name__ == "__main__":
    unittest.main()
