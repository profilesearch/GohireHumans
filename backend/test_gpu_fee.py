"""GPU work has its own cost-recovery fee (3.25% + $2.63). Everything else keeps 1% + 3%.

The fee comes from the stored category, is frozen on the order, and is charged only when the
buyer has confirmed the exact total. Processor responses are offline fixtures.
"""
import sqlite3
import unittest
from types import SimpleNamespace
from unittest import mock

import stripe as stripe_sdk

import test_job_hiring_release as hiring
import test_transaction_lifecycle_regressions as fixtures


class GpuFeeTests(unittest.TestCase):
    setUp = fixtures.TransactionLifecycleRegressionTests.setUp
    tearDown = fixtures.TransactionLifecycleRegressionTests.tearDown
    _seed = fixtures.TransactionLifecycleRegressionTests._seed
    request = fixtures.TransactionLifecycleRegressionTests.request
    _refund_mocks = hiring.JobHiringReleaseTests._install_admin_and_refund_mocks
    _refund = hiring.JobHiringReleaseTests._dispute_and_admin_refund

    def sql(self, statement, params=()):
        with self.api.get_db() as db:
            rows = db.execute(statement, params).fetchall()
            db.commit()
            return rows

    def gpu_job(self, budget, job_id=1):
        self.sql("UPDATE jobs SET category='gpu_work',budget_amount=? WHERE id=?", [budget, job_id])

    def hire(self, budget, expected=None, job_id=1, application_id=14, milestones=None):
        payload = {"application_id": application_id,
                   "milestones": milestones or [{"description": "Delivery", "amount": budget}]}
        if expected is not None:
            payload["expected_total_cents"] = expected
        return self.request("POST", f"/jobs/{job_id}/hire", payload=payload)

    def finish(self, order_id):
        """Worker submits, buyer approves; returns the approve response and the transfer calls."""
        transfer = mock.Mock(side_effect=lambda **kw: SimpleNamespace(
            id="tr_gpu", amount=kw["amount"], currency=kw["currency"],
            destination=kw["destination"], metadata=kw["metadata"]))
        self.api.stripe = SimpleNamespace(
            PaymentIntent=self.api.stripe.PaymentIntent, Account=self.api.stripe.Account,
            Transfer=SimpleNamespace(create=transfer), StripeError=stripe_sdk.StripeError,
            APIConnectionError=stripe_sdk.APIConnectionError, InvalidRequestError=stripe_sdk.InvalidRequestError)
        self.api.STRIPE_ERROR = stripe_sdk.StripeError
        status, body = self.request("POST", f"/orders/{order_id}/submit", token="tok-worker", payload={"notes": "Files"})
        self.assertEqual(status, 200, body)
        return self.request("POST", f"/orders/{order_id}/approve"), transfer

    # The fee itself
    def test_fee_table(self):
        for payout, fee in ((15, 312), (50, 426), (100, 588), (300, 1238), (500, 1888), (1000, 3513)):
            with self.subTest(payout=payout):
                gpu = self.api.buyer_charge_breakdown_cents(payout, self.api.GPU_FEE_POLICY)
                self.assertEqual((gpu["platform_fee_cents"], gpu["processing_fee_cents"]), (0, fee))
                self.assertEqual(gpu["total_cents"], payout * 100 + fee)
                usual = self.api.buyer_charge_breakdown_cents(payout)
                self.assertEqual((usual["platform_fee_cents"], usual["processing_fee_cents"]), (payout, payout * 3))

    def test_fee_covers_the_estimated_cost_and_no_more_than_six_cents_above_it_up_to_1000(self):
        for cents in range(100, 100001, 37):
            fee = self.api.buyer_charge_breakdown_cents(cents / 100, self.api.GPU_FEE_POLICY)["processing_fee_cents"]
            cost = 0.029 * (cents + fee) + 30 + 200 + 0.0025 * cents + 25
            self.assertTrue(-0.5 <= fee - cost <= 7, (cents, fee, cost))

    def test_usual_fee_fingerprint_is_the_one_paid_orders_were_stored_with(self):
        # Computed by the code live before GPU fees existed; a change here would strand paid orders.
        self.assertEqual(self.api.funding_request_fingerprint(
            "milestone:7", 2, 5, 7, self.api.buyer_charge_breakdown_cents(25)),
            "7787089351066fd7386dac8c3fceb537df3f14ec2e7b2b110d1a889622684832")

    # Hiring for a job
    def test_small_gpu_job_charges_the_gpu_fee_and_pays_the_worker_in_full(self):
        self.gpu_job(25)
        status, order = self.hire(25, 2844)
        self.assertEqual(status, 201, order)
        self.assertEqual(self.payment_create.call_args.kwargs["amount"], 2844)
        hold = self.sql("SELECT * FROM escrow_holds")[0]
        self.assertEqual((hold["base_amount_cents"], hold["platform_fee_cents"], hold["processing_fee_cents"],
                          hold["charged_total_cents"], hold["fee_policy_version"]),
                         (2500, 0, 344, 2844, "gpu-cost-recovery-v1"))
        self.sql("UPDATE jobs SET category='testing' WHERE id=1")  # the price agreed stays the price
        (status, done), transfer = self.finish(order["id"])
        self.assertEqual(status, 200, done)
        self.assertEqual((done["worker_payout"], done["platform_fee"]), (25, 0))
        self.assertEqual([call.kwargs["amount"] for call in transfer.call_args_list], [2500])
        self.assertEqual([row["fee_amount"] for row in self.sql("SELECT fee_amount FROM platform_revenue")], [0])
        self.assertEqual(self.payment_create.call_count, 1)

    def test_large_gpu_job_pays_less_than_the_usual_fee(self):
        self.gpu_job(1000)
        status, order = self.hire(1000, 103513)
        self.assertEqual(status, 201, order)
        self.assertEqual(self.payment_create.call_args.kwargs["amount"], 103513)

    def test_other_jobs_keep_the_usual_fee_even_if_moved_to_gpu_afterwards(self):
        status, order = self.hire(25)
        self.assertEqual(status, 201, order)
        self.assertEqual(self.payment_create.call_args.kwargs["amount"], 2600)
        self.sql("UPDATE jobs SET category='gpu_work' WHERE id=1")
        (status, done), _ = self.finish(order["id"])
        self.assertEqual(status, 200, done)
        self.assertEqual((done["worker_payout"], done["platform_fee"]), (25, 0.25))
        self.assertEqual([row["fee_amount"] for row in self.sql("SELECT fee_amount FROM platform_revenue")], [0.25])

    def test_gpu_hire_needs_the_exact_total_and_one_payment(self):
        self.gpu_job(25)
        for expected in (None, 2600, 2843, "2844", 2844.0, True):
            with self.subTest(expected=expected):
                status, body = self.hire(25, expected)
                self.assertEqual((status, body["code"]), (409, "gpu_total_not_confirmed"))
                self.assertIn("$28.44", body["error"])
        status, body = self.hire(25, 2844, milestones=[{"amount": 10}, {"amount": 15}])
        self.assertEqual((status, body["code"]), (409, "gpu_total_not_confirmed"))
        self.assertIn("one payment", body["error"])
        status, body = self.hire(25, 2844, milestones=[{"amount": 100}])  # confirmed one amount, sent another
        self.assertEqual(status, 400, body)
        self.payment_create.assert_not_called()
        self.assertEqual(self.sql("SELECT COUNT(*) FROM orders")[0][0], 0)

    def test_a_confirmed_total_is_binding_after_the_job_leaves_the_gpu_category(self):
        self.gpu_job(500)
        self.sql("UPDATE jobs SET category='testing' WHERE id=1")  # changed while the dialog showed $518.88
        status, body = self.hire(500, 51888)
        self.assertEqual((status, body["code"]), (409, "total_changed"))
        self.assertIn("$520.00", body["error"])
        self.payment_create.assert_not_called()
        self.assertEqual(self.sql("SELECT COUNT(*) FROM orders")[0][0], 0)
        self.assertEqual(self.hire(500, 52000)[0], 201)

    def test_a_confirmed_total_counts_every_milestone_payment(self):
        # Each milestone is its own card payment, so its fees round on their own: 2 x $10.93, not $21.84.
        self.sql("UPDATE jobs SET budget_amount=21 WHERE id=1")
        parts = [{"amount": 10.5}, {"amount": 10.5}]
        self.assertEqual(self.hire(21, 2184, milestones=parts)[1]["code"], "total_changed")
        self.payment_create.assert_not_called()
        self.assertEqual(self.hire(21, 2186, milestones=parts)[0], 201)

    def test_an_order_with_an_unreadable_fee_policy_is_never_charged_or_paid_out(self):
        order = self.hire(25)[1]
        for policy in ("", "gpu-cost-recovery-v9"):
            self.sql("UPDATE orders SET fee_policy_version=? WHERE id=?", [policy, order["id"]])
            with self.api.get_db() as db, self.assertRaises(self.api.FundingReconciliationRequired):
                self.api.order_fee_policy(db, order["id"])
        with self.api.get_db() as db, self.assertRaises(self.api.FundingReconciliationRequired):
            self.api.order_fee_policy(db, 999)

    def test_repeating_a_gpu_hire_never_charges_twice(self):
        self.gpu_job(25)
        first = self.hire(25, 2844)[1]
        self.sql("UPDATE jobs SET category='testing' WHERE id=1")
        status, again = self.hire(25, 2844)
        self.assertEqual((status, again["id"]), (200, first["id"]))
        self.assertEqual(self.payment_create.call_count, 1)

    # Refunds use the frozen fee
    def test_started_gpu_hire_refunds_the_job_amount(self):
        self.gpu_job(25)
        order = self.hire(25, 2844)[1]
        refunds = self._refund_mocks()
        status, body = self._refund(order["id"])
        self.assertEqual((status, body["amount_cents"]), (200, 2500))
        self.assertEqual([r["amount"] for r in refunds], [2500])

    def test_gpu_hire_that_never_started_refunds_everything(self):
        self.gpu_job(25)
        original = self.payment_create.side_effect

        def ban_after_charge(**kwargs):
            result = original(**kwargs)
            with sqlite3.connect(self.api._get_db_path(), timeout=1) as other:
                other.execute("UPDATE users SET is_banned=1 WHERE id=1")
            return result

        self.payment_create.side_effect = ban_after_charge
        status, body = self.hire(25, 2844)
        self.assertEqual(status, 409, body)
        order_id = self.sql("SELECT id FROM orders")[0][0]
        refunds = self._refund_mocks()
        status, body = self._refund(order_id)
        self.assertEqual((status, body["amount_cents"]), (200, 2844))
        self.assertEqual([r["amount"] for r in refunds], [2844])

    # Services
    def gpu_service(self, price=100):
        self.sql("UPDATE services SET category='gpu_work',pricing_type='fixed',price=?,delivery_time_days=3 WHERE id=1", [price])

    def test_gpu_service_order_uses_the_quoted_gpu_fee(self):
        self.gpu_service()
        status, quote = self.request("GET", "/services/1/quote")
        self.assertEqual(status, 200, quote)
        self.assertEqual((quote["platform_fee_cents"], quote["processing_fee_cents"], quote["total_charge_cents"],
                          quote["fee_policy_version"]), (0, 588, 10588, "gpu-cost-recovery-v1"))
        body = {"idempotency_key": "gpu-service-order-0001"}
        status, refused = self.request("POST", "/services/1/order", payload=body)
        self.assertEqual((status, refused["code"]), (409, "gpu_total_not_confirmed"))
        self.payment_create.assert_not_called()
        body["quote_token"] = quote["quote_token"]
        status, order = self.request("POST", "/services/1/order", payload=body)
        self.assertEqual(status, 201, order)
        self.assertEqual(self.payment_create.call_args.kwargs["amount"], 10588)
        self.sql("UPDATE services SET category='testing' WHERE id=1")
        status, replay = self.request("POST", "/services/1/order", payload=body)
        self.assertEqual((status, replay["id"]), (200, order["id"]))
        self.assertEqual(self.payment_create.call_count, 1)
        (status, done), transfer = self.finish(order["id"])
        self.assertEqual((status, done["worker_payout"], done["platform_fee"]), (200, 100, 0))
        self.assertEqual([call.kwargs["amount"] for call in transfer.call_args_list], [10000])

    def test_quote_made_before_a_category_change_is_refused(self):
        self.gpu_service()
        token = self.request("GET", "/services/1/quote")[1]["quote_token"]
        self.sql("UPDATE services SET category='testing' WHERE id=1")
        status, body = self.request("POST", "/services/1/order", payload={
            "idempotency_key": "gpu-service-order-0002", "quote_token": token})
        self.assertEqual((status, body["code"]), (409, "service_quote_changed"))
        self.payment_create.assert_not_called()

    def test_gpu_work_is_fixed_price_only(self):
        base = {"title": "GPU rendering", "description": "Finished frames", "category": "gpu_work"}
        for extra in ({"pricing_type": "hourly", "hourly_rate": 5}, {"pricing_type": "custom"}):
            status, body = self.request("POST", "/services", token="tok-worker", payload={**base, **extra})
            self.assertEqual(status, 400, body)
            self.assertIn("one fixed price", body["error"])
        status, body = self.request("POST", "/services", token="tok-worker", payload={**base, "price": 50})
        self.assertEqual(status, 201, body)
        status, body = self.request("PUT", "/services/1", token="tok-worker", payload={"category": "gpu_work"})
        self.assertEqual(status, 400, body)  # service 1 has custom pricing
        self.assertIn("one fixed price", body["error"])
        status, body = self.request("PUT", "/jobs/4", payload={"category": "gpu_work"})
        self.assertEqual(status, 400, body)  # job 4 is hourly
        self.assertIn("one fixed price", body["error"])

    def test_public_pricing_names_the_exception(self):
        status, info = self.request("GET", "/pricing/info", token="")
        self.assertEqual((status, info["total_buyer_fee_rate"]), (200, 0.04))
        gpu = info["category_fees"]["gpu_work"]
        self.assertEqual((gpu["processing_bps"], gpu["processing_fixed_cents"], gpu["example_total_cents"]), (325, 263, 10588))

    def test_an_older_database_gains_the_column_and_keeps_the_usual_fee(self):
        order = self.hire(25)[1]
        with sqlite3.connect(self.api._get_db_path()) as raw:
            raw.execute("ALTER TABLE orders DROP COLUMN fee_policy_version")
        self.api.init_db()
        self.assertIsNone(self.sql("SELECT fee_policy_version FROM orders")[0][0])
        (status, done), _ = self.finish(order["id"])
        self.assertEqual((status, done["platform_fee"]), (200, 0.25))


if __name__ == "__main__":
    unittest.main()
