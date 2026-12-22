"""Admin settlement through the live payout ledger, with offline Stripe fixtures."""
import os
import secrets
import sqlite3
import unittest
from types import SimpleNamespace
from unittest import mock

import stripe as stripe_sdk
import test_payout_attempt_ledger as payouts
import test_refund_dispute_ledger as refunds
import test_transaction_lifecycle_regressions as fixtures
from test_deep_audit_regressions import load_api_core
from tools import reconcile_payout_attempts as reconcile_tool


class AdminReleaseTests(unittest.TestCase):
    _seed = fixtures.TransactionLifecycleRegressionTests._seed
    request = fixtures.TransactionLifecycleRegressionTests.request
    hire_job_one = fixtures.TransactionLifecycleRegressionTests.hire_job_one
    tearDown = fixtures.TransactionLifecycleRegressionTests.tearDown
    _seed_release = payouts.PayoutAttemptLedgerTests._seed_release
    _create_refund = refunds.RefundDisputeLedgerTests._create_refund

    _fixture_setup = fixtures.TransactionLifecycleRegressionTests.setUp

    def setUp(self):
        env = mock.patch.dict(os.environ, {'GHH_ADMIN_RELEASE_TO_WORKER_ENABLED': '1'})
        env.start()
        self.addCleanup(env.stop)
        self._fixture_setup()
        self.confirmation = secrets.token_hex(16)
        with self.api.get_db() as db:
            db.execute("INSERT INTO users(id,email,name,password_hash,is_admin) VALUES (4,'admin@x','Admin',?,1)",
                       [self.api.hash_password(self.confirmation)])
            db.execute("INSERT INTO sessions(user_id,token,expires_at) VALUES(4,'admin',datetime('now','+1 day'))")
            db.execute("UPDATE services SET pricing_type='fixed',price=10 WHERE id=1")
        self.transfer = mock.Mock(side_effect=lambda **kw: fixtures.exact_transfer('tr_release', kw))
        self.api.stripe.Transfer = SimpleNamespace(create=self.transfer)
        self.intent = mock.Mock(side_effect=lambda intent_id, **kw: {
            'id': intent_id, 'status': 'succeeded',
            'latest_charge': {'disputed': False, 'refunded': False, 'amount_refunded': 0},
        })
        self.api.stripe.PaymentIntent.retrieve = self.intent
        self.retrieve = mock.Mock()
        self.refund = mock.Mock(side_effect=self._create_refund)
        self.refund_list = mock.Mock(return_value={'data': [], 'has_more': False})
        self.api.stripe.Refund = SimpleNamespace(create=self.refund, retrieve=self.retrieve, list=self.refund_list)
        self.order_id = 10

    def service(self, delivered=True, disputed=True):
        self._seed_release(10, 20, intent_id='pi_10', evidence_source='processor_create')
        with self.api.get_db() as db:
            db.execute("UPDATE orders SET service_id=1,status='in_progress' WHERE id=10")
            db.execute("UPDATE milestones SET status='in_progress' WHERE id=20")
        if delivered:
            self.submit()
        if disputed:
            self.dispute()

    def submit(self):
        status, body = self.request('POST', f'/orders/{self.order_id}/submit', 'tok-worker', {'notes': 'Delivered'})
        self.assertEqual(status, 200, body)

    def dispute(self):
        status, body = self.request('POST', f'/orders/{self.order_id}/dispute', payload={'reason': 'Review requested'})
        self.assertEqual(status, 200, body)

    def job(self):
        status, body = self.hire_job_one()
        self.assertEqual(status, 201, body)
        self.order_id = self.row('SELECT id FROM orders')[0]
        self.submit()

    def failed_approval_then_dispute(self):
        self.service(disputed=False)
        with mock.patch.object(self.api.stripe.Account, 'retrieve', return_value={'payouts_enabled': False}):
            self.assertEqual(self.request('POST', '/orders/10/approve')[0], 502)
        self.dispute()
        self.assertEqual(self.row('SELECT expected_order_status,status,lifecycle_status,manual_review_required,'
                                  'processor_transfer_id FROM payout_release_attempts'),
                         ('submitted', 'failed', 'completed', 0, None))

    def row(self, query):
        with self.api.get_db() as db:
            return tuple(db.execute(query).fetchone())

    def resolve(self, resolution='release_to_worker', token='admin', **changes):
        payload = dict(order_id=self.order_id, resolution=resolution, admin_password=self.confirmation)
        payload.update(changes)
        return self.request('POST', '/admin/resolve-dispute', token, payload)

    def assert_released_once(self, cents):
        for replay in (False, True):
            status, body = self.resolve()
            self.assertEqual(status, 200, body)
            self.assertTrue(body['ok'])
            self.assertEqual(body['resolution'], 'release_to_worker')
            self.assertEqual(body['idempotent_replay'], replay)
            self.assertEqual(body['amount_cents'], cents)
        self.transfer.assert_called_once()
        self.assertEqual(self.transfer.call_args.kwargs['amount'], cents)
        self.assertEqual(self.row('SELECT status FROM orders'), ('completed',))
        self.assertEqual(self.row('SELECT status, released_at IS NOT NULL FROM milestones'), ('approved', 1))
        self.assertEqual(self.row('SELECT status FROM escrow_holds'), ('released',))
        self.assertEqual(self.row('SELECT status,lifecycle_status FROM payout_release_attempts'), ('committed', 'completed'))
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_transfers'), (1,))
        self.assertEqual(self.row('SELECT total_orders_completed FROM worker_profiles WHERE user_id=1'), (1,))
        self.assertEqual(self.row('SELECT total_orders FROM employer_profiles'), (1,))
        self.assertEqual(self.row("SELECT COUNT(*) FROM notifications WHERE type='order_completed'"), (2,))
        self.assertEqual(self.row("SELECT COUNT(*) FROM notifications WHERE type='review_request'"), (1,))
        self.assertEqual(self.row("SELECT COUNT(*) FROM audit_log WHERE user_id=4 AND action='admin_release_to_worker'"), (1,))

    def test_disabled_unless_exact_one(self):
        self.service()
        with mock.patch.dict(os.environ):
            for value in (None, '0', 'true', 'yes', ' 1', '1 '):
                os.environ.pop('GHH_ADMIN_RELEASE_TO_WORKER_ENABLED', None)
                if value is not None:
                    os.environ['GHH_ADMIN_RELEASE_TO_WORKER_ENABLED'] = value
                api = load_api_core()
                api.stripe = self.api.stripe
                self.api = api
                self.assertEqual(self.resolve(), (503, {'error': 'Only refund_to_employer is enabled; release, split, and hourly paths remain disabled.'}))
        self.transfer.assert_not_called()

    def test_disputed_service_release_replay_and_refund_exclusion(self):
        self.service()
        self.assert_released_once(1000)
        self.assertEqual(self.row('SELECT status,resolution FROM disputes'), ('resolved_release', 'release_to_worker'))
        self.assertEqual(self.row('SELECT total_orders FROM services'), (1,))
        self.assertEqual(self.resolve('refund_to_employer')[0], 409)
        self.refund.assert_not_called()

    def test_admin_and_password_required(self):
        self.service()
        self.assertEqual(self.resolve(token='tok-employer')[0], 403)
        self.assertEqual(self.request('POST', '/admin/resolve-dispute', 'admin',
                                      {'order_id': 10, 'resolution': 'release_to_worker'})[0], 403)
        self.assertEqual(self.resolve(admin_password=secrets.token_hex(12))[0], 403)
        self.transfer.assert_not_called()

    def test_undelivered(self):
        self.service(delivered=False)
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_split_hourly_and_partial_stay_closed(self):
        self.service()
        self.assertEqual(self.resolve('split')[0], 503)
        with self.api.get_db() as db:
            db.execute("UPDATE services SET pricing_type='hourly'")
        self.assertEqual(self.resolve()[0], 503)
        with self.api.get_db() as db:
            db.execute("UPDATE services SET pricing_type='fixed'")
            db.execute("UPDATE escrow_holds SET status='partial'")
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_disputed_job(self):
        self.job()
        self.dispute()
        self.assert_released_once(2500)
        self.assertEqual(self.row('SELECT status FROM jobs WHERE id=1'), ('completed',))

    def test_job_requires_open_dispute_regardless_of_submission_date(self):
        self.job()
        with self.api.get_db() as db:
            db.execute("UPDATE orders SET submitted_at=datetime('now','-1 year')")
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()
        self.refund_list.assert_not_called()

    def test_clean_failed_approval_allows_new_disputed_attempt(self):
        self.failed_approval_then_dispute()
        self.assertEqual(self.resolve()[0], 200)
        self.transfer.assert_called_once()
        self.assertEqual(self.row('SELECT attempt_number,status,expected_order_status FROM payout_release_attempts '
                                  'WHERE attempt_number=2'), (2, 'committed', 'disputed'))
        self.assertEqual(self.row('SELECT lifecycle_status,manual_review_required FROM payout_release_attempts '
                                  'WHERE attempt_number=1'), ('completed', 0))

    def test_refund_and_release_exclude_unclean_buyer_attempts(self):
        self.failed_approval_then_dispute()
        # Model an existing dispute with a payout originally prepared before it.
        for state in [('prepared', 'pending', 0, None), ('unknown', 'manual_review', 1, None),
                      ('processor_succeeded', 'pending', 0, 'tr_one'), ('committed', 'completed', 0, 'tr_one'),
                      ('failed', 'completed', 0, 'tr_one')]:
            with self.api.get_db() as db:
                db.execute('UPDATE payout_release_attempts SET status=?,lifecycle_status=?,manual_review_required=?, '
                           'processor_transfer_id=?', state)
            with mock.patch.object(self.api, 'ADMIN_RELEASE_TO_WORKER_ENABLED', False):
                self.assertEqual(self.resolve('refund_to_employer')[0], 409, state)
            self.assertEqual(self.resolve()[0], 409, state)
            # A refusal must not flag it: that would lock the reconciliation command out.
            self.assertEqual(self.row('SELECT manual_review_required FROM payout_release_attempts'), (state[2],), state)
            self.refund.assert_not_called()
            self.transfer.assert_not_called()

    def test_failed_approval_allows_refund_even_when_flagged(self):
        self.failed_approval_then_dispute()
        with self.api.get_db() as db:
            db.execute("UPDATE payout_release_attempts SET lifecycle_status='manual_review',manual_review_required=1")
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()
        self.assertEqual(self.resolve('refund_to_employer')[0], 200)
        self.refund.assert_called_once()

    def test_refunded_service(self):
        self.service()
        self.assertEqual(self.resolve('refund_to_employer')[0], 200)
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_pending_refund(self):
        self.service()
        self.refund.side_effect = lambda **kw: dict(self._create_refund(**kw), status='pending')
        self.assertEqual(self.resolve('refund_to_employer')[0], 202)
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_ambiguous_refund(self):
        self.service()
        self.refund.side_effect = stripe_sdk.APIConnectionError('offline')
        self.assertEqual(self.resolve('refund_to_employer')[0], 202)
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_chargeback_partial_refund_or_unverified_intent_blocks_transfer(self):
        self.service()
        good = self.intent.side_effect('pi_10')
        self.intent.side_effect = None
        for overrides in ({'disputed': True}, {'amount_refunded': 1}, {'refunded': True}, {'disputed': None}):
            self.intent.return_value = dict(good, latest_charge=dict(good['latest_charge'], **overrides))
            self.assertEqual(self.resolve()[0], 409, overrides)
        for overrides in ({'status': 'processing'}, {'latest_charge': 'ch_unexpanded'}, {'id': 'pi_wrong'}):
            self.intent.return_value = dict(good, **overrides)
            self.assertEqual(self.resolve()[0], 409, overrides)
        self.intent.side_effect = stripe_sdk.APIConnectionError('offline')
        self.assertEqual(self.resolve()[0], 409)
        self.intent.assert_called_with('pi_10', expand=['latest_charge'])
        self.transfer.assert_not_called()

    def test_processor_only_refund_or_unavailable_lookup(self):
        self.service()
        self.refund_list.return_value = {'data': [{'id': 're_external'}]}
        self.assertEqual(self.resolve()[0], 409)
        self.refund_list.side_effect = stripe_sdk.APIConnectionError('offline')
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_refund_prepared_during_preflight_wins(self):
        self.service()
        def preflight(**kw):
            self.refund_list.side_effect = None
            self.refund.side_effect = stripe_sdk.APIConnectionError('offline')
            with self.api.get_db() as db:
                self.api.issue_dispute_refund(db, 10, 4)
            return {'data': []}
        self.refund_list.side_effect = preflight
        self.assertEqual(self.resolve()[0], 409)
        self.refund.assert_called_once()
        self.transfer.assert_not_called()
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_release_attempts'), (0,))

    def test_job_edits_during_transfer_do_not_strand_completion(self):
        self.job()
        self.dispute()
        def edit(**kw):
            with self.api.get_db() as db:
                db.execute("UPDATE orders SET updated_at='2030-01-01'")
                db.execute("UPDATE jobs SET budget_type='hourly' WHERE id=1")
            return fixtures.exact_transfer('tr_edit', kw)
        self.transfer.side_effect = edit
        self.assert_released_once(2500)

    def interrupt_completion(self, step='_complete_approved_order', left=('committed', 'pending')):
        self.service()
        with mock.patch.object(self.api, step, side_effect=ValueError('interrupted')):
            self.assertEqual(self.resolve()[0], 409)
        self.assertEqual(self.row('SELECT status,lifecycle_status FROM payout_release_attempts'), left)
        self.assertEqual(self.row('SELECT status FROM disputes'), ('open',))

    def finish_offline_with_switch_off(self):
        """The worker is already paid: nothing that changed since may stop the local finish."""
        with self.api.get_db() as db:
            db.execute("UPDATE services SET pricing_type='hourly'")
            db.execute("UPDATE worker_profiles SET payout_account_id=NULL")
        self.api.ADMIN_RELEASE_TO_WORKER_ENABLED = False
        self.api.init_db()
        with mock.patch.object(self.api, 'stripe') as offline:
            self.assertEqual(self.resolve('refund_to_employer')[0], 409)
            self.assertEqual(self.resolve(admin_password='wrong')[0], 403)
            self.assert_released_once(1000)
            self.assertEqual(offline.mock_calls, [])
        self.api.init_db()
        self.assertEqual(self.row('SELECT status FROM disputes'), ('resolved_release',))

    def test_resume_after_payout_commit_before_local_completion(self):
        self.interrupt_completion()
        self.finish_offline_with_switch_off()

    def test_resume_after_processor_success_before_payout_commit(self):
        self.interrupt_completion('_commit_payout_release_attempt', ('processor_succeeded', 'pending'))
        self.assertEqual(self.row('SELECT status,release_attempt_id FROM escrow_holds'), ('held', None))
        self.finish_offline_with_switch_off()

    def test_resume_after_processor_success_when_buyer_charged_back_since(self):
        self.interrupt_completion('_commit_payout_release_attempt', ('processor_succeeded', 'pending'))
        self.intent.side_effect = lambda intent_id, **kw: {
            'id': intent_id, 'status': 'succeeded',
            'latest_charge': {'disputed': True, 'refunded': False, 'amount_refunded': 0},
        }
        self.assert_released_once(1000)

    def test_processor_success_frozen_for_review_stays_frozen(self):
        self.interrupt_completion('_commit_payout_release_attempt', ('processor_succeeded', 'pending'))
        with self.api.get_db() as db:
            db.execute('UPDATE payout_release_attempts SET manual_review_required=1')
        for enabled in (True, False):
            self.api.ADMIN_RELEASE_TO_WORKER_ENABLED = enabled
            self.assertEqual(self.resolve()[0], 409)
            self.assertEqual(self.resolve('refund_to_employer')[0], 409)
        self.transfer.assert_called_once()
        self.refund.assert_not_called()
        self.assertEqual(self.row('SELECT status FROM escrow_holds'), ('held',))

    def test_two_admins_finishing_the_same_confirmed_transfer(self):
        self.interrupt_completion('_commit_payout_release_attempt', ('processor_succeeded', 'pending'))
        commit, other = self.api._commit_payout_release_attempt, []
        def overtaken(db, attempt, **kw):
            if not other:
                other.append(None)
                other[0] = self.resolve()
            return commit(db, attempt, **kw)
        with mock.patch.object(self.api, '_commit_payout_release_attempt', side_effect=overtaken):
            status, body = self.resolve()
        self.assertEqual((status, body.get('idempotent_replay')), (200, True), body)
        self.assertEqual(other[0][0], 200, other)
        self.assertEqual(self.row('SELECT status,lifecycle_status,manual_review_required FROM payout_release_attempts'),
                         ('committed', 'completed', 0))
        self.transfer.assert_called_once()

    def complete(self):
        return self.request('POST', '/orders/10/complete')[0]

    def failed_complete_then_dispute(self):
        """/complete keeps its saved operation, so a later call skips the order status check."""
        self.service(disputed=False)
        with mock.patch.object(self.api.stripe.Account, 'retrieve', return_value={'payouts_enabled': False}):
            self.assertEqual(self.complete(), 502)
        self.dispute()

    def test_repeated_complete_never_pays_an_order_being_refunded(self):
        for enabled in (True, False):
            with self.subTest(enabled=enabled):
                if not enabled:
                    self.tearDown()
                    self.setUp()
                self.service(disputed=False)
                with self.api.get_db() as db:
                    account = db.execute('SELECT payout_account_id FROM worker_profiles WHERE user_id=1').fetchone()[0]
                    db.execute('UPDATE worker_profiles SET payout_account_id=NULL WHERE user_id=1')
                self.assertEqual(self.complete(), 502)  # nothing recorded for the payout yet
                self.dispute()
                self.api.ADMIN_RELEASE_TO_WORKER_ENABLED = enabled
                self.refund.side_effect = lambda **kw: dict(self._create_refund(**kw), status='pending')
                self.assertEqual(self.resolve('refund_to_employer')[0], 202)
                with self.api.get_db() as db:
                    db.execute('UPDATE worker_profiles SET payout_account_id=? WHERE user_id=1', [account])
                self.assertEqual(self.complete(), 502)
                self.refund.assert_called_once()
                self.transfer.assert_not_called()

    def test_repeated_complete_cannot_freeze_a_paid_release(self):
        self.failed_complete_then_dispute()
        with mock.patch.object(self.api, '_commit_payout_release_attempt', side_effect=ValueError('interrupted')):
            self.assertEqual(self.resolve()[0], 409)
        self.api.ADMIN_RELEASE_TO_WORKER_ENABLED = False
        self.assertEqual(self.complete(), 502)
        self.assertEqual(self.resolve()[0], 200)
        self.assertEqual(self.complete(), 502)
        self.assertEqual(self.resolve()[1].get('idempotent_replay'), True)
        self.transfer.assert_called_once()

    def test_admin_retry_does_not_freeze_a_payout_still_in_flight(self):
        self.service()
        with mock.patch.object(self.api, '_record_payout_processor_success', side_effect=ValueError('database is locked')):
            self.assertEqual(self.resolve()[0], 409)
        with self.api.get_db() as db:
            db.execute("UPDATE worker_profiles SET payout_account_id='acct_live_changed'")
        self.assertEqual(self.resolve()[0], 409)
        self.assertEqual(self.row('SELECT status,manual_review_required FROM payout_release_attempts'), ('prepared', 0))
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_release_conflict_evidence'), (0,))
        self.transfer.assert_called_once()

    def test_other_obligations_or_amounts_refuse_release(self):
        self.service()
        for change, undo in (
            ("INSERT INTO milestones(id,order_id,title,amount,sequence,status) VALUES(77,10,'Later',5,2,'pending')",
             'DELETE FROM milestones WHERE id=77'),
            ("INSERT INTO escrow_holds(id,order_id,amount,status) VALUES(77,10,5,'released')", 'DELETE FROM escrow_holds WHERE id=77'),
            ('UPDATE orders SET total_amount=11', 'UPDATE orders SET total_amount=10'),
            ('UPDATE milestones SET amount=11', 'UPDATE milestones SET amount=10'),
        ):
            with self.api.get_db() as db:
                db.execute(change)
            self.assertEqual(self.resolve()[0], 409, change)
            with self.api.get_db() as db:
                db.execute(undo)
        self.transfer.assert_not_called()

    def test_buyer_payout_still_freezes_when_the_account_changes_during_the_transfer(self):
        self.service(disputed=False)
        def moved(**kw):
            with self.api.get_db() as db:
                db.execute("UPDATE worker_profiles SET payout_account_id='acct_live_changed'")
            return fixtures.exact_transfer('tr_moved', kw)
        self.transfer.side_effect = moved
        self.assertEqual(self.request('POST', '/orders/10/approve')[0], 502)
        self.assertEqual(self.row('SELECT manual_review_required FROM payout_release_attempts'), (1,))
        self.assertEqual(self.row('SELECT status FROM escrow_holds'), ('held',))

    def test_committed_retry_requires_same_dispute(self):
        self.interrupt_completion()
        with self.api.get_db() as db:
            db.execute('UPDATE disputes SET id=id+1')
        self.assertEqual(self.resolve()[0], 409)
        self.assertEqual(self.row('SELECT status FROM disputes'), ('open',))
        self.transfer.assert_called_once()

    def test_provenance_required(self):
        self.service()
        with self.api.get_db() as db:
            db.execute("UPDATE escrow_holds SET stripe_payment_intent_id='pi_unrelated'")
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_fresh_off_database_is_refund_only(self):
        with sqlite3.connect(':memory:') as db:
            db.row_factory = sqlite3.Row
            with mock.patch.object(self.api, 'ADMIN_RELEASE_TO_WORKER_ENABLED', False):
                self.api._init_db_connection(db)
            self.assertTrue(self.api._required_table_schema_is_valid(db, 'disputes', self.api._REFUND_ONLY_DISPUTES_SQL))
            self.api.validate_required_refund_schema(db)

    def test_old_disputes_migrate_without_losing_refund_bindings(self):
        self.service()
        self.assertEqual(self.resolve('refund_to_employer')[0], 200)
        original = self.row('SELECT * FROM disputes')
        for enabled in (False, True, False):
            with mock.patch.object(self.api, 'ADMIN_RELEASE_TO_WORKER_ENABLED', enabled):
                with self.api.get_db() as db:
                    self.api.validate_required_refund_schema(db)
                self.api.init_db()
                expected = self.api._REQUIRED_REFUND_TABLE_SQL['disputes'] if enabled else self.api._REFUND_ONLY_DISPUTES_SQL
                with self.api.get_db() as db:
                    self.assertTrue(self.api._required_table_schema_is_valid(db, 'disputes', expected))
                self.assertEqual(self.row('SELECT * FROM disputes'), original)
        self.assertEqual(self.resolve('refund_to_employer')[0], 200)
        self.refund.assert_called_once()
        with self.api.get_db() as db:
            self.assertEqual(db.execute('PRAGMA foreign_key_check').fetchall(), [])
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute('DELETE FROM disputes')

    def test_unready_account(self):
        self.service()
        self.api.stripe.Account.retrieve.side_effect = lambda _: {'payouts_enabled': False}
        self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_not_called()

    def test_ambiguous_transfer_frozen_and_blocks_refund(self):
        self.service()
        self.transfer.side_effect = stripe_sdk.APIConnectionError('offline')
        for _ in range(2):
            self.assertEqual(self.resolve()[0], 409)
        self.transfer.assert_called_once()
        self.assertEqual(self.row('SELECT status,lifecycle_status FROM payout_release_attempts'), ('unknown', 'manual_review'))
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_release_conflict_evidence'), (1,))
        self.assertEqual(self.resolve('refund_to_employer')[0], 409)
        self.refund.assert_not_called()

    def reconcile_frozen_release(self, found):
        self.service()
        self.transfer.side_effect = stripe_sdk.APIConnectionError('offline')
        self.assertEqual(self.resolve()[0], 409)
        sent = self.transfer.call_args.kwargs
        self.transfer.reset_mock()
        self.transfer.side_effect = lambda **kw: fixtures.exact_transfer('tr_release', kw)
        item = {key: sent[key] for key in ('amount', 'currency', 'destination', 'metadata')}
        item.update(id='tr_release', livemode=True, reversed=False, amount_reversed=0)
        self.api.stripe.Transfer.list = mock.Mock(return_value={'data': [item] if found else [], 'has_more': False})
        self.api.stripe.PaymentIntent.retrieve = mock.Mock(side_effect=lambda intent_id, **kw: {
            'id': intent_id, 'status': 'succeeded', 'livemode': True,
            'latest_charge': {'disputed': False, 'refunded': False, 'amount_refunded': 0},
        })
        with self.api.get_db() as db:
            db.execute("UPDATE payout_release_attempts SET created_at=datetime('now','-3 days'),"
                       "updated_at=datetime('now','-3 days')")
        with self.api.get_db() as db:
            attempt = db.execute('SELECT * FROM payout_release_attempts').fetchone()
            return reconcile_tool.reconcile(db, self.api, attempt, True, True)

    def test_frozen_release_found_at_processor_settles_without_second_transfer(self):
        self.assertEqual(self.reconcile_frozen_release(found=True)['action'], 'settle')
        status, body = self.resolve()
        self.assertEqual(status, 200, body)
        self.transfer.assert_not_called()
        self.assertEqual(self.row('SELECT status FROM orders'), ('completed',))
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_transfers'), (1,))

    def test_frozen_release_absent_at_processor_allows_one_retry(self):
        self.assertEqual(self.reconcile_frozen_release(found=False)['action'], 'allow_retry')
        for _ in range(2):
            status, body = self.resolve()
            self.assertEqual(status, 200, body)
        self.transfer.assert_called_once()
        self.assertEqual(self.row('SELECT COUNT(*) FROM payout_transfers'), (1,))

    def test_paid_first_milestone_does_not_block_refund_of_disputed_second(self):
        self.api.ADMIN_RELEASE_TO_WORKER_ENABLED = False
        self.api.init_db()
        status, body = self.request('POST', '/jobs/1/hire', payload={
            'application_id': 14,
            'milestones': [{'description': 'First', 'amount': 10}, {'description': 'Second', 'amount': 15}],
        })
        self.assertEqual(status, 201, body)
        self.order_id = self.row('SELECT id FROM orders')[0]
        self.submit()
        status, body = self.request('POST', f'/orders/{self.order_id}/approve')
        self.assertEqual(status, 200, body)
        self.transfer.assert_called_once()
        self.assertEqual(self.row("SELECT COUNT(*) FROM escrow_holds WHERE status='held'"), (1,))
        self.submit()
        self.dispute()
        status, body = self.resolve('refund_to_employer')
        self.assertEqual(status, 200, body)
        self.refund.assert_called_once()
        self.transfer.assert_called_once()

    def test_refund_cannot_race_transfer_no_writer_during_processor_io(self):
        self.service()
        observed = []
        def transfer(**kw):
            with sqlite3.connect(os.environ['DATABASE_PATH'], timeout=0) as writer:
                writer.execute('BEGIN IMMEDIATE')
            with self.api.get_db() as db:
                with self.assertRaises(ValueError):
                    self.api.issue_dispute_refund(db, 10, 4)
            observed.append(True)
            return fixtures.exact_transfer('tr_race', kw)
        self.transfer.side_effect = transfer
        self.assert_released_once(1000)
        self.assertEqual(observed, [True])
        self.refund.assert_not_called()
