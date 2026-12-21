# Payout attempt reconciliation

`reconcile_payout_attempts.py` inspects interrupted `prepared` and transport-ambiguous `unknown` escrow releases. Default: a redacted, read-only report on a checkpointed SQLite snapshot (`mode=ro&immutable=1`, `query_only`; non-empty WAL rejected). Omit `--attempt-id` to inspect up to `--limit` unresolved attempts (default 100, maximum 500).

Run from `backend/` with `STRIPE_SECRET_KEY` supplied securely in the environment. Use the original platform account, preferably a restricted key with read access to transfers and PaymentIntents. Production (`ENVIRONMENT=production` or `prod`, falling back to `RAILWAY_ENVIRONMENT`) requires a live key; otherwise use a test key.

```sh
python tools/reconcile_payout_attempts.py --database /path/to/snapshot.db --attempt-id 123
# Only after review, repeat against the authoritative database:
python tools/reconcile_payout_attempts.py --database /path/to/service.db --attempt-id 123 --apply
```

`--apply` requires one attempt ID, repeats the Stripe reads, then rechecks local bindings under a short write lock. It never moves money. Creation sends no `transfer_group`, so the tool pages through `Transfer.list` without filtering away wrong destinations. One unreversed match must agree on integer cents, currency, destination, livemode and all metadata (attempt ID, fingerprint, hold, order and milestone). Settlement records the release locally; retry normal buyer approval/completion to finish without a second transfer.

For **zero matches**, first ensure the original worker has stopped and cannot resume. Both creation and last update must predate the scan by at least 48 hours, a conservative buffer for in-flight requests and visibility delays, not a Stripe guarantee. The listing must be complete and `PaymentIntent.retrieve` must confirm the succeeded funding intent in the same account and mode. Apply appends evidence and closes the attempt as failed; only normal approval/completion can initiate a new attempt.

Already resolved attempts are no-ops. Conflicting or duplicate evidence, incomplete pagination, recent absence, unsafe local state or processor errors return nonzero (`manual_review_required`) without settling. Do not bypass the freeze. Reports omit raw IDs other than the local attempt ID, metadata, account details, credentials and exception text; a unique transfer is represented by a short SHA-256 digest.

Applying a result to the live database changes a payment record: get Enzo's approval for that one attempt first.
