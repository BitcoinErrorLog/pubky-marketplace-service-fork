# Row lock order

Two transactions that lock the same rows in opposite orders can deadlock.
Postgres detects the cycle after `deadlock_timeout` and aborts one of them
with `40P01`; that transaction rolls back completely.

## Seller counters before everything

With `EU_FENCE_ENABLED` on (or `REGION_MODES` restricting a region),
`checkout.create` and `offer.checkout` take one
transaction-scoped advisory lock per seller, `pg_advisory_xact_lock(
hashtextextended(seller_pubky, 6381))`, in ascending seller order, as the first
locks of the transaction: before the drop row, the listing rows and the
variant rows. The annual-limit count (`region_fence::usage`) then runs under
that lock, so two checkouts of one seller serialize at the lock and never hold a
listing the other needs. `eu_fence_test` runs checkouts over the same two
sellers in opposite order.

The annual limit and the private seller's re-confirmation point count paid
orders only, so they are decided where payments are taken. `region_fence::recheck_at_payment` takes the same lock, again before any
drop or listing row: at payment start (the bind, Locks preparation and the
sandbox payment call it before `acquire_payment_hold`) and as the first step of
`handlers::payment::confirm_order`. The late-money fork and the seller's
"resolve as paid" call it before they reacquire a hold, so they never wait for
the seller lock while holding a listing. Two payments confirming at once for
one seller therefore serialize at the lock: `eu_fence_test` pays eight open
orders at the last slot concurrently, and `annual_cap_at_payment_test` polls two
settled Bitcoin payments at once.

## A refund hash after its order

`refund.record_external`, `bitcoin_review::resolve_bitcoin_payment`
(`apply_refunded_effects`), and `paykit_attempts::resolve_needs_review`
(`resolve_needs_review_for_alternates_outcome` /
`resolve_needs_review_with_refund_tx`) on a USDT refund all lock the order
row first (and release any order hold or lock `paykit_superseded_attempts`
as needed), then call `refund_destination::claim_unique_usdt_refund_tx` (or
`claim_unique_usdt_refund_tx_for_obligation`),
which takes `pg_advisory_xact_lock(hashtextextended('refund-tx|' || lower(hash), 0))`
before checking that no other refund obligation (across any order OR within
the same order) already recorded the same Arbitrum transaction hash in either
`orders.external_refund` (partial index `0109`) or
`paykit_attempt_resolutions.refund_tx_hash` (partial index `0115`). Migration
`0115` also installs PostgreSQL `BEFORE INSERT OR UPDATE` triggers on both
`orders` (`orders_usdt_refund_tx_uniqueness`) and `paykit_attempt_resolutions`
(`paykit_attempt_resolutions_usdt_refund_tx_uniqueness`) taking the exact same
leaf advisory lock and running plain non-locking `SELECT`s so mixed-version
rolling-deploy binaries (which do not call `claim_unique_usdt_refund_tx`) are
fenced with `23505` with zero deadlock cycles. Two records of one hash on two
obligations serialize at the hash lock; the second sees the first's record and
is refused (`refund_transaction_already_recorded` on `refund.record_external`,
`invalid_refund_reference` on `bitcoin/resolve`, or an error on
`resolve_needs_review`). Nothing waits for an order row, payment row, or
`paykit_superseded_attempts` row while holding the hash lock.

## Drops before listings

A transaction that touches a drop and its listings locks the drop row, then
its bindings in `drop_listings`, then the listing rows. Checkout and
reservation gating (`lock_bound_drop`), drop sell-out confirmation
(`record_paid_unit`), drop credits on release, `drop.sync`, and the listing
tombstone all follow it.

## Listings in `aggregate_id` order

Listing rows are locked in ascending `aggregate_id`.

- `drop.sync` share-locks every listing it binds in one statement,
  `ORDER BY l.aggregate_id FOR SHARE OF l`. Postgres applies `ORDER BY`
  before the locking clause, so the rows are locked in that order.
- A transaction that locks or updates several listings calls
  `handlers::lock_listings_in_order` first. That locks all of them in one
  statement, `ORDER BY aggregate_id FOR UPDATE`. Its per-line locks and
  updates after that re-lock rows it already holds. The callers:

  | Path | Function |
  |---|---|
  | `checkout.create` | `handlers::checkout::handle`, after drop gating |
  | payment start (hold) | `handlers::holds::acquire_payment_hold` |
  | hold release (cancel, window expiry, void, refund routes) | `handlers::holds::release_lines` |
  | payment confirmation | `handlers::payment::confirm_order` |
  | late bitcoin settlement | `bitcoin_review::reacquire_hold` |

A multi-line order whose lines name listings in any order therefore never
holds one listing while it waits for a lower one that a `drop.sync` or
another of these transactions holds. `listing_deletion_test.rs` runs each
path above against a `drop.sync` over the same two listings, with the
higher listing first in line order.

## Listing, then its variant rows

A transaction that moves stock locks the listing row first and then the
listing's `listing_variant_inventory` rows (`variant_stock::lock_rows` does
both, so a caller that skipped the first lock still takes it). The roll-up
trigger rewrites the listing row after every variant-row change, so a path that
locked a variant row before the listing would wait for a listing a concurrent
path holds while it waits for that path's variant row. Every path above
(checkout, hold, release, payment confirmation, reserve, offer accept, award
expiry, reservation expiry, the Bitcoin re-hold, `inventory.adjust`,
registration and sync) takes the listing row first.

## Where a retry is enough

`workers::expire_due_payment_windows` and `expiry::expire_due_reservations`
release many orders in one transaction, in expiry order. Each order's
listings follow the order above, but across orders they do not, and drop
credits for a later order come after listing locks for an earlier one.
Sorting every listing of the batch up front would take listing locks
before the order rows these sweeps lock per order, which inverts the
order-then-listing order that cancellation and payment commands use.

These sweeps stay as they are because a deadlock costs one retry and loses
nothing:

- A sweep chosen as the victim rolls back. `workers::run_once` releases its
  lease and returns the error, so that tick's remaining tasks wait for the
  next tick, which reruns the sweep: its due rows are still due, and it
  selects them with `SKIP LOCKED`.
- A `drop.sync` chosen as the victim fails with nothing written. The sync is
  convergent (expected revision 0, and it re-reads the seller's record), so
  resubmitting it applies the same record.
- A command chosen as the victim (a checkout or payment step) fails with
  nothing written, and resubmitting it runs it again.
- A cycle needs a sweep that releases two orders whose listings another
  transaction locks in the opposite order at the same moment.

## Connectors and catalog stock

Transactions that touch store connector state and Pubky listings lock
`connector_connections`, then `connector_variant_map`, then `listings`
(in `aggregate_id` order), then `listing_variant_inventory`:

- `connectors::store::replace_mappings`, `disconnect`, and
  `set_variant_mode` lock `connector_connections` `FOR UPDATE`, update
  `connector_variant_map`, and then lock `listings` and
  `listing_variant_inventory` via `variant_stock::end_unlinked_made_to_order`.
- Catalog-originated stock writes (`inventory::adjust_inventory_for_fenced`,
  `inventory::set_stock_tracking_fenced`, and
  `inventory::record_catalog_observation_if_live` with
  `ConnectorStockFence::Catalog`) lock `connector_connections` `FOR SHARE` and
  the exact `connector_variant_map` row `FOR UPDATE` (matching webhook lock
  order identically) before locking `listings` `FOR UPDATE` and
  `listing_variant_inventory` `FOR UPDATE`, verifying `catalog_walk_generation`,
  mapping identity, shared-sequence-first `(last_catalog_observed_seq,
  last_catalog_observed_at)` and `(last_webhook_arrival_seq,
  last_webhook_received_at)` freshness unconditionally before comparing
  `stock_epoch`, and exact `listings.server_revision` / `webhook_revision_bumps`
  accounting atomically in one transaction (rebasing in place ONLY when every
  intervening `server_revision` increment matches `webhook_revision_bumps`
  from strictly older webhooks on that exact mapping) and atomically stamping
  `connector_variant_map.last_catalog_observed_at` and
  `last_catalog_observed_seq` with the pre-HTTP catalog read timestamp and
  shared sequence once all rejection paths pass (including `delta == 0` /
  `Unchanged` confirmations).
- Webhook-originated stock writes (`connectors::stock::apply_stock_level` and
  `apply_made_to_order` with `ConnectorStockFence::Webhook`) lock
  `connector_connections` `FOR SHARE` and the exact live `connector_variant_map`
  row `FOR UPDATE` before locking `listings` `FOR UPDATE` and
  `listing_variant_inventory` `FOR UPDATE`, rejecting stale webhooks older than
  either `(last_webhook_arrival_seq, last_webhook_received_at)` or
  `(last_catalog_observed_seq, last_catalog_observed_at)` (using the shared
  `connector_inbound_events_arrival_seq_seq` sequence as the sole authoritative
  order whenever both sides carry positive sequences, even under clock skew or
  equal timestamps) and deferring the `stock_epoch = stock_epoch + 1`,
  `webhook_revision_bumps = webhook_revision_bumps + rev_delta`, and atomic
  observed-pair watermark update until after all `finish_without_mutation`
  rejection paths pass, serializing atomically against `replace_mappings` /
  `disconnect` and concurrent catalog polls. Migration `0114`'s tracking
  authority trigger additionally verifies a live `connector_variant_map` row
  exists before admitting `connector_webhook` or `connector_catalog_fenced`
  switches (scoped per variant with zero row locks, preserving pre-0114
  `marketplace-service` partial-variant unlinking) and requires draining
  pre-0114 `connector-worker` replicas before starting
  `0114+` connector workers (single-writer rollout).

## Paykit attempts and operator resolutions

Transactions touching payment settlement and Paykit attempt review rows follow
`payments` (`FOR UPDATE`), then `orders` (`FOR UPDATE` or `FOR KEY SHARE`,
never upgraded), then `paykit_superseded_attempts` (`FOR UPDATE`), then
`paykit_attempt_resolutions`. `paykit_attempts::resolve_needs_review` acquires
`SELECT 1 FROM orders WHERE id = $1 FOR KEY SHARE` before locking
`paykit_superseded_attempts`, and `paykit_attempt_resolutions` intentionally
omits a database-level foreign key onto `orders(id)` so pre-0115 resolvers
firing migration `0115`'s AFTER trigger never acquire an `orders` RI lock
after locking `paykit_superseded_attempts`.

Migration `0116`'s rolling-deploy guards on `orders`
(`orders_usdt_payment_finality_fence_guard` and
`orders_paykit_request_state_method_guard`) operate solely on the already-locked
`orders` row with zero additional locks, and its deferred constraint trigger on
`payments` (`payments_fiat_confirmation_provenance_guard`) runs a plain
non-locking `SELECT` against `orders` at commit, acquiring zero extra row locks.

## Multi-table DDL lock order in migrations

DDL migrations avoid multi-table `40P01` deadlocks and single-table
lock-upgrade deadlocks against live rolling-deploy traffic by either isolating
each user table in its own transaction (`-- no-transaction` with explicit
per-table `BEGIN; SET LOCAL lock_timeout = '10s'; ... COMMIT;`) or acquiring
locks strictly in the live application DAG without weaker-to-stronger upgrades:

- Migration `0114` (`-- no-transaction`, safe under `sqlx::migrate!()` and bare
  `psql -f`): runs each table in its own single-table transaction
  (`connector_connections`, `connector_variant_map`,
  `connector_catalog_poll_state`, `listing_variant_inventory` via
  `CREATE OR REPLACE TRIGGER` taking `ShareRowExclusiveLock` only, and
  `connector_inbound_events`), acquiring zero locks on
  `inventory_adjustment_results`, `inventory_actor_rate_limits`, or
  `inventory_external_refs` when legacy scratch triggers are absent.
- Migration `0115` (transactional, MUST run in one transaction via
  `sqlx::migrate!()` or `psql -1 -f` so backfill visibility holds across
  commit): acquires `EXCLUSIVE` in strict DAG order (`orders` ->
  `paykit_superseded_attempts` -> `paykit_attempt_resolutions`) and installs
  triggers on `orders` and `paykit_superseded_attempts` via
  `CREATE OR REPLACE TRIGGER` (`ShareRowExclusiveLock` only, subsumed by
  `EXCLUSIVE`), eliminating any `EXCLUSIVE` -> `ACCESS EXCLUSIVE` rerun
  lock-upgrade deadlock while leaving plain `SELECT` readers unblocked.
- Migration `0116` (`-- no-transaction`, safe under `sqlx::migrate!()` and bare
  `psql -f`): runs each table in its own single-table transaction (`payments`
  via idempotent `CREATE CONSTRAINT TRIGGER` taking `ShareRowExclusiveLock` on
  fresh install and zero table locks on rerun, then `orders`, then
  `connector_order_push`, then `connector_order_actions`, then
  `connector_inbound_events`, using `CREATE OR REPLACE TRIGGER` throughout so
  no weaker-to-stronger lock upgrade occurs). Locking at most one user table
  per transaction makes multi-table `40P01` cycles against bidirectional live
  traffic (`payments -> orders` confirmations, `orders -> payments` checkouts
  and PayPal refunds, `orders -> connector_order_push` outbox, and
  `connector_order_push -> orders` push completion and refund mirroring)
  mathematically impossible.

## Worker leases

The listing deletion follower share-locks its `worker_leases` row at the
start of each write transaction and takes no other lease row. A takeover
updates that row in a single statement that holds no other lock, so
nothing waiting on the lease row holds a lock the follower could wait on.
Migration 0050's guard triggers share-lock the same row again inside the
follower's own transaction, which already holds it; a `listing.sync`
tombstone declares `command` and does not touch the lease row.
