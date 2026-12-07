# Migrations

Files under `crates/service/migrations/` are additive-only, carry no DOWN
migration, and are directly rerunnable unless a rule below says otherwise.
An applied file is immutable: sqlx checksums every applied migration, so a
changed byte stops the next start.

## A ledger ahead of the build

Startup tolerates applied versions that are newer than every migration in the
running build: a newer image, or a branch image on staging, migrated first.
The build logs them (`database has migrations newer than this build`) and
starts, so rolling an image back across an additive migration works without
editing `_sqlx_migrations`. An applied version the build lacks at or below its
newest migration means a file was removed or renumbered, and startup is
refused as before. Checksums of the versions the build knows are always
verified, so a branch migration that later lands under the same number with
different bytes still stops startup; delete that branch row first.

## Index builds on existing tables

A plain `CREATE INDEX` holds a `SHARE` lock on its table for the whole
build, which blocks every `INSERT`, `UPDATE`, and `DELETE`. On `listings`,
`orders`, `payments`, or `events` that pauses checkout, payment
confirmation, and the workers until the build ends. A plain `DROP INDEX`
takes an `ACCESS EXCLUSIVE` lock, which also blocks reads. A `UNIQUE`,
`PRIMARY KEY`, or `EXCLUDE` constraint added to an existing table, as a
table constraint or inline on a new column, builds its index the same way.

Every migration after 0049 that builds, drops, or rebuilds an index on a
table the same file did not create uses this shape:

```sql
-- no-transaction
CREATE INDEX CONCURRENTLY listings_example_idx
    ON listings (seller_pubky, updated_at)
    WHERE deleted_at IS NULL
```

- The first line is `-- no-transaction`, so sqlx runs the file outside a
  transaction.
- The file holds exactly one statement. Postgres runs a query string of
  several statements as one implicit transaction and refuses
  `CONCURRENTLY` inside it, and sqlx sends a no-transaction file as one
  query string.
- A concurrent build never uses `IF NOT EXISTS`. A concurrent build that
  fails (uniqueness violation, deadlock, cancellation, crash) leaves an
  `INVALID` index behind, and sqlx records a no-transaction migration only
  after it succeeds, so the next start reruns the file. `IF NOT EXISTS`
  would skip the invalid index and record the migration as applied. Without
  it the start fails on the leftover name and the deployment stops.
- Drops use `DROP INDEX CONCURRENTLY [IF EXISTS] name`, also alone in a
  no-transaction file. Rebuilds are a concurrent build under a new name,
  then a concurrent drop of the old one, in two files.
- A unique constraint on an existing table is a concurrent unique index
  first, then `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE USING INDEX name`
  in a later, ordinary migration.
- An index on a table the same file creates may use a plain build: the
  table is empty.

These files are the exception to "directly rerunnable": sqlx never reruns
a recorded migration, and a rerun after a failure fails loudly instead of
recording an invalid index.

### Recovering from a failed concurrent build

1. List invalid indexes:
   `SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid;`
2. Drop the one the failed migration names:
   `DROP INDEX CONCURRENTLY <name>;`
3. Redeploy. The migration reruns from the start.

### What a concurrent build waits for

A concurrent build waits for the transactions writing the table when it
starts and again between its scans, and at the end for every transaction
whose snapshot predates the build. Writes continue meanwhile. During a rolling deployment the old
replica keeps serving; a long transaction on either replica makes the build
take longer, not the writes.

### Enforcement

`crates/service/tests/migration_rules_test.rs` checks every migration after
0049 against these rules, shows the checker refusing each unsafe shape, and
runs the fixtures in `crates/service/tests/fixtures/migration_rules/`
through the sqlx migrator against Postgres: a concurrent build lets a write
through while it waits, and the same build inside a transaction or beside a
second statement fails before creating anything.

0001–0049 predate the rule and are applied. 0047 built
`listings_live_seller_idx` and rebuilt `drop_listings_one_active_per_listing`
with plain builds.

### Indexes the listing tombstones use

| Query | Index |
|---|---|
| Deletion follower: sellers with live listings | `listings_live_seller_idx` (0047) |
| Tombstone and drop gating: bindings of one listing | `drop_listings_listing_idx` (0010) |
| One active drop per listing generation | `drop_listings_one_active_per_listing` (0047) |
| Follower cursors, leases | primary keys of `listing_deletion_cursors`, `worker_leases` |

0050 (fenced listing deletion) adds `worker_leases.fence`,
`listings.revived_from_cursor`, and two guard triggers, and no index. It
sets `lock_timeout` so its brief `listings` locks cannot queue behind a
long transaction.

0051 (listing revival proof) adds `listings.record_epoch` with a constant
default (no rewrite), a `listings` trigger that maintains it, replaces the
`listings` guard function, and creates `listing_revival_checks` with its
primary key. It builds no index on an existing table and sets
`lock_timeout` like 0050. No index serves the follower's revival read (live
listings with `revived_from_cursor` set); it filters the live listings.

0053 (payment assets) widens `orders.payment_method` to `usdt`, adds five
nullable `orders` columns for what the buyer sends (`payment_asset`,
`payment_network`, `payment_amount_minor`, `payment_exponent`,
`payment_quote_basis`), and creates `seller_accepted_payment_options` with its
primary key. The two `orders` CHECKs (the method list; the five columns all
set or all NULL with a positive amount) are `NOT VALID`: new and updated rows
are checked, no table scan runs under the lock. No default, no rewrite, no
index on an existing table; it sets `lock_timeout` like 0050. A binary from
before it lists its `orders` columns and ignores them. The asset, network and
quote basis have no CHECK on purpose: a later value is not a migration.

0054 (refund destinations) creates `order_refund_destinations` with its
primary key and a foreign key to `orders`, and appends one refusal-audit
command kind (`confirm_refund_destination`, 39). The table holds the
Arbitrum One address a buyer confirmed for a USDT refund, one row per order.
Its CHECKs fix the asset (`USDT`), the network (`arbitrum-one`), the address
shape and the source (`buyer_entered`); a later source is a widened CHECK in
a later migration. It builds no index on an existing table and sets
`lock_timeout` like 0050.

0060 (single Paykit bind) widens `orders.payment_method` to `paykit` and adds
six nullable `orders` columns: the multi-asset request terms
(`paykit_amount_minor`, `paykit_accepted_assets`, `paykit_payment_amounts`,
set together or all NULL), a USDT payment's `payment_finality` with
`payment_finality_at`, and `paykit_second_rail_at`. It drops `NOT NULL` from
`paykit_superseded_attempts.total_sats` (a released USDT-only attempt has no
satoshi total) and replaces its positive check with one that allows NULL. It
also widens `orders_external_refund_within_total` to admit the paid amount
(`payment_amount_minor`): a refund of a USDT-paid order priced in satoshis is
recorded in USDT0 millionths; the bound only widens, so existing rows satisfy
it. The
`orders` CHECKs are `NOT VALID` like 0053's; no default, no rewrite, no index.
A binary from before it lists its `orders` columns and ignores them. It sets
`lock_timeout` like 0050.

0055 (priv data key custody releases) creates `user_priv_key_custody_releases`
with its primary key and a key-count check. It builds no index on an existing
table and takes no lock on one. Roll forward rather than back once any row
exists: a binary that predates 0055 would create a new data key for a released
owner (see [private data key custody](priv-key-custody.md)).

0058 (purge retired Stripe values) is one `UPDATE` that sets
`seller_payment_configs.stripe_payment_link` and
`stripe_restricted_key_ciphertext` to `NULL` for the rows that hold a value.
It changes no schema and builds no index, and a second run matches no row.
The two columns stay: 0009 created them and dropping a column is not
additive. Orders and payments bound to Stripe are not touched.

0059 (listing deletion follower backoff) drops `NOT NULL` from
`listing_deletion_cursors.polled_at` and adds `attempted_at`, `failures`
(`CHECK (failures >= 0)`) and `retry_not_before`. It builds no index. A
binary from before 0059 ignores the new columns and its inserts take their
defaults, so a rolling replacement is safe.

## Store connectors (0062 to 0067)

The connector framework uses 0062 to 0064 and 0066 of the 0062 to 0069 range reserved
for connectors (0065 and 0067 are the Shopify provider's). They follow 0061 (multi-currency
FX, merged) and read two of its `orders` columns only as optional values
(`usd_conversion_pair`, `usd_conversion_cents`). All are additive and
rerunnable.

No connector row exists on any deployment before these migrations run: the
connector tables are created only by 0062 and 0063, which are in this pull
request and unmerged, and `CONNECTORS_ENABLED` defaults off, so the worker
never writes or reads one until it is switched on. A refund mirror queued with
an older payload shape (an `amount_unit` of `sat` or `usdt`) therefore cannot
exist, and the worker reads only the payload `connectors::outbox` writes today
(amounts in the order currency, `blocked_code` when a refund cannot be
converted).

- 0062 creates `connector_connections` (one row per seller, provider and
  shop: a `draft` that expires after 24 hours, then `connected`,
  `needs_attention` with the missing scopes, `error` or `disconnected`; its
  `app_kind` is `none`, `custom` or the reserved `public`),
  `connector_app_credentials` (a merchant's own app client id and secret,
  sealed per connection, with an optional `retain_until` after a disconnect),
  `connector_credentials` (the sealed store secret), `connector_recipient_keys` (the sealed X25519
  key a buyer's opted-in address is sealed to, and its public half),
  `connector_variant_map` and `connector_product_selection`. Every index is
  built on a table the same file creates, so none blocks writes. One live
  (connected or error) connection per store is a unique partial index.
- 0063 creates `connector_order_push` (the idempotent push ledger, unique per
  seller, order and provider), `connector_order_actions` (cancel and refund
  mirrors), `connector_event_cursor` (started at the newest event when the
  file runs, so earlier orders are never pushed), `connector_inbound_events`
  (webhook dedupe) and `connector_alerts`. It reads `events` once, for the
  cursor's starting point, and builds indexes only on its own tables.
- 0064 adds five nullable columns to `orders` (`connector_share_domain`,
  `connector_share_consent_version`, `connector_share_consented_at`,
  `connector_address_envelope`, `connector_key_id`) and one `NOT VALID`
  CHECK (consent columns together, envelope and key id together and only with
  consent, envelope exactly 2,096 bytes). No default, no rewrite, no index; it
  sets `lock_timeout` like 0053. A binary from before 0064 ignores the columns.
  The envelope is deleted when the store order exists or when the order
  reaches a final state; the consent columns stay.
- 0066 widens the `connector_alerts` kind check from 0063 by one value,
  `refund_reversed_after_mirror` (a refund already mirrored to a store was
  reversed or reduced in Pubky). The table is small and new; the constraint is
  dropped and re-added under a short `lock_timeout`. A binary from before 0066
  never writes the value.

- 0065 adds `connector_connections.variant_mode` (`native` or `split`, default
  `native`, a CHECK on the two values). A constant default needs no table rewrite;
  it sets `lock_timeout` like 0053. A binary from before 0065 ignores the column
  and treats every connection as `native`, which is what every existing row holds.

- 0067 widens the `connector_alerts` kind check from 0066 by three values
  (`listings_unmapped`, `variant_mapping_error`, `push_total_mismatch`). Additive
  and rerunnable; the table is small, so the constraint is replaced in one pass
  under a short `lock_timeout`. A binary from before 0067 never writes the new
  kinds.

Roll forward rather than back once a connection exists: a binary that predates
0062 does not know the tables, but nothing in it reads them.

0071 (update tracking command kind) appends one refusal-audit command kind
(`update_tracking`, 40) for `fulfillment.update_tracking`. It creates no table
or column and builds no index; the tracking history rides in the existing
`orders.shipment` JSON. The catalog is append-only and a test keeps the source
enum and the table in exact parity. Refused commands are recorded against the
catalog row, so the migration must run before a binary that can refuse
`fulfillment.update_tracking`; migrations run at start, so a deployment gets
both together. The insert is `ON CONFLICT DO NOTHING` so the file is directly
rerunnable, and a closing check fails the migration if id 40 already holds a
different name. The number jumps from 0061 to 0071 on purpose (0062 to 0070 are
claimed by other branches); sqlx applies pending migrations in version order
and does not need the numbers to be contiguous, which `migration_0033_test`
already exercises with a missing 0032.

0073 (made-to-order stock) adds `listing_variant_inventory.made_to_order` and
`listings.made_to_order` (`BOOLEAN NOT NULL DEFAULT false`, a constant default,
so no rewrite), a `NOT VALID` CHECK that a made-to-order row has
`available_quantity = 0` (every existing row is `false`), replaces the 0070
roll-up function so it maintains `listings.made_to_order` and marks
made-to-order entries of `variant_availability`. It touches no connector
table, builds no index and sets `lock_timeout` like 0050. A binary from before 0073
never sets the flag, and on a made-to-order row its writes fail closed: a claim
would take `available` below 0, which the existing CHECK refuses.

0074 (connector link alerts and stock refresh) adds the nullable
`connector_connections.stock_refresh_requested_at`: saving a connection's
mappings sets it and the connector worker reads that connection's stock on its
next tick, then clears it. It also widens `connector_alerts_kind` with
`listing_not_linked` (small table, one pass, like 0067). No default, no index;
`lock_timeout` like 0050. A binary from before 0074 never sets or reads the
column and never writes the new kind.

0078 (Paykit-held sellers) creates `paykit_known_sellers`
(`seller_pubky TEXT PRIMARY KEY`, `first_ready_at TIMESTAMPTZ NOT NULL`), a new,
empty table: the first time the service read a seller as `ready` from
paykit-server, so a later `setup_required` for that seller is told to
reconnect, the only flow paykit-server accepts for a Creator it holds. It
builds no index on an existing table and sets `lock_timeout` like 0050. A
binary from before 0078 never reads or writes it. Additive, so an image from
before it runs on the migrated database.

0072 (grant sessions) creates `grant_session_challenges` with its primary key,
two CHECKs, and plain indexes on `expires_at` and on `pubky` for unused rows
(a new, empty table), adds the nullable `auth_sessions.source_grant_id` and
`source_client_id` columns, and widens the `automation_rate_limits`
endpoint-class CHECK with `grant_session.mint` as `NOT VALID`. It builds no
index on an existing table and sets `lock_timeout` like 0050. A binary from
before 0072 never reads the new table and its session inserts leave the new
columns NULL.

## EU fence columns and index (0076, 0077)

0076 adds the nullable `orders.buyer_country`, `orders.seller_status`,
`orders.seller_country`, `offers.buyer_country` and `bids.buyer_country`, each
with a CHECK that treats NULL as valid (no default, no rewrite; `lock_timeout`
like 0050). 0077 builds `orders_seller_created_idx` on `orders (seller_pubky,
created_at)` as one `CREATE INDEX CONCURRENTLY` in a `-- no-transaction` file,
for the per-seller annual counters. They follow 0075 (per-variant prices,
#159). A binary from before 0076 never reads or writes the columns.

### Backing out 0076 and 0077

Both are additive, so an image from before them runs on the migrated database
(see "A ledger ahead of the build"); nothing needs to be undone to roll back.
To remove the objects by hand, after the old image is serving:

```sql
DROP INDEX CONCURRENTLY IF EXISTS orders_seller_created_idx;
ALTER TABLE orders DROP COLUMN IF EXISTS buyer_country,
                   DROP COLUMN IF EXISTS seller_status,
                   DROP COLUMN IF EXISTS seller_country;
ALTER TABLE offers DROP COLUMN IF EXISTS buyer_country;
ALTER TABLE bids DROP COLUMN IF EXISTS buyer_country;
DELETE FROM _sqlx_migrations WHERE version IN (76, 77);
```

## Seller Bitcoin confirmation (0079)

0079 adds the nullable `orders.seller_confirms_bitcoin` (no default, no index,
`lock_timeout` like 0050). The seller's shop record option
`bitcoinConfirmation: "seller"` is frozen on the order at its payment start with
the delivery periods: true opted in, false not, NULL unreadable (the Paykit poll
reads NULL as not opted in). It follows the EU fence's 0076 and 0077 and the Paykit-held
sellers' 0078. A binary from before 0079 never
sets or reads the column.

### Backing out 0079

Additive: an image from before it runs on the migrated database. By hand, after
the old image is serving:

```sql
ALTER TABLE orders DROP COLUMN IF EXISTS seller_confirms_bitcoin;
DELETE FROM _sqlx_migrations WHERE version = 79;
```

## Frozen re-confirmation date (0080)

0080 adds the nullable `orders.seller_status_confirmed_at` (no default, no
index, `lock_timeout` like 0050). The shop record's `sellerStatusConfirmedAt` is
frozen on the order at its payment start with the seller's declaration: the
timestamp when it was valid and not in the future, NULL otherwise (no
confirmation, an unreadable record, or an order whose terms were frozen before
0080). The payment-time re-check of the private seller's re-confirmation rule
(`region_fence::recheck_at_payment`, behind `EU_FENCE_ENABLED`) counts EU-buyer
sales from this date, or from the start of the year when NULL, so a payment
never reads the homeserver. An order whose payment started before 0080 has no
date, so that rule counts it from the start of the year; with the fence off
nothing reads the column. A binary from before 0080 never sets or reads it.

### Backing out 0080

Additive: an image from before it runs on the migrated database. By hand, after
the old image is serving:

```sql
ALTER TABLE orders DROP COLUMN IF EXISTS seller_status_confirmed_at;
DELETE FROM _sqlx_migrations WHERE version = 80;
```

## Frozen return policy (0081)

0081 adds the nullable `orders.return_policy` JSONB (no default, no index,
`lock_timeout` like 0050). When an order's payment starts, the service reads
each line's listing record from the homeserver with the seller's shop record
and freezes `{accepts_returns, return_window_days}` (the most generous of the
lines). `return.request` refuses a return on a final-sale order
(`returns_not_accepted`) and after the window counted from delivery
(`return_window_closed`). The window does not depend on the auto-complete
sweep: `return.request` takes `delivered` and `completed` orders alike, so an
order the sweep completed inside its window still takes a return until the
window closes. NULL, for an unreadable record, a record without a
usable `returnPolicy` or an order paid before 0081, takes a return as before.
A binary from before 0081 never sets or reads it.

### Backing out 0081

Additive: an image from before it runs on the migrated database. By hand, after
the old image is serving:

```sql
ALTER TABLE orders DROP COLUMN IF EXISTS return_policy;
DELETE FROM _sqlx_migrations WHERE version = 81;
```

## The return.cancel command kind (0082)

0082 appends `cancel_return` (id 41) to the append-only refusal-audit command
kind catalog, like 0071, and fails loudly if id 41 holds anything else. An
image from before it never writes id 41; the row is harmless to it.

## Per-item reviews (0083 to 0086)

A buyer reviews each listing of an order, with one purchase attestation per
listing ([Reviews](api.md#reviews)). The four files apply in one start.

- 0083 adds `reviews.listing_aggregate_id` (backfilled from the order's first
  line, then `NOT NULL`), the nullable `reviews.shipping` and
  `reviews.communication` (buyer only, set together, 1 to 5 each), and
  `review_attestations.listing_uri` (backfilled from `claims ->> 'listing'`,
  then `NOT NULL`, with a CHECK that it equals that claim). The append-only
  trigger on `review_attestations` is dropped for the backfill and re-created
  right after, as 0018 does for `attestation_annotations`. Two `BEFORE INSERT`
  triggers fill the new key columns when an insert leaves them out. Directly
  rerunnable; `lock_timeout` like 0050.
- 0084 builds `reviews_one_per_order_role_listing` on `(order_id,
  reviewer_role, listing_aggregate_id)` and 0085 builds
  `review_attestations_item_key` on `(order_id, reviewer_pubky, listing_uri)`,
  each as one `CREATE UNIQUE INDEX CONCURRENTLY` in a `-- no-transaction` file.
- 0086 swaps the keys onto those indexes: `reviews_one_per_order_role` gives
  way to the `reviews_one_per_order_role_listing` unique constraint, and the
  `(order_id, reviewer_pubky)` primary key of `review_attestations` to
  `review_attestations_item_key`. Attaching an index builds nothing.
  Rerunnable; `lock_timeout` like 0050.

**Deploy mode: rolling.** Every existing review and attestation is the order's
first line, which is what the backfill writes. A binary from before 0083 writes
neither new column; the insert triggers key its reviews to the first line and
its attestations to the listing their claims bind, which is what that binary
reviews, so its duplicate reviews are still refused. During the overlap it
reads a reviewer's first row where a buyer has reviewed several items.

### Backing out 0083 to 0086

An image from before them runs on the migrated database while no buyer has
reviewed a second item of an order. Once one has, restoring the per-order keys
means deleting those rows first; roll forward instead.

## Review withdrawal (0089)

0089 adds the nullable `reviews.public_removed_at` (no default, no index,
`lock_timeout` like 0050), set by `review.withdraw` and cleared by
`review.update`; NULL means published, which is every review that exists when
it applies. It also appends `withdraw_review` (id 42) to the append-only
refusal-audit command kind catalog, like 0082, and fails loudly if id 42 holds
anything else. Directly rerunnable: a recorded withdrawal survives a rerun.

**Deploy mode: rolling.** A binary from before 0089 neither reads nor writes
the column, so it treats a withdrawn review as published and its own edit does
not clear the flag; it never writes id 42. Nothing an old binary does breaks.

### Backing out 0089

Additive: an image from before it runs on the migrated database. By hand,
after the old image is serving:

```sql
ALTER TABLE reviews DROP COLUMN IF EXISTS public_removed_at;
DELETE FROM _sqlx_migrations WHERE version = 89;
```

The catalog row stays; the table is append-only and the row is harmless to an
older image.

## Attestor publisher (0090)

0090 creates `attestor_publications` (what the publisher wrote to the
attestor's homeserver: revision and a hash of the content, one row per attestor
and path) and `attestor_publish_attempts` (the write in flight or last failed,
with its backoff), both new and empty, and widens
`attestation_annotations_outcome_check` to accept `returned` beside
`refunded` and `refund_reversal_cancelled`. The widened check cannot be violated
by an existing row, so it is added `NOT VALID` and validated, which keeps the
table lock short; `lock_timeout` like 0050. The annotations table stays
append-only. Directly rerunnable: the tables use `IF NOT EXISTS` and a rerun
keeps what the publisher recorded.

**Deploy mode: rolling.** A binary from before 0090 never writes `returned` (a
return it completes records no annotation) and never reads the new tables.
Nothing an old binary does breaks. A new binary running before the migration
fails its `returned` insert, so the migration applies first, as at every boot.

### Backing out 0090

Additive: an image from before it runs on the migrated database. By hand,
after the old image is serving and publishing is off:

```sql
DROP TABLE IF EXISTS attestor_publish_attempts;
DROP TABLE IF EXISTS attestor_publications;
DELETE FROM _sqlx_migrations WHERE version = 90;
```

The widened check stays: it is a superset of the old one, so it holds for
every row an older image writes, and any `returned` rows stay valid. Dropping the tables forgets what was written, so a later publisher
writes every record again (at revision 1; the index treats an equal revision as
a replacement).

## Seller-confirmed payment (0091)

0091 adds two nullable `orders` columns with no default and no index
(`lock_timeout` like 0079): `payment_confirmation` (`seller` or `automatic`,
bounded by `orders_payment_confirmation_values`), frozen at the order's first
payment start from `PAYMENT_CONFIRMATION`, and `gateway_payment_seen_at`, the
verified PayPal notification on a seller-confirmed order. An order whose
payment started before 0091 keeps NULL, which reads as `automatic`.

**Deploy mode: rolling.** A binary from before 0091 never sets or reads them
and pays automatically; a new binary freezes the mode at each new payment
start, so an order started under an old binary stays automatic.

### Backing out 0091

Additive: an image from before it runs on the migrated database, and it pays
every open order automatically again. By hand, after the old image is serving:

```sql
ALTER TABLE orders DROP COLUMN IF EXISTS payment_confirmation,
                   DROP COLUMN IF EXISTS gateway_payment_seen_at;
DELETE FROM _sqlx_migrations WHERE version = 91;
```

## Seller wallet Receipt confirmation (0098)

0098 widens `paykit_seller_confirmations.confirmation_basis` to
`seller_attestation` or `seller_wallet_receipt` and adds the nullable
`wallet_receipt` JSONB column, set exactly when the basis is
`seller_wallet_receipt` (`paykit_seller_confirmations_wallet_receipt_basis`),
with `lock_timeout` like 0091.

**Deploy mode: rolling.** A binary from before 0098 writes only
`seller_attestation` rows with no Receipt, which both constraints accept, and
never reads the column.

### Backing out 0098

An image from before it runs on the migrated database. Rows a new binary wrote
with `seller_wallet_receipt` stay valid under the widened constraint, so keep
it. The old image replays a Receipt-paid order's confirmation as
`seller_attestation`, because it does not read the stored basis; the row
itself keeps `seller_wallet_receipt`. By hand, after the old image is serving,
only if no such row exists:

```sql
ALTER TABLE paykit_seller_confirmations
    DROP CONSTRAINT IF EXISTS paykit_seller_confirmations_wallet_receipt_basis,
    DROP COLUMN IF EXISTS wallet_receipt;
DELETE FROM _sqlx_migrations WHERE version = 98;
```

## Digital release (0092)

0092 adds two nullable `orders` columns with no default and no index
(`lock_timeout` like 0091): `digital_release` (`seller` or `payment`, bounded
by `orders_digital_release_values`), frozen when an order with an instant
digital line is paid, and `digital_released_at`, when those lines were
released. It also appends `release_digital` (id 43) to the refusal-audit
command-kind catalog. Every order paid before 0092 keeps NULL, which reads as
released at payment, so nothing is backfilled and no purchase is withheld.

**Deploy mode: two-phase.** The migration itself is safe under a rolling
deploy, but `DIGITAL_RELEASE=seller` is not, and `seller` is the default. A
binary from before 0092 never reads the columns: it serves an order's pinned
lines on the receipt alone, and its delivered-assumption sweep and manual
delivery can move an order to `delivered` without stamping
`digital_released_at`. While old and new binaries serve together, an order a
new binary froze as `seller` is therefore not held back by the old ones.

1. Deploy the new binary with `DIGITAL_RELEASE=payment` set explicitly. Every
   order it pays freezes `payment` and is released at payment, exactly as an
   old binary does, so the overlap changes nothing.
2. Once no binary from before 0092 is serving, set `DIGITAL_RELEASE=seller`
   (or remove the override) and roll the new binaries. Every binary now honours
   each order's frozen value, so binaries with either setting can overlap.

If the order of these steps is missed, nothing is stranded: an order an old
binary pays keeps NULL and reads as released, and a `seller` order an old
binary moved to `delivered` reads as released too (only a `paid` order, or one
with a pending cancellation request, waits for a release). The new binary
refuses `fulfillment.release_digital` on either (`not_awaiting_release`). What
is lost is the hold itself: those buyers could open the purchase before the
seller released it.

### Backing out 0092

Additive: an image from before it runs on the migrated database, and an order
that waits for its seller's release becomes readable again under it (the old
read gates on the receipt only). By hand, after the old image is serving:

```sql
ALTER TABLE orders DROP COLUMN IF EXISTS digital_release,
                   DROP COLUMN IF EXISTS digital_released_at;
DELETE FROM _sqlx_migrations WHERE version = 92;
```

The catalog row stays; the table is append-only and the row is harmless to an
older image.

## Bitcoin refunds in the sats received (0093)

0093 drops and re-adds `orders_external_refund_within_total` with one more
bound, `COALESCE(paykit_observed_sats, total_minor)`: a Bitcoin refund is
recorded in the sats the order received, and an overpaid order observed more
than its payable (`paykit_total_sats`). The refunded review resolution has
always recorded that amount, so before 0093 it failed the constraint on an
overpaid order. The bound only widens, so it is added `NOT VALID` like 0060's
and every existing row already satisfies it; `lock_timeout` like 0050.

It then names the unit of every refund already recorded, adding
`external_refund.amount_unit` (`order`, `sat` or `usdt0`) to each record that
has none, the way its writer recorded it: the refunded review resolution (its
`paykit_manual_resolutions` row is written in the refund's own transaction)
recorded a Bitcoin order's frozen observed sats; every other writer the order
total's units; both a USDT-paid order priced in anything but USD in USDT0
units. A cents refund of a fiat-priced Bitcoin order therefore keeps reading
as cents after the release starts recording such refunds in sats. Only the
key is added: the amount, transaction id and `recorded_at` that identify a
mirrored refund (`connectors/outbox.rs`) are unchanged, so nothing mirrors
again. The update touches only rows holding a refund, like 0087's backfill.
Directly rerunnable: a named record is skipped.

**Deploy mode: rolling.** A binary from before 0093 caps
`refund.record_external` at the order total, which the wider bound always
admits, and its review resolution writes the observed amount the wider bound
was made for. It ignores `amount_unit`, and a record it writes during the
rollout names none; the new binary reads such a record with the same rule the
backfill applied (`RefundUnit::unnamed`, with the
`paykit_manual_resolutions` lookup), so it is read in the unit it was written
in. A refund an older Shop sends without `amount_unit` is refused
(`refund_unit_required`) when the new binary would read it as sats on a
fiat-priced order, never recorded in the wrong unit. One path stays
old-binary-shaped: with `CONNECTORS_ENABLED` on, an old replica's connector
worker that consumes the event of a sats refund a new replica recorded on a
fiat-priced order mirrors the sats as order units. Where connectors are on,
finish the rollout (or stop the old replicas' connector workers) before
sellers record Bitcoin refunds. A new binary running before the migration
refuses, with the constraint, only a refund above the payable of an overpaid
order, so the migration applies first, as at every boot.

### Backing out 0093

An image from before it runs on the migrated database and ignores
`amount_unit`. Restoring 0060's bound would make every later write to an
order holding a refund above its payable fail, so keep the wider bound and
the named units, and only forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 93;
```

## Moderation decisions (0094)

0094 creates `moderation_decisions`, the statement of reasons a moderator
records for a restricted listing, shop or review
([moderation-decisions.md](moderation-decisions.md)), with a recipient index
and the append-only trigger `report_decisions` uses. A new table only: no
existing table, row or constraint is touched, and nothing is backfilled.
Directly rerunnable: the table and index are created only if missing and the
trigger is recreated, so it applies again after its version is forgotten.
Its checks hold the same rules as the command's validation.

**Deploy mode: rolling.** A binary from before 0094 never reads the table.
Rows are written only by the `moderation-decision-admin` command, so none
exist until an operator records one. A `moderation_decision` notification
delivered while an older binary serves `GET /v1/notifications` is listed
without its `moderation_decision` field; the next read from a new binary
carries it.

### Backing out 0094

An image from before it runs on the migrated database and ignores the table.
Keep the table and its rows (they are the record of decisions already sent);
only forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 94;
```

## Zone-priced shipping (0095)

0095 adds nullable columns and four checks (the listings profile-or-zones
check and a country-format check on orders, offers and bids), each NOT VALID so
no table is scanned under the lock; nothing is backfilled and no table is
rewritten. `listings.shipping_profile_id` and `listings.shipping_zones` hold
what a listing record references or carries (at most one is set,
`listings_shipping_profile_or_zones`); `shipping_minor` stays as the flat
fallback and keeps pricing every listing with neither set.
`orders.destination_country` and `orders.shipping_quotes` record the country an
order ships to and the quote of each shipping group it was charged;
`offers.destination_country`, `offers.shipping_choice` and
`offers.accepted_shipping_quotes` hold an offer's destination, the buyer's
rate and the quote priced at acceptance; `bids.destination_country` and
`bids.shipping_quote` hold a bid's destination and quote. Each destination
column is an uppercase ISO 3166-1 alpha-2 code or NULL. Directly rerunnable:
every column is added only if missing and each check is dropped and re-added.

**Deploy mode: rolling.** A binary from before 0095 never reads the columns,
and every row it writes leaves them NULL, which prices as before. A listing
registered by a new binary with a profile or zones is priced by the flat
fallback while an older binary serves it, so deploy this service before the
Shop publishes a profile reference.

### Backing out 0095

An image from before it runs on the migrated database and ignores the columns.
Keep them and their rows (they are the record of what each order was charged);
only forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 95;
```

This is safe only while no listing is zone-priced and no zone-priced order,
offer or auction is open. An older binary ignores the profile, the zones and
the quotes, and would charge such a listing its flat fallback. Once any exist,
keep the new image running; to stop zone pricing, set the region mode that
blocks the affected destinations or remove the profile references from the
listings first, and let the open orders, offers and auctions settle.

## Connector product sync (0096)

0096 creates four tables and changes no existing one:
`connector_sync_settings` and `connector_sync_overrides` (the direction of
each field group per connection and per linked listing),
`connector_product_snapshots` (the base of each linked store product per field
group) and `connector_product_changes` (pending store changes for the
seller's Shop, plus the latest resolution per product and group). Every
foreign key cascades from `connector_connections`. Directly rerunnable: each
table and index is created only if missing.

**Deploy mode: rolling.** A binary from before 0096 never reads the tables and
queues nothing; the new binary bases every linked product at its first read.
0097 ships with it and asks for the API to roll before the worker.

### Backing out 0096

An image from before it ignores the tables. Drop them, or keep them and only
forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 96;
```

Nothing else depends on them: pending changes are only a queue for the Shop,
and listings are never written by the service.

## Connector product sync read fences (0097)

0097 adds four nullable columns to `connector_product_snapshots`:
`content_rebased_at`, `price_rebased_at` and `variants_rebased_at` (when the
group's direction last changed for the product; only a read that started
after it may take the group's new base) and `unlinked_at` (the product's link
fence: when a mapping change last linked or unlinked it; a read that started
before it was planned for a previous link, or for none, and is dropped). A
linked product has a snapshot row from its link on, and an unlinked product's
row stays, emptied of its bases, until the connector worker's stock poll
deletes it once its fence is older than `ORPHAN_SNAPSHOT_RETENTION` (twice
the longest catalog walk, 12,000 seconds). A row without a fence (an unlink by
a binary from before 0097) expires by its `created_at` instead. Linking the
product again writes a new row and fence. 0097 inserts an empty row for every
linked product that has none. `rebased_at` from 0096 is copied into each
group's column and is no longer read or written. Directly rerunnable.

**Deploy mode: rolling, together with 0096, the API before the worker.** No
binary that reads `rebased_at` shipped: 0096 and 0097 reach production in one
release. The binary running during the roll predates both migrations and has
no product sync at all, so a mapping change it makes gives a newly linked
product no snapshot row and an unlinked one no fence. That only matters once
a new connector worker is reading products: roll the API (which serves the
mapping routes) before the `connector-worker` and no new read meets a mapping
change from the old binary. A product the old API linked gets its row at its
first read.

### Backing out 0097

An image from before it ignores the columns. Keep them and only forget the
version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 97;
```

## Per-seller inventory rate buckets (0099)

0099 creates `inventory_actor_rate_limits`, one inventory token bucket per
seller pubky and endpoint class (`inventory.adjust`, `inventory.read`),
shared by all of that seller's sessions. It has no foreign key, so revoking or
expiring a session does not refill a seller's budget. It also widens the
`automation_rate_limits` endpoint-class CHECK with `session.create`, spent by
`POST /v1/auth/sessions`, as `NOT VALID` with the complete class list (like
0072). `inventory_rate_limits`, the per-session buckets, stays in place with
its rows; the new binary neither reads nor writes it. Directly rerunnable, with
a short `lock_timeout`.

**Deploy mode: rolling.** A binary from before 0099 keeps its per-session
inventory buckets, never spends `session.create`, and serves the inventory
view to any session with the inventory capability. The per-seller budget, the
session-creation limit and the seller-only inventory view therefore apply once
every instance runs this version; replicas still on the old version keep the
old behaviour until they drain. The environment defaults are unchanged and now
mean per seller: `INVENTORY_AUTHENTICATED_RATE_LIMIT_PER_MINUTE` (120) times
`INVENTORY_RATE_LIMIT_BURST_MULTIPLIER` (2) is 240 tokens shared by a seller's
sessions per class.

### Backing out 0099

An image from before it ignores the new table and never writes the new class.
Keep both and only forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 99;
```

## Homeserver-scoped deletion cursors (0100)

0100 adds three nullable `TEXT` columns, each with a `NOT VALID` check that
it is NULL or a 52-character z-base-32 pubky:
`listing_deletion_cursors.homeserver` (the homeserver the follower's
`event_cursor` counts on), `listings.deleted_event_homeserver` (the
homeserver of a tombstone's `deleted_event_cursor`) and
`listings.revived_from_homeserver` (the homeserver of the revival marker
`revived_from_cursor`). NULL is the homeserver `HOMESERVER_URL` names, which
every existing row and every `fixed` deployment's write keeps. It replaces
the two guard functions of 0050 and 0051 and recreates
`listings_deletion_guard` to also fire on `revived_from_homeserver`: cursors
compare only on one homeserver, a cursor write that changes `homeserver`
may set any cursor, a revival moves the superseded delete's homeserver into
the marker, and the marker's homeserver changes only with a revival
([listing deletion follower](listing-deletion-follower.md)). No default, no
rewrite, no backfill, no index; it sets `lock_timeout` like 0050. Directly
rerunnable: each column is added only if missing, each check is dropped and
re-added, and the functions and trigger are replaced.

**Deploy mode: rolling, under `fixed`.** A binary from before 0100 never
reads the columns; its cursor writes leave `homeserver` as it is and stay
monotonic, and its tombstones leave `deleted_event_homeserver` NULL, as
`fixed` writes it. The revival trigger clears `deleted_event_homeserver`
with the cursor it moves.

**Switch to `pkarr` in a later rollout.** Roll the image out with
`HOMESERVER_RESOLUTION=fixed` (the default) first, and set `pkarr` only in a
separate rollout once every instance runs an image with 0100. While an image
from before 0100 still runs beside a `pkarr` one, its follower writes a
cursor counted on `HOMESERVER_URL`'s homeserver into a row whose
`homeserver` names the seller's own; the guard accepts it (same homeserver,
cursor forward), and the `pkarr` follower then reads that homeserver from a
position in another's numbering and can skip the seller's deletes. Nothing
is lost (checkout's lifecycle gate re-reads the record), but deleted
listings can stay live. The service does not enforce the order: what it
would have to detect is an older image still running, which the database
does not record, and refusing only when 0100 was applied in the same boot
would stop the first `pkarr` instance of a combined rollout but none after
it.

### Backing out 0100

An image from before it runs on the migrated database, with the replaced
guards, which behave as 0051's while every homeserver column is NULL. Under
`HOMESERVER_RESOLUTION=fixed` they all are.

After a `pkarr` deployment, **drain every `pkarr` writer before the first
statement below.** The cursor reset and the marker cleanup are separate
transactions, so a `pkarr` follower pass could write a cursor after the
reset, and a `pkarr` command (`listing.sync`, or a register that reads the
record to revive a listing) could create a tombstone or revival marker after
the cleanup; either leaves a pre-0100 replica a cursor or marker counted on
another homeserver. Stop every replica that runs `HOMESERVER_RESOLUTION=pkarr`,
wait for its in-flight commands to finish, and wait until the follower lease
has ended:

```sql
SELECT holder, lease_until FROM worker_leases WHERE task = 'listing_deletions';
```

Run the statements below only when `lease_until` is in the past. The cursor
guard checks the lease row's holder and fence, not its expiry, so the first
statement still takes its authority from that row. Start no `pkarr` replica
again, and no pre-0100 one before the last statement has run.

Then restart every cursor that names a homeserver on the configured one,
which the older image would otherwise read from a position on another
homeserver. The cursor guard accepts the write under the lease row's holder
and fence, which it share-locks:

```sql
BEGIN;
SELECT set_config('marketplace.listing_deletion_authority',
    (SELECT 'follower:' || holder || ':' || fence
     FROM worker_leases WHERE task = 'listing_deletions'), true);
UPDATE listing_deletion_cursors SET event_cursor = NULL, homeserver = NULL
    WHERE homeserver IS NOT NULL;
COMMIT;
```

Then clear the listing markers that name a homeserver. The older image's
tombstone fence compares a delete's cursor with `revived_from_cursor`
whatever homeserver either counts on, so a marker from another homeserver
could refuse a valid delete and leave the listing live. A tombstone's
cursor from another homeserver becomes such a marker when the listing is
revived. The guard refuses both changes outside a revival, so this runs in
one maintenance transaction with `listings_deletion_guard` disabled; other
writers to `listings` wait on the table lock until it commits, and never
see the guard off. A tombstone keeps `'0'` as its cursor, which every
delete on the configured homeserver follows; the previous values are kept
in `listing_homeserver_markers_0100`:

```sql
BEGIN;
SET LOCAL lock_timeout = '10s';
CREATE TABLE listing_homeserver_markers_0100 AS
    SELECT aggregate_id, deleted_event_cursor, deleted_event_homeserver,
           revived_from_cursor, revived_from_homeserver
    FROM listings
    WHERE deleted_event_homeserver IS NOT NULL OR revived_from_homeserver IS NOT NULL;
ALTER TABLE listings DISABLE TRIGGER listings_deletion_guard;
UPDATE listings SET deleted_event_cursor = '0', deleted_event_homeserver = NULL
    WHERE deleted_event_homeserver IS NOT NULL;
UPDATE listings SET revived_from_cursor = NULL, revived_from_homeserver = NULL
    WHERE revived_from_homeserver IS NOT NULL;
ALTER TABLE listings ENABLE TRIGGER listings_deletion_guard;
COMMIT;
```

Then forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 100;
```

## Single-seller refusals (0101)

0101 appends one row to each append-only refusal-audit catalog for
[single-seller mode](../README.md#single-seller-mode): refusal kind
`seller_not_served` (id 41), surface `seller_route` (id 3) and command kind
`seller_route` (id 44). Like 0082 it inserts with `ON CONFLICT (id) DO
NOTHING` and fails loudly if any of those ids holds anything else, so it is
directly rerunnable. No table, column or index changes.

**Deploy mode: rolling.** An image from before 0101 never writes the new ids
and does not read `STORE_SELLER_PUBKY`; the rows are harmless to it. Set
`STORE_SELLER_PUBKY` only once every serving binary is from 0101 or later:
an older one would serve every seller. Then set it on every replica of the
service and the `connector-worker` at once, on a database no other seller
uses, never replica by replica: a replica still without it serves every
seller, and a row it writes for another seller refuses the next start of
every replica that has it.

### Backing out 0101

An image from before it runs on the migrated database. The catalog rows stay
(the tables are append-only) and are harmless; any refusal-audit buckets that
reference them age out with the ordinary retention. Forget the version:

```sql
DELETE FROM _sqlx_migrations WHERE version = 101;
```

## Store seller binding (0102)

0102 creates the one-row `store_seller_binding` table. Its constant true
primary key prevents a second seller, and its checks require a nonempty
52-character z-base-32 pubky and a `claim` or `env` source. `claimed_at`, the
optional claim session id and the service commit provide the audit trail.

Row-level update and delete triggers and a statement-level truncate trigger
share one function. They refuse unless
`current_setting('marketplace.release_store_binding', true)` is exactly `on`.
Unset, empty and `off` values all refuse. Only the release helper sets that
value, with transaction-local scope. The function and triggers are replace and
drop then create shapes, so the file is directly rerunnable.

Every service and connector-worker boot reads the binding under the shared
advisory lock. Env-pinned boot writes it, claim writes it once, and the
`store-binding-admin release` helper can delete it only while no seller rows
exist and no other service connection is open. The zero-seller-rows scan
shared by boot, claim and release checks `listings`, `orders`, `reservations`
(via `listings`), `connector_connections`, `seller_payment_configs`,
`seller_accepted_payment_options`, `paykit_known_sellers`, `webhook_endpoints`,
`attestation_band_consents`, `shipping_configs`, `drops`,
`seller_stat_attestations`, seller-targeted `moderation_decisions`
(`listing_removed` and `shop_suspended`, excluding buyer/review restrictions)
and `gateway_refund_inbox` (including unmatched rows where `order_id` is
null). This guard does not stop a superuser, the table owner or a database
restore.

**Deploy mode: rolling only between images that contain 0102.** An older image
ignores the binding and claim configuration. There is no down migration.

## Numbers claimed by open pull requests

`main` has 0001 to 0079 (0068 and 0069 were never used). A new migration must
check the open list (`gh pr list`) and take the next free number rather than
assume it is free:

| Number | File | Pull request |
| --- | --- | --- |
| 0080 | `0080_seller_status_confirmed_at.sql` | seller re-confirmation date at payment (LG18) |
| 0081 | `0081_order_return_policy.sql` | listing return policy frozen at payment |
| 0082 | `0082_cancel_return_command_kind.sql` | `return.cancel` refusal-audit command kind |
| 0083 to 0086 | `0083_review_items.sql` to `0086_review_item_keys.sql` | per-item reviews and seller ratings |
| 0089 | `0089_review_withdrawal.sql` | `reviews.public_removed_at` and the `review.withdraw` refusal-audit command kind (0087 and 0088 are the double-blind review window) |
| 0090 | `0090_attestor_publisher.sql` | the attestor publisher's tables and the `returned` annotation outcome |
| 0091 | `0091_seller_confirmed_payment.sql` | `orders.payment_confirmation` and `orders.gateway_payment_seen_at` (seller-confirmed payment) |
| 0092 | `0092_digital_release.sql` | `orders.digital_release`, `orders.digital_released_at` and the `release_digital` command kind (digital release split from payment), stacked on 0091 |
| 0093 | `0093_bitcoin_refund_received_sats.sql` | Bitcoin refunds in the sats received, stacked on 0092 |
| 0094 | `0094_moderation_decisions.sql` | moderation decisions (statements of reasons) and their notification |
| 0095 | `0095_shipping_zones.sql` | zone-priced shipping: listing profile or zones, destination country and quotes on orders, offers and bids |
| 0096 | `0096_connector_product_sync.sql` | connector product sync: sync directions, product snapshots and the change queue for the Shop |
| 0097 | `0097_connector_product_sync_fences.sql` | connector product sync: per-group rebase instants and the unlink fence on product snapshots |
| 0098 | `0098_seller_wallet_receipt_confirmation.sql` | seller confirmations may rest on the seller's wallet Receipt: the `seller_wallet_receipt` basis and `wallet_receipt` |
| 0099 | `0099_inventory_actor_rate_limits.sql` | per-seller inventory rate buckets and the `session.create` automation class |
| 0100 | `0100_homeserver_scoped_deletion_cursors.sql` | homeserver-scoped listing deletion cursors and revival markers (`HOMESERVER_RESOLUTION=pkarr`) |
| 0101 | `0101_single_seller_refusals.sql` | the `seller_not_served` refusal kind and the `seller_route` surface and command kind (single-seller mode), stacked on 0100 |
| 0102 | `0102_store_seller_binding.sql` | permanent one-row seller binding, release triggers and first-boot claim |
| 0103 | `0103_fx_remove_static_rate_ceilings.sql` | replace static FX rate bands with finite positive checks, drop the 1.0 BTC fiat-quote cap, and admit built-in single-seller FX feed providers |
| 0104 to 0112 | `0104_events_sequence_idx.sql` to `0112_offers_negotiating_expiry_idx.sql` | non-blocking concurrent indexes for hot `events`, `orders`, and `offers` queries and sweeps |
| 0113 | `0113_outbox_paykit_quarantine_and_connector_poll_state.sql` | `connector_catalog_poll_state` table for multi-tick catalog cursor persistence and widened `outbox_quarantine_check` for malformed Paykit outbox rows |
| 0114 | `0114_connector_catalog_walk_generation.sql` | `-- no-transaction` per-table transactions adding `connector_connections.catalog_walk_generation` / `catalog_walk_refresh_prepared_at` / `catalog_retry_after`, `connector_catalog_poll_state` `walk_generation` / `walk_token` / `pending_missing_product_ids`, non-blocking `connector_inbound_events.arrival_seq` (`OWNED BY`), `connector_variant_map.stock_epoch` / `webhook_revision_bumps` / `last_webhook_received_at` / `last_webhook_arrival_seq` / `last_catalog_observed_at` / `last_catalog_observed_seq`, and variant-scoped `made_to_order` tracking authority guard via `CREATE OR REPLACE TRIGGER` (rolling-deploy safe for pre-0114 `marketplace-service` API replicas; drain pre-0114 `connector-worker` replicas before starting `0114+` connector workers) |
| 0115 | `0115_paykit_attempt_resolutions.sql` | single-transaction (`sqlx::migrate!()` / `psql -1 -f`) append-only `paykit_attempt_resolutions` audit table (without a blocking `orders` FK), acquiring `EXCLUSIVE` locks in DAG order with `CREATE OR REPLACE TRIGGER` (zero `EXCLUSIVE` -> `ACCESS EXCLUSIVE` rerun lock upgrades), enforcing per-obligation USDT refund-hash uniqueness across both orders and same-order obligations, installing the capture trigger before the in-transaction backfills, preserving prior decisions across pre-0115 reopens, and recording mandatory `confirm-finality` operator notes |
| 0116 | `0116_paykit_completed_check_and_connector_claim_tokens.sql` | `-- no-transaction` single-table transactions adding `orders.paykit_last_check_completed_at`, zero-rewrite database rolling-deploy guards (deferred `payments_fiat_confirmation_provenance_guard` requiring `orders.fiat_verified_by` on fiat confirmations, `orders.payment_finality_fence` + `orders_usdt_payment_finality_fence_guard` fencing every USDT transition into `final` including `NULL -> final` and `reverted -> pending`, and `orders_paykit_request_state_method_guard` blocking `paykit_request_state` on non-Paykit payment methods), plus monotonic `claim_generation`, `unstarted_claim_attempts`, `attempt_floor`, and monotonic `attempts` guards (`connector_order_push_attempts_monotonic_guard`, `connector_order_actions_attempts_monotonic_guard`) preventing retry `attempts = 0` mixed-version ABA collisions without multi-table DDL deadlocks |

Coordination note on `0104`: open PR #216 (`0104_locks_claim_generation.sql`) has not run in staging or production (`main` is at `0103`). Because `migrations::tolerating_newer` tolerates only applied versions strictly newer than a build's highest version (refusing any lower-numbered gap backfilled later during a rolling deploy or rollback), `main` keeps contiguous numbering from `0103` (`0104..0116` here); whichever of #216 or #237 merges second rebases onto `main` and renumbers onto the new tip before merge.

This table describes unmerged work and goes stale as pull requests land; trust
`crates/service/migrations/` on `main` over it. sqlx does not reject two files
with the same version, so a clash shows up only as a failed start, never in
review.

## Sealed delivery addresses (0057)

`0057_encrypted_delivery_address.sql` adds `orders.delivery_address_envelope`
and `orders.delivery_key_id`, two `NOT VALID`-then-`VALIDATE` constraints
(the pair travels together at exactly 2,096 bytes and a 32-hex key id; a
plaintext address and an envelope never share a row), and clears
`delivery_address` on orders already in a final state. The sweep is an UPDATE,
so it drops `orders_total_balance` and re-adds it `NOT VALID` around itself, as
0043 does: staging's tax-era orders break that constraint and would otherwise
abort the file. Number 0055 belongs to the owner-held key custody release
table (#92).

## Multi-currency FX (0061)

`0061_multi_currency_fx.sql` is additive and directly rerunnable. It widens
`fx_rate_samples` from USD only to the seven fiat currencies (the currency
check) with per-currency rate checks (originally static bands, later replaced
by finite positive checks and widened FX sources in migration 0103), and adds
the six `usd_conversion_*` columns with an all-or-nothing, currency-matching
check to `orders` and `paykit_superseded_attempts`. Constraints are `NOT VALID`
then validated. See `docs/multi-currency.md`.

It follows 0060 (the single Paykit bind) in number and in the branch it is
stacked on, and reads or writes nothing 0060 creates. A binary from before
0061 ignores the new columns, and its sampler inserts only USD rows, which
both constraints admit, so a rolling replacement is safe. After 0061 the new
sampler needs about three minutes of samples before a non-USD price can be
quoted.

## Per-variant inventory (0070)

`0070_variant_inventory.sql` is additive and directly rerunnable. It takes
number 0070 and reads and writes nothing from 0060 to 0069 (0062 to 0069 are
the connectors'): it depends only on `listings` and `reservations`. See [per-variant stock](api.md#per-variant-stock).

- `listing_variant_inventory` (new table): one row per variant,
  `(listing_aggregate_id, variant_id)` primary key, `enabled`, `position`,
  `sku`, and `total`/`available`/`reserved`/`sold` quantities with the same
  balance check as `listings`. `variant_id = ''` is the implicit row of a
  listing that sells one variant (no sku, enabled, position 0).
- `listings.variant_availability` (nullable `JSONB`, no default, no rewrite):
  the public per-variant view, written only by the roll-up trigger.
- `reservations.variant_id` (nullable `TEXT`): the variant row a reservation
  holds. `NULL` is the implicit row, which is every reservation that exists.
- `listing_variant_conversion_blocks` (new table, one row per listing): the
  operator-visible marker of a listing whose record lists two or more enabled
  variants but that cannot convert yet. `reason` is `open_holds`,
  `unattributable_sales`, `adjusted_total` or `below_committed` (see
  [api.md](api.md#per-variant-stock)); `attempts`, `first_blocked_at` and `last_attempt_at`
  show how long and how often. A sync upserts it while the listing is blocked
  and deletes it when the listing converts or its record stops listing several
  variants. `scripts/variant-conversion-sweep.sh` (read-only, like
  `listing-record-sweep.sh`) lists it and prints the `sync-many` body that
  retries those listings; `sync-many` reports the state per item.
- Backfill: one implicit row per listing that has none, equal to the listing's
  totals. A rerun adds nothing to a listing that already has rows, so it never
  re-adds an implicit row beside keyed rows. The statement reads `listings`
  and inserts into the new table; it takes no lock on `listings`.
- Three triggers keep the listing's quantity columns the sum of its rows in
  the same statement as every change: `listing_variant_inventory_roll_up`
  (rows to listing), `listings_variant_rows_follow` (a direct write of the
  listing's quantity columns, to the implicit row) and
  `listings_implicit_variant_row` (every new listing has its implicit row).

No index is built on an existing table. `ALTER TABLE ... ADD COLUMN` adds
nullable columns without a default, and the file sets `lock_timeout` like 0050,
so creating the triggers on `listings` fails the start instead of queueing
behind a long transaction.

**Deploy mode: rolling.** A binary from before 0070 keeps working on a listing
that sells one variant: its write of the listing's totals is copied into the
implicit row, and its `INSERT INTO listings` gets an implicit row from the
insert trigger. It cannot sell a listing that tracks several variants: its
write of that listing's totals raises `check_violation` (`listing ... tracks
stock per variant`) and rolls that transaction back, instead of selling units
the variant rows do not know about. A listing becomes variant-tracked only when
a new binary reads a record with two or more enabled variants, so during the
overlap an old replica refuses only those listings. Roll forward rather than
back once a listing tracks variants: a binary that predates 0070 would refuse
every sale of it.

The backfill gives every existing listing one implicit row, because a
migration cannot read the seller's homeserver record. A listing whose record
lists two or more enabled variants becomes variant-tracked at its next sync.
After the deploy, run `sync-many` over the live listings that have several
variants so they convert at once (a listing with open holds, or with sales that
do not attribute to the record's variants, converts at a later sync and shows
in `scripts/variant-conversion-sweep.sh` until then).

**Totals that counted a disabled variant.** Before 0070 a listing that sold one
variant counted the stock of the record's disabled variants in its total. The
first sync of the record after the deploy recomputes the total from the enabled
variants: at the same record revision while the total is still exactly the old
sum (a seller's `inventory.adjust` has moved it otherwise, and stays), and at
any newer revision as for every edit. The new total is never below the units
already reserved or sold. For a listing whose enabled stock is below its sold
units the total becomes the sold units and the listing reads `sold`. Listings
with no disabled variant are untouched. `sync-many` over the live listings
applies it at once.

`crates/service/tests/migration_0070_test.rs` (serial: it replays 0032 on a
scratch database) pins the backfill on a database migrated through 0061 (the last migration
before 0070 in this tree; 0062 to 0069 are the connectors' and are not here), the
rerun, each trigger, the old-binary write, and the table's checks.

## Remove static FX rate ceilings and quote caps (0103)

`0103_fx_remove_static_rate_ceilings.sql` is additive and directly rerunnable.
It replaces the hardcoded per-currency market-price bands on
`fx_rate_samples_rate_check` (0024 and 0061) with a finite positive rate check
(`rate > 0 AND rate < 'Infinity'::numeric`), removes the `100000000` satoshi
ceiling from `orders_fx_quote_check`, and widens the FX source checks on
`fx_rate_samples`, `orders`, and `paykit_superseded_attempts` to admit the
built-in single-seller feed providers (`blocktank`, `kraken`, `coinbase`,
`mempool`, `bitstamp`). The file uses `-- no-transaction` so each short
`DROP CONSTRAINT` plus `ADD CONSTRAINT ... NOT VALID` commits and releases
`ACCESS EXCLUSIVE` before `VALIDATE CONSTRAINT` runs in a separate transaction
under `lock_timeout = '10s'`.
