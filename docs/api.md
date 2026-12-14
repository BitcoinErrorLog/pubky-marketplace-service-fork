# Seller automation API reference

This is the reference for the HTTP surface of the marketplace service that a
seller's own tooling (inventory sync, order export, webhook consumers) uses.
It is written from the code in `crates/service/src/` (`http.rs`,
`automation.rs`, `inventory.rs`, `auth.rs`, `config.rs`, `grant.rs`) and the
Rust tests next to it. Where the code and this page disagree, the code wins;
please fix the page.

The TypeScript client is the Shop SDK
[`@bitcoinerrorlog/pubky-shop`](https://www.npmjs.com/package/@bitcoinerrorlog/pubky-shop)
(v0.1.6 at the time of writing; source at
[`BitcoinErrorLog/pubky-shop`](https://github.com/BitcoinErrorLog/pubky-shop)).
Its README is the guide for using these endpoints from Node or a browser; this
page is the wire-level contract it is built against. For the command envelope
used by `POST /v1/commands` (buyer and seller state changes) see
[Command envelope](../README.md#command-envelope-adr-0019-3) in the README; it
is not repeated here.

Contents:

- [Conventions](#conventions)
- [Stability](#stability)
- [Route table](#route-table)
- [Authentication and sessions](#authentication-and-sessions)
- [Error envelopes](#error-envelopes)
- [Rate limits](#rate-limits)
- [Seller exports](#seller-exports)
- [Event feed](#event-feed)
- [Shipping and tracking commands](#shipping-and-tracking-commands)
- [Batch sync (`sync-many`)](#batch-sync-sync-many)
- [Inventory](#inventory)
- [Webhooks](#webhooks)
- [Store connectors](#store-connectors)
- [Operational endpoints](#operational-endpoints)
- [Grant-flow routes (Shop BFF)](#grant-flow-routes-shop-bff)
- [Grant sessions](#grant-sessions)
- [OpenAPI](#openapi)

## Conventions

- All request and response bodies are JSON (`content-type: application/json`)
  unless stated otherwise. `POST /v1/auth/sessions` is the one exception: its
  request body is raw bytes.
- Timestamps in responses are RFC 3339 UTC with millisecond precision
  (`2023-11-14T22:13:20.000Z`).
- Identifiers: a pubky is the z-base-32 public key string; a listing
  aggregate id is `listing:{seller_pubky}_{listing_id}`.
- Authenticated requests send `Authorization: Bearer <token>` where the token
  came from `POST /v1/auth/sessions`.
- CORS: only the exact origins in `ALLOWED_ORIGINS` are allowed. Allowed
  request headers are `Content-Type`, `Authorization` and `Idempotency-Key`;
  allowed methods are `GET`, `POST`, `PUT`, `PATCH`, `DELETE`. Responses to an
  allowed origin carry `Access-Control-Allow-Origin` and expose `Retry-After`
  through `Access-Control-Expose-Headers`. For a disallowed origin both of
  those headers are omitted, so the browser blocks the request and cannot read
  the response. A disallowed `OPTIONS` preflight still carries
  `Access-Control-Allow-Methods` and `Access-Control-Allow-Headers`; the
  missing `Access-Control-Allow-Origin` is what fails it. Server-to-server
  clients are not subject to CORS.
- Axum extractor failures (a body that is not valid JSON, a query parameter of
  the wrong type) are answered by the framework with a plain-text body and no
  envelope. Treat any non-JSON error body as a malformed request.

## Stability

This is a judgement from the code and its tests, not a published SemVer
promise. No consumer other than the Shop SDK is known.

| Surface | Status | Evidence |
| --- | --- | --- |
| `POST /v1/auth/sessions` token exchange and bearer format | Stable | Used by every authenticated surface; covered by `auth` tests. |
| Capability gate (inventory scope `/pub/pubky.app/marketplace-service/v1/` read+write) | Stable | Enforced by middleware and handlers. |
| Inventory adjust / projection (`schema_version: 1`) | Stable | Generated JSON Schemas (`inventory_adjust_schema`, `inventory_projection_schema`) and a checked contract sample at `contracts/samples/inventory.json`. |
| Webhook signing: header names, `v1=` HMAC framing, `Pubky-Webhook-Version: 1` | Stable | Pinned by `signature_framing_matches_the_cross_language_vector` and `outbound_headers_and_raw_body_are_exact_and_stable`. |
| Rate-limit behaviour and `429` envelope | Stable | Covered by automation tests. |
| Export and event envelopes (`seller_listing_export`, `seller_order_export`, `seller_event_feed`) | Experimental | They carry `schema_version: 1` but are built from `serde_json::Value`, with no generated schema or checked sample. Fields may be added. Record shapes inside `listings[]` follow the projection tables. |
| Event `data` object | Experimental | Always `{}` today; it is reserved for future per-event payloads. |
| Event `type` values | Experimental | The set is open and grows with the domain (see [Event feed](#event-feed)). Consumers must ignore unknown types. |
| Session `label` / `metadata` | Experimental | Informational only. |
| Grant-flow routes (`/v1/auth/grant-flows/*`) | Experimental, Shop-BFF internal | Not a public contract; see [below](#grant-flow-routes-shop-bff). |
| `POST /v1/auth/grant-sessions` | Experimental | Off unless `MARKETPLACE_GRANT_SESSION_ENABLED`; covered by `grant_session` tests. See [Grant sessions](#grant-sessions). |
| `/v0/*` routes | Experimental | The `v0` prefix is deliberate: payment, shipping and address routes can change. |

## Route table

"Session" means a valid bearer token. "Inventory capability" means a session
whose verified grant covers `/pub/pubky.app/marketplace-service/v1/` with read
and write. "Automation" means the inventory capability plus the
[automation rate limit](#rate-limits).

### Public (no bearer)

| Method | Path | Notes |
| --- | --- | --- |
| GET | `/health` | [Operational endpoints](#operational-endpoints) |
| GET | `/ready` | [Operational endpoints](#operational-endpoints) |
| GET | `/v1/store` | Public single-seller claim state. `404` in marketplace mode. See [Store claim](#store-claim). |
| POST | `/v1/auth/sessions` | Exchange an AuthToken for a bearer; consumes the `session.create` rate limit of the token's pubky. |
| GET | `/v1/auth/sessions` | Needs a bearer with the inventory capability (checked in the handler); consumes the `session.admin` rate limit. |
| POST | `/v1/auth/grant-session-challenges` | Issue a short-lived challenge for a grant session. `404 grant_session_unavailable` unless `MARKETPLACE_GRANT_SESSION_ENABLED`. See [Grant sessions](#grant-sessions). |
| POST | `/v1/auth/grant-sessions` | Mint a bearer from a Shop sign-in grant, an issued challenge and a custom proof. `404 grant_session_unavailable` unless `MARKETPLACE_GRANT_SESSION_ENABLED`. See [Grant sessions](#grant-sessions). |
| POST | `/v1/auth/grant-flows` | Grant-flow (Shop BFF). Only mounted when `MARKETPLACE_GRANT_FLOW_ENABLED` is set. |
| GET | `/v1/auth/grant-flows/{flow_id}` | Grant-flow (Shop BFF). |
| POST | `/v1/auth/grant-flows/{flow_id}/cancel` | Grant-flow (Shop BFF). |
| POST | `/v1/auth/grant-flows/{flow_id}/result-nonces` | Grant-flow (Shop BFF). |
| POST | `/v1/auth/grant-flows/{flow_id}/result-ticket` | Grant-flow (Shop BFF). |
| POST | `/v1/auth/grant-flows/{flow_id}/claim` | Grant-flow (Shop BFF). |
| GET | `/v0/sellers/{pubky}/payment-config` | Public payment configuration of a seller. |
| GET | `/v0/payment-methods/{method}/sellers` | Seller keys with `bitcoin`, `paypal` or (USDT flag on) `usdt` configured and enabled, for the marketplace filter. Stored config, never Paykit health. Paged by `after`/`limit`. See the README's _Payment-method seller set_. |
| GET | `/v0/sellers/{pubky}/connector-status` | The stores a buyer may share an address with and each store's recipient public key. Public; answers an empty list while connectors are off. See [Store connectors](#store-connectors). |
| POST | `/v1/connectors/webhooks/woocommerce/c/{connection_id}` | A WooCommerce connection's own webhooks. Authenticity is the store's signature under that connection's secret. See [Store connectors](#store-connectors). |
| POST | `/v1/connectors/shopify/c/{connection_id}/webhooks` | Webhook from a merchant's own Shopify app, including the privacy topics; verified with that connection's app secret. |
| GET | `/v1/connectors/shopify/c/{connection_id}/launch` | The connection's App URL: verified with its app secret, then redirects to authorize. |
| GET | `/v1/connectors/shopify/c/{connection_id}/oauth/callback` | The connection's OAuth callback. |
| POST | `/v1/connectors/woocommerce/oauth/callback` | WooCommerce's key callback, `user_id` is the draft's nonce. |
| GET | `/v0/drops/{seller_pubky}/{drop_id}` | Public drop read. |
| GET | `/v0/listings/{seller_pubky}/{listing_id}/availability` | Stock state of one listing, state only. See [Public listing availability](#public-listing-availability). |
| POST | `/v0/address/suggest` | Address autocomplete. |
| POST | `/v0/paypal/ipn` | PayPal IPN callback. Unauthenticated by nature; authenticity is the PayPal postback. See [paypal-refund-ipn.md](paypal-refund-ipn.md). |

### Session

| Method | Path |
| --- | --- |
| POST | `/v1/store/claim` |
| POST | `/v1/commands` |
| GET | `/v1/listings/{aggregate_id}` |
| GET | `/v1/listings/{aggregate_id}/bids` |
| GET | `/v1/listings/{aggregate_id}/pickup-details` |
| GET | `/v1/listings/{aggregate_id}/digital-delivery` |
| GET | `/v1/sellers/{seller_pubky}/annual-limit` |
| GET | `/v1/drops/{aggregate_id}` |
| GET | `/v1/drops/{aggregate_id}/me` |
| GET | `/v1/offers` |
| GET | `/v1/orders` |
| GET | `/v1/orders/{id}` |
| GET | `/v1/orders/{id}/pickup-details` |
| GET | `/v1/orders/{id}/delivery-email` |
| GET | `/v1/orders/{id}/digital-evidence` |
| GET | `/v1/orders/{id}/digital-delivery/{line_index}` |
| GET | `/v1/orders/{id}/review-attestation` |
| GET | `/v1/orders/{id}/review-attestations` |
| GET | `/v1/sellers/{pubky}/band-consent` |
| GET | `/v1/payments/{id}` |
| GET | `/v1/receipts/{id}` |
| GET | `/v1/receipts/{id}/attestation` |
| GET | `/v1/receipts/{id}/edition-attestation` |
| GET | `/v1/notifications` |
| GET | `/v1/me/priv-keys` |
| POST | `/v1/me/priv-keys/release` |
| PUT, GET | `/v0/sellers/me/payment-config` |
| POST | `/v0/orders/{id}/payment-method` |
| POST | `/v0/orders/{id}/fiat/mark-paid` |
| POST | `/v0/orders/{id}/fiat/confirm-received` |
| POST | `/v0/orders/{id}/confirm-bitcoin-payment` |
| POST | `/v0/orders/{id}/bitcoin/resolve` |
| GET, POST | `/v1/connectors` |
| GET | `/v1/connectors/alerts` |
| POST | `/v1/connectors/resolve` |
| POST | `/v1/connectors/alerts/{id}/resolve` |
| DELETE | `/v1/connectors/{id}` |
| GET | `/v1/connectors/{id}/catalog` |
| GET | `/v1/connectors/{id}/check` |
| PUT | `/v1/connectors/{id}/credentials` |
| GET, PUT | `/v1/connectors/{id}/mappings` |
| GET, PUT | `/v1/connectors/{id}/selection` |
| GET, PUT | `/v1/connectors/{id}/sync` |
| PUT | `/v1/connectors/{id}/sync/listings/{listing_id}` |
| GET | `/v1/connectors/{id}/changes` |
| POST | `/v1/connectors/{id}/changes/{change_id}/resolve` |
| PUT | `/v1/connectors/{id}/settings` |
| PUT | `/v1/connectors/{id}/woocommerce/keys` |
| GET | `/v1/connectors/{id}/pushes` |
| POST | `/v1/connectors/{id}/pushes/{order}/retry` |

These are the buyer and seller application routes. Authorization on them is
per resource (participants only) and per command (keyed on the session's
actor pubky); they are described in the README sections for the feature each
belongs to. Reads of sealed material (`pickup-details`, `delivery-email`,
`digital-*`) answer `Cache-Control: no-store`.

### Inventory capability

| Method | Path | Notes |
| --- | --- | --- |
| POST | `/v1/inventory/adjust` | [Inventory](#inventory) |
| GET | `/v1/inventory/listings/{aggregate_id}` | [Inventory](#inventory) |

### Automation (inventory capability and automation rate limit)

| Method | Path | Rate class | Notes |
| --- | --- | --- | --- |
| PATCH | `/v1/auth/sessions/{id}` | `session.admin` | [Session management](#session-management) |
| DELETE | `/v1/auth/sessions/{id}` | `session.admin` | [Session management](#session-management) |
| GET | `/v1/sellers/{pubky}/listings` | `export.listings` | [Seller exports](#seller-exports) |
| GET | `/v1/listings/{seller}/{listing_id}` | `export.listings` | [Seller exports](#seller-exports) |
| GET | `/v1/sellers/{pubky}/orders` | `export.orders` | [Seller exports](#seller-exports) |
| GET | `/v1/sellers/{pubky}/events` | `events.read` | [Event feed](#event-feed) |
| POST | `/v1/listings/sync-many` | `listing.sync_many` | [Batch sync](#batch-sync-sync-many) |
| POST | `/v1/webhooks` | `webhook.admin` | [Webhooks](#webhooks) |
| POST | `/v1/webhooks/{id}/rotate` | `webhook.admin` | [Webhooks](#webhooks) |
| DELETE | `/v1/webhooks/{id}` | `webhook.admin` | [Webhooks](#webhooks) |

Middleware order on the automation routes is: bearer check (`401`), inventory
capability check (`403 capability_required`), store guard (`503 STORE_UNCLAIMED`
or `409 SELLER_NOT_SERVED`), automation rate limit (`429`), then the handler.
Request bodies are limited to 64 KiB (inventory: 4096 bytes).

## Authentication and sessions

### Create a session: `POST /v1/auth/sessions`

The request body is the raw postcard-encoded Pubky `AuthToken` bytes (not
JSON, not base64). The service verifies the token with `pubky-common` 0.16.1.
A token is accepted when its timestamp is within `AUTH_TOKEN_WINDOW_SECONDS`
(120) of server time (the library's own window is 180 s) and is single use:
the `(public key, timestamp)` identity is recorded in `auth_token_uses`, so a
replay is rejected.

`201 Created`:

```json
{
  "token": "<32 random bytes, base64url without padding>",
  "session_id": "<uuid>",
  "pubky": "<z-base-32 public key>",
  "capabilities": ["/pub/pubky.app/marketplace-service/v1/:rw"],
  "expires_at": "2026-10-13T08:00:00.000Z"
}
```

- The session lives `AUTH_SESSION_TTL_SECONDS` (86400) seconds. Only the
  SHA-256 of the token is stored; the token cannot be recovered later.
- `capabilities` is the normalized verified grant from the AuthToken. It is
  persisted in `auth_sessions.capabilities` and enforced by the inventory
  capability middleware and handlers. A token whose grant lacks the inventory
  scope still gets a session, but cannot use the inventory or automation
  routes (`403 capability_required`).
- The grant a seller tool should request for automation is
  `/pub/pubky.app/marketplace-service/v1/:rw`. The Shop sign-in flow requests
  `/pub/pubky.app/marketplace-service/v1/:rw,/priv/pubky.app/:rw` (the second
  scope is only needed for `GET /v1/me/priv-keys` and
  `POST /v1/me/priv-keys/release`, see [private data key
  custody](priv-key-custody.md)).
- Failures use the [auth envelope](#error-envelopes): `401` for an invalid,
  stale or replayed token.
- Each verified token spends one `session.create` token of its pubky's
  [automation bucket](#automation-limiter), before the replay check; an invalid
  token spends nothing. When the bucket is empty the answer is `429` with
  `Retry-After: <integer seconds>` and
  `{"ok":false,"error":{"code":"rate_limited","message":"..."}}`, and no session
  is stored.

### Using the token

Send `Authorization: Bearer <token>`. A missing, malformed, unknown, revoked
or expired token is `401` with `{"error":{"message":"..."}}`.

### Session management

`GET /v1/auth/sessions` (inventory capability; `session.admin` rate limit)
lists the caller's own sessions, newest first, at most 200, including revoked
ones:

```json
{
  "schema_version": 1,
  "sessions": [
    {
      "id": "<uuid>",
      "label": "warehouse-sync",
      "metadata": {},
      "capabilities": ["/pub/pubky.app/marketplace-service/v1/:rw"],
      "created_at": "2026-10-12T08:00:00.000Z",
      "expires_at": "2026-10-13T08:00:00.000Z",
      "last_used_at": "2026-10-12T09:30:00.000Z",
      "revoked_at": null
    }
  ]
}
```

`PATCH /v1/auth/sessions/{id}` sets a label and metadata on one of the
caller's sessions. Body (unknown fields are rejected):

```json
{ "label": "warehouse-sync", "metadata": { "host": "wh-01" } }
```

- `label` is optional; when present it must be non-empty, at most 80 bytes and
  contain no control characters.
- `metadata` defaults to `{}`; it must be a JSON object of at most 2048 bytes.
- Invalid input is `422`. A revoked session or a session owned by someone else
  is `404`.
- Success: `{"schema_version":1,"id":"<uuid>","label":"...","metadata":{...}}`.

`DELETE /v1/auth/sessions/{id}` revokes a session: `204`. It is idempotent for
the caller's own session. A foreign or unknown id is `404`. Revoking takes
effect immediately for every route.

Errors on these three routes use the minimal auth envelope
`{"error":{"message":"..."}}` (no `code`); only a missing capability returns
the coded `capability_required` envelope.

## Error envelopes

The service has four envelope shapes. Which one you get depends on where the
request failed, so clients should branch on HTTP status first, and parse
`error.code` when it is present.

1. Auth and session routes (bearer check, `create_session`, session
   `PATCH`/`DELETE`):

   ```json
   { "error": { "message": "invalid marketplace bearer" } }
   ```

2. Automation routes (exports, event feed, webhooks, sync-many):

   ```json
   { "ok": false, "error": { "code": "invalid_cursor", "message": "The cursor is invalid." } }
   ```

3. Inventory routes, and `capability_required` from the capability gate:

   ```json
   {
     "schema_version": 1,
     "ok": false,
     "error": {
       "code": "revision_conflict",
       "message": "...",
       "current_revision": 7
     }
   }
   ```

   `current_revision` appears only on revision conflicts. `rate_limited` adds
   `limit_class`.

4. Commands (`POST /v1/commands`, and each item inside `sync-many`):

   ```json
   {
     "ok": false,
     "error": { "code": "REVISION_CONFLICT", "message": "...", "current_revision": 3 }
   }
   ```

   Codes here are SCREAMING_SNAKE_CASE and map to HTTP status as follows.

   | Code | HTTP |
   | --- | --- |
   | `INVALID_COMMAND` | 422 |
   | `UNAUTHORIZED` | 403 |
   | `NOT_FOUND` | 404 |
   | `REVISION_CONFLICT`, `IDEMPOTENCY_CONFLICT`, `INSUFFICIENT_INVENTORY`, `INVARIANT_VIOLATION`, `OFFER_EXPIRED`, `INVALID_STATE`, `AUCTION_CLOSED`, `BID_TOO_LOW`, `SELLER_REGISTRATION_REQUIRED` | 409 |
   | `AWARD_EXPIRED`, `AWARD_ALREADY_CONVERTED`, `AWARD_QUANTITY_MISMATCH`, `AWARD_VARIANT_MISMATCH`, `AWARD_LISTING_CHANGED`, `AWARD_HOLD_MISSING` | 409 |
   | `LISTING_MODERATED`, `LISTING_NOT_ACTIVE`, `SELLER_NOT_SERVED`, `STORE_ALREADY_CLAIMED` | 409 |
| `STORE_UNCLAIMED` | 503 |
   | `SHIPPING_UNAVAILABLE_TO_COUNTRY`, `SHIPPING_UNAVAILABLE`, `SHIPPING_CHANGED` | 409 |
   | `SELLER_UNAVAILABLE_IN_REGION`, `SELLER_ANNUAL_LIMIT_REACHED`, `DIGITAL_UNAVAILABLE_IN_REGION`, `COMMERCE_UNAVAILABLE_IN_REGION` | 409 |
   | `UPSTREAM_UNAVAILABLE` | 503 (retriable) |
   | `RATE_LIMITED` (`sync-many` items only) | 429 (retriable after `retry_after_seconds`) |
   | `BATCH_DEADLINE_EXCEEDED` (`sync-many` items only) | 503 (retriable) |

   A command error may also carry `issues` and `reason` fields.

   `LISTING_MODERATED` refuses `checkout.create`, `offer.checkout`,
   `offer.create`, `offer.counter`, `offer.accept`, `auction.place_bid` and
   the first `payment.prepare_locks` of a payment, and it refuses
   `POST /v0/orders/{id}/payment-method` (with `reason: "listing_moderated"`)
   on an order whose listing was moderated after the order was created,
   when the marketplace index reports the listing, or its seller, as
   moderated (see [Listing moderation](../README.md#listing-moderation)). It is a
   409, not a 403, because clients read a 403 on a command as a session problem.

   `SELLER_NOT_SERVED` refuses, in a single-seller deployment
   (`STORE_SELLER_PUBKY` set), every command that names another seller's
   listing, drop, settings, offer, order or payment, before the command's
   transaction and without writing anything. Signed-in routes that act for a
   seller, or name another seller's record in their path, answer it too, in
   this command envelope (`{"ok":false,"error":{"code":"SELLER_NOT_SERVED",...}}`,
   HTTP 409) whatever envelope the route uses otherwise. So does any route
   missing from the deployment's scope table, signed in or not, and a method
   a path does not serve, which a marketplace answers with 405. A marketplace
   deployment never returns it (see
   [Single-seller mode](../README.md#single-seller-mode)).

   `LISTING_NOT_ACTIVE` refuses `checkout.create`, `offer.create`,
   `offer.counter`, `offer.accept` and `auction.place_bid` when the seller's
   current homeserver record for a listing is not `active`. `reason` is
   `listing_paused`, `listing_ended` or `listing_removed` (also used when the
   homeserver no longer has the record), or `listing_not_active` for any other
   state. `offer.checkout`, the first `payment.prepare_locks`, `auction.close`
   and `POST /v0/orders/{id}/payment-method` are refused only for
   `listing_removed`. When the homeserver cannot answer, those commands are
   refused with `UPSTREAM_UNAVAILABLE` instead (see
   [Listing lifecycle](../README.md#listing-lifecycle)).

   `offer.counter`, `offer.accept`, `payment.sandbox_advance`,
   `payment.prepare_locks` and `POST /v0/orders/{id}/payment-method` read
   the seller's homeserver before their database transaction (see
   [Homeserver reads](../README.md#homeserver-reads)). One whose offer,
   order or payment changed in between, so that the transaction needs a
   record that was not read, is refused with `UPSTREAM_UNAVAILABLE`.
   Nothing was changed; retry shortly. A replayed command is still answered
   from its stored result.

   `BID_TOO_LOW` refuses an `auction.place_bid` whose maximum is under the
   bidder's minimum next bid. While no bid stands the minimum is the starting
   bid, so an opening bid may equal it (the visible price stays at the
   starting bid whatever the opener's maximum). Once a bid stands it is the
   visible price plus the minimum increment, and a bidder raising their own
   maximum must also exceed their previous maximum by one minor unit. The
   authenticated listing projection carries the bidder's figure as
   `viewer_bid.minimum_next_bid`.

   `SELLER_UNAVAILABLE_IN_REGION` and `SELLER_ANNUAL_LIMIT_REACHED` exist only
   while `EU_FENCE_ENABLED` is on, or `REGION_MODES` restricts a region (see
   [EU scope fence](../README.md#eu-scope-fence)).
   With it on, `checkout.create`, `offer.create`, `offer.checkout` and
   `auction.place_bid` must carry `payload.buyer_country` (ISO 3166-1 alpha-2,
   uppercase; 422 `INVALID_COMMAND` with an issue at `payload.buyer_country`
   without it). `SELLER_UNAVAILABLE_IN_REGION` has `reason` `business_seller`
   or `undeclared_seller` (the buyer is in the EU-27 or GB and the seller's shop
   record does not declare `sellerStatus: "private"`), or
   `private_seller_reconfirmation_required` (a private seller reached 29 sales
   or EUR 2,000 to EU buyers since their `sellerStatusConfirmedAt`); it is also
   the answer from payment start, and the payment-time counterpart of the
   `SELLER_ANNUAL_LIMIT_REACHED` behaviour below: money already on chain when
   the point is crossed goes to `manual_review` and can only be resolved as
   `refunded`.
   `SELLER_ANNUAL_LIMIT_REACHED` has `reason` `annual_sales_limit` or
   `annual_amount_limit`: a seller whose shop country is in the EU-27 stops at 29
   paid orders or EUR 2,000 of paid orders this calendar year (UTC), whichever
   comes first; open orders do not count. It is also the answer when a payment
   would cross the limit, from `POST /v0/orders/{id}/payment-method`, from
   `payment.prepare_locks` and from the sandbox payment, and to
   `POST /v0/orders/{id}/confirm-bitcoin-payment` for a seller whose own
   confirmation would cross it. A payment that settles after the last slot is
   gone is not refused (the funds are already on their way): it goes to
   `manual_review` and can only be resolved as `refunded`. A seller with no
   usable shop country has no limit. A shop
   record the service cannot read is refused with `UPSTREAM_UNAVAILABLE`.

   `DIGITAL_UNAVAILABLE_IN_REGION` exists only while
   `DIGITAL_REGION_BLOCK_ENABLED` is on or `REGION_MODES` sets a nuanced region
   or `UNKNOWN=nuanced` (see
   [Digital sales to EU and UK buyers](../README.md#digital-sales-to-eu-and-uk-buyers)):
   `checkout.create` and `offer.checkout` with a digital line, from a buyer whose
   `payload.buyer_country` is in the EU-27 (`reason: "eu_buyer"`) or is `GB`
   (`reason: "gb_buyer"`), or whose request country (the header named by
   `CLIENT_COUNTRY_HEADER`, set by the trusted edge from the client's IP) is in
   the EU-27 (`reason: "eu_ip"`) or is `GB` (`reason: "gb_ip"`). An absent or
   unusable request country (`XX`, `ZZ`, `T1`) defaults to `open` (including
   under `DIGITAL_REGION_BLOCK_ENABLED`); it is refused here with `reason:
   "buyer_region_unknown"` only when `REGION_MODES` explicitly sets
   `UNKNOWN=nuanced` (with `UNKNOWN=blocked`, the commerce gate refuses earlier
   with `COMMERCE_UNAVAILABLE_IN_REGION`). Such a command must carry
   `buyer_country` (422 `INVALID_COMMAND` without it).

   `COMMERCE_UNAVAILABLE_IN_REGION` exists only while `REGION_MODES` blocks a
   region or sets `UNKNOWN=blocked` (see [Region modes](../README.md#region-modes)).
   On `checkout.create`, `offer.create`, `offer.checkout` and `auction.place_bid`
   (`payload.buyer_country` is optional here: the request country decides when
   known, and a declared country is checked when present), `reason` is
   `buyer_region_blocked` (the declared country is blocked), `buyer_ip_blocked`
   (the request country from the header named by `CLIENT_COUNTRY_HEADER` is
   blocked, whatever the buyer declared), `buyer_region_unknown` (no usable
   request country while `UNKNOWN=blocked` is explicitly configured; also the
   answer to a seller's own interactive request in that case), or
   `destination_region_blocked` (the `destination_country` is blocked; message
   "Shipping to that country isn't available yet."). On `payment.prepare_locks`
   and the first `POST /v0/orders/{id}/payment-method` of an already-admitted
   order, the service checks the order's stored declared `buyer_country`
   (`buyer_region_blocked`), `destination_country`
   (`destination_region_blocked`), and seller shop country
   (`SELLER_UNAVAILABLE_IN_REGION` / `seller_region_blocked`) without
   re-checking the live request IP. The message is "Buying and selling aren't
   available in your region yet." or, for an unknown origin, "We can't tell
   where you are, so buying and selling are paused." In the same mode `SELLER_UNAVAILABLE_IN_REGION` also has `reason`
   `seller_region_blocked` (the seller's shop country is blocked: refused on
   every buyer command on their listings, on `payment.prepare_locks`, the bind,
   and on the seller's own `listing.register`, `listing.sync`, `drop.sync` and
   `PUT /v0/sellers/me/payment-config`) and `seller_ip_blocked` (the seller's
   own interactive request comes from a blocked country). Webhooks, payment
   confirmation, refunds, cancellation, returns, fulfillment, reviews, reads,
   listing takedowns and `GET /v0/sellers/me/payment-config` are never refused
   for region. Neither is changing the declared country: the seller's shop
   record is written to their homeserver, not to the service, and the service
   reads it afresh on every selling command, so a seller who moved sells again
   as soon as the record names an open country and the request comes from one.

   With `REGION_MODES`, `DIGITAL_UNAVAILABLE_IN_REGION` also answers any
   nuanced country: `reason` `region_buyer` or `region_ip` for a country
   outside the EU-27 and GB.

   `GET /v1/sellers/{seller_pubky}/annual-limit` answers `{"enabled": false}`
   when EU annual limits are off (fence off, or no EU-27 country resolves to
   `nuanced`). On, it answers `enabled`, `year` and `limit_reached` to
   any signed-in actor, and to the seller themself also `resident_in_eu`,
   `sales_limit`, `eur_limit_cents`, `sales`, `eur_cents` (EU-resident sellers),
   and `eu_buyer_sales`, `eu_buyer_eur_cents` and `reconfirmation_required`
   (private sellers).

### Automation error codes

| HTTP | `error.code` | Where |
| --- | --- | --- |
| 403 | `capability_required` | Any inventory or automation route without the inventory scope. |
| 403 | `seller_required` | Export and event routes when the `{pubky}` / `{seller}` path segment is not the session's pubky. |
| 404 | `not_found` | Unknown or deleted listing; unknown webhook. |
| 409 | `webhook_exists` | Webhook URL already registered for this seller. |
| 410 | `cursor_expired` | Event cursor older than the retention window. |
| 422 | `invalid_limit` | `limit` outside 1..200. |
| 422 | `invalid_cursor` | Cursor not decodable, or not issued for this seller / this feed. |
| 422 | `invalid_batch` | `sync-many` body invalid or outside 1..100 items. |
| 422 | `invalid_webhook_url` | Webhook URL fails the URL rules. |
| 429 | `rate_limited` | See [Rate limits](#rate-limits). |
| 429 | `webhook_endpoint_limit` | Seller already has `WEBHOOK_MAX_ENDPOINTS_PER_SELLER` (100) endpoints. |
| 502 | `listing_record_unavailable` | Single-listing export when the homeserver record cannot be read. |
| 500 | `internal` | Unexpected failure; safe to retry with backoff. |

The inventory error codes are listed with the [inventory endpoints](#inventory).

## Store claim

### `GET /v1/store`

No bearer. In `single_seller` mode it answers one of:

```json
{ "mode": "single_seller", "state": "unclaimed", "seller": null }
{ "mode": "single_seller", "state": "claimed", "seller": "<z32>" }
```

Marketplace mode answers `404`. Unclaimed answers carry `Cache-Control:
no-store`; claimed answers carry `Cache-Control: public, max-age=30`. The
per-address limiter allows 60 requests per minute with burst 30. A limited
request answers `429` with `Retry-After` and `Cache-Control: no-store`.

### `POST /v1/store/claim`

Requires a bearer and a JSON body no larger than 1 KiB (body read is bounded
to 10 seconds and the route to 30 seconds, returning `408 REQUEST_TIMEOUT` on
timeout):

```json
{ "claim_code": "<setup code>" }
```

Missing or invalid authentication answers `401` in every mode. An
authenticated marketplace caller gets `404`; an env-pinned or already claimed
store gets `409 STORE_ALREADY_CLAIMED`, with the seller in the response. A
repeat claim gets the same `409`.

The session must have both grant-session source fields, inventory read and
write capability, and `created_at` no older than
`STORE_CLAIM_SESSION_MAX_AGE_SECONDS` (default 900, maximum 3600). Legacy
AuthToken and grant-flow sessions are not eligible. Session and code
rejections are `403 UNAUTHORIZED` with one of these `error.reason` values:
`claim_session_source`, `claim_session_capability`, `claim_session_stale` or
`claim_code_invalid`.

The state check precedes the code check. Session activity and claim eligibility
are rechecked after reading the request body before verifying the claim code so
a revoked, expired, or stale parked request cannot probe the code. One
transaction then takes the shared advisory lock, confirms the store is still
unclaimed, rechecks that the database has no seller rows across the same
seller-keyed tables enforced at single-seller boot (including durable Paykit
readiness markers in `paykit_known_sellers`, seller-targeted `listing_removed`
and `shop_suspended` rows in `moderation_decisions`, and rows in
`gateway_refund_inbox`), locks the caller's `auth_sessions` row (`FOR UPDATE`)
through commit while revalidating session activity (`revoked_at IS NULL`,
`expires_at > now`), grant source, inventory capability, and claim maximum age
against a fresh clock sample, and then inserts the session pubky as the seller.
Holding the `auth_sessions` row lock through commit serializes concurrent
revocation with the claim; any session revocation or expiry observed at either
recheck rolls back and answers `401` (and any claim-eligibility rejection
answers `403 UNAUTHORIZED`) without spending a wrong-code failure slot. A
successful request answers `200`:

```json
{
  "ok": true,
  "store": {
    "mode": "single_seller",
    "state": "claimed",
    "seller": "<z32>",
    "claimed_at": "<timestamp>"
  }
}
```

No restart is needed. Ten failed code attempts per address in 15 minutes
trigger `429` with `Retry-After`. There is no global lockout. Claim rejections
are logged with a salted client hash, never the code.

While unclaimed, `POST /v1/commands`, the whole
`POST /v1/listings/sync-many` request and guarded signed-in routes answer
`503 STORE_UNCLAIMED`, and `POST /v0/paypal/ipn` answers `503` before
postback verification so unmatched callbacks cannot write to
`gateway_refund_inbox`. Batch refusal happens before its automation limiter
spends a token. Public reads and the caller's own session administration
remain available.

## Rate limits

Two independent limiters guard the authenticated surfaces, and the public
[listing availability](#public-listing-availability) read has its own
per-client limiter. None emits `X-RateLimit-*` headers; the only signal is the
`429` response and its `Retry-After` header (a `sync-many` item refused inside
a batch instead gets item `status: 429` with `retry_after_seconds`). Responses to an allowed origin
carry `Access-Control-Expose-Headers: retry-after`, so browser clients can
read the delay.

Both persisted limiters keep a bucket's `updated_at` monotonic. Concurrent
requests can reach a bucket in a different order than they read the clock; a
request whose time is earlier than the stored `updated_at` spends its token
with no refill and leaves `updated_at` unchanged, so no refill interval is
credited twice.

A stored `updated_at` up to 5 minutes ahead of the serving instance's clock is
kept: that instance earns no refill until its clock passes the stored time, so
an empty bucket admits again at most that difference plus one refill interval
later. A stored `updated_at` more than 5 minutes ahead (a broken clock or a
hand-edited row) is implausible. The next request, admitted or refused, resets
it to its own time and credits no refill, so the bucket admits again within one
refill interval of that request.

Instances must keep their clocks synchronized well within 5 minutes. When two
instances' clocks differ by more than that, or a request's clock sample waits
more than 5 minutes for a database connection or the bucket lock before it is
applied, a request can reset a genuine later `updated_at`, and the next
request then credits the difference as refill, up to the bucket capacity, each
time this happens.

### Automation limiter

A token bucket per `(actor pubky, endpoint class)`, stored in
`automation_rate_limits`.

- Refill rate: `AUTOMATION_RATE_LIMIT_PER_MINUTE` (default 120) per minute,
  continuously (`rate / 60` tokens per second).
- Burst capacity: rate times `AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER` (default
  2, maximum 10), capped at 20000. A bucket starts full.
- Each request costs one token. A `sync-many` request spends its one token
  even if no item runs; that token pays for the first item, and each later
  item spends one more before it runs (see [Batch sync](#batch-sync-sync-many)).
- Classes are derived from the request path:

  | Class | Matches |
  | --- | --- |
  | `session.admin` | Paths starting with `/v1/auth/sessions` (including `GET /v1/auth/sessions`, which spends the token in its handler) |
  | `session.create` | `POST /v1/auth/sessions`, keyed by the token's pubky after it verifies. Grant-session mints and grant-flow settlement do not spend it: each has its own per-pubky limit (`grant_session.mint`, and the grant flow's per-pubky flow limit) |
  | `grant_session.mint` | `POST /v1/auth/grant-session-challenges`, keyed by the grant's pubky after the proof verifies (a mint needs an issued challenge, so this bounds mints too) |
  | `listing.sync_many` | `/v1/listings/sync-many` |
  | `webhook.admin` | `/v1/webhooks...` |
  | `export.orders` | Paths ending in `/orders` |
  | `events.read` | Paths ending in `/events` |
  | `export.listings` | Everything else on the automation router |

  Classification is by path suffix, so a listing whose id literally ends in
  `orders` or `events` is accounted in that other class. This only affects
  which bucket is charged.
- When the bucket is empty: `429` with `Retry-After: <integer seconds>`
  (rounded up, minimum 1) and
  `{"ok":false,"error":{"code":"rate_limited","message":"..."}}`. The delay
  includes any time until this instance's clock reaches the bucket's
  `updated_at` (at most 5 minutes, see above), plus the refill time for one
  token.

### Inventory limiter

Separate buckets in `inventory_actor_rate_limits`, keyed by the seller's
pubky, with classes `inventory.adjust` and `inventory.read`. All of a seller's
sessions share one bucket per class, so the rate below is per seller.

| Variable | Default | Range |
| --- | --- | --- |
| `INVENTORY_AUTHENTICATED_RATE_LIMIT_PER_MINUTE` | 120 | 1..10000 |
| `INVENTORY_ANONYMOUS_RATE_LIMIT_PER_MINUTE` | 20 | |
| `INVENTORY_RATE_LIMIT_BURST_MULTIPLIER` | 2 | max 10 |

Capacity must be at most 20000. A `429` always carries `Retry-After: 1` and an
inventory-shaped envelope with `limit_class`. The fixed delay can be shorter
than the actual wait: a bucket whose `updated_at` is ahead of the serving
instance's clock (up to 5 minutes, see above) admits again only after that
instance's clock passes it, plus one refill interval. An exact idempotent replay of an
earlier adjustment returns its stored `200` before the limiter is consulted.

### Public availability limiter

`GET /v0/listings/{seller_pubky}/{listing_id}/availability` takes no bearer, so
it is limited per client address instead. The limiter is an in-memory token
bucket keyed by a salted hash of the address; nothing is persisted. Each
request costs one token and a bucket holds 30. The client address is the last
value of the trusted header named by `LISTING_AVAILABILITY_CLIENT_IP_HEADER`
(falling back to `ADDRESS_SEARCH_CLIENT_IP_HEADER`) when it is set and valid,
otherwise the socket peer. Set the header when the service sits behind a proxy,
or every client shares the proxy's bucket.

| Variable | Default | Range |
| --- | --- | --- |
| `LISTING_AVAILABILITY_CLIENT_PER_MINUTE` | 120 | 1..10000 |
| `LISTING_AVAILABILITY_CLIENT_IP_HEADER` | unset | a header name |

When the bucket is empty: `429` with `Retry-After: <integer seconds>`,
`Cache-Control: no-store` and
`{"ok":false,"error":{"code":"rate_limited","message":"..."}}`.

### Store state and claim limiters

The store routes use independent in-memory, per-replica buckets keyed by a
salted address hash. `GET /v1/store` refills at 60 per minute with capacity
30. `POST /v1/store/claim` reserves an in-flight failure slot against a
failure-only bucket before state, session, body and code checks; only a code
mismatch spends one of 10 failures (refilled across 15 minutes), while every
other outcome or cancellation releases the reserved slot untouched. Both use `LISTING_AVAILABILITY_CLIENT_IP_HEADER`, then
`ADDRESS_SEARCH_CLIENT_IP_HEADER`, then the socket peer, exactly as the public
availability limiter does.

## Public listing availability

### `GET /v0/listings/{seller_pubky}/{listing_id}/availability`

No bearer. It answers one question for a viewer whose session has lapsed: is
another buyer holding this item. It exists because the full listing projection
(`GET /v1/listings/{aggregate_id}`) is a session read.

```json
{
  "aggregate_id": "listing:<pubky>_poster-01",
  "state": "reserved",
  "server_time": "2026-10-13T07:45:00.000Z"
}
```

- A listing that tracks stock per variant adds `variants`, one entry per
  offered variant: `{ "variant_id": "size_m", "sold_out": true }`. See
  [per-variant stock](#per-variant-stock). A listing that sells one variant has
  no `variants` key.
- A listing with [made-to-order stock](#made-to-order-stock) adds
  `"made_to_order": true`, and so does each made-to-order entry of `variants`
  (never `sold_out`). A client must not read a zero quantity in the seller's
  record as sold out for it.
- `state` is the listing's stock state, `available`, `reserved` or `sold`. It
  is the same `state` the projection carries. `reserved` means a buyer's
  in-flight payment holds the last units; it returns to `available` when the
  hold lapses or is cancelled.
- Nothing else is exposed: no quantity (a variant is `sold_out` or not), buyer,
  order, hold deadline or price.
  An auction listing returns its stock state like any other.
- `404 NOT_FOUND` for an unknown or tombstoned listing (a listing whose seller
  deleted its record).
- A `200` carries `Cache-Control: public, max-age=5`. A `404` and a `429` carry
  `no-store`.
- Rate limited per client; see
  [Public availability limiter](#public-availability-limiter).

## Seller exports

All three read endpoints require that the path pubky equals the session's
pubky; otherwise `403 seller_required`. They are read-only and paginated.

Query parameters:

- `limit` — default 50, range 1..200, otherwise `422 invalid_limit`.
- `cursor` — opaque base64url value from a previous `next_cursor`; otherwise
  `422 invalid_cursor`.

Responses carry `ETag: "<sha256 hex of the JSON body>"` and honour
`If-None-Match`, answering `304` when the body is unchanged.

### `GET /v1/sellers/{pubky}/listings`

```json
{
  "schema_version": 1,
  "kind": "seller_listing_export",
  "seller_pubky": "<pubky>",
  "listings": [
    {
      "record_uri": "pubky://<pubky>/pub/pubky.app/marketplace/v1/listings/<listing_id>",
      "record": { "...": "homeserver listing record" },
      "record_bytes_base64": "<exact record bytes>",
      "record_sha256": "<hex>",
      "projection": { "...": "server-side projection: revision, stock, state" }
    }
  ],
  "next_cursor": null
}
```

- Ordered by `(revision, id)`; the cursor encodes `[revision, identity]`.
- Deleted listings are not exported.
- If the homeserver record cannot be read for an entry, that entry is
  `{"record_status":"unavailable","record_uri":"...","projection":{...}}` (or
  `"listing_id"` in place of the projection) instead of failing the page.
- `record_bytes_base64` and `record_sha256` let a consumer detect any change
  to the stored record without re-serializing it.
- `next_cursor` is `null` on the last page.

### `GET /v1/listings/{seller}/{listing_id}`

Same entry shape for one listing, wrapped as
`{"schema_version":1,"kind":"seller_listing","listing":{...}}`. `404 not_found`
if unknown or deleted; `502 listing_record_unavailable` if the homeserver
record cannot be read.

### `GET /v1/sellers/{pubky}/orders`

```json
{
  "schema_version": 1,
  "kind": "seller_order_export",
  "seller_pubky": "<pubky>",
  "orders": [ { "id": "...", "buyer_pubky": "...", "state": "paid" } ],
  "next_cursor": null
}
```

Ordered by `(revision, id)`. Each order has a fixed set of columns and
deliberately excludes payment details and delivery addresses:

`id`, `buyer_pubky`, `seller_pubky`, `revision`, `state`, `lines`,
`subtotal_minor`, `shipping_minor`, `total_minor`, `currency`, `exponent`,
`receipt_id`, `edition`, `drop_aggregate_id`,
`cancellation_reason`, `stock_held`, `hold_expires_at`, `shipment`,
`delivery_assumed`, `delivery_assume_days`, `auto_complete_days` (the seller's
periods frozen on the order, `null` when the seller left one unset),
`return_request`, `external_refund`, `fulfillment`,
`payment_method`, `created_at`, `updated_at`.

Money is in minor units with `currency` and `exponent`, except
`external_refund.amount_minor`, which is in what the buyer paid and named by
`external_refund.amount_unit`: `sat` for an order paid on the Bitcoin rail,
`usdt0` (USDT0 millionths) for a USDT-paid order priced in anything but USD,
and `order` (the order currency's minor units) otherwise. Anything a seller
needs to ship an order (the delivery address) is read through the
participant-scoped application routes, not through this export.

## Event feed

`GET /v1/sellers/{pubky}/events?limit=&cursor=`

```json
{
  "schema_version": 1,
  "kind": "seller_event_feed",
  "seller_pubky": "<pubky>",
  "events": [
    {
      "schema_version": 1,
      "id": "018f47d2-6a27-7c23-a49d-6b21bb770120",
      "cursor": "AAAAAAAAAAc",
      "sequence": 7,
      "seller_pubky": "<pubky>",
      "aggregate_id": "listing:<pubky>_poster-01",
      "revision": 3,
      "type": "listing.synced",
      "occurred_at": "2023-11-14T22:13:19.000Z",
      "data": {}
    }
  ],
  "next_cursor": null
}
```

- The feed contains events on the seller's own listings, orders, offers and
  drops, ordered by `sequence` (global, strictly increasing).
- `cursor` is the sequence as 8 bytes big-endian, base64url without padding.
  Pass the `cursor` of the last event you processed as `?cursor=` to continue.
- `next_cursor` is only set when more events are immediately available (the
  page was full). On the last page it is `null`, so a poller must resume from
  the last event's own `cursor` (not from `next_cursor`) and keep the previous
  one when a page is empty.
- Retention is `EVENT_RETENTION_DAYS` (default 30). A cursor older than the
  window returns `410 cursor_expired`: perform a full export
  (`/listings` and `/orders`) and restart from the newest event. A cursor that
  was not issued for this seller is `422 invalid_cursor`.
- `type` is the domain event kind. Observed kinds include `listing.registered`,
  `listing.synced`, `inventory.adjusted`, `inventory.reserved`,
  `order.created`, `order.cancel_requested`, `order.cancelled`,
  `order.completed`, `payment.confirmed`, `payment.expired`,
  `fulfillment.shipped`, `fulfillment.tracking_updated`,
  `fulfillment.delivered`, `offer.created`,
  `offer.accepted`, `auction.started`, `auction.bid_placed`, `drop.started`,
  `return.requested`,
  `refund.recorded_external`, `review.created`, `review.updated` and
  `review.withdrawn`. The list is not exhaustive
  and not guaranteed to be closed; ignore unknown types.
- `data` is always `{}` today. Treat the event as a change notification: fetch
  the aggregate (listing export, order export) for the new state, using
  `revision` to discard stale reads.

## Moderation decisions

When a moderator restricts a listing, a shop or a review, its owner receives a
`moderation_decision` notification (`actor_pubky` `system`, `aggregate_id`
`moderation_decision:<id>`) on `GET /v1/notifications`. It carries the
statement of reasons as `moderation_decision`:

```json
{
  "id": "6f1c…",
  "restriction": "listing_removed",
  "target_uri": "pubky://<seller>/pub/pubky.app/marketplace/v1/listings/<id>",
  "territorial_scope": "Every region where Pubky Market is offered",
  "ends_at": null,
  "decided_at": "2026-11-04T12:00:00.000Z",
  "basis": "notice",
  "facts": "…",
  "automated_detection": false,
  "automated_decision": false,
  "automated_means": null,
  "ground": "terms",
  "ground_reference": "Pubky Terms of Service, Prohibited goods",
  "explanation": "…"
}
```

`moderation_decision` is `null` on every other notification. The fields and
how operators record a decision are in
[moderation-decisions.md](moderation-decisions.md).

## Shipping and tracking commands

Both commands go through `POST /v1/commands` (the envelope is described in the
README's [Command envelope](../README.md#command-envelope-adr-0019-3)). The
caller is the order's seller. `expected_revision` is the order's current
`revision`; a stale one is refused with `REVISION_CONFLICT` and
`error.current_revision`.

### `fulfillment.ship`

```json
{
  "kind": "fulfillment.ship",
  "aggregate_id": "order:<order_id>",
  "expected_revision": 2,
  "payload": {
    "order_id": "<order_id>",
    "carrier": "USPS",
    "tracking_number": "9400100000000000000001"
  }
}
```

- `carrier` is required: 1 to 100 printable characters, trimmed, free text
  (the reference client's soft vocabulary is `USPS`, `UPS`, `FedEx`, `DHL`,
  `Royal Mail`, `DPD`, `Evri`, `PostNL`, `Correos`, `La Poste`, `An Post`,
  `Deutsche Post`). A caller that has no carrier sends `"Other"`.
- `tracking_number` is optional: 1 to 200 printable characters, trimmed.
  Absent, `null`, empty and whitespace-only all mean no tracking yet. The
  order is shipped either way, and the seller adds the number later with
  `fulfillment.update_tracking`. Connectors use this for an order the store
  marks completed without tracking.
- Allowed from `paid` or `processing` on a shipping order. Refused with
  `INVALID_STATE` and `error.reason: "payment_not_final"` while a USDT
  payment's finality is `pending` or `reverted`.
- Emits `fulfillment.shipped` and a `order_shipped` notification to the buyer.

The result is `{"kind": "order", "order": {...}}`. The order's `shipment`
object is:

```json
{
  "carrier": "Other",
  "tracking_number": null,
  "state": "shipped",
  "shipped_at": "2026-10-15T14:00:00.000Z",
  "delivered_at": null,
  "tracking_updated_at": null,
  "tracking_history": []
}
```

`tracking_number` is `null` while there is no number. `tracking_updated_at`
and `tracking_history` are new: a shipment made before they existed lacks both
keys, so read an absent key as `null` and `[]`. The same `shipment` appears in
the buyer's and the seller's order projections and in the seller order export.

### `fulfillment.update_tracking`

```json
{
  "kind": "fulfillment.update_tracking",
  "aggregate_id": "order:<order_id>",
  "expected_revision": 3,
  "payload": {
    "order_id": "<order_id>",
    "carrier": "UPS",
    "tracking_number": "1Z999AA10123456784"
  }
}
```

- Seller only. Both fields are required and validated like `fulfillment.ship`
  (`tracking_number` must be non-empty here: this command adds or edits a
  number and cannot clear one). `INVALID_COMMAND` with `issues` otherwise.
- Allowed only while the order is `shipped`. Delivered, completed, cancelled,
  returned, refunded and not-yet-shipped orders are refused.
- A change replaces `shipment.carrier` and `shipment.tracking_number`, sets
  `shipment.tracking_updated_at`, appends one entry to
  `shipment.tracking_history`, and bumps the order `revision` by one. The state
  stays `shipped`, and `shipped_at` is unchanged. A history entry is
  `{"at": <timestamp>, "from": {"carrier", "tracking_number"}, "to": {"carrier", "tracking_number"}}`,
  where `from.tracking_number` is `null` for a shipment that had no number.
- Identical values (after trimming) change nothing: the result is the current
  order with `"changed": false`, the revision is not bumped, and no event or
  notification is written. The envelope `expected_revision` is still checked,
  so a retry that reads a stale revision gets `REVISION_CONFLICT` and re-reads.
  Replaying the same `command_id` returns the stored result.
- Emits the `fulfillment.tracking_updated` event and a `tracking_updated`
  notification to the buyer, the same path the ship event takes. The event is
  in the seller's [event feed](#event-feed) and so in webhooks. The buyer gets
  one notification per change.
- The result is `{"kind": "order", "order": {...}, "changed": true}`.

Racing commands resolve on the order revision. If a second
`fulfillment.update_tracking` or a buyer's `fulfillment.confirm_delivery`
carries the same `expected_revision` as the winner, it is refused with
`REVISION_CONFLICT` and `error.current_revision`. After a delivery wins, the
update is refused with `order_not_shipped`.

### Refusals

| HTTP | `error.code` | `error.reason` | When |
| --- | --- | --- | --- |
| 422 | `INVALID_COMMAND` | | Missing or invalid `carrier` or `tracking_number`, unknown payload field, wrong `aggregate_id`. |
| 403 | `UNAUTHORIZED` | | The caller is not the seller (a buyer, or anyone else). |
| 404 | `NOT_FOUND` | | Unknown order. |
| 409 | `REVISION_CONFLICT` | | Stale `expected_revision`; carries `current_revision`. |
| 409 | `INVALID_STATE` | `order_not_shipped` | `fulfillment.update_tracking` on an order that is not currently `shipped`. |
| 409 | `INVALID_STATE` | `payment_not_final` | USDT finality is `pending` or `reverted`: `fulfillment.ship` and `fulfillment.update_tracking`. |
| 409 | `INVALID_STATE` | `tracking_update_limit` | The shipment already holds 100 recorded changes. |
| 409 | `INVALID_STATE` | | `fulfillment.ship` on an order that is not `paid` or `processing`, or a pickup or digital order. |

### Event and notification

| Command | Event `type` | Notification `type` (recipient) |
| --- | --- | --- |
| `fulfillment.ship` | `fulfillment.shipped` | `order_shipped` (buyer) |
| `fulfillment.update_tracking` (a change) | `fulfillment.tracking_updated` | `tracking_updated` (buyer) |

The event carries the new order `revision` and, like every event, `data: {}`:
fetch the order for the new carrier, number and history.

## Reviews

`review.create` and `review.update` go through `POST /v1/commands` against the
order aggregate, from `delivered`, `completed` or `closed`. The payload takes
one of two shapes. `review.withdraw` is described [below](#withdrawing-a-review).

**v1** (either participant): one rating and text for the order.

```json
{ "order_id": "<order_id>", "rating": 5, "text": "Accurate and fast.", "allow_amount_band": false }
```

A buyer's v1 review rates the order's first line; a seller's rates the buyer
and is keyed and attested to the first line. `text` is 1 to 5,000 characters.

**v2** (buyer only): one entry per reviewed listing, plus optional seller
ratings for the order.

```json
{
  "order_id": "<order_id>",
  "items": [
    { "listing_id": "boots_01", "rating": 5, "text": "Warm." },
    { "listing_id": "laces_02", "rating": 4 }
  ],
  "seller": { "shipping": 4, "communication": 5 },
  "allow_amount_band": false
}
```

- `listing_id` is the seller's record id (the part after `listing:{seller}_` in
  the line's `listing_aggregate_id`), at most once per command and 1 to 50
  items. `rating` is 1 to 5; `text` is optional, 0 to 5,000 characters.
- `seller` is written on every item review of the order, so the ratings are
  identical on all of them; sending it again replaces them on every item.
- A payload with both shapes, or `seller` without `items`, is refused with
  `INVALID_COMMAND` and `issues`. A seller sending `items`, or an item naming a
  listing that is not in the order, is refused with `INVALID_COMMAND`.

`review.create` writes one review per listing and issues one purchase
attestation per listing; the attestations share the order's `order_ref` and
each binds its listing. Within 24 hours of their first review of the order, a
buyer may create again to add listings not yet reviewed, and either reviewer
may `review.update` the listings they reviewed (v1 terms edit the first line).
Reviewing a listing twice is refused with `INVALID_STATE`; past the window,
adding and editing are refused with `INVALID_STATE`. A buyer's first review
moves `delivered` to `completed`. Each `review.create` emits one
`review.created` event and one `review_received` notification to the
counterparty, however many items it rates; `review.update` emits
`review.updated` and no notification. With the double-blind window on, the
notifications differ: see [Double-blind reviews](#double-blind-reviews).

Two submissions racing on the same listing are decided by the unique key: the
loser is refused with `INVARIANT_VIOLATION`. Two racing on different listings,
or a buyer and a seller reviewing at once, resolve on the order revision: the
loser is refused with `REVISION_CONFLICT` and `error.current_revision`, and
nothing it wrote remains.

The result is:

```json
{
  "kind": "review",
  "order": { "...": "...", "reviews": [ "... every review of the order ..." ] },
  "review": { "...": "the first review this command wrote, in line order" },
  "reviews": [
    {
      "id": "<uuid>",
      "reviewer_pubky": "<pubky>",
      "reviewer_role": "buyer",
      "subject_pubky": "<pubky>",
      "listing_aggregate_id": "listing:<seller>_boots_01",
      "rating": 5,
      "text": "Warm.",
      "shipping": 4,
      "communication": 5,
      "created_at": "2026-10-21T10:00:00.000Z",
      "updated_at": "2026-10-21T10:00:00.000Z"
    }
  ],
  "attestations": [ { "listing_id": "boots_01", "jws": "<compact JWS>", "claims": { "...": "..." } } ],
  "attestation": { "jws": "<compact JWS>", "claims": { "...": "..." } }
}
```

- `reviews` are the rows the command wrote, in line order, including earlier
  item reviews whose seller ratings it changed. `shipping` and `communication`
  are `null` on seller reviews and on reviews without them.
- `attestations` are those rows' attestations, in the same order.
- `attestation` is the caller's first-line attestation in the closed
  `{ jws, claims }` shape, whichever command issued it.
- Without a configured attestor, both attestation fields are absent.
- A review the author withdrew carries `"public_removed": true`, in the
  author's own `review`, `reviews` and `order.reviews` only; it is omitted
  otherwise. See [Withdrawing a review](#withdrawing-a-review).

### Withdrawing a review

`review.withdraw` records that the reviewer removed their public review, so
that every device they sign in on, and a fresh sign-in, reads the removal from
the service instead of republishing the review from its own state. It is this
service only and changes nothing on the homeserver: the client deletes its
record itself, after the withdrawal is recorded.

```json
{ "order_id": "<order_id>", "listing_id": "boots_01" }
```

- `listing_id` is optional and takes the same seller record id review items
  use. Without it, every review of the order by the caller is withdrawn; with
  it, only that item's. A listing the order does not carry is refused with
  `INVALID_COMMAND`.
- Only the author withdraws, and only their own reviews: the command touches
  the caller's rows and never the counterparty's. A participant with no review
  of the order (or of that listing) to withdraw is refused with
  `409 INVALID_STATE` ("This participant has no review to withdraw."); a
  non-participant gets `UNAUTHORIZED`.
- It works in any order state and at any time (it is not bound by the 24-hour
  edit window), also inside a double-blind window, where it is invisible to the
  counterparty. Ratings, text and attestations are untouched, and the
  attestation stays valid and fetchable.
- Same conventions as `review.update`: `expected_revision` compare-and-swap
  (`REVISION_CONFLICT` when stale, and a retry with the current revision
  succeeds), idempotent by `command_id`. A withdrawal that changes something
  bumps the order revision once and emits `review.withdrawn`, with no
  notification. Rows already withdrawn keep their first timestamp: a call that
  finds nothing left to withdraw changes nothing, emits no event, leaves the
  revision as it is and returns the same result.
- The result has the shape of a `review.update` result: `order`, and `review`
  and `reviews` for the rows the command covers, each with
  `"public_removed": true`.
- **`public_removed`** is `true` on a withdrawn review in the author's own
  views (`GET /v1/orders`, `GET /v1/orders/{id}`, and the `order` and
  `review`/`reviews` of the author's command results) and absent otherwise.
  The counterparty never reads it, whatever the window state: a withheld
  review is still only `{ "role", "submitted": true }`, and a released one is
  shown as published. An old reader ignores the field; a missing field means
  published.
- **`review.update` clears it.** An edit sets the reviews it edits back to
  published in the same statement as the edit, so the result and every view
  then omit the flag (a client republishes the record, as it does for any
  edit). A later withdrawal sets it again.
- A client that removes a review should call `review.withdraw` before it
  deletes its homeserver record, and a client that republishes a review it
  finds missing should read `public_removed` first and not republish when it
  is `true`.

### Double-blind reviews

`REVIEW_BLIND_WINDOW_DAYS` (default `0`, at most 90) turns on double-blind
seller-to-buyer reviews. At `0` everything above is exactly as written and
nothing in this section applies. With a window of N days:

- **The window.** It runs N days from when the order became reviewable: the
  delivery confirmation (`fulfillment.delivered`; `fulfillment.digital_delivered`
  or `orders.digital_delivered_at` for digital orders), else the first move to
  `completed` (`order.completed`), else the first review. It is stamped on the
  order at its first `review.create` and never moves.
- **Withheld.** Inside the window `review.create` stores its rows and issues
  its attestations as ever, but the result carries no `attestation` or
  `attestations`; it carries `attestation_status: "pending"` and `release_at`
  (the window end) instead. The reviewer still reads their own review. Until
  release, every order projection (`GET /v1/orders`, `GET /v1/orders/{id}`
  and the `order` of every command result) shows the counterparty's review
  only as `{ "role": "buyer", "submitted": true }`, once per role however many
  items were reviewed.
- **Released** in the transaction of the `review.create` that makes both roles
  reviewed, or of a buyer's `review.create` after the window, or by the
  `review_release` worker when the window ends. That is one `review.released`
  event at the next order revision (a conditional update, so however the
  three interleave the order is released once). A result that releases
  carries `attestation_status: "released"` and the attestations as usual. A
  `review.create` that loses a race to a release is refused with
  `REVISION_CONFLICT` and succeeds on retry.
- **After the window** a seller's `review.create` is refused with
  `INVALID_STATE` ("The review window has closed."). A buyer's still
  succeeds and publishes at once. `review.update` and the 24-hour edit window
  are unchanged.
- **Notifications**, once per order, kind and recipient: `review_waiting` to
  the counterparty at a reviewer's first review while it is withheld;
  `review_released` to each reviewer when the order is released, so their
  client can publish; `review_received` to each reviewed participant at
  release (in place of at the review itself) and to the reviewed participant
  of any review written after release.
- **Orders without a window** are never withheld: those reviewed while the
  window was off, and (by migration 0087) every order that had reviews when it
  was applied. Their results carry no `attestation_status`; read a missing
  status as released. An order that carries a window stays double-blind if
  the setting is later cleared.

`attestation_status` and `release_at` appear on `review.create` and
`review.update` results only for an order that carries a window. A replayed
command returns its stored result, which may still say `pending`; after a
`review_released` notification, or at `release_at`, fetch the attestations
from the routes below.

### `GET /v1/orders/{id}/review-attestations`

Every purchase attestation issued to the caller for the order, in line order:

```json
{ "attestations": [ { "listing_id": "boots_01", "jws": "<compact JWS>", "claims": { "...": "..." } } ] }
```

Participants only: an unknown or foreign order is `404 NOT_FOUND`, and a
participant without an attestation gets `{"attestations": []}`. While the
caller's attestations are withheld by a double-blind window the answer is
`200 { "status": "pending", "releaseAt": "<window end>" }` and no attestation
is served.

### `GET /v1/orders/{id}/review-attestation`

The caller's first-line attestation, `{"attestation": {"jws", "claims"}}`, the
route single-listing clients read. `404 NOT_FOUND` when the order is unknown or
foreign, or the caller has not reviewed its first line. While withheld it
answers `200 { "status": "pending", "releaseAt": "<window end>" }`, as the
route above does.

## Batch sync (`sync-many`)

`POST /v1/listings/sync-many` asks the service to re-read the homeserver
record for up to 100 listings and converge its projection. It is useful after
bulk edits to listing records.

```json
{
  "listings": [
    { "seller_pubky": "<pubky>", "listing_id": "poster-01" },
    { "seller_pubky": "<pubky>", "listing_id": "poster-02" }
  ]
}
```

Unknown fields are rejected. An empty list or more than 100 items is
`422 invalid_batch`.

The response is always `207 Multi-Status` when the request itself is valid:

```json
{
  "schema_version": 1,
  "kind": "listing.sync_many",
  "results": [
    {
      "seller_pubky": "<pubky>",
      "listing_id": "poster-01",
      "status": 200,
      "result": { "ok": true, "version": 1, "revision": 4, "event_ids": ["..."], "...": "..." }
    },
    {
      "seller_pubky": "<pubky>",
      "listing_id": "poster-02",
      "status": 404,
      "result": { "ok": false, "error": { "code": "NOT_FOUND", "message": "..." } }
    }
  ]
}
```

Semantics:

- Each item is an independent `listing.sync` command executed sequentially
  under the caller's actor with a fresh random `command_id` and
  `expected_revision: 0`. The batch is not atomic; partial success is normal.
  Inspect every `results[].status`.
- `status` is the HTTP status the same command would have returned on
  `POST /v1/commands`; `result` is the [command envelope](#error-envelopes)
  (shape 4) for failures. Items the batch answered without running
  (`RATE_LIMITED`, `BATCH_DEADLINE_EXCEEDED`, below) use the same envelope.
- `listing.sync` is convergent. Any authenticated actor may sync any listing,
  and an existing aggregate is not a conflict. A record that is unchanged or
  older than the projection is a no-op that returns the current revision. A
  re-sync at the same record revision refreshes derived fields (shipping,
  fulfillment methods, digital lock) and bumps the aggregate revision with a
  `listing.synced` event. A same-revision re-sync also retries a listing that
  [cannot convert to per-variant stock yet](#per-variant-stock), recomputes a
  total that counted a disabled variant's stock, and converts a listing that
  has become convertible.
- A result carries `"variant_conversion": { "state": "deferred" | "blocked",
  "reason": "open_holds" | "unattributable_sales" | "adjusted_total" |
  "below_committed", "attempts": 2 }` while its listing cannot convert to
  per-variant stock; the key is absent otherwise. A single `listing.sync`
  carries the same object in its `result`. The sync itself succeeded (the
  listing matches its record); `state` is the outcome of the conversion:
  `deferred` waits for time or the next sync, `blocked` (`below_committed`)
  needs the seller to republish the record.
- Failure modes per item: `NOT_FOUND` (record missing, or listing tombstoned
  once the seller's event stream confirms deletion); `UPSTREAM_UNAVAILABLE`
  (503; homeserver unreachable, retry later); `INVALID_STATE` (record cannot be
  interpreted, including variant quantities whose sum overflows a 64-bit
  integer, has an invalid digital lock, or fails registration invariants,
  including a digital lock whose methods are not exactly `[digital]`);
  `SELLER_REGISTRATION_REQUIRED` (auction listings need registration);
  `INVALID_COMMAND` (homeserver sync is disabled on this deployment).
  `UPSTREAM_UNAVAILABLE` also covers a record whose JSON nests deeper than 32
  levels or holds more than 100,000 values (object keys included), which is
  refused before it is parsed into a value tree.
- Each item run costs one token of the `listing.sync_many` bucket. The token
  that admitted the request pays for the first item; every later item spends
  one before it runs. When the bucket runs dry, that item and every item after
  it are answered without running, as `status: 429` with
  `{"ok": false, "error": {"code": "RATE_LIMITED", "message": "...",
  "retry_after_seconds": <integer>}}`, the delay a refused request would get
  in `Retry-After`. With the default bucket (240 tokens, 120 a minute) a full
  100-item batch always fits a full bucket.
- A batch has 30 seconds. No item is admitted after that; the item already
  running finishes under its own homeserver timeouts. Every item not admitted
  is answered without running, and spends no token of its own, as `status: 503`
  with `{"ok": false, "error": {"code": "BATCH_DEADLINE_EXCEEDED", "message":
  "..."}}`. Retry those items in a later batch.
- Per service process, items read the homeserver a bounded number at a time:
  at most 2 items of one caller across all of its concurrent batches, and at
  most 16 across all callers. Time spent waiting for a turn counts against the batch's 30
  seconds. Commands outside `sync-many` do not wait for these turns.

## Inventory

### `POST /v1/inventory/adjust`

Applies a signed stock delta to a listing, with optimistic concurrency and
idempotency. The session must hold the inventory capability and must own the
listing (`403 seller_ownership_required` otherwise).

```json
{
  "schema_version": 1,
  "kind": "inventory.adjust",
  "aggregate_id": "listing:<pubky>_poster-01",
  "listing_id": "poster-01",
  "expected_revision": 4,
  "delta": -2,
  "idempotency_key": "3f0c2f6e-8d6b-4f55-9a1c-2f1d8f0e7b11",
  "variant": { "sku": "POSTER-A2" },
  "external_ref": { "channel": "warehouse", "external_id": "adj-10492" }
}
```

Unknown fields are rejected (`422 invalid_request`).

| Field | Rule |
| --- | --- |
| `schema_version` | Must be `1`. |
| `kind` | Must be `inventory.adjust`. |
| `aggregate_id` | 1..256 chars; must equal `listing:{seller_pubky}_{listing_id}` for the session's pubky. |
| `listing_id` | 1..128 chars from `[A-Za-z0-9_.-]`. |
| `expected_revision` | Integer at least 1: the listing revision you last read. |
| `delta` | Non-zero integer within +/-1,000,000. |
| `idempotency_key` | UUID, version 1 through 8, RFC 4122 variant. |
| `variant` | Optional `{id?, sku?}`. On a listing that sells one variant it is an assertion against the sole enabled variant. On a listing that tracks stock per variant it is required and selects the variant row the delta moves (`id` and `sku` must both name that row when both are given). |
| `external_ref` | Optional `{channel, external_id}`; `channel` matches `^[a-z0-9][a-z0-9._-]{0,31}$`, `external_id` at most 128 chars. |

Success, `200`:

```json
{
  "schema_version": 1,
  "ok": true,
  "result": {
    "aggregate_id": "listing:<pubky>_poster-01",
    "listing_id": "poster-01",
    "server_revision": 5,
    "event_id": "<uuid>",
    "stock": {
      "authority": "listing_total",
      "total": 18,
      "available": 15,
      "reserved": 3,
      "sold": 0
    }
  }
}
```

On a listing that tracks stock per variant the numbers are the addressed
variant's, `authority` is `variant`, `variant_id` (and `sku`, when the record
has one) name the row, and `listing_total` carries the listing's sums:

```json
"stock": {
  "authority": "variant",
  "variant_id": "size_m",
  "sku": "SHIRT-M",
  "total": 5,
  "available": 5,
  "reserved": 0,
  "sold": 0,
  "listing_total": { "total": 12, "available": 10, "reserved": 1, "sold": 1 }
}
```

`expected_revision` is still the listing's revision, and any stock change on
any variant advances it.

The emitted event kind is `inventory.adjusted`. Replaying the identical body
with the same `idempotency_key` returns the stored `200` unchanged. The same
key with a different body is `409 idempotency_conflict`.

Errors (inventory envelope):

| HTTP | `code` | Meaning |
| --- | --- | --- |
| 422 | `invalid_request` | Schema or field validation failed. |
| 403 | `capability_required` | Session lacks the inventory scope. |
| 403 | `seller_ownership_required` | Listing belongs to another seller. |
| 404 | `listing_not_found` | No such listing. |
| 409 | `revision_conflict` | `expected_revision` is stale; `current_revision` is returned. Re-read and retry. |
| 409 | `idempotency_conflict` | Key reused with a different body. |
| 409 | `external_reference_conflict` | The `external_ref` was already used (reported when it was already recorded and `expected_revision` is stale). |
| 409 | `variant_record_conflict` | The homeserver record's owner, listing id or revision does not match the registered listing. |
| 409 | `variant_authority_unsupported` | The homeserver record is unreadable as JSON or does not have exactly one valid enabled variant. |
| 409 | `variant_assertion_mismatch` | `variant.id` / `variant.sku` does not match the enabled variant, or on a variant-tracked listing names no variant row (or two different rows). |
| 409 | `variant_required` | The listing tracks stock per variant and the request names no `variant`. |
| 503 | `variant_lookup_unavailable` | Homeserver lookup failed; retry. |
| 409 | `inventory_invariant_violation` | The adjustment would break a stock invariant. |
| 409 | `stock_overflow` | Total would exceed the maximum. |
| 409 | `negative_stock` | Available stock (of the addressed variant, on a variant-tracked listing) would go below zero. |
| 409 | `stock_not_tracked` | The addressed stock is [made to order](#made-to-order-stock): it has no count to adjust. `current_revision` is returned. |
| 429 | `rate_limited` | Inventory limiter; `Retry-After: 1`. |
| 500 | `internal` | Unexpected failure. |

### `GET /v1/inventory/listings/{aggregate_id}`

```json
{
  "schema_version": 1,
  "kind": "inventory_projection",
  "aggregate_id": "listing:<pubky>_poster-01",
  "seller_pubky": "<pubky>",
  "listing_id": "poster-01",
  "server_revision": 5,
  "stock": { "authority": "listing_total", "total": 18, "available": 15, "reserved": 3, "sold": 0 }
}
```

A listing that tracks stock per variant adds `variants` (every row, in record
order, including withdrawn variants with `enabled: false`); `stock` stays the
listing's sums:

```json
"variants": [
  { "variant_id": "size_s", "sku": "SHIRT-S", "enabled": true,
    "total": 4, "available": 0, "reserved": 0, "sold": 4, "sold_out": true },
  { "variant_id": "size_m", "enabled": true,
    "total": 14, "available": 15, "reserved": 3, "sold": 0, "sold_out": false }
]
```

The projection is served only to the listing's seller, on a session holding
the inventory capability: per-variant SKUs, withdrawn variants and per-variant
counts are seller data. Another seller's listing, like an unknown one, is `404
listing_not_found` with the same body. Listing-level stock stays public through
`GET /v1/listings/{id}` and the [listing
availability](#public-listing-availability) read. A sample of both documents is kept
in `contracts/samples/inventory.json`, and the JSON Schemas are generated from
the Rust types (`inventory_adjust_schema()` and
`inventory_projection_schema()` in `crates/service/src/inventory.rs`).

## Per-variant stock

A listing whose record has two or more enabled variants tracks stock per
variant, so a buyer can never buy a sold-out size while another size has
stock. A listing with one enabled variant keeps one stock total and behaves as
it always did. Migration 0070 holds the rows
([migrations](migrations.md#per-variant-inventory-0070)).

**Registration.** `listing.sync` reads each enabled variant's `id`, `sku` and
`quantity` from the seller's record (`variants[].enabled == true`; a variant
with no `enabled: true` is not enabled). `listing.register` takes the same
list as an optional `payload.variants`, `[{ "id", "quantity", "sku"? }]` in
record order, omitted from the canonical JSON when empty:

- Two or more entries: one stock row per entry; the listing's quantities are
  their sums and `payload.quantity` is not used for stock (it stays the sum of
  all the record's variants, enabled or not).
- Fewer than two: one implicit row, exactly as before. Its stock is the one
  enabled variant's quantity when `payload.variants` has one entry (stock of the
  record's disabled variants is not for sale and is not counted), and
  `payload.quantity` when it has none. An auction always registers one implicit
  row.
- A record with two or more enabled variants whose ids are missing, malformed
  or repeated cannot be interpreted and does not register.
- A variant-tracked listing whose payload or record lists no enabled variant
  keeps its rows as they are (a client that predates variants never withdraws a
  listing's sizes).
- A listing registered with a total only (a client that predates variants) is
  converted to per-variant rows by the next sync whose record lists two or more
  enabled variants, at the same or a newer revision, when its units sold can be
  attributed exactly to the record's variants by the variant on each paid
  order line and none are reserved. At a record revision the listing already
  holds, the listing's own total is the truth: it converts only while that total
  is still what the record says (the sum of the enabled variants, or of all
  variants for a listing registered before disabled stock was left out), so a
  seller's `inventory.adjust` since the deferral can never be undone or
  invented; a newer record revision is an edit and is the authority, as for
  any listing. Otherwise it keeps its shared total and the next sync tries
  again. While it waits it is marked in `listing_variant_conversion_blocks`
  with the reason: `open_holds` (units reserved), `unattributable_sales`,
  `adjusted_total` (the record is unchanged but the seller moved the total; it
  converts when the total matches the record again or the record is edited) or
  `below_committed` (the record gives a size fewer units than its sales; the
  seller republishes). The marker is cleared only by a conversion or when the
  record stops listing several variants. A `warn` is logged once (target
  `variant_conversion`, fields `aggregate_id`, `reason`, `enabled_variants`,
  `reserved_quantity`, `sold_quantity`, `attempts`) and again if the reason
  changes, and `sync-many` reports `variant_conversion` for it (see
  [Batch sync](#batch-sync-sync-many)). `scripts/variant-conversion-sweep.sh`
  lists the marked listings and prints the `sync-many` body that retries them.
- A listing registered before per-variant stock counted the stock of its
  record's disabled variants in its total. A sync of its record recomputes the
  total from the enabled variants, never below the units already reserved or
  sold: at a newer record revision as for any edit, and at the same revision
  only while the total is still exactly that old sum (a seller's
  `inventory.adjust` has moved it otherwise, and stays). An edit that lowers
  the sum of every variant below the committed units is still refused as before.

**Record edits.** A sync that changes a variant's quantity sets the row's total
to the record's and its available count to total minus reserved and sold. A
quantity below the units already reserved or sold of that variant is
`409 INVARIANT_VIOLATION`, `reason: variant_below_committed`, and changes
nothing. A variant the record no longer enables keeps its reserved and sold
units and shows no stock (`enabled: false`); units released from it leave its
total instead of going back on sale.

**Lines.** `checkout.create` lines, `inventory.reserve` and the accepted offer
take their units from the variant row they name (`variant_id`). A listing that
sells one variant ignores the name, as before. On a variant-tracked listing:

| HTTP | `code` | `reason` | When |
| --- | --- | --- | --- |
| 422 | `INVALID_COMMAND` | `variant_required` | The line names no variant and more than one is offered. A line with none takes the sole offered variant. |
| 422 | `INVALID_COMMAND` | `unknown_variant` | The listing has no such variant. |
| 409 | `INVALID_STATE` | `variant_unavailable` | The seller no longer offers the variant. |
| 409 | `INVALID_STATE` | `variant_sold_out` | Nothing of the variant is available and nothing is held (checkout). The message is the holding copy instead when another buyer's payment holds the last units. |
| 409 | `INSUFFICIENT_INVENTORY` | | Fewer than asked are available (checkout, reserve, accept). At a payment hold the same code carries `reason: variant_sold_out`. |

The order line records the variant its units are held on (`variant_id`), and
every release (payment-window expiry, cancel, void, refund, reservation
expiry, award expiry) and the sale on payment confirmation use that row. A
refusal is audited with the existing refusal kinds (`InvalidCommand`,
`InvalidState`, `InsufficientInventory`); no kind was added.

**Projections.** A listing that tracks stock per variant carries `variants` in
its listing projection, `[{ "variant_id", "available_quantity", "sold_out" }]`
for the offered variants in record order; the public availability read carries
`[{ "variant_id", "sold_out" }]` and no quantity. The inventory projection
(`GET /v1/inventory/listings/{aggregate_id}`) lists every row. A listing that
sells one variant has no `variants` key anywhere.

### Per-variant prices

A record's enabled variant may carry its own `priceOverride`; a variant without
one sells at the listing's `unit_price`. Migration 0075 holds the prices on the
listing row (`listings.variant_prices`).

- `listing.sync` reads each enabled variant's `priceOverride` with its `id`;
  `listing.register` takes the same price as `payload.variants[].unit_price`
  (money, omitted from the canonical JSON when the variant has none). The
  price must be positive and in the listing's currency and exponent, else the
  registration is `INVALID_STATE` (sync) or `INVALID_COMMAND` (register) with
  `issues` naming `payload.variants.{n}.unit_price`. A record whose enabled
  variant carries a `priceOverride` that is not money, or one with no usable id
  to key it by, cannot be interpreted and does not register: the variant would
  otherwise sell at a price the seller did not sign. A disabled variant's price
  is not carried.
- A registration carries the full set: a later registration (a new revision,
  or an equal-revision `listing.sync` for a row that predates the column) that
  carries none clears them.
- `checkout.create` charges the unit price of the variant a line takes its
  units from (`variant_id`, or the sole offered variant), read under the
  listing row lock; the order line's `unit_price` and `subtotal` are that
  price. A line that names no priced variant is charged the listing price.
  Shipping is unchanged (once per line). A buyer who read the listing before a
  reprice is refused `REVISION_CONFLICT` as for any registration, so nobody is
  charged a price they did not see.
- The listing projection carries `variant_prices`,
  `[{ "variant_id", "unit_price" }]` for the variants that sell at their own
  price, and no key when every variant sells at the listing price. A client
  compares it with the record to tell a row that predates the column. The
  public availability read carries no price.
- Offers and accepted-offer checkout are unchanged: an offer prices its own
  award.

### Made-to-order stock

A stock row (a listing's one row, or one variant's) is **made to order** when
the seller's connected store sells it without a stock count: Shopify does not
track the variant's inventory, or keeps selling it at zero
(`inventoryPolicy: CONTINUE`), which is how print-on-demand apps such as
Printful set their variants up. Only the connector worker sets or clears it,
from what the store reports (webhooks and the stock poll); the seller's record
quantity is not a count for it.

- **Orderable.** A made-to-order row is never sold out. Its `available` is 0,
  and a claim (checkout hold, payment-method bind, reserve, accepted offer)
  adds its units to the row's `total` as it reserves them, so
  `available + reserved + sold = total` holds and nothing is invented. Payment
  moves the units to `sold` as usual; a lapsed hold, cancel or refund takes
  them out of `total` (there is no count to put them back on). A listing is
  `available` while any enabled row is made to order, whatever its counted
  rows hold.
- **Projections.** The listing projection carries `"made_to_order": true`, and
  each made-to-order entry of `variants` carries it with `sold_out: false`; the
  public availability read the same. The inventory projection's `stock` and
  rows carry `made_to_order: true` when set. Counted listings are unchanged.
- **Adjustments.** `inventory.adjust` of made-to-order stock answers
  `409 stock_not_tracked`. A counted variant of the same listing adjusts as
  before.
- **Record edits.** A sync or edit of the seller's record keeps a made-to-order
  row made to order (its record quantity is ignored, never refused). A listing
  converting to per-variant rows from a made-to-order total starts every size
  made to order until the store says otherwise.
- **Back to counted.** When the store counts the variant again (tracking on,
  `DENY`), its next stock level switches the row back: the store's count goes on
  sale less the units Pubky buyers hold now (a paid hold is pushed and comes out
  of that count), so Pubky never offers more than the store has.
- **Unlinked.** A made-to-order row is orderable only while a live store
  connection maps it. When its mapping goes (the seller unlinks it, switches to
  `split`, disconnects, or the store uninstalls the app) it goes back to
  counted stock with nothing on sale, so Pubky never sells an item no store
  makes; the seller sets its stock again.
- Each switch bumps the listing's `server_revision` and appends an
  `inventory.adjusted` event; a switch to the mode the row already has changes
  nothing.

## Webhooks

Webhooks push the [event feed](#event-feed) entries to an HTTPS endpoint of
yours. Delivery is at least once; deduplicate on the event id.

### Manage endpoints

`POST /v1/webhooks` with `{"url":"https://hooks.example.com/pubky"}`:

`201 Created`

```json
{
  "schema_version": 1,
  "webhook": {
    "id": "<uuid>",
    "url": "https://hooks.example.com/pubky",
    "key_id": "<uuid>",
    "created_at": "2026-10-12T08:00:00.000Z"
  },
  "secret": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
}
```

- The `secret` is returned once. It is 32 random bytes, base64url without
  padding. Store it; it cannot be read again.
- URL rules: `https` only, port 443 only, no credentials, no fragment, and no
  private, loopback, link-local or other special-purpose literal IP. Hostnames
  are re-resolved at delivery time and every resolved address must be public
  (the connection is pinned to the checked address). Failures are
  `422 invalid_webhook_url`.
- `409 webhook_exists` if the URL is already registered for this seller;
  `429 webhook_endpoint_limit` at the per-seller cap (default 100).
- Delivery starts from the current newest event sequence; there is no
  backfill. Use the [event feed](#event-feed) to catch up on history.
- There is no endpoint to list webhooks. Record the `id` when you create one.

`POST /v1/webhooks/{id}/rotate` with body `{}` issues a new secret and key id:
`{"schema_version":1,"id":"<uuid>","key_id":"<uuid>","secret":"..."}`. Events
queued after the rotation are signed with the new key; there is no overlap
window for new events. Deliveries already queued keep the key snapshot they
were queued with (including their retries), so a receiver should keep
accepting the previous key until it stops seeing retries (up to
`WEBHOOK_MAX_AGE_HOURS`, default 24).

`DELETE /v1/webhooks/{id}` returns `204`, stops delivery and dead-letters any
pending deliveries. `404 not_found` for an unknown id.

### Delivery

For each event the service sends a `POST` to the endpoint:

- `content-type: application/json`
- `Pubky-Webhook-Version: 1`
- `Pubky-Webhook-Id: <event id (uuid)>`
- `Pubky-Webhook-Timestamp: <unix seconds at the time of this attempt>`
- `Pubky-Webhook-Key-Id: <key id (uuid) from create or rotate>`
- `Pubky-Webhook-Signature: v1=<hex hmac-sha256>`

The body is the event JSON exactly as returned in the event feed
(`schema_version`, `id`, `cursor`, `sequence`, `seller_pubky`, `aggregate_id`,
`revision`, `type`, `occurred_at`, `data`). The body is serialized from stored
JSON, so key order and spacing are not something to rely on: always verify the
signature over the raw request bytes before parsing.

Delivery behaviour:

- Timeout 5 s, no redirects, response body read up to 64 KiB. Any `2xx` is
  success; anything else (including timeouts and network errors) is retried.
- Retries use exponential backoff from `WEBHOOK_RETRY_BASE_SECONDS` (5),
  doubling, capped at `WEBHOOK_RETRY_MAX_SECONDS` (3600).
- After `WEBHOOK_MAX_ATTEMPTS` (12) attempts or `WEBHOOK_MAX_AGE_HOURS` (24)
  hours, the delivery is dead-lettered. Reconcile through the event feed.
- A seller may have at most `WEBHOOK_MAX_PENDING_PER_SELLER` (10000) pending
  deliveries; terminal rows are purged after `WEBHOOK_TERMINAL_RETENTION_DAYS`
  (30).
- Worker tuning: `WEBHOOK_WORKER_INTERVAL_SECONDS` (10),
  `WEBHOOK_LEASE_SECONDS` (30), `WEBHOOK_ENQUEUE_BATCH_SIZE` (100),
  `WEBHOOK_ENQUEUE_ENDPOINTS_PER_PASS` (100), `WEBHOOK_PURGE_BATCH_SIZE`
  (500). Deliveries are sent in batches of 50.
- Ordering across events is not guaranteed once retries are involved. Use
  `sequence`/`revision` to order and `id` to deduplicate.

### Verifying a signature

Let `secret` be the base64url-decoded value returned by create or rotate.

1. Derive the signing key: `key = SHA-256(secret_bytes)`.
2. Build the signing input as the concatenation of the ASCII string `v1.`, the
   `Pubky-Webhook-Timestamp` value, `.`, the `Pubky-Webhook-Id` value, `.`, and
   the raw body bytes:
   `"v1." + timestamp + "." + event_id + "." + raw_body`.
3. Compute `HMAC-SHA256(key, signing_input)` and hex-encode it in lowercase.
4. Compare with the header value after the `v1=` prefix, in constant time.
5. Reject the delivery when the timestamp differs from your clock by more than
   your tolerance (the reference verifier takes the skew as a parameter; 300 s
   is a reasonable default), when `Pubky-Webhook-Key-Id` is not the key id you
   expect, or when the signature header is not `v1=` plus 64 hex characters.
6. Deduplicate on the event id. If the same id arrives again with the same
   payload SHA-256, acknowledge it without re-applying. If the payload hash
   differs, quarantine it rather than overwriting (this is
   `classify_webhook_replay`'s `Apply` / `AlreadyApplied` /
   `QuarantineChangedPayload` decision).

Worked example. Values:

```text
secret (base64url)  AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8   (bytes 0x00..0x1f)
key = SHA-256(secret)  630dcd2966c4336691125448bbb25b4ff412a49c732db2c8abc1b8581bd710dd
Pubky-Webhook-Id         018f47d2-6a27-7c23-a49d-6b21bb770120
Pubky-Webhook-Timestamp  1700000000
raw body (one line, 346 bytes, no trailing newline):
{"schema_version":1,"id":"018f47d2-6a27-7c23-a49d-6b21bb770120","cursor":"AAAAAAAAAAc","sequence":7,"seller_pubky":"8pinxxgqs41n4aididenw5apqp1urfmzdztr8jt4abrkdn435ewo","aggregate_id":"listing:8pinxxgqs41n4aididenw5apqp1urfmzdztr8jt4abrkdn435ewo_poster-01","revision":3,"type":"listing.synced","occurred_at":"2023-11-14T22:13:19.000Z","data":{}}
```

Expected header:

```text
Pubky-Webhook-Signature: v1=b570385c60d1b1a63078e17f4e420d94d74ef09bf7f05c2b246c252eab8b1d5a
```

Python receiver:

```python
import base64, hashlib, hmac, time

def verify(secret_b64url: str, expected_key_id: str, headers: dict, raw: bytes,
           max_skew: int = 300, now: float | None = None) -> bool:
    secret = base64.urlsafe_b64decode(secret_b64url + "=" * (-len(secret_b64url) % 4))
    key = hashlib.sha256(secret).digest()
    ts = headers["Pubky-Webhook-Timestamp"]
    event_id = headers["Pubky-Webhook-Id"]
    if headers["Pubky-Webhook-Key-Id"] != expected_key_id:
        return False
    if abs(int(ts) - (now if now is not None else time.time())) > max_skew:
        return False
    sig = headers["Pubky-Webhook-Signature"]
    if not sig.startswith("v1=") or len(sig) != 3 + 64:
        return False
    signing_input = b"v1." + ts.encode() + b"." + event_id.encode() + b"." + raw
    expected = hmac.new(key, signing_input, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig[3:])
```

Node receiver:

```js
import { createHash, createHmac, timingSafeEqual } from "node:crypto";

export function verify(secretB64url, expectedKeyId, headers, raw, maxSkew = 300) {
  const key = createHash("sha256").update(Buffer.from(secretB64url, "base64url")).digest();
  const ts = headers["pubky-webhook-timestamp"];
  const eventId = headers["pubky-webhook-id"];
  if (headers["pubky-webhook-key-id"] !== expectedKeyId) return false;
  if (Math.abs(Number(ts) - Date.now() / 1000) > maxSkew) return false;
  const sig = headers["pubky-webhook-signature"] ?? "";
  if (!/^v1=[0-9a-f]{64}$/i.test(sig)) return false;
  const expected = createHmac("sha256", key)
    .update(Buffer.concat([Buffer.from(`v1.${ts}.${eventId}.`), raw]))
    .digest("hex");
  return timingSafeEqual(Buffer.from(expected), Buffer.from(sig.slice(3).toLowerCase()));
}
```

`raw` must be the unparsed request body bytes (for example `express.raw()`),
not a re-serialization of parsed JSON.

The framing is pinned by a cross-language vector in the Rust tests: signing key
bytes `0x00..0x1f` (used directly as the HMAC key), timestamp `1700000000`,
event id `018f47d2-6a27-7c23-a49d-6b21bb770120` and body `{"ok":true}` produce
`340177cd5af321108cc3b5322ae9abf0c24c093df2a60172c413a73ca9d14931`. The
reference verifier, `verify_webhook` in `crates/service/src/automation.rs`,
returns `Malformed`, `Stale`, `WrongKey` or `InvalidSignature` for the failure
cases above.

## Store connectors

Off unless `CONNECTORS_ENABLED=true`: every `/v1/connectors` route then
answers `404 connectors_disabled` and `/health` carries no `connectors` key.
The seller routes take the same session bearer as the other seller routes and
act only on the session's own connections (another seller's id answers like an
unknown one, `404 connection_not_found`). The provider routes are public and
authenticated by the provider's signature or the single-use connect state.
Credentials and app secrets are never returned and never logged. The full contract, with JSON
shapes and error codes, is `connector-contract.md` in the commerce
integrations workstream; the behaviour is described in
`crates/service/src/connectors/`.

A Shopify store is connected through an app the merchant creates in their own
Shopify account. `POST /v1/connectors` creates a **draft connection** (random
id, 24 hours to live) and returns the connection's own URLs (launch, OAuth
callback, webhooks) under `/v1/connectors/shopify/c/{connection_id}/`, built
from `CONNECTOR_PUBLIC_BASE_URL`. The merchant pastes the app's client id and
secret, which `PUT /v1/connectors/{id}/credentials` seals per connection
(associated data `connector-cred|v1|{seller}|shopify|{shop}|{connection_id}`);
that connection's launch, OAuth and webhook signatures are verified with that
secret only. After a disconnect or an uninstall the secret is kept for up to
30 days (or until `shop/redact` is handled) so Shopify's privacy webhooks can
still be verified, and deleted at once for a draft that never installed. No
Shopify values live in the environment.

### Shopify

The provider speaks the GraphQL Admin API, version `2026-10`
(`crates/service/src/connectors/providers/shopify/`). Every query and mutation
is a `.graphql` file there; `tests/shopify_graphql_test.rs` validates each one
against Shopify's published schema.

**What the merchant configures** in their own app (Dev Dashboard, custom app):

- **Install.** Install the app from the Dev Dashboard: the app's Installs card
  (an app created in the store's own organization), or Custom distribution, the
  store's `myshopify.com` domain, Generate link, opened by the store owner. The
  connection (`POST`/`GET /v1/connectors`, `PUT .../credentials`) carries
  `install` (`method: "dev_dashboard"`, where to click, `app_url`,
  `redirect_url`) and `install_url: null`. The service builds no
  `/admin/oauth/authorize` link of its own: Shopify's authorization-code
  documentation describes that URL as the step that obtains a token for an app,
  and nothing in Shopify's documentation says it installs an app the store does
  not yet have (the documented install paths for such an app are the Installs
  card and the custom-distribution link). After the install, Shopify opens the
  App URL, which sends the merchant to approve the connection.
- App URL: the connection's launch URL,
  `{CONNECTOR_PUBLIC_BASE_URL}/v1/connectors/shopify/c/{connection_id}/launch`.
- Allowed redirection URL: the connection's OAuth callback URL.
- Access scopes: `read_products`, `read_inventory`, `read_locations`,
  `read_fulfillments`, `write_orders`. A grant missing any puts the connection in
  `needs_attention` and `missing_scopes` names them.
- **Privacy webhooks.** `customers/data_request`, `customers/redact` and
  `shop/redact` are not in the Admin API's `WebhookSubscriptionTopic` enum, so the
  service cannot subscribe them. They are set in the app's configuration, with the
  connection's webhooks URL as the address, for example in `shopify.app.toml`:

  ```toml
  [[webhooks.subscriptions]]
  compliance_topics = ["customers/data_request", "customers/redact", "shop/redact"]
  uri = "https://service.example/v1/connectors/shopify/c/{connection_id}/webhooks"
  ```

  They are signed with the same app secret and are acknowledged (the service
  keeps no store customer data); `shop/redact` ends the 30-day secret retention.
  The merchant guide must say this, because nothing else configures them. The
  nine operational topics need no merchant step.

**What the service does.** After a verified launch it redirects to Shopify's
authorize page; after a verified callback it exchanges the code for an offline
access token (sealed per connection) and then subscribes `inventory_levels/update`,
`inventory_items/update`, `fulfillments/create`, `fulfillments/update`,
`orders/cancelled`, `refunds/create`, `app/uninstalled`, `products/update` and
`products/delete` to the connection's webhooks URL through
`webhookSubscriptionCreate`. A connection installed before
`inventory_items/update` or the product topics were added gets them on its
next install; until then the stock poll catches tracking and product changes. A repeat
install reads the subscription list page by page, subscribes nothing twice (a
create that loses a race to a concurrent install is confirmed by re-reading the
list, not by interpreting the message) and removes stale subscriptions this
service made for another address. Webhooks are verified with the base64 HMAC-SHA256 of the raw
body under the connection's app secret (`X-Shopify-Hmac-Sha256`), and deduplicated
on the delivery id `X-Shopify-Webhook-Id`, which Shopify keeps across retries.
`X-Shopify-Event-Id` is shared by the deliveries one store action makes on
different topics (a sale's `products/update` and `inventory_levels/update`), so
it is the key only of a delivery that carries no delivery id. A delivery whose
event id and topic match a delivery recorded under its event id is a retry of
it, and a duplicate.

- **Catalog.** Active products, a few per page, with every variant (more than 25
  variants are read through the product's variant connection). A variant's stock
  is its total across locations; an untracked variant has none. A variant that
  is untracked or keeps selling at zero (`inventoryPolicy: CONTINUE`) is
  `made_to_order`, and a mapped one makes its Pubky row
  [made to order](#made-to-order-stock): `inventory_levels/update` and
  `inventory_items/update` (tracking switched on or off) are resolved through
  the inventory item, and the stock poll reads the same fields. Each product
  carries its `handle`, the key a Shopify product CSV names it by, so the Shop
  can link a CSV-imported listing to it. A product with
  only Shopify's `Default Title` option has no options.
- **Orders.** `orderCreate` with the mapped variant ids, financial status `PAID`,
  one manual `SALE` transaction named `Pubky <rail>`, tags `pubky` and
  `pubky-order-{id}`, the `pubky_order_id` attribute, inventory decremented
  ignoring the store's oversell policy, no receipt and no customer. A shipping
  address is attached only when the buyer opted in. Its region goes as
  `provinceCode` only when the subdivision table
  (`contracts/postal-region-rules.json`) resolves it unambiguously, from the
  code or the full name (`California` -> `CA`); other region text is kept on
  `address2`, because Shopify takes no free-text province and may refuse an
  unknown code. The buyer's phone goes with it when they gave one. Amounts are formatted with the
  currency's own exponent, and an order whose exponent differs is refused
  (`exponent_mismatch`). The order currency must be the store's currency (else
  `currency_mismatch`: the push is quarantined and the seller alert says why and
  what to do; Pubky never converts) and lines plus shipping must equal the total
  (`total_mismatch`). `orderCreate` has no idempotency key, so after an unknown
  outcome the order is looked up by its tag before any second push: the tag
  search first, then, because search lags a create, the store's orders created in
  the last 24 hours newest first, up to 10 pages of 50. If that bound is reached
  with orders still inside the 24 hours unread, the lookup answers "cannot tell"
  (an unknown outcome the worker retries) instead of "not found", so a busy store
  never gets a second copy on a guess.
- **Cancel and refund.** A Pubky cancel is `orderCancel` with `restock: true`, no
  refund and no customer email; a store order already cancelled is left alone. A
  Pubky refund is `refundCreate` with a manual `REFUND` transaction against the
  order's sale. The framework owns the arithmetic (`connectors/refund.rs`): the
  recorded amount is the Pubky books' refunded **total** in the order currency's
  minor units on every rail, read in the unit the refund record names
  (`external_refund.amount_unit`): a USDT0 refund of a USDT-paid order priced
  in another currency is converted with the order's own recorded conversion; a
  sats refund of an order paid on the Bitcoin rail stands as recorded, up to
  the total, when the order is priced in sats, and is otherwise converted in
  proportion to the sats received, rounded half up and never above the total;
  the conversion basis goes in the note. A sats refund of a fiat-priced order
  with no single Bitcoin payment to convert against (both rails paid) is
  quarantined as `refund_amount_unconvertible` for the seller to record by
  hand. The provider is asked only for the difference to what
  the store already shows refunded. The Shopify provider reports that figure
  (`refunded_total`: the sale amount and `totalRefundedSet`, the merchant's own
  refunds included) and records the difference; the store refuses a refund
  above the payment, so a concurrent refund cannot push it over. The note ends
  with a mark `pubky-refund:{refund id}:{minor}:{CUR}` and the `@idempotent` key
  covers the Pubky refund id and the amount. A store order in another currency
  than the refund is refused (`currency_mismatch`). A cancel the store
  refuses is judged by reading the order, not the message: cancelled means done,
  otherwise it is retried. Actions of one push (a cancel and refunds) run one at
  a time.
- **Rate limits.** The cost-based throttle is tracked per shop; a throttled or
  429 answer is retried a couple of times inside the call, then handed to the
  worker's own backoff. A throttled call applied nothing, so even a mutation is
  safe to retry.
- **What the store reports back.** A store-side cancel or refund raises a seller
  alert and never an automatic Pubky cancel or refund. The alert's `action` (see
  the alert JSON) names the existing Pubky command to run when one applies:
  `order.cancel_approve` once the buyer has asked to cancel,
  `refund.record_external` for a cancelled, returned or digital order with no
  refund recorded; otherwise it is `null`. Cancels and refunds Pubky itself
  mirrored to the store come back as webhooks; one is recognised as that echo,
  and raises no alert, only if the mirror was **applied** (`done`), finished at
  most 6 hours before the webhook arrived and existed before it, and, for a
  refund, the webhook's note carries the Pubky refund mark of that mirror with
  the same amount. A mirror still running makes the webhook wait and be looked at
  again; a mirror that never reached the store (pending, quarantined), a refund
  without the mark, a mark with another amount and a webhook later than the
  window all raise the alert. Refund amounts are summed per currency and a
  refund in a currency other than the order's, or in several, says so in the
  alert.
- **Variants.** `PUT /v1/connectors/{id}/settings` (or `variant_mode` on
  `POST /v1/connectors`) with `{"variant_mode": "native" | "split"}` (default
  `native`). In `native` mode several store variants may map to one Pubky
  listing's variants. Their stock is applied per variant: the target is what the
  store can sell, the adjustment is that target minus **that variant's own**
  `available` (never the listing's, which sums the variants), sent as an
  `inventory.adjust` addressed to the Pubky variant id the mapping stores. This
  needs the service's per-variant inventory (`listing_variant_inventory`); a
  service without it skips the listing (`multi_variant_listing`). A stock change
  for a variant the service cannot address (no Pubky variant id on the mapping,
  the variant no longer on the listing, `variant_required`,
  `variant_assertion_mismatch`) is a permanent mapping error: the event settles
  as `variant_mapping_error`, is never retried, and raises one
  `variant_mapping_error` alert per variant. In `split` mode every store variant
  maps to its own Pubky listing (one mapping per listing, otherwise
  `422 split_mode_listing_shared`) and stock syncs at listing level. Switching
  to `split` **unmaps** every listing that combines several store variants (all
  of its mappings), in the same step; the response lists them
  (`unmapped_listings: [{listing_id, mappings_removed}]`) and a
  `listings_unmapped` alert says to re-import each variant as its own listing or
  end the combined one. Nothing is refused, so there is no unmap-first loop.
- **Unlinked listings.** A paid order none of whose lines is mapped to a
  product of the connected store is not pushed (`quarantine_reason:
  no_mapped_lines`, severity `info`, since it may be a Pubky-only sale), and it
  is never silent: a `listing_not_linked` alert on the order names the
  listings ("Order not sent to the store: listing … is not linked"). The seller
  links them (`PUT /v1/connectors/{id}/mappings`; saving mappings also reads
  the store's stock for the connection on the worker's next tick, so a listing
  linked a moment ago shows the store's stock and made-to-order state within
  seconds) and retries the push
  (`POST /v1/connectors/{id}/pushes/{order}/retry`), or resolves the alert for a
  Pubky-only sale. An order with only some lines mapped stays
  `unmapped_variant` with a `push_quarantined` alert, as before.
- **Tax.** No tax is added: the pushed order carries `taxesIncluded: false`, no
  tax lines, lines marked not taxable, so the store total is what the buyer paid.
  The created order is read back; a total or tax that differs raises a
  `push_total_mismatch` alert (the order stays created).
- **Fulfilment and tracking.** A `fulfillments/create` marks the Pubky order
  shipped: with the tracking the store gives, or, when it has none, with carrier
  `Other` and no number. Tracking added or changed later in Shopify
  (`fulfillments/update`; both topics need `read_fulfillments`) syncs through
  `fulfillment.update_tracking`; an update that beats its create ships the order
  with that tracking, a second parcel never replaces tracking the order already
  has, and a cancelled or tracking-less update changes nothing. A service built
  without `fulfillment.update_tracking` (and ship-without-tracking) is detected
  from its command vocabulary and keeps the old behaviour: a fulfilment without
  tracking is ignored (`tracking_commands_unavailable`), one with tracking ships.
- `POST /v1/connectors/resolve` with `{"provider": "shopify", "domain":
  "shop.example"}` (a body, so the address never sits in a URL) answers
  `{shop, domain}` for the address a merchant typed, before anything is
  connected: `shop` is the canonical `*.myshopify.com` domain to send to
  `POST /v1/connectors`, `domain` the custom domain that was looked up (`null`
  when the input already was a `*.myshopify.com` address or an
  `admin.shopify.com/store/{handle}` URL, which need no lookup). The service
  reads the storefront's `/meta.json` and accepts the answer only when
  Shopify's own `https://{shop}/meta.json` names the same shop and lists the
  typed host (`www.` ignored) as its main domain. Outbound rules: HTTPS and the
  standard port only, a public DNS name (no IP address, `localhost` or
  single-label name), every resolved address public and the request pinned to
  them, at most three redirects that keep scheme and port, 8 s per request and
  20 s in all, a 128 KiB body cap, and eight lookups at a time (`429
  provider_rate_limited` beyond that). A pasted page address keeps its host and
  loses its path, query and fragment. Refusals are `422`: `invalid_domain` (not
  a usable address), `not_a_shopify_store` (no Shopify answer, or Shopify does
  not confirm the claim) and `not_primary_domain` (a Shopify store, but the
  typed host is not its main domain; the message names the main domain); an
  unreachable host is `502 provider_unavailable`. Nothing is stored.
- `GET /v1/connectors/{id}/check` reads the store live: its name, the scopes the
  token holds, the number of active locations and whether a catalog read works.

Environment names: `CONNECTORS_ENABLED`, `CONNECTOR_PUBLIC_BASE_URL`,
`CONNECTOR_RETURN_URL`, `CONNECTOR_CREDENTIAL_ENCRYPTION_KEY`,
`CONNECTOR_CREDENTIAL_ENCRYPTION_KEY_PREVIOUS`, and the tuning values
`CONNECTOR_PUSH_LEASE_SECONDS`, `CONNECTOR_PROVIDER_TIMEOUT_SECONDS`,
`CONNECTOR_MAX_ATTEMPTS`, `CONNECTOR_BACKOFF_BASE_SECONDS`,
`CONNECTOR_BACKOFF_MAX_SECONDS`, `CONNECTOR_STOCK_POLL_SECONDS`,
`CONNECTOR_WORKER_TICK_MILLIS`. `SHOPIFY_PUBLIC_APP_CLIENT_ID` and
`SHOPIFY_PUBLIC_APP_CLIENT_SECRET` are reserved for Pubky's own public app and
are not read yet. The worker is the `connector-worker` binary of the same
image.

### WooCommerce

A WooCommerce store is connected with its REST v3 API over HTTPS. The store
must be on HTTPS with a valid certificate, WordPress must use "Post name" (or
any other pretty) permalinks, WooCommerce must be active (this was captured
against WooCommerce 11.2.1 on WordPress 7.1.3; that WooCommerce release needs
WordPress 7.0 or newer), and the store's own address (`home`) must be the one
the seller enters. `POST /v1/connectors` with `{"provider":"woocommerce",
"domain":"shop.example"}` probes the site and refuses, with the reason in
`error.message` (`422 invalid_request`, or `invalid_domain` for the address
itself), plain HTTP, an address that is not a public domain name, a site
without pretty permalinks, a site without WooCommerce, a blocked REST API and
a site whose WordPress address differs from the one entered. A store that
cannot be reached answers `502 provider_unavailable`. A connect the provider
refuses deletes the draft it just made, so refusals never count toward the
seller's five connections; restarting a store that already has a draft reuses it.

Two ways to finish the connection:

* **One click.** The `authorize_url` in the `201` answer is
  `{site}/wc-auth/v1/authorize` with `app_name=Pubky Shop`,
  `scope=read_write`, `user_id` (the draft's single-use nonce), `return_url`
  (`CONNECTOR_RETURN_URL`, or `params.return_url` when that is unset) and
  `callback_url` (`POST /v1/connectors/woocommerce/oauth/callback`, which must
  be HTTPS). The merchant approves in WordPress; WooCommerce posts
  `{key_id, user_id, consumer_key, consumer_secret, key_permissions}` to the
  callback. A key without `read_write` is refused.
* **Pasted keys**, for a site that blocks the callback:
  `PUT /v1/connectors/{id}/woocommerce/keys` with
  `{"consumer_key":"ck_...","consumer_secret":"cs_..."}` on the seller's own
  draft. `PUT /v1/connectors/{id}/credentials` takes the same body for a
  WooCommerce connection (the Shop's credentials form); a body with
  `client_id` and `client_secret` still answers `credentials_not_supported`.
  `200` is the same `connector_connected` answer as the callback.
  The same body on a **connected**, `needs_attention` or rejected (`error`)
  WooCommerce connection replaces its keys ("Replace credentials"). No lock is
  held while the store is called: the stored credential is read, the new pair
  is verified like a connect (the authenticated read, the store still answering
  at the address the connection is for, a write-access check that saves nothing,
  a fresh per-connection webhook secret), and only then does one short
  transaction lock the connection, check that it is still live and that its
  credential is still the one read at the start, and swap the sealed pair
  (which also clears a `needs_attention` or `error` state). The store's webhooks
  are registered after the swap, at the connection's own URL with the new secret
  (see below). A refusal before the swap changes nothing (old keys, secret,
  webhooks and status stay) and is typed: `invalid_keys`, `credentials_rejected`,
  `keys_read_only`, `wrong_store` (the store at this address reports another
  WordPress address), or `502 provider_unavailable`. If the connection was
  disconnected meanwhile the answer is `409 not_pending` and nothing is stored
  (a disconnected connection never gets keys back); if another replacement won,
  `409 credentials_changed`. Until the registration after the swap has finished,
  the store's webhooks still carry the old secret and their deliveries are
  refused (the store retries them); if the registration fails the connection is
  `needs_attention` (`webhook_registration_failed`) with the new keys, and
  replacing the keys again repeats it.
  The old key pair is not revoked on the store (WooCommerce has no call for it):
  the merchant deletes it under WooCommerce > Settings > Advanced > REST API.
  Errors: `422 invalid_keys` (wrong shape), `422 credentials_rejected` (the
  store refuses the pair), `422 keys_read_only`, `409 not_pending` (no draft
  waiting, or it expired), `409 shop_in_use`, `404 connection_not_found`,
  `502 provider_unavailable`.

Either way the pair is checked against the store before anything is stored,
and checking changes nothing on the store. A harmless authenticated read decides
how it is sent: HTTP Basic (the normal way) or, when the host drops the
`Authorization` header and Basic is refused while the same pair works in the
query string, `consumer_key` and `consumer_secret` query parameters (WooCommerce
accepts them over HTTPS). The choice is recorded with the credential, with a
per-connection webhook secret sealed alongside the key pair. A key that cannot
write is refused (`keys_read_only`) by a webhook create with a topic the store
rejects, which the store refuses after its permission check and before saving
anything.

Webhooks are per connection. Once the credential is stored, the service creates
`product.updated`, `order.updated` and `order.deleted` webhooks named
`Pubky Shop ...` delivering to `/v1/connectors/webhooks/woocommerce/c/{connection_id}`
(`urls.webhooks` of the connection) with that connection's secret, and then
removes that connection's earlier webhooks. A webhook is only ever matched by its
name together with that connection's own delivery URL, never by topic or name
alone, so another connection of the same store, or a webhook the merchant made,
is never touched, and a failed or refused connect (which registers nothing)
cannot delete anything. There is no shared WooCommerce webhook route. A
delivery is verified with the secret of the connection named in its URL, and the
store it names must be that connection's store. The registration is settled
against the database after it is made, without holding a lock: if the connection
was disconnected meanwhile, what it just created is removed again, and if the
keys were replaced meanwhile it is repeated for the current ones. A connection
that cannot register them is `needs_attention`
(`webhook_registration_failed`). Disconnecting flips the connection first (which
deletes the stored credential), then removes its webhooks from the store with
the credential that was read before; if the store cannot be reached then, the
webhooks stay on the store, deliver to a URL that now answers 401, and can be
deleted under WooCommerce > Settings > Advanced > Webhooks. Every list the
provider reads in full (webhooks, an order's refunds, the search for an order)
follows the store's pages, and refuses a list of more than 50 pages
(`list_too_long`) instead of acting on part of it.

Catalog: products are read in pages of 50 with their variations; simple and
variable products only, published or private. A simple product is one variant
whose id is the product id. Prices are the store's current price in minor
units of `woocommerce_currency`; stock is the exact count where WooCommerce
manages it, `0` for an unmanaged product marked out of stock, and `null`
otherwise. Descriptions are plain text, images are the product's own, `categories` are
the store's category names, and `attributes` are the descriptive attributes
that do not pick a variant (`options` are the ones that do).

Orders: a paid Pubky order becomes `POST /orders` with `set_paid: true`,
status `processing` (WooCommerce takes the stock), line items by product and
variation id with the Pubky prices, the Pubky order id as order meta
`pubky_order_id` and in a zero-value fee line (WooCommerce's order search
matches item names but not custom meta), a customer note with the order id and
a link to the Shop orders page, and no billing details. Lines use the
`zero-rate` tax class, and shipping and any adjustment are fee lines with
`tax_status: none`: WooCommerce adds tax on top of API totals by the store's
rates, whatever "prices include tax" says, and taxes a shipping line by the
store's "shipping tax class" even when every item is zero-rated, so without
this the order would total more than the buyer paid. The order total equals the
Pubky total under any tax configuration (the fixture store has Swiss VAT on and
the shipping tax class set to Standard). No tax is split out and none is
raised as an alert. The merchant books VAT on Pubky sales from the Pubky
order. The shipping address is
set only when the buyer shared it. A cancel after the push sets the order to
`cancelled` (WooCommerce restocks); a Pubky refund adds a refund to the order
with `api_refund: false`, so the store's books match and no money moves. The
refund amount is the refund total Pubky recorded, in the order currency's minor
units (the framework converts anything else before a provider is called; the
provider never converts: a sats refund of a fiat-priced order in proportion to
the sats received, a USDT0 refund with the order's own conversion). What is added to the store order is the difference:
the recorded total, capped at the payment, minus what the store already shows
refunded (ours from an earlier record, or the merchant's own). A repeat, a
smaller later record or a merchant who already refunded as much adds nothing,
and a later, larger record adds only the difference, so the order is never
refunded above the payment. A refund already written for the same Pubky refund
id is never written twice.

Webhooks are verified with the base64 HMAC-SHA256 of the raw body in
`X-WC-Webhook-Signature`; WooCommerce's unsigned ping (`webhook_id=N`) is
acknowledged. A completed order ships the Pubky order: with the tracking number when the
common shipment-tracking meta has one (`_wc_shipment_tracking_items`, the
AfterShip and `_tracking_number` keys; the newest item counts), and without one,
carrier `Other`, when it has none. Tracking added or changed later arrives as
another `order.updated` and is applied with `fulfillment.update_tracking`; the
same number again changes nothing. If the service refuses the command (a
revision conflict is retried; any other refusal is final) the seller gets an
`inbound_failed` alert saying the store reports the order shipped and Pubky would
not record it. A store-side cancel, trash or
refund raises a seller alert and never refunds. A WooCommerce variation maps one to one to a Pubky variant
(`PUT /v1/connectors/{id}/mappings` with the listing's `variant_id` and the
variation id as `provider_variant_id`); stock of a listing mapped to several
variations is applied to each variant's own quantity through the service's
per-variant inventory (`inventory.adjust` with `variant`), and skipped
(`multi_variant_listing`) on a build without it. The 15-minute poll
(`CONNECTOR_STOCK_POLL_SECONDS`) reads the catalog for mapped products because
WordPress cron is unreliable.

### Product changes

A listing linked to a store product can follow the store for three field
groups: `content` (title, description, images), `price` (each variant's price)
and `variants` (options and the variant set). Stock is not one of them: it
already follows the store through `inventory.adjust`. Each group has a
direction, `from_store` (the default) or `off`, per connection
(`GET`/`PUT /v1/connectors/{id}/sync`, body `{"groups": {"price": "off"}}`),
which a linked listing may override
(`PUT /v1/connectors/{id}/sync/listings/{listing_id}`, `null` returns a group
to the connection's setting; a listing that is not linked answers
`404 listing_not_linked`).

The service keeps a base per linked product and group: the store's value as
last applied, or as first seen. It compares the store with it on every
`products/update` (the product is read again with the `Product` query, so a
late delivery never queues an older version; a delivery received before the
product's last observation is skipped) and on every stock poll, which reads
the whole catalog anyway. A difference in a group that some linked listing
follows becomes one pending change per product and group, and a newer store
value replaces the proposal of a change still pending. A store value back at
the base, or equal to a proposal the seller dismissed, withdraws (deletes) the
pending change. Each read records when it started, and a read older than the
product's last one is dropped, so a slow read never replaces a newer one. A product the store no longer sells (`products/delete`, `product`
null or not `ACTIVE`, or missing from a catalog walk that reached the last
page) is always queued as a `status` change, `{"available": false}`, whatever
the directions: a paid order for it could not reach the store.

`GET /v1/connectors/{id}/changes` lists the pending changes, oldest first,
each with `field_group`, `base`, `proposed`, `proposed_hash` (hex SHA-256 of
the canonical proposal) and the linked `listings` with their direction for
the group (`always` for `status`) and their variant links. The service never
writes a listing: the seller's Shop compares each change with the listing as
it stands, applies or dismisses it, and calls
`POST /v1/connectors/{id}/changes/{change_id}/resolve` with
`{"resolution": "applied" | "dismissed", "proposed_hash": "..."}`. `applied`
moves the base to the proposal. A change no longer pending, or whose proposal
was replaced since the Shop read it, answers `409 change_stale`; an unknown or
withdrawn one `404 change_not_found` (read the changes again). A product's
base and pending change for a group are shared by its linked listings, and a
product follows a group while any of them does. Changing a direction, or the
listings linked to a product (a mapping save, split mode), so that a product
starts or stops following a group withdraws its pending change for the group
and drops its base, so the next observation that started after the change
takes the store as it then stands; a product another listing keeps following
keeps both. Each group's base is dropped at its own instant, so a change in
one group never voids a read for another. Linking or unlinking a product (a
mapping save, split mode, a disconnect) starts it afresh: its base and
changes go, and so do the overrides of listings that no longer link anything.
A read that started before the link or unlink is dropped, also when the
product is linked again before it completes.

### Mirror leases and the refund difference

Cancel and refund mirrors of one store order run one at a time, across every
worker replica: a mirror is claimed only when no other mirror of that push is
`sending` with an unexpired lease. A refund mirror reads the store's refunded
total and then writes only the difference. The lease must exceed twice the
provider timeout (`CONNECTOR_PUSH_LEASE_SECONDS` against
`CONNECTOR_PROVIDER_TIMEOUT_SECONDS`, enforced at start-up in
`connectors/config.rs`), because a refund mirror makes two timed provider
calls, so a live worker cannot outlive its lease. After a crash a successor
claims the order only once the lease has lapsed, and re-reads the store's
refunded total before it writes; a refund that reached the store before the
crash is then seen and not written again. Shopify also dedupes on the
`@idempotent` key of `refundCreate`. WooCommerce has no idempotency key either, so its
provider makes one: every refund it creates carries the marker
`[pubky:<action key>]` (in the refund's reason and as refund meta), the order's
refunds (every page) are listed before any create or retry, and one that carries
this action's marker means the action is already applied (the store applied it
late, after our client gave up), so nothing is written and the refunded total
already counts it. After a write the list is read again and a second refund with
the same marker is deleted, so the store holds exactly one. An order create is
checked the same way by the Pubky order id on the order: after a create the
search is repeated (every page), the oldest order is the push, and any newer open
order for the same Pubky order id is cancelled. If cancelling fails the push
fails, and its retry begins with `find_pushed_order`, which settles duplicates
the same way, so a duplicate is retried until it is cancelled.

Residuals, exactly. These guarantees hold against a store request that is applied
before our second read. (1) Refunds: a timed-out refund create that the store
applies only after our post-write list leaves two refunds carrying one marker and
nothing deletes the extra one; the order's refunded total then exceeds what Pubky
recorded by one refund, the framework never writes more on top of it, and the
merchant removes the extra refund in the store. (2) Orders: a timed-out order
create applied only after the search that follows our own create leaves a second
open order for the same Pubky order id; the push is complete by then and nothing
looks again, so the merchant cancels the extra order (it holds stock). Both need
the store to apply a request after its client gave up and after the following
read, that is, longer than the interval between two of our requests.

## Operational endpoints

All three are unauthenticated, uncached and safe to poll.

### `GET /health`

Liveness plus a capability summary. Always `200` while the process is up:

```json
{
  "status": "ok",
  "offer_checkout": true,
  "shipping_zones": true,
  "pickup_available": true,
  "digital_delivery_available": true,
  "digital_delivery_max_bytes": 1048576,
  "priv_keys_available": false,
  "payment_confirmation": "seller",
  "digital_release": "seller",
  "commit": "2f844c1084c4",
  "paykit_rail": { "bitcoin_offer_available": true, "age_seconds": 12 },
  "store": { "mode": "marketplace", "seller": null },
  "homeserver_resolution": "fixed",
  "listing_moderation": "on",
  "fx_source": {
    "provider": "blocktank",
    "pinned": true,
    "currencies": ["USD", "EUR", "CHF", "GBP", "JPY", "CAD", "AUD"]
  },
  "capabilities": {
    "shipping_thresholds": false,
    "promo_codes": false,
    "bitcoin_rail_discount": false,
    "offer_automation": false,
    "seller_private_meta": false,
    "max_order_quantity_caps": false,
    "solo_store_presentation": false,
    "transactional_email": false
  }
}
```

`store.mode` is `marketplace` or `single_seller`; in single-seller mode
`store.seller` is the bound seller, otherwise `null`. Claim mode also carries
`store.state`, either `unclaimed` or `claimed`. Marketplace and env-pinned
bodies do not carry `state`, so their shape is unchanged (see
[Single-seller mode](../README.md#single-seller-mode)).
`homeserver_resolution` is the `HOMESERVER_RESOLUTION` in force (`fixed` or
`pkarr`; see [Homeserver reads](../README.md#homeserver-reads)).
`listing_moderation` is `on` when the moderation gate asks the index before a
sale and `off` when a single-seller deployment set `LISTING_MODERATION=off`.
`fx_source.provider` names the FX feed provider the service prices against
(`blocktank` in marketplace mode, or `blocktank`, `kraken`, `coinbase`,
`mempool`, or `bitstamp` in single-seller mode, including claim mode) and
`fx_source.pinned` is `true` when `fx_source.provider` is `blocktank` at the
pinned Blocktank URL. `fx_source.currencies` lists the fiat currencies the
resolved `(FX_FEED_PROVIDER, FX_FEED_URL)` quotes at admission, sampling, and
bind time (`BTC` and `SAT` are implicit). A default Kraken or Bitstamp URL
without a single pair lists every fiat that provider's public API supports; one
explicit Kraken `?pair=<PAIR>` or Bitstamp `/api/v2/ticker/btc<ccy>/` URL lists
that fiat only. Official `api.coinbase.com` URLs must include
`/v2/exchange-rates?currency=BTC` (queryless official URLs default to USD on
Coinbase and are refused at boot; custom Coinbase-format hosts may omit the
query when they default to BTC). With `PAYKIT_MARKETPLACE_CONTRACT=multi_asset` (upstream Paykit
only), USD must appear in that list so non-USD orders can quote the `BTCUSD`
cross rate; a non-USD single-pair feed is for the legacy contract only. With
`EU_FENCE_ENABLED=true` or any nuanced EU-27 country in `REGION_MODES`, EUR
must appear in that list so C4 annual limits and EU re-confirmation can convert
non-EUR totals (blocked-only and open-only region modes do not require EUR).
These are configuration values only; no URL, key or secret is reported.

`commit` is the first 12 characters of the git SHA the image was built from
(the `GIT_COMMIT` Docker build arg, set by the production image workflow), or
`"unknown"` when the build did not pass one or the value is not a hex SHA. It is
the only build detail exposed: no version, build time or host information.

`shipping_zones` is `true` on a deployment that prices a listing's shipping by
the buyer's destination country (see
[Zone-priced shipping](../README.md#zone-priced-shipping)); a client reads it
before sending `destination_country`.

The capability fields reflect how this deployment is configured (for example
`priv_keys_available` is `true` only when the `/priv` key-encryption key is
set). `paykit_rail.bitcoin_offer_available` and `paykit_rail.age_seconds` describe
the last successful Paykit rail probe and are both `null` until one has
succeeded. `payment_confirmation` is the deployment's `PAYMENT_CONFIRMATION`
(`seller` or `automatic`), which new orders freeze when their payment starts;
each order carries its own frozen value as `payment_confirmation`, with
`gateway_payment_seen_at` set once PayPal reported a payment the seller has
yet to confirm (see
[Seller-confirmed payment](../README.md#seller-confirmed-payment)).
`digital_release` is the deployment's `DIGITAL_RELEASE` (`seller` or
`payment`); a paid order with instant digital lines carries its frozen
`digital_release` and `digital_released_at` (see
[Digital delivery](../README.md#digital-delivery)). `capabilities` is an
additive `snake_case` feature-availability map (`shipping_thresholds`,
`promo_codes`, `bitcoin_rail_discount`, `offer_automation`,
`seller_private_meta`, `max_order_quantity_caps`, `solo_store_presentation`,
`transactional_email`) appended alongside all existing flat top-level keys;
flags default fail-closed (`false`) until their feature is implemented and
configured, and Solo-only flags (`solo_store_presentation`,
`transactional_email`) are always `false` when `store.mode` is `marketplace`. A
health check must not treat these flags as failures.

### `GET /ready`

Readiness for traffic. Returns `200 {"status":"ready"}` whenever the core
database probe succeeds, and `503 {"status":"unavailable"}` when the database
probe fails. Non-commerce diagnostics (an unready refusal-audit writer or buyer
delivery emails awaiting retention purge) are reported as structured warning
logs and an optional `"warnings"` array on the `200` response (for example
`["refusal_audit_not_ready"]`, `["delivery_email_purge_overdue"]`, or
`["delivery_email_purge_check_failed"]`) instead of returning `503`. The
delivery-email retention diagnostic runs under a short bounded lock and
statement timeout so a table lock cannot stall readiness probes.

The service publishes no version endpoint. `GET /health` reports `commit`; for
the authoritative record use the digest of the image that is deployed and its
`org.opencontainers.image.revision` label.

## Grant-flow routes (Shop BFF)

The `/v1/auth/grant-flows/*` routes exist for the Shop's backend-for-frontend
to run the Pubky grant (sign-in with approval on another device) exchange on
behalf of a browser, and to hand the resulting session to the browser without
exposing it to the relay. They are mounted only when
`MARKETPLACE_GRANT_FLOW_ENABLED` is set, are authenticated by signed Shop BFF
requests rather than a bearer token, and are not a public contract. Do not
build third-party clients on them; use `POST /v1/auth/sessions` instead.

Configuration (defaults in parentheses): `MARKETPLACE_GRANT_CLIENT_ID`,
`MARKETPLACE_GRANT_RELAY_URL` (https) and `HOMESERVER_PUBKY` (see
[The grant exchange](#the-grant-exchange)) are required when enabled;
`MARKETPLACE_GRANT_FLOW_TTL_SECONDS` (300, 60..600),
`MARKETPLACE_GRANT_VERIFY_LEASE_SECONDS` (30, 10..60),
`MARKETPLACE_GRANT_EXCHANGE_TIMEOUT_SECONDS` (30, 1..120),
`MARKETPLACE_GRANT_RELAY_POLL_MILLISECONDS` (1000, 250..5000),
`MARKETPLACE_GRANT_MAX_LIVE_FLOWS` (1000),
`MARKETPLACE_GRANT_WORKER_BATCH_SIZE` (25),
`MARKETPLACE_GRANT_REAPER_BATCH_SIZE` (100),
`MARKETPLACE_GRANT_TERMINAL_RETENTION_SECONDS` (86400),
`MARKETPLACE_GRANT_CREATE_PER_IP_PER_MINUTE` (10),
`MARKETPLACE_GRANT_CREATE_PER_PUBKY_PER_MINUTE` (5),
`MARKETPLACE_GRANT_STATUS_PER_FLOW_PER_MINUTE` (60),
`MARKETPLACE_GRANT_RESULT_PER_PRINCIPAL_PER_MINUTE` (30) and
`SHOP_GRANT_ASSERTION_ISSUER` (`https://shop.pubky.app`).

The per-address limits (`MARKETPLACE_GRANT_CREATE_PER_IP_PER_MINUTE` and the
address half of the status limit) key on the socket peer by default. Behind a
reverse proxy every request has the proxy's address, so one client can use up
the shared budget. Set `MARKETPLACE_GRANT_CLIENT_IP_HEADER` to the name of a
header the trusted edge sets to the client address (the last comma-separated
value is used); a missing or invalid value falls back to the socket peer. Set
it only when the edge overwrites that header: a header the client can choose
lets it pick its own bucket. It is read by no other limit, and the
per-public-key create limit is unaffected.

Key material (all required when enabled; the previous-key pairs are optional
and only used during rotation): `GRANT_FLOW_ENCRYPTION_KEY_B64` with
`GRANT_FLOW_KEY_EPOCH`, `GRANT_FLOW_PREVIOUS_ENCRYPTION_KEY_B64` with
`GRANT_FLOW_PREVIOUS_KEY_EPOCH`, `GRANT_RESULT_HMAC_ROOT_B64` with
`GRANT_RESULT_HMAC_KEY_EPOCH`, `GRANT_RESULT_HMAC_PREVIOUS_ROOT_B64` with
`GRANT_RESULT_HMAC_PREVIOUS_KEY_EPOCH`, `SHOP_GRANT_ASSERTION_VERIFYING_KEYS_JSON`
and `SHOP_BFF_REQUEST_VERIFYING_KEYS_JSON`.

### The grant exchange

Once the signer's approval arrives in the relay inbox, the worker exchanges the
approved grant, with a proof of possession of the flow's client key, for a
session at the grant issuer's homeserver
(`POST /auth/grant/session`). Under `HOMESERVER_RESOLUTION=fixed`, the service
reads every pubky from the one homeserver at `HOMESERVER_URL`; under
`HOMESERVER_RESOLUTION=pkarr`, there is no fixed `HOMESERVER_URL` and
homeserver reads resolve each pubky via Pkarr. In both modes, the grant
exchange accepts only the homeserver named by `HOMESERVER_PUBKY` (52-character
z-base-32, surrounding whitespace ignored), and the service refuses to boot
with the grant flow enabled and without `HOMESERVER_PUBKY`, or with a malformed
value. The issuer's Pkarr record names its homeserver; a flow whose issuer
names any other homeserver ends as `invalid` with terminal code
`homeserver_not_allowed` before a request is sent to that homeserver. A user on
another homeserver can still sign in with `POST /v1/auth/sessions`.

Under `HOMESERVER_RESOLUTION=fixed`, at boot the service also reads
`HOMESERVER_PUBKY`'s Pkarr record in the background, for at most 10 s and
connecting to no endpoint; the check never delays or fails the boot. It logs an
error once when the record is missing, does not name `HOMESERVER_URL`'s host
(the key itself, one of its ICANN targets or one of its own addresses), or
names no endpoint the exchange may connect to. Under
`HOMESERVER_RESOLUTION=pkarr`, `HOMESERVER_URL` is intentionally unset, so this
fixed-URL boot consistency check is skipped (with an informational notice)
while the `HOMESERVER_PUBKY` grant-issuer restriction above remains enforced.

Deploy note: set `HOMESERVER_PUBKY` before enabling
`MARKETPLACE_GRANT_FLOW_ENABLED`, or before rolling out a build that requires
it on a deployment where the flag is already on; it is the same key the Shop
deploys as `PUBKY_RUNTIME_HOMESERVER`. With the flag off the setting is not
read. The exchange connects only to public addresses, so a private DNS
override that resolves the homeserver's domain to an internal address (for
example inside a VPC) makes every exchange fail; the boot check reads only the
record and does not detect it.

The exchange does not use the `pubky` SDK's HTTP client. Its request to the
homeserver:

- goes only to an endpoint the homeserver's own Pkarr record names: its key,
  at the record's addresses, over TLS pinned to that key; or an ICANN domain
  over TLS with the public web roots;
- connects only to globally routable addresses, checked on the address
  actually connected. Refused: loopback, private, shared (CGNAT), link-local,
  unique-local, multicast, reserved, documentation and other special-purpose
  ranges, and IPv6 forms that carry an IPv4 address (IPv4-mapped, NAT64, 6to4,
  Teredo, IPv4-compatible). An ICANN target that is an IP address in any
  notation URL parsing accepts (`127.1`, `2130706433`, `0x7f.0.0.1`,
  `169.254.43518`, bracketed IPv6) is checked as that address, and a name
  connects only to those of its resolved addresses that pass;
- follows no redirect, speaks only HTTPS and uses no proxy;
- never opens a connection only to probe whether an endpoint is reachable;
- is bounded by `MARKETPLACE_GRANT_EXCHANGE_TIMEOUT_SECONDS`, the flow's
  expiry and the worker's lease, and reads at most 64 KiB of answer.

A homeserver that cannot be reached under these rules, refuses the grant or
answers with anything but a session for the exchanged grant (its issuer,
grant id and client id, issued by that homeserver) ends the flow as
`failed` with terminal code `grant_exchange`. A grant whose issuer is not the
pubky the Shop asserted for the flow ends as `mismatch` with terminal code
`identity_mismatch` before the relay inbox is acknowledged and before any
exchange request. Before the exchange the worker also
checks the approval as the SDK does: a bare grant bound to the flow's client
key and client id, with ordered timestamps, approving nothing the flow did not
request (`invalid`, `grant_invalid` otherwise). The relay inbox and the Pkarr
lookups use the SDK's client, toward the operator's
`MARKETPLACE_GRANT_RELAY_URL` and Pkarr relays and the DHT.

## Grant sessions

`POST /v1/auth/grant-sessions` mints a marketplace bearer from the grant the
seller already approved when signing in to the Shop, so no second signer
approval is needed. The browser holds the grant's client key; the root key
never leaves the signer.

1. The browser signs a pubky custom proof (`session.grant.createCustomPop`)
   over exactly `{"aud": <service origin>, "purpose": "marketplace-service/grant-session-challenge/v1"}`
   and posts `{"grant": <grant JWS>, "pop": <proof JWS>}` to
   `POST /v1/auth/grant-session-challenges`. After the same proof checks as a
   mint (below, minus the challenge), the service stores a random
   `challenge_id` for the grant's pubky and answers
   `201 {"challenge_id", "expires_at"}`. A challenge lives
   `MARKETPLACE_GRANT_SESSION_MAX_PROOF_AGE_SECONDS`; a pubky holds at most 5
   unused, unexpired challenges (`429 too_many_challenges` beyond that).
2. With its live homeserver session it writes
   `PUT /pub/pubky.app/marketplace/v1/session-proofs/{challenge_id}`, body
   exactly
   `{"aud": <service origin>, "challenge_id": <uuid>, "domain": "marketplace-service/grant-session-proof/v1", "pubky": <z32>}`.
3. It signs `{"aud": <service origin>, "challenge_id": <uuid>, "purpose": "marketplace-service/grant-session/v1"}`
   and posts `{"grant", "pop"}` to `POST /v1/auth/grant-sessions`.

For both requests the service verifies the signatures offline
(`verify_custom_grant_pop`, 30 s clock skew) and requires: the signed data to
be exactly the fields above, with `aud` equal to the origin of
`PUBLIC_SERVICE_ORIGIN`; the proof to be at most
`MARKETPLACE_GRANT_SESSION_MAX_PROOF_AGE_SECONDS` old; the grant's
`client_id` to be listed in `MARKETPLACE_GRANT_SESSION_CLIENT_IDS`; and the
grant to cover `/pub/pubky.app/marketplace-service/v1/` with read and write.
A mint further requires the challenge to have been issued to the grant's
pubky, unused and unexpired, and the proof document, read from the grant
issuer's homeserver (body capped at 8 KB; see
[Homeserver reads](../README.md#homeserver-reads)), to equal the expected
body. The challenge is then burned and the
session inserted in one transaction.

Because the challenge exists only from step 1, a document cannot be staged
while the grant is live and used after it is revoked, beyond one challenge
lifetime. Only a live homeserver session can write the document, so a revoked
grant cannot mint by itself. Two limits remain: a document written by another
live session of the same user also passes, and revoking a grant does not
revoke sessions already minted from it; they live until they expire. Under
`HOMESERVER_RESOLUTION=fixed`, sellers whose homeserver is not `HOMESERVER_URL`
cannot pass the document read, and the approval flow refuses them too
(`homeserver_not_allowed`); they can sign in with `POST /v1/auth/sessions`.
Under `pkarr` the document is read from whichever homeserver the issuer's Pkarr
record names, but the approval flow still accepts only the homeserver
`HOMESERVER_PUBKY` names.

The session's capabilities are the grant's narrowed to the marketplace scopes:
`/pub/pubky.app/marketplace-service/v1/:rw`, plus `/priv/pubky.app/:rw` when the
grant covers it. It expires at the earlier of `AUTH_SESSION_TTL_SECONDS` and
the grant's expiry, and records `source_grant_id` and `source_client_id`.
The `201` body is the same as `POST /v1/auth/sessions`.

| Status | `error` | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Body is not `{"grant", "pop"}` JSON |
| 401 | `grant_session_invalid` | Signatures, binding, audience, purpose, challenge id format or proof age |
| 401 | `grant_expired` | The grant expired or is not yet valid |
| 401 | `grant_session_challenge_invalid` | Mint only: the challenge was not issued to this pubky, expired, or was already used |
| 401 | `homeserver_proof_invalid` | Mint only: no proof document, or a different one |
| 403 | `grant_client_not_allowed` | The grant's `client_id` is not listed |
| 403 | `capability_required` | The grant does not cover the marketplace scope |
| 404 | `grant_session_unavailable` | The feature is off |
| 413 | none (plain text) | Body over 16 KB; the router refuses it before the handler, so the body is not the JSON envelope |
| 429 | `retry_later` | Challenge only: `grant_session.mint` rate limit, with `Retry-After` |
| 429 | `too_many_challenges` | Challenge only: 5 live challenges already. Refused before the rate check, so it spends no token, except for a concurrent request that passed that check and lost the slot under the lock |
| 500 | `session_unavailable` | Database failure |
| 503 | `homeserver_unavailable` | Mint only: the homeserver could not be read; nothing was burned, so the same proof can be retried while young |

Configuration: `MARKETPLACE_GRANT_SESSION_ENABLED` (`false`);
`MARKETPLACE_GRANT_SESSION_CLIENT_IDS` (comma-separated grant client ids,
required when enabled); `MARKETPLACE_GRANT_SESSION_MAX_PROOF_AGE_SECONDS`
(120, 1..600; also the challenge lifetime). `PUBLIC_SERVICE_ORIGIN` is
required when enabled. The service refuses to start if an enabled
configuration is incomplete.

## OpenAPI

There is no OpenAPI document. Generating one mechanically is not possible
today: only some endpoints have typed schemas, and they are partial.

- Inventory adjust and projection have schemas generated with `schemars`
  (`inventory_adjust_schema()` / `inventory_projection_schema()`) and a checked
  sample at `contracts/samples/inventory.json`.
- The two shared-manual seller review endpoints
  (`POST /v0/orders/{id}/confirm-bitcoin-payment` and
  `POST /v0/orders/{id}/bitcoin/resolve`) have generated request schemas and a
  reason catalog in `contracts/endpoints.json`, checked by
  `crates/service/tests/contracts_test.rs`.
- Every other route, including all of the automation routes in this document,
  builds its responses with `serde_json::Value`, so a generated file would
  either be hand-written (and drift) or empty of detail.

Follow-up if an OpenAPI file is wanted: introduce typed request and response
structs for the export, event, webhook and session routes, derive their
schemas the same way, emit a document alongside `contracts/endpoints.json`, and
fail a test when the checked-in file differs from the generated one (the
existing contract snapshot tests are the pattern). In the meantime, the route
table above is checked against `crates/service/src/http.rs` by
`crates/service/tests/api_docs_test.rs`, so the set of paths cannot silently
drift; the request and response shapes are not checked.
