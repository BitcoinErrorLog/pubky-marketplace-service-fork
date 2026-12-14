use axum::extract::DefaultBodyLimit;
use axum::extract::State;
use axum::http::{header, Method, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::{Extension, Json, Router};
use serde_json::{json, Value};
use std::sync::OnceLock;
use std::time::Instant;
use tower_http::cors::CorsLayer;

use crate::auth::{self, Actor};
use crate::{executor, logging, queries, AppState};

pub fn build_router(state: AppState) -> Router {
    serve(routes(&state), state)
}

/// Every route the service serves, before the layers [`serve`] applies to
/// all of them.
pub fn routes(state: &AppState) -> Router<AppState> {
    let inventory = Router::new()
        .route(
            "/v1/inventory/adjust",
            post(crate::inventory::adjust_inventory),
        )
        .route(
            "/v1/inventory/listings/{aggregate_id}",
            get(crate::inventory::get_inventory_projection),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_seller::require_store_seller,
        ))
        .route_layer(middleware::from_fn(auth::require_inventory_capability))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_session,
        ))
        .layer(DefaultBodyLimit::max(
            crate::inventory::MAX_INVENTORY_BODY_BYTES,
        ));

    let automation = Router::new()
        .route(
            "/v1/auth/sessions/{id}",
            patch(auth::update_session_metadata).delete(auth::revoke_session),
        )
        .route(
            "/v1/sellers/{pubky}/listings",
            get(crate::automation::list_seller_listings),
        )
        .route(
            "/v1/listings/{seller}/{listing_id}",
            get(crate::automation::get_seller_listing),
        )
        .route(
            "/v1/sellers/{pubky}/orders",
            get(crate::automation::list_seller_orders),
        )
        .route(
            "/v1/sellers/{pubky}/events",
            get(crate::automation::list_seller_events),
        )
        .route("/v1/listings/sync-many", post(crate::automation::sync_many))
        .route("/v1/webhooks", post(crate::automation::add_webhook))
        .route(
            "/v1/webhooks/{id}/rotate",
            post(crate::automation::rotate_webhook),
        )
        .route(
            "/v1/webhooks/{id}",
            delete(crate::automation::delete_webhook),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::automation::require_automation_rate,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_seller::require_store_seller,
        ))
        .route_layer(middleware::from_fn(auth::require_inventory_capability))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_session,
        ))
        .layer(DefaultBodyLimit::max(64 * 1024));

    let connectors = Router::new()
        .route(
            "/v1/connectors",
            get(crate::connectors::routes::list_connections)
                .post(crate::connectors::routes::start_connect),
        )
        .route(
            "/v1/connectors/resolve",
            post(crate::connectors::routes::resolve_shop),
        )
        .route(
            "/v1/connectors/alerts",
            get(crate::connectors::routes::list_alerts),
        )
        .route(
            "/v1/connectors/alerts/{id}/resolve",
            post(crate::connectors::routes::resolve_alert),
        )
        .route(
            "/v1/connectors/{id}",
            delete(crate::connectors::routes::disconnect),
        )
        .route(
            "/v1/connectors/{id}/credentials",
            put(crate::connectors::routes::put_credentials),
        )
        .route(
            "/v1/connectors/{id}/settings",
            put(crate::connectors::routes::put_settings),
        )
        .route(
            "/v1/connectors/{id}/check",
            get(crate::connectors::routes::check_connection),
        )
        .route(
            "/v1/connectors/{id}/catalog",
            get(crate::connectors::routes::get_catalog),
        )
        .route(
            "/v1/connectors/{id}/mappings",
            get(crate::connectors::routes::get_mappings)
                .put(crate::connectors::routes::put_mappings),
        )
        .route(
            "/v1/connectors/{id}/selection",
            get(crate::connectors::routes::get_selection)
                .put(crate::connectors::routes::put_selection),
        )
        .route(
            "/v1/connectors/{id}/sync",
            get(crate::connectors::routes::get_sync).put(crate::connectors::routes::put_sync),
        )
        .route(
            "/v1/connectors/{id}/sync/listings/{listing_id}",
            put(crate::connectors::routes::put_listing_sync),
        )
        .route(
            "/v1/connectors/{id}/changes",
            get(crate::connectors::routes::list_changes),
        )
        .route(
            "/v1/connectors/{id}/changes/{change_id}/resolve",
            post(crate::connectors::routes::resolve_change),
        )
        .route(
            "/v1/connectors/{id}/woocommerce/keys",
            put(crate::connectors::routes::woocommerce_keys::put_keys),
        )
        .route(
            "/v1/connectors/{id}/pushes",
            get(crate::connectors::routes::list_pushes),
        )
        .route(
            "/v1/connectors/{id}/pushes/{order}/retry",
            post(crate::connectors::routes::retry_push),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_seller::require_store_seller,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_session,
        ))
        .layer(DefaultBodyLimit::max(512 * 1024));

    // Public by nature: authenticity is the provider's signature (launch,
    // webhook) or the single-use connect state (callbacks). These paths are
    // fixed: merchants' provider apps point at them.
    let connector_ingress = Router::new()
        .route(
            "/v1/connectors/webhooks/woocommerce/c/{connection_id}",
            post(crate::connectors::routes::receive_woocommerce_webhook),
        )
        .route(
            "/v1/connectors/shopify/c/{connection_id}/webhooks",
            post(crate::connectors::routes::receive_shopify_webhook),
        )
        .route(
            "/v1/connectors/shopify/c/{connection_id}/launch",
            get(crate::connectors::routes::shopify_launch),
        )
        .route(
            "/v1/connectors/shopify/c/{connection_id}/oauth/callback",
            get(crate::connectors::routes::shopify_callback),
        )
        .route(
            "/v1/connectors/woocommerce/oauth/callback",
            post(crate::connectors::routes::woocommerce_callback),
        )
        .layer(DefaultBodyLimit::max(
            crate::connectors::config::WEBHOOK_BODY_LIMIT,
        ));

    let protected = Router::new()
        .route("/v1/commands", post(execute_command))
        .route("/v1/listings/{aggregate_id}", get(queries::get_listing))
        .route(
            "/v1/listings/{aggregate_id}/bids",
            get(queries::list_listing_bids),
        )
        .route(
            "/v1/sellers/{seller_pubky}/annual-limit",
            get(crate::region_fence::get_annual_limit),
        )
        .route("/v1/drops/{aggregate_id}", get(queries::get_drop))
        .route(
            "/v1/drops/{aggregate_id}/me",
            get(queries::get_drop_ready_check),
        )
        .route("/v1/offers", get(queries::list_offers))
        .route("/v1/orders", get(queries::list_orders))
        .route("/v1/orders/{id}", get(queries::get_order))
        // The two entitled pickup-details reads (§A3/§A4): the ONLY paths
        // that ever open the seal. Both answer `Cache-Control: no-store`;
        // the TraceLayer logs no bodies, so the plaintext cannot reach logs.
        .route(
            "/v1/orders/{id}/pickup-details",
            get(crate::handlers::pickup::get_order_pickup_details),
        )
        .route(
            "/v1/listings/{aggregate_id}/pickup-details",
            get(crate::handlers::pickup::get_listing_pickup_details),
        )
        .route(
            "/v1/orders/{id}/delivery-email",
            get(crate::handlers::digital_manual::get_order_delivery_email),
        )
        .route(
            "/v1/orders/{id}/digital-evidence",
            get(crate::handlers::digital_orders::get_order_digital_evidence),
        )
        .route(
            "/v1/orders/{id}/digital-delivery/{line_index}",
            get(crate::handlers::digital_orders::get_order_digital_delivery),
        )
        .route(
            "/v1/listings/{aggregate_id}/digital-delivery",
            get(crate::handlers::digital::get_listing_digital_delivery),
        )
        .route(
            "/v1/orders/{id}/review-attestation",
            get(queries::get_review_attestation),
        )
        .route(
            "/v1/orders/{id}/review-attestations",
            get(queries::get_review_attestations),
        )
        .route(
            "/v1/sellers/{pubky}/band-consent",
            get(queries::get_band_consent),
        )
        .route("/v1/payments/{id}", get(queries::get_payment))
        .route("/v1/receipts/{id}", get(queries::get_receipt))
        .route(
            "/v1/receipts/{id}/attestation",
            get(queries::get_receipt_attestation),
        )
        .route(
            "/v1/receipts/{id}/edition-attestation",
            get(queries::get_edition_attestation),
        )
        .route("/v1/notifications", get(queries::list_notifications))
        .route("/v1/me/priv-keys", get(crate::priv_keys::get_own_priv_keys))
        .route(
            "/v1/me/priv-keys/release",
            post(crate::priv_keys::release_own_priv_keys),
        )
        .route(
            "/v0/sellers/me/payment-config",
            put(crate::payment_methods::put_payment_config)
                .get(crate::payment_methods::get_own_payment_config),
        )
        .route(
            "/v0/orders/{id}/payment-method",
            post(crate::payment_methods::bind_payment_method),
        )
        .route(
            "/v0/orders/{id}/fiat/mark-paid",
            post(crate::payment_methods::mark_fiat_paid),
        )
        .route(
            "/v0/orders/{id}/fiat/confirm-received",
            post(crate::payment_methods::confirm_fiat_received),
        )
        .route(
            "/v0/orders/{id}/confirm-bitcoin-payment",
            post(crate::bitcoin_review::confirm_bitcoin_payment),
        )
        .route(
            "/v0/orders/{id}/bitcoin/resolve",
            post(crate::bitcoin_review::resolve_bitcoin_payment),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_seller::require_store_seller,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_session,
        ));

    let store_claim = Router::new()
        .route("/v1/store/claim", post(crate::store_claim::claim_store))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_session,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_claim::bound_claim_route_timeout,
        ))
        .layer(DefaultBodyLimit::max(crate::store_claim::CLAIM_BODY_LIMIT));

    Router::new()
        .route("/health", get(health))
        .route("/v1/store", get(crate::store_claim::get_store))
        .route("/ready", get(ready))
        .route(
            "/v1/auth/sessions",
            post(auth::create_session).get(auth::list_sessions),
        )
        .merge(
            Router::new()
                .route(
                    "/v1/auth/grant-session-challenges",
                    post(crate::grant_session::create_challenge),
                )
                .route(
                    "/v1/auth/grant-sessions",
                    post(crate::grant_session::create_grant_session),
                )
                .layer(DefaultBodyLimit::max(
                    crate::grant_session::MAX_REQUEST_BYTES,
                )),
        )
        .route("/v1/auth/grant-flows", post(crate::grant::create_flow))
        .route(
            "/v1/auth/grant-flows/{flow_id}",
            get(crate::grant::get_status),
        )
        .route(
            "/v1/auth/grant-flows/{flow_id}/cancel",
            post(crate::grant::cancel_flow),
        )
        .route(
            "/v1/auth/grant-flows/{flow_id}/result-nonces",
            post(crate::grant::issue_result_nonce),
        )
        .route(
            "/v1/auth/grant-flows/{flow_id}/result-ticket",
            post(crate::grant::result_ticket),
        )
        .route(
            "/v1/auth/grant-flows/{flow_id}/claim",
            post(crate::grant::claim_result),
        )
        // Public: buyers read a seller's available rails before checkout.
        // Booleans only; no payout or contact identifier.
        .route(
            "/v0/sellers/{pubky}/payment-config",
            get(crate::payment_methods::get_payment_config),
        )
        // Public: the sellers with a payment method configured and enabled,
        // for the marketplace filter. Seller keys only; stored config, never
        // Paykit health.
        .route(
            "/v0/payment-methods/{method}/sellers",
            get(crate::payment_methods::get_payment_method_sellers),
        )
        // Public: the stores a buyer may share an address with, and each
        // store's recipient public key. Names no credential.
        .route(
            "/v0/sellers/{pubky}/connector-status",
            get(crate::connectors::routes::connector_status),
        )
        // Public: anyone reads a drop's schedule and redacted stock; clients
        // correct countdowns from the projection's server_time.
        .route(
            "/v0/drops/{seller_pubky}/{drop_id}",
            get(queries::get_public_drop),
        )
        // Public: the stock state of one listing (available, reserved or
        // sold) and the server time, so a viewer without a session still sees
        // another buyer's hold. State only; per-client rate limited.
        .route(
            "/v0/listings/{seller_pubky}/{listing_id}/availability",
            get(queries::get_public_listing_availability),
        )
        // Public: address autocomplete over OpenStreetMap data. The query is
        // a POST body, never logged, and never bound to a session.
        .route("/v0/address/suggest", post(crate::address_search::suggest))
        // Public: PayPal's IPN callback. Unauthenticated by nature;
        // authenticity is the postback, authorization is the match against
        // the seller's configured email and the exact order total.
        .route("/v0/paypal/ipn", post(crate::payment_methods::paypal_ipn))
        .merge(protected)
        .merge(store_claim)
        .merge(inventory)
        .merge(automation)
        .merge(connectors)
        .merge(connector_ingress)
}

/// The layers every route shares, applied once all of them are mounted,
/// however they were (routed in place, merged or nested): the single-seller
/// guard against routes missing from `store_seller::ROUTES`, CORS and
/// request logging.
pub fn serve(routes: Router<AppState>, state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(state.config.allowed_origins.clone())
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
        ])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::HeaderName::from_static("idempotency-key"),
        ]);
    routes
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            crate::store_seller::refuse_unlisted_routes,
        ))
        .layer(cors)
        .layer(middleware::map_response(expose_retry_after))
        .layer(middleware::from_fn(log_request))
        .with_state(state)
}

/// Lets allowed browser origins read `Retry-After` on a `429`. tower-http's
/// `expose_headers` would send the header to every origin, so it is added
/// only where the CORS layer already allowed the origin.
async fn expose_retry_after(mut response: Response) -> Response {
    if response
        .headers()
        .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    {
        response.headers_mut().insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            header::HeaderValue::from_static("retry-after"),
        );
    }
    response
}

async fn log_request(request: axum::extract::Request, next: middleware::Next) -> Response {
    let started = Instant::now();
    let method = request.method().to_string();
    let route = logging::route_template(&request).to_string();
    let response = next.run(request).await;
    let latency_ms = started.elapsed().as_millis() as u64;
    logging::log_http_request(&method, &route, &response, latency_ms);
    response
}

/// Public health/capability surface. `pickup_available` tells clients
/// whether local pickup can be used on this deployment (the sealing key is
/// configured AND sandbox payments are disabled, §A7); clients hide the
/// pickup option everywhere when it is off.
async fn health(State(state): State<AppState>) -> Json<Value> {
    let active = match state.store.refresh(&state.pool, false).await {
        Ok(active) => active,
        Err(error) => {
            tracing::error!(error = %error, "store health refresh failed");
            state.store.active()
        }
    };
    let store = match &active {
        crate::store_seller::Active::Off => json!({ "mode": "marketplace", "seller": null }),
        crate::store_seller::Active::Unclaimed => {
            json!({ "mode": "single_seller", "state": "unclaimed", "seller": null })
        }
        crate::store_seller::Active::Claimed(seller) => {
            if state.config.store_mode.is_claim_mode() {
                json!({ "mode": "single_seller", "state": "claimed", "seller": seller })
            } else {
                json!({ "mode": "single_seller", "seller": seller })
            }
        }
    };
    let (bitcoin_offer_available, age_seconds) = state
        .payment_availability
        .rail_snapshot(state.clock.now())
        .await;
    let capabilities = crate::capabilities::ServiceCapabilities::resolve(
        &state.config.store_mode,
        &active,
        &state.config,
    );
    let mut body = json!({
        "status": "ok",
        "offer_checkout": true,
        "shipping_zones": true,
        "pickup_available": state.pickup_available(),
        "digital_delivery_available": state.digital_delivery_available(),
        "digital_delivery_max_bytes": state.config.digital_delivery_max_bytes,
        "priv_keys_available": state.priv_keys.is_some(),
        "payment_confirmation": state.config.payment_confirmation.as_str(),
        "digital_release": state.config.digital_release.as_str(),
        "commit": build_commit(),
        "paykit_rail": {
            "bitcoin_offer_available": bitcoin_offer_available,
            "age_seconds": age_seconds,
        },
        "store": store,
        "homeserver_resolution": state.homeserver.as_ref().and_then(|homeserver| homeserver.resolution()),
        "listing_moderation": if state.listing_moderation.is_some() { "on" } else { "off" },
        "fx_source": {
            "provider": state.config.fx_feed_provider.as_str(),
            "pinned": state.config.fx_feed_pinned(),
            "currencies": state
                .config
                .fx_supported_fiat
                .iter()
                .copied()
                .map(marketplace_domain::currency::Currency::code)
                .collect::<Vec<_>>(),
        },
        "capabilities": capabilities,
    });
    // Present only while the USDT flag is on, so the body is byte-identical
    // to a build without USDT otherwise. The Shop reads exactly this key.
    if state.config.usdt_payments_enabled {
        body["usdt_payments"] = json!({ "available": true });
    }
    // Present only while connectors are enabled, for the same reason.
    if let Some(connectors) = &state.connectors {
        body["connectors"] = json!({
            "available": true,
            "providers": connectors
                .providers
                .kinds()
                .into_iter()
                .map(|kind| kind.as_str())
                .collect::<Vec<_>>(),
        });
    }
    Json(body)
}

const COMMIT_UNKNOWN: &str = "unknown";
const COMMIT_SHORT_LEN: usize = 12;

/// Short git SHA of the running build, from the `GIT_COMMIT` env the image
/// build bakes in. Anything that is not a hex SHA reports `unknown`, so the
/// public `/health` body can never echo an arbitrary env value.
pub(crate) fn build_commit() -> &'static str {
    static COMMIT: OnceLock<String> = OnceLock::new();
    COMMIT.get_or_init(|| short_commit(std::env::var("GIT_COMMIT").ok().as_deref()))
}

fn short_commit(raw: Option<&str>) -> String {
    match raw.map(str::trim) {
        Some(sha) if sha.len() >= 7 && sha.bytes().all(|b| b.is_ascii_hexdigit()) => {
            sha[..sha.len().min(COMMIT_SHORT_LEN)].to_ascii_lowercase()
        }
        _ => COMMIT_UNKNOWN.to_string(),
    }
}

const READY_RETENTION_PG_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(200);
const READY_RETENTION_OUTER_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(300);

async fn ready(State(state): State<AppState>) -> Response {
    if let Err(error) = sqlx::query("SELECT 1").execute(&state.pool).await {
        tracing::error!(error = %error, "readiness probe failed");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "unavailable" })),
        )
            .into_response();
    }
    let mut warnings: Vec<&'static str> = Vec::new();
    if let Some(audit) = &state.refusal_audit {
        if !audit.is_ready() {
            tracing::warn!(
                metric = "refusal_audit_ready",
                value = 0_u64,
                "refusal audit writer is not ready; readiness remains ok"
            );
            warnings.push("refusal_audit_not_ready");
        }
    }
    match crate::handlers::digital_manual::overdue_delivery_emails_bounded(
        &state.pool,
        state.clock.now(),
        state.config.buyer_email_retention_days,
        state.config.buyer_email_unpaid_retention_days,
        READY_RETENTION_PG_TIMEOUT,
        READY_RETENTION_OUTER_TIMEOUT,
    )
    .await
    {
        Ok(0) => {}
        Ok(overdue) => {
            tracing::warn!(
                metric = "delivery_email_purge_overdue_total",
                value = overdue,
                "buyer delivery emails are past their retention; readiness remains ok"
            );
            warnings.push("delivery_email_purge_overdue");
        }
        Err(error) => {
            tracing::warn!(
                error = %error,
                "delivery email retention check failed; readiness remains ok"
            );
            warnings.push("delivery_email_purge_check_failed");
        }
    }
    let body = if warnings.is_empty() {
        json!({ "status": "ready" })
    } else {
        json!({ "status": "ready", "warnings": warnings })
    };
    (StatusCode::OK, Json(body)).into_response()
}

async fn execute_command(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    headers: axum::http::HeaderMap,
    Json(raw): Json<Value>,
) -> Response {
    let edge = crate::digital_region::EdgeContext::from_headers(
        &headers,
        &state.config.client_country_header,
    );
    match executor::execute_with_edge(&state, &actor.0, &raw, &edge).await {
        Ok((status, body)) => match crate::reserve_secrecy::guard_command_result(&actor.0, body) {
            Ok(body) => (status, Json(body)).into_response(),
            Err(body) => (StatusCode::INTERNAL_SERVER_ERROR, Json(body)).into_response(),
        },
        Err(error) => {
            tracing::error!(error = %error, "command execution failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "ok": false,
                    "error": { "code": "INTERNAL", "message": "The command could not be processed." },
                })),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod commit_tests {
    use super::short_commit;

    #[test]
    fn full_sha_is_shortened_and_lowercased() {
        assert_eq!(
            short_commit(Some("2F844C1084C432D8DD6D7E66C320DCAEEB9EB02E")),
            "2f844c1084c4"
        );
    }

    #[test]
    fn short_sha_is_kept_and_whitespace_trimmed() {
        assert_eq!(short_commit(Some(" 2f844c1\n")), "2f844c1");
    }

    #[test]
    fn missing_empty_or_non_hex_values_are_unknown() {
        for raw in [
            None,
            Some(""),
            Some("abc12"),
            Some("not-a-sha-at-all"),
            Some("2f844c1 internal-host.example"),
        ] {
            assert_eq!(short_commit(raw), "unknown", "{raw:?}");
        }
    }
}
