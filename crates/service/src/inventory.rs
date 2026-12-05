//! Phase 6 Wave 1 listing-total inventory authority.
//!
//! A listing that sells one variant is adjusted as a listing total, and an
//! optional variant on that request is only a seller-record lookup assertion,
//! accepted when exactly one variant is enabled. A listing whose record has
//! two or more enabled variants tracks stock per variant
//! (`listing_variant_inventory`): its adjustment names the variant, which is
//! resolved against the registered variant rows, and moves that variant's
//! stock. Stock mutation, event append, external-reference persistence, and
//! immutable idempotent result storage share one PostgreSQL transaction.

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{Path, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, Utc};
use schemars::{schema_for, JsonSchema};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::auth::AuthSession;
use crate::clock::MAX_BUCKET_TIMESTAMP_AHEAD;
use crate::homeserver::HomeserverRawFetchOutcome;
use crate::variant_stock::{self, VariantRow};
use crate::AppState;

pub const MAX_INVENTORY_BODY_BYTES: usize = 4096;
pub const DEFAULT_AUTHENTICATED_RATE_PER_MINUTE: u32 = 120;
pub const DEFAULT_ANONYMOUS_RATE_PER_MINUTE: u32 = 20;
pub const DEFAULT_RATE_BURST_MULTIPLIER: u32 = 2;
/// At most this many distinct changed-body hashes are retained for one
/// successful seller/idempotency-key pair.
pub const MAX_CONFLICT_EVIDENCE_PER_IDEMPOTENCY_KEY: i64 = 16;

const MAX_RATE_PER_MINUTE: u32 = 10_000;
const MAX_BURST_MULTIPLIER: u32 = 10;
const MAX_LISTING_ID_BYTES: usize = 128;
const MAX_VARIANT_VALUE_BYTES: usize = 128;
const MAX_EXTERNAL_CHANNEL_BYTES: usize = 32;
const MAX_EXTERNAL_ID_BYTES: usize = 128;
const MAX_ABSOLUTE_DELTA: i64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InventoryRateConfig {
    pub authenticated_per_minute: u32,
    pub anonymous_per_minute: u32,
    pub burst_multiplier: u32,
}

impl InventoryRateConfig {
    fn from_values(
        authenticated: Option<&str>,
        anonymous: Option<&str>,
        burst: Option<&str>,
    ) -> anyhow::Result<Self> {
        let authenticated_per_minute = parse_bounded_u32(
            "INVENTORY_AUTHENTICATED_RATE_LIMIT_PER_MINUTE",
            authenticated,
            DEFAULT_AUTHENTICATED_RATE_PER_MINUTE,
            1,
            MAX_RATE_PER_MINUTE,
        )?;
        let anonymous_per_minute = parse_bounded_u32(
            "INVENTORY_ANONYMOUS_RATE_LIMIT_PER_MINUTE",
            anonymous,
            DEFAULT_ANONYMOUS_RATE_PER_MINUTE,
            1,
            MAX_RATE_PER_MINUTE,
        )?;
        let burst_multiplier = parse_bounded_u32(
            "INVENTORY_RATE_LIMIT_BURST_MULTIPLIER",
            burst,
            DEFAULT_RATE_BURST_MULTIPLIER,
            1,
            MAX_BURST_MULTIPLIER,
        )?;
        let capacity = authenticated_per_minute
            .checked_mul(burst_multiplier)
            .ok_or_else(|| anyhow::anyhow!("inventory rate-limit capacity overflows"))?;
        if capacity > 20_000 {
            anyhow::bail!("inventory authenticated burst capacity must not exceed 20000");
        }
        Ok(Self {
            authenticated_per_minute,
            anonymous_per_minute,
            burst_multiplier,
        })
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let authenticated = std::env::var("INVENTORY_AUTHENTICATED_RATE_LIMIT_PER_MINUTE").ok();
        let anonymous = std::env::var("INVENTORY_ANONYMOUS_RATE_LIMIT_PER_MINUTE").ok();
        let burst = std::env::var("INVENTORY_RATE_LIMIT_BURST_MULTIPLIER").ok();
        Self::from_values(
            authenticated.as_deref(),
            anonymous.as_deref(),
            burst.as_deref(),
        )
    }
}

/// Production startup hook: invalid inventory rate settings stop the service
/// before it listens. Handlers also parse the same settings so there is only
/// one parser and no hidden configuration path.
pub fn validate_rate_config_from_env() -> anyhow::Result<()> {
    InventoryRateConfig::from_env().map(|_| ())
}

fn parse_bounded_u32(
    name: &str,
    raw: Option<&str>,
    default: u32,
    minimum: u32,
    maximum: u32,
) -> anyhow::Result<u32> {
    let value = match raw {
        None => default,
        Some(raw) => raw
            .parse::<u32>()
            .map_err(|_| anyhow::anyhow!("{name} must be an integer"))?,
    };
    if !(minimum..=maximum).contains(&value) {
        anyhow::bail!("{name} must be between {minimum} and {maximum}");
    }
    Ok(value)
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InventoryAdjustRequest {
    #[schemars(range(min = 1, max = 1))]
    pub schema_version: u8,
    #[schemars(regex(pattern = r"^inventory\.adjust$"))]
    pub kind: String,
    #[schemars(length(min = 1, max = 256))]
    pub aggregate_id: String,
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9_.-]+$"))]
    pub listing_id: String,
    #[schemars(range(min = 1))]
    pub expected_revision: i64,
    #[schemars(range(min = -1000000, max = 1000000))]
    pub delta: i64,
    #[schemars(regex(
        pattern = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"
    ))]
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<VariantAssertion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<ExternalReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VariantAssertion {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9_.-]+$"))]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 128))]
    pub sku: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExternalReference {
    #[schemars(
        length(min = 1, max = 32),
        regex(pattern = r"^[a-z0-9][a-z0-9._-]{0,31}$")
    )]
    pub channel: String,
    #[schemars(length(min = 1, max = 128))]
    pub external_id: String,
}

#[derive(Debug)]
struct ValidatedAdjustRequest {
    wire: InventoryAdjustRequest,
    idempotency_key: Uuid,
    request_hash: String,
}

#[derive(Debug, Serialize, JsonSchema)]
struct ListingTotalView {
    #[schemars(range(min = 0))]
    total: i64,
    #[schemars(range(min = 0))]
    available: i64,
    #[schemars(range(min = 0))]
    reserved: i64,
    #[schemars(range(min = 0))]
    sold: i64,
}

/// `listing_total` for a listing that sells one variant (the numbers are the
/// listing's). `variant` for a listing that tracks stock per variant: the
/// numbers are the addressed variant's, `variant_id` names it, and
/// `listing_total` carries the listing's sums.
#[derive(Debug, Serialize, JsonSchema)]
struct StockView {
    #[schemars(regex(pattern = r"^(listing_total|variant)$"))]
    authority: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9_.-]+$"))]
    variant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sku: Option<String>,
    #[schemars(range(min = 0))]
    total: i64,
    #[schemars(range(min = 0))]
    available: i64,
    #[schemars(range(min = 0))]
    reserved: i64,
    #[schemars(range(min = 0))]
    sold: i64,
    /// Present and true when the stock is made to order: it sells without a
    /// count, `available` is 0 and units join `total` as buyers claim them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    made_to_order: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    listing_total: Option<ListingTotalView>,
}

/// One variant row of a listing that tracks stock per variant.
#[derive(Debug, Serialize, JsonSchema)]
struct VariantStockView {
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9_.-]+$"))]
    variant_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    sku: Option<String>,
    enabled: bool,
    #[schemars(range(min = 0))]
    total: i64,
    #[schemars(range(min = 0))]
    available: i64,
    #[schemars(range(min = 0))]
    reserved: i64,
    #[schemars(range(min = 0))]
    sold: i64,
    sold_out: bool,
    /// Present and true when the variant is made to order (never sold out).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    made_to_order: bool,
}

#[derive(Debug, Serialize)]
struct AdjustmentResult {
    aggregate_id: String,
    listing_id: String,
    server_revision: i64,
    event_id: Uuid,
    stock: StockView,
}

#[derive(Debug, Serialize)]
struct SuccessEnvelope {
    schema_version: u8,
    ok: bool,
    result: AdjustmentResult,
}

#[derive(Debug, Serialize, JsonSchema)]
struct InventoryProjection {
    #[schemars(range(min = 1, max = 1))]
    schema_version: u8,
    #[schemars(regex(pattern = r"^inventory_projection$"))]
    kind: &'static str,
    #[schemars(length(min = 1, max = 256))]
    aggregate_id: String,
    #[schemars(length(min = 52, max = 52))]
    seller_pubky: String,
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9_.-]+$"))]
    listing_id: String,
    #[schemars(range(min = 1))]
    server_revision: i64,
    stock: StockView,
    /// Present only for a listing that tracks stock per variant.
    #[serde(skip_serializing_if = "Option::is_none")]
    variants: Option<Vec<VariantStockView>>,
}

#[derive(Debug, sqlx::FromRow)]
struct LockedListing {
    seller_pubky: String,
    listing_id: String,
    listing_revision: i64,
    server_revision: i64,
    total: i64,
    available: i64,
    reserved: i64,
    sold: i64,
    made_to_order: bool,
}

#[derive(Debug)]
struct ValidatedVariantRecordBinding {
    seller_pubky: String,
    listing_id: String,
    listing_revision: i64,
    raw_sha256: [u8; 32],
}

#[derive(Debug)]
enum StoredAdjustment {
    Missing,
    Exact(String),
    Conflict,
}

impl StockView {
    fn new(total: i64, available: i64, reserved: i64, sold: i64, made_to_order: bool) -> Self {
        Self {
            authority: "listing_total",
            variant_id: None,
            sku: None,
            total,
            available,
            reserved,
            sold,
            made_to_order,
            listing_total: None,
        }
    }

    fn for_variant(
        variant_id: String,
        sku: Option<String>,
        variant: (i64, i64, i64, i64),
        listing: (i64, i64, i64, i64),
    ) -> Self {
        Self {
            authority: "variant",
            variant_id: Some(variant_id),
            sku,
            total: variant.0,
            available: variant.1,
            reserved: variant.2,
            sold: variant.3,
            made_to_order: false,
            listing_total: Some(ListingTotalView {
                total: listing.0,
                available: listing.1,
                reserved: listing.2,
                sold: listing.3,
            }),
        }
    }
}

impl VariantStockView {
    fn from_row(row: &VariantRow) -> Self {
        Self {
            variant_id: row.variant_id.clone(),
            sku: row.sku.clone(),
            enabled: row.enabled,
            total: row.total_quantity,
            available: row.available_quantity,
            reserved: row.reserved_quantity,
            sold: row.sold_quantity,
            sold_out: !row.orderable(),
            made_to_order: row.made_to_order,
        }
    }
}

/// Why a variant-addressed adjustment found no row to move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdjustTargetError {
    Required,
    Mismatch,
}

impl AdjustTargetError {
    fn response(self) -> Response {
        match self {
            AdjustTargetError::Required => inventory_error(
                StatusCode::CONFLICT,
                "variant_required",
                "The listing tracks stock per variant; name the variant to adjust.",
                None,
            ),
            AdjustTargetError::Mismatch => inventory_error(
                StatusCode::CONFLICT,
                "variant_assertion_mismatch",
                "The variant assertion does not match a variant of the listing.",
                None,
            ),
        }
    }
}

/// The variant row a variant-addressed adjustment moves, from the registered
/// rows of a listing that tracks stock per variant. A request that names no
/// variant is refused, as is one whose id and sku name different rows or no
/// row.
fn adjust_target<'a>(
    rows: &'a [VariantRow],
    assertion: Option<&VariantAssertion>,
) -> Result<&'a VariantRow, AdjustTargetError> {
    let assertion = assertion.ok_or(AdjustTargetError::Required)?;
    let mut matches = rows.iter().filter(|row| {
        assertion
            .id
            .as_deref()
            .is_none_or(|id| row.variant_id == id)
            && assertion
                .sku
                .as_deref()
                .is_none_or(|sku| row.sku.as_deref() == Some(sku))
    });
    match (matches.next(), matches.next()) {
        (Some(row), None) => Ok(row),
        _ => Err(AdjustTargetError::Mismatch),
    }
}

fn inventory_error(
    status: StatusCode,
    code: &'static str,
    message: &'static str,
    current_revision: Option<i64>,
) -> Response {
    let mut error = serde_json::Map::new();
    error.insert("code".to_string(), json!(code));
    error.insert("message".to_string(), json!(message));
    if let Some(revision) = current_revision {
        error.insert("current_revision".to_string(), json!(revision));
    }
    (
        status,
        Json(json!({
            "schema_version": 1,
            "ok": false,
            "error": Value::Object(error),
        })),
    )
        .into_response()
}

fn invalid_request() -> Response {
    inventory_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_request",
        "The inventory request is invalid.",
        None,
    )
}

fn internal_error() -> Response {
    // Deliberately omit the database error: PostgreSQL diagnostics can echo
    // bound attacker-controlled values.
    tracing::error!("inventory database operation failed");
    inventory_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal",
        "The inventory request could not be processed.",
        None,
    )
}

fn capability_error() -> Response {
    inventory_error(
        StatusCode::FORBIDDEN,
        "capability_required",
        "The session grant does not authorize inventory access.",
        None,
    )
}

fn validate_request(bytes: &[u8]) -> Result<ValidatedAdjustRequest, ()> {
    if bytes.is_empty() || bytes.len() > MAX_INVENTORY_BODY_BYTES {
        return Err(());
    }
    let wire: InventoryAdjustRequest = serde_json::from_slice(bytes).map_err(|_| ())?;
    if wire.schema_version != 1
        || wire.kind != "inventory.adjust"
        || wire.aggregate_id.is_empty()
        || !valid_bounded_id(&wire.listing_id, MAX_LISTING_ID_BYTES)
        || wire.aggregate_id.len() > 256
        || wire.expected_revision < 1
        || wire.delta == 0
        || wire.delta.unsigned_abs() > MAX_ABSOLUTE_DELTA as u64
    {
        return Err(());
    }
    let idempotency_key = parse_strict_idempotency_uuid(&wire.idempotency_key)?;
    if let Some(variant) = &wire.variant {
        if variant.id.is_none() && variant.sku.is_none() {
            return Err(());
        }
        if variant
            .id
            .as_deref()
            .is_some_and(|value| !valid_bounded_id(value, MAX_VARIANT_VALUE_BYTES))
            || variant
                .sku
                .as_deref()
                .is_some_and(|value| !valid_printable(value, MAX_VARIANT_VALUE_BYTES))
        {
            return Err(());
        }
    }
    if let Some(reference) = &wire.external_ref {
        if !valid_channel(&reference.channel)
            || !valid_printable(&reference.external_id, MAX_EXTERNAL_ID_BYTES)
        {
            return Err(());
        }
    }
    let canonical = serde_json_canonicalizer::to_vec(&wire).map_err(|_| ())?;
    let request_hash = hex::encode(Sha256::digest(canonical));
    Ok(ValidatedAdjustRequest {
        wire,
        idempotency_key,
        request_hash,
    })
}

fn parse_strict_idempotency_uuid(value: &str) -> Result<Uuid, ()> {
    let bytes = value.as_bytes();
    if bytes.len() != 36
        || bytes.iter().enumerate().any(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte != b'-',
            _ => !byte.is_ascii_hexdigit(),
        })
        || !matches!(bytes[14], b'1'..=b'8')
        || !matches!(bytes[19], b'8' | b'9' | b'a' | b'A' | b'b' | b'B')
    {
        return Err(());
    }
    Uuid::parse_str(value).map_err(|_| ())
}

fn valid_bounded_id(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn valid_printable(value: &str, maximum: usize) -> bool {
    !value.is_empty() && value.len() <= maximum && !value.chars().any(char::is_control)
}

fn valid_channel(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_EXTERNAL_CHANNEL_BYTES
        && (value.as_bytes()[0].is_ascii_lowercase() || value.as_bytes()[0].is_ascii_digit())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

async fn consume_rate(
    tx: &mut Transaction<'_, Postgres>,
    session: &AuthSession,
    endpoint_class: &'static str,
    now: DateTime<Utc>,
    config: InventoryRateConfig,
) -> Result<bool, sqlx::Error> {
    let capacity = f64::from(config.authenticated_per_minute * config.burst_multiplier);
    let refill_per_second = f64::from(config.authenticated_per_minute) / 60.0;
    // One bucket per seller and class, shared by all of the seller's
    // sessions. The row lock is held until the caller's transaction ends, so
    // a seller's concurrent requests serialize here before any listing lock.
    // Requests can reach the row in a different order than they sampled the
    // clock, so `updated_at` only moves forward: a request with an older
    // `now` spends a token without crediting refill or rewinding the bucket.
    // Only a stored timestamp more than `MAX_BUCKET_TIMESTAMP_AHEAD` past
    // `now` (`$6`) is implausible; it counts as `now`, so no refill is
    // credited and the write resets it.
    let implausible_after = now + MAX_BUCKET_TIMESTAMP_AHEAD;
    let remaining: Option<f64> = sqlx::query_scalar(
        "INSERT INTO inventory_actor_rate_limits \
             (actor_pubky, endpoint_class, tokens, updated_at) \
         VALUES ($1, $2, $3 - 1, $4) \
         ON CONFLICT (actor_pubky, endpoint_class) DO UPDATE SET \
             tokens = LEAST($3, inventory_actor_rate_limits.tokens + \
                 GREATEST(EXTRACT(EPOCH FROM ($4 - \
                     CASE WHEN inventory_actor_rate_limits.updated_at > $6 THEN $4 \
                          ELSE inventory_actor_rate_limits.updated_at END)), 0) * $5) - 1, \
             updated_at = GREATEST($4, \
                 CASE WHEN inventory_actor_rate_limits.updated_at > $6 THEN $4 \
                      ELSE inventory_actor_rate_limits.updated_at END) \
         WHERE LEAST($3, inventory_actor_rate_limits.tokens + \
                 GREATEST(EXTRACT(EPOCH FROM ($4 - \
                     CASE WHEN inventory_actor_rate_limits.updated_at > $6 THEN $4 \
                          ELSE inventory_actor_rate_limits.updated_at END)), 0) * $5) >= 1 \
         RETURNING tokens",
    )
    .bind(&session.actor.0)
    .bind(endpoint_class)
    .bind(capacity)
    .bind(now)
    .bind(refill_per_second)
    .bind(implausible_after)
    .fetch_optional(&mut **tx)
    .await?;
    if remaining.is_none() {
        // A refused request writes nothing unless the stored timestamp is
        // implausible; then it resets it to `now` and credits no refill.
        sqlx::query(
            "UPDATE inventory_actor_rate_limits SET updated_at = $3, tokens = LEAST($5, tokens) \
             WHERE actor_pubky = $1 AND endpoint_class = $2 AND updated_at > $4",
        )
        .bind(&session.actor.0)
        .bind(endpoint_class)
        .bind(now)
        .bind(implausible_after)
        .bind(capacity)
        .execute(&mut **tx)
        .await?;
    }
    Ok(remaining.is_some())
}

fn rate_limited(endpoint_class: &'static str) -> Response {
    let mut response = inventory_error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "The inventory request rate limit was reached.",
        None,
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    let body = json!({
        "schema_version": 1,
        "ok": false,
        "error": {
            "code": "rate_limited",
            "message": "The inventory request rate limit was reached.",
            "limit_class": endpoint_class,
        }
    });
    *response.body_mut() = axum::body::Body::from(
        serde_json::to_vec(&body).expect("static rate-limit body serializes"),
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

async fn finish_without_mutation(tx: Transaction<'_, Postgres>, response: Response) -> Response {
    match tx.commit().await {
        Ok(()) => response,
        Err(_) => internal_error(),
    }
}

async fn classify_stored_adjustment(
    tx: &mut Transaction<'_, Postgres>,
    session: &AuthSession,
    request: &ValidatedAdjustRequest,
    observed_at: DateTime<Utc>,
) -> Result<StoredAdjustment, sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6341))")
        .bind(format!("{}:{}", session.actor.0, request.idempotency_key))
        .execute(&mut **tx)
        .await?;

    let stored: Option<(String, String, String)> = sqlx::query_as(
        "SELECT request_hash, result_json, aggregate_id \
         FROM inventory_adjustment_results \
         WHERE seller_pubky = $1 AND idempotency_key = $2",
    )
    .bind(&session.actor.0)
    .bind(request.idempotency_key)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((original_hash, result_json, original_aggregate)) = stored else {
        return Ok(StoredAdjustment::Missing);
    };
    if original_hash == request.request_hash {
        return Ok(StoredAdjustment::Exact(result_json));
    }

    // The unique index has seller/key as its leftmost prefix, so this bounded
    // count remains indexable. Migration 0034 independently enforces the same
    // cap for writers outside this application path.
    sqlx::query(
        "INSERT INTO inventory_adjustment_conflicts \
             (seller_pubky, idempotency_key, aggregate_id, original_request_hash, \
              conflicting_request_hash, observed_at) \
         SELECT $1, $2, $3, $4, $5, $6 \
         WHERE ( \
             SELECT COUNT(*) FROM inventory_adjustment_conflicts \
             WHERE seller_pubky = $1 AND idempotency_key = $2 \
         ) < $7 \
         ON CONFLICT (seller_pubky, idempotency_key, conflicting_request_hash) DO NOTHING",
    )
    .bind(&session.actor.0)
    .bind(request.idempotency_key)
    .bind(original_aggregate)
    .bind(original_hash)
    .bind(&request.request_hash)
    .bind(observed_at)
    .bind(MAX_CONFLICT_EVIDENCE_PER_IDEMPOTENCY_KEY)
    .execute(&mut **tx)
    .await?;
    Ok(StoredAdjustment::Conflict)
}

async fn continue_or_finish_stored<'a>(
    tx: Transaction<'a, Postgres>,
    stored: StoredAdjustment,
) -> Result<Transaction<'a, Postgres>, Response> {
    match stored {
        StoredAdjustment::Missing => Ok(tx),
        StoredAdjustment::Exact(result_json) => {
            let response: Value = match serde_json::from_str(&result_json) {
                Ok(response) => response,
                Err(_) => return Err(internal_error()),
            };
            Err(finish_without_mutation(tx, (StatusCode::OK, Json(response)).into_response()).await)
        }
        StoredAdjustment::Conflict => Err(finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "idempotency_conflict",
                "The idempotency key was already used with different input.",
                None,
            ),
        )
        .await),
    }
}

pub async fn adjust_inventory(
    State(state): State<AppState>,
    Extension(session): Extension<AuthSession>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    adjust_inventory_for(&state, &session, body, true).await
}

/// Atomic connector catalog-poll fence validated inside the inventory mutation
/// transaction BEFORE locking `listings` (strict lock order:
/// `connector_connections -> connector_variant_map -> listings ->
/// listing_variant_inventory`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogStockFence {
    pub connection_id: Uuid,
    pub walk_generation: i64,
    pub mapping_id: Uuid,
    pub stock_epoch: i64,
    /// Cumulative `listings.server_revision` bumps performed by webhooks on
    /// this exact mapping at the moment the catalog fence snapshot was taken.
    /// Rebase is permitted only when every intervening `server_revision`
    /// increment matches an equal increment in `webhook_revision_bumps` so
    /// unrelated seller/order/sibling-variant edits are never overwritten.
    pub webhook_revision_bumps: i64,
    pub listing_id: String,
    pub variant_id: String,
    /// Conservative lower-bound timestamp captured BEFORE the provider HTTP
    /// catalog read (`list_catalog` / `fetch_product`) started, stamped onto
    /// `connector_variant_map.last_catalog_observed_at` when the catalog stock
    /// observation commits so delayed frozen webhooks from before this read
    /// cannot overwrite newer catalog stock.
    pub observed_at: DateTime<Utc>,
    /// Strictly monotonic sequence value drawn BEFORE the provider HTTP catalog
    /// read from the shared `connector_inbound_events_arrival_seq_seq` sequence
    /// (`> 0` in production), totally ordering webhooks and catalog reads even
    /// under equal timestamps or clock skew.
    pub observed_seq: i64,
}

/// Atomic inbound-webhook fence validated inside the inventory mutation
/// transaction BEFORE locking `listings`: share-locks `connector_connections`
/// (`connected` or `needs_attention`), exclusive-locks the exact
/// `connector_variant_map` row (`id` when provided, plus `connection_id,
/// listing_id, variant_id, provider_product_id, provider_variant_id`), and
/// atomically bumps `stock_epoch = stock_epoch + 1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookStockFence {
    pub connection_id: Uuid,
    pub mapping_id: Option<Uuid>,
    pub listing_id: String,
    pub variant_id: String,
    pub provider_product_id: String,
    pub provider_variant_id: String,
    /// Monotonic `(received_at, arrival_seq)` watermark from
    /// `connector_inbound_events` so a delayed retry of an older absolute-stock
    /// or made-to-order webhook cannot overwrite a newer authoritative webhook
    /// even when two webhooks share the exact same `received_at` timestamp.
    pub event_order: Option<(chrono::DateTime<chrono::Utc>, i64)>,
}

/// Connector stock-write fence enforced atomically inside inventory mutation
/// transactions before locking `listings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectorStockFence {
    Catalog(CatalogStockFence),
    Webhook(WebhookStockFence),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectorFenceOutcome {
    Valid,
    CatalogStale,
    CatalogRebaseRequired,
    RevisionConflict,
    MappingStale,
    WebhookSuperseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingMappingStamp {
    Webhook {
        mapping_id: Uuid,
        received_at: Option<chrono::DateTime<chrono::Utc>>,
        arrival_seq: Option<i64>,
    },
    Catalog {
        mapping_id: Uuid,
        observed_at: chrono::DateTime<chrono::Utc>,
        observed_seq: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectorFenceCheck {
    Valid(Option<PendingMappingStamp>),
    CatalogStale,
    CatalogRebaseRequired { live_webhook_revision_bumps: i64 },
    MappingStale,
    WebhookSuperseded,
}

/// Returns `true` when an already-stamped catalog observation on
/// `connector_variant_map` is strictly newer than `(observed_at, observed_seq)`.
///
/// Whenever both sides carry positive shared sequence numbers (`> 0`), the
/// shared PostgreSQL sequence is the sole authoritative order (wall-clock
/// timestamps never override it under clock skew).
pub(crate) fn catalog_superseded_by_catalog(
    last_catalog_observed_at: Option<DateTime<Utc>>,
    last_catalog_observed_seq: i64,
    observed_at: DateTime<Utc>,
    observed_seq: i64,
) -> bool {
    if last_catalog_observed_seq > 0 && observed_seq > 0 {
        last_catalog_observed_seq > observed_seq
    } else {
        last_catalog_observed_at.is_some_and(|obs| obs > observed_at)
    }
}

/// Returns `true` when an already-applied webhook on `connector_variant_map` is
/// strictly newer than this catalog read's `(observed_at, observed_seq)`.
///
/// Whenever both sides carry positive shared sequence numbers (`> 0`), the
/// shared PostgreSQL sequence is the sole authoritative order so clock skew
/// on an older webhook can never veto a newer catalog read. Evaluated
/// unconditionally BEFORE comparing `stock_epoch` so rebasing onto a newer
/// webhook's `stock_epoch` can never bypass webhook freshness (closing rebase
/// epoch ABA across listing stock, variant stock, made-to-order switches, and
/// zero-delta catalog observations).
pub(crate) fn catalog_superseded_by_webhook(
    last_webhook_received_at: Option<DateTime<Utc>>,
    last_webhook_arrival_seq: Option<i64>,
    observed_at: DateTime<Utc>,
    observed_seq: i64,
) -> bool {
    match last_webhook_arrival_seq {
        Some(wh_seq) if wh_seq > 0 && observed_seq > 0 => wh_seq > observed_seq,
        _ => last_webhook_received_at.is_some_and(|wh_at| wh_at > observed_at),
    }
}

/// Returns `true` when the mapping's latest applied webhook is strictly older
/// than this catalog read's `(observed_at, observed_seq)`.
///
/// Uses the shared positive sequence as sole authoritative order when both
/// sides carry positive sequences, falling back to timestamps only when
/// sequence information is unavailable.
pub(crate) fn webhook_strictly_older_than_catalog(
    last_webhook_received_at: Option<DateTime<Utc>>,
    last_webhook_arrival_seq: Option<i64>,
    observed_at: DateTime<Utc>,
    observed_seq: i64,
) -> bool {
    match (last_webhook_received_at, last_webhook_arrival_seq) {
        (_, Some(wh_seq)) if wh_seq > 0 && observed_seq > 0 => wh_seq < observed_seq,
        (Some(wh_at), _) => wh_at < observed_at,
        _ => false,
    }
}

/// Returns `true` when a delayed webhook is superseded by a newer live catalog
/// observation on `connector_variant_map`.
///
/// Whenever both sides carry positive shared sequence numbers (`> 0`), the
/// shared PostgreSQL sequence is the sole authoritative order so a fast-clock
/// older catalog read never rejects a slower-clock newer webhook.
pub(crate) fn webhook_superseded_by_catalog(
    last_catalog_observed_at: Option<DateTime<Utc>>,
    last_catalog_observed_seq: i64,
    event_at: DateTime<Utc>,
    event_seq: i64,
) -> bool {
    if last_catalog_observed_seq > 0 && event_seq > 0 {
        last_catalog_observed_seq > event_seq
    } else {
        last_catalog_observed_at.is_some_and(|cat_at| cat_at >= event_at)
    }
}

/// Returns `true` when an incoming webhook `(event_at, event_seq)` is strictly
/// older than the mapping's already-applied webhook watermark
/// `(last_received_at, last_arrival_seq)`.
///
/// Uses the shared positive sequence first whenever both sides have positive
/// sequences (wall clock only breaks an exact sequence tie or handles legacy
/// zero-sequence rows).
pub(crate) fn webhook_superseded_by_webhook(
    last_received_at: DateTime<Utc>,
    last_arrival_seq: i64,
    event_at: DateTime<Utc>,
    event_seq: i64,
) -> bool {
    if last_arrival_seq > 0 && event_seq > 0 {
        last_arrival_seq > event_seq
            || (last_arrival_seq == event_seq && last_received_at > event_at)
    } else {
        (last_received_at, last_arrival_seq) > (event_at, event_seq)
    }
}

/// Returns `true` iff every `listings.server_revision` increment since the
/// catalog snapshot `(expected_revision, snapshot_webhook_revision_bumps)` was
/// caused exclusively by webhooks on this exact mapping.
///
/// Any seller adjustment, order reservation, cancellation, or sibling-variant
/// write advances `listings.server_revision` without incrementing this
/// mapping's `webhook_revision_bumps`, making `rev_delta != wh_delta` in BOTH
/// orderings (non-webhook edit before OR after the older webhook) and failing
/// closed so catalog rebase can never overwrite unrelated inventory writes.
pub(crate) fn catalog_revisions_accounted_by_webhooks(
    expected_revision: i64,
    current_revision: i64,
    snapshot_webhook_revision_bumps: i64,
    current_webhook_revision_bumps: i64,
) -> bool {
    match (
        current_revision.checked_sub(expected_revision),
        current_webhook_revision_bumps.checked_sub(snapshot_webhook_revision_bumps),
    ) {
        (Some(rev_delta), Some(wh_delta)) if rev_delta >= 0 && wh_delta >= 0 => {
            rev_delta == wh_delta
        }
        _ => false,
    }
}

async fn apply_pending_mapping_stamp(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    stamp: PendingMappingStamp,
    revision_delta: i64,
) -> Result<(), sqlx::Error> {
    match stamp {
        PendingMappingStamp::Webhook {
            mapping_id,
            received_at,
            arrival_seq,
        } => {
            // Advance `(last_webhook_received_at, last_webhook_arrival_seq)`
            // atomically under the exact same sequence-first predicate so both
            // columns always reflect a single observed webhook pair (PostgreSQL
            // evaluates all `SET` right-hand expressions against the pre-update
            // row), never synthesize an unobserved hybrid pair, and advance
            // cleanly when a slow-clock higher-seq webhook follows a fast-clock
            // lower-seq webhook. Also record the exact `revision_delta` bumped
            // on `listings.server_revision` inside this transaction.
            sqlx::query(
                "UPDATE connector_variant_map \
                 SET stock_epoch = stock_epoch + 1, \
                     webhook_revision_bumps = webhook_revision_bumps + $4, \
                     last_webhook_received_at = CASE \
                         WHEN $2::timestamptz IS NULL THEN last_webhook_received_at \
                         WHEN last_webhook_received_at IS NULL THEN $2 \
                         WHEN COALESCE(last_webhook_arrival_seq, 0) > 0 AND COALESCE($3, 0) > 0 THEN \
                             CASE WHEN $3 > last_webhook_arrival_seq \
                                       OR ($3 = last_webhook_arrival_seq AND $2 >= last_webhook_received_at) \
                                  THEN $2 \
                                  ELSE last_webhook_received_at \
                             END \
                         WHEN ($2, COALESCE($3, 0)) >= (last_webhook_received_at, COALESCE(last_webhook_arrival_seq, 0)) \
                             THEN $2 \
                         ELSE last_webhook_received_at \
                     END, \
                     last_webhook_arrival_seq = CASE \
                         WHEN $2::timestamptz IS NULL THEN last_webhook_arrival_seq \
                         WHEN last_webhook_received_at IS NULL THEN COALESCE($3, 0) \
                         WHEN COALESCE(last_webhook_arrival_seq, 0) > 0 AND COALESCE($3, 0) > 0 THEN \
                             CASE WHEN $3 > last_webhook_arrival_seq \
                                       OR ($3 = last_webhook_arrival_seq AND $2 >= last_webhook_received_at) \
                                  THEN $3 \
                                  ELSE last_webhook_arrival_seq \
                             END \
                         WHEN ($2, COALESCE($3, 0)) >= (last_webhook_received_at, COALESCE(last_webhook_arrival_seq, 0)) \
                             THEN COALESCE($3, 0) \
                         ELSE last_webhook_arrival_seq \
                     END \
                 WHERE id = $1",
            )
            .bind(mapping_id)
            .bind(received_at)
            .bind(arrival_seq)
            .bind(revision_delta.max(0))
            .execute(&mut **tx)
            .await?;
        }
        PendingMappingStamp::Catalog {
            mapping_id,
            observed_at,
            observed_seq,
        } => {
            // Advance `(last_catalog_observed_at, last_catalog_observed_seq)`
            // atomically under the exact same sequence-first predicate so
            // clock skew never hybridizes an older fast timestamp with a newer
            // catalog sequence.
            sqlx::query(
                "UPDATE connector_variant_map \
                 SET last_catalog_observed_at = CASE \
                         WHEN last_catalog_observed_at IS NULL THEN $2 \
                         WHEN last_catalog_observed_seq > 0 AND $3 > 0 THEN \
                             CASE WHEN $3 > last_catalog_observed_seq \
                                       OR ($3 = last_catalog_observed_seq AND $2 >= last_catalog_observed_at) \
                                  THEN $2 \
                                  ELSE last_catalog_observed_at \
                             END \
                         WHEN ($2, $3) >= (last_catalog_observed_at, last_catalog_observed_seq) THEN $2 \
                         ELSE last_catalog_observed_at \
                     END, \
                     last_catalog_observed_seq = CASE \
                         WHEN last_catalog_observed_at IS NULL THEN $3 \
                         WHEN last_catalog_observed_seq > 0 AND $3 > 0 THEN \
                             CASE WHEN $3 > last_catalog_observed_seq \
                                       OR ($3 = last_catalog_observed_seq AND $2 >= last_catalog_observed_at) \
                                  THEN $3 \
                                  ELSE last_catalog_observed_seq \
                             END \
                         WHEN ($2, $3) >= (last_catalog_observed_at, last_catalog_observed_seq) THEN $3 \
                         ELSE last_catalog_observed_seq \
                     END \
                 WHERE id = $1",
            )
            .bind(mapping_id)
            .bind(observed_at)
            .bind(observed_seq)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

async fn verify_connector_stock_fence(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    fence: &ConnectorStockFence,
) -> Result<ConnectorFenceCheck, sqlx::Error> {
    match fence {
        ConnectorStockFence::Catalog(fence) => {
            // Share-lock the connection row and exclusive-lock the exact
            // `connector_variant_map` row (identical lock order to webhooks:
            // `connector_connections FOR SHARE` -> `connector_variant_map FOR
            // UPDATE` -> `listings FOR UPDATE` -> `listing_variant_inventory`)
            // so catalog walks, webhooks, `replace_mappings`, `disconnect`, and
            // `set_variant_mode` serialize cleanly with zero lock-order inversion.
            let live_gen: Option<i64> = sqlx::query_scalar(
                "SELECT catalog_walk_generation FROM connector_connections \
                 WHERE id = $1 AND status IN ('connected', 'needs_attention') FOR SHARE",
            )
            .bind(fence.connection_id)
            .fetch_optional(&mut **tx)
            .await?;
            if live_gen != Some(fence.walk_generation) {
                return Ok(ConnectorFenceCheck::CatalogStale);
            }
            #[derive(sqlx::FromRow)]
            struct CatalogFenceRow {
                stock_epoch: i64,
                webhook_revision_bumps: i64,
                last_webhook_received_at: Option<chrono::DateTime<chrono::Utc>>,
                last_webhook_arrival_seq: Option<i64>,
                last_catalog_observed_at: Option<chrono::DateTime<chrono::Utc>>,
                last_catalog_observed_seq: i64,
            }
            let row: Option<CatalogFenceRow> = sqlx::query_as(
                "SELECT stock_epoch, webhook_revision_bumps, \
                        last_webhook_received_at, last_webhook_arrival_seq, \
                        last_catalog_observed_at, last_catalog_observed_seq \
                 FROM connector_variant_map \
                 WHERE id = $1 AND connection_id = $2 \
                   AND listing_id = $3 AND variant_id = $4 FOR UPDATE",
            )
            .bind(fence.mapping_id)
            .bind(fence.connection_id)
            .bind(&fence.listing_id)
            .bind(&fence.variant_id)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else {
                return Ok(ConnectorFenceCheck::CatalogStale);
            };
            // Reject unconditionally if either a newer catalog observation OR a
            // newer webhook already won on this mapping -- checked BEFORE
            // comparing `stock_epoch` so rebasing onto a newer webhook's epoch
            // can never bypass webhook freshness (epoch ABA).
            if catalog_superseded_by_catalog(
                row.last_catalog_observed_at,
                row.last_catalog_observed_seq,
                fence.observed_at,
                fence.observed_seq,
            ) || catalog_superseded_by_webhook(
                row.last_webhook_received_at,
                row.last_webhook_arrival_seq,
                fence.observed_at,
                fence.observed_seq,
            ) {
                return Ok(ConnectorFenceCheck::CatalogStale);
            }
            if row.stock_epoch != fence.stock_epoch {
                // Only an older delayed webhook (strictly before this catalog
                // read in the shared sequence total order) may trigger an
                // in-place rebase.
                if webhook_strictly_older_than_catalog(
                    row.last_webhook_received_at,
                    row.last_webhook_arrival_seq,
                    fence.observed_at,
                    fence.observed_seq,
                ) {
                    return Ok(ConnectorFenceCheck::CatalogRebaseRequired {
                        live_webhook_revision_bumps: row.webhook_revision_bumps,
                    });
                }
                return Ok(ConnectorFenceCheck::CatalogStale);
            }
            Ok(ConnectorFenceCheck::Valid(Some(
                PendingMappingStamp::Catalog {
                    mapping_id: fence.mapping_id,
                    observed_at: fence.observed_at,
                    observed_seq: fence.observed_seq,
                },
            )))
        }
        ConnectorStockFence::Webhook(fence) => {
            let active: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM connector_connections \
                 WHERE id = $1 AND status IN ('connected', 'needs_attention', 'error') FOR SHARE",
            )
            .bind(fence.connection_id)
            .fetch_optional(&mut **tx)
            .await?;
            if active.is_none() {
                return Ok(ConnectorFenceCheck::MappingStale);
            }
            #[derive(sqlx::FromRow)]
            struct WebhookFenceRow {
                id: Uuid,
                last_webhook_received_at: Option<chrono::DateTime<chrono::Utc>>,
                last_webhook_arrival_seq: Option<i64>,
                last_catalog_observed_at: Option<chrono::DateTime<chrono::Utc>>,
                last_catalog_observed_seq: i64,
            }
            let row: Option<WebhookFenceRow> = sqlx::query_as(
                "SELECT id, last_webhook_received_at, last_webhook_arrival_seq, \
                        last_catalog_observed_at, last_catalog_observed_seq \
                 FROM connector_variant_map \
                 WHERE ($1::uuid IS NULL OR id = $1) \
                   AND connection_id = $2 \
                   AND listing_id = $3 AND variant_id = $4 \
                   AND provider_product_id = $5 AND provider_variant_id = $6 \
                 FOR UPDATE",
            )
            .bind(fence.mapping_id)
            .bind(fence.connection_id)
            .bind(&fence.listing_id)
            .bind(&fence.variant_id)
            .bind(&fence.provider_product_id)
            .bind(&fence.provider_variant_id)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(WebhookFenceRow {
                id: mapping_id,
                last_webhook_received_at: last_received_at,
                last_webhook_arrival_seq: last_arrival_seq,
                last_catalog_observed_at,
                last_catalog_observed_seq,
            }) = row
            else {
                return Ok(ConnectorFenceCheck::MappingStale);
            };
            if let Some((event_at, event_seq)) = fence.event_order {
                // Reject any delayed webhook superseded by a newer live catalog
                // observation using the shared positive sequence as sole
                // authoritative order under clock skew (falling back to
                // timestamps only when either side lacks a positive sequence).
                if webhook_superseded_by_catalog(
                    last_catalog_observed_at,
                    last_catalog_observed_seq,
                    event_at,
                    event_seq,
                ) {
                    return Ok(ConnectorFenceCheck::WebhookSuperseded);
                }
                if let (Some(last_at), Some(last_seq)) = (last_received_at, last_arrival_seq) {
                    if webhook_superseded_by_webhook(last_at, last_seq, event_at, event_seq) {
                        return Ok(ConnectorFenceCheck::WebhookSuperseded);
                    }
                } else {
                    // Defense-in-depth before the first watermarked write lands
                    // on this mapping (e.g., mixed-version rolling deploy where
                    // an un-drained pre-0114 replica applied a newer webhook
                    // without stamping `last_webhook_*`): plain MVCC lookup with
                    // zero extra locks, using shared positive sequence first.
                    let newer_applied_exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS ( \
                             SELECT 1 FROM connector_inbound_events \
                             WHERE connection_id = $1 \
                               AND (state = 'applied' \
                                    OR (state = 'ignored' AND outcome = 'unchanged')) \
                               AND event->>'type' IN ('stock_level', 'made_to_order') \
                               AND event->>'provider_product_id' = $2 \
                               AND event->>'provider_variant_id' = $3 \
                               AND ( \
                                   (arrival_seq IS NOT NULL AND arrival_seq > 0 AND $5 > 0 AND ( \
                                       arrival_seq > $5 \
                                       OR (arrival_seq = $5 AND received_at > $4) \
                                   )) \
                                   OR ((arrival_seq IS NULL OR arrival_seq <= 0 OR $5 <= 0) AND ( \
                                       received_at > $4 \
                                       OR (received_at = $4 AND COALESCE(arrival_seq, 0) > $5) \
                                   )) \
                               ) \
                         )",
                    )
                    .bind(fence.connection_id)
                    .bind(&fence.provider_product_id)
                    .bind(&fence.provider_variant_id)
                    .bind(event_at)
                    .bind(event_seq)
                    .fetch_one(&mut **tx)
                    .await?;
                    if newer_applied_exists {
                        return Ok(ConnectorFenceCheck::WebhookSuperseded);
                    }
                }
            }
            let (new_received_at, new_arrival_seq) = match fence.event_order {
                Some((event_at, event_seq)) => (Some(event_at), Some(event_seq)),
                None => (None, None),
            };
            // Defer the actual `UPDATE connector_variant_map` until the caller
            // is ready to commit a real mutation (or deliberate `delta == 0`
            // no-op) so rejection paths that commit rate-limit state never
            // advance `stock_epoch` or the webhook watermark.
            Ok(ConnectorFenceCheck::Valid(Some(
                PendingMappingStamp::Webhook {
                    mapping_id,
                    received_at: new_received_at,
                    arrival_seq: new_arrival_seq,
                },
            )))
        }
    }
}

/// Verifies a catalog-poll mapping fence AND listing `expected_revision` are
/// still live under canonical lock order (`connector_connections FOR SHARE` ->
/// `connector_variant_map FOR UPDATE` -> `listings FOR UPDATE`), and atomically
/// advances `last_catalog_observed_at` and `last_catalog_observed_seq` (used on
/// `delta == 0` no-op catalog stock confirmations so both delayed older webhooks
/// and older overlapping same-generation catalog workers are fenced out).
pub async fn record_catalog_observation_if_live(
    pool: &sqlx::PgPool,
    fence: &CatalogStockFence,
    seller_pubky: &str,
    expected_revision: i64,
) -> Result<ConnectorFenceOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let check =
        verify_connector_stock_fence(&mut tx, &ConnectorStockFence::Catalog(fence.clone())).await?;
    let (stamp, rebase_webhook_bumps) = match check {
        ConnectorFenceCheck::Valid(stamp) => (stamp, None),
        ConnectorFenceCheck::CatalogRebaseRequired {
            live_webhook_revision_bumps,
        } => (None, Some(live_webhook_revision_bumps)),
        ConnectorFenceCheck::CatalogStale => {
            tx.rollback().await?;
            return Ok(ConnectorFenceOutcome::CatalogStale);
        }
        ConnectorFenceCheck::MappingStale => {
            tx.rollback().await?;
            return Ok(ConnectorFenceOutcome::MappingStale);
        }
        ConnectorFenceCheck::WebhookSuperseded => {
            tx.rollback().await?;
            return Ok(ConnectorFenceOutcome::WebhookSuperseded);
        }
    };
    let aggregate_id =
        marketplace_domain::ids::listing_aggregate_id(seller_pubky, &fence.listing_id);
    let live_revision: Option<i64> = sqlx::query_scalar(
        "SELECT server_revision FROM listings \
         WHERE aggregate_id = $1 AND seller_pubky = $2 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(&aggregate_id)
    .bind(seller_pubky)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(current_revision) = live_revision else {
        tx.rollback().await?;
        return Ok(ConnectorFenceOutcome::MappingStale);
    };
    if let Some(live_wh_bumps) = rebase_webhook_bumps {
        tx.rollback().await?;
        if catalog_revisions_accounted_by_webhooks(
            expected_revision,
            current_revision,
            fence.webhook_revision_bumps,
            live_wh_bumps,
        ) {
            return Ok(ConnectorFenceOutcome::CatalogRebaseRequired);
        }
        return Ok(ConnectorFenceOutcome::RevisionConflict);
    }
    if current_revision != expected_revision {
        tx.rollback().await?;
        return Ok(ConnectorFenceOutcome::RevisionConflict);
    }
    if let Some(stamp) = stamp {
        apply_pending_mapping_stamp(&mut tx, stamp, 0).await?;
    }
    tx.commit().await?;
    Ok(ConnectorFenceOutcome::Valid)
}

/// Verifies a webhook mapping is still live and atomically bumps its
/// `stock_epoch` and monotonic webhook watermark (used on `delta == 0` no-op
/// stock webhooks so stale catalog walks and older delayed retries remain
/// fenced while deleted mappings return `MappingStale`).
pub async fn bump_webhook_mapping_epoch_if_live(
    pool: &sqlx::PgPool,
    fence: &WebhookStockFence,
) -> Result<ConnectorFenceOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    match verify_connector_stock_fence(&mut tx, &ConnectorStockFence::Webhook(fence.clone()))
        .await?
    {
        ConnectorFenceCheck::Valid(stamp) => {
            if let Some(stamp) = stamp {
                apply_pending_mapping_stamp(&mut tx, stamp, 0).await?;
            }
            tx.commit().await?;
            Ok(ConnectorFenceOutcome::Valid)
        }
        ConnectorFenceCheck::CatalogStale => {
            tx.rollback().await?;
            Ok(ConnectorFenceOutcome::CatalogStale)
        }
        ConnectorFenceCheck::CatalogRebaseRequired { .. } => {
            tx.rollback().await?;
            Ok(ConnectorFenceOutcome::CatalogRebaseRequired)
        }
        ConnectorFenceCheck::MappingStale => {
            tx.rollback().await?;
            Ok(ConnectorFenceOutcome::MappingStale)
        }
        ConnectorFenceCheck::WebhookSuperseded => {
            tx.rollback().await?;
            Ok(ConnectorFenceOutcome::WebhookSuperseded)
        }
    }
}

/// The adjustment, for an authenticated session or for an in-process caller
/// acting as the seller (the connector worker). `enforce_rate_limit` is false
/// only for that caller: the per-seller bucket budgets the seller's own
/// bearer-session requests, which the worker must not spend, and the worker is
/// already paced by its own queue and backoff. Every other check, the
/// idempotency table and the revision rule are the same.
pub async fn adjust_inventory_for(
    state: &AppState,
    session: &AuthSession,
    body: Result<Bytes, BytesRejection>,
    enforce_rate_limit: bool,
) -> Response {
    adjust_inventory_for_fenced(state, session, body, enforce_rate_limit, None).await
}

/// Same as [`adjust_inventory_for`], additionally enforcing an optional
/// [`ConnectorStockFence`] atomically inside the mutation transaction before
/// locking `listings`.
pub async fn adjust_inventory_for_fenced(
    state: &AppState,
    session: &AuthSession,
    body: Result<Bytes, BytesRejection>,
    enforce_rate_limit: bool,
    connector_fence: Option<ConnectorStockFence>,
) -> Response {
    if !session.covers_inventory_service() {
        return capability_error();
    }
    let body = match body {
        Ok(body) => body,
        Err(_) => return invalid_request(),
    };
    let request = match validate_request(&body) {
        Ok(request) => request,
        Err(()) => return invalid_request(),
    };
    let config = match InventoryRateConfig::from_env() {
        Ok(config) => config,
        Err(_) => return internal_error(),
    };
    let preflight_now = state.clock.now();
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(_) => return internal_error(),
    };

    let stored = match classify_stored_adjustment(&mut tx, session, &request, preflight_now).await {
        Ok(stored) => stored,
        Err(_) => return internal_error(),
    };
    let mut tx = match continue_or_finish_stored(tx, stored).await {
        Ok(tx) => tx,
        Err(response) => return response,
    };

    let expected_aggregate =
        marketplace_domain::ids::listing_aggregate_id(&session.actor.0, &request.wire.listing_id);
    if request.wire.aggregate_id != expected_aggregate {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::FORBIDDEN,
                "seller_ownership_required",
                "Only the listing seller may adjust inventory.",
                None,
            ),
        )
        .await;
    }

    // The first short transaction preserves replay/conflict precedence under
    // the idempotency advisory lock. For a new variant-addressed request it
    // closes before remote I/O; after validation, the mutation transaction
    // re-acquires the same lock and reclassifies to close the concurrency gap.
    let keyed_hint: bool = match sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id <> '')",
    )
    .bind(&request.wire.aggregate_id)
    .fetch_one(&mut *tx)
    .await
    {
        Ok(keyed) => keyed,
        Err(_) => return internal_error(),
    };
    // A listing that tracks stock per variant resolves the variant against
    // its own rows, so the seller-record lookup (which exists to check the
    // one variant of a single-variant listing) is skipped for it.
    let (variant_binding, rate_consumed, mutation_now) = if let (Some(assertion), false) =
        (&request.wire.variant, keyed_hint)
    {
        let rate_allowed = if enforce_rate_limit {
            match consume_rate(&mut tx, session, "inventory.adjust", preflight_now, config).await {
                Ok(allowed) => allowed,
                Err(_) => return internal_error(),
            }
        } else {
            true
        };
        if !rate_allowed {
            return finish_without_mutation(tx, rate_limited("inventory.adjust")).await;
        }
        if tx.commit().await.is_err() {
            return internal_error();
        }
        let binding = match validate_variant_assertion(
            state,
            &session.actor.0,
            &request.wire.listing_id,
            assertion,
        )
        .await
        {
            Ok(binding) => binding,
            Err(response) => return response,
        };
        // Remote lookup latency must not stale mutation, event, result, or
        // external-reference timestamps.
        let mutation_now = state.clock.now();
        let mut mutation_tx = match state.pool.begin().await {
            Ok(tx) => tx,
            Err(_) => return internal_error(),
        };
        let stored =
            match classify_stored_adjustment(&mut mutation_tx, session, &request, mutation_now)
                .await
            {
                Ok(stored) => stored,
                Err(_) => return internal_error(),
            };
        tx = match continue_or_finish_stored(mutation_tx, stored).await {
            Ok(tx) => tx,
            Err(response) => return response,
        };
        (Some(binding), true, mutation_now)
    } else {
        (None, false, preflight_now)
    };

    if enforce_rate_limit && !rate_consumed {
        let rate_allowed =
            match consume_rate(&mut tx, session, "inventory.adjust", mutation_now, config).await {
                Ok(allowed) => allowed,
                Err(_) => return internal_error(),
            };
        if !rate_allowed {
            return finish_without_mutation(tx, rate_limited("inventory.adjust")).await;
        }
    }

    let mut pending_mapping_stamp: Option<PendingMappingStamp> = None;
    if let Some(fence) = connector_fence.as_ref() {
        match verify_connector_stock_fence(&mut tx, fence).await {
            Ok(ConnectorFenceCheck::Valid(stamp)) => {
                pending_mapping_stamp = stamp;
            }
            Ok(ConnectorFenceCheck::CatalogRebaseRequired {
                live_webhook_revision_bumps,
            }) => {
                let accounted = if let ConnectorStockFence::Catalog(cf) = fence {
                    match sqlx::query_scalar::<_, i64>(
                        "SELECT server_revision FROM listings \
                         WHERE aggregate_id = $1 AND deleted_at IS NULL FOR UPDATE",
                    )
                    .bind(&request.wire.aggregate_id)
                    .fetch_optional(&mut *tx)
                    .await
                    {
                        Ok(Some(current_rev)) => catalog_revisions_accounted_by_webhooks(
                            request.wire.expected_revision,
                            current_rev,
                            cf.webhook_revision_bumps,
                            live_webhook_revision_bumps,
                        ),
                        Ok(None) => false,
                        Err(_) => return internal_error(),
                    }
                } else {
                    false
                };
                let (code, message) = if accounted {
                    (
                        "catalog_rebase_required",
                        "An older delayed webhook advanced mapping epoch; rebase catalog stock write.",
                    )
                } else {
                    (
                        "revision_conflict",
                        "The listing inventory changed before this adjustment.",
                    )
                };
                return finish_without_mutation(
                    tx,
                    inventory_error(StatusCode::CONFLICT, code, message, None),
                )
                .await;
            }
            Ok(outcome) => {
                let (code, message) = match outcome {
                    ConnectorFenceCheck::CatalogStale => (
                        "catalog_fence_stale",
                        "The connector catalog stock fence was superseded.",
                    ),
                    ConnectorFenceCheck::CatalogRebaseRequired { .. } => unreachable!(),
                    ConnectorFenceCheck::MappingStale => (
                        "mapping_stale",
                        "The connector variant mapping was removed or replaced.",
                    ),
                    ConnectorFenceCheck::WebhookSuperseded => (
                        "webhook_superseded",
                        "A newer stock webhook for this mapping was already applied.",
                    ),
                    ConnectorFenceCheck::Valid(_) => unreachable!(),
                };
                return finish_without_mutation(
                    tx,
                    inventory_error(StatusCode::CONFLICT, code, message, None),
                )
                .await;
            }
            Err(_) => return internal_error(),
        }
    }

    let listing: Option<LockedListing> = match sqlx::query_as(
        "SELECT seller_pubky, listing_id, listing_revision, server_revision, \
                    total_quantity AS total, available_quantity AS available, \
                    reserved_quantity AS reserved, sold_quantity AS sold, made_to_order \
             FROM listings WHERE aggregate_id = $1 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(&request.wire.aggregate_id)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(listing) => listing,
        Err(_) => return internal_error(),
    };
    let Some(listing) = listing else {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::NOT_FOUND,
                "listing_not_found",
                "The listing was not found.",
                None,
            ),
        )
        .await;
    };
    if listing.seller_pubky != session.actor.0 || listing.listing_id != request.wire.listing_id {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::FORBIDDEN,
                "seller_ownership_required",
                "Only the listing seller may adjust inventory.",
                None,
            ),
        )
        .await;
    }
    let rows = match variant_stock::lock_rows(&mut tx, &request.wire.aggregate_id).await {
        Ok(rows) => rows,
        Err(_) => return internal_error(),
    };
    let keyed = variant_stock::tracks_variants(&rows);
    let target: Option<VariantRow> = if keyed {
        match adjust_target(&rows, request.wire.variant.as_ref()) {
            Ok(row) => Some(row.clone()),
            Err(error) => return finish_without_mutation(tx, error.response()).await,
        }
    } else {
        None
    };
    if request.wire.variant.is_some() && !keyed && variant_binding.is_none() {
        // The listing moved from per-variant rows to one variant between the
        // lookup decision and the lock; the caller retries.
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "variant_record_conflict",
                "The seller listing record does not match the registered listing.",
                None,
            ),
        )
        .await;
    }
    if let (Some(binding), false) = (&variant_binding, keyed) {
        // The digest binds the exact bytes validated before this transaction.
        // It is intentionally not compared with listings.content_hash, which
        // is a media hash rather than a listing-record digest. The locked
        // seller/id/revision tuple remains the service authority.
        let _validated_raw_sha256 = binding.raw_sha256;
        if binding.seller_pubky != listing.seller_pubky
            || binding.listing_id != listing.listing_id
            || binding.listing_revision != listing.listing_revision
        {
            return finish_without_mutation(
                tx,
                inventory_error(
                    StatusCode::CONFLICT,
                    "variant_record_conflict",
                    "The seller listing record does not match the registered listing.",
                    None,
                ),
            )
            .await;
        }
    }
    if listing.server_revision != request.wire.expected_revision {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "revision_conflict",
                "The listing server revision is stale.",
                Some(listing.server_revision),
            ),
        )
        .await;
    }
    let addressed_made_to_order = match &target {
        Some(row) => row.made_to_order,
        None => rows
            .iter()
            .any(|row| row.is_implicit() && row.made_to_order),
    };
    if addressed_made_to_order {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "stock_not_tracked",
                "The stock is made to order and has no count to adjust.",
                Some(listing.server_revision),
            ),
        )
        .await;
    }

    if let Some(reference) = &request.wire.external_ref {
        if sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6342))")
            .bind(format!(
                "{}:{}:{}",
                session.actor.0, reference.channel, reference.external_id
            ))
            .execute(&mut *tx)
            .await
            .is_err()
        {
            return internal_error();
        }
        let exists: bool = match sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM inventory_external_refs \
             WHERE seller_pubky = $1 AND channel = $2 AND external_id = $3)",
        )
        .bind(&session.actor.0)
        .bind(&reference.channel)
        .bind(&reference.external_id)
        .fetch_one(&mut *tx)
        .await
        {
            Ok(exists) => exists,
            Err(_) => return internal_error(),
        };
        if exists {
            return finish_without_mutation(
                tx,
                inventory_error(
                    StatusCode::CONFLICT,
                    "external_reference_conflict",
                    "The external event reference was already used.",
                    None,
                ),
            )
            .await;
        }
    }

    let (basis_total, basis_available, basis_reserved, basis_sold) = match &target {
        Some(row) => (
            row.total_quantity,
            row.available_quantity,
            row.reserved_quantity,
            row.sold_quantity,
        ),
        None => (
            listing.total,
            listing.available,
            listing.reserved,
            listing.sold,
        ),
    };
    let balanced = basis_reserved
        .checked_add(basis_sold)
        .and_then(|committed| basis_available.checked_add(committed))
        == Some(basis_total);
    if !balanced {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "inventory_invariant_violation",
                "The listing inventory state is inconsistent.",
                None,
            ),
        )
        .await;
    }
    let Some(new_total) = basis_total.checked_add(request.wire.delta) else {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "stock_overflow",
                "The inventory adjustment exceeds the supported stock range.",
                None,
            ),
        )
        .await;
    };
    let Some(new_available) = basis_available.checked_add(request.wire.delta) else {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "stock_overflow",
                "The inventory adjustment exceeds the supported stock range.",
                None,
            ),
        )
        .await;
    };
    if new_total < 0 || new_available < 0 {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::CONFLICT,
                "negative_stock",
                "The adjustment would make available inventory negative.",
                None,
            ),
        )
        .await;
    }
    let new_revision = match listing.server_revision.checked_add(1) {
        Some(revision) => revision,
        None => {
            return finish_without_mutation(
                tx,
                inventory_error(
                    StatusCode::CONFLICT,
                    "stock_overflow",
                    "The inventory adjustment exceeds the supported stock range.",
                    None,
                ),
            )
            .await
        }
    };
    let listing_new_available = listing.available.saturating_add(request.wire.delta);
    let state_name = variant_stock::listing_state(
        listing_new_available,
        listing.reserved,
        listing.made_to_order,
    );
    let variant_after: Option<(String, Option<String>, i64, i64, i64, i64)> = match &target {
        Some(row) => {
            match sqlx::query_as(
                "UPDATE listing_variant_inventory SET total_quantity = $3, \
                     available_quantity = $4, updated_at = $5 \
                 WHERE listing_aggregate_id = $1 AND variant_id = $2 \
                 RETURNING variant_id, sku, total_quantity, available_quantity, \
                           reserved_quantity, sold_quantity",
            )
            .bind(&request.wire.aggregate_id)
            .bind(&row.variant_id)
            .bind(new_total)
            .bind(new_available)
            .bind(mutation_now)
            .fetch_optional(&mut *tx)
            .await
            {
                Ok(Some(after)) => Some(after),
                Ok(None) | Err(_) => return internal_error(),
            }
        }
        None => None,
    };
    let listing_write = if target.is_some() {
        // The variant row above rolled the listing's totals up; only the
        // revision and state move here.
        sqlx::query_as(
            "UPDATE listings SET server_revision = $2, state = $3, updated_at = $4 \
             WHERE aggregate_id = $1 AND server_revision = $5 \
             RETURNING server_revision, total_quantity, available_quantity, \
                       reserved_quantity, sold_quantity",
        )
        .bind(&request.wire.aggregate_id)
        .bind(new_revision)
        .bind(state_name)
        .bind(mutation_now)
        .bind(listing.server_revision)
    } else {
        sqlx::query_as(
            "UPDATE listings SET total_quantity = $2, available_quantity = $3, \
                 server_revision = $4, state = $5, updated_at = $6 \
             WHERE aggregate_id = $1 AND server_revision = $7 \
             RETURNING server_revision, total_quantity, available_quantity, \
                       reserved_quantity, sold_quantity",
        )
        .bind(&request.wire.aggregate_id)
        .bind(new_total)
        .bind(new_available)
        .bind(new_revision)
        .bind(state_name)
        .bind(mutation_now)
        .bind(listing.server_revision)
    };
    let updated: Option<(i64, i64, i64, i64, i64)> =
        match listing_write.fetch_optional(&mut *tx).await {
            Ok(updated) => updated,
            Err(_) => return internal_error(),
        };
    let Some((revision, total, available, reserved, sold)) = updated else {
        return internal_error();
    };

    if let Some(stamp) = pending_mapping_stamp {
        let rev_delta = (revision - listing.server_revision).max(0);
        if apply_pending_mapping_stamp(&mut tx, stamp, rev_delta)
            .await
            .is_err()
        {
            return internal_error();
        }
    }

    let event_id = Uuid::new_v4();
    if sqlx::query(
        "INSERT INTO events \
             (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
         VALUES ($1, $2, $3, $4, $5, 'inventory.adjusted', $6)",
    )
    .bind(event_id)
    .bind(request.idempotency_key)
    .bind(&request.wire.aggregate_id)
    .bind(revision)
    .bind(&session.actor.0)
    .bind(mutation_now)
    .execute(&mut *tx)
    .await
    .is_err()
    {
        return internal_error();
    }

    if let Some(reference) = &request.wire.external_ref {
        if sqlx::query(
            "INSERT INTO inventory_external_refs \
                 (seller_pubky, channel, external_id, aggregate_id, event_id, request_hash, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&session.actor.0)
        .bind(&reference.channel)
        .bind(&reference.external_id)
        .bind(&request.wire.aggregate_id)
        .bind(event_id)
        .bind(&request.request_hash)
        .bind(mutation_now)
        .execute(&mut *tx)
        .await
        .is_err()
        {
            return internal_error();
        }
    }

    let response = SuccessEnvelope {
        schema_version: 1,
        ok: true,
        result: AdjustmentResult {
            aggregate_id: request.wire.aggregate_id.clone(),
            listing_id: request.wire.listing_id.clone(),
            server_revision: revision,
            event_id,
            stock: match variant_after {
                Some((variant_id, sku, v_total, v_available, v_reserved, v_sold)) => {
                    StockView::for_variant(
                        variant_id,
                        sku,
                        (v_total, v_available, v_reserved, v_sold),
                        (total, available, reserved, sold),
                    )
                }
                None => StockView::new(total, available, reserved, sold, false),
            },
        },
    };
    let result_json = match serde_json::to_string(&response) {
        Ok(result) => result,
        Err(_) => return internal_error(),
    };
    if sqlx::query(
        "INSERT INTO inventory_adjustment_results \
             (seller_pubky, idempotency_key, request_hash, aggregate_id, event_id, result_json, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(&session.actor.0)
    .bind(request.idempotency_key)
    .bind(&request.request_hash)
    .bind(&request.wire.aggregate_id)
    .bind(event_id)
    .bind(&result_json)
    .bind(mutation_now)
    .execute(&mut *tx)
    .await
    .is_err()
    {
        return internal_error();
    }
    let response_value = match serde_json::from_str::<Value>(&result_json) {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    match tx.commit().await {
        Ok(()) => (StatusCode::OK, Json(response_value)).into_response(),
        Err(_) => internal_error(),
    }
}

/// How a store keeps a variant's stock, as the connector worker reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StockTracking {
    /// The store counts the stock: this many units are for sale.
    Counted(i64),
    /// The store sells it without a count (untracked, or it keeps selling at
    /// zero): made to order.
    MadeToOrder,
}

/// What [`set_stock_tracking`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackingOutcome {
    /// The row switched; the listing moved to `server_revision` and an
    /// `inventory.adjusted` event records it.
    Switched {
        server_revision: i64,
    },
    /// The row already tracks stock that way. A counted row keeps its count:
    /// a level change is an `inventory.adjust`, not a switch.
    Unchanged,
    /// `expected_revision` did not match the locked listing's current
    /// `server_revision`; nothing was changed.
    StaleRevision,
    /// A catalog poll's `walk_generation` or `stock_epoch` fence was superseded
    /// by a newer webhook, newer catalog observation, or mapping change;
    /// nothing was changed.
    FenceSuperseded,
    /// An older delayed webhook advanced `stock_epoch` while this authoritative
    /// catalog read was in flight; caller should rebase `(stock_epoch,
    /// server_revision)` while keeping the same `(observed_at, observed_seq)`
    /// and retry.
    RebaseRequired,
    /// A webhook's connector mapping or connection was deleted/disconnected
    /// before the inventory transaction acquired locks; nothing was changed.
    MappingStale,
    /// A delayed stock webhook retry was superseded by a newer webhook for the
    /// same mapping that already applied; nothing was changed.
    WebhookSuperseded,
    ListingNotFound,
    /// The listing tracks stock per variant and no variant was named.
    VariantRequired,
    /// The named variant is not a row of the listing.
    VariantNotFound,
}

/// Switches one stock row between counted and made to order, for the seller
/// (`actor`), from what their connected store reports. Made to order: the
/// row's units on sale are withdrawn (it no longer has a count) and its total
/// becomes its committed units. Counted: the store's `n` units go on sale,
/// less the units Pubky buyers hold now (a hold that is paid is pushed to the
/// store and comes out of those `n`), so Pubky never offers more than the
/// store counts. Held and sold units never move. `variant_id`
/// names the row of a listing that tracks stock per variant; a listing that
/// sells one variant switches its implicit row and ignores it.
///
/// When `expected_revision` is `Some(rev)`, the listing row is verified under
/// `FOR UPDATE` inside the same transaction and returns
/// [`TrackingOutcome::StaleRevision`] if `server_revision != rev`.
///
/// Idempotent: a switch to the way the row already tracks stock changes
/// nothing, so a replayed webhook or a repeated poll is a no-op.
pub async fn set_stock_tracking(
    pool: &sqlx::PgPool,
    actor: &str,
    listing_id: &str,
    variant_id: Option<&str>,
    tracking: StockTracking,
    expected_revision: Option<i64>,
    now: DateTime<Utc>,
) -> Result<TrackingOutcome, sqlx::Error> {
    set_stock_tracking_fenced(
        pool,
        actor,
        listing_id,
        variant_id,
        tracking,
        expected_revision,
        None,
        now,
    )
    .await
}

/// Same as [`set_stock_tracking`], additionally validating an optional
/// [`ConnectorStockFence`] atomically inside the transaction before locking
/// `listings`.
#[allow(clippy::too_many_arguments)]
pub async fn set_stock_tracking_fenced(
    pool: &sqlx::PgPool,
    actor: &str,
    listing_id: &str,
    variant_id: Option<&str>,
    tracking: StockTracking,
    expected_revision: Option<i64>,
    connector_fence: Option<&ConnectorStockFence>,
    now: DateTime<Utc>,
) -> Result<TrackingOutcome, sqlx::Error> {
    let aggregate_id = marketplace_domain::ids::listing_aggregate_id(actor, listing_id);
    let mut tx = pool.begin().await?;
    let mut pending_mapping_stamp: Option<PendingMappingStamp> = None;
    match connector_fence {
        Some(fence @ ConnectorStockFence::Catalog(cf)) => {
            match verify_connector_stock_fence(&mut tx, fence).await? {
                ConnectorFenceCheck::Valid(stamp) => {
                    pending_mapping_stamp = stamp;
                }
                ConnectorFenceCheck::CatalogRebaseRequired {
                    live_webhook_revision_bumps,
                } => {
                    if let Some(expected_rev) = expected_revision {
                        let live_rev: Option<i64> = sqlx::query_scalar(
                            "SELECT server_revision FROM listings \
                             WHERE aggregate_id = $1 AND seller_pubky = $2 AND deleted_at IS NULL FOR UPDATE",
                        )
                        .bind(&aggregate_id)
                        .bind(actor)
                        .fetch_optional(&mut *tx)
                        .await?;
                        let Some(current_rev) = live_rev else {
                            return Ok(TrackingOutcome::ListingNotFound);
                        };
                        if !catalog_revisions_accounted_by_webhooks(
                            expected_rev,
                            current_rev,
                            cf.webhook_revision_bumps,
                            live_webhook_revision_bumps,
                        ) {
                            return Ok(TrackingOutcome::StaleRevision);
                        }
                    }
                    return Ok(TrackingOutcome::RebaseRequired);
                }
                _ => {
                    return Ok(TrackingOutcome::FenceSuperseded);
                }
            }
            sqlx::query(
                "SELECT set_config('marketplace.connector_tracking_authority', 'connector_catalog_fenced', true)",
            )
            .execute(&mut *tx)
            .await?;
        }
        Some(fence @ ConnectorStockFence::Webhook(_)) => {
            match verify_connector_stock_fence(&mut tx, fence).await? {
                ConnectorFenceCheck::Valid(stamp) => {
                    pending_mapping_stamp = stamp;
                }
                ConnectorFenceCheck::WebhookSuperseded => {
                    return Ok(TrackingOutcome::WebhookSuperseded);
                }
                ConnectorFenceCheck::MappingStale
                | ConnectorFenceCheck::CatalogStale
                | ConnectorFenceCheck::CatalogRebaseRequired { .. } => {
                    return Ok(TrackingOutcome::MappingStale);
                }
            }
            sqlx::query(
                "SELECT set_config('marketplace.connector_tracking_authority', 'connector_webhook', true)",
            )
            .execute(&mut *tx)
            .await?;
        }
        None => {
            sqlx::query(
                "SELECT set_config('marketplace.connector_tracking_authority', 'direct_non_connector', true)",
            )
            .execute(&mut *tx)
            .await?;
        }
    }
    let live: Option<i64> = sqlx::query_scalar(
        "SELECT server_revision FROM listings \
         WHERE aggregate_id = $1 AND seller_pubky = $2 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(&aggregate_id)
    .bind(actor)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(current_revision) = live else {
        return Ok(TrackingOutcome::ListingNotFound);
    };
    if expected_revision.is_some_and(|expected| expected != current_revision) {
        return Ok(TrackingOutcome::StaleRevision);
    }
    let rows = variant_stock::lock_rows(&mut tx, &aggregate_id).await?;
    let row = if variant_stock::tracks_variants(&rows) {
        let Some(id) = variant_id.filter(|id| !id.is_empty()) else {
            return Ok(TrackingOutcome::VariantRequired);
        };
        match rows.iter().find(|row| row.variant_id == id) {
            Some(row) => row,
            None => return Ok(TrackingOutcome::VariantNotFound),
        }
    } else {
        match rows.first() {
            Some(row) => row,
            None => return Ok(TrackingOutcome::ListingNotFound),
        }
    };
    let (made_to_order, available) = match tracking {
        StockTracking::MadeToOrder => (true, 0),
        StockTracking::Counted(units) => (
            false,
            (units.clamp(0, MAX_ABSOLUTE_DELTA) - row.reserved_quantity).max(0),
        ),
    };
    if row.made_to_order == made_to_order {
        if let Some(stamp) = pending_mapping_stamp {
            apply_pending_mapping_stamp(&mut tx, stamp, 0).await?;
            tx.commit().await?;
        }
        return Ok(TrackingOutcome::Unchanged);
    }
    sqlx::query(
        "UPDATE listing_variant_inventory SET made_to_order = $3, \
             available_quantity = $4, \
             total_quantity = reserved_quantity + sold_quantity + $4, updated_at = $5 \
         WHERE listing_aggregate_id = $1 AND variant_id = $2",
    )
    .bind(&aggregate_id)
    .bind(&row.variant_id)
    .bind(made_to_order)
    .bind(available)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    let revision: i64 = sqlx::query_scalar(&format!(
        "UPDATE listings SET server_revision = server_revision + 1, \
             state = {}, updated_at = $2 \
         WHERE aggregate_id = $1 RETURNING server_revision",
        variant_stock::STATE_FROM_TOTALS_SQL
    ))
    .bind(&aggregate_id)
    .bind(now)
    .fetch_one(&mut *tx)
    .await?;
    if let Some(stamp) = pending_mapping_stamp {
        let rev_delta = (revision - current_revision).max(0);
        apply_pending_mapping_stamp(&mut tx, stamp, rev_delta).await?;
    }
    let command_id = crate::connectors::deterministic_uuid(&format!(
        "stock-tracking|{aggregate_id}|{}|{revision}",
        row.variant_id
    ));
    sqlx::query(
        "INSERT INTO events \
             (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
         VALUES ($1, $2, $3, $4, $5, 'inventory.adjusted', $6)",
    )
    .bind(Uuid::new_v4())
    .bind(command_id)
    .bind(&aggregate_id)
    .bind(revision)
    .bind(actor)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(TrackingOutcome::Switched {
        server_revision: revision,
    })
}

async fn validate_variant_assertion(
    state: &AppState,
    expected_seller_pubky: &str,
    expected_listing_id: &str,
    assertion: &VariantAssertion,
) -> Result<ValidatedVariantRecordBinding, Response> {
    let Some(homeserver) = state.homeserver.as_deref() else {
        return Err(inventory_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "variant_lookup_unavailable",
            "The seller listing record is unavailable for variant validation.",
            None,
        ));
    };
    let raw = match homeserver
        .fetch_listing_raw(expected_seller_pubky, expected_listing_id)
        .await
    {
        HomeserverRawFetchOutcome::Found(raw) => raw,
        HomeserverRawFetchOutcome::NotFound
        | HomeserverRawFetchOutcome::TooLarge
        | HomeserverRawFetchOutcome::Unavailable => {
            return Err(inventory_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "variant_lookup_unavailable",
                "The seller listing record is unavailable for variant validation.",
                None,
            ))
        }
    };
    let record: Value = serde_json::from_slice(&raw).map_err(|_| {
        inventory_error(
            StatusCode::CONFLICT,
            "variant_authority_unsupported",
            "The listing does not have exactly one enabled variant.",
            None,
        )
    })?;
    let record_seller = record.get("ownerPubky").and_then(Value::as_str);
    let record_listing_id = record.get("listingId").and_then(Value::as_str);
    let record_revision = record.get("revision").and_then(Value::as_i64);
    if record_seller != Some(expected_seller_pubky)
        || record_listing_id != Some(expected_listing_id)
        || record_revision.is_none()
    {
        return Err(inventory_error(
            StatusCode::CONFLICT,
            "variant_record_conflict",
            "The seller listing record does not match the registered listing.",
            None,
        ));
    }
    let variants = record
        .get("variants")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            inventory_error(
                StatusCode::CONFLICT,
                "variant_authority_unsupported",
                "The listing does not have exactly one enabled variant.",
                None,
            )
        })?;
    let enabled = variants
        .iter()
        .filter(|variant| variant.get("enabled").and_then(Value::as_bool) == Some(true))
        .collect::<Vec<_>>();
    if enabled.len() != 1 {
        return Err(inventory_error(
            StatusCode::CONFLICT,
            "variant_authority_unsupported",
            "The listing does not have exactly one enabled variant.",
            None,
        ));
    }
    let actual_id = enabled[0].get("id").and_then(Value::as_str);
    let actual_sku = enabled[0].get("sku").and_then(Value::as_str);
    if actual_id.is_none_or(|value| !valid_bounded_id(value, MAX_VARIANT_VALUE_BYTES))
        || actual_sku.is_some_and(|value| !valid_printable(value, MAX_VARIANT_VALUE_BYTES))
    {
        return Err(inventory_error(
            StatusCode::CONFLICT,
            "variant_authority_unsupported",
            "The listing does not have exactly one enabled variant.",
            None,
        ));
    }
    if assertion
        .id
        .as_deref()
        .is_some_and(|expected| Some(expected) != actual_id)
        || assertion
            .sku
            .as_deref()
            .is_some_and(|expected| Some(expected) != actual_sku)
    {
        return Err(inventory_error(
            StatusCode::CONFLICT,
            "variant_assertion_mismatch",
            "The variant assertion does not match the sole enabled variant.",
            None,
        ));
    }
    Ok(ValidatedVariantRecordBinding {
        seller_pubky: record_seller.expect("checked above").to_string(),
        listing_id: record_listing_id.expect("checked above").to_string(),
        listing_revision: record_revision.expect("checked above"),
        raw_sha256: Sha256::digest(&raw).into(),
    })
}

#[derive(sqlx::FromRow)]
struct ProjectedListing {
    seller_pubky: String,
    listing_id: String,
    server_revision: i64,
    total_quantity: i64,
    available_quantity: i64,
    reserved_quantity: i64,
    sold_quantity: i64,
    made_to_order: bool,
}

pub async fn get_inventory_projection(
    State(state): State<AppState>,
    Extension(session): Extension<AuthSession>,
    Path(aggregate_id): Path<String>,
) -> Response {
    if !session.covers_inventory_service() {
        return capability_error();
    }
    if aggregate_id.is_empty() || aggregate_id.len() > 256 {
        return invalid_request();
    }
    let config = match InventoryRateConfig::from_env() {
        Ok(config) => config,
        Err(_) => return internal_error(),
    };
    let now = state.clock.now();
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(_) => return internal_error(),
    };
    match consume_rate(&mut tx, &session, "inventory.read", now, config).await {
        Ok(true) => {}
        Ok(false) => return finish_without_mutation(tx, rate_limited("inventory.read")).await,
        Err(_) => return internal_error(),
    }
    // Per-variant SKUs, disabled variants and per-variant counts are served
    // only to the listing's seller; another seller's listing answers like a
    // missing one. Listing-level stock stays public through the catalog.
    let row: Option<ProjectedListing> = match sqlx::query_as(
        "SELECT seller_pubky, listing_id, server_revision, total_quantity, \
                available_quantity, reserved_quantity, sold_quantity, made_to_order \
         FROM listings WHERE aggregate_id = $1 AND seller_pubky = $2 AND deleted_at IS NULL",
    )
    .bind(&aggregate_id)
    .bind(&session.actor.0)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(row) => row,
        Err(_) => return internal_error(),
    };
    let Some(ProjectedListing {
        seller_pubky,
        listing_id,
        server_revision: revision,
        total_quantity: total,
        available_quantity: available,
        reserved_quantity: reserved,
        sold_quantity: sold,
        made_to_order,
    }) = row
    else {
        return finish_without_mutation(
            tx,
            inventory_error(
                StatusCode::NOT_FOUND,
                "listing_not_found",
                "The listing was not found.",
                None,
            ),
        )
        .await;
    };
    let rows: Vec<VariantRow> = match sqlx::query_as(
        "SELECT variant_id, sku, enabled, total_quantity, available_quantity, \
                reserved_quantity, sold_quantity, made_to_order \
         FROM listing_variant_inventory WHERE listing_aggregate_id = $1 \
         ORDER BY position, variant_id",
    )
    .bind(&aggregate_id)
    .fetch_all(&mut *tx)
    .await
    {
        Ok(rows) => rows,
        Err(_) => return internal_error(),
    };
    let variants = variant_stock::tracks_variants(&rows)
        .then(|| rows.iter().map(VariantStockView::from_row).collect());
    let projection = InventoryProjection {
        schema_version: 1,
        kind: "inventory_projection",
        aggregate_id,
        seller_pubky,
        listing_id,
        server_revision: revision,
        stock: StockView::new(total, available, reserved, sold, made_to_order),
        variants,
    };
    match tx.commit().await {
        Ok(()) => (StatusCode::OK, Json(projection)).into_response(),
        Err(_) => internal_error(),
    }
}

/// Deterministic schema source consumed by the executable contract test.
pub fn inventory_adjust_schema() -> Value {
    let mut schema = serde_json::to_value(schema_for!(InventoryAdjustRequest))
        .expect("inventory request schema serializes");
    schema["properties"]["delta"]["not"] = json!({"const": 0});
    schema
}

pub fn inventory_projection_schema() -> Value {
    serde_json::to_value(schema_for!(InventoryProjection))
        .expect("inventory projection schema serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_rate_defaults_and_bounds_are_single_source() {
        assert_eq!(
            InventoryRateConfig::from_values(None, None, None).unwrap(),
            InventoryRateConfig {
                authenticated_per_minute: 120,
                anonymous_per_minute: 20,
                burst_multiplier: 2,
            }
        );
        for (authenticated, anonymous, burst) in [
            (Some("0"), None, None),
            (Some("10001"), None, None),
            (Some("abc"), None, None),
            (None, Some("0"), None),
            (None, None, Some("0")),
            (Some("3000"), None, Some("10")),
        ] {
            assert!(
                InventoryRateConfig::from_values(authenticated, anonymous, burst).is_err(),
                "invalid settings must fail: {authenticated:?} {anonymous:?} {burst:?}"
            );
        }
    }

    #[test]
    fn request_hash_is_rfc8785_deterministic_and_changed_body_differs() {
        let first = br#"{
            "kind":"inventory.adjust",
            "schema_version":1,
            "listing_id":"boots_01",
            "aggregate_id":"listing:yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy_boots_01",
            "delta":1,
            "expected_revision":1,
            "idempotency_key":"00000000-0000-4000-8000-000000000001"
        }"#;
        let reordered = br#"{
            "idempotency_key":"00000000-0000-4000-8000-000000000001",
            "expected_revision":1,
            "delta":1,
            "aggregate_id":"listing:yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy_boots_01",
            "listing_id":"boots_01",
            "schema_version":1,
            "kind":"inventory.adjust"
        }"#;
        let a = validate_request(first).expect("valid");
        let b = validate_request(reordered).expect("valid");
        assert_eq!(a.request_hash, b.request_hash);
        let mut changed: InventoryAdjustRequest = serde_json::from_slice(first).expect("valid");
        changed.delta = 2;
        let changed =
            validate_request(&serde_json::to_vec(&changed).expect("changed request serializes"))
                .expect("changed request validates");
        assert_ne!(a.request_hash, changed.request_hash);
    }

    fn request_bytes(idempotency_key: &str, delta: i64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "kind": "inventory.adjust",
            "aggregate_id": format!("listing:{}_boots_01", "y".repeat(52)),
            "listing_id": "boots_01",
            "expected_revision": 1,
            "delta": delta,
            "idempotency_key": idempotency_key,
        }))
        .expect("request serializes")
    }

    #[test]
    fn runtime_rejects_nil_unsupported_version_variant_and_zero_delta() {
        for (idempotency_key, delta) in [
            ("00000000-0000-0000-8000-000000000001", 1),
            ("00000000-0000-9000-8000-000000000001", 1),
            ("00000000-0000-4000-7000-000000000001", 1),
            ("00000000-0000-4000-8000-000000000001", 0),
        ] {
            assert!(
                validate_request(&request_bytes(idempotency_key, delta)).is_err(),
                "runtime accepted idempotency_key={idempotency_key}, delta={delta}"
            );
        }
    }

    #[test]
    fn request_schema_requires_rfc_variant_versions_one_through_eight_and_nonzero_delta() {
        let schema = inventory_adjust_schema();
        assert_eq!(
            schema.pointer("/properties/idempotency_key/pattern"),
            Some(&json!(
                r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"
            ))
        );
        assert_eq!(
            schema.pointer("/properties/delta/not/const"),
            Some(&json!(0)),
            "published schema must reject the zero delta that runtime rejects"
        );
    }
}
