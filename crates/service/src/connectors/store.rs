//! Connections, sealed credentials and recipient keys, a merchant's own app
//! credentials, mappings, product selection and seller alerts.
//!
//! Every read that returns a connection to a caller filters by the owning
//! seller in SQL, so another seller's connection id behaves exactly like an
//! unknown id. The credential columns are read in two places
//! ([`open_connection`], [`open_app`]) and their plaintext only ever reaches a
//! provider call.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres};
use uuid::Uuid;

use super::config::MAX_CONNECTIONS_PER_SELLER;
use super::keys::{app_credential_aad, credential_aad, recipient_key_aad, ConnectorKeys};
use super::provider::{AppContext, AppKind, ConnectionContext, CredentialSecret, ProviderKind};
use super::recipient::NewRecipientKey;
use crate::clock::Clock;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ConnectionRow {
    pub id: Uuid,
    pub seller_pubky: String,
    pub provider: String,
    pub shop: String,
    pub app_kind: String,
    pub variant_mode: String,
    pub status: String,
    pub scopes: Vec<String>,
    pub missing_scopes: Vec<String>,
    pub connect_state_hash: Option<Vec<u8>>,
    pub state_expires_at: Option<DateTime<Utc>>,
    pub connect_expires_at: Option<DateTime<Utc>>,
    pub connected_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub last_error_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub const CONNECTION_COLUMNS: &str = "id, seller_pubky, provider, shop, app_kind, variant_mode, status, \
     scopes, missing_scopes, connect_state_hash, state_expires_at, connect_expires_at, connected_at, \
     last_error, last_error_at, created_at, updated_at";

/// The states in which a connection holds an access credential for the store.
pub const LIVE_STATES: &str = "'connected', 'needs_attention', 'error'";

impl ConnectionRow {
    pub fn provider_kind(&self) -> Option<ProviderKind> {
        ProviderKind::parse(&self.provider)
    }

    pub fn app_kind(&self) -> AppKind {
        AppKind::parse(&self.app_kind).unwrap_or(AppKind::None)
    }

    pub fn is_split(&self) -> bool {
        self.variant_mode == "split"
    }

    pub fn is_live(&self) -> bool {
        matches!(
            self.status.as_str(),
            "connected" | "needs_attention" | "error"
        )
    }
}

pub fn hash_state(state: &str) -> Vec<u8> {
    Sha256::digest(state.as_bytes()).to_vec()
}

#[derive(Debug)]
pub enum ConnectError {
    AlreadyConnected,
    LimitReached,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for ConnectError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Creates the draft connection for `(seller, provider, shop)`, or returns
/// the seller's existing one so the URLs already configured at the store keep
/// working. An unexpired draft keeps whatever was saved on it and only has its
/// expiry (and, for WooCommerce, its nonce) renewed. A connection the seller
/// disconnected, that expired, or whose credential the store rejected starts
/// a fresh draft on the same id; its store access secret is deleted, and its
/// app credentials survive only when the pair is still usable. A connected
/// store is refused. Expired drafts of the seller are deleted first, so they
/// never count toward the limit.
#[allow(clippy::too_many_arguments)]
pub async fn begin_draft(
    pool: &PgPool,
    now: DateTime<Utc>,
    seller_pubky: &str,
    provider: ProviderKind,
    shop: &str,
    app_kind: AppKind,
    state_hash: Option<&[u8]>,
    expires_at: DateTime<Utc>,
) -> Result<ConnectionRow, ConnectError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('connector-seller|' || $1, 0))")
        .bind(seller_pubky)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "DELETE FROM connector_connections \
         WHERE seller_pubky = $1 AND status = 'draft' AND connect_expires_at <= $2",
    )
    .bind(seller_pubky)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    let existing: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT id, status FROM connector_connections \
         WHERE seller_pubky = $1 AND provider = $2 AND shop = $3 FOR UPDATE",
    )
    .bind(seller_pubky)
    .bind(provider.as_str())
    .bind(shop)
    .fetch_optional(&mut *tx)
    .await?;
    if matches!(&existing, Some((_, status)) if matches!(status.as_str(), "connected" | "needs_attention"))
    {
        return Err(ConnectError::AlreadyConnected);
    }
    if existing.is_none() {
        let held: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM connector_connections \
             WHERE seller_pubky = $1 AND status <> 'disconnected'",
        )
        .bind(seller_pubky)
        .fetch_one(&mut *tx)
        .await?;
        if held >= MAX_CONNECTIONS_PER_SELLER {
            return Err(ConnectError::LimitReached);
        }
    }
    let row: ConnectionRow = match existing {
        Some((id, status)) => {
            if status != "draft" {
                sqlx::query("DELETE FROM connector_credentials WHERE connection_id = $1")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM connector_recipient_keys WHERE connection_id = $1")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "UPDATE connector_app_credentials SET retain_until = NULL WHERE connection_id = $1",
                )
                .bind(id)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query_as(&format!(
                "UPDATE connector_connections SET status = 'draft', app_kind = $5, \
                 connect_state_hash = $2, state_expires_at = CASE WHEN $2::bytea IS NULL THEN NULL ELSE $3 END, \
                 connect_expires_at = $3, connected_at = NULL, last_error = NULL, \
                 last_error_at = NULL, scopes = '{{}}', missing_scopes = '{{}}', updated_at = $4 \
                 WHERE id = $1 RETURNING {CONNECTION_COLUMNS}"
            ))
            .bind(id)
            .bind(state_hash)
            .bind(expires_at)
            .bind(now)
            .bind(app_kind.as_str())
            .fetch_one(&mut *tx)
            .await?
        }
        None => {
            sqlx::query_as(&format!(
                "INSERT INTO connector_connections \
                 (id, seller_pubky, provider, shop, app_kind, status, connect_state_hash, \
                  state_expires_at, connect_expires_at, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, 'draft', $6, \
                         CASE WHEN $6::bytea IS NULL THEN NULL ELSE $7 END, $7, $8, $8) \
                 RETURNING {CONNECTION_COLUMNS}"
            ))
            .bind(Uuid::new_v4())
            .bind(seller_pubky)
            .bind(provider.as_str())
            .bind(shop)
            .bind(app_kind.as_str())
            .bind(state_hash)
            .bind(expires_at)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(row)
}

/// The connection a callback's state value names, if the state has not
/// expired. The state is single use: [`complete_connect`] clears it.
pub async fn pending_by_state(
    pool: &PgPool,
    provider: ProviderKind,
    state: &str,
    now: DateTime<Utc>,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections \
         WHERE connect_state_hash = $1 AND provider = $2 \
           AND status IN ('draft', 'needs_attention', 'error') AND state_expires_at > $3"
    ))
    .bind(hash_state(state))
    .bind(provider.as_str())
    .bind(now)
    .fetch_optional(pool)
    .await
}

/// A verified launch replaces the connection's single-use state with the one
/// sent to the store. Only a live draft, or a connection that needs another
/// install, accepts one.
pub async fn bind_launch(
    pool: &PgPool,
    id: Uuid,
    state_hash: &[u8],
    state_expires_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "UPDATE connector_connections SET connect_state_hash = $2, state_expires_at = $3, \
         updated_at = $4 \
         WHERE id = $1 AND ((status = 'draft' AND connect_expires_at > $4) \
                            OR status IN ('needs_attention', 'error')) \
         RETURNING {CONNECTION_COLUMNS}"
    ))
    .bind(id)
    .bind(state_hash)
    .bind(state_expires_at)
    .bind(now)
    .fetch_optional(pool)
    .await
}

/// Removes a draft that [`begin_draft`] just inserted when the provider then
/// refused the connect, so a refused attempt leaves nothing behind and never
/// counts toward the seller's limit. A draft that already existed (a restart
/// of the same store, whose row `begin_draft` reuses and updates) is kept: it
/// has `updated_at` after `created_at`, a fresh insert has them equal.
pub async fn discard_new_draft(pool: &PgPool, id: Uuid) -> Result<bool, sqlx::Error> {
    let removed = sqlx::query(
        "DELETE FROM connector_connections \
         WHERE id = $1 AND status = 'draft' AND created_at = updated_at",
    )
    .bind(id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(removed == 1)
}

#[derive(Debug)]
pub enum CompleteError {
    /// The state was already used or the connection changed meanwhile.
    Stale,
    /// Another seller holds a live connection to this store.
    ShopInUse,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for CompleteError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Seals the store credential, stores a new recipient key and marks the
/// connection `connected` (or `needs_attention` with `missing_scopes`), in one
/// transaction that also consumes the state value.
#[allow(clippy::too_many_arguments)]
pub async fn complete_connect(
    pool: &PgPool,
    keys: &ConnectorKeys,
    now: DateTime<Utc>,
    pending: &ConnectionRow,
    secret: &CredentialSecret,
    scopes: &[String],
    missing_scopes: &[String],
    recipient: &NewRecipientKey,
) -> Result<ConnectionRow, CompleteError> {
    let aad = credential_aad(&pending.seller_pubky, &pending.provider, &pending.shop);
    let sealed = keys.seal(&aad, secret.expose());
    let key_aad = recipient_key_aad(
        &pending.seller_pubky,
        &pending.provider,
        &pending.shop,
        &recipient.key_id,
    );
    let sealed_secret = keys.seal(&key_aad, recipient.secret());
    let status = if missing_scopes.is_empty() {
        "connected"
    } else {
        "needs_attention"
    };
    let mut tx = pool.begin().await?;
    let claimed = sqlx::query_as::<_, ConnectionRow>(&format!(
        "UPDATE connector_connections SET status = $5, connect_state_hash = NULL, \
         state_expires_at = NULL, connect_expires_at = NULL, scopes = $3, missing_scopes = $6, \
         connected_at = $4, last_error = NULL, last_error_at = NULL, catalog_retry_after = NULL, \
         updated_at = $4 \
         WHERE id = $1 AND status IN ('draft', 'needs_attention', 'error') \
           AND connect_state_hash = $2 AND (status <> 'draft' OR connect_expires_at > $4) \
         RETURNING {CONNECTION_COLUMNS}"
    ))
    .bind(pending.id)
    .bind(pending.connect_state_hash.as_deref())
    .bind(scopes)
    .bind(now)
    .bind(status)
    .bind(missing_scopes)
    .fetch_optional(&mut *tx)
    .await;
    let claimed = match claimed {
        Ok(claimed) => claimed,
        Err(sqlx::Error::Database(database)) if database.is_unique_violation() => {
            return Err(CompleteError::ShopInUse);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(connected) = claimed else {
        return Err(CompleteError::Stale);
    };
    sqlx::query(
        "INSERT INTO connector_credentials (connection_id, sealed, created_at, updated_at) \
         VALUES ($1, $2, $3, $3) \
         ON CONFLICT (connection_id) DO UPDATE SET sealed = EXCLUDED.sealed, \
             updated_at = EXCLUDED.updated_at",
    )
    .bind(connected.id)
    .bind(&sealed)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO connector_recipient_keys \
         (connection_id, key_id, public_key, sealed_secret, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $5) \
         ON CONFLICT (connection_id) DO UPDATE SET key_id = EXCLUDED.key_id, \
             public_key = EXCLUDED.public_key, sealed_secret = EXCLUDED.sealed_secret, \
             updated_at = EXCLUDED.updated_at",
    )
    .bind(connected.id)
    .bind(&recipient.key_id)
    .bind(&recipient.public_key[..])
    .bind(&sealed_secret)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(connected)
}

/// The install completed but something still needs the seller (a webhook
/// subscription that could not be registered).
pub async fn set_attention(
    pool: &PgPool,
    id: Uuid,
    message: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE connector_connections SET status = 'needs_attention', last_error = $2, \
         last_error_at = $3, updated_at = $3 WHERE id = $1 AND status IN ('connected', 'needs_attention')",
    )
    .bind(id)
    .bind(truncate(message, 500))
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

// === A merchant's own app credentials ========================================

#[derive(Debug)]
pub enum SaveAppError {
    /// The connection is not one that takes a merchant's app credentials, or
    /// it is gone, expired or disconnected.
    NotAvailable,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for SaveAppError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Seals the merchant's client id and secret for this connection, replacing
/// any pair already saved. Allowed on an unexpired draft and on a live
/// connection ("replace credentials").
pub async fn save_app_credentials(
    pool: &PgPool,
    keys: &ConnectorKeys,
    now: DateTime<Utc>,
    connection: &ConnectionRow,
    client_id: &str,
    client_secret: &str,
) -> Result<(), SaveAppError> {
    let plaintext = serde_json::to_vec(&json!({
        "client_id": client_id,
        "client_secret": client_secret,
    }))
    .expect("app credentials serialize");
    let aad = app_credential_aad(
        &connection.seller_pubky,
        &connection.provider,
        &connection.shop,
        &connection.id,
    );
    let sealed = keys.seal(&aad, &plaintext);
    let mut tx = pool.begin().await?;
    let usable: Option<(String, String)> = sqlx::query_as(
        "SELECT status, app_kind FROM connector_connections \
         WHERE id = $1 AND seller_pubky = $2 \
           AND (status <> 'draft' OR connect_expires_at > $3) FOR UPDATE",
    )
    .bind(connection.id)
    .bind(&connection.seller_pubky)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status, app_kind)) = usable else {
        return Err(SaveAppError::NotAvailable);
    };
    if status == "disconnected" || app_kind != AppKind::Custom.as_str() {
        return Err(SaveAppError::NotAvailable);
    }
    sqlx::query(
        "INSERT INTO connector_app_credentials (connection_id, sealed, retain_until, created_at, updated_at) \
         VALUES ($1, $2, NULL, $3, $3) \
         ON CONFLICT (connection_id) DO UPDATE SET sealed = EXCLUDED.sealed, retain_until = NULL, \
             updated_at = EXCLUDED.updated_at",
    )
    .bind(connection.id)
    .bind(&sealed)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn has_app_credentials(pool: &PgPool, connection_id: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM connector_app_credentials WHERE connection_id = $1)",
    )
    .bind(connection_id)
    .fetch_one(pool)
    .await
}

/// Opens the connection's own app credentials, whatever the connection's
/// state: a webhook that follows an uninstall still needs them. `None` when
/// none are saved (or they were deleted).
pub async fn open_app(
    pool: &PgPool,
    keys: &ConnectorKeys,
    row: &ConnectionRow,
) -> Result<Option<AppContext>, OpenError> {
    let sealed: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT sealed FROM connector_app_credentials WHERE connection_id = $1")
            .bind(row.id)
            .fetch_optional(pool)
            .await?;
    let Some(sealed) = sealed else {
        return Ok(None);
    };
    let aad = app_credential_aad(&row.seller_pubky, &row.provider, &row.shop, &row.id);
    let mut opened = keys
        .open(&aad, &sealed)
        .map_err(|_| OpenError::Unreadable)?;
    #[derive(serde::Deserialize)]
    struct Pair {
        client_id: String,
        client_secret: String,
    }
    let parsed = serde_json::from_slice::<Pair>(&opened);
    opened.fill(0);
    let pair = parsed.map_err(|_| OpenError::Unreadable)?;
    Ok(Some(AppContext {
        connection_id: row.id,
        client_id: pair.client_id,
        client_secret: CredentialSecret::new(pair.client_secret.into_bytes()),
    }))
}

pub async fn delete_app_credentials(pool: &PgPool, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM connector_app_credentials WHERE connection_id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PurgeReport {
    pub drafts: u64,
    pub app_secrets: u64,
}

/// Deletes drafts that expired (with everything saved on them) and app
/// credentials whose retention after a disconnect or uninstall ended.
pub async fn purge_expired(pool: &PgPool, now: DateTime<Utc>) -> Result<PurgeReport, sqlx::Error> {
    let drafts = sqlx::query(
        "DELETE FROM connector_connections WHERE status = 'draft' AND connect_expires_at <= $1",
    )
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    let app_secrets = sqlx::query(
        "DELETE FROM connector_app_credentials WHERE retain_until IS NOT NULL AND retain_until <= $1",
    )
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(PurgeReport {
        drafts,
        app_secrets,
    })
}

pub async fn get_owned(
    pool: &PgPool,
    seller_pubky: &str,
    id: Uuid,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections \
         WHERE id = $1 AND seller_pubky = $2"
    ))
    .bind(id)
    .bind(seller_pubky)
    .fetch_optional(pool)
    .await
}

pub async fn get(pool: &PgPool, id: Uuid) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// The seller's connections that are not gone: drafts that have not expired
/// and every live one.
pub async fn list_for_seller(
    pool: &PgPool,
    seller_pubky: &str,
    now: DateTime<Utc>,
) -> Result<Vec<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections \
         WHERE seller_pubky = $1 AND status <> 'disconnected' \
           AND (status <> 'draft' OR connect_expires_at > $2) ORDER BY created_at, id"
    ))
    .bind(seller_pubky)
    .bind(now)
    .fetch_all(pool)
    .await
}

/// The live connection a webhook for `(provider, shop)` belongs to.
pub async fn live_for_shop(
    pool: &PgPool,
    provider: ProviderKind,
    shop: &str,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections \
         WHERE provider = $1 AND shop = $2 AND status IN ({LIVE_STATES})"
    ))
    .bind(provider.as_str())
    .bind(shop)
    .fetch_optional(pool)
    .await
}

/// Connected stores whose stock the poller should read.
pub async fn connected_with_mappings(pool: &PgPool) -> Result<Vec<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {CONNECTION_COLUMNS} FROM connector_connections c \
         WHERE c.status IN ('connected', 'needs_attention') \
           AND EXISTS (SELECT 1 FROM connector_variant_map m WHERE m.connection_id = c.id) \
         ORDER BY c.id"
    ))
    .fetch_all(pool)
    .await
}

#[derive(Debug)]
pub enum OpenError {
    /// The connection has no credential (draft or disconnected).
    Unavailable,
    /// The stored credential opens under neither configured key.
    Unreadable,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for OpenError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Opens the connection's store credential for one provider call. The app
/// (a merchant's own client id and secret) is added by
/// [`super::ConnectorRuntime::open`].
pub async fn open_connection(
    pool: &PgPool,
    keys: &ConnectorKeys,
    row: &ConnectionRow,
) -> Result<ConnectionContext, OpenError> {
    if !row.is_live() {
        return Err(OpenError::Unavailable);
    }
    let sealed: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT sealed FROM connector_credentials WHERE connection_id = $1")
            .bind(row.id)
            .fetch_optional(pool)
            .await?;
    let Some(sealed) = sealed else {
        return Err(OpenError::Unavailable);
    };
    let aad = credential_aad(&row.seller_pubky, &row.provider, &row.shop);
    let opened = keys
        .open(&aad, &sealed)
        .map_err(|_| OpenError::Unreadable)?;
    Ok(ConnectionContext {
        connection_id: row.id,
        seller_pubky: row.seller_pubky.clone(),
        shop: row.shop.clone(),
        scopes: row.scopes.clone(),
        credentials: CredentialSecret::new(opened),
        app: None,
    })
}

/// The connection's recipient key: its id and public half, for the public
/// connector status and for checkout to match an envelope against.
pub async fn recipient_public(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<Option<(String, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT key_id, public_key FROM connector_recipient_keys WHERE connection_id = $1",
    )
    .bind(connection_id)
    .fetch_optional(pool)
    .await
}

/// Opens the recipient secret of the connection whose key id the order's
/// envelope names. Only the worker, while pushing an opted-in order, calls
/// this.
pub async fn open_recipient_secret(
    pool: &PgPool,
    keys: &ConnectorKeys,
    row: &ConnectionRow,
    key_id: &str,
) -> Result<Option<[u8; 32]>, OpenError> {
    let sealed: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT sealed_secret FROM connector_recipient_keys \
         WHERE connection_id = $1 AND key_id = $2",
    )
    .bind(row.id)
    .bind(key_id)
    .fetch_optional(pool)
    .await?;
    let Some(sealed) = sealed else {
        return Ok(None);
    };
    let aad = recipient_key_aad(&row.seller_pubky, &row.provider, &row.shop, key_id);
    let mut opened = keys
        .open(&aad, &sealed)
        .map_err(|_| OpenError::Unreadable)?;
    let secret = <[u8; 32]>::try_from(opened.as_slice()).map_err(|_| OpenError::Unreadable);
    opened.fill(0);
    secret.map(Some)
}

/// One store a buyer may share an address with, for the public status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicStore {
    pub provider: String,
    pub shop: String,
    pub key_id: String,
    pub public_key: Vec<u8>,
}

/// The seller's connected stores that can receive an opted-in address.
pub async fn public_stores(
    pool: &PgPool,
    seller_pubky: &str,
) -> Result<Vec<PublicStore>, sqlx::Error> {
    let rows: Vec<(String, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT c.provider, c.shop, k.key_id, k.public_key \
         FROM connector_connections c JOIN connector_recipient_keys k ON k.connection_id = c.id \
         WHERE c.seller_pubky = $1 AND c.status = 'connected' ORDER BY c.created_at, c.id",
    )
    .bind(seller_pubky)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(provider, shop, key_id, public_key)| PublicStore {
            provider,
            shop,
            key_id,
            public_key,
        })
        .collect())
}

/// Deletes the store credential, the recipient key, the mappings and the
/// product selection and marks the connection disconnected. Idempotent.
///
/// The merchant's own app credentials are deleted at once when the
/// connection never completed an install (nothing can arrive for it), and
/// otherwise kept until `retain_app_secret_until`: Shopify sends its privacy
/// webhooks to the connection's URL after an uninstall and they can only be
/// verified with that secret. `shop/redact` ends the retention early.
pub async fn disconnect(
    pool: &PgPool,
    id: Uuid,
    clock: &dyn Clock,
    retain_app_secret_until: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let now = clock.now();
    let mut tx = pool.begin().await?;
    // The connection row first: anything that swaps the credential holds this
    // lock while it does, so a swap either completes before the delete below
    // or finds the connection disconnected.
    let found: Option<(bool, String)> = sqlx::query_as(
        "SELECT connected_at IS NOT NULL, seller_pubky FROM connector_connections \
         WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let installed = found.as_ref().map(|(installed, _)| *installed);
    let links = super::product_sync::lock_links(&mut tx, clock, id).await?;
    for table in [
        "connector_credentials",
        "connector_recipient_keys",
        "connector_variant_map",
        "connector_product_selection",
        "connector_catalog_poll_state",
    ] {
        sqlx::query(&format!("DELETE FROM {table} WHERE connection_id = $1"))
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    if installed == Some(true) {
        sqlx::query(
            "UPDATE connector_app_credentials SET \
             retain_until = COALESCE(retain_until, $2) WHERE connection_id = $1",
        )
        .bind(id)
        .bind(retain_app_secret_until)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query("DELETE FROM connector_app_credentials WHERE connection_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    let changed = sqlx::query(
        "UPDATE connector_connections SET status = 'disconnected', connect_state_hash = NULL, \
         state_expires_at = NULL, connect_expires_at = NULL, \
         catalog_walk_generation = catalog_walk_generation + 1, \
         catalog_walk_refresh_prepared_at = NULL, catalog_retry_after = NULL, updated_at = $2 \
         WHERE id = $1 AND status <> 'disconnected'",
    )
    .bind(id)
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if let Some((_, seller_pubky)) = &found {
        crate::variant_stock::end_unlinked_made_to_order(&mut tx, seller_pubky, now).await?;
    }
    super::product_sync::apply_links(&mut tx, id, &links).await?;
    tx.commit().await?;
    Ok(changed > 0)
}

/// Records why a connection is unhealthy. A message is a provider error
/// code or a short fixed phrase, never provider response text.
pub async fn mark_error(
    pool: &PgPool,
    id: Uuid,
    message: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "UPDATE connector_connections SET status = 'error', last_error = $2, \
         last_error_at = $3, updated_at = $3 WHERE id = $1 AND status IN ({LIVE_STATES})"
    ))
    .bind(id)
    .bind(truncate(message, 500))
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub fn truncate(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

/// A listing that combined several store variants and was unmapped when the
/// connection switched to `split`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnmappedListing {
    pub listing_id: String,
    /// How many variant mappings the listing had.
    pub mappings_removed: i64,
}

/// What switching the variant mode did.
#[derive(Debug)]
pub struct VariantSwitch {
    pub connection: ConnectionRow,
    /// Listings unmapped because they combined several store variants; empty
    /// unless the connection switched to `split`.
    pub unmapped: Vec<UnmappedListing>,
}

/// Sets how the connection's store variants relate to Pubky listings
/// (`native` or `split`). Switching to `split` unmaps every listing that
/// combines several store variants (all of its mappings: which one the listing
/// keeps is the seller's call), in the same transaction, and raises a
/// `listings_unmapped` alert naming them. The seller then re-imports each
/// store variant as its own listing or ends the combined one; the product
/// selection is left as it was, so the catalog still offers them. Nothing is
/// refused: an unmapped listing is the starting point of that fix, and a
/// refusal that told the seller to unmap first would send them in a circle.
pub async fn set_variant_mode(
    pool: &PgPool,
    connection: &ConnectionRow,
    split: bool,
    clock: &dyn Clock,
) -> Result<VariantSwitch, sqlx::Error> {
    let now = clock.now();
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('connector-map|' || $1::text, 0))")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    // The connection row before the sync lock, as a mapping save takes them.
    sqlx::query("SELECT 1 FROM connector_connections WHERE id = $1 FOR UPDATE")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    let links = super::product_sync::lock_links(&mut tx, clock, connection.id).await?;
    let mut unmapped = Vec::new();
    if split {
        let removed: Vec<(String, i64)> = sqlx::query_as(
            "WITH combined AS ( \
                 SELECT listing_id FROM connector_variant_map WHERE connection_id = $1 \
                 GROUP BY listing_id HAVING COUNT(*) > 1), \
             gone AS ( \
                 DELETE FROM connector_variant_map m USING combined c \
                 WHERE m.connection_id = $1 AND m.listing_id = c.listing_id \
                 RETURNING m.listing_id) \
             SELECT listing_id, COUNT(*) FROM gone GROUP BY listing_id ORDER BY listing_id",
        )
        .bind(connection.id)
        .fetch_all(&mut *tx)
        .await?;
        unmapped = removed
            .into_iter()
            .map(|(listing_id, mappings_removed)| UnmappedListing {
                listing_id,
                mappings_removed,
            })
            .collect();
    }
    let row: ConnectionRow = sqlx::query_as(&format!(
        "UPDATE connector_connections \
         SET variant_mode = $2, \
             catalog_walk_generation = CASE WHEN $5 THEN catalog_walk_generation + 1 \
                                            ELSE catalog_walk_generation END, \
             updated_at = $3 \
         WHERE id = $1 AND seller_pubky = $4 RETURNING {CONNECTION_COLUMNS}"
    ))
    .bind(connection.id)
    .bind(if split { "split" } else { "native" })
    .bind(now)
    .bind(&connection.seller_pubky)
    .bind(!unmapped.is_empty())
    .fetch_one(&mut *tx)
    .await?;
    if !unmapped.is_empty() {
        sqlx::query("DELETE FROM connector_catalog_poll_state WHERE connection_id = $1")
            .bind(connection.id)
            .execute(&mut *tx)
            .await?;
        crate::variant_stock::end_unlinked_made_to_order(&mut tx, &connection.seller_pubky, now)
            .await?;
        super::product_sync::apply_links(&mut tx, connection.id, &links).await?;
        let names = unmapped
            .iter()
            .map(|listing| {
                format!(
                    "{} ({} variants)",
                    listing.listing_id, listing.mappings_removed
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        raise_alert(
            &mut *tx,
            now,
            &row,
            AlertKind::ListingsUnmapped,
            None,
            &format!(
                "Switching to split variant mode unmapped {} listing{} that combined several store variants: {names}. \
                 In split mode each store variant is its own Pubky listing: re-import each variant from the store's \
                 catalog as a separate listing, or end the combined listing. Orders for an unmapped listing are not \
                 sent to the store until it is mapped again.",
                unmapped.len(),
                if unmapped.len() == 1 { "" } else { "s" },
            ),
            &format!("listings-unmapped|{}|{}", row.id, crate::clock::format_timestamp(now)),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(VariantSwitch {
        connection: row,
        unmapped,
    })
}

// === Mappings and product selection ==========================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct MappingRow {
    pub listing_id: String,
    pub variant_id: String,
    pub provider_product_id: String,
    pub provider_variant_id: String,
    pub sku: Option<String>,
}

pub async fn list_mappings(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<Vec<MappingRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT listing_id, variant_id, provider_product_id, provider_variant_id, sku \
         FROM connector_variant_map WHERE connection_id = $1 \
         ORDER BY listing_id, variant_id",
    )
    .bind(connection_id)
    .fetch_all(pool)
    .await
}

#[derive(Debug)]
pub enum MappingError {
    /// A listing id the seller does not own (or that is deleted).
    UnknownListing(String),
    /// A uniqueness violation: the pair is already mapped to something else.
    Conflict,
    /// In `split` mode each store variant has its own listing, so a listing
    /// appears in the mapping once.
    SharedListing(String),
    Database(sqlx::Error),
}

impl From<sqlx::Error> for MappingError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Replaces the connection's whole mapping set in one transaction. A product
/// that has a mapping is always selected, so the selection gains every mapped
/// product. The caller has already rejected duplicates inside the request;
/// the unique constraints still stand behind it for a concurrent writer. The
/// connection is marked for a stock refresh, so newly linked listings take the
/// store's stock on the worker's next tick.
pub async fn replace_mappings(
    pool: &PgPool,
    connection: &ConnectionRow,
    mappings: &[MappingRow],
    clock: &dyn Clock,
) -> Result<(), MappingError> {
    let now = clock.now();
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('connector-map|' || $1::text, 0))")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    let still_live: Option<(String, String)> = sqlx::query_as(
        "SELECT status, variant_mode FROM connector_connections \
         WHERE id = $1 AND seller_pubky = $2 FOR UPDATE",
    )
    .bind(connection.id)
    .bind(&connection.seller_pubky)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status, variant_mode)) = still_live else {
        return Err(MappingError::Database(sqlx::Error::RowNotFound));
    };
    if !matches!(status.as_str(), "connected" | "needs_attention" | "error") {
        return Err(MappingError::Database(sqlx::Error::RowNotFound));
    }
    let links = super::product_sync::lock_links(&mut tx, clock, connection.id).await?;
    if variant_mode == "split" {
        let mut seen = std::collections::HashSet::new();
        if let Some(shared) = mappings
            .iter()
            .find(|mapping| !seen.insert(mapping.listing_id.as_str()))
        {
            return Err(MappingError::SharedListing(shared.listing_id.clone()));
        }
    }
    let listing_ids: Vec<String> = mappings
        .iter()
        .map(|mapping| mapping.listing_id.clone())
        .collect();
    let owned: Vec<String> = sqlx::query_scalar(
        "SELECT listing_id FROM listings \
         WHERE seller_pubky = $1 AND listing_id = ANY($2) AND deleted_at IS NULL",
    )
    .bind(&connection.seller_pubky)
    .bind(&listing_ids)
    .fetch_all(&mut *tx)
    .await?;
    if let Some(unknown) = listing_ids.iter().find(|id| !owned.contains(id)) {
        return Err(MappingError::UnknownListing(unknown.clone()));
    }
    sqlx::query("DELETE FROM connector_variant_map WHERE connection_id = $1")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    if !mappings.is_empty() {
        let mut ids = Vec::with_capacity(mappings.len());
        let mut listing_col = Vec::with_capacity(mappings.len());
        let mut variant_col = Vec::with_capacity(mappings.len());
        let mut provider_product_col = Vec::with_capacity(mappings.len());
        let mut provider_variant_col = Vec::with_capacity(mappings.len());
        let mut sku_col: Vec<Option<&str>> = Vec::with_capacity(mappings.len());
        for mapping in mappings {
            ids.push(Uuid::new_v4());
            listing_col.push(mapping.listing_id.as_str());
            variant_col.push(mapping.variant_id.as_str());
            provider_product_col.push(mapping.provider_product_id.as_str());
            provider_variant_col.push(mapping.provider_variant_id.as_str());
            sku_col.push(mapping.sku.as_deref());
        }
        let inserted = sqlx::query(
            "INSERT INTO connector_variant_map \
             (id, connection_id, listing_id, variant_id, provider_product_id, \
              provider_variant_id, sku, created_at, updated_at) \
             SELECT u.id, $1, u.listing_id, u.variant_id, u.provider_product_id, \
                    u.provider_variant_id, u.sku, $2, $2 \
             FROM UNNEST($3::uuid[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[]) \
                  AS u(id, listing_id, variant_id, provider_product_id, provider_variant_id, sku)",
        )
        .bind(connection.id)
        .bind(now)
        .bind(&ids)
        .bind(&listing_col)
        .bind(&variant_col)
        .bind(&provider_product_col)
        .bind(&provider_variant_col)
        .bind(&sku_col)
        .execute(&mut *tx)
        .await;
        match inserted {
            Ok(_) => {}
            Err(sqlx::Error::Database(database)) if database.is_unique_violation() => {
                return Err(MappingError::Conflict);
            }
            Err(error) => return Err(error.into()),
        }
    }
    sqlx::query(
        "INSERT INTO connector_product_selection (connection_id, provider_product_id, selected_at) \
         SELECT DISTINCT $1, provider_product_id, $2 FROM connector_variant_map \
         WHERE connection_id = $1 ON CONFLICT DO NOTHING",
    )
    .bind(connection.id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = $2, \
             catalog_walk_generation = catalog_walk_generation + 1, \
             catalog_walk_refresh_prepared_at = $2 \
         WHERE id = $1",
    )
    .bind(connection.id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM connector_catalog_poll_state WHERE connection_id = $1")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    crate::variant_stock::end_unlinked_made_to_order(&mut tx, &connection.seller_pubky, now)
        .await?;
    super::product_sync::apply_links(&mut tx, connection.id, &links).await?;
    tx.commit().await?;
    Ok(())
}

/// Connections with mappings whose stock refresh was requested at or before
/// `now`, with the instant each was requested.
pub async fn stock_refresh_due(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> Result<Vec<(ConnectionRow, DateTime<Utc>)>, sqlx::Error> {
    let rows: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
        "SELECT c.id, c.stock_refresh_requested_at FROM connector_connections c \
         WHERE c.stock_refresh_requested_at <= $1 \
           AND (c.catalog_retry_after IS NULL OR c.catalog_retry_after <= $1) \
           AND c.status IN ('connected', 'needs_attention') \
           AND EXISTS (SELECT 1 FROM connector_variant_map m WHERE m.connection_id = c.id) \
         ORDER BY c.stock_refresh_requested_at, c.id",
    )
    .bind(now)
    .fetch_all(pool)
    .await?;
    let mut due = Vec::with_capacity(rows.len());
    for (id, requested_at) in rows {
        if let Some(connection) = get(pool, id).await? {
            due.push((connection, requested_at));
        }
    }
    Ok(due)
}

/// Defers a connection's requested stock refresh to `retry_at` after a
/// transient catalog or missing-product verification failure without clearing
/// the request or overwriting any newer mapping-save refresh, keeping
/// `catalog_walk_refresh_prepared_at` aligned so the retry shares the same
/// walk generation fence. When `record_catalog_backoff` is true, also updates
/// `catalog_retry_after` monotonically so no-cursor periodic polls and
/// concurrent refreshes honor the provider's retry deadline.
pub async fn defer_stock_refresh(
    pool: &PgPool,
    connection_id: Uuid,
    requested_at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
    expected_generation: i64,
    record_catalog_backoff: bool,
) -> Result<bool, sqlx::Error> {
    let updated = sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = $3, \
             catalog_walk_refresh_prepared_at = CASE \
                 WHEN catalog_walk_refresh_prepared_at = $2 THEN $3 \
                 ELSE catalog_walk_refresh_prepared_at \
             END, \
             catalog_retry_after = CASE \
                 WHEN $5 THEN GREATEST(COALESCE(catalog_retry_after, $3), $3) \
                 ELSE catalog_retry_after \
             END \
         WHERE id = $1 \
           AND stock_refresh_requested_at = $2 \
           AND catalog_walk_generation = $4",
    )
    .bind(connection_id)
    .bind(requested_at)
    .bind(retry_at)
    .bind(expected_generation)
    .bind(record_catalog_backoff)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// Persists a provider-imposed catalog retry deadline (`catalog_retry_after`)
/// monotonically on `connector_connections` only while `fence` still owns the
/// connection's current walk generation and cursor state, so a stale replica
/// cannot defer a newer walk while live no-cursor periodic polls and refreshes
/// both respect page-1 429/5xx backoffs.
pub async fn record_catalog_retry_after(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
    retry_at: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let current_gen: Option<i64> = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    if current_gen != Some(fence.generation) {
        tx.rollback().await?;
        return Ok(false);
    }
    match fence.token {
        Some(expected_token) => {
            let matches_token: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM connector_catalog_poll_state \
                     WHERE connection_id = $1 \
                       AND walk_generation = $2 \
                       AND walk_token = $3 \
                 )",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .bind(expected_token)
            .fetch_one(&mut *tx)
            .await?;
            if !matches_token {
                tx.rollback().await?;
                return Ok(false);
            }
        }
        None => {
            let active_in_generation: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM connector_catalog_poll_state \
                     WHERE connection_id = $1 AND walk_generation = $2 \
                 )",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .fetch_one(&mut *tx)
            .await?;
            if active_in_generation {
                tx.rollback().await?;
                return Ok(false);
            }
        }
    }
    sqlx::query(
        "UPDATE connector_connections \
         SET catalog_retry_after = GREATEST(COALESCE(catalog_retry_after, $2), $2) \
         WHERE id = $1 AND catalog_walk_generation = $3",
    )
    .bind(connection_id)
    .bind(retry_at)
    .bind(fence.generation)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Schedules a deferred page-1 catalog stock retry (for example after a
/// periodic `poll_stock` encounters a transient listing `revision_conflict`,
/// or when retiring a pre-0114 legacy frozen-payload stock webhook) without
/// pushing back an earlier pending refresh request. Stamps every live
/// connection state (including `error`, so the refresh survives until
/// credential recovery returns the connection to `connected` or
/// `needs_attention`). Returns `true` when a live connection row was updated.
pub async fn schedule_stock_refresh_retry(
    pool: &PgPool,
    connection_id: Uuid,
    retry_at: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let updated = sqlx::query(&format!(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = COALESCE(LEAST(stock_refresh_requested_at, $2), $2) \
         WHERE id = $1 AND status IN ({LIVE_STATES})"
    ))
    .bind(connection_id)
    .bind(retry_at)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// Atomically replaces a completed refresh request (`expected_requested_at`)
/// with a deferred retry timestamp (`retry_at`), or preserves any earlier
/// concurrent refresh request when a newer one arrived in the meantime.
pub async fn replace_stock_refresh_with_retry(
    pool: &PgPool,
    connection_id: Uuid,
    expected_requested_at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = CASE \
                 WHEN stock_refresh_requested_at = $2 THEN $3 \
                 ELSE COALESCE(LEAST(stock_refresh_requested_at, $3), $3) \
             END, \
             catalog_walk_refresh_prepared_at = CASE \
                 WHEN stock_refresh_requested_at = $2 THEN NULL \
                 ELSE catalog_walk_refresh_prepared_at \
             END \
         WHERE id = $1 AND status IN ({LIVE_STATES})"
    ))
    .bind(connection_id)
    .bind(expected_requested_at)
    .bind(retry_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Clears a connection's stock refresh request only when both `requested_at`
/// and `expected_generation` still match, preventing a completed or superseded
/// refresh from clearing a newer mapping-save refresh stamped at the exact same
/// timestamp (`catalog_walk_generation` ABA). Returns `true` when the row was
/// cleared.
pub async fn clear_stock_refresh(
    pool: &PgPool,
    connection_id: Uuid,
    requested_at: DateTime<Utc>,
    expected_generation: i64,
) -> Result<bool, sqlx::Error> {
    let cleared = sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = NULL, \
             catalog_walk_refresh_prepared_at = NULL \
         WHERE id = $1 \
           AND stock_refresh_requested_at = $2 \
           AND catalog_walk_generation = $3",
    )
    .bind(connection_id)
    .bind(requested_at)
    .bind(expected_generation)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(cleared == 1)
}

pub async fn selected_products(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_selection \
         WHERE connection_id = $1 ORDER BY provider_product_id",
    )
    .bind(connection_id)
    .fetch_all(pool)
    .await
}

#[derive(Debug)]
pub enum SelectionError {
    /// A mapped product cannot be unselected until its mappings are removed.
    MappedProduct(String),
    Database(sqlx::Error),
}

impl From<sqlx::Error> for SelectionError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Replaces the connection's selection of store products to publish. A
/// product that still has a mapping cannot be dropped from the selection.
pub async fn replace_selection(
    pool: &PgPool,
    connection: &ConnectionRow,
    product_ids: &[String],
    now: DateTime<Utc>,
) -> Result<(), SelectionError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('connector-map|' || $1::text, 0))")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM connector_connections WHERE id = $1 AND seller_pubky = $2 FOR UPDATE",
    )
    .bind(connection.id)
    .bind(&connection.seller_pubky)
    .fetch_optional(&mut *tx)
    .await?;
    if !matches!(
        status.as_deref(),
        Some("connected" | "needs_attention" | "error")
    ) {
        return Err(SelectionError::Database(sqlx::Error::RowNotFound));
    }
    let blocked: Option<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_variant_map \
         WHERE connection_id = $1 AND NOT (provider_product_id = ANY($2)) LIMIT 1",
    )
    .bind(connection.id)
    .bind(product_ids)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(product) = blocked {
        return Err(SelectionError::MappedProduct(product));
    }
    sqlx::query("DELETE FROM connector_product_selection WHERE connection_id = $1")
        .bind(connection.id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO connector_product_selection (connection_id, provider_product_id, selected_at) \
         SELECT $1, product, $3 FROM UNNEST($2::text[]) AS product",
    )
    .bind(connection.id)
    .bind(product_ids)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Monotonically advances the per-mapping stock epoch whenever an inbound
/// stock or made-to-order webhook is processed so any in-flight catalog poll
/// whose HTTP read started earlier is fenced from overwriting the newer stock.
pub async fn bump_mapping_stock_epoch(
    pool: &PgPool,
    connection_id: Uuid,
    provider_product_id: &str,
    provider_variant_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE connector_variant_map \
         SET stock_epoch = stock_epoch + 1 \
         WHERE connection_id = $1 AND provider_product_id = $2 AND provider_variant_id = $3",
    )
    .bind(connection_id)
    .bind(provider_product_id)
    .bind(provider_variant_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Exact mapping identity, stock epoch, and webhook revision counter captured
/// before a catalog HTTP read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingStockFence {
    pub mapping_id: Uuid,
    pub listing_id: String,
    pub variant_id: String,
    pub stock_epoch: i64,
    pub webhook_revision_bumps: i64,
}

/// Pre-read stock fences captured atomically in one snapshot immediately before
/// a catalog HTTP request: connection `catalog_walk_generation`, exact mapping
/// identity + `stock_epoch` + `webhook_revision_bumps`, and per-listing
/// `server_revision`.
#[derive(Debug, Default)]
pub struct ConnectionStockFences {
    pub walk_generation: Option<i64>,
    pub mappings: std::collections::HashMap<(String, String), MappingStockFence>,
    pub listing_revisions: std::collections::HashMap<String, i64>,
}

#[derive(sqlx::FromRow)]
struct StockFenceSnapshotRow {
    catalog_walk_generation: i64,
    mapping_id: Option<Uuid>,
    provider_product_id: Option<String>,
    provider_variant_id: Option<String>,
    listing_id: Option<String>,
    variant_id: Option<String>,
    stock_epoch: Option<i64>,
    webhook_revision_bumps: Option<i64>,
    server_revision: Option<i64>,
}

/// Draws the next strictly monotonic stock-observation sequence value from the
/// shared `connector_inbound_events_arrival_seq_seq` sequence (migration 0114),
/// establishing a single lock-free total order across inbound webhooks
/// (`arrival_seq`), live `InventoryChanged` provider reads, and catalog reads
/// (`observed_seq`) even under equal timestamps or frozen clocks.
pub async fn next_stock_observation_seq(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT nextval('connector_inbound_events_arrival_seq_seq')")
        .fetch_one(pool)
        .await
}

fn build_stock_fences(rows: Vec<StockFenceSnapshotRow>) -> ConnectionStockFences {
    let mut fences = ConnectionStockFences::default();
    for row in rows {
        fences.walk_generation = Some(row.catalog_walk_generation);
        if let (
            Some(mapping_id),
            Some(product_id),
            Some(provider_variant_id),
            Some(listing_id),
            Some(variant_id),
            Some(stock_epoch),
            Some(webhook_revision_bumps),
        ) = (
            row.mapping_id,
            row.provider_product_id,
            row.provider_variant_id,
            row.listing_id,
            row.variant_id,
            row.stock_epoch,
            row.webhook_revision_bumps,
        ) {
            if let Some(revision) = row.server_revision {
                fences
                    .listing_revisions
                    .insert(listing_id.clone(), revision);
            }
            fences.mappings.insert(
                (product_id, provider_variant_id),
                MappingStockFence {
                    mapping_id,
                    listing_id,
                    variant_id,
                    stock_epoch,
                    webhook_revision_bumps,
                },
            );
        }
    }
    fences
}

pub async fn snapshot_connection_stock_fences(
    pool: &PgPool,
    connection_id: Uuid,
    seller_pubky: &str,
) -> Result<ConnectionStockFences, sqlx::Error> {
    let rows: Vec<StockFenceSnapshotRow> = sqlx::query_as(
        "SELECT c.catalog_walk_generation, \
                m.id AS mapping_id, \
                m.provider_product_id, \
                m.provider_variant_id, \
                m.listing_id, \
                m.variant_id, \
                m.stock_epoch, \
                m.webhook_revision_bumps, \
                l.server_revision \
         FROM connector_connections c \
         LEFT JOIN connector_variant_map m ON m.connection_id = c.id \
         LEFT JOIN listings l \
           ON l.seller_pubky = $2 AND l.listing_id = m.listing_id AND l.deleted_at IS NULL \
         WHERE c.id = $1 AND c.status IN ('connected', 'needs_attention')",
    )
    .bind(connection_id)
    .bind(seller_pubky)
    .fetch_all(pool)
    .await?;
    Ok(build_stock_fences(rows))
}

/// Product-scoped pre-read stock fence snapshot for single-product verification
/// during missing-product reconciliation: reads the connection's authoritative
/// `catalog_walk_generation` plus ONLY the mappings and listing revisions for
/// `provider_product_id` via `connector_variant_map_provider_side`.
pub async fn snapshot_product_stock_fences(
    pool: &PgPool,
    connection_id: Uuid,
    seller_pubky: &str,
    provider_product_id: &str,
) -> Result<ConnectionStockFences, sqlx::Error> {
    let rows: Vec<StockFenceSnapshotRow> = sqlx::query_as(
        "SELECT c.catalog_walk_generation, \
                m.id AS mapping_id, \
                m.provider_product_id, \
                m.provider_variant_id, \
                m.listing_id, \
                m.variant_id, \
                m.stock_epoch, \
                m.webhook_revision_bumps, \
                l.server_revision \
         FROM connector_connections c \
         LEFT JOIN connector_variant_map m \
           ON m.connection_id = c.id AND m.provider_product_id = $3 \
         LEFT JOIN listings l \
           ON l.seller_pubky = $2 AND l.listing_id = m.listing_id AND l.deleted_at IS NULL \
         WHERE c.id = $1 AND c.status IN ('connected', 'needs_attention')",
    )
    .bind(connection_id)
    .bind(seller_pubky)
    .bind(provider_product_id)
    .fetch_all(pool)
    .await?;
    Ok(build_stock_fences(rows))
}

/// A live `connector_variant_map` row together with its exact UUID primary key
/// for atomic webhook fencing (`inventory::WebhookStockFence`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveMappingRow {
    pub id: Uuid,
    pub mapping: MappingRow,
}

pub async fn live_mapping_for_provider_variant(
    pool: &PgPool,
    connection_id: Uuid,
    provider_product_id: &str,
    provider_variant_id: &str,
) -> Result<Option<LiveMappingRow>, sqlx::Error> {
    let row: Option<(Uuid, String, String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT id, listing_id, variant_id, provider_product_id, provider_variant_id, sku \
         FROM connector_variant_map \
         WHERE connection_id = $1 AND provider_product_id = $2 AND provider_variant_id = $3",
    )
    .bind(connection_id)
    .bind(provider_product_id)
    .bind(provider_variant_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(id, listing_id, variant_id, provider_product_id, provider_variant_id, sku)| {
            LiveMappingRow {
                id,
                mapping: MappingRow {
                    listing_id,
                    variant_id,
                    provider_product_id,
                    provider_variant_id,
                    sku,
                },
            }
        },
    ))
}

pub async fn mapping_for_provider_variant(
    pool: &PgPool,
    connection_id: Uuid,
    provider_product_id: &str,
    provider_variant_id: &str,
) -> Result<Option<MappingRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT listing_id, variant_id, provider_product_id, provider_variant_id, sku \
         FROM connector_variant_map \
         WHERE connection_id = $1 AND provider_product_id = $2 AND provider_variant_id = $3",
    )
    .bind(connection_id)
    .bind(provider_product_id)
    .bind(provider_variant_id)
    .fetch_optional(pool)
    .await
}

pub async fn mapping_for_pubky_line(
    pool: &PgPool,
    connection_id: Uuid,
    listing_id: &str,
    variant_id: &str,
) -> Result<Option<MappingRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT listing_id, variant_id, provider_product_id, provider_variant_id, sku \
         FROM connector_variant_map \
         WHERE connection_id = $1 AND listing_id = $2 AND variant_id = $3",
    )
    .bind(connection_id)
    .bind(listing_id)
    .bind(variant_id)
    .fetch_optional(pool)
    .await
}

pub async fn mapping_count_for_listing(
    pool: &PgPool,
    connection_id: Uuid,
    listing_id: &str,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_variant_map WHERE connection_id = $1 AND listing_id = $2",
    )
    .bind(connection_id)
    .bind(listing_id)
    .fetch_one(pool)
    .await
}

// === Alerts ==================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertKind {
    PushQuarantined,
    ActionQuarantined,
    MerchantCancelled,
    MerchantRefunded,
    StoreUninstalled,
    CredentialsRejected,
    InboundFailed,
    /// A refund already mirrored to the store was reversed or reduced in
    /// Pubky. Informational: the seller corrects the store; there is nothing
    /// to retry.
    RefundReversedAfterMirror,
    /// Switching to split variant mode unmapped listings that combined several
    /// store variants; the seller re-imports or ends them.
    ListingsUnmapped,
    /// A store stock change named a variant the service cannot address: the
    /// mapping is stale. Permanent until the seller re-maps.
    VariantMappingError,
    /// The store order's total is not what the buyer paid.
    PushTotalMismatch,
    /// A paid order's listings are not linked to any product of the store,
    /// so it was not sent there. The seller links them (or confirms the sale
    /// is Pubky-only) and sends the order again.
    ListingNotLinked,
}

impl AlertKind {
    pub fn as_str(self) -> &'static str {
        match self {
            AlertKind::PushQuarantined => "push_quarantined",
            AlertKind::ActionQuarantined => "action_quarantined",
            AlertKind::MerchantCancelled => "merchant_cancelled",
            AlertKind::MerchantRefunded => "merchant_refunded",
            AlertKind::StoreUninstalled => "store_uninstalled",
            AlertKind::CredentialsRejected => "credentials_rejected",
            AlertKind::InboundFailed => "inbound_failed",
            AlertKind::RefundReversedAfterMirror => "refund_reversed_after_mirror",
            AlertKind::ListingsUnmapped => "listings_unmapped",
            AlertKind::VariantMappingError => "variant_mapping_error",
            AlertKind::PushTotalMismatch => "push_total_mismatch",
            AlertKind::ListingNotLinked => "listing_not_linked",
        }
    }
}

/// Raises an alert once per `dedupe_key`; a repeat is a no-op.
#[allow(clippy::too_many_arguments)]
pub async fn raise_alert<'e, E>(
    executor: E,
    now: DateTime<Utc>,
    connection: &ConnectionRow,
    kind: AlertKind,
    pubky_order_id: Option<Uuid>,
    detail: &str,
    dedupe_key: &str,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    sqlx::query(
        "INSERT INTO connector_alerts \
         (id, seller_pubky, connection_id, kind, pubky_order_id, detail, dedupe_key, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(Uuid::new_v4())
    .bind(&connection.seller_pubky)
    .bind(connection.id)
    .bind(kind.as_str())
    .bind(pubky_order_id)
    .bind(truncate(detail, 500))
    .bind(truncate(dedupe_key, 300))
    .bind(now)
    .execute(executor)
    .await?;
    Ok(())
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AlertRow {
    pub id: Uuid,
    pub connection_id: Uuid,
    pub kind: String,
    pub pubky_order_id: Option<Uuid>,
    pub detail: String,
    pub created_at: DateTime<Utc>,
    pub resolved_at: Option<DateTime<Utc>>,
    /// The Pubky order's state now, to say which existing flow applies.
    pub order_state: Option<String>,
    pub order_fulfillment: Option<String>,
    pub refund_recorded: Option<bool>,
}

pub async fn list_alerts(
    pool: &PgPool,
    seller_pubky: &str,
    unresolved_only: bool,
    limit: i64,
) -> Result<Vec<AlertRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT a.id, a.connection_id, a.kind, a.pubky_order_id, a.detail, a.created_at, \
                a.resolved_at, o.state AS order_state, o.fulfillment AS order_fulfillment, \
                (o.external_refund IS NOT NULL) AS refund_recorded \
         FROM connector_alerts a LEFT JOIN orders o ON o.id = a.pubky_order_id \
         WHERE a.seller_pubky = $1 AND (NOT $2 OR a.resolved_at IS NULL) \
         ORDER BY a.created_at DESC, a.id LIMIT $3",
    )
    .bind(seller_pubky)
    .bind(unresolved_only)
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub async fn resolve_alert(
    pool: &PgPool,
    seller_pubky: &str,
    id: Uuid,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_alerts SET resolved_at = COALESCE(resolved_at, $3) \
         WHERE id = $1 AND seller_pubky = $2",
    )
    .bind(id)
    .bind(seller_pubky)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed > 0)
}

/// Ownership token loaded at the start of a catalog walk step and required to
/// match atomically on `save_catalog_poll_state` or `clear_catalog_poll_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogWalkFence {
    pub generation: i64,
    pub token: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct CatalogPollState {
    pub next_page: Option<String>,
    pub walk_started_at: DateTime<Utc>,
    pub seen_product_ids: Vec<String>,
    pub pending_missing_product_ids: Vec<String>,
    pub updated_at: DateTime<Utc>,
    pub walk_generation: i64,
    pub walk_token: Uuid,
}

#[derive(Debug, Clone)]
pub struct CatalogWalkSnapshot {
    pub generation: i64,
    pub stock_refresh_requested_at: Option<DateTime<Utc>>,
    pub catalog_retry_after: Option<DateTime<Utc>>,
    pub state: Option<CatalogPollState>,
}

#[derive(sqlx::FromRow)]
struct CatalogWalkSnapshotRow {
    catalog_walk_generation: i64,
    stock_refresh_requested_at: Option<DateTime<Utc>>,
    catalog_retry_after: Option<DateTime<Utc>>,
    next_page: Option<String>,
    walk_started_at: Option<DateTime<Utc>>,
    seen_product_ids: Option<Vec<String>>,
    pending_missing_product_ids: Option<Vec<String>>,
    updated_at: Option<DateTime<Utc>>,
    walk_generation: Option<i64>,
    walk_token: Option<Uuid>,
}

/// Loads the connection's authoritative `catalog_walk_generation` and stored
/// retry deadlines alongside any matching-generation cursor or pending
/// missing-product verification row in `connector_catalog_poll_state`.
pub async fn load_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<Option<CatalogWalkSnapshot>, sqlx::Error> {
    let row: Option<CatalogWalkSnapshotRow> = sqlx::query_as(
        "SELECT c.catalog_walk_generation, \
                c.stock_refresh_requested_at, \
                c.catalog_retry_after, \
                s.next_page, s.walk_started_at, s.seen_product_ids, \
                s.pending_missing_product_ids, s.updated_at, \
                s.walk_generation, s.walk_token \
         FROM connector_connections c \
         LEFT JOIN connector_catalog_poll_state s ON s.connection_id = c.id \
         WHERE c.id = $1",
    )
    .bind(connection_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| {
        let state = match (
            row.walk_started_at,
            row.seen_product_ids,
            row.pending_missing_product_ids,
            row.updated_at,
            row.walk_generation,
            row.walk_token,
        ) {
            (
                Some(walk_started_at),
                Some(seen_product_ids),
                Some(pending_missing_product_ids),
                Some(updated_at),
                Some(walk_generation),
                Some(walk_token),
            ) if walk_generation == row.catalog_walk_generation => Some(CatalogPollState {
                next_page: row.next_page,
                walk_started_at,
                seen_product_ids,
                pending_missing_product_ids,
                updated_at,
                walk_generation,
                walk_token,
            }),
            _ => None,
        };
        CatalogWalkSnapshot {
            generation: row.catalog_walk_generation,
            stock_refresh_requested_at: row.stock_refresh_requested_at,
            catalog_retry_after: row.catalog_retry_after,
            state,
        }
    }))
}

/// Persists catalog cursor or pending missing-product verification progress
/// only when the connection is still at `fence.generation` and
/// `connector_catalog_poll_state` matches `fence.token` (`None` requires no
/// existing row in this generation; `Some(tok)` requires that exact token).
/// Rotates `walk_token` on every save, optionally advances
/// `connector_connections.catalog_retry_after` monotonically in the same
/// fenced transaction, and returns the new token or `None` when superseded.
#[allow(clippy::too_many_arguments)]
pub async fn save_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
    next_page: Option<&str>,
    walk_started_at: DateTime<Utc>,
    seen_product_ids: &[String],
    pending_missing_product_ids: &[String],
    updated_at: DateTime<Utc>,
    catalog_retry_after: Option<DateTime<Utc>>,
) -> Result<Option<Uuid>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let current_gen: Option<i64> = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    if current_gen != Some(fence.generation) {
        tx.rollback().await?;
        return Ok(None);
    }
    let new_token = Uuid::new_v4();
    let affected = match fence.token {
        None => {
            sqlx::query(
                "DELETE FROM connector_catalog_poll_state \
                 WHERE connection_id = $1 AND walk_generation <> $2",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO connector_catalog_poll_state \
                 (connection_id, next_page, walk_started_at, seen_product_ids, \
                  pending_missing_product_ids, updated_at, walk_generation, walk_token) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                 ON CONFLICT (connection_id) DO NOTHING",
            )
            .bind(connection_id)
            .bind(next_page)
            .bind(walk_started_at)
            .bind(seen_product_ids)
            .bind(pending_missing_product_ids)
            .bind(updated_at)
            .bind(fence.generation)
            .bind(new_token)
            .execute(&mut *tx)
            .await?
            .rows_affected()
        }
        Some(expected_token) => sqlx::query(
            "UPDATE connector_catalog_poll_state \
             SET next_page = $2, \
                 walk_started_at = $3, \
                 seen_product_ids = $4, \
                 pending_missing_product_ids = $5, \
                 updated_at = $6, \
                 walk_token = $7 \
             WHERE connection_id = $1 \
               AND walk_generation = $8 \
               AND walk_token = $9",
        )
        .bind(connection_id)
        .bind(next_page)
        .bind(walk_started_at)
        .bind(seen_product_ids)
        .bind(pending_missing_product_ids)
        .bind(updated_at)
        .bind(new_token)
        .bind(fence.generation)
        .bind(expected_token)
        .execute(&mut *tx)
        .await?
        .rows_affected(),
    };
    if affected == 1 {
        if let Some(retry_at) = catalog_retry_after {
            sqlx::query(
                "UPDATE connector_connections \
                 SET catalog_retry_after = GREATEST(COALESCE(catalog_retry_after, $2), $2) \
                 WHERE id = $1 AND catalog_walk_generation = $3",
            )
            .bind(connection_id)
            .bind(retry_at)
            .bind(fence.generation)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(Some(new_token))
    } else {
        tx.rollback().await?;
        Ok(None)
    }
}

async fn finish_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
    clear_prepared_refresh: bool,
    clear_retry_before: Option<DateTime<Utc>>,
) -> Result<Option<i64>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let current_gen: Option<i64> = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    if current_gen != Some(fence.generation) {
        tx.rollback().await?;
        return Ok(None);
    }
    match fence.token {
        Some(expected_token) => {
            let deleted = sqlx::query(
                "DELETE FROM connector_catalog_poll_state \
                 WHERE connection_id = $1 \
                   AND walk_generation = $2 \
                   AND walk_token = $3",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .bind(expected_token)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if deleted != 1 {
                tx.rollback().await?;
                return Ok(None);
            }
        }
        None => {
            let active_in_generation: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM connector_catalog_poll_state \
                     WHERE connection_id = $1 AND walk_generation = $2 \
                 )",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .fetch_one(&mut *tx)
            .await?;
            if active_in_generation {
                tx.rollback().await?;
                return Ok(None);
            }
            sqlx::query(
                "DELETE FROM connector_catalog_poll_state \
                 WHERE connection_id = $1 AND walk_generation <> $2",
            )
            .bind(connection_id)
            .bind(fence.generation)
            .execute(&mut *tx)
            .await?;
        }
    }
    let next_gen: i64 = sqlx::query_scalar(
        "UPDATE connector_connections \
         SET catalog_walk_generation = catalog_walk_generation + 1, \
             stock_refresh_requested_at = CASE \
                 WHEN $3 \
                      AND catalog_walk_refresh_prepared_at IS NOT NULL \
                      AND stock_refresh_requested_at = catalog_walk_refresh_prepared_at \
                 THEN NULL \
                 ELSE stock_refresh_requested_at \
             END, \
             catalog_walk_refresh_prepared_at = CASE \
                 WHEN $3 \
                      AND catalog_walk_refresh_prepared_at IS NOT NULL \
                      AND stock_refresh_requested_at = catalog_walk_refresh_prepared_at \
                 THEN NULL \
                 ELSE catalog_walk_refresh_prepared_at \
             END, \
             catalog_retry_after = CASE \
                 WHEN $4::timestamptz IS NOT NULL AND catalog_retry_after <= $4 THEN NULL \
                 ELSE catalog_retry_after \
             END \
         WHERE id = $1 AND catalog_walk_generation = $2 \
         RETURNING catalog_walk_generation",
    )
    .bind(connection_id)
    .bind(fence.generation)
    .bind(clear_prepared_refresh)
    .bind(clear_retry_before)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(next_gen))
}

/// Clears expired catalog poll state and advances `catalog_walk_generation`
/// strictly when the connection still matches `fence`, without clearing any
/// pending refresh request.
pub async fn clear_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
) -> Result<Option<i64>, sqlx::Error> {
    finish_catalog_poll_state(pool, connection_id, fence, false, None).await
}

/// Retires catalog poll state on a terminal failure (`Unauthorized`,
/// `InvalidCursor`, or unreadable credentials) strictly under `fence`,
/// atomically clearing a refresh request prepared for this exact walk
/// generation before advancing `catalog_walk_generation`.
pub async fn retire_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
) -> Result<Option<i64>, sqlx::Error> {
    finish_catalog_poll_state(pool, connection_id, fence, true, None).await
}

/// Completes a catalog walk (and any pending missing-product verification)
/// strictly under `fence`: deletes `connector_catalog_poll_state`, advances
/// `catalog_walk_generation`, clears a refresh request that was prepared for
/// this exact walk generation, and clears any elapsed `catalog_retry_after`.
pub async fn complete_catalog_poll_state(
    pool: &PgPool,
    connection_id: Uuid,
    fence: CatalogWalkFence,
    now: DateTime<Utc>,
) -> Result<Option<i64>, sqlx::Error> {
    finish_catalog_poll_state(pool, connection_id, fence, true, Some(now)).await
}

/// Verifies that `requested_at` is still the active `stock_refresh_requested_at`
/// for `connection_id` under the connection row lock and ensures pre-refresh
/// catalog walk state has been invalidated at most once for this request.
///
/// - Returns `Ok(None)` when `stock_refresh_requested_at` was already cleared or
///   replaced by a newer request, so a lagging replica never wipes a newer walk
///   or performs redundant provider calls.
/// - When `catalog_walk_refresh_prepared_at` already equals `requested_at`
///   (set atomically by `replace_mappings` or by the first replica handling a
///   legacy pre-0114 refresh request), returns `Ok(Some(current_generation))`
///   without bumping generation or deleting any post-refresh cursor, so
///   overlapping replicas share one fence and converge in a single pass without
///   livelocking or depending on cross-replica wall-clock skew.
/// - When `catalog_walk_refresh_prepared_at` differs from `requested_at` (e.g.
///   a rolling-upgrade pre-0114 replica or direct SQL request), atomically
///   bumps `catalog_walk_generation`, records `catalog_walk_refresh_prepared_at`,
///   and deletes any pre-refresh `connector_catalog_poll_state` row once.
#[derive(sqlx::FromRow)]
struct RefreshPrepareRow {
    stock_refresh_requested_at: Option<DateTime<Utc>>,
    catalog_walk_generation: i64,
    catalog_walk_refresh_prepared_at: Option<DateTime<Utc>>,
}

pub async fn prepare_catalog_walk_for_refresh(
    pool: &PgPool,
    connection_id: Uuid,
    requested_at: DateTime<Utc>,
) -> Result<Option<i64>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row: Option<RefreshPrepareRow> = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_walk_generation, \
                catalog_walk_refresh_prepared_at \
         FROM connector_connections WHERE id = $1 FOR UPDATE",
    )
    .bind(connection_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    if row.stock_refresh_requested_at != Some(requested_at) {
        tx.rollback().await?;
        return Ok(None);
    }
    if row.catalog_walk_refresh_prepared_at == Some(requested_at) {
        tx.commit().await?;
        return Ok(Some(row.catalog_walk_generation));
    }
    let next_gen: i64 = sqlx::query_scalar(
        "UPDATE connector_connections \
         SET catalog_walk_generation = catalog_walk_generation + 1, \
             catalog_walk_refresh_prepared_at = $2 \
         WHERE id = $1 AND stock_refresh_requested_at = $2 \
         RETURNING catalog_walk_generation",
    )
    .bind(connection_id)
    .bind(requested_at)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM connector_catalog_poll_state WHERE connection_id = $1")
        .bind(connection_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(next_gen))
}

pub async fn delete_stale_or_orphaned_catalog_poll_states(
    pool: &PgPool,
    now: DateTime<Utc>,
    max_age_hours: i64,
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "DELETE FROM connector_catalog_poll_state s \
         WHERE (s.next_page IS NULL AND cardinality(s.pending_missing_product_ids) = 0) \
            OR s.walk_started_at + make_interval(hours => $2) <= $1 \
            OR NOT EXISTS ( \
                SELECT 1 FROM connector_connections c \
                WHERE c.id = s.connection_id \
                  AND c.status IN ('connected', 'needs_attention') \
                  AND c.catalog_walk_generation = s.walk_generation \
            ) \
            OR NOT EXISTS ( \
                SELECT 1 FROM connector_variant_map m \
                WHERE m.connection_id = s.connection_id \
            )",
    )
    .bind(now)
    .bind(i32::try_from(max_age_hours).unwrap_or(24))
    .execute(pool)
    .await?
    .rows_affected())
}

/// Returns only connections that currently have a due (`updated_at <= now`),
/// unexpired (`walk_started_at + max_age_hours > now`), active-mapped pending
/// catalog cursor or pending missing-product verification work matching the
/// connection's current `catalog_walk_generation` and past any stored
/// `catalog_retry_after` deadline, so multi-tick continuations never poll
/// unrelated stores, stale generations, or rate-limited providers.
pub async fn connections_with_due_catalog_cursor(
    pool: &PgPool,
    now: DateTime<Utc>,
    max_age_hours: i64,
) -> Result<Vec<ConnectionRow>, sqlx::Error> {
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT c.id FROM connector_connections c \
         JOIN connector_catalog_poll_state s ON s.connection_id = c.id \
         WHERE c.status IN ('connected', 'needs_attention') \
           AND (c.catalog_retry_after IS NULL OR c.catalog_retry_after <= $1) \
           AND s.walk_generation = c.catalog_walk_generation \
           AND (s.next_page IS NOT NULL OR cardinality(s.pending_missing_product_ids) > 0) \
           AND s.updated_at <= $1 \
           AND s.walk_started_at + make_interval(hours => $2) > $1 \
           AND EXISTS (SELECT 1 FROM connector_variant_map m WHERE m.connection_id = c.id) \
         ORDER BY s.updated_at, c.id",
    )
    .bind(now)
    .bind(i32::try_from(max_age_hours).unwrap_or(24))
    .fetch_all(pool)
    .await?;
    let mut connections = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(connection) = get(pool, id).await? {
            connections.push(connection);
        }
    }
    Ok(connections)
}
