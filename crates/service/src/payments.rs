//! Seller-configurable payment rails: seller-secret sealing, PayPal IPN
//! verification, and the signed Paykit client for physical bitcoin orders.
//!
//! Secrecy rules mirror the Locks bundle-id handling: a seller secret
//! (a legacy Shippo API token) is sealed with XChaCha20-Poly1305 under the
//! seller-secret key (`STRIPE_KEY_ENCRYPTION_KEY`, a legacy name kept so
//! deployments need no change), with the seller pubky as associated data, and
//! is never returned by any read. The service sends no seller secret
//! anywhere: labels are bought from the seller's own client.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use ed25519_dalek::{Signer, SigningKey};
use rand::RngCore;
use serde::Deserialize;

use crate::payment_attempt::{AcceptedAsset, OfferedAssets, PaymentAsset};

/// Environment variable holding the 32-byte hex key sealing seller secrets
/// (Shippo API tokens) at rest. Setting it enables the payment-methods
/// surface. The name predates the removal of the Stripe rail and is kept so
/// existing deployments keep working.
pub const ENV_SELLER_SECRET_KEY: &str = "STRIPE_KEY_ENCRYPTION_KEY";
/// Environment variable naming the paykit-server base URL. Setting it
/// enables the bitcoin method and makes the signing key mandatory.
pub const ENV_PAYKIT_SERVER_URL: &str = "PAYKIT_SERVER_URL";
/// Environment variable holding the 32-byte hex ed25519 seed whose public
/// key paykit-server trusts: `marketplace.trusted_public_key` on the fork,
/// an entry of `[signed_services] trusted_public_keys` upstream.
pub const ENV_PAYKIT_REQUEST_SIGNING_KEY: &str = "PAYKIT_REQUEST_SIGNING_KEY";
/// Environment variable selecting the paykit-server API the client speaks:
/// `fork` (the default) or `upstream`. See [`PaykitApi`].
pub const ENV_PAYKIT_SERVER_API: &str = "PAYKIT_SERVER_API";
/// Environment variable overriding how long the signed upstream
/// `POST /setup/status` may take, in whole seconds (1 to 30, default
/// [`DEFAULT_SETUP_STATUS_TIMEOUT`]). paykit-server answers it for a ready
/// seller noticeably slower than the other availability reads.
pub const ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS: &str = "PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS";
/// Environment variable overriding PayPal's IPN validation endpoint.
/// Production leaves it unset (`https://ipnpb.paypal.com/cgi-bin/webscr`);
/// tests point it at a local double so the real postback client is
/// exercised end to end.
pub const ENV_PAYPAL_IPN_VERIFY_URL: &str = "PAYPAL_IPN_VERIFY_URL";

const XNONCE_LEN: usize = 24;
const KEY_LEN: usize = 32;
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const AVAILABILITY_HTTP_TIMEOUT: Duration = Duration::from_secs(3);
/// The upstream `POST /setup/status` timeout when
/// [`ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS`] is unset. Staging
/// paykit-server takes 2 to 3.5 s to answer `ready`, so the 3 s
/// availability timeout turned about one ready answer in five into
/// `unavailable`.
pub const DEFAULT_SETUP_STATUS_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_SETUP_STATUS_TIMEOUT_SECONDS: u64 = 30;
/// Seals and opens seller secrets (Shippo API tokens).
pub struct SellerSecretCipher {
    key: [u8; KEY_LEN],
}

impl std::fmt::Debug for SellerSecretCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SellerSecretCipher(<redacted>)")
    }
}

impl SellerSecretCipher {
    pub fn from_hex(hex_value: &str) -> anyhow::Result<Self> {
        let bytes = hex::decode(hex_value.trim()).map_err(|_| {
            anyhow::anyhow!("{ENV_SELLER_SECRET_KEY} must be 64 hexadecimal characters")
        })?;
        let key = <[u8; KEY_LEN]>::try_from(bytes).map_err(|_| {
            anyhow::anyhow!("{ENV_SELLER_SECRET_KEY} must decode to exactly 32 bytes")
        })?;
        Ok(Self { key })
    }

    /// Seals a secret: random 24-byte nonce followed by the
    /// ciphertext, with the seller pubky as associated data so ciphertexts
    /// cannot be transplanted between sellers.
    pub fn encrypt(&self, seller_pubky: &str, secret: &str) -> Vec<u8> {
        let cipher = XChaCha20Poly1305::new((&self.key).into());
        let mut nonce_bytes = [0u8; XNONCE_LEN];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                XNonce::from_slice(&nonce_bytes),
                Payload {
                    msg: secret.as_bytes(),
                    aad: seller_pubky.as_bytes(),
                },
            )
            .expect("XChaCha20-Poly1305 encryption is infallible for in-memory buffers");
        let mut sealed = Vec::with_capacity(XNONCE_LEN + ciphertext.len());
        sealed.extend_from_slice(&nonce_bytes);
        sealed.extend_from_slice(&ciphertext);
        sealed
    }

    pub fn decrypt(&self, seller_pubky: &str, sealed: &[u8]) -> anyhow::Result<String> {
        if sealed.len() <= XNONCE_LEN {
            anyhow::bail!("sealed secret is too short");
        }
        let (nonce_bytes, ciphertext) = sealed.split_at(XNONCE_LEN);
        let cipher = XChaCha20Poly1305::new((&self.key).into());
        let plaintext = cipher
            .decrypt(
                XNonce::from_slice(nonce_bytes),
                Payload {
                    msg: ciphertext,
                    aad: seller_pubky.as_bytes(),
                },
            )
            .map_err(|_| {
                anyhow::anyhow!("secret ciphertext did not authenticate under this key")
            })?;
        String::from_utf8(plaintext).map_err(|_| anyhow::anyhow!("secret is not valid UTF-8"))
    }
}

/// The outcome of echoing an IPN message back to PayPal for validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpnVerdict {
    /// PayPal answered `VERIFIED`: the message is authentic.
    Verified,
    /// PayPal answered `INVALID` (or anything else): the message is not
    /// PayPal's and must be dropped.
    Invalid,
    /// PayPal could not be reached; the caller answers non-2xx so PayPal
    /// retries the notification later.
    Unavailable,
}

/// The PayPal IPN postback client: authenticity of an inbound notification
/// is established the only way the protocol offers — echoing the exact
/// received body back to PayPal prefixed with `cmd=_notify-validate` and
/// trusting only a literal `VERIFIED` answer. No seller credentials are
/// involved.
pub struct PaypalIpnVerifier {
    verify_url: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for PaypalIpnVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaypalIpnVerifier")
            .field("verify_url", &self.verify_url)
            .finish()
    }
}

impl PaypalIpnVerifier {
    pub fn new(verify_url: &str) -> anyhow::Result<Self> {
        let verify_url = verify_url.trim_end_matches('/').to_string();
        if !verify_url.starts_with("http://") && !verify_url.starts_with("https://") {
            anyhow::bail!("{ENV_PAYPAL_IPN_VERIFY_URL} must be an http(s) URL");
        }
        Ok(Self {
            verify_url,
            http: reqwest::Client::builder().timeout(HTTP_TIMEOUT).build()?,
        })
    }

    pub async fn verify(&self, raw_body: &str) -> IpnVerdict {
        let postback = format!("cmd=_notify-validate&{raw_body}");
        let response = self
            .http
            .post(&self.verify_url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(postback)
            .send()
            .await;
        let response = match response {
            Ok(response) if response.status().is_success() => response,
            Ok(response) => {
                tracing::warn!(status = %response.status(), "paypal ipn postback rejected");
                return IpnVerdict::Unavailable;
            }
            Err(_) => {
                tracing::warn!("paypal ipn postback transport failure");
                return IpnVerdict::Unavailable;
            }
        };
        match response.text().await {
            Ok(text) if text.trim() == "VERIFIED" => IpnVerdict::Verified,
            Ok(_) => IpnVerdict::Invalid,
            Err(_) => {
                tracing::warn!("paypal ipn postback returned an unreadable body");
                IpnVerdict::Unavailable
            }
        }
    }
}

/// The rail-wide Bitcoin offer gate from a `/health/ready` body.
///
/// - The fork publishes `bitcoin_offer_available`; when present it is the
///   answer.
/// - Upstream paykit-server (and the fork before Hop 1) publishes
///   `{status, postgres, electrum, paykit_delivery, outbox}` with string
///   components. Only `status == "ready"` permits new Bitcoin offers there;
///   upstream's `status` is `ready` only when every component is.
/// - The fork's Hop 1 rollout body carries an `electrum` object and no
///   aggregate gate; its `state` decides.
///
/// Anything else is `false`.
pub fn rail_offer_available(body: &serde_json::Value) -> bool {
    body.get("bitcoin_offer_available")
        .and_then(serde_json::Value::as_bool)
        .or_else(|| {
            let status = body.get("status")?.as_str()?;
            let electrum = body.get("electrum")?.as_str()?;
            Some(status == "ready" && electrum == "ready")
        })
        .or_else(|| {
            body.get("electrum").and_then(|electrum| match electrum {
                serde_json::Value::String(state) => Some(state == "ready"),
                serde_json::Value::Object(object) => object
                    .get("state")
                    .and_then(serde_json::Value::as_str)
                    .map(|state| state == "ready"),
                _ => None,
            })
        })
        .unwrap_or(false)
}

/// The strict transaction-status contract paykit-server emits
/// (`paykit.bitcoin_status/v2`, W1.14). The consumer fails CLOSED: a
/// missing/wrong `contract_version`, a missing/unknown `allocation_mode`,
/// an unknown status, or a missing/mistyped mandatory `late_settlement`
/// boolean is never an automatic transition input.
pub const PAYKIT_STATUS_CONTRACT: &str = "paykit.bitcoin_status/v2";

/// The observation facts paykit-server reported for one status poll:
/// the outpoint txid, the observed satoshi total, and the confirmation
/// depth at that instant. Every field is optional on the wire (an older
/// paykit-server reports none of them); what is present is frozen into the
/// order's live observation and, at seller confirmation, into the audit
/// record — never supplied by any peer (design §B.8.8).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct PaykitObservation {
    /// The Bitcoin txid, or the Arbitrum transaction hash of a USDT leg.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_sats: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmations: Option<u32>,
    /// The rail the facts are about; absent on every Bitcoin-only status.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset: Option<AcceptedAsset>,
    /// The USDT0 amount observed, in millionths (USDT legs only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_units: Option<u64>,
}

/// The validated per-poll facts: the creator's CURRENT allocation mode —
/// which decides automatic versus seller-confirmed handling (§B.11.4 A3)
/// — the producer's mandatory late-settlement flag, plus the reported
/// observation. `late_settlement` is the producer's authoritative
/// statement that the settlement landed outside the invoice's settlement
/// window: a late observation NEVER enters `awaiting_seller_confirmation`;
/// a confirmed one takes the late-money fork. A late amount mismatch, a
/// unit that is gone, or a still-held order routes to durable
/// `manual_review`; only an exact late payment completes an order whose
/// unit is still free. None of this applies to an order already inside
/// `awaiting_seller_confirmation`: whatever mode, lateness, or amount a
/// later report carries, it only refreshes the facts, and the seller or
/// the seller-window reaper decides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PaykitStatusFacts {
    pub allocation_mode: String,
    pub late_settlement: bool,
    /// Upstream's exact activated invoice deadline. Fork status does not
    /// carry it. Used to re-pin a lost activation response before applying
    /// later status.
    pub payment_deadline: Option<chrono::DateTime<chrono::Utc>>,
    pub observation: PaykitObservation,
    /// Whether the observed amount matched the request, when the source says
    /// so for this report. A `confirmed` outcome carries it on its own; a
    /// `detected` one has nowhere else to put it. `None` reads as matched, as
    /// every report did before this field existed.
    pub amount_matched: Option<bool>,
}

/// What the seller's wallet says arrived, as paykit-server reports the
/// Receipt it read for a Marketplace invoice. Unknown fields are ignored so
/// the server can add facts without breaking this reader.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct SellerReceipt {
    pub receipt_id: String,
    pub app_id: String,
    pub payment_request_id: String,
    pub payment_reference: String,
    #[serde(default)]
    pub payment_endpoint_identifier: Option<String>,
    #[serde(default)]
    pub amount: Option<SellerReceiptAmount>,
    #[serde(default)]
    pub metadata: serde_json::Map<String, serde_json::Value>,
    pub issued_at: String,
    pub stored_at: String,
}

/// A Receipt's Payment Amount: a decimal string in `currency`'s smallest
/// unit (`SAT` for Bitcoin).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct SellerReceiptAmount {
    pub value: String,
    pub currency: String,
}

/// One read of the seller Receipt route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SellerReceiptOutcome {
    /// The wallet's Receipt for the invoice.
    Issued(Box<SellerReceipt>),
    /// The server has no Receipt for the invoice yet.
    NotIssued,
    /// The server has no Receipt route (`404`): an older paykit-server.
    Unsupported,
    /// The read failed or answered something this reader does not accept.
    Unavailable,
}

#[derive(Deserialize)]
struct SellerReceiptBody {
    invoice_id: uuid::Uuid,
    receipt: Option<SellerReceipt>,
}

/// Parses one Receipt route answer for `invoice_id`.
pub fn parse_seller_receipt(
    status: reqwest::StatusCode,
    body: &str,
    invoice_id: uuid::Uuid,
) -> SellerReceiptOutcome {
    if status == reqwest::StatusCode::NOT_FOUND {
        return SellerReceiptOutcome::Unsupported;
    }
    if !status.is_success() {
        return SellerReceiptOutcome::Unavailable;
    }
    match serde_json::from_str::<SellerReceiptBody>(body) {
        Ok(body) if body.invoice_id == invoice_id => match body.receipt {
            Some(receipt) => SellerReceiptOutcome::Issued(Box::new(receipt)),
            None => SellerReceiptOutcome::NotIssued,
        },
        _ => SellerReceiptOutcome::Unavailable,
    }
}

/// Whether the payment request reached the buyer's wallet, normalized from
/// paykit-server's `paykit_delivery_state`. `cancelled` and
/// `contract_error` are not delivery facts about a live request and map to
/// nothing (the stored state stays).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaykitDeliveryState {
    /// Paykit is still establishing the Encrypted Link or sending.
    Pending,
    /// The request and endpoint were sent over the Encrypted Link.
    Delivered,
    /// Paykit gave up delivering (for example the wallet never answered
    /// the link).
    Failed,
}

impl PaykitDeliveryState {
    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "pending_delivery" => Some(Self::Pending),
            "delivered" => Some(Self::Delivered),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
        }
    }
}

/// What paykit-server reports about the USDT0 leg of one Marketplace request
/// (the `usdt_arbitrum` object of the status). Arbitrum has no
/// confirmation target of its own here: the transfer counts as paid once it
/// is included in a block and verified, and fulfilment waits for
/// `finalized`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitUsdtObservation {
    pub tx_hash: String,
    /// The USDT0 amount observed, in millionths, when the status carries it.
    pub observed_units: Option<u64>,
    pub confirmations: u32,
    pub amount_matched: bool,
    pub paid_on_time: bool,
    pub finalized: bool,
}

impl PaykitUsdtObservation {
    /// Verified inclusion: the transfer sits in a block.
    pub fn included(&self) -> bool {
        self.confirmations >= 1
    }

    /// Included, for the requested amount, inside the payment window: the
    /// payment the order settles on.
    pub fn paid(&self) -> bool {
        self.included() && self.amount_matched && self.paid_on_time
    }

    /// The observation as the shared observation facts carry it.
    pub fn as_observation(&self) -> PaykitObservation {
        PaykitObservation {
            txid: Some(self.tx_hash.clone()),
            observed_sats: None,
            confirmations: Some(self.confirmations),
            asset: Some(AcceptedAsset::Usdt),
            observed_units: self.observed_units,
        }
    }
}

/// Paykit payment-request status as this service consumes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaykitStatusOutcome {
    /// The status carries a USDT0 observation. `bitcoin` is what the same
    /// status says about the Bitcoin leg, mapped exactly as a Bitcoin-only
    /// status is (`ActiveUndetected` when the status has no Bitcoin
    /// observation). A status without a USDT observation never takes this
    /// shape, so every Bitcoin-only body maps as it always did.
    UsdtObserved {
        usdt: PaykitUsdtObservation,
        bitcoin: Box<PaykitStatusOutcome>,
        payment_deadline: chrono::DateTime<chrono::Utc>,
        /// The rail paykit-server names as paid (the earliest whose
        /// observation matched on time), when it names one.
        paid_asset: Option<AcceptedAsset>,
    },
    Undetected,
    /// Upstream Marketplace invoice is active without a Bitcoin observation.
    /// Its producer-owned deadline must survive lost-activation recovery so
    /// the worker can keep polling through the bounded late-observation tail.
    ActiveUndetected {
        payment_deadline: chrono::DateTime<chrono::Utc>,
    },
    Detected {
        facts: PaykitStatusFacts,
    },
    /// Confirmed on-chain; `amount_matched` is paykit-server's own
    /// observation of the required satoshi amount.
    Confirmed {
        amount_matched: bool,
        facts: PaykitStatusFacts,
    },
    /// Matching money observed before request acceptance reaches status.
    /// This is not payment authority; worker polls until existing deadline.
    AcceptancePending {
        facts: PaykitStatusFacts,
    },
    /// Producer reported a lifecycle that cannot be trusted automatically.
    ManualReview {
        reason: String,
        observation: Option<PaykitObservation>,
    },
    NotFound,
    Unavailable,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceBitcoinStatus {
    txid: String,
    observed_sats: u64,
    confirmations: u32,
    amount_matched: bool,
    paid_on_time: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceUsdtStatus {
    tx_hash: String,
    #[serde(default, alias = "observed_amount", alias = "observed_usdt_units")]
    observed_units: Option<serde_json::Value>,
    confirmations: u32,
    amount_matched: bool,
    paid_on_time: bool,
    finalized: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceStatusBody {
    invoice_id: uuid::Uuid,
    state: String,
    proposal_delivery_state: String,
    request_state: Option<String>,
    payment_state: Option<String>,
    activated_at: Option<chrono::DateTime<chrono::Utc>>,
    payment_deadline: Option<chrono::DateTime<chrono::Utc>>,
    bitcoin: Option<MarketplaceBitcoinStatus>,
    /// The multi-asset contract's additions. All four are absent from a
    /// Bitcoin-only paykit-server, which keeps its bodies parsing unchanged.
    #[serde(default)]
    usdt_arbitrum: Option<MarketplaceUsdtStatus>,
    #[serde(default)]
    accepted_assets: Option<Vec<String>>,
    #[serde(default)]
    payment_amounts: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    paid_asset: Option<String>,
    outcome: Option<String>,
    resolved_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A whole, positive base-unit amount from a JSON number or digit string.
fn wire_units(value: &serde_json::Value) -> Option<u64> {
    let units = match value {
        serde_json::Value::Number(number) => number.as_u64()?,
        serde_json::Value::String(text)
            if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            text.parse().ok()?
        }
        _ => return None,
    };
    (units > 0).then_some(units)
}

/// The assets a request offers and what each costs, from the `accepted_assets`
/// list and `payment_amounts` map paykit-server echoes: a non-empty,
/// duplicate-free list of known assets, with exactly one whole positive
/// amount per listed asset. `None` for anything else.
pub fn offered_assets_from_wire(
    accepted: &[String],
    amounts: &serde_json::Map<String, serde_json::Value>,
) -> Option<OfferedAssets> {
    if accepted.is_empty() || accepted.len() != amounts.len() {
        return None;
    }
    let mut offered = OfferedAssets::default();
    for name in accepted {
        let asset = AcceptedAsset::from_wire(name)?;
        let amount = wire_units(amounts.get(name)?)?;
        let slot = match asset {
            AcceptedAsset::Btc => &mut offered.btc_sats,
            AcceptedAsset::Usdt => &mut offered.usdt_units,
        };
        if slot.replace(amount).is_some() {
            return None;
        }
    }
    Some(offered)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceStatusErrorEnvelope {
    error: MarketplaceStatusErrorBody,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceStatusErrorBody {
    code: String,
    message: String,
}

/// Reads upstream paykit-server's `/transactions/status` body, which is
/// exactly `{status, confirmations, amount_matched}`. `None` means the bytes
/// are not that shape, and the caller fails closed as before.
///
/// Upstream reports no late-settlement flag and no allocation mode, and every
/// automatic transition on a detected or confirmed payment depends on both.
/// Only `undetected` is therefore an outcome; `detected` and `confirmed` fail
/// closed as `Unavailable` until upstream defines those facts.
pub fn upstream_payment_status(bytes: &[u8]) -> Option<PaykitStatusOutcome> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct UpstreamStatusBody {
        status: String,
        #[allow(dead_code)]
        confirmations: u32,
        #[allow(dead_code)]
        amount_matched: bool,
    }
    let body = serde_json::from_slice::<UpstreamStatusBody>(bytes).ok()?;
    match body.status.as_str() {
        "undetected" => Some(PaykitStatusOutcome::Undetected),
        "detected" | "confirmed" => {
            tracing::warn!(
                status = %body.status,
                "upstream paykit payment status carries no late-settlement flag or \
                 allocation mode; failing closed"
            );
            Some(PaykitStatusOutcome::Unavailable)
        }
        _ => None,
    }
}

/// How a Paykit payment-request creation failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaykitRequestError {
    /// The seller has no claimed watch-only account (or its homeserver
    /// session lapsed); the seller must (re-)claim through Paykit setup.
    SellerAccountUnavailable,
    /// The request was refused, or the 200 body violated the two-phase
    /// contract shape (missing field, a legacy 204).
    Rejected,
    /// The buyer publishes no Paykit receiver that takes payment requests
    /// (`reader_not_payable`): they must connect a Paykit wallet such as
    /// Bitkit. Not retryable as is.
    ReaderNotPayable,
    /// The buyer has no Paykit App Registry yet (`503 reader_setup_pending`,
    /// sent without `Retry-After` after paykit-server's own bounded reads):
    /// they must finish setting up a Paykit wallet. Retried only when the
    /// buyer acts, never automatically.
    ReaderSetupPending,
    /// Phase 1 returned `total_sats != amount_sats + nonce_sats`: the two
    /// services disagree about money. Refused, alerted, never retried.
    TotalInconsistent,
    /// paykit-server is unreachable or timed out; retryable.
    Unavailable,
}

/// The USDT leg a status carries, once its multi-asset fields agree.
struct StatusEcho {
    usdt: Option<PaykitUsdtObservation>,
    paid_asset: Option<AcceptedAsset>,
}

/// One prepared invoice, with API-specific fields kept closed instead of
/// manufacturing fork pins for upstream invoices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaykitPrepared {
    Fork {
        invoice_id: uuid::Uuid,
        stack_id: String,
        allocation_mode: String,
        nonce_sats: u64,
        total_sats: u64,
        expires_at: chrono::DateTime<chrono::Utc>,
        prepare_expires_at: chrono::DateTime<chrono::Utc>,
        derived_address_fingerprint: String,
    },
    Upstream {
        invoice_id: uuid::Uuid,
        total_sats: u64,
        prepare_expires_at: chrono::DateTime<chrono::Utc>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkPrepared {
    invoice_id: uuid::Uuid,
    state: String,
    stack_id: String,
    allocation_mode: String,
    nonce_sats: u64,
    total_sats: u64,
    expires_at: chrono::DateTime<chrono::Utc>,
    prepare_expires_at: chrono::DateTime<chrono::Utc>,
    derived_address_fingerprint: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstreamPrepared {
    invoice_id: uuid::Uuid,
    state: String,
    total_sats: u64,
    prepare_expires_at: chrono::DateTime<chrono::Utc>,
}

/// The terms of a multi-asset Marketplace request: the denomination and
/// amount, and the narrowing the caller wants.
///
/// `only` is a subset filter, never an extension: paykit-server derives every
/// asset the seller can receive, and `only` can only remove from that set.
/// `None` offers everything the seller set up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketplaceRequestTerms {
    pub denomination: PaymentAsset,
    /// The amount in the denomination's base units (satoshis, US cents).
    pub amount_minor: u64,
    pub only: Option<Vec<AcceptedAsset>>,
}

/// One prepared multi-asset invoice: the terms echoed back and what each
/// offered asset costs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitAssetsPrepared {
    pub invoice_id: uuid::Uuid,
    pub prepare_expires_at: chrono::DateTime<chrono::Utc>,
    pub offered: OfferedAssets,
}

/// What a multi-asset activation must echo: the persisted request terms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationTerms {
    pub denomination: PaymentAsset,
    pub amount_minor: u64,
    pub offered: OfferedAssets,
}

/// The multi-asset activation 200 body, once it echoed the persisted terms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitAssetsActivated {
    pub invoice_id: uuid::Uuid,
    pub activated_at: chrono::DateTime<chrono::Utc>,
    pub payment_deadline: chrono::DateTime<chrono::Utc>,
}

/// The prepare and activate 200 bodies of the multi-asset contract share one
/// echo of the request. Fields beyond these (fixed conversion rates) are
/// informational and not read.
#[derive(Debug, Deserialize)]
struct AssetsEcho {
    invoice_id: uuid::Uuid,
    state: String,
    amount: serde_json::Value,
    asset: String,
    accepted_assets: Vec<String>,
    payment_amounts: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    prepare_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    activated_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    payment_deadline: Option<chrono::DateTime<chrono::Utc>>,
}

impl AssetsEcho {
    /// Whether the echo repeats the sent denomination and amount.
    fn repeats(&self, denomination: PaymentAsset, amount_minor: u64) -> bool {
        self.asset == denomination.as_str() && wire_units(&self.amount) == Some(amount_minor)
    }
}

/// The phase-2 activation 200 body (`state` is `"observing"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitActivated {
    pub invoice_id: uuid::Uuid,
    pub activated_at: chrono::DateTime<chrono::Utc>,
    pub payment_deadline: chrono::DateTime<chrono::Utc>,
    pub total_sats: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkActivated {
    invoice_id: uuid::Uuid,
    state: String,
    activated_at: chrono::DateTime<chrono::Utc>,
    expires_at: chrono::DateTime<chrono::Utc>,
    total_sats: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstreamActivated {
    invoice_id: uuid::Uuid,
    state: String,
    activated_at: chrono::DateTime<chrono::Utc>,
    payment_deadline: chrono::DateTime<chrono::Utc>,
    total_sats: u64,
}

/// The void 200 body.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaykitVoided {
    pub invoice_id: uuid::Uuid,
    pub state: String,
    pub voided_at: chrono::DateTime<chrono::Utc>,
}

/// The resolve success body (§B.9): the recorded resolution, echoing the
/// invoice, the resolution, and the instant, with the finalized state
/// (`resolved_paid_manually` / `resolved_closed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitResolved {
    pub invoice_id: uuid::Uuid,
    pub outcome: String,
    pub resolved_at: chrono::DateTime<chrono::Utc>,
}

/// Durable address of one invoice. Upstream deliberately has no stack pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaykitLifecycleTarget {
    Fork { endpoint: String, stack_id: String },
    Upstream { creator: String },
}

impl PaykitLifecycleTarget {
    fn api(&self) -> PaykitApi {
        match self {
            Self::Fork { .. } => PaykitApi::Fork,
            Self::Upstream { .. } => PaykitApi::Upstream,
        }
    }
}

/// The verbatim outcome of one signed `resolve` call, for the delivery
/// arm's response-class mapping (§B.8.8). Every HTTP status — success,
/// named refusal, or unmapped — reaches the caller; only a transport
/// failure (connect/TLS/timeout) is an `Err`.
#[derive(Debug)]
pub struct PaykitResolveResponse {
    pub status: reqwest::StatusCode,
    /// The application error code from an `{"error": {"code": ...}}`
    /// envelope, when one was sent.
    pub code: Option<String>,
    /// The raw `Retry-After` header, when present (delay-seconds or
    /// HTTP-date; parsed by the caller, malformed falls back to backoff).
    pub retry_after: Option<String>,
    /// The parsed success body on a 2xx (None when the body violates the
    /// contract shape — the caller treats that as a malformed success).
    pub resolved: Option<PaykitResolved>,
}

/// How a signed `activate` or `void` call failed (§B.11.3 named errors).
/// The terminal variants are per-contract final; `Unavailable` is the only
/// retryable outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaykitCommandError {
    /// 409: the prepare TTL reaped the invoice. Void the bind.
    PrepareExpired,
    /// 409: the invoice is in a finalized state. On `activate`: void the
    /// bind; on `void` after a lost 2xx it means the invoice activated.
    InvoiceFinalized,
    /// 404: no such invoice on this stack — a stack mixup; alert.
    UnknownInvoice,
    /// 409: the echoed `total_sats` disagrees with paykit's stored total.
    ActivationTotalMismatch,
    /// 409: the echoed `stack_id` is not this stack's identity.
    StackIdentityMismatch,
    /// Any other refusal (unknown contract state): terminal, alert.
    UnexpectedRejection(String),
    /// 5xx, transport error, timeout, or a malformed success body:
    /// retryable under the ordinary lease.
    Unavailable,
}

impl PaykitCommandError {
    fn from_status(status: reqwest::StatusCode, code: String) -> Self {
        match (status.as_u16(), code.as_str()) {
            (409, "prepare_expired") => PaykitCommandError::PrepareExpired,
            (409, "invoice_finalized") => PaykitCommandError::InvoiceFinalized,
            (409, "lifecycle_terminal" | "invoice_active") => PaykitCommandError::InvoiceFinalized,
            (404, "unknown_invoice") => PaykitCommandError::UnknownInvoice,
            (404, "not_found") => PaykitCommandError::UnknownInvoice,
            (409, "activation_total_mismatch") => PaykitCommandError::ActivationTotalMismatch,
            (409, "total_mismatch") => PaykitCommandError::ActivationTotalMismatch,
            (409, "stack_identity_mismatch") => PaykitCommandError::StackIdentityMismatch,
            _ if status.is_server_error() => PaykitCommandError::Unavailable,
            _ if status.is_client_error() => PaykitCommandError::UnexpectedRejection(code),
            _ => PaykitCommandError::Unavailable,
        }
    }
}

/// Which paykit-server API the client speaks. One setting decides both the
/// signature preimage and the seller-readiness call, so a cutover (and its
/// rollback) is a single configuration change.
///
/// - `Fork` (default): `x-paykit-signature` signs the canonical JSON body
///   alone, and seller readiness is the public `GET /v0/accounts/{creator}`.
/// - `Upstream` (`pubky/paykit-server` rc9 and #55): the signature covers
///   [`paykit_signature_preimage`] (method, path and body), and seller
///   readiness is the signed `POST /setup/status`.
///
/// New work uses this configured API. Follow-up lifecycle commands instead
/// use the API persisted with their invoice, so a cutover or rollback cannot
/// reinterpret queued work's route, body, or signature framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PaykitApi {
    #[default]
    Fork,
    Upstream,
}

impl PaykitApi {
    /// Parses the [`ENV_PAYKIT_SERVER_API`] value.
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value.trim() {
            "fork" => Ok(Self::Fork),
            "upstream" => Ok(Self::Upstream),
            _ => anyhow::bail!("{ENV_PAYKIT_SERVER_API} must be `fork` or `upstream`"),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fork => "fork",
            Self::Upstream => "upstream",
        }
    }
}

/// The payment asset a seller's readiness is asked for, and the second half
/// of the availability cache key. Bitcoin is asked as the `asset`
/// denomination (`{"asset":"BTC",...}`, unchanged); USDT is asked as the
/// `accepted_asset` payment asset (`{"accepted_asset":"USDT",...}`), which
/// paykit-server answers from the seller's approved USDT address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetupAsset {
    Btc,
    Usdt,
}

impl SetupAsset {
    /// The asset's wire value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Btc => "BTC",
            Self::Usdt => "USDT",
        }
    }

    /// The closed `POST /setup/status` field the question is asked in.
    pub fn field(self) -> &'static str {
        match self {
            Self::Btc => "asset",
            Self::Usdt => "accepted_asset",
        }
    }
}

/// The coarse state `POST /setup/status` answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupStatus {
    Ready,
    SetupRequired,
    Unavailable,
}

/// Why `POST /setup/status` could not say `ready` or `setup_required`. Each
/// is one `reason` of the `paykit setup status unavailable` warning, which
/// carries the seller's 8-character prefix, the question asked and the
/// elapsed time, never the full creator, the URL or a signature.
enum SetupStatusFailure {
    Signing(String),
    Timeout,
    Transport(&'static str),
    Non2xx(u16),
    BodyNotJson,
    OutOfContract,
    PaykitUnavailable,
}

impl SetupStatusFailure {
    fn from_transport(error: &reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else {
            Self::Transport(transport_error_class(error))
        }
    }

    fn reason(&self) -> &'static str {
        match self {
            Self::Signing(_) => "signing",
            Self::Timeout => "timeout",
            Self::Transport(_) => "transport",
            Self::Non2xx(_) => "non_2xx",
            Self::BodyNotJson => "body_not_json",
            Self::OutOfContract => "out_of_contract",
            Self::PaykitUnavailable => "paykit_unavailable",
        }
    }

    fn log(&self, seller_pubky: &str, asset: Option<SetupAsset>, elapsed: Duration) {
        let seller = crate::logging::actor_prefix(seller_pubky);
        let question = asset.map_or("authority", SetupAsset::as_str);
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let reason = self.reason();
        match self {
            Self::Signing(detail) => tracing::warn!(
                reason,
                seller = %seller,
                question,
                elapsed_ms,
                detail = %detail,
                "paykit setup status unavailable"
            ),
            Self::Transport(detail) => tracing::warn!(
                reason,
                seller = %seller,
                question,
                elapsed_ms,
                detail,
                "paykit setup status unavailable"
            ),
            Self::Non2xx(status) => tracing::warn!(
                reason,
                seller = %seller,
                question,
                elapsed_ms,
                status,
                "paykit setup status unavailable"
            ),
            _ => tracing::warn!(
                reason,
                seller = %seller,
                question,
                elapsed_ms,
                "paykit setup status unavailable"
            ),
        }
    }
}

/// A transport failure's class, without the URL or any upstream text.
fn transport_error_class(error: &reqwest::Error) -> &'static str {
    if error.is_connect() {
        "connect"
    } else if error.is_request() {
        "request"
    } else if error.is_body() {
        "body"
    } else if error.is_decode() {
        "decode"
    } else {
        "other"
    }
}

/// The bytes paykit-server verifies the `x-paykit-signature` over:
/// `"paykit-http-signature-v1\0" + METHOD + "\0" + path + "\0" + raw_body`,
/// with the method upper-cased and `path` the query-free request path
/// exactly as the server receives it.
pub fn paykit_signature_preimage(method: &str, path: &str, raw_body: &[u8]) -> Vec<u8> {
    const DOMAIN: &[u8] = b"paykit-http-signature-v1\0";
    let method = method.to_ascii_uppercase();
    let mut preimage =
        Vec::with_capacity(DOMAIN.len() + method.len() + 1 + path.len() + 1 + raw_body.len());
    preimage.extend_from_slice(DOMAIN);
    preimage.extend_from_slice(method.as_bytes());
    preimage.push(0);
    preimage.extend_from_slice(path.as_bytes());
    preimage.push(0);
    preimage.extend_from_slice(raw_body);
    preimage
}

/// The signed Paykit client: `x-paykit-signature` verified by paykit-server
/// against its trusted service key. What the signature covers depends on
/// the configured [`PaykitApi`].
pub struct PaykitClient {
    base_url: String,
    signing_key: SigningKey,
    api: PaykitApi,
    http: reqwest::Client,
    setup_status_timeout: Duration,
}

impl std::fmt::Debug for PaykitClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaykitClient")
            .field("base_url", &self.base_url)
            .field("api", &self.api)
            .field("setup_status_timeout", &self.setup_status_timeout)
            .field("signing_key", &"<redacted>")
            .finish()
    }
}

/// The canonical pubky-prefixed app-key form paykit-server's identifier
/// parsers require.
pub fn pubky_app_key(pubky: &str) -> String {
    format!("pubky{pubky}")
}

/// The Paykit `reference` of one bind attempt on an order: Crockford base32
/// of the first 16 bytes of SHA-256 over a domain tag, the order UUID, and
/// the attempt number. paykit-server holds one invoice per
/// `(creator, reference)` and refuses any other binding against it, so each
/// attempt needs its own reference; the same `(order, attempt)` always
/// derives the same one, so a transport retry of an attempt replays it.
pub fn attempt_reference(order_id: uuid::Uuid, attempt: i32) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"pubky-marketplace/paykit-attempt-reference/v1")
        .chain_update(order_id.as_bytes())
        .chain_update(attempt.to_be_bytes())
        .finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    crockford_bundle_id(&bytes)
}

/// Stable UUID-v4 reference for one upstream bind attempt. Version and
/// variant bits are set after deterministic derivation, so transport replay
/// reuses one reference while a new bind attempt gets a new one.
pub fn upstream_attempt_reference(order_id: uuid::Uuid, attempt: i32) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"pubky-marketplace/upstream-paykit-reference/v1")
        .chain_update(order_id.as_bytes())
        .chain_update(attempt.to_be_bytes())
        .finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

/// Stable operation identity paired with [`upstream_attempt_reference`].
pub fn upstream_operation_id(reference: &str, attempt: i32) -> String {
    format!("marketplace-payment:{reference}:{attempt}")
}

/// Mirrors the Shop's `shortOrderReference` (`orderId.slice(0, 8)`): change both together.
fn upstream_order_description(order_id: uuid::Uuid) -> String {
    let compact = order_id.simple().to_string();
    format!("Pubky Shop order {}", &compact[..8])
}

/// The single per-order reference every bind used before per-attempt
/// references: Crockford base32 of the order UUID. Attempts released
/// under it are polled by it.
pub fn legacy_order_reference(order_id: uuid::Uuid) -> String {
    crockford_bundle_id(order_id.as_bytes())
}

/// Crockford base32 (uppercase, no padding) of 16 bytes: the encoding
/// `locks-core` bundle identifiers use, so the value is accepted verbatim
/// as a `bundle_id` by paykit-server.
fn crockford_bundle_id(bytes: &[u8; 16]) -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut output = String::with_capacity(26);
    let mut buffer: u64 = 0;
    let mut bits: u32 = 0;
    for byte in bytes {
        buffer = (buffer << 8) | u64::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            output.push(ALPHABET[((buffer >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        output.push(ALPHABET[((buffer << (5 - bits)) & 0x1f) as usize] as char);
    }
    output
}

impl PaykitClient {
    pub fn new(base_url: &str, signing_seed_hex: &str) -> anyhow::Result<Self> {
        let base_url = base_url.trim_end_matches('/').to_string();
        if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
            anyhow::bail!("{ENV_PAYKIT_SERVER_URL} must be an http(s) URL");
        }
        let seed = hex::decode(signing_seed_hex.trim()).map_err(|_| {
            anyhow::anyhow!("{ENV_PAYKIT_REQUEST_SIGNING_KEY} must be 64 hexadecimal characters")
        })?;
        let seed = <[u8; 32]>::try_from(seed).map_err(|_| {
            anyhow::anyhow!("{ENV_PAYKIT_REQUEST_SIGNING_KEY} must decode to exactly 32 bytes")
        })?;
        Ok(Self {
            base_url,
            signing_key: SigningKey::from_bytes(&seed),
            api: PaykitApi::Fork,
            http: reqwest::Client::builder().timeout(HTTP_TIMEOUT).build()?,
            setup_status_timeout: DEFAULT_SETUP_STATUS_TIMEOUT,
        })
    }

    /// Selects the paykit-server API this client speaks (default
    /// [`PaykitApi::Fork`]).
    pub fn with_api(mut self, api: PaykitApi) -> Self {
        self.api = api;
        self
    }

    /// How long the upstream `POST /setup/status` may take (default
    /// [`DEFAULT_SETUP_STATUS_TIMEOUT`]). Every other availability read keeps
    /// its 3 s timeout.
    pub fn with_setup_status_timeout(mut self, timeout: Duration) -> Self {
        self.setup_status_timeout = timeout;
        self
    }

    /// Whether the seller can receive Bitcoin right now: the only input to
    /// `bitcoin_available`. `Ok(true)` only for a ready seller; `Ok(false)`
    /// when the seller has to (re)do Paykit setup; `Err(Unavailable)` when
    /// paykit-server cannot say, so the availability cache retries and serves
    /// the last known value until it goes stale. Nothing here ever starts a
    /// Paykit authorization flow.
    pub async fn seller_ready(&self, seller_pubky: &str) -> Result<bool, PaykitRequestError> {
        match self.api {
            PaykitApi::Fork => self.fork_account_claimed(seller_pubky).await,
            PaykitApi::Upstream => self.upstream_setup_ready(seller_pubky).await,
        }
    }

    /// Upstream seller readiness: signed `POST /setup/status` for BTC. Only
    /// `ready` permits Bitcoin offers; `setup_required` means the seller
    /// must set up Paykit; `unavailable`, a non-2xx answer, a transport
    /// failure and any body outside the closed `{"status": ...}` contract
    /// are all retryable outages.
    async fn upstream_setup_ready(&self, seller_pubky: &str) -> Result<bool, PaykitRequestError> {
        match self
            .upstream_setup_status(seller_pubky, Some(SetupAsset::Btc))
            .await?
        {
            SetupStatus::Ready => Ok(true),
            SetupStatus::SetupRequired => Ok(false),
            SetupStatus::Unavailable => Err(PaykitRequestError::Unavailable),
        }
    }

    /// Whether the seller can receive `asset` right now, for the public
    /// availability cache: `Ok(true)` only for `ready`, `Ok(false)` for
    /// `setup_required`, and an error whenever paykit-server cannot say, so
    /// the cache keeps serving its last value until it goes stale. Fork
    /// paykit-server has no per-asset readiness: only Bitcoin is answered
    /// there, and any other asset is never ready.
    pub async fn seller_ready_for(
        &self,
        seller_pubky: &str,
        asset: SetupAsset,
    ) -> Result<bool, PaykitRequestError> {
        match self.api {
            PaykitApi::Fork if asset == SetupAsset::Btc => {
                self.fork_account_claimed(seller_pubky).await
            }
            PaykitApi::Fork => Ok(false),
            PaykitApi::Upstream => match self
                .upstream_setup_status(seller_pubky, Some(asset))
                .await?
            {
                SetupStatus::Ready => Ok(true),
                SetupStatus::SetupRequired => Ok(false),
                SetupStatus::Unavailable => Err(PaykitRequestError::Unavailable),
            },
        }
    }

    /// The signed `POST /setup/status` of `pubky/paykit-server` (the
    /// `accepted_asset` field needs the build that adds it), for one creator.
    /// With an asset it answers whether the seller's approved receiving
    /// details can accept it (`asset: "BTC"` for Bitcoin, `accepted_asset:
    /// "USDT"` for USDT, see [`SetupAsset::field`]); without one it answers
    /// whether the creator's Paykit authority itself is usable. The body is
    /// closed (`{"accepted_asset"? | "asset"?, "creator"}`) and so is the
    /// answer
    /// (`{"status": "ready" | "setup_required" | "unavailable"}`): a non-2xx
    /// answer, a transport failure, no answer within the setup status timeout
    /// ([`DEFAULT_SETUP_STATUS_TIMEOUT`] unless
    /// [`ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS`] overrides it) and anything
    /// outside the contract are `Err(Unavailable)`. Every one of those, and
    /// the `unavailable` answer itself, is logged at warn as
    /// `paykit setup status unavailable` with a `reason` (see
    /// `SetupStatusFailure`). Nothing here ever starts a Paykit authorization
    /// flow: rc10 says callers "must not convert `unavailable` into a new
    /// authorization flow". A server that predates `accepted_asset` refuses
    /// the USDT body with `400 invalid_request`, which is a non-2xx answer
    /// and so fails closed as `Err(Unavailable)`: USDT is not offered.
    pub async fn upstream_setup_status(
        &self,
        seller_pubky: &str,
        asset: Option<SetupAsset>,
    ) -> Result<SetupStatus, PaykitRequestError> {
        let started = std::time::Instant::now();
        let unavailable = |failure: SetupStatusFailure| {
            failure.log(seller_pubky, asset, started.elapsed());
            PaykitRequestError::Unavailable
        };
        let url = format!("{}/setup/status", self.base_url);
        let mut request = serde_json::json!({ "creator": pubky_app_key(seller_pubky) });
        if let Some(asset) = asset {
            request[asset.field()] = serde_json::json!(asset.as_str());
        }
        let (body, signature) = self
            .signed_body(&url, &request)
            .map_err(|error| unavailable(SetupStatusFailure::Signing(error.to_string())))?;
        let response = self
            .http
            .post(url)
            .header("x-paykit-signature", signature)
            .body(body)
            .timeout(self.setup_status_timeout)
            .send()
            .await
            .map_err(|error| unavailable(SetupStatusFailure::from_transport(&error)))?;
        if !response.status().is_success() {
            return Err(unavailable(SetupStatusFailure::Non2xx(
                response.status().as_u16(),
            )));
        }
        let body = response
            .json::<serde_json::Value>()
            .await
            .map_err(|error| {
                unavailable(if error.is_timeout() {
                    SetupStatusFailure::Timeout
                } else {
                    SetupStatusFailure::BodyNotJson
                })
            })?;
        let status = body
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get("status"))
            .and_then(serde_json::Value::as_str);
        match status {
            Some("ready") => Ok(SetupStatus::Ready),
            Some("setup_required") => Ok(SetupStatus::SetupRequired),
            Some("unavailable") => {
                SetupStatusFailure::PaykitUnavailable.log(seller_pubky, asset, started.elapsed());
                Ok(SetupStatus::Unavailable)
            }
            _ => Err(unavailable(SetupStatusFailure::OutOfContract)),
        }
    }

    /// Fork seller readiness: whether the seller has a claimed watch-only
    /// account (`GET /v0/accounts/{creator}`).
    /// Every failure is logged at warn as `paykit account lookup unavailable`
    /// with a `reason` (`timeout`, `transport`, `non_2xx`, `bad_body`).
    async fn fork_account_claimed(&self, seller_pubky: &str) -> Result<bool, PaykitRequestError> {
        let started = std::time::Instant::now();
        let unavailable = |reason: &'static str, status: Option<u16>| {
            tracing::warn!(
                reason,
                seller = %crate::logging::actor_prefix(seller_pubky),
                elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                status,
                "paykit account lookup unavailable"
            );
            PaykitRequestError::Unavailable
        };
        let response = self
            .http
            .get(format!(
                "{}/v0/accounts/{}",
                self.base_url,
                pubky_app_key(seller_pubky)
            ))
            .timeout(AVAILABILITY_HTTP_TIMEOUT)
            .send()
            .await
            .map_err(|error| {
                unavailable(
                    if error.is_timeout() {
                        "timeout"
                    } else {
                        "transport"
                    },
                    None,
                )
            })?;
        if !response.status().is_success() {
            return Err(unavailable("non_2xx", Some(response.status().as_u16())));
        }
        #[derive(Deserialize)]
        struct Existence {
            claimed: bool,
        }
        response
            .json::<Existence>()
            .await
            .map(|existence| existence.claimed)
            .map_err(|error| {
                unavailable(
                    if error.is_timeout() {
                        "timeout"
                    } else {
                        "bad_body"
                    },
                    None,
                )
            })
    }

    /// Reads Paykit's rail-wide Bitcoin offer gate (see
    /// [`rail_offer_available`] for the accepted readiness shapes). It is
    /// the public, unsigned `GET /health/ready`, which fork and upstream
    /// both serve, so it does not depend on [`PaykitApi`].
    pub async fn rail_health(&self) -> Result<bool, PaykitRequestError> {
        let response = self
            .http
            .get(format!("{}/health/ready", self.base_url))
            .timeout(AVAILABILITY_HTTP_TIMEOUT)
            .send()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        if !response.status().is_success() {
            return Err(PaykitRequestError::Unavailable);
        }
        let body = response
            .json::<serde_json::Value>()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        Ok(rail_offer_available(&body))
    }

    /// Canonicalizes `value` and signs it for a `POST` to `url`. The fork
    /// signs the body alone; upstream signs the request preimage, whose path
    /// is the URL's path (including any base-URL prefix the server sees).
    fn signed_body_for_api(
        &self,
        api: PaykitApi,
        url: &str,
        value: &serde_json::Value,
    ) -> anyhow::Result<(String, String)> {
        let body = serde_json_canonicalizer::to_string(value)?;
        let message = match api {
            PaykitApi::Fork => body.as_bytes().to_vec(),
            PaykitApi::Upstream => {
                let url = url::Url::parse(url)?;
                paykit_signature_preimage("POST", url.path(), body.as_bytes())
            }
        };
        let signature = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            self.signing_key.sign(&message).to_bytes(),
        );
        Ok((body, signature))
    }

    fn signed_body(
        &self,
        url: &str,
        value: &serde_json::Value,
    ) -> anyhow::Result<(String, String)> {
        self.signed_body_for_api(self.api, url, value)
    }

    /// The base URL this client dials. The bind persists this value as the
    /// order's `paykit_stack_endpoint` in the same transaction as phase 1,
    /// so later activate/void calls route to the issuing stack even after
    /// `PAYKIT_SERVER_URL` is repointed.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn api(&self) -> PaykitApi {
        self.api
    }

    /// Phase 1 (§B.11.3): prepares (or idempotently replays) the Paykit
    /// payment request for a physical bitcoin order. `expires_at` is the
    /// exact hold deadline the bind armed; `reference` is the bind
    /// attempt's [`attempt_reference`] and `idempotency_key` is
    /// `{reference}:{bind_attempt}`. The 200 body is the verbatim
    /// prepared shape; a legacy 204 or a body missing any field is a
    /// hard refusal.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_payment_request(
        &self,
        seller_pubky: &str,
        buyer_pubky: &str,
        order_id: uuid::Uuid,
        bind_attempt: i32,
        amount_sats: u64,
        expires_at: chrono::DateTime<chrono::Utc>,
        payment_window_seconds: i64,
    ) -> Result<PaykitPrepared, PaykitRequestError> {
        let reference = match self.api {
            PaykitApi::Fork => attempt_reference(order_id, bind_attempt),
            PaykitApi::Upstream => upstream_attempt_reference(order_id, bind_attempt),
        };
        let (url, request) = match self.api {
            PaykitApi::Fork => (
                format!("{}/v0/payment-requests", self.base_url),
                serde_json::json!({
                    "amount_sats": amount_sats,
                    "creator": pubky_app_key(seller_pubky),
                    "reader": pubky_app_key(buyer_pubky),
                    "reference": reference,
                    "expires_at": expires_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    "idempotency_key": format!("{reference}:{bind_attempt}"),
                }),
            ),
            PaykitApi::Upstream => (
                format!("{}/marketplace/payment-requests/prepare", self.base_url),
                serde_json::json!({
                    "amount_sats": amount_sats,
                    "creator": pubky_app_key(seller_pubky),
                    "description": upstream_order_description(order_id),
                    "operation_id": upstream_operation_id(&reference, bind_attempt),
                    "payment_window_seconds": payment_window_seconds,
                    "reader": pubky_app_key(buyer_pubky),
                    "reference": reference,
                }),
            ),
        };
        let (body, signature) = self
            .signed_body(&url, &request)
            .map_err(|_| PaykitRequestError::Rejected)?;
        let response = self
            .http
            .post(url)
            .header("x-paykit-signature", signature)
            .body(body)
            .send()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        let status = response.status();
        if status.is_success() {
            if status != reqwest::StatusCode::OK {
                tracing::error!(
                    status = %status,
                    "paykit phase 1 answered a bodyless success; refusing the bind"
                );
                return Err(PaykitRequestError::Rejected);
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|_| PaykitRequestError::Unavailable)?;
            let prepared = match self.api {
                PaykitApi::Fork => serde_json::from_slice::<ForkPrepared>(&bytes)
                    .ok()
                    .filter(|prepared| prepared.state == "prepared")
                    .map(|prepared| PaykitPrepared::Fork {
                        invoice_id: prepared.invoice_id,
                        stack_id: prepared.stack_id,
                        allocation_mode: prepared.allocation_mode,
                        nonce_sats: prepared.nonce_sats,
                        total_sats: prepared.total_sats,
                        expires_at: prepared.expires_at,
                        prepare_expires_at: prepared.prepare_expires_at,
                        derived_address_fingerprint: prepared.derived_address_fingerprint,
                    }),
                PaykitApi::Upstream => serde_json::from_slice::<UpstreamPrepared>(&bytes)
                    .ok()
                    .filter(|prepared| {
                        prepared.state == "prepared" && prepared.total_sats == amount_sats
                    })
                    .map(|prepared| PaykitPrepared::Upstream {
                        invoice_id: prepared.invoice_id,
                        total_sats: prepared.total_sats,
                        prepare_expires_at: prepared.prepare_expires_at,
                    }),
            };
            return prepared.ok_or_else(|| {
                tracing::error!("paykit phase 1 returned a body violating the prepared shape");
                PaykitRequestError::Rejected
            });
        }
        let code = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| body["error"]["code"].as_str().map(str::to_owned))
            .unwrap_or_default();
        match (status, code.as_str()) {
            (_, "creator_session_invalid" | "seller_setup_pending") => {
                Err(PaykitRequestError::SellerAccountUnavailable)
            }
            (_, "reader_not_payable") => Err(PaykitRequestError::ReaderNotPayable),
            (_, "reader_setup_pending") => Err(PaykitRequestError::ReaderSetupPending),
            (_, "operation_conflict") => {
                tracing::error!(
                    %status,
                    %code,
                    %order_id,
                    "ALERT upstream paykit refused a marketplace-derived prepare request"
                );
                Err(PaykitRequestError::Rejected)
            }
            (_, "invalid_signature") => {
                tracing::error!(
                    %status,
                    %code,
                    %order_id,
                    "ALERT upstream paykit rejected the Marketplace signing identity"
                );
                Err(PaykitRequestError::Unavailable)
            }
            (_, "invalid_request" | "invoice_conflict") | (reqwest::StatusCode::CONFLICT, _) => {
                Err(PaykitRequestError::Rejected)
            }
            // A timed-out preparation may have committed remotely. Never
            // replay this spent attempt: next bind reserves a fresh identity,
            // while orphan preparation stays unpublished and expires.
            (_, "dependency_timeout") => Err(PaykitRequestError::Unavailable),
            // `bitcoin_creation_disabled` (503, §C.16) and everything else:
            // refused cleanly as an availability failure, as today.
            _ => Err(PaykitRequestError::Unavailable),
        }
    }

    /// Phase 1 of the multi-asset contract: prepares (or idempotently
    /// replays) the Marketplace request for `terms`, offering the assets
    /// paykit-server derives from the seller's setup, narrowed by
    /// `terms.only`. The body carries the denomination and amount in base
    /// units, never an amount per asset: paykit-server fixes any Bitcoin
    /// conversion rate at this call.
    ///
    /// The 200 body must repeat the denomination and amount, list a
    /// non-empty subset of the asked assets (when narrowed) with one whole
    /// amount each; anything else is a hard refusal. Upstream only.
    pub async fn prepare_marketplace_request(
        &self,
        seller_pubky: &str,
        buyer_pubky: &str,
        order_id: uuid::Uuid,
        bind_attempt: i32,
        terms: &MarketplaceRequestTerms,
        payment_window_seconds: i64,
    ) -> Result<PaykitAssetsPrepared, PaykitRequestError> {
        if self.api != PaykitApi::Upstream {
            return Err(PaykitRequestError::Rejected);
        }
        let reference = upstream_attempt_reference(order_id, bind_attempt);
        let url = format!("{}/marketplace/payment-requests/prepare", self.base_url);
        let mut request = serde_json::json!({
            "amount": terms.amount_minor.to_string(),
            "asset": terms.denomination.as_str(),
            "creator": pubky_app_key(seller_pubky),
            "description": upstream_order_description(order_id),
            "operation_id": upstream_operation_id(&reference, bind_attempt),
            "payment_window_seconds": payment_window_seconds,
            "reader": pubky_app_key(buyer_pubky),
            "reference": reference,
        });
        if let Some(only) = &terms.only {
            request["accepted_assets"] =
                serde_json::json!(only.iter().map(|asset| asset.as_str()).collect::<Vec<_>>());
        }
        let (body, signature) = self
            .signed_body(&url, &request)
            .map_err(|_| PaykitRequestError::Rejected)?;
        let response = self
            .http
            .post(url)
            .header("x-paykit-signature", signature)
            .body(body)
            .send()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        let status = response.status();
        if status.is_success() {
            if status != reqwest::StatusCode::OK {
                tracing::error!(
                    status = %status,
                    "paykit phase 1 answered a bodyless success; refusing the bind"
                );
                return Err(PaykitRequestError::Rejected);
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|_| PaykitRequestError::Unavailable)?;
            let prepared = serde_json::from_slice::<AssetsEcho>(&bytes)
                .ok()
                .filter(|echo| echo.state == "prepared")
                .filter(|echo| echo.repeats(terms.denomination, terms.amount_minor))
                .and_then(|echo| {
                    let offered =
                        offered_assets_from_wire(&echo.accepted_assets, &echo.payment_amounts)?;
                    let narrowed = terms.only.as_ref().is_none_or(|only| {
                        offered.assets().iter().all(|asset| only.contains(asset))
                    });
                    narrowed.then_some(PaykitAssetsPrepared {
                        invoice_id: echo.invoice_id,
                        prepare_expires_at: echo.prepare_expires_at?,
                        offered,
                    })
                });
            return prepared.ok_or_else(|| {
                tracing::error!(
                    "paykit phase 1 returned a body violating the multi-asset prepared shape"
                );
                PaykitRequestError::Rejected
            });
        }
        let code = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| body["error"]["code"].as_str().map(str::to_owned))
            .unwrap_or_default();
        match (status, code.as_str()) {
            (_, "creator_session_invalid" | "seller_setup_pending") => {
                Err(PaykitRequestError::SellerAccountUnavailable)
            }
            (_, "reader_not_payable") => Err(PaykitRequestError::ReaderNotPayable),
            (_, "reader_setup_pending") => Err(PaykitRequestError::ReaderSetupPending),
            (_, "operation_conflict") => {
                tracing::error!(
                    %status,
                    %code,
                    %order_id,
                    "ALERT upstream paykit refused a marketplace-derived prepare request"
                );
                Err(PaykitRequestError::Rejected)
            }
            (_, "invalid_signature") => {
                tracing::error!(
                    %status,
                    %code,
                    %order_id,
                    "ALERT upstream paykit rejected the Marketplace signing identity"
                );
                Err(PaykitRequestError::Unavailable)
            }
            // The deployment says it runs the multi-asset contract, yet the
            // server cannot carry what it asks for: a configuration fault,
            // never the buyer's.
            (_, "asset_unsupported" | "payment_window_exceeds_cap") => {
                tracing::error!(
                    %status,
                    %code,
                    %order_id,
                    "ALERT upstream paykit cannot prepare the requested assets or window; \
                     check PAYKIT_MARKETPLACE_ASSETS and the payment window"
                );
                Err(PaykitRequestError::Unavailable)
            }
            (_, "invalid_request" | "invoice_conflict") | (reqwest::StatusCode::CONFLICT, _) => {
                Err(PaykitRequestError::Rejected)
            }
            (_, "dependency_timeout") => Err(PaykitRequestError::Unavailable),
            _ => Err(PaykitRequestError::Unavailable),
        }
    }

    /// Phase 2 of the multi-asset contract: activates a prepared invoice,
    /// idempotently, naming the persisted denomination and amount. The 200
    /// body must echo them and the persisted offer; a disagreement is
    /// [`PaykitCommandError::ActivationTotalMismatch`], like a legacy total
    /// that differs. Upstream only.
    pub async fn activate_marketplace_request(
        &self,
        target: &PaykitLifecycleTarget,
        invoice_id: uuid::Uuid,
        terms: &ActivationTerms,
    ) -> Result<PaykitAssetsActivated, PaykitCommandError> {
        let PaykitLifecycleTarget::Upstream { creator } = target else {
            return Err(PaykitCommandError::UnexpectedRejection(
                "multi-asset activation needs the upstream API".to_string(),
            ));
        };
        let response = self
            .post_signed_to(
                PaykitApi::Upstream,
                self.base_url.as_str(),
                "/marketplace/payment-requests/activate",
                serde_json::json!({
                    "amount": terms.amount_minor.to_string(),
                    "asset": terms.denomination.as_str(),
                    "creator": pubky_app_key(creator),
                    "invoice_id": invoice_id,
                }),
            )
            .await?;
        let status = response.status();
        if status.is_success() {
            let bytes = response
                .bytes()
                .await
                .map_err(|_| PaykitCommandError::Unavailable)?;
            let echo = serde_json::from_slice::<AssetsEcho>(&bytes)
                .ok()
                .filter(|echo| echo.invoice_id == invoice_id && echo.state == "active")
                .ok_or(PaykitCommandError::Unavailable)?;
            let (Some(activated_at), Some(payment_deadline)) =
                (echo.activated_at, echo.payment_deadline)
            else {
                return Err(PaykitCommandError::Unavailable);
            };
            let echoes_terms = echo.repeats(terms.denomination, terms.amount_minor)
                && offered_assets_from_wire(&echo.accepted_assets, &echo.payment_amounts)
                    == Some(terms.offered);
            return if echoes_terms {
                Ok(PaykitAssetsActivated {
                    invoice_id,
                    activated_at,
                    payment_deadline,
                })
            } else {
                Err(PaykitCommandError::ActivationTotalMismatch)
            };
        }
        let (status, code) = Self::error_code(response).await;
        Err(PaykitCommandError::from_status(status, code))
    }

    /// One signed POST to an explicit endpoint (the persisted per-order
    /// stack endpoint, which may predate the configured base URL).
    async fn post_signed_to(
        &self,
        api: PaykitApi,
        endpoint: &str,
        path: &str,
        body: serde_json::Value,
    ) -> Result<reqwest::Response, PaykitCommandError> {
        let url = format!("{}{path}", endpoint.trim_end_matches('/'));
        let (body, signature) = self.signed_body_for_api(api, &url, &body).map_err(|_| {
            PaykitCommandError::UnexpectedRejection("body did not canonicalize".to_string())
        })?;
        self.http
            .post(url)
            .header("x-paykit-signature", signature)
            .body(body)
            .send()
            .await
            .map_err(|_| PaykitCommandError::Unavailable)
    }

    async fn error_code(response: reqwest::Response) -> (reqwest::StatusCode, String) {
        let status = response.status();
        let code = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| body["error"]["code"].as_str().map(str::to_owned))
            .unwrap_or_default();
        (status, code)
    }

    /// Phase 2 (§B.11.3): activates a prepared invoice, idempotently.
    /// `invoice_id` is repeated in the signed body; `stack_id` and
    /// `total_sats` are echoed as guards.
    pub async fn activate_payment_request(
        &self,
        target: &PaykitLifecycleTarget,
        invoice_id: uuid::Uuid,
        total_sats: u64,
        activation_attempt: u64,
    ) -> Result<PaykitActivated, PaykitCommandError> {
        let (endpoint, path, body) = match target {
            PaykitLifecycleTarget::Fork { endpoint, stack_id } => (
                endpoint.as_str(),
                format!("/v0/payment-requests/{invoice_id}/activate"),
                serde_json::json!({
                    "invoice_id": invoice_id,
                    "stack_id": stack_id,
                    "total_sats": total_sats,
                    "activation_attempt": activation_attempt,
                }),
            ),
            PaykitLifecycleTarget::Upstream { creator } => (
                self.base_url.as_str(),
                "/marketplace/payment-requests/activate".to_string(),
                serde_json::json!({
                    "creator": pubky_app_key(creator),
                    "invoice_id": invoice_id,
                    "total_sats": total_sats,
                }),
            ),
        };
        let response = self
            .post_signed_to(target.api(), endpoint, &path, body)
            .await?;
        let status = response.status();
        if status.is_success() {
            let bytes = response
                .bytes()
                .await
                .map_err(|_| PaykitCommandError::Unavailable)?;
            let activated = match target {
                PaykitLifecycleTarget::Fork { .. } => {
                    serde_json::from_slice::<ForkActivated>(&bytes)
                        .ok()
                        .filter(|body| body.state == "observing")
                        .map(|body| PaykitActivated {
                            invoice_id: body.invoice_id,
                            activated_at: body.activated_at,
                            payment_deadline: body.expires_at,
                            total_sats: body.total_sats,
                        })
                }
                PaykitLifecycleTarget::Upstream { .. } => {
                    serde_json::from_slice::<UpstreamActivated>(&bytes)
                        .ok()
                        .filter(|body| body.state == "active")
                        .map(|body| PaykitActivated {
                            invoice_id: body.invoice_id,
                            activated_at: body.activated_at,
                            payment_deadline: body.payment_deadline,
                            total_sats: body.total_sats,
                        })
                }
            };
            return activated
                .filter(|body| body.invoice_id == invoice_id && body.total_sats == total_sats)
                .ok_or(PaykitCommandError::Unavailable);
        }
        let (status, code) = Self::error_code(response).await;
        Err(PaykitCommandError::from_status(status, code))
    }

    /// Voids a prepared invoice, idempotently (§B.11.3). `stack_id` is the
    /// value phase 1 returned, never one re-derived from configuration.
    pub async fn void_payment_request(
        &self,
        target: &PaykitLifecycleTarget,
        invoice_id: uuid::Uuid,
        reason: &str,
    ) -> Result<PaykitVoided, PaykitCommandError> {
        let (endpoint, path, body) = match target {
            PaykitLifecycleTarget::Fork { endpoint, stack_id } => (
                endpoint.as_str(),
                format!("/v0/payment-requests/{invoice_id}/void"),
                serde_json::json!({
                    "invoice_id": invoice_id,
                    "stack_id": stack_id,
                    "reason": reason,
                }),
            ),
            PaykitLifecycleTarget::Upstream { creator } => (
                self.base_url.as_str(),
                "/marketplace/payment-requests/void".to_string(),
                serde_json::json!({
                    "creator": pubky_app_key(creator),
                    "invoice_id": invoice_id,
                }),
            ),
        };
        let response = self
            .post_signed_to(target.api(), endpoint, &path, body)
            .await?;
        let status = response.status();
        if status.is_success() {
            let body = response
                .json::<PaykitVoided>()
                .await
                .map_err(|_| PaykitCommandError::Unavailable)?;
            let accepted_state = match target {
                PaykitLifecycleTarget::Fork { .. } => body.state.starts_with("void_"),
                PaykitLifecycleTarget::Upstream { .. } => body.state == "voided",
            };
            return if body.invoice_id == invoice_id && accepted_state {
                Ok(body)
            } else {
                Err(PaykitCommandError::Unavailable)
            };
        }
        let (status, code) = Self::error_code(response).await;
        Err(PaykitCommandError::from_status(status, code))
    }

    /// §B.9 resolve: records the marketplace-authoritative money outcome on
    /// the issuing stack, idempotent on `(invoice_id, resolution)`. The
    /// canonical body is exactly `{invoice_id, resolution, resolved_at,
    /// stack_id}` (the captured contract shape); `stack_id` is the value
    /// phase 1 returned, and the call dials the ROW's pinned endpoint.
    pub async fn resolve_payment_request(
        &self,
        target: &PaykitLifecycleTarget,
        invoice_id: uuid::Uuid,
        resolution: &str,
        resolved_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<PaykitResolveResponse, PaykitCommandError> {
        let (endpoint, path, request) = match target {
            PaykitLifecycleTarget::Fork { endpoint, stack_id } => (
                endpoint.as_str(),
                format!("/v0/payment-requests/{invoice_id}/resolve"),
                serde_json::json!({
                    "invoice_id": invoice_id,
                    "resolution": resolution,
                    "resolved_at": resolved_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    "stack_id": stack_id,
                }),
            ),
            PaykitLifecycleTarget::Upstream { creator } => (
                self.base_url.as_str(),
                "/marketplace/payment-requests/resolve".to_string(),
                serde_json::json!({
                    "creator": pubky_app_key(creator),
                    "invoice_id": invoice_id,
                    "outcome": resolution,
                }),
            ),
        };
        let response = self
            .post_signed_to(target.api(), endpoint, &path, request)
            .await?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = response.text().await.unwrap_or_default();
        if status.is_success() {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct ForkResolved {
                invoice_id: uuid::Uuid,
                resolution: String,
                resolved_at: chrono::DateTime<chrono::Utc>,
                state: String,
            }
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct UpstreamResolved {
                invoice_id: uuid::Uuid,
                outcome: String,
                resolved_at: chrono::DateTime<chrono::Utc>,
            }
            let resolved = match target {
                PaykitLifecycleTarget::Fork { .. } => serde_json::from_str::<ForkResolved>(&body)
                    .ok()
                    .filter(|value| value.invoice_id == invoice_id && !value.state.is_empty())
                    .map(|value| PaykitResolved {
                        invoice_id: value.invoice_id,
                        outcome: value.resolution,
                        resolved_at: value.resolved_at,
                    }),
                PaykitLifecycleTarget::Upstream { .. } => {
                    serde_json::from_str::<UpstreamResolved>(&body)
                        .ok()
                        .filter(|value| {
                            value.invoice_id == invoice_id && value.outcome == resolution
                        })
                        .map(|value| PaykitResolved {
                            invoice_id: value.invoice_id,
                            outcome: value.outcome,
                            resolved_at: value.resolved_at,
                        })
                }
            };
            return Ok(PaykitResolveResponse {
                status,
                code: None,
                retry_after,
                resolved,
            });
        }
        let code = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|body| body["error"]["code"].as_str().map(str::to_owned));
        Ok(PaykitResolveResponse {
            status,
            code,
            retry_after,
            resolved: None,
        })
    }

    /// Reads `stack_id` from an EXPLICIT endpoint's `/health/ready` (the
    /// pinned-endpoint half of the resolve pin, §B.8.8): the delivery arm
    /// compares the row's persisted identity against what that address
    /// currently answers, per endpoint rather than per process. Transport
    /// or shape failures are `Err`; a well-formed body without the field
    /// answers `None`.
    pub async fn stack_identity_at(
        &self,
        endpoint: &str,
    ) -> Result<Option<String>, PaykitRequestError> {
        let response = self
            .http
            .get(format!("{}/health/ready", endpoint.trim_end_matches('/')))
            .timeout(AVAILABILITY_HTTP_TIMEOUT)
            .send()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        if !response.status().is_success() {
            return Err(PaykitRequestError::Unavailable);
        }
        let body = response
            .json::<serde_json::Value>()
            .await
            .map_err(|_| PaykitRequestError::Unavailable)?;
        Ok(body["stack_id"].as_str().map(str::to_owned))
    }

    /// Reads the Receipt the seller's wallet issued for one Marketplace
    /// invoice (paykit-server `POST /marketplace/payment-requests/receipt`).
    /// A server without the route, an unknown invoice and any failure all
    /// read as no Receipt: the order keeps waiting for its seller.
    pub async fn marketplace_seller_receipt(
        &self,
        seller_pubky: &str,
        invoice_id: uuid::Uuid,
    ) -> SellerReceiptOutcome {
        let response = self
            .post_signed_to(
                PaykitApi::Upstream,
                &self.base_url,
                "/marketplace/payment-requests/receipt",
                serde_json::json!({
                    "creator": pubky_app_key(seller_pubky),
                    "invoice_id": invoice_id,
                }),
            )
            .await;
        let Ok(response) = response else {
            tracing::warn!(%invoice_id, "the seller receipt read failed to reach paykit-server");
            return SellerReceiptOutcome::Unavailable;
        };
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        let outcome = parse_seller_receipt(status, &body, invoice_id);
        if outcome == SellerReceiptOutcome::Unavailable {
            tracing::warn!(
                %invoice_id,
                status = status.as_u16(),
                "paykit-server answered the seller receipt read with something unusable"
            );
        }
        outcome
    }

    /// Reads one Marketplace invoice through the dedicated signed status
    /// endpoint. Producer fixture: paykit-server
    /// `34620d4dd612818152f3039e2ea34b214a2725ce`, tree
    /// `1d731a345f89ab4d6fb26a6ff15dd5b9a564ff2c` (typed lifecycle error
    /// envelopes on top of the published status contract).
    pub async fn marketplace_payment_status(
        &self,
        seller_pubky: &str,
        invoice_id: uuid::Uuid,
        expected_deadline: Option<chrono::DateTime<chrono::Utc>>,
    ) -> (PaykitStatusOutcome, Option<PaykitDeliveryState>) {
        let response = self
            .post_signed_to(
                PaykitApi::Upstream,
                &self.base_url,
                "/marketplace/payment-requests/status",
                serde_json::json!({
                    "creator": pubky_app_key(seller_pubky),
                    "invoice_id": invoice_id,
                }),
            )
            .await;
        let Ok(response) = response else {
            return (PaykitStatusOutcome::Unavailable, None);
        };
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return (PaykitStatusOutcome::NotFound, None);
        }
        if !response.status().is_success() {
            let status = response.status();
            let Ok(envelope) = response.json::<MarketplaceStatusErrorEnvelope>().await else {
                return (PaykitStatusOutcome::Unavailable, None);
            };
            let reason = match (status, envelope.error.code.as_str()) {
                (reqwest::StatusCode::SERVICE_UNAVAILABLE, "recovery_required") => {
                    "recovery_required"
                }
                (reqwest::StatusCode::CONFLICT, "invalid_conflict") => "invalid_conflict",
                _ => return (PaykitStatusOutcome::Unavailable, None),
            };
            tracing::error!(
                %invoice_id,
                reason,
                message = %envelope.error.message,
                "ALERT upstream paykit request lifecycle requires manual review"
            );
            return (
                PaykitStatusOutcome::ManualReview {
                    reason: reason.to_string(),
                    observation: None,
                },
                None,
            );
        }
        let Ok(body) = response.json::<MarketplaceStatusBody>().await else {
            return (PaykitStatusOutcome::Unavailable, None);
        };
        if body.invoice_id != invoice_id
            || !matches!(body.state.as_str(), "prepared" | "active" | "voided")
            || !body.request_state.as_deref().is_none_or(|state| {
                matches!(
                    state,
                    "proposed"
                        | "proposal_expired"
                        | "accepted"
                        | "rejected"
                        | "canceled"
                        | "proof_submitted"
                        | "active_recurring"
                )
            })
            || !body.payment_state.as_deref().is_none_or(|state| {
                matches!(state, "undetected" | "detected" | "confirmed" | "expired")
            })
            || !body
                .outcome
                .as_deref()
                .is_none_or(|value| matches!(value, "paid_manually" | "refunded" | "abandoned"))
            || body.outcome.is_some() != body.resolved_at.is_some()
        {
            return (PaykitStatusOutcome::Unavailable, None);
        }
        let delivery = match body.proposal_delivery_state.as_str() {
            "unpublished" => None,
            "pending" => Some(PaykitDeliveryState::Pending),
            "delivered" => Some(PaykitDeliveryState::Delivered),
            "failed" => Some(PaykitDeliveryState::Failed),
            _ => return (PaykitStatusOutcome::Unavailable, None),
        };
        // PostgreSQL timestamps retain microsecond precision. Compare the
        // producer deadline at that persisted precision so a valid status
        // remains pollable after its recovered deadline is round-tripped.
        let deadline_matches = expected_deadline.is_none_or(|expected| {
            body.payment_deadline
                .is_some_and(|actual| actual.timestamp_micros() == expected.timestamp_micros())
        });
        let multi_asset = match self.multi_asset_echo(&body) {
            Ok(echo) => echo,
            Err(()) => return (PaykitStatusOutcome::Unavailable, delivery),
        };
        if body.state != "active"
            || body.activated_at.is_none()
            || body.payment_deadline.is_none()
            || !deadline_matches
            || delivery.is_none()
        {
            return if matches!(body.state.as_str(), "prepared" | "voided")
                && body.proposal_delivery_state == "unpublished"
                && body.request_state.is_none()
                && body.payment_state.is_none()
                && body.activated_at.is_none()
                && body.payment_deadline.is_none()
                && body.bitcoin.is_none()
                && body.usdt_arbitrum.is_none()
                && body.paid_asset.is_none()
            {
                (PaykitStatusOutcome::Undetected, None)
            } else {
                (PaykitStatusOutcome::Unavailable, None)
            };
        }
        let payment_deadline = body
            .payment_deadline
            .expect("active status requires a payment deadline");
        let safe_request = matches!(
            body.request_state.as_deref(),
            Some("accepted" | "proof_submitted" | "active_recurring")
        );
        let usdt = multi_asset.usdt;
        let bitcoin_outcome = match body.bitcoin {
            None if usdt.is_some() => PaykitStatusOutcome::ActiveUndetected { payment_deadline },
            None => {
                return match body.payment_state.as_deref() {
                    Some("undetected" | "expired") => (
                        PaykitStatusOutcome::ActiveUndetected { payment_deadline },
                        delivery,
                    ),
                    _ => (PaykitStatusOutcome::Unavailable, delivery),
                };
            }
            Some(bitcoin) => {
                // With a USDT leg in the status the payment state can speak
                // for either rail, so a Bitcoin leg confirms only on its own
                // confirmations.
                let payment_state = match body.payment_state.as_deref() {
                    Some("confirmed") if usdt.is_some() && bitcoin.confirmations == 0 => {
                        Some("detected")
                    }
                    other => other,
                };
                let facts = PaykitStatusFacts {
                    allocation_mode: "exclusive".to_string(),
                    late_settlement: !bitcoin.paid_on_time
                        || !safe_request
                        || payment_state == Some("expired"),
                    payment_deadline: body.payment_deadline,
                    observation: PaykitObservation {
                        txid: Some(bitcoin.txid),
                        observed_sats: Some(bitcoin.observed_sats),
                        confirmations: Some(bitcoin.confirmations),
                        ..PaykitObservation::default()
                    },
                    amount_matched: Some(bitcoin.amount_matched),
                };
                if bitcoin.amount_matched
                    && matches!(body.request_state.as_deref(), None | Some("proposed"))
                {
                    PaykitStatusOutcome::AcceptancePending { facts }
                } else if bitcoin.amount_matched
                    && (!safe_request || payment_state == Some("expired"))
                {
                    PaykitStatusOutcome::Confirmed {
                        amount_matched: true,
                        facts,
                    }
                } else {
                    match payment_state {
                        Some("confirmed") => PaykitStatusOutcome::Confirmed {
                            amount_matched: bitcoin.amount_matched,
                            facts,
                        },
                        Some("detected") => PaykitStatusOutcome::Detected { facts },
                        Some("undetected" | "expired") => {
                            PaykitStatusOutcome::ActiveUndetected { payment_deadline }
                        }
                        _ => PaykitStatusOutcome::Unavailable,
                    }
                }
            }
        };
        let outcome = match usdt {
            Some(usdt) => PaykitStatusOutcome::UsdtObserved {
                usdt,
                bitcoin: Box::new(bitcoin_outcome),
                payment_deadline,
                paid_asset: multi_asset.paid_asset,
            },
            None => bitcoin_outcome,
        };
        (outcome, delivery)
    }

    /// Checks the multi-asset additions of a status against each other and
    /// returns the USDT observation they carry. A Bitcoin-only status has
    /// none of them and answers an empty echo. Any disagreement fails the
    /// whole status closed: the echoed offer must parse, a USDT observation
    /// needs USDT in the offer, and `paid_asset` must name a rail whose own
    /// object is a verified, matched, on-time payment.
    fn multi_asset_echo(&self, body: &MarketplaceStatusBody) -> Result<StatusEcho, ()> {
        match (&body.accepted_assets, &body.payment_amounts) {
            (None, None) => {}
            (Some(accepted), Some(amounts)) => {
                let offered = offered_assets_from_wire(accepted, amounts).ok_or(())?;
                if body.usdt_arbitrum.is_some() && offered.usdt_units.is_none() {
                    return Err(());
                }
                if body.bitcoin.is_some() && offered.btc_sats.is_none() {
                    return Err(());
                }
            }
            _ => return Err(()),
        }
        let usdt = body
            .usdt_arbitrum
            .as_ref()
            .map(|usdt| {
                let tx_hash =
                    crate::refund_destination::normalize_nonzero_transaction_hash(&usdt.tx_hash)
                        .ok_or(())?;
                let observed_units = match &usdt.observed_units {
                    None | Some(serde_json::Value::Null) => None,
                    Some(value) => Some(wire_units(value).ok_or(())?),
                };
                Ok::<_, ()>(PaykitUsdtObservation {
                    tx_hash,
                    observed_units,
                    confirmations: usdt.confirmations,
                    amount_matched: usdt.amount_matched,
                    paid_on_time: usdt.paid_on_time,
                    finalized: usdt.finalized,
                })
            })
            .transpose()?;
        if usdt
            .as_ref()
            .is_some_and(|usdt| usdt.finalized && !usdt.included())
        {
            return Err(());
        }
        match body.paid_asset.as_deref() {
            None => {}
            Some("USDT") if usdt.as_ref().is_some_and(PaykitUsdtObservation::paid) => {}
            Some("BTC")
                if body
                    .bitcoin
                    .as_ref()
                    .is_some_and(|bitcoin| bitcoin.amount_matched && bitcoin.paid_on_time) => {}
            Some(_) => return Err(()),
        }
        let paid_asset = body
            .paid_asset
            .as_deref()
            .and_then(AcceptedAsset::from_wire);
        Ok(StatusEcho { usdt, paid_asset })
    }

    /// Polls the payment status for one order reference against the strict
    /// `paykit.bitcoin_status/v2` contract (W1.14): a missing/wrong
    /// `contract_version`, a missing/unknown `allocation_mode`, an unknown
    /// status, a missing/mistyped mandatory `late_settlement` boolean, or
    /// a malformed body all fail CLOSED as `Unavailable` — never an
    /// automatic transition input.
    pub async fn payment_status(&self, seller_pubky: &str, reference: &str) -> PaykitStatusOutcome {
        self.payment_status_with_delivery(seller_pubky, reference)
            .await
            .0
    }

    /// [`Self::payment_status`] plus the request's delivery state from the
    /// same response (`paykit_delivery_state`), when the body carries a
    /// known one. The delivery state is reported even when the status
    /// itself fails closed on the payment contract.
    pub async fn payment_status_with_delivery(
        &self,
        seller_pubky: &str,
        reference: &str,
    ) -> (PaykitStatusOutcome, Option<PaykitDeliveryState>) {
        if self.api == PaykitApi::Upstream {
            // This fork-status path accepts a Locks bundle_id, not the
            // Marketplace UUID reference or invoice_id. Reaching it on an
            // upstream-configured client means a fork request survived the
            // cutover drain. Alert, then fail closed instead of guessing an
            // identity or attributing another flow. One alert per poll.
            tracing::error!(
                code = "paykit_fork_row_polled_under_upstream",
                seller_pubky,
                reference,
                "ALERT fork-issued paykit request polled under PAYKIT_SERVER_API=upstream; \
                 its payment may not be observed until the fork configuration is restored"
            );
            return (PaykitStatusOutcome::Unavailable, None);
        }
        let url = format!("{}/transactions/status", self.base_url);
        let Ok((body, signature)) = self.signed_body(
            &url,
            &serde_json::json!({
                "bundle_id": reference,
                "creator": pubky_app_key(seller_pubky),
            }),
        ) else {
            return (PaykitStatusOutcome::Unavailable, None);
        };
        let response = self
            .http
            .post(url)
            .header("x-paykit-signature", signature)
            .body(body)
            .send()
            .await;
        let response = match response {
            Ok(response) => response,
            Err(_) => {
                tracing::warn!("paykit payment status transport failure");
                return (PaykitStatusOutcome::Unavailable, None);
            }
        };
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return (PaykitStatusOutcome::NotFound, None);
        }
        if !response.status().is_success() {
            tracing::warn!(status = %response.status(), "paykit payment status rejected");
            return (PaykitStatusOutcome::Unavailable, None);
        }
        #[derive(Deserialize)]
        struct StatusBody {
            contract_version: Option<String>,
            status: Option<String>,
            allocation_mode: Option<String>,
            // Mandatory strict boolean (no default): an absent, null, or
            // wrong-typed `late_settlement` fails the whole body parse and
            // the poll fails CLOSED as `Unavailable`.
            late_settlement: bool,
            #[serde(default)]
            amount_matched: bool,
            #[serde(default)]
            observed_sats: Option<u64>,
            #[serde(default)]
            confirmations: Option<u32>,
            #[serde(default)]
            txid: Option<String>,
            #[serde(default)]
            paykit_delivery_state: Option<String>,
        }
        let Ok(bytes) = response.bytes().await else {
            tracing::warn!("paykit payment status returned a malformed body; failing closed");
            return (PaykitStatusOutcome::Unavailable, None);
        };
        let body = match serde_json::from_slice::<StatusBody>(&bytes) {
            Ok(body) => body,
            Err(_) => {
                if let Some(outcome) = upstream_payment_status(&bytes) {
                    return (outcome, None);
                }
                tracing::warn!("paykit payment status returned a malformed body; failing closed");
                return (PaykitStatusOutcome::Unavailable, None);
            }
        };
        let delivery = body
            .paykit_delivery_state
            .as_deref()
            .and_then(PaykitDeliveryState::from_wire);
        // Contract validation, fail closed: the version must be the strict
        // v2 marker and the mode exactly one of the two known values.
        if body.contract_version.as_deref() != Some(PAYKIT_STATUS_CONTRACT) {
            tracing::warn!(
                "paykit payment status violated the status contract version; failing closed"
            );
            return (PaykitStatusOutcome::Unavailable, delivery);
        }
        let Some(allocation_mode) = body
            .allocation_mode
            .filter(|mode| matches!(mode.as_str(), "exclusive" | "shared_manual"))
        else {
            tracing::warn!(
                "paykit payment status carried a missing or unknown allocation_mode; failing closed"
            );
            return (PaykitStatusOutcome::Unavailable, delivery);
        };
        let facts = PaykitStatusFacts {
            allocation_mode,
            late_settlement: body.late_settlement,
            payment_deadline: None,
            observation: PaykitObservation {
                txid: body.txid,
                observed_sats: body.observed_sats,
                confirmations: body.confirmations,
                ..PaykitObservation::default()
            },
            amount_matched: Some(body.amount_matched),
        };
        let outcome = match body.status.as_deref() {
            Some("undetected") => PaykitStatusOutcome::Undetected,
            Some("detected") => PaykitStatusOutcome::Detected { facts },
            Some("confirmed") => PaykitStatusOutcome::Confirmed {
                amount_matched: body.amount_matched,
                facts,
            },
            _ => PaykitStatusOutcome::Unavailable,
        };
        (outcome, delivery)
    }
}

/// The payment-methods runtime carried on [`crate::AppState`]: absent when
/// `STRIPE_KEY_ENCRYPTION_KEY` (the seller-secret key) is unset (the whole
/// surface is refused), with the Paykit leg additionally gated on its own
/// pair of variables.
pub struct PaymentsRuntime {
    pub secret_cipher: SellerSecretCipher,
    pub paykit: Option<PaykitClient>,
    pub paypal_ipn: PaypalIpnVerifier,
}

impl std::fmt::Debug for PaymentsRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PaymentsRuntime(<redacted>)")
    }
}

/// The Paykit client from its settings. URL and signing key come together
/// or not at all; the API selector and the setup status timeout are
/// meaningless without them, so setting either alone is refused rather than
/// silently ignored.
fn paykit_client_from_settings(
    url: Option<String>,
    signing_seed: Option<String>,
    api: Option<String>,
    setup_status_timeout: Option<String>,
) -> anyhow::Result<Option<PaykitClient>> {
    match (url, signing_seed) {
        (None, None) => {
            for (name, value) in [
                (ENV_PAYKIT_SERVER_API, &api),
                (
                    ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS,
                    &setup_status_timeout,
                ),
            ] {
                if value.is_some() {
                    anyhow::bail!(
                        "{name} is set without {ENV_PAYKIT_SERVER_URL} and \
                         {ENV_PAYKIT_REQUEST_SIGNING_KEY}"
                    );
                }
            }
            Ok(None)
        }
        (Some(url), Some(seed)) => {
            let api = api
                .map(|value| PaykitApi::parse(&value))
                .transpose()?
                .unwrap_or_default();
            let setup_status_timeout = setup_status_timeout
                .map(|value| parse_setup_status_timeout(&value))
                .transpose()?
                .unwrap_or(DEFAULT_SETUP_STATUS_TIMEOUT);
            Ok(Some(
                PaykitClient::new(&url, &seed)?
                    .with_api(api)
                    .with_setup_status_timeout(setup_status_timeout),
            ))
        }
        _ => anyhow::bail!(
            "Paykit is partially configured: set both {ENV_PAYKIT_SERVER_URL} and \
             {ENV_PAYKIT_REQUEST_SIGNING_KEY}, or neither"
        ),
    }
}

/// [`ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS`]: whole seconds, 1 to 30.
fn parse_setup_status_timeout(value: &str) -> anyhow::Result<Duration> {
    let seconds = value
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|seconds| (1..=MAX_SETUP_STATUS_TIMEOUT_SECONDS).contains(seconds))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS} must be whole seconds from 1 to \
                 {MAX_SETUP_STATUS_TIMEOUT_SECONDS}"
            )
        })?;
    Ok(Duration::from_secs(seconds))
}

/// Builds the production runtime from the environment, failing closed:
/// `STRIPE_KEY_ENCRYPTION_KEY` enables the surface; `PAYKIT_SERVER_URL` and
/// `PAYKIT_REQUEST_SIGNING_KEY` must be set together or not at all.
pub fn payments_runtime_from_env() -> anyhow::Result<Option<Arc<PaymentsRuntime>>> {
    let Some(encryption_key) = std::env::var(ENV_SELLER_SECRET_KEY).ok() else {
        let partial_paykit = std::env::var(ENV_PAYKIT_SERVER_URL).is_ok()
            || std::env::var(ENV_PAYKIT_REQUEST_SIGNING_KEY).is_ok();
        if partial_paykit {
            anyhow::bail!(
                "payment methods are partially configured: {ENV_PAYKIT_SERVER_URL} is set \
                 without {ENV_SELLER_SECRET_KEY}"
            );
        }
        return Ok(None);
    };
    let secret_cipher = SellerSecretCipher::from_hex(&encryption_key)?;
    let paykit = paykit_client_from_settings(
        std::env::var(ENV_PAYKIT_SERVER_URL).ok(),
        std::env::var(ENV_PAYKIT_REQUEST_SIGNING_KEY).ok(),
        std::env::var(ENV_PAYKIT_SERVER_API).ok(),
        std::env::var(ENV_PAYKIT_SETUP_STATUS_TIMEOUT_SECONDS).ok(),
    )?;
    let ipn_verify_url = std::env::var(ENV_PAYPAL_IPN_VERIFY_URL)
        .unwrap_or_else(|_| "https://ipnpb.paypal.com/cgi-bin/webscr".to_string());
    let paypal_ipn = PaypalIpnVerifier::new(&ipn_verify_url)?;
    Ok(Some(Arc::new(PaymentsRuntime {
        secret_cipher,
        paykit,
        paypal_ipn,
    })))
}

/// The lifecycle poller boundary for tests mirrors the Locks pattern: the
/// worker consumes this trait so tests can drive every status outcome; the
/// production implementation is [`PaykitClient`] alone.
pub trait PaykitStatusSource: Send + Sync + 'static {
    fn status<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = PaykitStatusOutcome> + Send + 'a>>;

    /// The status plus the request's delivery state, when the source knows
    /// it. Sources without delivery facts report none.
    fn status_with_delivery<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = (PaykitStatusOutcome, Option<PaykitDeliveryState>)> + Send + 'a>>
    {
        Box::pin(async move { (self.status(seller_pubky, reference).await, None) })
    }

    /// The Receipt the seller's wallet issued for an upstream Marketplace
    /// invoice. Sources without the route report it unsupported.
    fn seller_receipt<'a>(
        &'a self,
        seller_pubky: &'a str,
        invoice_id: uuid::Uuid,
    ) -> Pin<Box<dyn Future<Output = SellerReceiptOutcome> + Send + 'a>> {
        let _ = (seller_pubky, invoice_id);
        Box::pin(async { SellerReceiptOutcome::Unsupported })
    }

    /// Polls using identity persisted with one invoice. Implementations that
    /// only support the fork keep using the reference route.
    fn status_for<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
        api: PaykitApi,
        invoice_id: uuid::Uuid,
        expected_deadline: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Pin<Box<dyn Future<Output = (PaykitStatusOutcome, Option<PaykitDeliveryState>)> + Send + 'a>>
    {
        let _ = (api, invoice_id, expected_deadline);
        self.status_with_delivery(seller_pubky, reference)
    }
}

impl PaykitStatusSource for PaykitClient {
    fn seller_receipt<'a>(
        &'a self,
        seller_pubky: &'a str,
        invoice_id: uuid::Uuid,
    ) -> Pin<Box<dyn Future<Output = SellerReceiptOutcome> + Send + 'a>> {
        Box::pin(self.marketplace_seller_receipt(seller_pubky, invoice_id))
    }

    fn status<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = PaykitStatusOutcome> + Send + 'a>> {
        Box::pin(self.payment_status(seller_pubky, reference))
    }

    fn status_with_delivery<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = (PaykitStatusOutcome, Option<PaykitDeliveryState>)> + Send + 'a>>
    {
        Box::pin(self.payment_status_with_delivery(seller_pubky, reference))
    }

    fn status_for<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
        api: PaykitApi,
        invoice_id: uuid::Uuid,
        expected_deadline: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Pin<Box<dyn Future<Output = (PaykitStatusOutcome, Option<PaykitDeliveryState>)> + Send + 'a>>
    {
        match api {
            PaykitApi::Fork => self.status_with_delivery(seller_pubky, reference),
            PaykitApi::Upstream => Box::pin(self.marketplace_payment_status(
                seller_pubky,
                invoice_id,
                expected_deadline,
            )),
        }
    }
}

/// Validates the shape of a PayPal merchant email (single `@`, non-empty
/// local part, dotted domain, no whitespace or control characters).
pub fn validate_paypal_email(value: &str) -> Result<(), &'static str> {
    let error = "paypal_merchant_email must be a valid email address";
    if value.len() > 254 || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(error);
    }
    let Some((local, domain)) = value.split_once('@') else {
        return Err(error);
    };
    if local.is_empty() || domain.is_empty() || !domain.contains('.') {
        return Err(error);
    }
    if domain.starts_with('.') || domain.ends_with('.') || domain.contains("..") {
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "3333333333333333333333333333333333333333333333333333333333333333";

    fn amounts(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        value.as_object().expect("object").clone()
    }

    fn names(assets: &[&str]) -> Vec<String> {
        assets.iter().map(|asset| asset.to_string()).collect()
    }

    #[test]
    fn an_echoed_offer_is_a_known_duplicate_free_list_with_one_whole_amount_each() {
        let both = offered_assets_from_wire(
            &names(&["BTC", "USDT"]),
            &amounts(serde_json::json!({ "BTC": 51_637, "USDT": "137000000" })),
        );
        assert_eq!(
            both,
            Some(OfferedAssets {
                btc_sats: Some(51_637),
                usdt_units: Some(137_000_000),
            })
        );
        for (accepted, map) in [
            (names(&[]), serde_json::json!({})),
            (names(&["BTC"]), serde_json::json!({})),
            (names(&["BTC"]), serde_json::json!({ "BTC": 1, "USDT": 2 })),
            (names(&["BTC", "BTC"]), serde_json::json!({ "BTC": 1 })),
            (names(&["DAI"]), serde_json::json!({ "DAI": 1 })),
            (names(&["btc"]), serde_json::json!({ "btc": 1 })),
            (names(&["BTC"]), serde_json::json!({ "BTC": 0 })),
            (names(&["BTC"]), serde_json::json!({ "BTC": -5 })),
            (names(&["BTC"]), serde_json::json!({ "BTC": "5.5" })),
            (names(&["BTC"]), serde_json::json!({ "BTC": "" })),
            (names(&["BTC"]), serde_json::json!({ "BTC": 1.5 })),
            (names(&["BTC"]), serde_json::json!({ "BTC": null })),
            (names(&["BTC"]), serde_json::json!({ "USDT": 1 })),
        ] {
            assert_eq!(
                offered_assets_from_wire(&accepted, &amounts(map.clone())),
                None,
                "{accepted:?} {map}"
            );
        }
    }

    #[test]
    fn a_usdt_observation_is_paid_only_when_included_matched_and_on_time() {
        let observation = |confirmations, amount_matched, paid_on_time| PaykitUsdtObservation {
            tx_hash: "0xab".to_string(),
            observed_units: Some(5),
            confirmations,
            amount_matched,
            paid_on_time,
            finalized: false,
        };
        assert!(observation(1, true, true).paid());
        assert!(!observation(0, true, true).paid());
        assert!(!observation(1, false, true).paid());
        assert!(!observation(1, true, false).paid());
        assert!(observation(1, false, false).included());
        assert!(!observation(0, true, true).included());
        let facts = observation(3, true, true).as_observation();
        assert_eq!(facts.txid.as_deref(), Some("0xab"));
        assert_eq!(facts.asset, Some(AcceptedAsset::Usdt));
        assert_eq!(facts.observed_units, Some(5));
        assert_eq!(facts.observed_sats, None);
    }

    /// The signing seed of `paykit-server/tests/setup_status.rs`
    /// (`SigningKey::from_bytes(&[7; 32])`).
    const UPSTREAM_TEST_SEED: &str =
        "0707070707070707070707070707070707070707070707070707070707070707";
    const UPSTREAM_CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";

    #[test]
    fn upstream_attempt_identity_known_answers_stay_stable() {
        for (order, attempt, expected) in [
            (
                "00000000-0000-0000-0000-000000000000",
                1,
                "24078310-6330-4644-b272-86ca913119df",
            ),
            (
                "00112233-4455-6677-8899-aabbccddeeff",
                42,
                "aced6b3e-d2bb-4dc4-8e63-d5e2ab88b625",
            ),
        ] {
            let reference = upstream_attempt_reference(order.parse().unwrap(), attempt);
            assert_eq!(reference, expected);
            assert_eq!(
                upstream_operation_id(&reference, attempt),
                format!("marketplace-payment:{expected}:{attempt}")
            );
        }
    }

    #[test]
    fn upstream_lifecycle_codes_map_to_existing_worker_outcomes() {
        for code in ["lifecycle_terminal", "invoice_active"] {
            assert_eq!(
                PaykitCommandError::from_status(reqwest::StatusCode::CONFLICT, code.into()),
                PaykitCommandError::InvoiceFinalized
            );
        }
        assert_eq!(
            PaykitCommandError::from_status(reqwest::StatusCode::CONFLICT, "total_mismatch".into(),),
            PaykitCommandError::ActivationTotalMismatch
        );
        assert_eq!(
            PaykitCommandError::from_status(reqwest::StatusCode::NOT_FOUND, "not_found".into()),
            PaykitCommandError::UnknownInvoice
        );
    }

    fn upstream_test_client(api: PaykitApi) -> PaykitClient {
        PaykitClient::new("https://paykit.example", UPSTREAM_TEST_SEED)
            .unwrap()
            .with_api(api)
    }

    /// Signatures produced by upstream's own `signature_preimage` (PR #55
    /// head `a109148`) over `POST /setup/status`: the bare-creator body is
    /// upstream's test body, the BTC body is what this client sends.
    #[test]
    fn the_upstream_client_signs_what_upstream_verifies() {
        let client = upstream_test_client(PaykitApi::Upstream);
        let url = "https://paykit.example/setup/status";
        let (body, signature) = client
            .signed_body(url, &serde_json::json!({ "creator": UPSTREAM_CREATOR }))
            .unwrap();
        assert_eq!(
            body,
            r#"{"creator":"pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy"}"#
        );
        assert_eq!(
            signature,
            "uGwZVTdCxIRugXQo2gui7dAz7Ude3mobvcretytsMx55Iyr3rCzLEm-rwpfJcphCTPOj6VAzD4sNMr2wT60OAw"
        );
        let (body, signature) = client
            .signed_body(
                url,
                &serde_json::json!({ "creator": UPSTREAM_CREATOR, "asset": "BTC" }),
            )
            .unwrap();
        assert_eq!(
            body,
            r#"{"asset":"BTC","creator":"pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy"}"#
        );
        assert_eq!(
            signature,
            "iJiAIXxTD2HUUwDus4BykJGxIrq7tG1wvzQvcxufWJutnh500DNkImHqx5rk-BNt0_gXJ8bRexIJdaS254oECw"
        );
    }

    #[test]
    fn the_api_selector_needs_the_paykit_url_and_key_and_defaults_to_the_fork() {
        let url = Some("https://paykit.example".to_string());
        let seed = Some(UPSTREAM_TEST_SEED.to_string());
        let api = |client: Option<PaykitClient>| client.expect("configured").api;

        assert_eq!(
            api(paykit_client_from_settings(url.clone(), seed.clone(), None, None).unwrap()),
            PaykitApi::Fork
        );
        assert_eq!(
            api(paykit_client_from_settings(
                url.clone(),
                seed.clone(),
                Some("upstream".into()),
                None
            )
            .unwrap()),
            PaykitApi::Upstream
        );
        assert!(paykit_client_from_settings(None, None, None, None)
            .unwrap()
            .is_none());
        assert!(
            paykit_client_from_settings(url.clone(), seed.clone(), Some("rc9".into()), None)
                .is_err()
        );
        assert!(paykit_client_from_settings(None, None, Some("upstream".into()), None).is_err());
        assert!(paykit_client_from_settings(url, None, Some("upstream".into()), None).is_err());
        assert!(paykit_client_from_settings(None, seed, None, None).is_err());
    }

    #[test]
    fn the_setup_status_timeout_defaults_to_eight_seconds_and_takes_whole_seconds() {
        let url = Some("https://paykit.example".to_string());
        let seed = Some(UPSTREAM_TEST_SEED.to_string());
        let timeout = |value: Option<&str>| {
            paykit_client_from_settings(
                url.clone(),
                seed.clone(),
                Some("upstream".into()),
                value.map(str::to_string),
            )
            .map(|client| client.expect("configured").setup_status_timeout)
        };

        assert_eq!(timeout(None).unwrap(), Duration::from_secs(8));
        assert_eq!(timeout(Some(" 12\n")).unwrap(), Duration::from_secs(12));
        assert_eq!(timeout(Some("1")).unwrap(), Duration::from_secs(1));
        assert_eq!(timeout(Some("30")).unwrap(), Duration::from_secs(30));
        for bad in ["", "0", "31", "-1", "2.5", "8s", "eight"] {
            assert!(timeout(Some(bad)).is_err(), "{bad:?}");
        }
        assert!(
            paykit_client_from_settings(None, None, None, Some("8".into())).is_err(),
            "the timeout alone is refused, like the API selector"
        );
    }

    #[test]
    fn the_fork_client_still_signs_the_bare_canonical_body() {
        let fork = upstream_test_client(PaykitApi::Fork);
        let upstream = upstream_test_client(PaykitApi::Upstream);
        let value = serde_json::json!({ "creator": UPSTREAM_CREATOR });
        let url = "https://paykit.example/setup/status";
        let (body, signature) = fork.signed_body(url, &value).unwrap();
        let key = SigningKey::from_bytes(&[7; 32]);
        assert_eq!(
            signature,
            base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                key.sign(body.as_bytes()).to_bytes(),
            )
        );
        assert_ne!(signature, upstream.signed_body(url, &value).unwrap().1);
    }

    #[test]
    fn the_signed_path_is_the_request_path_including_a_base_url_prefix() {
        let client = upstream_test_client(PaykitApi::Upstream);
        let value = serde_json::json!({ "creator": UPSTREAM_CREATOR });
        let plain = client
            .signed_body("https://paykit.example/setup/status", &value)
            .unwrap();
        let prefixed = client
            .signed_body("https://paykit.example/paykit/setup/status", &value)
            .unwrap();
        assert_ne!(plain.1, prefixed.1);
        let (body, signature) = prefixed;
        let signature =
            base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, signature)
                .unwrap();
        let key = SigningKey::from_bytes(&[7; 32]);
        use ed25519_dalek::Verifier;
        key.verifying_key()
            .verify(
                &paykit_signature_preimage("POST", "/paykit/setup/status", body.as_bytes()),
                &ed25519_dalek::Signature::from_slice(&signature).unwrap(),
            )
            .unwrap();
    }

    #[test]
    fn sealed_secrets_round_trip_and_bind_the_seller() {
        let cipher = SellerSecretCipher::from_hex(KEY).unwrap();
        let sealed = cipher.encrypt(&"y".repeat(52), "shippo_test_abc123456789");
        assert!(!sealed
            .windows(b"shippo_test".len())
            .any(|window| window == b"shippo_test"));
        assert_eq!(
            cipher.decrypt(&"y".repeat(52), &sealed).unwrap(),
            "shippo_test_abc123456789"
        );
        cipher
            .decrypt(&"o".repeat(52), &sealed)
            .expect_err("a transplanted ciphertext must not decrypt");
        SellerSecretCipher::from_hex("abcd").expect_err("short key rejected");
    }

    #[test]
    fn delivery_states_normalize_only_live_request_facts() {
        assert_eq!(
            PaykitDeliveryState::from_wire("pending_delivery"),
            Some(PaykitDeliveryState::Pending)
        );
        assert_eq!(
            PaykitDeliveryState::from_wire("delivered"),
            Some(PaykitDeliveryState::Delivered)
        );
        assert_eq!(
            PaykitDeliveryState::from_wire("failed"),
            Some(PaykitDeliveryState::Failed)
        );
        for other in ["cancelled", "contract_error", "pending", ""] {
            assert_eq!(PaykitDeliveryState::from_wire(other), None, "{other}");
        }
        assert_eq!(PaykitDeliveryState::Pending.as_str(), "pending");
    }

    #[test]
    fn attempt_references_are_canonical_crockford_bundle_identifiers() {
        // All-zero bytes encode to 26 zeros — the canonical fixture shape.
        assert_eq!(crockford_bundle_id(&[0; 16]), "0".repeat(26));
        assert_eq!(
            crockford_bundle_id(&[0xff; 16]),
            format!("{}W", "Z".repeat(25))
        );
        let order = uuid::Uuid::parse_str("018f47d2-6a27-7c23-a49d-6b21bb770120").unwrap();
        let reference = attempt_reference(order, 1);
        assert_eq!(reference.len(), 26);
        assert!(reference
            .chars()
            .all(|c| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(c)));
        assert_eq!(reference, attempt_reference(order, 1), "deterministic");
        assert_ne!(reference, attempt_reference(order, 2), "per attempt");
        assert_ne!(
            reference,
            attempt_reference(uuid::Uuid::new_v4(), 1),
            "per order"
        );
    }

    #[test]
    fn bundle_id_encoder_outputs_pass_domain_validation() {
        let ascending: [u8; 16] = std::array::from_fn(|index| index as u8);
        let descending: [u8; 16] = std::array::from_fn(|index| 255 - index as u8);
        let alternating: [u8; 16] =
            std::array::from_fn(|index| if index % 2 == 0 { 0x00 } else { 0xff });
        for bytes in [[0; 16], [0xff; 16], ascending, descending, alternating] {
            let bundle_id = crockford_bundle_id(&bytes);
            let raw = serde_json::json!({
                "version": 1,
                "command_id": "00000000-0000-4000-8000-000000001201",
                "aggregate_id": "order:00000000-0000-4000-8000-00000000aaaa",
                "expected_revision": 2,
                "issued_at": "2026-08-19T22:00:00.000Z",
                "kind": "payment.register_locks",
                "payload": {
                    "payment_id": "00000000-0000-4000-8000-00000000bbbb",
                    "bundle_id": bundle_id,
                },
            });
            marketplace_domain::commands::parse_command(&raw)
                .expect("the service encoder emits a canonical bundle id");
        }
    }

    #[test]
    fn paypal_email_validation_accepts_plain_addresses_only() {
        validate_paypal_email("merchant@example.com").unwrap();
        validate_paypal_email("a.b+c@sub.example.co").unwrap();
        for rejected in [
            "",
            "no-at-sign",
            "@example.com",
            "user@",
            "user@nodot",
            "user@ex..ample.com",
            "user name@example.com",
            "user@.example.com",
        ] {
            validate_paypal_email(rejected).expect_err(rejected);
        }
    }
}
