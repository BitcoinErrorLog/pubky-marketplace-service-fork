//! Seller-declared order service protocol: Phase 1A pure domain core.
//!
//! Implements the public `services.json` schema and validation rules, WHATWG
//! canonical origin normalization for `shop.json` `transactionService`, the
//! 10-minute future-clock skew guard, the monotonic seen-revision anti-rollback
//! state machine, and the stop-rule hold-admission evaluator.
//!
//! Pure domain logic only: zero network I/O, zero database access, and zero
//! runtime side effects. Persistence and homeserver fetches wire into this
//! module in Phase 1B.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Duration, Timelike, Utc};
use serde::de::{self, DeserializeSeed};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use url::{Origin, Url};

use crate::pubky::{encode_pubky, is_valid_pubky, Z_BASE_32_ALPHABET};

/// Decodes a 52-character z-base-32 pubky into its 32 raw bytes without
/// validating the 4 unused trailing padding bits in the final character.
fn decode_z32_pubky_bytes(value: &str) -> Option<[u8; 32]> {
    if !is_valid_pubky(value) {
        return None;
    }
    let alphabet = Z_BASE_32_ALPHABET.as_bytes();
    let mut accumulator: u32 = 0;
    let mut bit_count: u32 = 0;
    let mut out = [0u8; 32];
    let mut out_idx: usize = 0;
    for &byte in value.as_bytes() {
        let digit = alphabet.iter().position(|&c| c == byte)?;
        let digit = u32::try_from(digit).ok()?;
        accumulator = (accumulator << 5) | digit;
        bit_count += 5;
        if bit_count >= 8 {
            bit_count -= 8;
            let slot = out.get_mut(out_idx)?;
            *slot = ((accumulator >> bit_count) & 0xff) as u8;
            out_idx += 1;
            accumulator &= (1_u32 << bit_count) - 1;
        }
    }
    if out_idx != 32 {
        return None;
    }
    Some(out)
}

/// Decodes a canonical 52-character z-base-32 pubky into its 32 raw key bytes.
///
/// 52 z-base-32 characters carry 260 bits for a 256-bit Ed25519 public key, so
/// the 4 low bits of the final character are unused padding and must be zero.
/// Re-encoding the decoded 32 bytes and requiring exact equality with `value`
/// rejects every non-canonical spelling (such as changing a trailing `y` to `b`).
fn decode_canonical_pubky(value: &str) -> Option<[u8; 32]> {
    let bytes = decode_z32_pubky_bytes(value)?;
    if encode_pubky(&bytes) != value {
        return None;
    }
    Some(bytes)
}

/// Seller-owned homeserver path for the service declaration record.
pub const SERVICES_RECORD_PATH: &str = "/pub/pubky.app/marketplace/v1/services.json";

/// Maximum serialized byte size of `services.json` (64 KiB).
pub const MAX_SERVICES_RECORD_BYTES: usize = 64 * 1024;

/// Current `services.json` schema version.
pub const SERVICES_SCHEMA_VERSION: u32 = 1;

/// Expected `recordType` member of `services.json`.
pub const SERVICES_RECORD_TYPE: &str = "services";

/// Minimum valid `revision` (positive UNIX timestamp in milliseconds).
pub const MIN_REVISION: u64 = 1;

/// Maximum valid `revision` and `generation` (`2^53 - 1`, IEEE 754 safe integer).
pub const MAX_REVISION: u64 = (1_u64 << 53) - 1;

/// Maximum allowed forward clock skew for `services.json` `revision` (10 minutes in ms).
///
/// Revisions strictly further ahead than `now + 10 minutes` are treated as
/// unreadable and are NOT persisted into the monotonic high-water mark so a
/// single bad write cannot lock the seller out.
pub const MAX_FUTURE_CLOCK_SKEW_MS: i64 = 10 * 60 * 1000;

/// Freshness bound `F` (in seconds) for cached source declaration reads before
/// admitting a new inventory hold.
pub const DECLARATION_CACHE_TTL_SECONDS: i64 = 60;

/// Maximum number of entries allowed in `order.previous`.
pub const MAX_PREVIOUS_ENDPOINTS: usize = 16;

/// Maximum number of `signingKeys` allowed on one endpoint entry.
pub const MAX_SIGNING_KEYS_PER_ENDPOINT: usize = 8;

/// Maximum character length allowed on a `shop.json` `transactionService` URL.
pub const MAX_TRANSACTION_SERVICE_URL_CHARS: usize = 300;

/// Why a service origin or `transactionService` URL was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum OriginError {
    Empty,
    TooLong { length: usize, max: usize },
    InvalidUrl,
    UnsupportedScheme,
    HttpsRequired,
    CredentialsNotAllowed,
    QueryNotAllowed,
    FragmentNotAllowed,
    MissingHost,
    InvalidPort,
    OpaqueOrigin,
    InvalidShopRecord,
    DuplicateJsonKey,
    NonStringTransactionService,
}

impl fmt::Display for OriginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("origin URL must not be empty"),
            Self::TooLong { length, max } => {
                write!(f, "origin URL length {length} exceeds maximum {max}")
            }
            Self::InvalidUrl => f.write_str("invalid URL"),
            Self::UnsupportedScheme => f.write_str("origin URL must use http or https"),
            Self::HttpsRequired => f.write_str("transactionService must use https"),
            Self::CredentialsNotAllowed => f.write_str("origin URL must not contain credentials"),
            Self::QueryNotAllowed => f.write_str("origin URL must not contain a query string"),
            Self::FragmentNotAllowed => f.write_str("origin URL must not contain a fragment"),
            Self::MissingHost => f.write_str("origin URL must include a host"),
            Self::InvalidPort => f.write_str("origin URL port must be non-zero"),
            Self::OpaqueOrigin => f.write_str("origin URL resolved to an opaque origin"),
            Self::InvalidShopRecord => f.write_str("shop record must be a JSON object"),
            Self::DuplicateJsonKey => {
                f.write_str("shop record contains duplicate JSON object keys")
            }
            Self::NonStringTransactionService => {
                f.write_str("shop.transactionService must be a string when present")
            }
        }
    }
}

impl std::error::Error for OriginError {}

/// A WHATWG-serialized ASCII origin (`scheme://host[:port]`, default ports stripped).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalOrigin(String);

impl CanonicalOrigin {
    /// Parses and normalizes an `http` or `https` URL to its WHATWG ASCII origin.
    ///
    /// Appropriate for `PUBLIC_SERVICE_ORIGIN` (which may use `http://localhost`
    /// in local deployments or tests). Rejects credentials, query strings,
    /// fragments, control characters, port 0, and inputs whose raw form or
    /// canonical ASCII origin exceeds 300 characters.
    pub fn parse(raw: &str) -> Result<Self, OriginError> {
        parse_origin_inner(raw, false)
    }

    /// Parses and normalizes an `https`-only URL to its WHATWG ASCII origin.
    ///
    /// Mirrors `shop.json`'s `transactionService` constraint: plain `https` URL
    /// whose raw input and canonical ASCII origin are each at most 300
    /// characters, with no credentials, query, or fragment.
    pub fn parse_https(raw: &str) -> Result<Self, OriginError> {
        parse_origin_inner(raw, true)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for CanonicalOrigin {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CanonicalOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for CanonicalOrigin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for CanonicalOrigin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

fn parse_origin_inner(raw: &str, require_https: bool) -> Result<CanonicalOrigin, OriginError> {
    let char_count = raw.chars().count();
    if char_count > MAX_TRANSACTION_SERVICE_URL_CHARS {
        return Err(OriginError::TooLong {
            length: char_count,
            max: MAX_TRANSACTION_SERVICE_URL_CHARS,
        });
    }
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(OriginError::InvalidUrl);
    }
    // WHATWG trims leading/trailing ASCII C0 + U+0020 (never Unicode White_Space).
    // C0 controls are already rejected above, so trim only ASCII space U+0020.
    let trimmed = raw.trim_matches(' ');
    if trimmed.is_empty() {
        return Err(OriginError::Empty);
    }
    let parsed = Url::parse(trimmed).map_err(|_| OriginError::InvalidUrl)?;
    match parsed.scheme() {
        "https" => {}
        "http" if !require_https => {}
        "http" => return Err(OriginError::HttpsRequired),
        _ => return Err(OriginError::UnsupportedScheme),
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || authority_contains_at_sign(trimmed)
    {
        return Err(OriginError::CredentialsNotAllowed);
    }
    if !has_strict_scheme_authority_prefix(trimmed) {
        return Err(OriginError::InvalidUrl);
    }
    if parsed.query().is_some() {
        return Err(OriginError::QueryNotAllowed);
    }
    if parsed.fragment().is_some() {
        return Err(OriginError::FragmentNotAllowed);
    }
    if parsed.host_str().is_none() {
        return Err(OriginError::MissingHost);
    }
    if parsed.port() == Some(0) {
        return Err(OriginError::InvalidPort);
    }
    let origin = parsed.origin();
    match origin {
        Origin::Tuple(_, _, _) => {
            let serialized = origin.ascii_serialization();
            let canonical_len = serialized.chars().count();
            if canonical_len > MAX_TRANSACTION_SERVICE_URL_CHARS {
                return Err(OriginError::TooLong {
                    length: canonical_len,
                    max: MAX_TRANSACTION_SERVICE_URL_CHARS,
                });
            }
            Ok(CanonicalOrigin(serialized))
        }
        Origin::Opaque(_) => Err(OriginError::OpaqueOrigin),
    }
}

fn authority_contains_at_sign(trimmed_url: &str) -> bool {
    let Some((_, after_colon)) = trimmed_url.split_once(':') else {
        return false;
    };
    let after_slashes = after_colon.trim_start_matches(['/', '\\']);
    let authority_end = after_slashes
        .find(['/', '\\', '?', '#'])
        .unwrap_or(after_slashes.len());
    after_slashes[..authority_end].contains('@')
}

fn has_strict_scheme_authority_prefix(trimmed_url: &str) -> bool {
    let Some((_, after_colon)) = trimmed_url.split_once(':') else {
        return false;
    };
    let Some(after_slashes) = after_colon.strip_prefix("//") else {
        return false;
    };
    !after_slashes.is_empty() && !after_slashes.starts_with(['/', '\\'])
}

/// Extracted `transactionService` state from a seller's `shop.json` record.
#[must_use = "shop.json transactionService state must be inspected to enforce SOL9"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShopTransactionService {
    /// `shop.json` is an object with no `transactionService` member.
    Absent,
    /// Valid `https` `transactionService`, normalized to its WHATWG origin.
    Declared(CanonicalOrigin),
    /// `shop.json` is not an object, has duplicate JSON keys, or
    /// `transactionService` is present but malformed (including `null` or
    /// non-`https`). Callers fail closed.
    Malformed(OriginError),
}

/// Reads and normalizes `transactionService` from a parsed `shop.json` record.
pub fn parse_shop_transaction_service(shop_record: &Value) -> ShopTransactionService {
    let Some(object) = shop_record.as_object() else {
        return ShopTransactionService::Malformed(OriginError::InvalidShopRecord);
    };
    let Some(field) = object.get("transactionService") else {
        return ShopTransactionService::Absent;
    };
    let Some(raw) = field.as_str() else {
        return ShopTransactionService::Malformed(OriginError::NonStringTransactionService);
    };
    match CanonicalOrigin::parse_https(raw) {
        Ok(origin) => ShopTransactionService::Declared(origin),
        Err(err) => ShopTransactionService::Malformed(err),
    }
}

/// Parses raw `shop.json` bytes with duplicate-key rejection and extracts
/// `transactionService`.
pub fn parse_shop_transaction_service_bytes(raw_bytes: &[u8]) -> ShopTransactionService {
    let value = match parse_json_no_duplicate_keys(raw_bytes) {
        Ok(value) => value,
        Err(StrictJsonError::DuplicateKey) => {
            return ShopTransactionService::Malformed(OriginError::DuplicateJsonKey);
        }
        Err(StrictJsonError::MalformedJson) => {
            return ShopTransactionService::Malformed(OriginError::InvalidShopRecord);
        }
    };
    parse_shop_transaction_service(&value)
}

/// Error decoding a 64-character lowercase hexadecimal BLAKE3-256 digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DigestHexError;

impl fmt::Display for DigestHexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("expected a 64-character lowercase hexadecimal BLAKE3-256 digest")
    }
}

impl std::error::Error for DigestHexError {}

/// BLAKE3-256 digest of the raw `services.json` bytes (`declDigest`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeclarationDigest([u8; 32]);

impl DeclarationDigest {
    /// Computes the BLAKE3-256 digest of raw declaration bytes.
    #[must_use]
    pub fn of_bytes(raw: &[u8]) -> Self {
        Self(*blake3::hash(raw).as_bytes())
    }

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn from_hex(hex: &str) -> Result<Self, DigestHexError> {
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return Err(DigestHexError);
        }
        let mut out = [0u8; 32];
        for (i, slot) in out.iter_mut().enumerate() {
            let hi = decode_lower_hex_nibble(bytes[2 * i]).ok_or(DigestHexError)?;
            let lo = decode_lower_hex_nibble(bytes[2 * i + 1]).ok_or(DigestHexError)?;
            *slot = (hi << 4) | lo;
        }
        Ok(Self(out))
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    #[must_use]
    pub fn to_hex(self) -> String {
        blake3::Hash::from(self.0).to_hex().to_string()
    }
}

fn decode_lower_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

impl fmt::Debug for DeclarationDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeclarationDigest({})", self.to_hex())
    }
}

impl fmt::Display for DeclarationDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for DeclarationDigest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for DeclarationDigest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let hex = String::deserialize(deserializer)?;
        Self::from_hex(&hex).map_err(serde::de::Error::custom)
    }
}

/// One signing key entry listed under an endpoint's `signingKeys` (Phase 2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeclaredSigningKey {
    pub pubky: String,
    pub valid_from: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compromised_from: Option<DateTime<Utc>>,
}

/// An endpoint entry under `order.current` or `order.previous`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeclaredEndpoint {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepts_from: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepts_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signing_keys: Option<Vec<DeclaredSigningKey>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attestor: Option<String>,
}

/// The `order` section of a seller's `services.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderServiceConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<DeclaredEndpoint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<DeclaredEndpoint>,
}

/// Parsed and validated `services.json` declaration.
///
/// Construct via [`parse_services_record`] so structural, duplicate-key,
/// and cross-endpoint invariants cannot be bypassed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceDeclaration {
    pub schema_version: u32,
    pub record_type: String,
    pub owner_pubky: String,
    pub revision: u64,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub order: OrderServiceConfig,
}

/// A structurally valid `services.json` paired with the BLAKE3-256 digest of
/// its exact raw bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDeclaration {
    pub declaration: ServiceDeclaration,
    pub digest: DeclarationDigest,
}

/// Why raw `services.json` bytes failed structural or cross-field validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum ParseDeclarationError {
    InvalidExpectedOwnerPubky,
    PayloadTooLarge { size: usize, max: usize },
    MalformedJson,
    DuplicateJsonKey,
    NotAnObject,
    MissingField(Cow<'static, str>),
    InvalidFieldType(Cow<'static, str>),
    UnsupportedSchemaVersion(u64),
    UnsupportedRecordType(String),
    InvalidPubky { field: Cow<'static, str> },
    OwnerPubkyMismatch,
    RevisionOutOfRange,
    InvalidTimestamp { field: Cow<'static, str> },
    TooManyPreviousEndpoints { count: usize, max: usize },
    CurrentEndpointHasAcceptsUntil,
    PreviousAcceptsUntilNotAfterFrom,
    PreviousEndpointsOverlapOrOutOfOrder,
    CurrentAcceptsFromBeforePreviousUntil,
    GenerationOutOfRange,
    IncompleteGenerations,
    NonIncreasingGeneration,
    InvalidSigningKeysCount { count: usize, max: usize },
    DuplicateSigningKeyInEndpoint { signing_key: String },
    SigningKeyValidUntilNotAfterFrom,
    SigningKeyCompromisedBeforeValidFrom,
    SigningKeySharedAcrossProviders { signing_key: String },
}

impl fmt::Display for ParseDeclarationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidExpectedOwnerPubky => f.write_str(
                "expected seller pubky must be a canonical 52-character z-base-32 pubky",
            ),
            Self::PayloadTooLarge { size, max } => {
                write!(
                    f,
                    "services.json size {size} bytes exceeds maximum {max} bytes"
                )
            }
            Self::MalformedJson => f.write_str("services.json is not valid JSON"),
            Self::DuplicateJsonKey => {
                f.write_str("services.json contains duplicate JSON object keys")
            }
            Self::NotAnObject => f.write_str("services.json top-level value must be a JSON object"),
            Self::MissingField(field) => write!(f, "missing required field `{field}`"),
            Self::InvalidFieldType(field) => write!(f, "invalid type for field `{field}`"),
            Self::UnsupportedSchemaVersion(version) => {
                write!(f, "unsupported schemaVersion {version}")
            }
            Self::UnsupportedRecordType(record_type) => {
                write!(f, "unsupported recordType `{record_type}`")
            }
            Self::InvalidPubky { field } => {
                write!(
                    f,
                    "`{field}` must be a canonical 52-character z-base-32 pubky"
                )
            }
            Self::OwnerPubkyMismatch => {
                f.write_str("`ownerPubky` does not match the path owner pubky")
            }
            Self::RevisionOutOfRange => {
                write!(
                    f,
                    "`revision` must be an integer in {MIN_REVISION}..={MAX_REVISION}"
                )
            }
            Self::InvalidTimestamp { field } => {
                write!(
                    f,
                    "`{field}` must be an ISO-8601 timestamp with timezone offset"
                )
            }
            Self::TooManyPreviousEndpoints { count, max } => {
                write!(f, "`order.previous` has {count} entries; maximum is {max}")
            }
            Self::CurrentEndpointHasAcceptsUntil => {
                f.write_str("`order.current` must not include `acceptsUntil`")
            }
            Self::PreviousAcceptsUntilNotAfterFrom => {
                f.write_str("`order.previous[].acceptsUntil` must be strictly after `acceptsFrom`")
            }
            Self::PreviousEndpointsOverlapOrOutOfOrder => {
                f.write_str("`order.previous` entries overlap or are out of chronological order")
            }
            Self::CurrentAcceptsFromBeforePreviousUntil => f.write_str(
                "`order.current.acceptsFrom` precedes the last `order.previous[].acceptsUntil`",
            ),
            Self::GenerationOutOfRange => {
                write!(f, "`generation` must be an integer in 1..={MAX_REVISION}")
            }
            Self::IncompleteGenerations => {
                f.write_str("when any endpoint carries `generation`, every endpoint must carry it")
            }
            Self::NonIncreasingGeneration => {
                f.write_str("endpoint `generation` values must strictly increase")
            }
            Self::InvalidSigningKeysCount { count, max } => {
                write!(
                    f,
                    "`signingKeys` must contain 1..={max} entries (got {count})"
                )
            }
            Self::DuplicateSigningKeyInEndpoint { signing_key } => {
                write!(
                    f,
                    "duplicate signing key `{signing_key}` within one endpoint"
                )
            }
            Self::SigningKeyValidUntilNotAfterFrom => {
                f.write_str("`signingKeys[].validUntil` must be strictly after `validFrom`")
            }
            Self::SigningKeyCompromisedBeforeValidFrom => {
                f.write_str("`signingKeys[].compromisedFrom` must not precede `validFrom`")
            }
            Self::SigningKeySharedAcrossProviders { signing_key } => {
                write!(
                    f,
                    "signing key `{signing_key}` appears under multiple providers"
                )
            }
        }
    }
}

impl std::error::Error for ParseDeclarationError {}

enum StrictJsonError {
    MalformedJson,
    DuplicateKey,
}

struct NoDuplicateKeysSeed<'a> {
    duplicate_key_found: &'a mut bool,
}

impl<'de> DeserializeSeed<'de> for NoDuplicateKeysSeed<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> de::Visitor<'de> for NoDuplicateKeysSeed<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any valid JSON value without duplicate object keys")
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| de::Error::custom("non-finite JSON number"))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(Value::String(v))
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut elements = Vec::new();
        while let Some(elem) = seq.next_element_seed(NoDuplicateKeysSeed {
            duplicate_key_found: self.duplicate_key_found,
        })? {
            elements.push(elem);
        }
        Ok(Value::Array(elements))
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if object.contains_key(&key) {
                *self.duplicate_key_found = true;
                return Err(de::Error::custom("duplicate JSON object key"));
            }
            let value = map.next_value_seed(NoDuplicateKeysSeed {
                duplicate_key_found: self.duplicate_key_found,
            })?;
            object.insert(key, value);
        }
        Ok(Value::Object(object))
    }
}

fn parse_json_no_duplicate_keys(raw_bytes: &[u8]) -> Result<Value, StrictJsonError> {
    let mut deserializer = serde_json::Deserializer::from_slice(raw_bytes);
    let mut duplicate_key_found = false;
    let value = match (NoDuplicateKeysSeed {
        duplicate_key_found: &mut duplicate_key_found,
    })
    .deserialize(&mut deserializer)
    {
        Ok(value) => value,
        Err(_) if duplicate_key_found => return Err(StrictJsonError::DuplicateKey),
        Err(_) => return Err(StrictJsonError::MalformedJson),
    };
    deserializer
        .end()
        .map_err(|_| StrictJsonError::MalformedJson)?;
    Ok(value)
}

/// Parses and validates raw `services.json` bytes for `expected_owner_pubky`.
///
/// Enforces the 64 KiB byte bound, duplicate-key rejection, required schema
/// fields, exact integer bounds, `ownerPubky` path-owner equality, ISO-8601
/// timestamps with timezone offsets, and cross-endpoint Phase 2 invariants
/// whenever optional Phase 2 fields are present. Unknown members are ignored.
pub fn parse_services_record(
    raw_bytes: &[u8],
    expected_owner_pubky: &str,
) -> Result<VerifiedDeclaration, ParseDeclarationError> {
    let Some(expected_owner_bytes) = decode_canonical_pubky(expected_owner_pubky) else {
        return Err(ParseDeclarationError::InvalidExpectedOwnerPubky);
    };
    if raw_bytes.len() > MAX_SERVICES_RECORD_BYTES {
        return Err(ParseDeclarationError::PayloadTooLarge {
            size: raw_bytes.len(),
            max: MAX_SERVICES_RECORD_BYTES,
        });
    }

    let digest = DeclarationDigest::of_bytes(raw_bytes);
    let root = parse_json_no_duplicate_keys(raw_bytes).map_err(|err| match err {
        StrictJsonError::DuplicateKey => ParseDeclarationError::DuplicateJsonKey,
        StrictJsonError::MalformedJson => ParseDeclarationError::MalformedJson,
    })?;
    let obj = root.as_object().ok_or(ParseDeclarationError::NotAnObject)?;

    let schema_version_raw = required_strict_u64(obj, "schemaVersion")?;
    if schema_version_raw != u64::from(SERVICES_SCHEMA_VERSION) {
        return Err(ParseDeclarationError::UnsupportedSchemaVersion(
            schema_version_raw,
        ));
    }

    let record_type = required_str(obj, "recordType")?;
    if record_type != SERVICES_RECORD_TYPE {
        return Err(ParseDeclarationError::UnsupportedRecordType(
            record_type.to_string(),
        ));
    }

    let owner_pubky = required_str(obj, "ownerPubky")?;
    let Some(owner_bytes) = decode_canonical_pubky(owner_pubky) else {
        return Err(ParseDeclarationError::InvalidPubky {
            field: Cow::Borrowed("ownerPubky"),
        });
    };
    if owner_bytes != expected_owner_bytes || owner_pubky != expected_owner_pubky {
        return Err(ParseDeclarationError::OwnerPubkyMismatch);
    }

    let revision = required_strict_u64(obj, "revision")?;
    if !(MIN_REVISION..=MAX_REVISION).contains(&revision) {
        return Err(ParseDeclarationError::RevisionOutOfRange);
    }

    let updated_at_raw = required_str(obj, "updatedAt")?;
    let updated_at = parse_iso8601_with_offset(updated_at_raw).ok_or(
        ParseDeclarationError::InvalidTimestamp {
            field: Cow::Borrowed("updatedAt"),
        },
    )?;

    let order = parse_order_config(obj)?;
    validate_order_invariants(&order)?;

    Ok(VerifiedDeclaration {
        declaration: ServiceDeclaration {
            schema_version: SERVICES_SCHEMA_VERSION,
            record_type: SERVICES_RECORD_TYPE.to_string(),
            owner_pubky: owner_pubky.to_string(),
            revision,
            updated_at,
            order,
        },
        digest,
    })
}

fn required_str<'a>(
    obj: &'a serde_json::Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, ParseDeclarationError> {
    let value = obj
        .get(field)
        .ok_or(ParseDeclarationError::MissingField(Cow::Borrowed(field)))?;
    value
        .as_str()
        .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
            field,
        )))
}

fn required_strict_u64(
    obj: &serde_json::Map<String, Value>,
    field: &'static str,
) -> Result<u64, ParseDeclarationError> {
    let value = obj
        .get(field)
        .ok_or(ParseDeclarationError::MissingField(Cow::Borrowed(field)))?;
    strict_u64(value, field)
}

fn strict_u64(value: &Value, field: &'static str) -> Result<u64, ParseDeclarationError> {
    let Some(number) = value.as_number() else {
        return Err(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
            field,
        )));
    };
    if let Some(unsigned) = number.as_u64() {
        return Ok(unsigned);
    }
    if number.as_i64().is_some() {
        // Negative JSON integer.
        return match field {
            "revision" => Err(ParseDeclarationError::RevisionOutOfRange),
            "generation" => Err(ParseDeclarationError::GenerationOutOfRange),
            _ => Err(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                field,
            ))),
        };
    }
    Err(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
        field,
    )))
}

/// Parses an ISO-8601 / RFC 3339 timestamp with explicit timezone offset (`Z` or `±HH:MM`).
///
/// Matches `pubky-market-specs::parse_rfc3339_millis`, JS `Date.parse`, and
/// PostgreSQL `TIMESTAMPTZ`: rejects leap seconds (`:60`), fractional sections
/// outside `1..=9` digits, lowercase `t`/`z`, and missing offset colons.
#[must_use]
pub fn parse_iso8601_with_offset(raw: &str) -> Option<DateTime<Utc>> {
    let bytes = raw.as_bytes();
    if !raw.is_ascii() || bytes.len() < 20 {
        return None;
    }
    // Require uppercase `T` separator and `YYYY-MM-DDTHH:MM:SS` prefix.
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let parse_two_digits = |slice: &[u8]| -> Option<u8> {
        if slice.len() == 2 && slice[0].is_ascii_digit() && slice[1].is_ascii_digit() {
            Some((slice[0] - b'0') * 10 + (slice[1] - b'0'))
        } else {
            None
        }
    };
    if !bytes[0..4].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let month = parse_two_digits(&bytes[5..7])?;
    let day = parse_two_digits(&bytes[8..10])?;
    let hour = parse_two_digits(&bytes[11..13])?;
    let minute = parse_two_digits(&bytes[14..16])?;
    let second = parse_two_digits(&bytes[17..19])?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }

    // Optional fractional seconds: `.` followed by 1..=9 ASCII digits.
    let mut cursor = 19;
    if bytes.get(cursor) == Some(&b'.') {
        let frac_start = cursor + 1;
        let mut frac_end = frac_start;
        while bytes.get(frac_end).is_some_and(u8::is_ascii_digit) {
            frac_end += 1;
        }
        let frac_len = frac_end - frac_start;
        if !(1..=9).contains(&frac_len) {
            return None;
        }
        cursor = frac_end;
    }

    // Required timezone offset: uppercase `Z` or `±HH:MM` (00..=23, 00..=59).
    match bytes.get(cursor) {
        Some(b'Z') if cursor + 1 == bytes.len() => {}
        Some(b'+' | b'-') if cursor + 6 == bytes.len() && bytes[cursor + 3] == b':' => {
            let offset_hour = parse_two_digits(&bytes[cursor + 1..cursor + 3])?;
            let offset_minute = parse_two_digits(&bytes[cursor + 4..cursor + 6])?;
            if offset_hour > 23 || offset_minute > 59 {
                return None;
            }
        }
        _ => return None,
    }

    let dt = DateTime::parse_from_rfc3339(raw).ok()?.with_timezone(&Utc);
    if dt.nanosecond() >= 1_000_000_000 {
        return None;
    }
    Some(dt)
}

fn parse_order_config(
    root: &serde_json::Map<String, Value>,
) -> Result<OrderServiceConfig, ParseDeclarationError> {
    let Some(order_val) = root.get("order") else {
        return Ok(OrderServiceConfig::default());
    };
    let order_obj = order_val
        .as_object()
        .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
            "order",
        )))?;

    let current = match order_obj.get("current") {
        None => None,
        Some(value) => Some(parse_endpoint(value, false)?),
    };

    let previous = match order_obj.get("previous") {
        None => Vec::new(),
        Some(value) => {
            let arr = value
                .as_array()
                .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                    "order.previous",
                )))?;
            if arr.len() > MAX_PREVIOUS_ENDPOINTS {
                return Err(ParseDeclarationError::TooManyPreviousEndpoints {
                    count: arr.len(),
                    max: MAX_PREVIOUS_ENDPOINTS,
                });
            }
            let mut entries = Vec::with_capacity(arr.len());
            for item in arr {
                entries.push(parse_endpoint(item, true)?);
            }
            entries
        }
    };

    Ok(OrderServiceConfig { current, previous })
}

fn parse_endpoint(
    value: &Value,
    is_previous: bool,
) -> Result<DeclaredEndpoint, ParseDeclarationError> {
    let field_name = if is_previous {
        "order.previous[]"
    } else {
        "order.current"
    };
    let obj = value
        .as_object()
        .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
            field_name,
        )))?;

    let provider = required_str(obj, "provider")?;
    if decode_canonical_pubky(provider).is_none() {
        return Err(ParseDeclarationError::InvalidPubky {
            field: Cow::Borrowed("provider"),
        });
    }

    let accepts_from = match obj.get("acceptsFrom") {
        None if is_previous => {
            return Err(ParseDeclarationError::MissingField(Cow::Borrowed(
                "acceptsFrom",
            )));
        }
        None => None,
        Some(raw_val) => {
            let s = raw_val
                .as_str()
                .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                    "acceptsFrom",
                )))?;
            let ts =
                parse_iso8601_with_offset(s).ok_or(ParseDeclarationError::InvalidTimestamp {
                    field: Cow::Borrowed("acceptsFrom"),
                })?;
            Some(ts)
        }
    };

    let accepts_until = match obj.get("acceptsUntil") {
        None if is_previous => {
            return Err(ParseDeclarationError::MissingField(Cow::Borrowed(
                "acceptsUntil",
            )));
        }
        None => None,
        Some(_) if !is_previous => {
            return Err(ParseDeclarationError::CurrentEndpointHasAcceptsUntil);
        }
        Some(raw_val) => {
            let s = raw_val
                .as_str()
                .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                    "acceptsUntil",
                )))?;
            let ts =
                parse_iso8601_with_offset(s).ok_or(ParseDeclarationError::InvalidTimestamp {
                    field: Cow::Borrowed("acceptsUntil"),
                })?;
            Some(ts)
        }
    };

    if is_previous {
        if let (Some(from), Some(until)) = (accepts_from, accepts_until) {
            if until <= from {
                return Err(ParseDeclarationError::PreviousAcceptsUntilNotAfterFrom);
            }
        }
    }

    let generation = match obj.get("generation") {
        None => None,
        Some(val) => {
            let g = strict_u64(val, "generation")?;
            if !(1..=MAX_REVISION).contains(&g) {
                return Err(ParseDeclarationError::GenerationOutOfRange);
            }
            Some(g)
        }
    };

    let signing_keys = match obj.get("signingKeys") {
        None => None,
        Some(val) => Some(parse_signing_keys(val)?),
    };

    let attestor = match obj.get("attestor") {
        None => None,
        Some(val) => {
            let s = val
                .as_str()
                .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                    "attestor",
                )))?;
            if decode_canonical_pubky(s).is_none() {
                return Err(ParseDeclarationError::InvalidPubky {
                    field: Cow::Borrowed("attestor"),
                });
            }
            Some(s.to_string())
        }
    };

    Ok(DeclaredEndpoint {
        provider: provider.to_string(),
        accepts_from,
        accepts_until,
        generation,
        signing_keys,
        attestor,
    })
}

fn parse_signing_keys(value: &Value) -> Result<Vec<DeclaredSigningKey>, ParseDeclarationError> {
    let arr = value
        .as_array()
        .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
            "signingKeys",
        )))?;
    if arr.is_empty() || arr.len() > MAX_SIGNING_KEYS_PER_ENDPOINT {
        return Err(ParseDeclarationError::InvalidSigningKeysCount {
            count: arr.len(),
            max: MAX_SIGNING_KEYS_PER_ENDPOINT,
        });
    }

    let mut seen_in_endpoint: BTreeSet<[u8; 32]> = BTreeSet::new();
    let mut keys = Vec::with_capacity(arr.len());
    for entry in arr {
        let obj = entry
            .as_object()
            .ok_or(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                "signingKeys[]",
            )))?;
        let pubky = required_str(obj, "pubky")?;
        let Some(key_bytes) = decode_canonical_pubky(pubky) else {
            return Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("signingKeys[].pubky"),
            });
        };
        if !seen_in_endpoint.insert(key_bytes) {
            return Err(ParseDeclarationError::DuplicateSigningKeyInEndpoint {
                signing_key: pubky.to_string(),
            });
        }

        let valid_from_raw = required_str(obj, "validFrom")?;
        let valid_from = parse_iso8601_with_offset(valid_from_raw).ok_or(
            ParseDeclarationError::InvalidTimestamp {
                field: Cow::Borrowed("signingKeys[].validFrom"),
            },
        )?;

        let valid_until =
            match obj.get("validUntil") {
                None => None,
                Some(val) => {
                    let s = val.as_str().ok_or(ParseDeclarationError::InvalidFieldType(
                        Cow::Borrowed("signingKeys[].validUntil"),
                    ))?;
                    let ts = parse_iso8601_with_offset(s).ok_or(
                        ParseDeclarationError::InvalidTimestamp {
                            field: Cow::Borrowed("signingKeys[].validUntil"),
                        },
                    )?;
                    if ts <= valid_from {
                        return Err(ParseDeclarationError::SigningKeyValidUntilNotAfterFrom);
                    }
                    Some(ts)
                }
            };

        let compromised_from =
            match obj.get("compromisedFrom") {
                None => None,
                Some(val) => {
                    let s = val.as_str().ok_or(ParseDeclarationError::InvalidFieldType(
                        Cow::Borrowed("signingKeys[].compromisedFrom"),
                    ))?;
                    let ts = parse_iso8601_with_offset(s).ok_or(
                        ParseDeclarationError::InvalidTimestamp {
                            field: Cow::Borrowed("signingKeys[].compromisedFrom"),
                        },
                    )?;
                    if ts < valid_from {
                        return Err(ParseDeclarationError::SigningKeyCompromisedBeforeValidFrom);
                    }
                    Some(ts)
                }
            };

        keys.push(DeclaredSigningKey {
            pubky: pubky.to_string(),
            valid_from,
            valid_until,
            compromised_from,
        });
    }
    Ok(keys)
}

fn validate_order_invariants(order: &OrderServiceConfig) -> Result<(), ParseDeclarationError> {
    // 1. `previous` entries must be oldest-first and non-overlapping.
    for pair in order.previous.windows(2) {
        let Some(earlier_until) = pair[0].accepts_until else {
            return Err(ParseDeclarationError::MissingField(Cow::Borrowed(
                "acceptsUntil",
            )));
        };
        let Some(later_from) = pair[1].accepts_from else {
            return Err(ParseDeclarationError::MissingField(Cow::Borrowed(
                "acceptsFrom",
            )));
        };
        if later_from < earlier_until {
            return Err(ParseDeclarationError::PreviousEndpointsOverlapOrOutOfOrder);
        }
    }

    // 2. `current.acceptsFrom` must not precede the last `previous[].acceptsUntil`.
    if let (Some(last_prev), Some(current)) = (order.previous.last(), order.current.as_ref()) {
        if let (Some(last_until), Some(current_from)) =
            (last_prev.accepts_until, current.accepts_from)
        {
            if current_from < last_until {
                return Err(ParseDeclarationError::CurrentAcceptsFromBeforePreviousUntil);
            }
        }
    }

    // 3. Generations (when used) must be present on all endpoints and strictly increase.
    let endpoints: Vec<&DeclaredEndpoint> =
        order.previous.iter().chain(order.current.iter()).collect();
    let any_generation = endpoints.iter().any(|ep| ep.generation.is_some());
    if any_generation {
        let mut last_gen: Option<u64> = None;
        for ep in &endpoints {
            let Some(gen) = ep.generation else {
                return Err(ParseDeclarationError::IncompleteGenerations);
            };
            if let Some(prev) = last_gen {
                if gen <= prev {
                    return Err(ParseDeclarationError::NonIncreasingGeneration);
                }
            }
            last_gen = Some(gen);
        }
    }

    // 4. One signing key may belong to only one provider across all entries.
    // Keyed on decoded 32-byte keys so aliases cannot bypass cross-provider
    // uniqueness even independently of canonical z32 validation.
    let mut key_owner: BTreeMap<[u8; 32], [u8; 32]> = BTreeMap::new();
    for ep in &endpoints {
        let Some(provider_bytes) = decode_z32_pubky_bytes(&ep.provider) else {
            return Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("provider"),
            });
        };
        if let Some(keys) = ep.signing_keys.as_ref() {
            for key in keys {
                let Some(key_bytes) = decode_z32_pubky_bytes(&key.pubky) else {
                    return Err(ParseDeclarationError::InvalidPubky {
                        field: Cow::Borrowed("signingKeys[].pubky"),
                    });
                };
                if let Some(&existing_provider) = key_owner.get(&key_bytes) {
                    if existing_provider != provider_bytes {
                        return Err(ParseDeclarationError::SigningKeySharedAcrossProviders {
                            signing_key: key.pubky.clone(),
                        });
                    }
                } else {
                    key_owner.insert(key_bytes, provider_bytes);
                }
            }
        }
    }

    Ok(())
}

/// Monotonic high-water mark stored per seller once any valid `services.json`
/// has been observed and accepted within the clock-skew bound.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeenDeclaration {
    pub revision: u64,
    pub digest: DeclarationDigest,
}

impl<'de> Deserialize<'de> for SeenDeclaration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawSeenDeclaration {
            revision: u64,
            digest: DeclarationDigest,
        }

        let raw = RawSeenDeclaration::deserialize(deserializer)?;
        if !(MIN_REVISION..=MAX_REVISION).contains(&raw.revision) {
            return Err(de::Error::custom(format!(
                "seen declaration revision {} must be in {MIN_REVISION}..={MAX_REVISION}",
                raw.revision
            )));
        }
        Ok(Self {
            revision: raw.revision,
            digest: raw.digest,
        })
    }
}

/// Outcome of fetching `/pub/pubky.app/marketplace/v1/services.json` from the
/// seller's homeserver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServicesFetch<'a> {
    /// Homeserver answered 200 OK with exact raw bytes.
    Found(&'a [u8]),
    /// Homeserver answered definitive 404 Not Found.
    NotFound,
    /// Homeserver could not be reached, timed out, returned 5xx/429, or
    /// exceeded transfer bounds before yielding a body.
    Unavailable,
}

/// Why a seller's `services.json` declaration is unreadable (fail-closed: no new holds).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum UnreadableReason {
    HomeserverUnavailable,
    DeletedAfterSeen {
        seen_revision: u64,
    },
    Invalid(ParseDeclarationError),
    FutureRevisionSkew {
        revision: u64,
        max_allowed_revision_ms: i64,
    },
    RevisionRollback {
        seen_revision: u64,
        received_revision: u64,
    },
    RevisionDigestMismatch {
        revision: u64,
        seen_digest: DeclarationDigest,
        received_digest: DeclarationDigest,
    },
}

impl fmt::Display for UnreadableReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HomeserverUnavailable => {
                f.write_str("seller homeserver unavailable when reading services.json")
            }
            Self::DeletedAfterSeen { seen_revision } => write!(
                f,
                "services.json deleted after revision {seen_revision} was previously seen"
            ),
            Self::Invalid(err) => write!(f, "invalid services.json: {err}"),
            Self::FutureRevisionSkew {
                revision,
                max_allowed_revision_ms,
            } => write!(
                f,
                "services.json revision {revision} exceeds clock-skew ceiling {max_allowed_revision_ms}"
            ),
            Self::RevisionRollback {
                seen_revision,
                received_revision,
            } => write!(
                f,
                "services.json revision rollback: received {received_revision} < seen {seen_revision}"
            ),
            Self::RevisionDigestMismatch {
                revision,
                seen_digest,
                received_digest,
            } => write!(
                f,
                "services.json bytes changed under identical revision {revision}: seen {seen_digest}, received {received_digest}"
            ),
        }
    }
}

impl std::error::Error for UnreadableReason {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(err) => Some(err),
            Self::HomeserverUnavailable
            | Self::DeletedAfterSeen { .. }
            | Self::FutureRevisionSkew { .. }
            | Self::RevisionRollback { .. }
            | Self::RevisionDigestMismatch { .. } => None,
        }
    }
}

/// Result of observing `services.json` through the anti-rollback and clock-skew rules.
#[must_use = "declaration observation must be checked before admitting holds"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclarationObservation {
    /// Structurally valid, within clock-skew bound, and consistent with the
    /// monotonic seen high-water mark.
    Valid(VerifiedDeclaration),
    /// Definitively absent (`NotFound`) and no `services.json` has ever been seen
    /// for this seller; caller may evaluate `shop.json.transactionService`.
    Absent,
    /// Unreadable per §3 (fail closed: no new holds, never fall back to `shop.json`).
    Unreadable(UnreadableReason),
}

/// Pure transition output of [`observe_services_record`].
#[must_use = "observation outcome carries the monotonic high-water mark and admission result"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationOutcome {
    /// Updated monotonic high-water mark to persist for this seller.
    pub next_seen: Option<SeenDeclaration>,
    /// Resulting observation for hold-admission evaluation.
    pub observation: DeclarationObservation,
}

/// Evaluates a fetched `services.json` against the 10-minute future-clock skew
/// guard and the monotonic seen-revision state machine (§3).
///
/// Guarantees:
/// - `next_seen` is monotonic: once `Some`, it never becomes `None` and its
///   `revision` never decreases.
/// - Revisions strictly more than 10 minutes ahead of `now` are rejected as
///   [`UnreadableReason::FutureRevisionSkew`] and are NOT stored in `next_seen`.
/// - Deletion (`NotFound`) after a previously seen revision fails closed as
///   [`UnreadableReason::DeletedAfterSeen`] and retains `previous_seen`.
/// - Different bytes under an identical `revision` fail closed as
///   [`UnreadableReason::RevisionDigestMismatch`].
pub fn observe_services_record(
    previous_seen: Option<&SeenDeclaration>,
    seller_pubky: &str,
    fetch: ServicesFetch<'_>,
    now: DateTime<Utc>,
) -> ObservationOutcome {
    let unchanged_seen = previous_seen.cloned();

    if decode_canonical_pubky(seller_pubky).is_none() {
        return ObservationOutcome {
            next_seen: unchanged_seen,
            observation: DeclarationObservation::Unreadable(UnreadableReason::Invalid(
                ParseDeclarationError::InvalidExpectedOwnerPubky,
            )),
        };
    }

    match fetch {
        ServicesFetch::Unavailable => ObservationOutcome {
            next_seen: unchanged_seen,
            observation: DeclarationObservation::Unreadable(
                UnreadableReason::HomeserverUnavailable,
            ),
        },
        ServicesFetch::NotFound => match previous_seen {
            Some(prev) => ObservationOutcome {
                next_seen: unchanged_seen,
                observation: DeclarationObservation::Unreadable(
                    UnreadableReason::DeletedAfterSeen {
                        seen_revision: prev.revision,
                    },
                ),
            },
            None => ObservationOutcome {
                next_seen: None,
                observation: DeclarationObservation::Absent,
            },
        },
        ServicesFetch::Found(raw_bytes) => {
            let verified = match parse_services_record(raw_bytes, seller_pubky) {
                Ok(verified) => verified,
                Err(err) => {
                    return ObservationOutcome {
                        next_seen: unchanged_seen,
                        observation: DeclarationObservation::Unreadable(UnreadableReason::Invalid(
                            err,
                        )),
                    };
                }
            };

            let max_allowed_revision_ms = now
                .timestamp_millis()
                .saturating_add(MAX_FUTURE_CLOCK_SKEW_MS);
            if i128::from(verified.declaration.revision) > i128::from(max_allowed_revision_ms) {
                return ObservationOutcome {
                    next_seen: unchanged_seen,
                    observation: DeclarationObservation::Unreadable(
                        UnreadableReason::FutureRevisionSkew {
                            revision: verified.declaration.revision,
                            max_allowed_revision_ms,
                        },
                    ),
                };
            }

            if let Some(prev) = previous_seen {
                if verified.declaration.revision < prev.revision {
                    return ObservationOutcome {
                        next_seen: unchanged_seen,
                        observation: DeclarationObservation::Unreadable(
                            UnreadableReason::RevisionRollback {
                                seen_revision: prev.revision,
                                received_revision: verified.declaration.revision,
                            },
                        ),
                    };
                }
                if verified.declaration.revision == prev.revision && verified.digest != prev.digest
                {
                    return ObservationOutcome {
                        next_seen: unchanged_seen,
                        observation: DeclarationObservation::Unreadable(
                            UnreadableReason::RevisionDigestMismatch {
                                revision: prev.revision,
                                seen_digest: prev.digest,
                                received_digest: verified.digest,
                            },
                        ),
                    };
                }
            }

            let next_seen = Some(SeenDeclaration {
                revision: verified.declaration.revision,
                digest: verified.digest,
            });
            ObservationOutcome {
                next_seen,
                observation: DeclarationObservation::Valid(verified),
            }
        }
    }
}

/// Invalid deployment identity configuration for [`ServiceIdentity`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceIdentityError {
    InvalidProviderKey,
}

impl fmt::Display for ServiceIdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidProviderKey => {
                f.write_str("service provider key must be a canonical 52-character z-base-32 pubky")
            }
        }
    }
}

impl std::error::Error for ServiceIdentityError {}

/// This order service's own identity for §3.3 evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceIdentity {
    provider_key: Option<String>,
    public_origin: Option<CanonicalOrigin>,
    is_default_service: bool,
}

impl ServiceIdentity {
    pub fn new(
        provider_key: Option<String>,
        public_origin: Option<CanonicalOrigin>,
        is_default_service: bool,
    ) -> Result<Self, ServiceIdentityError> {
        if let Some(ref key) = provider_key {
            if decode_canonical_pubky(key).is_none() {
                return Err(ServiceIdentityError::InvalidProviderKey);
            }
        }
        Ok(Self {
            provider_key,
            public_origin,
            is_default_service,
        })
    }

    #[must_use]
    pub fn provider_key(&self) -> Option<&str> {
        self.provider_key.as_deref()
    }

    #[must_use]
    pub fn public_origin(&self) -> Option<&CanonicalOrigin> {
        self.public_origin.as_ref()
    }

    #[must_use]
    pub const fn is_default_service(&self) -> bool {
        self.is_default_service
    }

    #[must_use]
    pub fn matches_provider(&self, declared_provider: &str) -> bool {
        self.provider_key.as_deref() == Some(declared_provider)
    }
}

/// Outcome of fetching `shop.json` when `services.json` has never been seen.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ShopRecordFetch<'a> {
    /// Homeserver answered 200 OK with pre-parsed JSON.
    Found(&'a Value),
    /// Homeserver answered 200 OK with raw JSON bytes (parsed with strict
    /// duplicate-key rejection).
    FoundBytes(&'a [u8]),
    /// Homeserver answered definitive 404 Not Found.
    NotFound,
    /// Homeserver could not be reached, timed out, returned 5xx/429, or returned non-JSON.
    Unavailable,
    /// Caller skipped fetching `shop.json` (valid only when `services.json` was
    /// already `Found` or `Unavailable`; fails closed if `services.json` was `Absent`).
    NotFetched,
}

/// Classification of service operations against the §3.3 stop rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldAdmissionAction {
    /// First inventory hold of a buy-now checkout (`payment-method` bind,
    /// `payment.register_locks`, or `payment.sandbox_advance` with `stock_held == false`).
    CheckoutFirstHold,
    /// Accepting a buyer's offer (`offer.accept`), which reserves inventory.
    AcceptOffer,
    /// Placing an auction bid (`auction.place_bid`).
    PlaceBid,
    /// Claiming a unit in a drop.
    DropPurchase,
    /// Re-binding payment on an order whose earlier hold was released (e.g. after void).
    BindAfterHoldRelease,
    /// Taking back a previously released unit via `late_completion`.
    LateCompletionReacquire,
    /// Taking back a previously released unit via seller's `paid` resolution of a
    /// lapsed or cancelled order.
    SellerPaidResolutionReacquire,
    /// Re-arming an existing hold when a payment is detected.
    RearmExistingHold,
    /// Extending an existing hold for seller confirmation or manual review.
    ExtendExistingHoldForReview,
    /// Checkout within an already-accepted offer's reservation window.
    AcceptedOfferCheckout,
    /// Binding or rebinding payment on an order that already holds stock.
    BindOrRebindHeldOrder,
    /// Keeping a Locks unit held while the Lock Server's task is live.
    LocksLiveTaskHold,
    /// Finishing an already-held or won order (paying a won auction, activating
    /// a committed bind, observing payments, marking paid on a held order,
    /// receipts/releases, shipping, cancellations, returns, refunds, expiry).
    FinishExistingOrder,
}

impl HoldAdmissionAction {
    /// Returns `true` iff this action creates a new inventory hold and is
    /// therefore gated by §3.3 and the seller's stop record.
    #[must_use]
    pub const fn creates_new_hold(self) -> bool {
        matches!(
            self,
            Self::CheckoutFirstHold
                | Self::AcceptOffer
                | Self::PlaceBid
                | Self::DropPurchase
                | Self::BindAfterHoldRelease
                | Self::LateCompletionReacquire
                | Self::SellerPaidResolutionReacquire
        )
    }
}

/// Why this service may not create new holds (or accept `handover.seed`) for a
/// seller under §3.3 / §5.2 / SOL9.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum StopReason {
    DeclarationNotChecked,
    UnreadableDeclaration(UnreadableReason),
    SellerPaused,
    DifferentProvider { declared_provider: String },
    HandoverPending,
    HandoverNotPending,
    AcceptsFromInFuture { accepts_from: DateTime<Utc> },
    DifferentOrigin { declared_origin: CanonicalOrigin },
    MalformedTransactionService(OriginError),
    MissingPublicServiceOrigin,
    NotDefaultService,
    ShopRecordUnavailable,
    ShopRecordMissingAfterStop,
}

impl StopReason {
    /// Machine-readable reason tag suitable for refusal payloads and audit rows.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::DeclarationNotChecked => "declaration_not_checked",
            Self::UnreadableDeclaration(UnreadableReason::HomeserverUnavailable) => {
                "declaration_homeserver_unavailable"
            }
            Self::UnreadableDeclaration(UnreadableReason::DeletedAfterSeen { .. }) => {
                "declaration_deleted_after_seen"
            }
            Self::UnreadableDeclaration(UnreadableReason::Invalid(_)) => "declaration_invalid",
            Self::UnreadableDeclaration(UnreadableReason::FutureRevisionSkew { .. }) => {
                "declaration_future_revision_skew"
            }
            Self::UnreadableDeclaration(UnreadableReason::RevisionRollback { .. }) => {
                "declaration_revision_rollback"
            }
            Self::UnreadableDeclaration(UnreadableReason::RevisionDigestMismatch { .. }) => {
                "declaration_revision_digest_mismatch"
            }
            Self::SellerPaused => "seller_orders_paused",
            Self::DifferentProvider { .. } => "seller_declared_different_provider",
            Self::HandoverPending => "seller_handover_pending",
            Self::HandoverNotPending => "seller_handover_not_pending",
            Self::AcceptsFromInFuture { .. } => "seller_accepts_from_in_future",
            Self::DifferentOrigin { .. } => "seller_declared_different_origin",
            Self::MalformedTransactionService(_) => "seller_transaction_service_malformed",
            Self::MissingPublicServiceOrigin => "service_public_origin_unconfigured",
            Self::NotDefaultService => "service_not_default_for_undeclared_seller",
            Self::ShopRecordUnavailable => "seller_shop_record_unavailable",
            Self::ShopRecordMissingAfterStop => "seller_shop_record_missing_after_stop",
        }
    }

    const fn is_shop_origin_refusal(&self) -> bool {
        matches!(
            self,
            Self::DifferentOrigin { .. }
                | Self::MalformedTransactionService(_)
                | Self::MissingPublicServiceOrigin
                | Self::ShopRecordMissingAfterStop
        )
    }

    const fn is_transient_outage(&self) -> bool {
        matches!(
            self,
            Self::UnreadableDeclaration(UnreadableReason::HomeserverUnavailable)
                | Self::ShopRecordUnavailable
        )
    }
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeclarationNotChecked => {
                f.write_str("seller service declaration has not been checked yet")
            }
            Self::UnreadableDeclaration(reason) => write!(f, "unreadable declaration: {reason}"),
            Self::SellerPaused => {
                f.write_str("seller paused orders (services.json omits order.current)")
            }
            Self::DifferentProvider { declared_provider } => {
                write!(
                    f,
                    "seller declared different provider `{declared_provider}`"
                )
            }
            Self::HandoverPending => {
                f.write_str("handover is pending (order.current omits acceptsFrom)")
            }
            Self::HandoverNotPending => f.write_str(
                "handover.seed requires this service to be the Write 1 pending order.current",
            ),
            Self::AcceptsFromInFuture { accepts_from } => {
                write!(
                    f,
                    "order.current.acceptsFrom ({accepts_from}) has not passed yet"
                )
            }
            Self::DifferentOrigin { declared_origin } => {
                write!(
                    f,
                    "seller shop.transactionService names `{declared_origin}`"
                )
            }
            Self::MalformedTransactionService(err) => {
                write!(f, "seller shop.transactionService is malformed: {err}")
            }
            Self::MissingPublicServiceOrigin => f.write_str(
                "PUBLIC_SERVICE_ORIGIN must be configured to evaluate transactionService",
            ),
            Self::NotDefaultService => f.write_str(
                "seller declared no service and this instance is not the default service",
            ),
            Self::ShopRecordUnavailable => {
                f.write_str("seller shop.json could not be read to verify transactionService")
            }
            Self::ShopRecordMissingAfterStop => {
                f.write_str("seller shop.json returned 404 after an earlier origin refusal")
            }
        }
    }
}

impl std::error::Error for StopReason {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnreadableDeclaration(reason) => Some(reason),
            Self::MalformedTransactionService(err) => Some(err),
            Self::DeclarationNotChecked
            | Self::SellerPaused
            | Self::DifferentProvider { .. }
            | Self::HandoverPending
            | Self::HandoverNotPending
            | Self::AcceptsFromInFuture { .. }
            | Self::DifferentOrigin { .. }
            | Self::MissingPublicServiceOrigin
            | Self::NotDefaultService
            | Self::ShopRecordUnavailable
            | Self::ShopRecordMissingAfterStop => None,
        }
    }
}

/// Why an operation is admitted under §3.3 / §5.2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AllowReason {
    DeclaredProviderActive {
        revision: u64,
        accepts_from: DateTime<Utc>,
    },
    TransactionServiceOriginMatch {
        origin: CanonicalOrigin,
    },
    DefaultServiceFallback,
    FinishesExistingHold,
    /// §3.3 / §5.2: Write 1 pending `current` (`acceptsFrom` absent) naming this
    /// service may register listings and accept `handover.seed`, even though it
    /// may not create new holds yet.
    PendingProviderRegistration {
        revision: u64,
    },
    /// Write 2 committed with a future `acceptsFrom` (`acceptsFrom > now`):
    /// this service may register listings, but may NOT create new holds yet and
    /// may NOT accept `handover.seed` (§5.2 restricts `handover.seed` to Write 1
    /// pending `current` where `acceptsFrom` is absent).
    ScheduledProviderRegistration {
        revision: u64,
        accepts_from: DateTime<Utc>,
    },
}

/// Hold, registration, or `handover.seed` admission outcome.
#[must_use = "admission decision must be checked before performing the operation"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldAdmissionDecision {
    Allow(AllowReason),
    Refuse(StopReason),
}

impl HoldAdmissionDecision {
    #[must_use]
    pub const fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow(_))
    }

    #[must_use]
    pub fn refusal(&self) -> Option<&StopReason> {
        match self {
            Self::Allow(_) => None,
            Self::Refuse(reason) => Some(reason),
        }
    }
}

/// Persisted stop record for a seller (§3.3 / §5.2 / SOL9).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SellerStopRecord {
    /// Timestamp of the first refusing read that started this stop period.
    pub stopped_at: DateTime<Utc>,
    /// Newest valid `services.json` revision observed while stopped
    /// (monotonic non-decreasing during the stop period).
    pub newest_revision_read: Option<u64>,
    /// Most recent definitive refusal reason keeping this service stopped (or
    /// the transient outage reason if no definitive refusal has occurred in
    /// this stop period yet).
    pub reason: StopReason,
    /// Sticky SOL9 provenance flag: `true` once a `shop.json` origin refusal
    /// (`DifferentOrigin`, `MalformedTransactionService`,
    /// `MissingPublicServiceOrigin`, or `ShopRecordMissingAfterStop`) has been
    /// recorded in this stop period. Preserved across transient outages and
    /// unreadable reads until the stop clears.
    pub shop_origin_refused: bool,
}

impl<'de> Deserialize<'de> for SellerStopRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawSellerStopRecord {
            stopped_at: DateTime<Utc>,
            newest_revision_read: Option<u64>,
            reason: StopReason,
            shop_origin_refused: bool,
        }

        let raw = RawSellerStopRecord::deserialize(deserializer)?;
        if let Some(rev) = raw.newest_revision_read {
            if !(MIN_REVISION..=MAX_REVISION).contains(&rev) {
                return Err(de::Error::custom(format!(
                    "stop record newest_revision_read {rev} must be in {MIN_REVISION}..={MAX_REVISION}"
                )));
            }
        }
        if raw.reason.is_shop_origin_refusal() && !raw.shop_origin_refused {
            return Err(de::Error::custom(
                "stop record with a shop-origin refusal reason must set shop_origin_refused=true",
            ));
        }
        Ok(Self {
            stopped_at: raw.stopped_at,
            newest_revision_read: raw.newest_revision_read,
            reason: raw.reason,
            shop_origin_refused: raw.shop_origin_refused,
        })
    }
}

/// Complete per-seller declaration and stop state persisted by an order service.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SellerDeclarationState {
    pub seen: Option<SeenDeclaration>,
    pub stop: Option<SellerStopRecord>,
    pub last_checked_at: Option<DateTime<Utc>>,
}

impl SellerDeclarationState {
    /// Returns `true` iff this cached state was checked at or before `now`,
    /// is at most `F` = [`DECLARATION_CACHE_TTL_SECONDS`] (60 s) old, and is
    /// not caching a [`StopReason::AcceptsFromInFuture`] stop whose
    /// `accepts_from` instant has already arrived.
    #[must_use]
    pub fn is_fresh_at(&self, now: DateTime<Utc>) -> bool {
        let Some(checked_at) = self.last_checked_at else {
            return false;
        };
        if matches!(
            &self.stop,
            Some(SellerStopRecord {
                reason: StopReason::AcceptsFromInFuture { accepts_from },
                ..
            }) if now >= *accepts_from
        ) {
            return false;
        }
        let age = now.signed_duration_since(checked_at);
        age >= Duration::zero() && age <= Duration::seconds(DECLARATION_CACHE_TTL_SECONDS)
    }

    #[must_use]
    pub const fn is_stopped(&self) -> bool {
        self.stop.is_some()
    }

    /// Fast-path guard executed inside a new-hold transaction after acquiring a
    /// shared lock on the seller's stop row (§3.3).
    ///
    /// Fails closed with [`StopReason::DeclarationNotChecked`] when
    /// `action.creates_new_hold()` and `last_checked_at` is `None`.
    pub fn check_persisted_stop(&self, action: HoldAdmissionAction) -> Result<(), StopReason> {
        if !action.creates_new_hold() {
            return Ok(());
        }
        if let Some(stop) = &self.stop {
            return Err(stop.reason.clone());
        }
        if self.last_checked_at.is_none() {
            return Err(StopReason::DeclarationNotChecked);
        }
        Ok(())
    }
}

/// Complete output of evaluating a seller's declaration and shop records.
#[must_use = "declaration evaluation carries next_state to persist and admission decisions"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclarationEvaluation {
    /// Updated state to persist under an exclusive lock on the seller's row.
    pub next_state: SellerDeclarationState,
    /// Underlying `services.json` observation.
    pub observation: DeclarationObservation,
    /// Decision for any new-hold action ([`HoldAdmissionAction::creates_new_hold`]).
    pub new_hold_decision: HoldAdmissionDecision,
    /// Decision for listing registration (§3.3 & SOL9).
    ///
    /// Do NOT use this for `handover.seed`; call [`Self::handover_seed_decision`]
    /// instead.
    pub listing_registration_decision: HoldAdmissionDecision,
}

impl DeclarationEvaluation {
    /// Returns the admission decision for a specific [`HoldAdmissionAction`].
    pub fn decision_for(&self, action: HoldAdmissionAction) -> HoldAdmissionDecision {
        if !action.creates_new_hold() {
            HoldAdmissionDecision::Allow(AllowReason::FinishesExistingHold)
        } else {
            self.new_hold_decision.clone()
        }
    }

    /// Returns the admission decision for `handover.seed` (§5.2).
    ///
    /// `handover.seed` is accepted **only** when `services.json` is valid,
    /// `order.current.provider` matches this service, and
    /// `order.current.acceptsFrom` is absent (Write 1 pending `current`).
    /// Active providers, Write 2 declarations with a future `acceptsFrom`, and
    /// `shop.json` fallback states are all refused.
    pub fn handover_seed_decision(&self) -> HoldAdmissionDecision {
        match &self.listing_registration_decision {
            HoldAdmissionDecision::Allow(AllowReason::PendingProviderRegistration { revision })
                if matches!(
                    &self.observation,
                    DeclarationObservation::Valid(v)
                        if v.declaration.revision == *revision
                            && v.declaration
                                .order
                                .current
                                .as_ref()
                                .is_some_and(|c| c.accepts_from.is_none())
                ) =>
            {
                HoldAdmissionDecision::Allow(AllowReason::PendingProviderRegistration {
                    revision: *revision,
                })
            }
            HoldAdmissionDecision::Allow(_) => {
                HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
            }
            HoldAdmissionDecision::Refuse(reason) => HoldAdmissionDecision::Refuse(reason.clone()),
        }
    }
}

/// Evaluates §3.3 hold admission and updates the seller's monotonic seen-version
/// and stop-record state machine.
pub fn evaluate_seller_declaration(
    identity: &ServiceIdentity,
    previous_state: &SellerDeclarationState,
    seller_pubky: &str,
    services_fetch: ServicesFetch<'_>,
    shop_fetch: ShopRecordFetch<'_>,
    now: DateTime<Utc>,
) -> DeclarationEvaluation {
    let obs_outcome = observe_services_record(
        previous_state.seen.as_ref(),
        seller_pubky,
        services_fetch,
        now,
    );

    let (new_hold_decision, listing_registration_decision, definitive_source_read) =
        match &obs_outcome.observation {
            DeclarationObservation::Valid(verified) => {
                let decl = &verified.declaration;
                match decl.order.current.as_ref() {
                    None => {
                        let refusal = HoldAdmissionDecision::Refuse(StopReason::SellerPaused);
                        (refusal.clone(), refusal, true)
                    }
                    Some(current) => {
                        if !identity.matches_provider(&current.provider) {
                            let refusal =
                                HoldAdmissionDecision::Refuse(StopReason::DifferentProvider {
                                    declared_provider: current.provider.clone(),
                                });
                            (refusal.clone(), refusal, true)
                        } else {
                            match current.accepts_from {
                                None => (
                                    HoldAdmissionDecision::Refuse(StopReason::HandoverPending),
                                    HoldAdmissionDecision::Allow(
                                        AllowReason::PendingProviderRegistration {
                                            revision: decl.revision,
                                        },
                                    ),
                                    true,
                                ),
                                Some(accepts_from) if accepts_from > now => (
                                    HoldAdmissionDecision::Refuse(
                                        StopReason::AcceptsFromInFuture { accepts_from },
                                    ),
                                    HoldAdmissionDecision::Allow(
                                        AllowReason::ScheduledProviderRegistration {
                                            revision: decl.revision,
                                            accepts_from,
                                        },
                                    ),
                                    true,
                                ),
                                Some(accepts_from) => {
                                    let allow = HoldAdmissionDecision::Allow(
                                        AllowReason::DeclaredProviderActive {
                                            revision: decl.revision,
                                            accepts_from,
                                        },
                                    );
                                    (allow.clone(), allow, true)
                                }
                            }
                        }
                    }
                }
            }
            DeclarationObservation::Unreadable(reason) => {
                let definitive = !matches!(reason, UnreadableReason::HomeserverUnavailable);
                let refusal = HoldAdmissionDecision::Refuse(StopReason::UnreadableDeclaration(
                    reason.clone(),
                ));
                (refusal.clone(), refusal, definitive)
            }
            DeclarationObservation::Absent => {
                let (decision, definitive) =
                    evaluate_shop_fallback(identity, previous_state, shop_fetch);
                (decision.clone(), decision, definitive)
            }
        };

    let next_stop = match &new_hold_decision {
        HoldAdmissionDecision::Allow(_) => None,
        HoldAdmissionDecision::Refuse(reason) => {
            let prev_stop = previous_state.stop.as_ref();
            let stopped_at = prev_stop.map_or(now, |prev| prev.stopped_at);
            let current_valid_stopping_revision = match &obs_outcome.observation {
                DeclarationObservation::Valid(verified) => Some(verified.declaration.revision),
                DeclarationObservation::Absent | DeclarationObservation::Unreadable(_) => None,
            };
            let prev_max_rev = prev_stop.and_then(|prev| prev.newest_revision_read);
            let newest_revision_read = match (prev_max_rev, current_valid_stopping_revision) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let persisted_reason = if reason.is_transient_outage() {
                prev_stop
                    .filter(|prev| !prev.reason.is_transient_outage())
                    .map_or_else(|| reason.clone(), |prev| prev.reason.clone())
            } else {
                reason.clone()
            };
            let shop_origin_refused = prev_stop.is_some_and(|prev| prev.shop_origin_refused)
                || reason.is_shop_origin_refusal();
            Some(SellerStopRecord {
                stopped_at,
                newest_revision_read,
                reason: persisted_reason,
                shop_origin_refused,
            })
        }
    };

    let next_state = SellerDeclarationState {
        seen: obs_outcome.next_seen,
        stop: next_stop,
        last_checked_at: if definitive_source_read {
            Some(now)
        } else {
            None
        },
    };

    DeclarationEvaluation {
        next_state,
        observation: obs_outcome.observation,
        new_hold_decision,
        listing_registration_decision,
    }
}

fn evaluate_shop_fallback(
    identity: &ServiceIdentity,
    previous_state: &SellerDeclarationState,
    shop_fetch: ShopRecordFetch<'_>,
) -> (HoldAdmissionDecision, bool) {
    let parsed_tx_service = match shop_fetch {
        ShopRecordFetch::Unavailable | ShopRecordFetch::NotFetched => {
            return (
                HoldAdmissionDecision::Refuse(StopReason::ShopRecordUnavailable),
                false,
            );
        }
        ShopRecordFetch::NotFound => {
            return if previous_state
                .stop
                .as_ref()
                .is_some_and(|stop| stop.shop_origin_refused)
            {
                (
                    HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop),
                    true,
                )
            } else if identity.is_default_service() {
                (
                    HoldAdmissionDecision::Allow(AllowReason::DefaultServiceFallback),
                    true,
                )
            } else {
                (
                    HoldAdmissionDecision::Refuse(StopReason::NotDefaultService),
                    true,
                )
            };
        }
        ShopRecordFetch::Found(shop_record) => parse_shop_transaction_service(shop_record),
        ShopRecordFetch::FoundBytes(raw_bytes) => parse_shop_transaction_service_bytes(raw_bytes),
    };

    match parsed_tx_service {
        ShopTransactionService::Malformed(err) => (
            HoldAdmissionDecision::Refuse(StopReason::MalformedTransactionService(err)),
            true,
        ),
        ShopTransactionService::Absent => {
            if identity.is_default_service() {
                (
                    HoldAdmissionDecision::Allow(AllowReason::DefaultServiceFallback),
                    true,
                )
            } else {
                (
                    HoldAdmissionDecision::Refuse(StopReason::NotDefaultService),
                    true,
                )
            }
        }
        ShopTransactionService::Declared(declared_origin) => match identity.public_origin() {
            None => (
                HoldAdmissionDecision::Refuse(StopReason::MissingPublicServiceOrigin),
                true,
            ),
            Some(service_origin) if service_origin == &declared_origin => (
                HoldAdmissionDecision::Allow(AllowReason::TransactionServiceOriginMatch {
                    origin: declared_origin,
                }),
                true,
            ),
            Some(_) => (
                HoldAdmissionDecision::Refuse(StopReason::DifferentOrigin { declared_origin }),
                true,
            ),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn pk(seed: u8) -> String {
        encode_pubky(&[seed; 32])
    }

    fn dt(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(secs, 0).single().expect("valid unix sec")
    }

    fn dt_ms(millis: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(millis)
            .single()
            .expect("valid unix ms")
    }

    fn phase1_json(
        owner: &str,
        revision: u64,
        updated_at: &str,
        current: Option<(&str, Option<&str>)>,
    ) -> Vec<u8> {
        let order = match current {
            None => json!({}),
            Some((provider, None)) => json!({
                "current": {
                    "provider": provider
                }
            }),
            Some((provider, Some(accepts_from))) => json!({
                "current": {
                    "provider": provider,
                    "acceptsFrom": accepts_from
                }
            }),
        };
        serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": owner,
            "revision": revision,
            "updatedAt": updated_at,
            "order": order
        }))
        .expect("serializes")
    }

    // -----------------------------------------------------------------------
    // 1. Canonical origin normalization (WHATWG serialization)
    // -----------------------------------------------------------------------

    #[test]
    fn canonical_origin_normalizes_case_default_ports_paths_and_idn() {
        let cases = [
            ("https://shop.example.com", "https://shop.example.com"),
            ("HTTPS://SHOP.EXAMPLE.COM/", "https://shop.example.com"),
            (
                "https://Shop.Example.COM:443/api/v1",
                "https://shop.example.com",
            ),
            (
                "https://shop.example.com:8443/v0/",
                "https://shop.example.com:8443",
            ),
            (
                "https://bücher.example.com/store",
                "https://xn--bcher-kva.example.com",
            ),
            ("https://[::1]:8443/api", "https://[::1]:8443"),
        ];
        for (raw, expected) in cases {
            let origin = CanonicalOrigin::parse_https(raw).expect(raw);
            assert_eq!(origin.as_str(), expected, "input={raw}");
            assert_eq!(CanonicalOrigin::parse(raw).expect(raw), origin);
        }

        // Default port 80 stripped for http in `parse`, rejected in `parse_https`.
        let local = CanonicalOrigin::parse("http://LOCALHOST:80/api").expect("http origin");
        assert_eq!(local.as_str(), "http://localhost");
        let local_port = CanonicalOrigin::parse("http://127.0.0.1:8080/").expect("http port");
        assert_eq!(local_port.as_str(), "http://127.0.0.1:8080");
        assert_eq!(
            CanonicalOrigin::parse_https("http://shop.example.com"),
            Err(OriginError::HttpsRequired)
        );
    }

    #[test]
    fn canonical_origin_rejects_credentials_query_fragment_control_chars_and_length() {
        assert_eq!(CanonicalOrigin::parse_https(""), Err(OriginError::Empty));
        assert_eq!(CanonicalOrigin::parse_https("   "), Err(OriginError::Empty));
        assert_eq!(
            CanonicalOrigin::parse_https("ftp://shop.example.com"),
            Err(OriginError::UnsupportedScheme)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("javascript:alert(1)"),
            Err(OriginError::UnsupportedScheme)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://user:pass@shop.example.com"),
            Err(OriginError::CredentialsNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://user@shop.example.com"),
            Err(OriginError::CredentialsNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://@shop.example.com"),
            Err(OriginError::CredentialsNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com/?x=1"),
            Err(OriginError::QueryNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com/?"),
            Err(OriginError::QueryNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com/#frag"),
            Err(OriginError::FragmentNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com/#"),
            Err(OriginError::FragmentNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com:0"),
            Err(OriginError::InvalidPort)
        );
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop\n.example.com"),
            Err(OriginError::InvalidUrl)
        );
        let too_long = format!("https://shop.example.com/{}", "a".repeat(300));
        assert!(matches!(
            CanonicalOrigin::parse_https(&too_long),
            Err(OriginError::TooLong { .. })
        ));
    }

    #[test]
    fn shop_transaction_service_extraction_handles_absent_valid_and_malformed() {
        assert_eq!(
            parse_shop_transaction_service(&json!({ "name": "Solo Shop" })),
            ShopTransactionService::Absent
        );
        assert_eq!(
            parse_shop_transaction_service(&json!({
                "transactionService": "HTTPS://Solo.Example.COM:443/api"
            })),
            ShopTransactionService::Declared(
                CanonicalOrigin::parse_https("https://solo.example.com").unwrap()
            )
        );
        assert_eq!(
            parse_shop_transaction_service(&json!({ "transactionService": null })),
            ShopTransactionService::Malformed(OriginError::NonStringTransactionService)
        );
        assert_eq!(
            parse_shop_transaction_service(&json!({ "transactionService": 42 })),
            ShopTransactionService::Malformed(OriginError::NonStringTransactionService)
        );
        assert_eq!(
            parse_shop_transaction_service(
                &json!({ "transactionService": "http://insecure.example" })
            ),
            ShopTransactionService::Malformed(OriginError::HttpsRequired)
        );
        assert_eq!(
            parse_shop_transaction_service(&json!(["not", "an", "object"])),
            ShopTransactionService::Malformed(OriginError::InvalidShopRecord)
        );
    }

    // -----------------------------------------------------------------------
    // 2. services.json schema and parser edge cases (§3)
    // -----------------------------------------------------------------------

    #[test]
    fn parses_valid_phase1_declaration_and_ignores_unknown_members() {
        let seller = pk(1);
        let provider = pk(2);
        let raw = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1_797_249_600_000_u64,
            "updatedAt": "2026-12-14T12:00:00Z",
            "futureTopLevelMember": { "ignored": true },
            "order": {
                "current": {
                    "provider": provider,
                    "acceptsFrom": "2026-12-14T12:00:00+00:00",
                    "futureEndpointMember": "ignored"
                },
                "futureOrderMember": 123
            }
        }))
        .unwrap();

        let verified = parse_services_record(&raw, &seller).expect("valid phase 1 declaration");
        assert_eq!(verified.declaration.schema_version, 1);
        assert_eq!(verified.declaration.record_type, "services");
        assert_eq!(verified.declaration.owner_pubky, seller);
        assert_eq!(verified.declaration.revision, 1_797_249_600_000);
        assert_eq!(verified.digest, DeclarationDigest::of_bytes(&raw));
        let current = verified
            .declaration
            .order
            .current
            .expect("current endpoint");
        assert_eq!(current.provider, provider);
        assert_eq!(current.accepts_from, Some(dt(1_797_249_600)));
        assert_eq!(current.accepts_until, None);
    }

    #[test]
    fn parses_explicit_pause_with_omitted_order_or_empty_order_object() {
        let seller = pk(1);
        let with_empty_order =
            phase1_json(&seller, 1_797_249_600_000, "2026-12-14T12:00:00Z", None);
        let parsed = parse_services_record(&with_empty_order, &seller).expect("empty order valid");
        assert!(parsed.declaration.order.current.is_none());

        let without_order = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1_797_249_600_000_u64,
            "updatedAt": "2026-12-14T12:00:00Z"
        }))
        .unwrap();
        let parsed = parse_services_record(&without_order, &seller).expect("omitted order valid");
        assert!(parsed.declaration.order.current.is_none());
    }

    #[test]
    fn enforces_64_kib_payload_limit_exactly() {
        let seller = pk(1);
        let provider = pk(2);
        let mut base = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"updatedAt":"2026-12-14T12:00:00Z","order":{{"current":{{"provider":"{provider}"}}}},"pad":""}}"#
        );
        let remaining = MAX_SERVICES_RECORD_BYTES - base.len();
        let pad_pos = base.len() - 2;
        base.insert_str(pad_pos, &"x".repeat(remaining));
        assert_eq!(base.len(), MAX_SERVICES_RECORD_BYTES);
        parse_services_record(base.as_bytes(), &seller).expect("exact 64 KiB accepted");

        let mut over = base;
        over.insert(pad_pos, 'x');
        assert_eq!(over.len(), MAX_SERVICES_RECORD_BYTES + 1);
        assert_eq!(
            parse_services_record(over.as_bytes(), &seller),
            Err(ParseDeclarationError::PayloadTooLarge {
                size: MAX_SERVICES_RECORD_BYTES + 1,
                max: MAX_SERVICES_RECORD_BYTES,
            })
        );
    }

    #[test]
    fn rejects_invalid_required_fields_types_ranges_and_owner_mismatch() {
        let seller = pk(1);
        let other = pk(9);
        let provider = pk(2);

        // Wrong ownerPubky
        let wrong_owner = phase1_json(&other, 100, "2026-12-14T12:00:00Z", Some((&provider, None)));
        assert_eq!(
            parse_services_record(&wrong_owner, &seller),
            Err(ParseDeclarationError::OwnerPubkyMismatch)
        );

        // Float schemaVersion / revision rejected
        let float_rev = br#"{"schemaVersion":1,"recordType":"services","ownerPubky":"yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy","revision":1000.0,"updatedAt":"2026-12-14T12:00:00Z"}"#;
        assert_eq!(
            parse_services_record(float_rev, &"y".repeat(52)),
            Err(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                "revision"
            )))
        );

        // Revision 0, negative, and > 2^53 - 1
        for (raw_rev, expected) in [
            (json!(0), ParseDeclarationError::RevisionOutOfRange),
            (json!(-5), ParseDeclarationError::RevisionOutOfRange),
            (
                json!(MAX_REVISION + 1),
                ParseDeclarationError::RevisionOutOfRange,
            ),
        ] {
            let bytes = serde_json::to_vec(&json!({
                "schemaVersion": 1,
                "recordType": "services",
                "ownerPubky": seller,
                "revision": raw_rev,
                "updatedAt": "2026-12-14T12:00:00Z"
            }))
            .unwrap();
            assert_eq!(parse_services_record(&bytes, &seller), Err(expected));
        }

        // Missing timezone offset in updatedAt and acceptsFrom
        let no_offset = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00"
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&no_offset, &seller),
            Err(ParseDeclarationError::InvalidTimestamp {
                field: Cow::Borrowed("updatedAt"),
            })
        );

        // Null order / null current / acceptsUntil on current
        let null_current = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": { "current": null }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&null_current, &seller),
            Err(ParseDeclarationError::InvalidFieldType(Cow::Borrowed(
                "order.current"
            )))
        );

        let current_with_until = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider,
                    "acceptsFrom": "2026-12-14T12:00:00Z",
                    "acceptsUntil": "2026-12-15T12:00:00Z"
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&current_with_until, &seller),
            Err(ParseDeclarationError::CurrentEndpointHasAcceptsUntil)
        );
    }

    #[test]
    fn validates_phase2_previous_generations_and_signing_key_invariants() {
        let seller = pk(1);
        let provider_a = pk(2);
        let provider_b = pk(3);
        let key_a = pk(10);
        let key_b = pk(11);

        // Valid Phase 2 declaration (same provider A returning later with same signing key is allowed).
        let valid_p2 = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1_797_249_600_000_u64,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [
                    {
                        "provider": provider_a,
                        "acceptsFrom": "2026-10-01T00:00:00Z",
                        "acceptsUntil": "2026-11-01T00:00:00Z",
                        "generation": 1,
                        "signingKeys": [{
                            "pubky": key_a,
                            "validFrom": "2026-09-01T00:00:00Z",
                            "validUntil": "2027-01-01T00:00:00Z"
                        }]
                    },
                    {
                        "provider": provider_b,
                        "acceptsFrom": "2026-11-01T00:00:00Z",
                        "acceptsUntil": "2026-12-01T00:00:00Z",
                        "generation": 2,
                        "signingKeys": [{
                            "pubky": key_b,
                            "validFrom": "2026-10-01T00:00:00Z"
                        }]
                    }
                ],
                "current": {
                    "provider": provider_a,
                    "acceptsFrom": "2026-12-01T00:00:00Z",
                    "generation": 3,
                    "signingKeys": [{
                        "pubky": key_a,
                        "validFrom": "2026-09-01T00:00:00Z"
                    }]
                }
            }
        }))
        .unwrap();
        parse_services_record(&valid_p2, &seller).expect("valid phase 2 declaration");

        // Overlapping previous entries rejected.
        let overlap = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [
                    {
                        "provider": provider_a,
                        "acceptsFrom": "2026-10-01T00:00:00Z",
                        "acceptsUntil": "2026-11-02T00:00:00Z"
                    },
                    {
                        "provider": provider_b,
                        "acceptsFrom": "2026-11-01T00:00:00Z",
                        "acceptsUntil": "2026-12-01T00:00:00Z"
                    }
                ]
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&overlap, &seller),
            Err(ParseDeclarationError::PreviousEndpointsOverlapOrOutOfOrder)
        );

        // current.acceptsFrom earlier than last previous.acceptsUntil rejected.
        let current_early = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": provider_a,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-12-01T00:00:00Z"
                }],
                "current": {
                    "provider": provider_b,
                    "acceptsFrom": "2026-11-30T23:59:59Z"
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&current_early, &seller),
            Err(ParseDeclarationError::CurrentAcceptsFromBeforePreviousUntil)
        );

        // Non-increasing generation rejected.
        let dup_gen = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": provider_a,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-11-01T00:00:00Z",
                    "generation": 2
                }],
                "current": {
                    "provider": provider_b,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "generation": 2
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&dup_gen, &seller),
            Err(ParseDeclarationError::NonIncreasingGeneration)
        );

        // Signing key shared across two different providers rejected.
        let shared_key = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": provider_a,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-11-01T00:00:00Z",
                    "signingKeys": [{
                        "pubky": key_a,
                        "validFrom": "2026-09-01T00:00:00Z"
                    }]
                }],
                "current": {
                    "provider": provider_b,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "signingKeys": [{
                        "pubky": key_a,
                        "validFrom": "2026-10-01T00:00:00Z"
                    }]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&shared_key, &seller),
            Err(ParseDeclarationError::SigningKeySharedAcrossProviders { signing_key: key_a })
        );
    }

    // -----------------------------------------------------------------------
    // 3. 10-minute future-clock skew guard & monotonic anti-rollback (§3)
    // -----------------------------------------------------------------------

    #[test]
    fn clock_skew_guard_allows_exact_10_minutes_and_ignores_over_10_minutes_without_storing() {
        let seller = pk(1);
        let provider = pk(2);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);

        // Exactly +10 min (600_000 ms) is accepted and stored.
        let at_limit_rev = (now_ms + MAX_FUTURE_CLOCK_SKEW_MS) as u64;
        let at_limit_bytes = phase1_json(
            &seller,
            at_limit_rev,
            "2026-12-14T12:00:00Z",
            Some((&provider, Some("2026-12-14T11:00:00Z"))),
        );
        let out_ok =
            observe_services_record(None, &seller, ServicesFetch::Found(&at_limit_bytes), now);
        assert!(matches!(
            out_ok.observation,
            DeclarationObservation::Valid(_)
        ));
        assert_eq!(
            out_ok.next_seen.as_ref().map(|s| s.revision),
            Some(at_limit_rev)
        );

        // +10 min + 1 ms is unreadable and NOT stored, so seller is not locked out.
        let prev_seen = SeenDeclaration {
            revision: (now_ms - 5_000) as u64,
            digest: DeclarationDigest::of_bytes(b"earlier"),
        };
        let skewed_rev = (now_ms + MAX_FUTURE_CLOCK_SKEW_MS + 1) as u64;
        let skewed_bytes = phase1_json(
            &seller,
            skewed_rev,
            "2026-12-14T12:10:00Z",
            Some((&provider, Some("2026-12-14T11:00:00Z"))),
        );
        let out_skew = observe_services_record(
            Some(&prev_seen),
            &seller,
            ServicesFetch::Found(&skewed_bytes),
            now,
        );
        assert_eq!(
            out_skew.observation,
            DeclarationObservation::Unreadable(UnreadableReason::FutureRevisionSkew {
                revision: skewed_rev,
                max_allowed_revision_ms: now_ms + MAX_FUTURE_CLOCK_SKEW_MS,
            })
        );
        // Critical: high-water mark stays at prev_seen, NOT skewed_rev.
        assert_eq!(out_skew.next_seen, Some(prev_seen.clone()));

        // Seller writes a normal revision at `now` and recovers cleanly.
        let recovery_bytes = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&provider, Some("2026-12-14T11:00:00Z"))),
        );
        let out_recover = observe_services_record(
            out_skew.next_seen.as_ref(),
            &seller,
            ServicesFetch::Found(&recovery_bytes),
            now,
        );
        assert!(matches!(
            out_recover.observation,
            DeclarationObservation::Valid(_)
        ));
        assert_eq!(
            out_recover.next_seen.as_ref().map(|s| s.revision),
            Some(now_ms as u64)
        );
    }

    #[test]
    fn monotonic_state_machine_rejects_rollback_same_revision_mutation_and_deletion_after_seen() {
        let seller = pk(1);
        let provider = pk(2);
        let other_provider = pk(3);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);

        let rev1 = (now_ms - 10_000) as u64;
        let rev2 = (now_ms - 5_000) as u64;
        let rev1_bytes = phase1_json(
            &seller,
            rev1,
            "2026-12-14T11:59:50Z",
            Some((&provider, Some("2026-12-14T11:00:00Z"))),
        );
        let rev2_bytes = phase1_json(
            &seller,
            rev2,
            "2026-12-14T11:59:55Z",
            Some((&other_provider, Some("2026-12-14T11:59:55Z"))),
        );

        // Observe rev2 first.
        let s1 = observe_services_record(None, &seller, ServicesFetch::Found(&rev2_bytes), now);
        let seen_rev2 = s1.next_seen.clone().expect("stored rev2");
        assert_eq!(seen_rev2.revision, rev2);

        // Exact replay of rev2 with identical bytes succeeds.
        let replay_ok = observe_services_record(
            Some(&seen_rev2),
            &seller,
            ServicesFetch::Found(&rev2_bytes),
            now,
        );
        assert!(matches!(
            replay_ok.observation,
            DeclarationObservation::Valid(_)
        ));
        assert_eq!(replay_ok.next_seen, Some(seen_rev2.clone()));

        // Same revision with different bytes fails closed (RevisionDigestMismatch).
        let mutated_rev2 = phase1_json(
            &seller,
            rev2,
            "2026-12-14T11:59:55Z",
            Some((&provider, Some("2026-12-14T11:59:55Z"))),
        );
        let mismatch = observe_services_record(
            Some(&seen_rev2),
            &seller,
            ServicesFetch::Found(&mutated_rev2),
            now,
        );
        assert_eq!(
            mismatch.observation,
            DeclarationObservation::Unreadable(UnreadableReason::RevisionDigestMismatch {
                revision: rev2,
                seen_digest: seen_rev2.digest,
                received_digest: DeclarationDigest::of_bytes(&mutated_rev2),
            })
        );
        assert_eq!(mismatch.next_seen, Some(seen_rev2.clone()));

        // Version rollback to rev1 fails closed and keeps seen_rev2.
        let rollback = observe_services_record(
            Some(&seen_rev2),
            &seller,
            ServicesFetch::Found(&rev1_bytes),
            now,
        );
        assert_eq!(
            rollback.observation,
            DeclarationObservation::Unreadable(UnreadableReason::RevisionRollback {
                seen_revision: rev2,
                received_revision: rev1,
            })
        );
        assert_eq!(rollback.next_seen, Some(seen_rev2.clone()));

        // Deletion after seen fails closed and keeps seen_rev2.
        let deleted =
            observe_services_record(Some(&seen_rev2), &seller, ServicesFetch::NotFound, now);
        assert_eq!(
            deleted.observation,
            DeclarationObservation::Unreadable(UnreadableReason::DeletedAfterSeen {
                seen_revision: rev2,
            })
        );
        assert_eq!(deleted.next_seen, Some(seen_rev2));
    }

    // -----------------------------------------------------------------------
    // 4. Stop-rule hold-admission evaluator (§3.3 + SOL9 + solo shop)
    // -----------------------------------------------------------------------

    #[test]
    fn self_hosted_solo_shop_matches_by_services_json_while_default_service_stops() {
        let seller = pk(1);
        let solo_key = pk(20);
        let default_key = pk(21);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);

        let solo_service = ServiceIdentity::new(
            Some(solo_key.clone()),
            Some(CanonicalOrigin::parse_https("https://shop.solo.example").unwrap()),
            false,
        )
        .unwrap();
        let default_service = ServiceIdentity::new(
            Some(default_key),
            Some(CanonicalOrigin::parse_https("https://api.market.example").unwrap()),
            true,
        )
        .unwrap();

        let decl_bytes = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&solo_key, Some("2026-12-14T12:00:00Z"))),
        );

        // Solo shop admits new holds (acceptsFrom == now counts as passed).
        let solo_eval = evaluate_seller_declaration(
            &solo_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&decl_bytes),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            solo_eval.new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::DeclaredProviderActive {
                revision: now_ms as u64,
                accepts_from: now,
            })
        );
        assert!(!solo_eval.next_state.is_stopped());
        assert!(solo_eval.next_state.is_fresh_at(now));

        // Default marketplace service refuses new holds and records stop.
        let default_eval = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&decl_bytes),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            default_eval.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::DifferentProvider {
                declared_provider: solo_key.clone(),
            })
        );
        assert_eq!(
            default_eval.listing_registration_decision,
            default_eval.new_hold_decision
        );
        let stop = default_eval
            .next_state
            .stop
            .as_ref()
            .expect("stop recorded");
        assert_eq!(stop.stopped_at, now);
        assert_eq!(stop.newest_revision_read, Some(now_ms as u64));
        assert_eq!(
            default_eval.next_state.seen.as_ref().map(|s| s.revision),
            Some(now_ms as u64)
        );
    }

    #[test]
    fn self_hosted_solo_shop_origin_match_and_default_service_origin_mismatch_refusal() {
        let seller = pk(1);
        let now = dt(1_797_249_600);
        let shop_record = json!({
            "name": "Solo Store",
            "transactionService": "HTTPS://Solo.Example.COM:443/v1"
        });

        let solo_service = ServiceIdentity::new(
            None,
            Some(CanonicalOrigin::parse_https("https://solo.example.com").unwrap()),
            false,
        )
        .unwrap();
        let default_service = ServiceIdentity::new(
            None,
            Some(CanonicalOrigin::parse_https("https://api.market.example").unwrap()),
            true,
        )
        .unwrap();

        // Solo shop matches normalized WHATWG origin and admits holds.
        let solo_eval = evaluate_seller_declaration(
            &solo_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&shop_record),
            now,
        );
        assert_eq!(
            solo_eval.new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::TransactionServiceOriginMatch {
                origin: CanonicalOrigin::parse_https("https://solo.example.com").unwrap(),
            })
        );
        assert!(!solo_eval.next_state.is_stopped());

        // Default service refuses under SOL9 because transactionService names another origin.
        let default_eval = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&shop_record),
            now,
        );
        assert_eq!(
            default_eval.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::DifferentOrigin {
                declared_origin: CanonicalOrigin::parse_https("https://solo.example.com").unwrap(),
            })
        );
        assert!(default_eval.next_state.is_stopped());

        // After a SOL9 refusal, a subsequent 404 on shop.json stays stopped (does not fail open).
        let later = dt(1_797_249_700);
        let after_404 = evaluate_seller_declaration(
            &default_service,
            &default_eval.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            later,
        );
        assert_eq!(
            after_404.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );
        assert_eq!(after_404.next_state.stop.as_ref().unwrap().stopped_at, now);

        // Once shop.json reads clear (transactionService removed), default service clears stop.
        let clear_shop = json!({ "name": "Solo Store" });
        let cleared = evaluate_seller_declaration(
            &default_service,
            &after_404.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&clear_shop),
            dt(1_797_249_800),
        );
        assert_eq!(
            cleared.new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::DefaultServiceFallback)
        );
        assert!(!cleared.next_state.is_stopped());
    }

    #[test]
    fn undeclared_seller_allowed_only_on_default_service_and_requires_public_origin_when_declared()
    {
        let seller = pk(1);
        let now = dt(1_797_249_600);
        let plain_shop = json!({ "name": "Plain Shop" });
        let declared_shop = json!({ "transactionService": "https://solo.example.com" });

        let default_no_origin = ServiceIdentity::new(None, None, true).unwrap();
        let non_default = ServiceIdentity::new(
            None,
            Some(CanonicalOrigin::parse_https("https://solo.example.com").unwrap()),
            false,
        )
        .unwrap();

        // No services.json, no transactionService: default service allows, non-default refuses.
        assert_eq!(
            evaluate_seller_declaration(
                &default_no_origin,
                &SellerDeclarationState::default(),
                &seller,
                ServicesFetch::NotFound,
                ShopRecordFetch::Found(&plain_shop),
                now,
            )
            .new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::DefaultServiceFallback)
        );
        assert_eq!(
            evaluate_seller_declaration(
                &non_default,
                &SellerDeclarationState::default(),
                &seller,
                ServicesFetch::NotFound,
                ShopRecordFetch::Found(&plain_shop),
                now,
            )
            .new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::NotDefaultService)
        );

        // transactionService present while PUBLIC_SERVICE_ORIGIN unset fails closed.
        assert_eq!(
            evaluate_seller_declaration(
                &default_no_origin,
                &SellerDeclarationState::default(),
                &seller,
                ServicesFetch::NotFound,
                ShopRecordFetch::Found(&declared_shop),
                now,
            )
            .new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::MissingPublicServiceOrigin)
        );
    }

    #[test]
    fn deletion_after_seen_never_falls_back_to_shop_transaction_service() {
        let seller = pk(1);
        let service_key = pk(2);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);
        let service = ServiceIdentity::new(
            Some(service_key.clone()),
            Some(CanonicalOrigin::parse_https("https://shop.solo.example").unwrap()),
            true,
        )
        .unwrap();

        let decl = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&service_key, Some("2026-12-14T12:00:00Z"))),
        );
        let active = evaluate_seller_declaration(
            &service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&decl),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert!(active.new_hold_decision.is_allowed());

        // Even if shop.json explicitly names this service's origin, deleting services.json fails closed.
        let matching_shop = json!({ "transactionService": "https://shop.solo.example" });
        let deleted = evaluate_seller_declaration(
            &service,
            &active.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&matching_shop),
            dt_ms(now_ms + 1_000),
        );
        assert_eq!(
            deleted.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::UnreadableDeclaration(
                UnreadableReason::DeletedAfterSeen {
                    seen_revision: now_ms as u64,
                }
            ))
        );
        assert!(deleted.next_state.is_stopped());
        assert_eq!(
            deleted.next_state.seen.as_ref().map(|s| s.revision),
            Some(now_ms as u64)
        );
    }

    #[test]
    fn pending_current_and_future_accepts_from_refuse_holds_but_allow_listing_registration() {
        let seller = pk(1);
        let solo_key = pk(2);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);
        let solo = ServiceIdentity::new(Some(solo_key.clone()), None, false).unwrap();

        // Write 1: current = solo_key without acceptsFrom -> handover pending.
        let write1 = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&solo_key, None)),
        );
        let pending = evaluate_seller_declaration(
            &solo,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&write1),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            pending.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::HandoverPending)
        );
        assert_eq!(
            pending.listing_registration_decision,
            HoldAdmissionDecision::Allow(AllowReason::PendingProviderRegistration {
                revision: now_ms as u64,
            })
        );
        assert_eq!(
            pending.handover_seed_decision(),
            HoldAdmissionDecision::Allow(AllowReason::PendingProviderRegistration {
                revision: now_ms as u64,
            })
        );

        // Write 2 with acceptsFrom 1 second in the future -> still refused for holds and
        // handover.seed, while listing registration uses ScheduledProviderRegistration.
        let future_ts = dt_ms(now_ms + 1_000);
        let write2 = phase1_json(
            &seller,
            (now_ms + 500) as u64,
            "2026-12-14T12:00:00.500Z",
            Some((&solo_key, Some("2026-12-14T12:00:01Z"))),
        );
        let before_start = evaluate_seller_declaration(
            &solo,
            &pending.next_state,
            &seller,
            ServicesFetch::Found(&write2),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            before_start.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::AcceptsFromInFuture {
                accepts_from: future_ts,
            })
        );
        assert_eq!(
            before_start.listing_registration_decision,
            HoldAdmissionDecision::Allow(AllowReason::ScheduledProviderRegistration {
                revision: (now_ms + 500) as u64,
                accepts_from: future_ts,
            })
        );
        assert_eq!(
            before_start.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );

        // At exact acceptsFrom instant, holds open, stop clears, and handover.seed is refused.
        let opened = evaluate_seller_declaration(
            &solo,
            &before_start.next_state,
            &seller,
            ServicesFetch::Found(&write2),
            ShopRecordFetch::NotFetched,
            future_ts,
        );
        assert_eq!(
            opened.new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::DeclaredProviderActive {
                revision: (now_ms + 500) as u64,
                accepts_from: future_ts,
            })
        );
        assert_eq!(
            opened.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );
        assert!(!opened.next_state.is_stopped());
    }

    #[test]
    fn stop_record_preserves_first_stopped_at_advances_newest_revision_and_clears_on_return() {
        let seller = pk(1);
        let service_a_key = pk(2);
        let service_b_key = pk(3);
        let service_a = ServiceIdentity::new(Some(service_a_key.clone()), None, true).unwrap();

        let t0 = 1_797_249_600_000_i64;
        // Step 1: Seller explicitly pauses at rev t0.
        let pause_bytes = phase1_json(&seller, t0 as u64, "2026-12-14T12:00:00Z", None);
        let e1 = evaluate_seller_declaration(
            &service_a,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&pause_bytes),
            ShopRecordFetch::NotFetched,
            dt_ms(t0),
        );
        assert_eq!(
            e1.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::SellerPaused)
        );
        let stop1 = e1.next_state.stop.as_ref().expect("stop1");
        assert_eq!(stop1.stopped_at, dt_ms(t0));
        assert_eq!(stop1.newest_revision_read, Some(t0 as u64));

        // Step 2: Seller issues Write 1 naming B at rev t0 + 10_000.
        // stopped_at stays t0, newest_revision_read advances to t0 + 10_000.
        let t1 = t0 + 10_000;
        let write1_bytes = phase1_json(
            &seller,
            t1 as u64,
            "2026-12-14T12:00:10Z",
            Some((&service_b_key, None)),
        );
        let e2 = evaluate_seller_declaration(
            &service_a,
            &e1.next_state,
            &seller,
            ServicesFetch::Found(&write1_bytes),
            ShopRecordFetch::NotFetched,
            dt_ms(t1),
        );
        let stop2 = e2.next_state.stop.as_ref().expect("stop2");
        assert_eq!(stop2.stopped_at, dt_ms(t0));
        assert_eq!(stop2.newest_revision_read, Some(t1 as u64));

        // Step 3: Transient homeserver outage does not lose stopped_at or newest_revision_read,
        // and clears cache freshness so the next request retries the source.
        let t2 = t1 + 5_000;
        let e3 = evaluate_seller_declaration(
            &service_a,
            &e2.next_state,
            &seller,
            ServicesFetch::Unavailable,
            ShopRecordFetch::NotFetched,
            dt_ms(t2),
        );
        let stop3 = e3.next_state.stop.as_ref().expect("stop3");
        assert_eq!(stop3.stopped_at, dt_ms(t0));
        assert_eq!(stop3.newest_revision_read, Some(t1 as u64));
        assert!(!e3.next_state.is_fresh_at(dt_ms(t2)));

        // Step 4: Seller returns to service A at rev t3 with acceptsFrom passed -> stop clears.
        let t3 = t2 + 5_000;
        let return_bytes = phase1_json(
            &seller,
            t3 as u64,
            "2026-12-14T12:00:20Z",
            Some((&service_a_key, Some("2026-12-14T12:00:20Z"))),
        );
        let e4 = evaluate_seller_declaration(
            &service_a,
            &e3.next_state,
            &seller,
            ServicesFetch::Found(&return_bytes),
            ShopRecordFetch::NotFetched,
            dt_ms(t3),
        );
        assert!(e4.new_hold_decision.is_allowed());
        assert!(!e4.next_state.is_stopped());
        assert_eq!(
            e4.next_state.seen.as_ref().map(|s| s.revision),
            Some(t3 as u64)
        );
    }

    #[test]
    fn hold_action_classification_stops_all_new_holds_and_never_stops_existing_holds() {
        let seller = pk(1);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);
        let service = ServiceIdentity::new(Some(pk(2)), None, true).unwrap();
        let paused = phase1_json(&seller, now_ms as u64, "2026-12-14T12:00:00Z", None);

        let eval = evaluate_seller_declaration(
            &service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&paused),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert!(eval.next_state.is_stopped());

        let new_hold_actions = [
            HoldAdmissionAction::CheckoutFirstHold,
            HoldAdmissionAction::AcceptOffer,
            HoldAdmissionAction::PlaceBid,
            HoldAdmissionAction::DropPurchase,
            HoldAdmissionAction::BindAfterHoldRelease,
            HoldAdmissionAction::LateCompletionReacquire,
            HoldAdmissionAction::SellerPaidResolutionReacquire,
        ];
        for action in new_hold_actions {
            assert!(action.creates_new_hold(), "{action:?}");
            assert_eq!(
                eval.decision_for(action),
                HoldAdmissionDecision::Refuse(StopReason::SellerPaused),
                "{action:?}"
            );
            assert_eq!(
                eval.next_state.check_persisted_stop(action),
                Err(StopReason::SellerPaused),
                "{action:?}"
            );
        }

        let continuation_actions = [
            HoldAdmissionAction::RearmExistingHold,
            HoldAdmissionAction::ExtendExistingHoldForReview,
            HoldAdmissionAction::AcceptedOfferCheckout,
            HoldAdmissionAction::BindOrRebindHeldOrder,
            HoldAdmissionAction::LocksLiveTaskHold,
            HoldAdmissionAction::FinishExistingOrder,
        ];
        for action in continuation_actions {
            assert!(!action.creates_new_hold(), "{action:?}");
            assert_eq!(
                eval.decision_for(action),
                HoldAdmissionDecision::Allow(AllowReason::FinishesExistingHold),
                "{action:?}"
            );
            assert_eq!(
                eval.next_state.check_persisted_stop(action),
                Ok(()),
                "{action:?}"
            );
        }
    }

    #[test]
    fn cache_freshness_enforces_exact_60_second_ttl_and_rejects_future_checked_at() {
        let base = dt(1_797_249_600);
        let state = SellerDeclarationState {
            seen: None,
            stop: None,
            last_checked_at: Some(base),
        };
        assert!(state.is_fresh_at(base));
        assert!(state.is_fresh_at(base + Duration::seconds(60)));
        assert!(!state.is_fresh_at(base + Duration::seconds(60) + Duration::milliseconds(1)));
        assert!(!state.is_fresh_at(base - Duration::milliseconds(1)));
        assert!(!SellerDeclarationState::default().is_fresh_at(base));
    }

    #[test]
    fn declaration_digest_hex_roundtrip_and_validation() {
        let digest = DeclarationDigest::of_bytes(b"services.json");
        let hex = digest.to_hex();
        assert_eq!(hex.len(), 64);
        assert_eq!(DeclarationDigest::from_hex(&hex), Ok(digest));
        assert_eq!(
            DeclarationDigest::from_hex(&hex.to_uppercase()),
            Err(DigestHexError)
        );
        assert_eq!(DeclarationDigest::from_hex("abcd"), Err(DigestHexError));

        // Serde roundtrips for persisted types.
        let seen = SeenDeclaration {
            revision: 1_797_249_600_000,
            digest,
        };
        let encoded = serde_json::to_string(&seen).expect("serializes seen");
        let decoded: SeenDeclaration = serde_json::from_str(&encoded).expect("deserializes seen");
        assert_eq!(decoded, seen);

        let origin = CanonicalOrigin::parse_https("https://Shop.Example.COM:8443/api").unwrap();
        let origin_json = serde_json::to_string(&origin).expect("serializes origin");
        assert_eq!(origin_json, r#""https://shop.example.com:8443""#);
        let decoded_origin: CanonicalOrigin =
            serde_json::from_str(&origin_json).expect("deserializes origin");
        assert_eq!(decoded_origin, origin);
    }

    #[test]
    fn rejects_non_ascii_timestamps_without_panicking_and_rejects_lowercase_z() {
        assert_eq!(parse_iso8601_with_offset("2026-12-14T12:00:0€Z"), None);
        assert_eq!(parse_iso8601_with_offset("2026-12-14T12:00:00z"), None);
        assert_eq!(parse_iso8601_with_offset("2026-12-14 12:00:00Z"), None);
        assert_eq!(parse_iso8601_with_offset("2026-12-14T12:00:00+0000"), None);
        assert_eq!(
            parse_iso8601_with_offset("2026-12-14T12:00:00.250-05:00"),
            Some(dt_ms(1_797_267_600_250))
        );
    }

    #[test]
    fn homeserver_and_shop_unavailability_fail_closed_without_marking_cache_fresh() {
        let seller = pk(1);
        let now = dt(1_797_249_600);
        let default_service = ServiceIdentity::new(
            Some(pk(2)),
            Some(CanonicalOrigin::parse_https("https://api.market.example").unwrap()),
            true,
        )
        .unwrap();
        let matching_shop = json!({ "transactionService": "https://api.market.example" });

        // services.json unavailable never falls back to shop.json even on a first read.
        let svc_unavail = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Unavailable,
            ShopRecordFetch::Found(&matching_shop),
            now,
        );
        assert_eq!(
            svc_unavail.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::UnreadableDeclaration(
                UnreadableReason::HomeserverUnavailable
            ))
        );
        assert!(svc_unavail.next_state.is_stopped());
        assert!(!svc_unavail.next_state.is_fresh_at(now));

        // services.json absent + shop.json unavailable or not fetched fails closed.
        for shop_fetch in [ShopRecordFetch::Unavailable, ShopRecordFetch::NotFetched] {
            let shop_unavail = evaluate_seller_declaration(
                &default_service,
                &SellerDeclarationState::default(),
                &seller,
                ServicesFetch::NotFound,
                shop_fetch,
                now,
            );
            assert_eq!(
                shop_unavail.new_hold_decision,
                HoldAdmissionDecision::Refuse(StopReason::ShopRecordUnavailable)
            );
            assert!(shop_unavail.next_state.is_stopped());
            assert!(!shop_unavail.next_state.is_fresh_at(now));
        }
    }

    #[test]
    fn same_revision_whitespace_mutation_is_rejected_and_phase2_write1_parses() {
        let seller = pk(1);
        let provider_a = pk(2);
        let provider_b = pk(3);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);

        // Semantically identical JSON with one extra trailing space changes raw digest.
        let compact = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&provider_a, Some("2026-12-14T12:00:00Z"))),
        );
        let mut padded = compact.clone();
        padded.push(b' ');

        let first = observe_services_record(None, &seller, ServicesFetch::Found(&compact), now);
        let seen = first.next_seen.as_ref().expect("stored");
        let second =
            observe_services_record(Some(seen), &seller, ServicesFetch::Found(&padded), now);
        assert!(matches!(
            second.observation,
            DeclarationObservation::Unreadable(UnreadableReason::RevisionDigestMismatch { .. })
        ));

        // Phase 2 Write 1: previous non-empty and pending current without acceptsFrom is valid.
        let write1_p2 = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": now_ms as u64,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": provider_a,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "acceptsUntil": "2026-12-14T12:00:00Z",
                    "generation": 1
                }],
                "current": {
                    "provider": provider_b,
                    "generation": 2
                }
            }
        }))
        .unwrap();
        let parsed = parse_services_record(&write1_p2, &seller).expect("phase 2 write 1 valid");
        assert_eq!(parsed.declaration.order.previous.len(), 1);
        assert_eq!(
            parsed
                .declaration
                .order
                .current
                .as_ref()
                .and_then(|c| c.accepts_from),
            None
        );

        // Invalid provider key rejected by ServiceIdentity::new.
        assert_eq!(
            ServiceIdentity::new(Some("not-a-pubky".to_string()), None, false),
            Err(ServiceIdentityError::InvalidProviderKey)
        );
    }

    // -----------------------------------------------------------------------
    // 5. Security & conformance regression tests (P1-1..P1-5, P2-1..P2-7)
    // -----------------------------------------------------------------------

    #[test]
    fn sol9_stop_provenance_survives_transient_outages_and_unreadable_reads_without_false_lockout()
    {
        let seller = pk(1);
        let now_ms = 1_797_249_600_000_i64;
        let default_service = ServiceIdentity::new(
            Some(pk(2)),
            Some(CanonicalOrigin::parse_https("https://api.market.example").unwrap()),
            true,
        )
        .unwrap();
        let other_shop = json!({ "transactionService": "https://solo.example.com" });

        // (A) P1-1 fail-open bypass prevention:
        // DifferentOrigin -> ServicesFetch::Unavailable -> (NotFound, NotFound) MUST stay stopped.
        let s1 = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&other_shop),
            dt_ms(now_ms),
        );
        let stop1 = s1.next_state.stop.as_ref().expect("SOL9 stop recorded");
        assert!(stop1.shop_origin_refused);
        assert_eq!(
            stop1.reason,
            StopReason::DifferentOrigin {
                declared_origin: CanonicalOrigin::parse_https("https://solo.example.com").unwrap(),
            }
        );

        // Transient homeserver outage preserves definitive stop reason and shop_origin_refused.
        let s2 = evaluate_seller_declaration(
            &default_service,
            &s1.next_state,
            &seller,
            ServicesFetch::Unavailable,
            ShopRecordFetch::NotFetched,
            dt_ms(now_ms + 1_000),
        );
        assert_eq!(
            s2.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::UnreadableDeclaration(
                UnreadableReason::HomeserverUnavailable
            ))
        );
        let stop2 = s2.next_state.stop.as_ref().expect("stop preserved");
        assert!(stop2.shop_origin_refused);
        assert_eq!(stop2.reason, stop1.reason);
        assert_eq!(stop2.stopped_at, dt_ms(now_ms));
        assert_eq!(s2.next_state.last_checked_at, None);

        // Subsequent (NotFound, NotFound) refuses with ShopRecordMissingAfterStop (never fails open).
        let s3 = evaluate_seller_declaration(
            &default_service,
            &s2.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 2_000),
        );
        assert_eq!(
            s3.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );
        assert!(s3.next_state.stop.as_ref().unwrap().shop_origin_refused);

        // Also stays sticky across Invalid services.json (leaving seen == None) and FutureRevisionSkew.
        let invalid_after_origin = evaluate_seller_declaration(
            &default_service,
            &s1.next_state,
            &seller,
            ServicesFetch::Found(b"{not-json"),
            ShopRecordFetch::NotFetched,
            dt_ms(now_ms + 1_000),
        );
        assert!(invalid_after_origin.next_state.seen.is_none());
        assert!(
            invalid_after_origin
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
        let after_invalid_404 = evaluate_seller_declaration(
            &default_service,
            &invalid_after_origin.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 2_000),
        );
        assert_eq!(
            after_invalid_404.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );

        let skew_now_ms = now_ms + 1_000;
        let skewed_bytes = phase1_json(
            &seller,
            (skew_now_ms + MAX_FUTURE_CLOCK_SKEW_MS + 1) as u64,
            "2026-12-14T12:10:02Z",
            Some((&pk(3), Some("2026-12-14T12:00:00Z"))),
        );
        let skewed_after_origin = evaluate_seller_declaration(
            &default_service,
            &s1.next_state,
            &seller,
            ServicesFetch::Found(&skewed_bytes),
            ShopRecordFetch::NotFetched,
            dt_ms(skew_now_ms),
        );
        assert!(matches!(
            skewed_after_origin.observation,
            DeclarationObservation::Unreadable(UnreadableReason::FutureRevisionSkew { .. })
        ));
        assert!(skewed_after_origin.next_state.seen.is_none());
        assert!(
            skewed_after_origin
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
        let after_skew_404 = evaluate_seller_declaration(
            &default_service,
            &skewed_after_origin.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 2_000),
        );
        assert_eq!(
            after_skew_404.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );

        // Also sticky across MalformedTransactionService and MissingPublicServiceOrigin.
        let malformed_shop = json!({ "transactionService": "http://insecure.example" });
        let malformed_eval = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&malformed_shop),
            dt_ms(now_ms),
        );
        assert!(
            malformed_eval
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
        let malformed_then_unavail = evaluate_seller_declaration(
            &default_service,
            &malformed_eval.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Unavailable,
            dt_ms(now_ms + 1_000),
        );
        assert_eq!(
            malformed_then_unavail.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordUnavailable)
        );
        assert_eq!(
            malformed_then_unavail
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .reason,
            StopReason::MalformedTransactionService(OriginError::HttpsRequired)
        );
        let malformed_then_404 = evaluate_seller_declaration(
            &default_service,
            &malformed_then_unavail.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 2_000),
        );
        assert_eq!(
            malformed_then_404.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );

        let default_no_origin = ServiceIdentity::new(None, None, true).unwrap();
        let missing_origin_eval = evaluate_seller_declaration(
            &default_no_origin,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&other_shop),
            dt_ms(now_ms),
        );
        assert!(
            missing_origin_eval
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
        let missing_origin_then_404 = evaluate_seller_declaration(
            &default_no_origin,
            &missing_origin_eval.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 1_000),
        );
        assert_eq!(
            missing_origin_then_404.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordMissingAfterStop)
        );

        // (B) P1-1 false-lockout prevention:
        // Transient ShopRecordUnavailable (or HomeserverUnavailable) on an undeclared
        // default-service seller must NOT set shop_origin_refused and must recover on 404.
        let transient_shop = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Unavailable,
            dt_ms(now_ms),
        );
        assert_eq!(
            transient_shop.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::ShopRecordUnavailable)
        );
        assert!(
            !transient_shop
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
        assert_eq!(transient_shop.next_state.last_checked_at, None);

        let recovered_default = evaluate_seller_declaration(
            &default_service,
            &transient_shop.next_state,
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            dt_ms(now_ms + 1_000),
        );
        assert_eq!(
            recovered_default.new_hold_decision,
            HoldAdmissionDecision::Allow(AllowReason::DefaultServiceFallback)
        );
        assert!(!recovered_default.next_state.is_stopped());
        assert_eq!(
            recovered_default.next_state.last_checked_at,
            Some(dt_ms(now_ms + 1_000))
        );
    }

    #[test]
    fn rejects_duplicate_json_keys_anywhere_in_services_and_shop_records() {
        let seller = pk(1);
        let provider_a = pk(2);
        let provider_b = pk(3);

        // Top-level duplicate revision (out-of-range first key would have been masked by last-key-wins).
        let dup_rev = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":99999999999999999,"revision":1000,"updatedAt":"2026-12-14T12:00:00Z"}}"#
        );
        assert_eq!(
            parse_services_record(dup_rev.as_bytes(), &seller),
            Err(ParseDeclarationError::DuplicateJsonKey)
        );

        // Escaped duplicate key (`\u0069` == `i`).
        let dup_escaped = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"revis\u0069on":1000,"updatedAt":"2026-12-14T12:00:00Z"}}"#
        );
        assert_eq!(
            parse_services_record(dup_escaped.as_bytes(), &seller),
            Err(ParseDeclarationError::DuplicateJsonKey)
        );

        // Nested duplicate `current` inside `order`.
        let dup_current = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"updatedAt":"2026-12-14T12:00:00Z","order":{{"current":{{"provider":"{provider_a}","acceptsFrom":"2026-12-14T12:00:00Z"}},"current":{{"provider":"{provider_b}","acceptsFrom":"2026-12-14T12:00:00Z"}}}}}}"#
        );
        assert_eq!(
            parse_services_record(dup_current.as_bytes(), &seller),
            Err(ParseDeclarationError::DuplicateJsonKey)
        );

        // Duplicate key inside array element (`order.previous[]`).
        let dup_in_array = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"updatedAt":"2026-12-14T12:00:00Z","order":{{"previous":[{{"provider":"{provider_a}","provider":"{provider_b}","acceptsFrom":"2026-10-01T00:00:00Z","acceptsUntil":"2026-11-01T00:00:00Z"}}]}}}}"#
        );
        assert_eq!(
            parse_services_record(dup_in_array.as_bytes(), &seller),
            Err(ParseDeclarationError::DuplicateJsonKey)
        );

        // Duplicate key inside an unknown/ignored object is still rejected.
        let dup_unknown = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"updatedAt":"2026-12-14T12:00:00Z","extra":{{"k":1,"k":2}}}}"#
        );
        assert_eq!(
            parse_services_record(dup_unknown.as_bytes(), &seller),
            Err(ParseDeclarationError::DuplicateJsonKey)
        );

        // Trailing garbage after a valid JSON object is rejected as MalformedJson.
        let trailing = format!(
            r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":1000,"updatedAt":"2026-12-14T12:00:00Z"}} trailing"#
        );
        assert_eq!(
            parse_services_record(trailing.as_bytes(), &seller),
            Err(ParseDeclarationError::MalformedJson)
        );

        // Duplicate keys in raw shop.json bytes rejected via parse_shop_transaction_service_bytes
        // and ShopRecordFetch::FoundBytes.
        let dup_shop = br#"{"transactionService":"https://other.example","transactionService":"https://this.example"}"#;
        assert_eq!(
            parse_shop_transaction_service_bytes(dup_shop),
            ShopTransactionService::Malformed(OriginError::DuplicateJsonKey)
        );
        assert_eq!(
            parse_shop_transaction_service_bytes(br#"{"name":"Solo","meta":{"a":1,"a":2}}"#),
            ShopTransactionService::Malformed(OriginError::DuplicateJsonKey)
        );
        assert_eq!(
            parse_shop_transaction_service_bytes(br#"{bad-json"#),
            ShopTransactionService::Malformed(OriginError::InvalidShopRecord)
        );
        assert_eq!(
            parse_shop_transaction_service_bytes(
                br#"{"transactionService":"https://solo.example.com/api"}"#
            ),
            ShopTransactionService::Declared(
                CanonicalOrigin::parse_https("https://solo.example.com").unwrap()
            )
        );

        let default_service = ServiceIdentity::new(
            None,
            Some(CanonicalOrigin::parse_https("https://this.example").unwrap()),
            true,
        )
        .unwrap();
        let eval_dup_shop = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::FoundBytes(dup_shop),
            dt(1_797_249_600),
        );
        assert_eq!(
            eval_dup_shop.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::MalformedTransactionService(
                OriginError::DuplicateJsonKey
            ))
        );
        assert!(
            eval_dup_shop
                .next_state
                .stop
                .as_ref()
                .unwrap()
                .shop_origin_refused
        );
    }

    #[test]
    fn canonical_origin_rejects_empty_userinfo_smuggling_unicode_whitespace_and_preserves_trailing_dot(
    ) {
        // P1-3: all empty-userinfo `@` smuggling variants rejected as CredentialsNotAllowed.
        let at_smuggling_cases = [
            "https:@shop.example.com",
            "https:/@shop.example.com",
            "https://@shop.example.com",
            "https:///@shop.example.com",
            "https://\\@shop.example.com",
            "https:\\\\@shop.example.com",
            "https://:@shop.example.com",
            "HTTPS:///@shop.example.com",
        ];
        for raw in at_smuggling_cases {
            assert_eq!(
                CanonicalOrigin::parse_https(raw),
                Err(OriginError::CredentialsNotAllowed),
                "parse_https({raw:?})"
            );
            assert_eq!(
                CanonicalOrigin::parse(raw),
                Err(OriginError::CredentialsNotAllowed),
                "parse({raw:?})"
            );
        }
        assert_eq!(
            CanonicalOrigin::parse("http:@localhost:8080"),
            Err(OriginError::CredentialsNotAllowed)
        );
        assert_eq!(
            CanonicalOrigin::parse("http://\\@localhost:8080"),
            Err(OriginError::CredentialsNotAllowed)
        );

        // Non-`@` malformed scheme-authority delimiters also rejected as InvalidUrl.
        for raw in [
            "https:shop.example.com",
            "https:/shop.example.com",
            "https:///shop.example.com",
            "https://\\shop.example.com",
            "https:\\\\shop.example.com",
        ] {
            assert_eq!(
                CanonicalOrigin::parse_https(raw),
                Err(OriginError::InvalidUrl),
                "malformed scheme delimiter {raw:?}"
            );
        }

        // `@` in path (after authority) is NOT userinfo and normalizes cleanly.
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com/@alice")
                .unwrap()
                .as_str(),
            "https://shop.example.com"
        );

        // P1-3: WHATWG ASCII space trimming only; Unicode White_Space rejected.
        assert_eq!(
            CanonicalOrigin::parse_https("  https://shop.example.com  ")
                .unwrap()
                .as_str(),
            "https://shop.example.com"
        );
        for unicode_ws in [
            "\u{00a0}https://shop.example.com",
            "\u{2003}https://shop.example.com",
            "\u{3000}https://shop.example.com",
            "https://shop.example.com\u{00a0}",
            "https://shop.example.com\u{2003}",
            "\u{00a0}",
            "\thttps://shop.example.com",
            "https://shop.example.com\r",
        ] {
            assert_eq!(
                CanonicalOrigin::parse_https(unicode_ws),
                Err(OriginError::InvalidUrl),
                "unicode/control whitespace {unicode_ws:?}"
            );
        }

        // P2-7: WHATWG preserves trailing dot on hostnames.
        assert_eq!(
            CanonicalOrigin::parse_https("https://shop.example.com.")
                .unwrap()
                .as_str(),
            "https://shop.example.com."
        );
    }

    #[test]
    fn rejects_leap_second_and_overlong_fractional_timestamps() {
        let seller = pk(1);

        // P1-4: leap seconds (`:60`) rejected.
        for bad in [
            "2026-12-14T12:00:60Z",
            "2016-12-31T23:59:60Z",
            "2016-12-31T23:59:60.500Z",
            "2016-12-31T23:59:60+00:00",
            // Empty or >9-digit fractional seconds rejected.
            "2026-12-14T12:00:00.Z",
            "2026-12-14T12:00:00.+00:00",
            "2026-12-14T12:00:00.1234567890Z",
            "2026-12-14T12:00:00.1234567890+00:00",
            "2026-12-14T12:00:00.12aZ",
            // Invalid offset bounds or trailing characters.
            "2026-12-14T12:00:00+24:00",
            "2026-12-14T12:00:00-24:00",
            "2026-12-14T12:00:00+00:60",
            "2026-12-14T12:00:00Z ",
            " 2026-12-14T12:00:00Z",
            "2023-02-29T00:00:00Z",
        ] {
            assert_eq!(parse_iso8601_with_offset(bad), None, "input={bad:?}");
        }

        // Valid 1-digit and 9-digit fractions, leap day, and `-00:00` accepted.
        let one_digit = parse_iso8601_with_offset("2026-12-14T12:00:00.5Z").expect("1-digit frac");
        assert_eq!(one_digit.nanosecond(), 500_000_000);
        let nine_digits =
            parse_iso8601_with_offset("2026-12-14T12:00:00.123456789Z").expect("9-digit frac");
        assert_eq!(nine_digits.nanosecond(), 123_456_789);
        assert!(parse_iso8601_with_offset("2024-02-29T00:00:00-00:00").is_some());
        assert!(parse_iso8601_with_offset("2026-12-14T12:00:00+23:59").is_some());

        // End-to-end rejection through parse_services_record.
        let leap_decl = phase1_json(&seller, 1_000, "2026-12-14T12:00:60Z", None);
        assert_eq!(
            parse_services_record(&leap_decl, &seller),
            Err(ParseDeclarationError::InvalidTimestamp {
                field: Cow::Borrowed("updatedAt"),
            })
        );
        let overlong_frac_decl =
            phase1_json(&seller, 1_000, "2026-12-14T12:00:00.1234567890Z", None);
        assert_eq!(
            parse_services_record(&overlong_frac_decl, &seller),
            Err(ParseDeclarationError::InvalidTimestamp {
                field: Cow::Borrowed("updatedAt"),
            })
        );
    }

    #[test]
    fn handover_seed_allowed_only_for_write1_pending_current() {
        let seller = pk(1);
        let provider_b = pk(2);
        let provider_a = pk(3);
        let now_ms = 1_797_249_600_000_i64;
        let now = dt_ms(now_ms);
        let service_b = ServiceIdentity::new(
            Some(provider_b.clone()),
            Some(CanonicalOrigin::parse_https("https://b.example").unwrap()),
            true,
        )
        .unwrap();

        // 1. Write 1 pending (acceptsFrom absent) -> handover.seed ALLOWED.
        let write1 = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&provider_b, None)),
        );
        let eval_write1 = evaluate_seller_declaration(
            &service_b,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&write1),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            eval_write1.handover_seed_decision(),
            HoldAdmissionDecision::Allow(AllowReason::PendingProviderRegistration {
                revision: now_ms as u64,
            })
        );

        // 2. Write 2 future acceptsFrom -> listing registration allowed, handover.seed REFUSED.
        let write2_future = phase1_json(
            &seller,
            (now_ms + 1_000) as u64,
            "2026-12-14T12:00:01Z",
            Some((&provider_b, Some("2026-12-14T12:00:10Z"))),
        );
        let eval_future = evaluate_seller_declaration(
            &service_b,
            &eval_write1.next_state,
            &seller,
            ServicesFetch::Found(&write2_future),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert!(eval_future.listing_registration_decision.is_allowed());
        assert_eq!(
            eval_future.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );

        // 3. Active provider -> handover.seed REFUSED.
        let eval_active = evaluate_seller_declaration(
            &service_b,
            &eval_future.next_state,
            &seller,
            ServicesFetch::Found(&write2_future),
            ShopRecordFetch::NotFetched,
            dt_ms(now_ms + 10_000),
        );
        assert!(eval_active.new_hold_decision.is_allowed());
        assert_eq!(
            eval_active.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );

        // 4. shop.json origin match & default fallback -> handover.seed REFUSED.
        let matching_shop = json!({ "transactionService": "https://b.example" });
        let eval_origin = evaluate_seller_declaration(
            &service_b,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&matching_shop),
            now,
        );
        assert!(eval_origin.listing_registration_decision.is_allowed());
        assert_eq!(
            eval_origin.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );

        let eval_default = evaluate_seller_declaration(
            &service_b,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::NotFound,
            now,
        );
        assert!(eval_default.listing_registration_decision.is_allowed());
        assert_eq!(
            eval_default.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::HandoverNotPending)
        );

        // 5. Different provider pending -> handover.seed REFUSED with DifferentProvider.
        let other_pending = phase1_json(
            &seller,
            now_ms as u64,
            "2026-12-14T12:00:00Z",
            Some((&provider_a, None)),
        );
        let eval_other = evaluate_seller_declaration(
            &service_b,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::Found(&other_pending),
            ShopRecordFetch::NotFetched,
            now,
        );
        assert_eq!(
            eval_other.handover_seed_decision(),
            HoldAdmissionDecision::Refuse(StopReason::DifferentProvider {
                declared_provider: provider_a,
            })
        );
    }

    #[test]
    fn check_persisted_stop_fails_closed_when_unchecked_and_cache_expires_at_accepts_from() {
        // P2-1: Default / unchecked state refuses all new holds, allows continuations.
        let unchecked = SellerDeclarationState::default();
        for action in [
            HoldAdmissionAction::CheckoutFirstHold,
            HoldAdmissionAction::AcceptOffer,
            HoldAdmissionAction::PlaceBid,
            HoldAdmissionAction::DropPurchase,
            HoldAdmissionAction::BindAfterHoldRelease,
            HoldAdmissionAction::LateCompletionReacquire,
            HoldAdmissionAction::SellerPaidResolutionReacquire,
        ] {
            assert_eq!(
                unchecked.check_persisted_stop(action),
                Err(StopReason::DeclarationNotChecked),
                "{action:?}"
            );
        }
        for action in [
            HoldAdmissionAction::RearmExistingHold,
            HoldAdmissionAction::ExtendExistingHoldForReview,
            HoldAdmissionAction::AcceptedOfferCheckout,
            HoldAdmissionAction::BindOrRebindHeldOrder,
            HoldAdmissionAction::LocksLiveTaskHold,
            HoldAdmissionAction::FinishExistingOrder,
        ] {
            assert_eq!(unchecked.check_persisted_stop(action), Ok(()), "{action:?}");
        }

        // Checked, non-stopped state allows new holds.
        let now = dt(1_797_249_600);
        let checked_ok = SellerDeclarationState {
            seen: None,
            stop: None,
            last_checked_at: Some(now),
        };
        assert_eq!(
            checked_ok.check_persisted_stop(HoldAdmissionAction::CheckoutFirstHold),
            Ok(())
        );

        // Stopped with last_checked_at == None reports the stop reason, not DeclarationNotChecked.
        let stopped_unfresh = SellerDeclarationState {
            seen: None,
            stop: Some(SellerStopRecord {
                stopped_at: now,
                newest_revision_read: None,
                reason: StopReason::ShopRecordUnavailable,
                shop_origin_refused: false,
            }),
            last_checked_at: None,
        };
        assert_eq!(
            stopped_unfresh.check_persisted_stop(HoldAdmissionAction::CheckoutFirstHold),
            Err(StopReason::ShopRecordUnavailable)
        );

        // P2-6: Cached AcceptsFromInFuture becomes stale immediately once now >= accepts_from.
        let accepts_from = now + Duration::seconds(5);
        let future_stop_state = SellerDeclarationState {
            seen: None,
            stop: Some(SellerStopRecord {
                stopped_at: now,
                newest_revision_read: Some(1_797_249_600_000),
                reason: StopReason::AcceptsFromInFuture { accepts_from },
                shop_origin_refused: false,
            }),
            last_checked_at: Some(now),
        };
        assert!(future_stop_state.is_fresh_at(now));
        assert!(future_stop_state.is_fresh_at(accepts_from - Duration::milliseconds(1)));
        assert!(!future_stop_state.is_fresh_at(accepts_from));
        assert!(!future_stop_state.is_fresh_at(accepts_from + Duration::seconds(1)));
    }

    #[test]
    fn error_trait_serde_roundtrip_and_invariant_preserving_deserialization() {
        use std::error::Error as StdError;

        // P2-2: UnreadableReason and StopReason implement std::error::Error with source().
        let unreadable = UnreadableReason::Invalid(ParseDeclarationError::DuplicateJsonKey);
        assert!(unreadable.source().is_some());
        let stop_unreadable = StopReason::UnreadableDeclaration(unreadable.clone());
        assert!(stop_unreadable.source().is_some());
        let stop_malformed = StopReason::MalformedTransactionService(OriginError::HttpsRequired);
        assert!(stop_malformed.source().is_some());
        assert!(StopReason::DeclarationNotChecked.source().is_none());
        assert_eq!(
            StopReason::DeclarationNotChecked.code(),
            "declaration_not_checked"
        );
        assert_eq!(
            StopReason::HandoverNotPending.code(),
            "seller_handover_not_pending"
        );
        fn propagate_stop() -> Result<(), Box<dyn StdError>> {
            SellerDeclarationState::default()
                .check_persisted_stop(HoldAdmissionAction::CheckoutFirstHold)?;
            Ok(())
        }
        assert!(propagate_stop().is_err());

        // P2-2: Lossless Serde roundtrip (both JSON string and serde_json::Value) for
        // SellerDeclarationState, SellerStopRecord, StopReason, UnreadableReason,
        // ParseDeclarationError, and OriginError.
        let now = dt(1_797_249_600);
        let digest = DeclarationDigest::of_bytes(b"services-payload");
        let reasons = [
            StopReason::DeclarationNotChecked,
            StopReason::UnreadableDeclaration(UnreadableReason::HomeserverUnavailable),
            StopReason::UnreadableDeclaration(UnreadableReason::DeletedAfterSeen {
                seen_revision: 123,
            }),
            StopReason::UnreadableDeclaration(UnreadableReason::Invalid(
                ParseDeclarationError::InvalidFieldType(Cow::Borrowed("revision")),
            )),
            StopReason::UnreadableDeclaration(UnreadableReason::FutureRevisionSkew {
                revision: 2_000_000,
                max_allowed_revision_ms: 1_900_000,
            }),
            StopReason::UnreadableDeclaration(UnreadableReason::RevisionRollback {
                seen_revision: 200,
                received_revision: 100,
            }),
            StopReason::UnreadableDeclaration(UnreadableReason::RevisionDigestMismatch {
                revision: 200,
                seen_digest: digest,
                received_digest: DeclarationDigest::of_bytes(b"mutated"),
            }),
            StopReason::SellerPaused,
            StopReason::DifferentProvider {
                declared_provider: pk(5),
            },
            StopReason::HandoverPending,
            StopReason::HandoverNotPending,
            StopReason::AcceptsFromInFuture {
                accepts_from: now + Duration::seconds(30),
            },
            StopReason::DifferentOrigin {
                declared_origin: CanonicalOrigin::parse_https("https://solo.example").unwrap(),
            },
            StopReason::MalformedTransactionService(OriginError::DuplicateJsonKey),
            StopReason::MissingPublicServiceOrigin,
            StopReason::NotDefaultService,
            StopReason::ShopRecordUnavailable,
            StopReason::ShopRecordMissingAfterStop,
        ];
        for reason in reasons {
            let state = SellerDeclarationState {
                seen: Some(SeenDeclaration {
                    revision: 1_797_249_600_000,
                    digest,
                }),
                stop: Some(SellerStopRecord {
                    stopped_at: now,
                    newest_revision_read: Some(1_797_249_600_000),
                    shop_origin_refused: reason.is_shop_origin_refusal(),
                    reason,
                }),
                last_checked_at: Some(now),
            };
            let encoded = serde_json::to_string(&state).expect("to_string");
            let decoded: SellerDeclarationState = serde_json::from_str(&encoded).expect("from_str");
            assert_eq!(decoded, state);

            let val = serde_json::to_value(&state).expect("to_value");
            let decoded_val: SellerDeclarationState =
                serde_json::from_value(val).expect("from_value");
            assert_eq!(decoded_val, state);
        }

        // P2-4: SeenDeclaration and SellerStopRecord reject invariant-violating deserialization.
        let hex = digest.to_hex();
        assert!(serde_json::from_str::<SeenDeclaration>(&format!(
            r#"{{"revision":0,"digest":"{hex}"}}"#
        ))
        .is_err());
        assert!(serde_json::from_str::<SeenDeclaration>(&format!(
            r#"{{"revision":{},"digest":"{hex}"}}"#,
            MAX_REVISION + 1
        ))
        .is_err());
        assert!(serde_json::from_str::<SeenDeclaration>(&format!(
            r#"{{"revision":{},"digest":"{hex}"}}"#,
            u64::MAX
        ))
        .is_err());
        assert!(serde_json::from_str::<SeenDeclaration>(&format!(
            r#"{{"revision":100,"digest":"{hex}","extra":true}}"#
        ))
        .is_err());
        assert!(serde_json::from_str::<SeenDeclaration>(&format!(
            r#"{{"revision":{MAX_REVISION},"digest":"{hex}"}}"#
        ))
        .is_ok());

        // SellerStopRecord rejects invalid newest_revision_read and inconsistent shop_origin_refused.
        assert!(serde_json::from_value::<SellerStopRecord>(json!({
            "stopped_at": "2026-12-14T12:00:00Z",
            "newest_revision_read": 0,
            "reason": { "kind": "seller_paused" },
            "shop_origin_refused": false
        }))
        .is_err());
        assert!(serde_json::from_value::<SellerStopRecord>(json!({
            "stopped_at": "2026-12-14T12:00:00Z",
            "newest_revision_read": MAX_REVISION + 1,
            "reason": { "kind": "seller_paused" },
            "shop_origin_refused": false
        }))
        .is_err());
        assert!(serde_json::from_value::<SellerStopRecord>(json!({
            "stopped_at": "2026-12-14T12:00:00Z",
            "newest_revision_read": null,
            "reason": {
                "kind": "different_origin",
                "detail": { "declared_origin": "https://solo.example" }
            },
            "shop_origin_refused": false
        }))
        .is_err());
    }

    #[test]
    fn rejects_scientific_notation_negative_zero_and_enforces_previous_and_signing_key_bounds() {
        let seller = pk(1);
        let provider = pk(2);

        // P2-7: scientific notation (`1e3`, `1E3`, `1e0`) and `-0` rejected for revision.
        for bad_rev in ["1e3", "1E3", "1e0", "-0"] {
            let raw = format!(
                r#"{{"schemaVersion":1,"recordType":"services","ownerPubky":"{seller}","revision":{bad_rev},"updatedAt":"2026-12-14T12:00:00Z"}}"#
            );
            assert!(
                parse_services_record(raw.as_bytes(), &seller).is_err(),
                "revision={bad_rev} must be rejected"
            );
        }

        // P2-7: order.previous 16 accepted, 17 rejected.
        let make_previous = |count: usize| -> Vec<Value> {
            (0..count)
                .map(|i| {
                    let from = dt(1_700_000_000 + (i as i64) * 3_600).to_rfc3339();
                    let until = dt(1_700_000_000 + ((i + 1) as i64) * 3_600).to_rfc3339();
                    json!({
                        "provider": provider,
                        "acceptsFrom": from,
                        "acceptsUntil": until,
                    })
                })
                .collect()
        };
        let prev_16 = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1000,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": { "previous": make_previous(MAX_PREVIOUS_ENDPOINTS) }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&prev_16, &seller)
                .expect("16 previous endpoints accepted")
                .declaration
                .order
                .previous
                .len(),
            MAX_PREVIOUS_ENDPOINTS
        );

        let prev_17 = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1000,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": { "previous": make_previous(MAX_PREVIOUS_ENDPOINTS + 1) }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&prev_17, &seller),
            Err(ParseDeclarationError::TooManyPreviousEndpoints {
                count: MAX_PREVIOUS_ENDPOINTS + 1,
                max: MAX_PREVIOUS_ENDPOINTS,
            })
        );

        // P2-7: signingKeys 0 rejected, 8 accepted, 9 rejected.
        let make_keys = |count: usize| -> Vec<Value> {
            (0..count)
                .map(|i| {
                    json!({
                        "pubky": pk(40 + i as u8),
                        "validFrom": "2026-09-01T00:00:00Z",
                    })
                })
                .collect()
        };
        for (count, expected_ok) in [(0, false), (8, true), (9, false)] {
            let bytes = serde_json::to_vec(&json!({
                "schemaVersion": 1,
                "recordType": "services",
                "ownerPubky": seller,
                "revision": 1000,
                "updatedAt": "2026-12-14T12:00:00Z",
                "order": {
                    "current": {
                        "provider": provider,
                        "acceptsFrom": "2026-12-14T12:00:00Z",
                        "signingKeys": make_keys(count)
                    }
                }
            }))
            .unwrap();
            let res = parse_services_record(&bytes, &seller);
            if expected_ok {
                assert!(res.is_ok(), "signingKeys count={count} should succeed");
            } else {
                assert_eq!(
                    res,
                    Err(ParseDeclarationError::InvalidSigningKeysCount {
                        count,
                        max: MAX_SIGNING_KEYS_PER_ENDPOINT,
                    })
                );
            }
        }

        // P2-7: signingKeys validUntil == validFrom rejected; compromisedFrom == validFrom accepted;
        // compromisedFrom < validFrom rejected.
        let eq_valid_until = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1000,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider,
                    "signingKeys": [{
                        "pubky": pk(50),
                        "validFrom": "2026-10-01T00:00:00Z",
                        "validUntil": "2026-10-01T00:00:00Z"
                    }]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&eq_valid_until, &seller),
            Err(ParseDeclarationError::SigningKeyValidUntilNotAfterFrom)
        );

        let eq_compromised = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1000,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider,
                    "signingKeys": [{
                        "pubky": pk(50),
                        "validFrom": "2026-10-01T00:00:00Z",
                        "compromisedFrom": "2026-10-01T00:00:00Z"
                    }]
                }
            }
        }))
        .unwrap();
        assert!(parse_services_record(&eq_compromised, &seller).is_ok());

        let early_compromised = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 1000,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider,
                    "signingKeys": [{
                        "pubky": pk(50),
                        "validFrom": "2026-10-01T00:00:00Z",
                        "compromisedFrom": "2026-09-30T23:59:59Z"
                    }]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&early_compromised, &seller),
            Err(ParseDeclarationError::SigningKeyCompromisedBeforeValidFrom)
        );
    }

    #[test]
    fn rejects_non_canonical_z32_signing_keys_and_enforces_byte_keyed_uniqueness() {
        let seller = pk(1);
        let provider_a = pk(2);
        let provider_b = pk(3);

        // Even-LSB key ends in `y`; flipping trailing `y` -> `b` changes only an
        // unused padding bit and decodes to the exact same 32 bytes.
        let key_a = pk(10);
        assert!(key_a.ends_with('y'));
        let mut key_a_noncanonical = key_a.clone();
        key_a_noncanonical.pop();
        key_a_noncanonical.push('b');
        assert!(is_valid_pubky(&key_a_noncanonical));
        assert_eq!(
            decode_z32_pubky_bytes(&key_a_noncanonical),
            decode_z32_pubky_bytes(&key_a)
        );
        assert_eq!(decode_canonical_pubky(&key_a), Some([10u8; 32]));
        assert_eq!(decode_canonical_pubky(&key_a_noncanonical), None);

        // Verify all 32 alphabet characters in the final position (51):
        // indices 0..16 (`0b0xxxx`) all decode to the same even-LSB 32 bytes with
        // only `'y'` canonical; indices 16..32 (`0b1xxxx`) all decode to the same
        // odd-LSB 32 bytes with only `'o'` canonical.
        let prefix = &key_a[..51];
        let mut expected_odd_bytes = [10u8; 32];
        expected_odd_bytes[31] |= 1;
        for (idx, ch) in Z_BASE_32_ALPHABET.chars().enumerate() {
            let candidate = format!("{prefix}{ch}");
            if idx < 16 {
                assert_eq!(
                    decode_z32_pubky_bytes(&candidate),
                    Some([10u8; 32]),
                    "even-LSB alias `{ch}` decodes to identical bytes"
                );
                assert_eq!(
                    decode_canonical_pubky(&candidate).is_some(),
                    ch == 'y',
                    "even-LSB trailing char `{ch}`"
                );
            } else {
                assert_eq!(
                    decode_z32_pubky_bytes(&candidate),
                    Some(expected_odd_bytes),
                    "odd-LSB alias `{ch}` decodes to identical bytes"
                );
                assert_eq!(
                    decode_canonical_pubky(&candidate).is_some(),
                    ch == 'o',
                    "odd-LSB trailing char `{ch}`"
                );
            }
        }

        // Exact review repro: provider A uses canonical `...y`, provider B uses
        // non-canonical `...b` for the same 32-byte signing key.
        let shared_noncanonical = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": provider_a,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-11-01T00:00:00Z",
                    "signingKeys": [{
                        "pubky": key_a,
                        "validFrom": "2026-09-01T00:00:00Z"
                    }]
                }],
                "current": {
                    "provider": provider_b,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "signingKeys": [{
                        "pubky": key_a_noncanonical,
                        "validFrom": "2026-10-01T00:00:00Z"
                    }]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&shared_noncanonical, &seller),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("signingKeys[].pubky"),
            })
        );

        // Same endpoint listing canonical + non-canonical spelling is rejected as InvalidPubky.
        let dup_noncanonical_same_ep = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider_a,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "signingKeys": [
                        {
                            "pubky": key_a,
                            "validFrom": "2026-09-01T00:00:00Z"
                        },
                        {
                            "pubky": key_a_noncanonical,
                            "validFrom": "2026-10-01T00:00:00Z"
                        }
                    ]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&dup_noncanonical_same_ep, &seller),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("signingKeys[].pubky"),
            })
        );

        // Same endpoint listing the canonical key twice is rejected by the byte-keyed set.
        let dup_canonical_same_ep = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": seller,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": provider_a,
                    "acceptsFrom": "2026-11-01T00:00:00Z",
                    "signingKeys": [
                        {
                            "pubky": key_a,
                            "validFrom": "2026-09-01T00:00:00Z"
                        },
                        {
                            "pubky": key_a,
                            "validFrom": "2026-10-01T00:00:00Z"
                        }
                    ]
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&dup_canonical_same_ep, &seller),
            Err(ParseDeclarationError::DuplicateSigningKeyInEndpoint {
                signing_key: key_a.clone(),
            })
        );

        // Defense in depth: even when `validate_order_invariants` is called directly
        // with aliased spellings (`...y` vs `...b`), its `[u8; 32]`-keyed provider map
        // still rejects the cross-provider collision.
        let aliased_order = OrderServiceConfig {
            previous: vec![DeclaredEndpoint {
                provider: provider_a.clone(),
                accepts_from: Some(dt(1_700_000_000)),
                accepts_until: Some(dt(1_700_003_600)),
                generation: None,
                signing_keys: Some(vec![DeclaredSigningKey {
                    pubky: key_a.clone(),
                    valid_from: dt(1_699_000_000),
                    valid_until: None,
                    compromised_from: None,
                }]),
                attestor: None,
            }],
            current: Some(DeclaredEndpoint {
                provider: provider_b,
                accepts_from: Some(dt(1_700_003_600)),
                accepts_until: None,
                generation: None,
                signing_keys: Some(vec![DeclaredSigningKey {
                    pubky: key_a_noncanonical.clone(),
                    valid_from: dt(1_699_000_000),
                    valid_until: None,
                    compromised_from: None,
                }]),
                attestor: None,
            }),
        };
        assert_eq!(
            validate_order_invariants(&aliased_order),
            Err(ParseDeclarationError::SigningKeySharedAcrossProviders {
                signing_key: key_a_noncanonical,
            })
        );
    }

    #[test]
    fn rejects_non_canonical_z32_pubky_on_all_other_validation_sites() {
        let canonical = pk(20);
        assert!(canonical.ends_with('y'));
        let mut non_canonical = canonical.clone();
        non_canonical.pop();
        non_canonical.push('b');
        let valid_other = pk(22);

        // 1. expected_owner_pubky in parse_services_record
        let valid_payload = phase1_json(&canonical, 100, "2026-12-14T12:00:00Z", None);
        assert_eq!(
            parse_services_record(&valid_payload, &non_canonical),
            Err(ParseDeclarationError::InvalidExpectedOwnerPubky)
        );

        // 2. ownerPubky in services.json
        let bad_owner_payload = phase1_json(&non_canonical, 100, "2026-12-14T12:00:00Z", None);
        assert_eq!(
            parse_services_record(&bad_owner_payload, &canonical),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("ownerPubky"),
            })
        );

        // 3. order.current.provider
        let bad_current_provider = phase1_json(
            &canonical,
            100,
            "2026-12-14T12:00:00Z",
            Some((&non_canonical, Some("2026-12-14T12:00:00Z"))),
        );
        assert_eq!(
            parse_services_record(&bad_current_provider, &canonical),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("provider"),
            })
        );

        // 4. order.previous[].provider
        let bad_prev_provider = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": canonical,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": non_canonical,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-11-01T00:00:00Z"
                }]
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&bad_prev_provider, &canonical),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("provider"),
            })
        );

        // 5. order.current.attestor & order.previous[].attestor
        let bad_current_attestor = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": canonical,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "current": {
                    "provider": valid_other,
                    "attestor": non_canonical
                }
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&bad_current_attestor, &canonical),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("attestor"),
            })
        );

        let bad_prev_attestor = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "recordType": "services",
            "ownerPubky": canonical,
            "revision": 100,
            "updatedAt": "2026-12-14T12:00:00Z",
            "order": {
                "previous": [{
                    "provider": valid_other,
                    "acceptsFrom": "2026-10-01T00:00:00Z",
                    "acceptsUntil": "2026-11-01T00:00:00Z",
                    "attestor": non_canonical
                }]
            }
        }))
        .unwrap();
        assert_eq!(
            parse_services_record(&bad_prev_attestor, &canonical),
            Err(ParseDeclarationError::InvalidPubky {
                field: Cow::Borrowed("attestor"),
            })
        );

        // 6. observe_services_record seller_pubky
        let obs = observe_services_record(
            None,
            &non_canonical,
            ServicesFetch::NotFound,
            dt(1_797_249_600),
        );
        assert_eq!(
            obs.observation,
            DeclarationObservation::Unreadable(UnreadableReason::Invalid(
                ParseDeclarationError::InvalidExpectedOwnerPubky
            ))
        );

        // 7. ServiceIdentity::new provider_key
        assert_eq!(
            ServiceIdentity::new(Some(non_canonical), None, false),
            Err(ServiceIdentityError::InvalidProviderKey)
        );
    }

    #[test]
    fn canonical_origin_rejects_idn_expanding_over_300_ascii_chars_and_roundtrips_valid_idn_stop_record(
    ) {
        let seller = pk(1);
        let now = dt(1_797_249_600);
        let default_service = ServiceIdentity::new(
            None,
            Some(CanonicalOrigin::parse_https("https://api.market.example").unwrap()),
            true,
        )
        .unwrap();

        // Exact review repro: 95-char internationalized URL expands via IDNA/punycode
        // (`ü` -> `xn--tda`) to 335 ASCII characters (`8 + 40 * 8 + 7 = 335`).
        let idn_95 = format!("https://{}example", "ü.".repeat(40));
        assert_eq!(idn_95.chars().count(), 95);
        assert_eq!(
            Url::parse(&idn_95)
                .unwrap()
                .origin()
                .ascii_serialization()
                .len(),
            335
        );
        assert_eq!(
            CanonicalOrigin::parse_https(&idn_95),
            Err(OriginError::TooLong {
                length: 335,
                max: MAX_TRANSACTION_SERVICE_URL_CHARS,
            })
        );
        assert_eq!(
            CanonicalOrigin::parse(&idn_95),
            Err(OriginError::TooLong {
                length: 335,
                max: MAX_TRANSACTION_SERVICE_URL_CHARS,
            })
        );
        assert_eq!(
            parse_shop_transaction_service(&json!({ "transactionService": idn_95 })),
            ShopTransactionService::Malformed(OriginError::TooLong {
                length: 335,
                max: MAX_TRANSACTION_SERVICE_URL_CHARS,
            })
        );

        // Evaluating a shop.json carrying the oversized IDN fails closed as
        // MalformedTransactionService and produces a round-trippable SellerStopRecord.
        let bad_shop = json!({ "transactionService": idn_95 });
        let bad_eval = evaluate_seller_declaration(
            &default_service,
            &SellerDeclarationState::default(),
            &seller,
            ServicesFetch::NotFound,
            ShopRecordFetch::Found(&bad_shop),
            now,
        );
        assert_eq!(
            bad_eval.new_hold_decision,
            HoldAdmissionDecision::Refuse(StopReason::MalformedTransactionService(
                OriginError::TooLong {
                    length: 335,
                    max: MAX_TRANSACTION_SERVICE_URL_CHARS,
                }
            ))
        );
        let bad_stop = bad_eval.next_state.stop.as_ref().expect("stop recorded");
        assert!(bad_stop.shop_origin_refused);
        let bad_stop_json = serde_json::to_string(bad_stop).expect("serializes bad stop");
        let bad_stop_rt: SellerStopRecord =
            serde_json::from_str(&bad_stop_json).expect("deserializes bad stop");
        assert_eq!(&bad_stop_rt, bad_stop);

        // Exact boundary: 300-char canonical ASCII origin accepted, 301-char rejected.
        // `https://` (8) + 36 * `xn--tda.` (288) + `a.co` (4) = 300 ASCII chars.
        let idn_300 = format!("https://{}a.co", "ü.".repeat(36));
        assert_eq!(idn_300.chars().count(), 84);
        let parsed_300 =
            CanonicalOrigin::parse_https(&idn_300).expect("exact 300-char ASCII IDN accepted");
        assert_eq!(parsed_300.as_str().len(), MAX_TRANSACTION_SERVICE_URL_CHARS);

        let idn_301 = format!("https://{}ab.co", "ü.".repeat(36));
        assert_eq!(idn_301.chars().count(), 85);
        assert_eq!(
            CanonicalOrigin::parse_https(&idn_301),
            Err(OriginError::TooLong {
                length: MAX_TRANSACTION_SERVICE_URL_CHARS + 1,
                max: MAX_TRANSACTION_SERVICE_URL_CHARS,
            })
        );

        // Valid IDNs (both typical and exact 300-char boundary) produce a DifferentOrigin
        // SellerStopRecord that round-trips losslessly through serde JSON string and Value.
        for valid_idn in ["https://bücher.example.com/store", idn_300.as_str()] {
            let expected_origin =
                CanonicalOrigin::parse_https(valid_idn).expect("valid IDN origin");
            let shop = json!({ "transactionService": valid_idn });
            let eval = evaluate_seller_declaration(
                &default_service,
                &SellerDeclarationState::default(),
                &seller,
                ServicesFetch::NotFound,
                ShopRecordFetch::Found(&shop),
                now,
            );
            assert_eq!(
                eval.new_hold_decision,
                HoldAdmissionDecision::Refuse(StopReason::DifferentOrigin {
                    declared_origin: expected_origin,
                })
            );
            let stop = eval.next_state.stop.as_ref().expect("DifferentOrigin stop");
            assert!(stop.shop_origin_refused);

            let stop_json = serde_json::to_string(stop).expect("serializes stop record");
            let stop_rt: SellerStopRecord =
                serde_json::from_str(&stop_json).expect("deserializes stop record");
            assert_eq!(&stop_rt, stop);

            let state_val = serde_json::to_value(&eval.next_state).expect("serializes state");
            let state_rt: SellerDeclarationState =
                serde_json::from_value(state_val).expect("deserializes state");
            assert_eq!(state_rt, eval.next_state);
        }
    }
}
