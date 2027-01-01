//! Stage 1 UDB-owned authentication primitives (library-free).
//!
//! This module owns the authn *interfaces* and the storage-independent logic
//! for server-side sessions, API/service keys, and hybrid external identities.
//! Session ids and API keys are never stored raw — only keyed HMAC-SHA256
//! digests; passwords use Argon2id ([`hash_password`]); TOTP secrets are
//! encrypted at rest ([`totp`]). Persistence is exclusively the Postgres-backed
//! stores (fail-closed when the pool is absent) — there are no in-memory stores.

use async_trait::async_trait;
#[cfg(feature = "redis")]
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};

use crate::backend::BackendKind;
use crate::ir::compile::CompileContext;
use crate::ir::{
    ComparisonOp, ConflictStrategy, LogicalAssignment, LogicalDelete, LogicalFilter, LogicalRecord,
    LogicalUpdate, LogicalValue, LogicalWrite,
};
use crate::runtime::security::hmac_sha256;

use crate::runtime::authz::Principal;
use crate::runtime::native_catalog::{NativeModel, native_model};

/// RFC 6238 TOTP for native MFA (enrollment, verification, secret-at-rest).
pub mod mfa_challenge;
pub(crate) mod password_cpu;
pub mod profile;
pub mod revocation;
pub mod signing_keys;
pub mod token_family;
pub mod totp;

/// How a principal authenticated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthnMethod {
    #[default]
    Unknown,
    Jwt,
    Session,
    ApiKey,
    Mtls,
    /// Dev-only header fallback (must be denied in production).
    HeaderDev,
    /// Hybrid external identity provider (OIDC/Better Auth/etc.).
    External,
    /// WebAuthn/passkey assertion verified by UDB.
    WebAuthn,
}

impl AuthnMethod {
    pub fn as_str(&self) -> &'static str {
        match self {
            AuthnMethod::Unknown => "unknown",
            AuthnMethod::Jwt => "jwt",
            AuthnMethod::Session => "session",
            AuthnMethod::ApiKey => "api_key",
            AuthnMethod::Mtls => "mtls",
            AuthnMethod::HeaderDev => "header_dev",
            AuthnMethod::External => "external",
            AuthnMethod::WebAuthn => "webauthn",
        }
    }
}

/// The result of authenticating a caller.
#[derive(Debug, Clone, Default)]
pub struct AuthnOutcome {
    pub principal: Principal,
    pub method: AuthnMethod,
    /// Opaque session id issued/used, if any (the raw value — callers must hash
    /// before persisting).
    pub session_id: String,
    pub expires_at_unix: u64,
    pub relationship_version: String,
    pub warnings: Vec<String>,
}

/// Keyed HMAC-SHA256 of a secret, hex-encoded with a `hmac-sha256:` tag.
///
/// Used to derive the stored form of session ids and API keys so a leaked
/// database cannot reverse them to usable credentials. `key` is the deployment
/// `UDB_SESSION_HASH_SECRET`. Same construction as `plan_approval::compute_signature`.
pub fn hash_secret(secret: &str, key: &[u8]) -> String {
    let mac = hmac_sha256(key, secret.as_bytes());
    let mut out = String::with_capacity("hmac-sha256:".len() + mac.len() * 2);
    out.push_str("hmac-sha256:");
    for b in mac {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub(crate) const SESSION_JTI_PREFIX: &str = "sessh_";

/// The `jti` of a token that belongs to a server-side session: the keyed hash
/// the session is stored under. The session id itself is a credential, and
/// anyone who holds a token can read its `jti`.
pub fn session_jti(session_id_hash: &str) -> String {
    let digest = session_id_hash
        .strip_prefix("hmac-sha256:")
        .unwrap_or(session_id_hash);
    format!("{SESSION_JTI_PREFIX}{digest}")
}

/// The stored session hash a token's `jti` names; `None` for a token that
/// belongs to no session. Tokens issued before 0.6.33 carry the session id.
pub fn session_hash_from_jti(jti: &str, hash_key: &[u8]) -> Option<String> {
    let jti = jti.trim();
    match jti.strip_prefix(SESSION_JTI_PREFIX) {
        Some(digest) => Some(format!("hmac-sha256:{digest}")),
        None => jti.starts_with("sess_").then(|| hash_secret(jti, hash_key)),
    }
}

/// Whether a token id names a login session or a refresh family: the ids UDB
/// gives the tokens of its own sign-ins.
pub(crate) fn is_sign_in_token_id(jti: &str) -> bool {
    jti.trim().starts_with("rtf_") || session_hash_from_jti(jti, b"").is_some()
}

/// A short, non-secret lookup prefix for an API key (the part before the dot in
/// `udbk_<prefix>.<secret>`), used to index the row without exposing the secret.
pub fn api_key_prefix(raw_key: &str) -> String {
    raw_key
        .split_once('.')
        .map(|(prefix, _)| prefix.to_string())
        .unwrap_or_else(|| raw_key.chars().take(12).collect())
}

/// Session / API-key authn configuration, read from the environment.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthnConfig {
    /// `UDB_SESSION_ENABLED` — server-side sessions on/off (default off).
    pub session_enabled: bool,
    /// `UDB_SESSION_BACKEND` — `postgres` (default) or `redis`.
    pub session_backend: String,
    /// `UDB_SESSION_TTL_SECONDS` — absolute session lifetime (default 86400).
    pub session_ttl_secs: u64,
    /// `UDB_SESSION_IDLE_TTL_SECONDS` — idle timeout (default 3600).
    pub session_idle_ttl_secs: u64,
    /// `UDB_SESSION_HEADER` — metadata header carrying the session id.
    pub session_header: String,
    /// `UDB_SESSION_COOKIE` — cookie name carrying the session id.
    pub session_cookie: String,
    /// `UDB_SESSION_HASH_SECRET` — keyed-HMAC secret for `hash_secret`. Empty
    /// disables persistence (sessions cannot be stored without a hash key).
    pub session_hash_secret: String,
    /// `UDB_API_KEY_HASH_SECRET` — keyed-HMAC secret for API keys. Falls back
    /// to `UDB_SESSION_HASH_SECRET` during Stage 1 when unset.
    pub api_key_hash_secret: String,
    /// `UDB_PASSWORD_HASH_SECRET` — keyed-HMAC secret for native passwords.
    /// Falls back to `UDB_SESSION_HASH_SECRET` during Stage 1 when unset.
    pub password_hash_secret: String,
    /// `UDB_OTP_HASH_SECRET` — keyed-HMAC secret for one-time codes. Falls back
    /// to `UDB_SESSION_HASH_SECRET` during Stage 1 when unset.
    pub otp_hash_secret: String,
    /// `UDB_OTP_TTL_SECONDS` — OTP lifetime (default 600; long enough for
    /// email/SMS delivery jitter, short enough to limit replay value).
    pub otp_ttl_secs: u64,
    /// The name an authenticator app shows for an enrolled account
    /// (`UDB_TOTP_ISSUER`). Display only: codes verify the same whatever it is.
    pub totp_issuer: String,
    /// `UDB_OTP_COOLDOWN_SECONDS` — resend cooldown hint (default 60).
    pub otp_cooldown_secs: u64,
}

// Manual `Debug` redacting the four keyed-HMAC secrets. Session/OTP timing and
// backend selection are non-secret operational settings and print normally.
impl std::fmt::Debug for AuthnConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthnConfig")
            .field("session_enabled", &self.session_enabled)
            .field("session_backend", &self.session_backend)
            .field("session_ttl_secs", &self.session_ttl_secs)
            .field("session_idle_ttl_secs", &self.session_idle_ttl_secs)
            .field("session_header", &self.session_header)
            .field("session_cookie", &self.session_cookie)
            .field("session_hash_secret", &"[redacted]")
            .field("api_key_hash_secret", &"[redacted]")
            .field("password_hash_secret", &"[redacted]")
            .field("otp_hash_secret", &"[redacted]")
            .field("otp_ttl_secs", &self.otp_ttl_secs)
            .field("totp_issuer", &self.totp_issuer)
            .field("otp_cooldown_secs", &self.otp_cooldown_secs)
            .finish()
    }
}

impl Default for AuthnConfig {
    fn default() -> Self {
        Self {
            session_enabled: false,
            session_backend: "postgres".to_string(),
            // Defaults favor a normal workday login: 24h absolute lifetime with
            // a 1h idle window. Operators can shorten both for high-risk apps.
            session_ttl_secs: 86_400,
            session_idle_ttl_secs: 3_600,
            session_header: "x-udb-session".to_string(),
            session_cookie: "udb_session".to_string(),
            session_hash_secret: String::new(),
            api_key_hash_secret: String::new(),
            password_hash_secret: String::new(),
            otp_hash_secret: String::new(),
            // OTP defaults: 10m validity and 60s resend cooldown balance
            // delivery latency against brute-force/replay exposure.
            otp_ttl_secs: 600,
            totp_issuer: "UDB".to_string(),
            otp_cooldown_secs: 60,
        }
    }
}

impl AuthnConfig {
    pub fn from_env() -> Self {
        let d = Self::default();
        let truthy = |key: &str, default: bool| {
            std::env::var(key)
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no" | "off"))
                .unwrap_or(default)
        };
        let u64_env = |key: &str, default: u64| {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(default)
        };
        let str_env = |key: &str, default: String| std::env::var(key).unwrap_or(default);
        Self {
            session_enabled: truthy("UDB_SESSION_ENABLED", d.session_enabled),
            session_backend: str_env("UDB_SESSION_BACKEND", d.session_backend),
            session_ttl_secs: u64_env("UDB_SESSION_TTL_SECONDS", d.session_ttl_secs),
            session_idle_ttl_secs: u64_env("UDB_SESSION_IDLE_TTL_SECONDS", d.session_idle_ttl_secs),
            session_header: str_env("UDB_SESSION_HEADER", d.session_header),
            session_cookie: str_env("UDB_SESSION_COOKIE", d.session_cookie),
            session_hash_secret: std::env::var("UDB_SESSION_HASH_SECRET").unwrap_or_default(),
            api_key_hash_secret: std::env::var("UDB_API_KEY_HASH_SECRET").unwrap_or_default(),
            password_hash_secret: std::env::var("UDB_PASSWORD_HASH_SECRET").unwrap_or_default(),
            otp_hash_secret: std::env::var("UDB_OTP_HASH_SECRET").unwrap_or_default(),
            otp_ttl_secs: u64_env("UDB_OTP_TTL_SECONDS", d.otp_ttl_secs),
            totp_issuer: std::env::var("UDB_TOTP_ISSUER")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .unwrap_or(d.totp_issuer),
            otp_cooldown_secs: u64_env("UDB_OTP_COOLDOWN_SECONDS", d.otp_cooldown_secs),
        }
    }

    /// Sessions can only be persisted when enabled AND a hash secret is set
    /// (raw session ids must never be stored).
    pub fn sessions_usable(&self) -> bool {
        self.session_enabled && !self.session_hash_secret.trim().is_empty()
    }

    pub fn api_key_hash_secret(&self) -> &str {
        if self.api_key_hash_secret.trim().is_empty() {
            &self.session_hash_secret
        } else {
            &self.api_key_hash_secret
        }
    }

    pub fn password_hash_secret(&self) -> &str {
        if self.password_hash_secret.trim().is_empty() {
            &self.session_hash_secret
        } else {
            &self.password_hash_secret
        }
    }

    pub fn otp_hash_secret(&self) -> &str {
        if self.otp_hash_secret.trim().is_empty() {
            &self.session_hash_secret
        } else {
            &self.otp_hash_secret
        }
    }
}

/// A server-side session record. `*_unix` are seconds; `revoked_at_unix == 0`
/// means active.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub session_id_hash: String,
    pub principal_id: String,
    pub user_id: String,
    pub service_identity: String,
    pub tenant_id: String,
    pub project_id: String,
    pub scopes: Vec<String>,
    pub roles: Vec<String>,
    pub relationship_version: String,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    pub expires_at_unix: u64,
    pub revoked_at_unix: u64,
    pub client_fingerprint: String,
}

impl SessionRecord {
    pub fn is_revoked(&self) -> bool {
        self.revoked_at_unix != 0
    }
    pub fn is_expired(&self, now_unix: u64) -> bool {
        self.expires_at_unix != 0 && now_unix >= self.expires_at_unix
    }
    pub fn is_active(&self, now_unix: u64) -> bool {
        // #202 REVERTED: the `created_at_unix <= now_unix` guard rejected
        // legitimately-validated sessions whenever the validation clock was at or
        // behind the creation instant — i.e. real clock skew (the Postgres
        // container's `NOW()` running ahead of the validating host) and the
        // logical timelines the live tests use. `created_at` is server-set, so a
        // "future" value cannot be forged without the session hash secret; the
        // guard's security value did not justify rejecting valid sessions.
        !self.is_revoked() && !self.is_expired(now_unix)
    }
    pub fn is_idle_expired(&self, now_unix: u64, idle_ttl_secs: u64) -> bool {
        idle_ttl_secs != 0
            && self.updated_at_unix != 0
            && now_unix.saturating_sub(self.updated_at_unix) > idle_ttl_secs
    }
    pub fn is_active_with_idle(&self, now_unix: u64, idle_ttl_secs: u64) -> bool {
        self.is_active(now_unix) && !self.is_idle_expired(now_unix, idle_ttl_secs)
    }
}

/// Verified identity a JWT-backed session must retain while it is validated.
/// Raw-session authentication has no prior verified identity and omits this.
#[derive(Debug, Clone)]
pub struct SessionValidationScope {
    pub principal_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub service_identity: String,
}

impl SessionValidationScope {
    fn matches(&self, record: &SessionRecord) -> bool {
        self.principal_id == record.principal_id
            && self.tenant_id == record.tenant_id
            && self.project_id == record.project_id
            && self.service_identity == record.service_identity
    }
}

/// An API/service key record. The secret is stored only as `key_hash`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApiKeyRecord {
    pub key_prefix: String,
    pub key_hash: String,
    pub name: String,
    pub description: String,
    pub principal_id: String,
    pub service_identity: String,
    pub tenant_id: String,
    pub project_id: String,
    pub scopes: Vec<String>,
    /// Typed service-account grant revision reviewed when this key was issued
    /// or explicitly updated. Stored in `metadata_json` for compatibility with
    /// the existing API-key table contract.
    pub grant_revision: i64,
    pub created_at_unix: u64,
    pub last_used_at_unix: u64,
    pub expires_at_unix: u64,
    pub revoked_at_unix: u64,
    /// Per-minute request budget (`rate_limit_per_minute` column). Consumed by
    /// the opt-in per-key DataBroker limiter to RAISE this key's budget above the
    /// tenant default. `0` = no per-key override (tenant default applies).
    pub rate_limit_per_minute: i64,
    /// Per-day request budget (`rate_limit_per_day` column). Carried for
    /// completeness/audit; `0` = no per-key override.
    pub rate_limit_per_day: i64,
    /// Set on a key that was rotated with an overlap: the successor's prefix.
    /// Such a key only runs out (`expires_at_unix`) or is revoked; it is not
    /// updated or rotated again. Stored in `metadata_json`.
    pub rotated_to: String,
}

impl ApiKeyRecord {
    pub fn is_revoked(&self) -> bool {
        self.revoked_at_unix != 0
    }
    pub fn is_expired(&self, now_unix: u64) -> bool {
        self.expires_at_unix != 0 && now_unix >= self.expires_at_unix
    }
    pub fn is_active(&self, now_unix: u64) -> bool {
        // #202 REVERTED (see SessionRecord::is_active): the `created_at_unix <=
        // now_unix` guard rejected valid keys under clock skew / logical test
        // timelines for negligible security benefit (created_at is server-set).
        !self.is_revoked() && !self.is_expired(now_unix)
    }
}

/// A hybrid external identity mapped to a UDB principal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdentityRecord {
    pub provider_id: String,
    pub external_subject: String,
    pub principal_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub claims_json: String,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    pub disabled_at_unix: u64,
}

/// Domain-owned principal category for a native user account.
///
/// This mirrors the proto `udb.core.authn.entity.v1.AccountKind` *values* but is
/// owned by the domain engine and carries no prost/proto dependency — the
/// domain must not store proto enum integers (final_task.md §7 "Move proto enum
/// conversions out of domain engines"). Discriminants match the proto integer
/// values so the adapter's i32 conversion is a 1:1 cast, but that coupling is the
/// adapter's concern, not the domain's. DB persistence uses [`AccountKind::to_db`]
/// / [`AccountKind::from_db`], not the integer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum AccountKind {
    #[default]
    Unspecified = 0,
    Person = 1,
    ServiceAccount = 2,
    Workload = 3,
    ExternalIdentity = 4,
    System = 5,
    Anonymous = 6,
}

impl AccountKind {
    /// Canonical upper-snake DB string (matches the persisted column values).
    pub fn to_db(self) -> &'static str {
        match self {
            AccountKind::Unspecified => "UNSPECIFIED",
            AccountKind::Person => "PERSON",
            AccountKind::ServiceAccount => "SERVICE_ACCOUNT",
            AccountKind::Workload => "WORKLOAD",
            AccountKind::ExternalIdentity => "EXTERNAL_IDENTITY",
            AccountKind::System => "SYSTEM",
            AccountKind::Anonymous => "ANONYMOUS",
        }
    }

    /// Parse the DB string, accepting both the bare (`"PERSON"`) and the
    /// proto-prefixed (`"ACCOUNT_KIND_PERSON"`) spellings; unknown → `Unspecified`.
    pub fn from_db(value: &str) -> Self {
        match value.strip_prefix("ACCOUNT_KIND_").unwrap_or(value) {
            "PERSON" => AccountKind::Person,
            "SERVICE_ACCOUNT" => AccountKind::ServiceAccount,
            "WORKLOAD" => AccountKind::Workload,
            "EXTERNAL_IDENTITY" => AccountKind::ExternalIdentity,
            "SYSTEM" => AccountKind::System,
            "ANONYMOUS" => AccountKind::Anonymous,
            _ => AccountKind::Unspecified,
        }
    }

    /// The raw enum integer. Equal to the proto value, but this is a plain
    /// integer accessor — the *proto* conversion lives in the service adapter.
    pub fn as_i32(self) -> i32 {
        self as i32
    }

    /// Build from a raw enum integer; unknown values map to `Unspecified`.
    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => AccountKind::Person,
            2 => AccountKind::ServiceAccount,
            3 => AccountKind::Workload,
            4 => AccountKind::ExternalIdentity,
            5 => AccountKind::System,
            6 => AccountKind::Anonymous,
            _ => AccountKind::Unspecified,
        }
    }
}

/// Domain-owned account lifecycle state for a native user account.
///
/// Mirrors the proto `udb.core.authn.entity.v1.UserStatus` values without any
/// proto dependency (see [`AccountKind`] for the rationale). DB persistence uses
/// [`AccountStatus::to_db`] / [`AccountStatus::from_db`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum AccountStatus {
    #[default]
    Unspecified = 0,
    PendingVerification = 1,
    Active = 2,
    Suspended = 3,
    Locked = 4,
    Deactivated = 5,
    /// Invited: no usable password until ResetPassword completes.
    PasswordSetupRequired = 6,
}

impl AccountStatus {
    pub fn to_db(self) -> &'static str {
        match self {
            AccountStatus::Unspecified => "UNSPECIFIED",
            AccountStatus::PendingVerification => "PENDING_VERIFICATION",
            AccountStatus::Active => "ACTIVE",
            AccountStatus::Suspended => "SUSPENDED",
            AccountStatus::Locked => "LOCKED",
            AccountStatus::Deactivated => "DEACTIVATED",
            AccountStatus::PasswordSetupRequired => "PASSWORD_SETUP_REQUIRED",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.strip_prefix("USER_STATUS_").unwrap_or(value) {
            "PENDING_VERIFICATION" => AccountStatus::PendingVerification,
            "ACTIVE" => AccountStatus::Active,
            "SUSPENDED" => AccountStatus::Suspended,
            "LOCKED" => AccountStatus::Locked,
            "DEACTIVATED" => AccountStatus::Deactivated,
            "PASSWORD_SETUP_REQUIRED" => AccountStatus::PasswordSetupRequired,
            _ => AccountStatus::Unspecified,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => AccountStatus::PendingVerification,
            2 => AccountStatus::Active,
            3 => AccountStatus::Suspended,
            4 => AccountStatus::Locked,
            5 => AccountStatus::Deactivated,
            6 => AccountStatus::PasswordSetupRequired,
            _ => AccountStatus::Unspecified,
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, AccountStatus::Active)
    }
}

/// Domain-owned one-time-password purpose.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum OtpType {
    #[default]
    Unspecified = 0,
    EmailVerification = 1,
    Login2fa = 2,
    PasswordReset = 3,
    SensitiveOperation = 4,
    PhoneVerification = 5,
    /// Passwordless sign-in code (SMS or email; also behind a magic link) (0.6.6).
    Login = 6,
    /// Proves an invitation's SMS/email channel on acceptance (0.6.6).
    Invitation = 7,
}

impl OtpType {
    pub fn to_db(self) -> &'static str {
        match self {
            OtpType::Unspecified => "UNSPECIFIED",
            OtpType::EmailVerification => "EMAIL_VERIFICATION",
            OtpType::Login2fa => "LOGIN_2FA",
            OtpType::PasswordReset => "PASSWORD_RESET",
            OtpType::SensitiveOperation => "SENSITIVE_OPERATION",
            OtpType::PhoneVerification => "PHONE_VERIFICATION",
            OtpType::Login => "LOGIN",
            OtpType::Invitation => "INVITATION",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.strip_prefix("OTP_TYPE_").unwrap_or(value) {
            "EMAIL_VERIFICATION" => OtpType::EmailVerification,
            "LOGIN_2FA" => OtpType::Login2fa,
            "PASSWORD_RESET" => OtpType::PasswordReset,
            "SENSITIVE_OPERATION" => OtpType::SensitiveOperation,
            "PHONE_VERIFICATION" => OtpType::PhoneVerification,
            "LOGIN" => OtpType::Login,
            "INVITATION" => OtpType::Invitation,
            _ => OtpType::Unspecified,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => OtpType::EmailVerification,
            2 => OtpType::Login2fa,
            3 => OtpType::PasswordReset,
            4 => OtpType::SensitiveOperation,
            5 => OtpType::PhoneVerification,
            6 => OtpType::Login,
            7 => OtpType::Invitation,
            _ => OtpType::Unspecified,
        }
    }
}

/// Domain-owned one-time-password lifecycle state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum OtpStatus {
    #[default]
    Unspecified = 0,
    Pending = 1,
    Used = 2,
    Expired = 3,
    Invalidated = 4,
}

impl OtpStatus {
    pub fn to_db(self) -> &'static str {
        match self {
            OtpStatus::Unspecified => "UNSPECIFIED",
            OtpStatus::Pending => "PENDING",
            OtpStatus::Used => "USED",
            OtpStatus::Expired => "EXPIRED",
            OtpStatus::Invalidated => "INVALIDATED",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.strip_prefix("OTP_STATUS_").unwrap_or(value) {
            "PENDING" => OtpStatus::Pending,
            "USED" => OtpStatus::Used,
            "EXPIRED" => OtpStatus::Expired,
            "INVALIDATED" => OtpStatus::Invalidated,
            _ => OtpStatus::Unspecified,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => OtpStatus::Pending,
            2 => OtpStatus::Used,
            3 => OtpStatus::Expired,
            4 => OtpStatus::Invalidated,
            _ => OtpStatus::Unspecified,
        }
    }
}

/// Domain-owned API-key lifecycle state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum ApiKeyStatus {
    #[default]
    Unspecified = 0,
    Active = 1,
    Revoked = 2,
    Expired = 3,
}

impl ApiKeyStatus {
    pub fn to_db(self) -> &'static str {
        match self {
            ApiKeyStatus::Unspecified => "UNSPECIFIED",
            ApiKeyStatus::Active => "ACTIVE",
            ApiKeyStatus::Revoked => "REVOKED",
            ApiKeyStatus::Expired => "EXPIRED",
        }
    }

    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => ApiKeyStatus::Active,
            2 => ApiKeyStatus::Revoked,
            3 => ApiKeyStatus::Expired,
            _ => ApiKeyStatus::Unspecified,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }
}

/// Native user account record stored by Stage-1 authn.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct UserRecord {
    pub user_id: String,
    pub username: String,
    pub email: String,
    pub password_hash: String,
    /// Domain-owned principal category (no proto/prost dependency). The adapter
    /// converts to/from the proto `AccountKind` enum at the service boundary.
    pub account_kind: AccountKind,
    /// Domain-owned account lifecycle state (no proto/prost dependency). The
    /// adapter converts to/from the proto `UserStatus` enum at the boundary.
    pub status: AccountStatus,
    pub tenant_id: String,
    pub full_name: String,
    pub totp_secret_hash: String,
    pub mfa_enabled: bool,
    pub failed_login_count: i32,
    pub locked_until_unix: u64,
    pub email_verified_at_unix: u64,
    pub last_login_at_unix: u64,
    pub created_by: String,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    pub deleted_at_unix: u64,
    pub deleted_by: String,
    pub project_id: String,
    pub external_provider_id: String,
    pub external_subject: String,
    pub profile_attributes_json: String,
    /// E.164 phone ('' = none) and when it was verified (0 = unverified). Read
    /// with the user; written only by the dedicated phone UPDATEs.
    pub phone: String,
    pub phone_verified_at_unix: u64,
    /// BCP 47 language of the account's messages ('' = English). Read with the
    /// user; written only by its dedicated UPDATE, never by the user upsert.
    pub locale: String,
    /// When an admin gave the account a temporary password (0 = not required).
    /// While set no sign-in issues a token. Read with the user; written only by
    /// `set_password_change_required_in_tx`, never by the user upsert.
    pub password_change_required_at_unix: u64,
    /// When the phone was confirmed as an SMS second factor (0 = no SMS
    /// factor). Read with the user; written only by `enroll_sms_factor` /
    /// `clear_sms_factor` and cleared by the phone UPDATEs, never by the user
    /// upsert. Use [`UserRecord::sms_factor_enrolled`], not this value alone.
    pub sms_mfa_enrolled_at_unix: u64,
}

impl UserRecord {
    /// Whether the account holds a usable SMS second factor: a phone that is
    /// verified now and was already verified when the factor was confirmed. A
    /// phone replaced (and re-verified) by any writer after that does not
    /// inherit the factor.
    pub fn sms_factor_enrolled(&self) -> bool {
        !self.phone.trim().is_empty()
            && self.phone_verified_at_unix > 0
            && self.sms_mfa_enrolled_at_unix >= self.phone_verified_at_unix
    }
}

/// A tenant's stored MFA policy. `allow_sms` is `None` while the tenant never
/// decided about SMS codes as a second factor.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TenantMfaPolicy {
    pub require_mfa: bool,
    pub allow_sms: Option<bool>,
}

// Manual `Debug` redacting the password verifier (`password_hash`) and the
// encrypted/hashed TOTP secret (`totp_secret_hash`). These are the same
// credential fields the outbound `user_record_to_pb` mapper blanks; here the
// guard extends to internal `{:?}` logging. Identity/audit fields print
// normally for debuggability.
impl std::fmt::Debug for UserRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserRecord")
            .field("user_id", &self.user_id)
            .field("username", &self.username)
            .field("email", &self.email)
            .field("password_hash", &"[redacted]")
            .field("account_kind", &self.account_kind)
            .field("status", &self.status)
            .field("tenant_id", &self.tenant_id)
            .field("full_name", &self.full_name)
            .field("totp_secret_hash", &"[redacted]")
            .field("mfa_enabled", &self.mfa_enabled)
            .field("failed_login_count", &self.failed_login_count)
            .field("locked_until_unix", &self.locked_until_unix)
            .field("email_verified_at_unix", &self.email_verified_at_unix)
            .field("last_login_at_unix", &self.last_login_at_unix)
            .field("created_by", &self.created_by)
            .field("created_at_unix", &self.created_at_unix)
            .field("updated_at_unix", &self.updated_at_unix)
            .field("deleted_at_unix", &self.deleted_at_unix)
            .field("deleted_by", &self.deleted_by)
            .field("project_id", &self.project_id)
            .field("external_provider_id", &self.external_provider_id)
            .field("external_subject", &self.external_subject)
            .field("profile_attributes_json", &self.profile_attributes_json)
            .field(
                "phone",
                &if self.phone.is_empty() {
                    ""
                } else {
                    "[masked]"
                },
            )
            .field("phone_verified_at_unix", &self.phone_verified_at_unix)
            .field("locale", &self.locale)
            .field(
                "password_change_required_at_unix",
                &self.password_change_required_at_unix,
            )
            .field("sms_mfa_enrolled_at_unix", &self.sms_mfa_enrolled_at_unix)
            .finish()
    }
}

/// One-time password / step-up challenge record.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OtpRecord {
    pub otp_id: String,
    pub user_id: String,
    pub otp_type: i32,
    pub code_hash: String,
    pub delivery_channel: String,
    pub delivery_address: String,
    pub status: i32,
    pub attempt_count: i32,
    pub superseded_by_id: String,
    pub expires_at_unix: u64,
    pub used_at_unix: u64,
    pub created_at_unix: u64,
    pub correlation_id: String,
    /// Tenant boundary, denormalized from the owning user. Empty when unknown
    /// (column is nullable; read tolerates NULL).
    pub tenant_id: String,
}

// Manual `Debug` redacting the one-time-code verifier (`code_hash`). The
// delivery channel/address and timing fields remain visible for debugging.
impl std::fmt::Debug for OtpRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtpRecord")
            .field("otp_id", &self.otp_id)
            .field("user_id", &self.user_id)
            .field("otp_type", &self.otp_type)
            .field("code_hash", &"[redacted]")
            .field("delivery_channel", &self.delivery_channel)
            .field("delivery_address", &self.delivery_address)
            .field("status", &self.status)
            .field("attempt_count", &self.attempt_count)
            .field("superseded_by_id", &self.superseded_by_id)
            .field("expires_at_unix", &self.expires_at_unix)
            .field("used_at_unix", &self.used_at_unix)
            .field("created_at_unix", &self.created_at_unix)
            .field("correlation_id", &self.correlation_id)
            .field("tenant_id", &self.tenant_id)
            .finish()
    }
}

// ── Authn interfaces (Postgres/Redis impls are a thin async layer) ──────────

/// Validates a caller identity into an `AuthnOutcome`. Implemented per method
/// (JWT today via `security.rs`; session/api-key/external added incrementally).
pub trait Authenticator: Send + Sync {
    /// Returns the principal for `token`/`session_id`/`api_key` material, or an
    /// error string. Async so DB-backed validators fit the same trait.
    fn authenticate(&self, outcome_hint: &AuthnMethod) -> Result<AuthnOutcome, String>;
}

/// Hybrid external identity provider: authenticates externally, then UDB maps
/// the verified subject/claims to a `Principal`. UDB still owns authorization.
pub trait IdentityProvider: Send + Sync {
    fn provider_id(&self) -> &str;
    /// Map a verified external subject + claims to a UDB principal.
    fn map_identity(&self, external_subject: &str, claims_json: &str) -> Result<Principal, String>;
}

/// Which claim names a generic external JWT/OIDC provider's token uses for the
/// fields UDB needs. Lets one adapter handle Auth0/Okta/Better-Auth/Cognito/etc.
#[derive(Debug, Clone)]
pub struct ExternalProviderConfig {
    pub provider_id: String,
    pub subject_claim: String,
    pub tenant_claim: String,
    pub project_claim: String,
    pub roles_claim: String,
    pub scopes_claim: String,
}

impl Default for ExternalProviderConfig {
    fn default() -> Self {
        Self {
            provider_id: "external".to_string(),
            subject_claim: "sub".to_string(),
            tenant_claim: "tenant_id".to_string(),
            project_claim: "project_id".to_string(),
            roles_claim: "roles".to_string(),
            scopes_claim: "scopes".to_string(),
        }
    }
}

/// Generic external JWT/OIDC identity provider. The token is assumed already
/// signature/issuer/audience-verified upstream (or by UDB's JWT path); this maps
/// its verified claims to a UDB `Principal`. **It never confers authorization** —
/// the resulting principal still goes through the UDB authz engine, so external
/// roles alone cannot bypass UDB policy.
pub struct ExternalJwtProvider {
    cfg: ExternalProviderConfig,
}

impl ExternalJwtProvider {
    pub fn new(cfg: ExternalProviderConfig) -> Self {
        Self { cfg }
    }
}

/// Extract a claim as a string (string, or number coerced to string).
fn claim_str(claims: &serde_json::Value, key: &str) -> String {
    match claims.get(key) {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(serde_json::Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

/// Extract a claim as a list of strings (JSON array, or space/comma-separated string).
fn claim_list(claims: &serde_json::Value, key: &str) -> Vec<String> {
    match claims.get(key) {
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect(),
        Some(serde_json::Value::String(s)) => s
            .split([' ', ','])
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(ToString::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

impl IdentityProvider for ExternalJwtProvider {
    fn provider_id(&self) -> &str {
        &self.cfg.provider_id
    }

    fn map_identity(&self, external_subject: &str, claims_json: &str) -> Result<Principal, String> {
        let claims: serde_json::Value =
            serde_json::from_str(claims_json).map_err(|e| format!("invalid claims json: {e}"))?;
        let subject = {
            let from_claim = claim_str(&claims, &self.cfg.subject_claim);
            if !from_claim.is_empty() {
                from_claim
            } else {
                external_subject.to_string()
            }
        };
        if subject.is_empty() {
            return Err("external token has no subject".to_string());
        }
        Ok(Principal {
            principal_id: format!("{}:{}", self.cfg.provider_id, subject),
            subject: subject.clone(),
            user_id: subject,
            service_identity: String::new(),
            tenant_id: claim_str(&claims, &self.cfg.tenant_claim),
            project_id: claim_str(&claims, &self.cfg.project_claim),
            scopes: claim_list(&claims, &self.cfg.scopes_claim),
            roles: claim_list(&claims, &self.cfg.roles_claim),
            provider_id: self.cfg.provider_id.clone(),
            auth_method: AuthnMethod::External.as_str().to_string(),
        })
    }
}

fn scopes_from_db(raw: &str) -> Vec<String> {
    raw.split([',', ' ', '\n', '\t'])
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn string_list_to_json(values: &[String]) -> String {
    serde_json::to_string(values).unwrap_or_else(|_| "[]".to_string())
}

fn string_list_from_json(raw: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(raw).unwrap_or_else(|_| scopes_from_db(raw))
}

fn json_object_or_empty(raw: &str) -> String {
    serde_json::from_str::<serde_json::Value>(raw)
        .ok()
        .filter(|value| value.is_object())
        .map(|value| value.to_string())
        .unwrap_or_else(|| "{}".to_string())
}

fn row_string(row: &sqlx::postgres::PgRow, column: &str) -> Result<String, sqlx::Error> {
    row.try_get::<Option<String>, _>(column)
        .map(|value| value.unwrap_or_default())
}

fn uuid_or_empty_as_text(model: &NativeModel, field_name: &str) -> String {
    model.text_or_empty(field_name)
}

fn otp_type_to_db(value: i32) -> &'static str {
    OtpType::from_i32(value).to_db()
}

fn otp_type_from_db(value: &str) -> i32 {
    OtpType::from_db(value).as_i32()
}

fn otp_status_to_db(value: i32) -> &'static str {
    OtpStatus::from_i32(value).to_db()
}

fn otp_status_from_db(value: &str) -> i32 {
    OtpStatus::from_db(value).as_i32()
}

fn api_key_status_to_db(status: ApiKeyStatus) -> &'static str {
    status.to_db()
}

fn session_from_row(row: &sqlx::postgres::PgRow) -> Result<SessionRecord, sqlx::Error> {
    Ok(SessionRecord {
        session_id_hash: row.try_get("session_id_hash")?,
        principal_id: row.try_get("principal_id")?,
        user_id: row.try_get("user_id")?,
        service_identity: row_string(row, "service_identity")?,
        tenant_id: row.try_get("tenant_id")?,
        project_id: row_string(row, "project_id")?,
        scopes: string_list_from_json(&row.try_get::<String, _>("scopes")?),
        roles: string_list_from_json(&row.try_get::<String, _>("roles")?),
        relationship_version: row_string(row, "relationship_version")?,
        created_at_unix: row.try_get::<i64, _>("created_at_unix")?.max(0) as u64,
        updated_at_unix: row.try_get::<i64, _>("updated_at_unix")?.max(0) as u64,
        expires_at_unix: row.try_get::<i64, _>("expires_at_unix")?.max(0) as u64,
        revoked_at_unix: row.try_get::<i64, _>("revoked_at_unix")?.max(0) as u64,
        client_fingerprint: row_string(row, "client_fingerprint")?,
    })
}

fn api_key_budget_select_clause(model: &crate::runtime::native_catalog::NativeModel) -> String {
    format!(
        "{}::bigint AS rate_limit_per_minute, {}::bigint AS rate_limit_per_day",
        model.q("rate_limit_per_minute"),
        model.q("rate_limit_per_day"),
    )
}

fn api_key_from_row(row: &sqlx::postgres::PgRow) -> Result<ApiKeyRecord, sqlx::Error> {
    Ok(ApiKeyRecord {
        key_prefix: row.try_get("key_prefix")?,
        key_hash: row.try_get("key_hash")?,
        name: row_string(row, "name")?,
        description: row_string(row, "description")?,
        principal_id: row.try_get("principal_id")?,
        service_identity: row_string(row, "service_identity")?,
        tenant_id: row_string(row, "tenant_id")?,
        project_id: row_string(row, "project_id")?,
        scopes: string_list_from_json(&row.try_get::<String, _>("scopes")?),
        grant_revision: row_string(row, "grant_revision")?
            .parse::<i64>()
            .unwrap_or_default(),
        created_at_unix: row.try_get::<i64, _>("created_at_unix")?.max(0) as u64,
        last_used_at_unix: row.try_get::<i64, _>("last_used_at_unix")?.max(0) as u64,
        expires_at_unix: row.try_get::<i64, _>("expires_at_unix")?.max(0) as u64,
        revoked_at_unix: row.try_get::<i64, _>("revoked_at_unix")?.max(0) as u64,
        rate_limit_per_minute: row.try_get("rate_limit_per_minute")?,
        rate_limit_per_day: row.try_get("rate_limit_per_day")?,
        rotated_to: row_string(row, "rotated_to")?,
    })
}

fn user_from_row(row: &sqlx::postgres::PgRow) -> Result<UserRecord, sqlx::Error> {
    Ok(UserRecord {
        user_id: row.try_get("user_id")?,
        username: row.try_get("username")?,
        email: row.try_get("email")?,
        password_hash: row.try_get("password_hash")?,
        account_kind: AccountKind::from_db(&row.try_get::<String, _>("account_kind")?),
        status: AccountStatus::from_db(&row.try_get::<String, _>("status")?),
        tenant_id: row.try_get("tenant_id")?,
        full_name: row.try_get("full_name")?,
        totp_secret_hash: row_string(row, "totp_secret_hash")?,
        mfa_enabled: row.try_get("mfa_enabled")?,
        failed_login_count: row.try_get("failed_login_count")?,
        locked_until_unix: row.try_get::<i64, _>("locked_until_unix")?.max(0) as u64,
        email_verified_at_unix: row.try_get::<i64, _>("email_verified_at_unix")?.max(0) as u64,
        last_login_at_unix: row.try_get::<i64, _>("last_login_at_unix")?.max(0) as u64,
        created_by: row.try_get("created_by")?,
        created_at_unix: row.try_get::<i64, _>("created_at_unix")?.max(0) as u64,
        updated_at_unix: row.try_get::<i64, _>("updated_at_unix")?.max(0) as u64,
        deleted_at_unix: row.try_get::<i64, _>("deleted_at_unix")?.max(0) as u64,
        deleted_by: row.try_get("deleted_by")?,
        project_id: row.try_get("project_id")?,
        external_provider_id: row.try_get("external_provider_id")?,
        external_subject: row.try_get("external_subject")?,
        profile_attributes_json: row.try_get("profile_attributes_json")?,
        phone: row_string(row, "phone")?,
        phone_verified_at_unix: row.try_get::<i64, _>("phone_verified_at_unix")?.max(0) as u64,
        locale: row_string(row, "locale")?,
        password_change_required_at_unix: row
            .try_get::<i64, _>("password_change_required_at_unix")?
            .max(0) as u64,
        sms_mfa_enrolled_at_unix: row.try_get::<i64, _>("sms_mfa_enrolled_at_unix")?.max(0) as u64,
    })
}

fn otp_from_row(row: &sqlx::postgres::PgRow) -> Result<OtpRecord, sqlx::Error> {
    Ok(OtpRecord {
        otp_id: row.try_get("otp_id")?,
        user_id: row.try_get("user_id")?,
        otp_type: otp_type_from_db(&row.try_get::<String, _>("otp_type")?),
        code_hash: row.try_get("code_hash")?,
        delivery_channel: row.try_get("delivery_channel")?,
        delivery_address: row_string(row, "delivery_address")?,
        status: otp_status_from_db(&row.try_get::<String, _>("status")?),
        attempt_count: row.try_get("attempt_count")?,
        superseded_by_id: row_string(row, "superseded_by_id")?,
        expires_at_unix: row.try_get::<i64, _>("expires_at_unix")?.max(0) as u64,
        used_at_unix: row.try_get::<i64, _>("used_at_unix")?.max(0) as u64,
        created_at_unix: row.try_get::<i64, _>("created_at_unix")?.max(0) as u64,
        correlation_id: row.try_get("correlation_id")?,
        tenant_id: row_string(row, "tenant_id")?,
    })
}

/// Server-side session persistence.
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn put(&self, record: &SessionRecord) -> Result<(), String>;
    async fn get(&self, session_id_hash: &str) -> Result<Option<SessionRecord>, String>;
    async fn revoke(&self, session_id_hash: &str, now_unix: u64) -> Result<bool, String>;
    async fn touch_last_active(&self, session_id_hash: &str, now_unix: u64) -> Result<(), String> {
        let Some(mut record) = self.get(session_id_hash).await? else {
            return Ok(());
        };
        record.updated_at_unix = now_unix;
        self.put(&record).await
    }
    /// Validate and touch through the configured adapter. Transactional stores
    /// can override this to return only the row whose activity they updated.
    /// The default preserves the existing non-Postgres adapter operations.
    async fn validate_and_touch(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        expected: Option<&SessionValidationScope>,
    ) -> Result<Option<SessionRecord>, String> {
        let Some(mut record) = self.get(session_id_hash).await? else {
            return Ok(None);
        };
        if !record.is_active_with_idle(now_unix, idle_ttl_secs)
            || expected.is_some_and(|scope| !scope.matches(&record))
        {
            return Ok(None);
        }
        self.touch_last_active(session_id_hash, now_unix).await?;
        record.updated_at_unix = now_unix;
        Ok(Some(record))
    }
    /// Move an active, not idle session's end to `expires_at_unix` and stamp its
    /// activity, in one conditional write: a session that is revoked meanwhile
    /// stays revoked. `None` when it is missing or no longer active.
    async fn extend(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        expires_at_unix: u64,
    ) -> Result<Option<SessionRecord>, String>;
    async fn revoke_all_for_principal(
        &self,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String>;
    /// Revoke a principal's sessions on an existing transaction connection, so the
    /// revoke commits atomically with the caller's other writes (audit event etc.).
    /// Default: non-atomic `revoke_all_for_principal` for non-transactional stores.
    async fn revoke_all_for_principal_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String> {
        self.revoke_all_for_principal(principal_id, now_unix).await
    }
    async fn list_for_principal(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
    ) -> Result<Vec<SessionRecord>, String>;
    async fn list_for_principal_page(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<SessionRecord>, usize), String> {
        let all = self
            .list_for_principal(principal_id, active_only, now_unix)
            .await?;
        let total = all.len();
        Ok((all.into_iter().skip(offset).take(limit).collect(), total))
    }
}

/// API/service key persistence.
#[derive(Debug)]
pub enum ApiKeyMutationError {
    Stale,
    Unsupported,
    Storage(String),
}

impl std::fmt::Display for ApiKeyMutationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale => f.write_str("API key predecessor is no longer eligible"),
            Self::Unsupported => f.write_str("scoped atomic API key mutation is unavailable"),
            Self::Storage(message) => f.write_str(message),
        }
    }
}

#[async_trait]
pub trait ApiKeyStore: Send + Sync {
    /// The exact predecessor previously resolved under the verified caller.
    /// Stores without a scoped atomic transition must not use put-then-revoke.
    async fn rotate_scoped(
        &self,
        _previous: &ApiKeyRecord,
        _new_record: ApiKeyRecord,
        _now_unix: u64,
    ) -> Result<(), ApiKeyMutationError> {
        Err(ApiKeyMutationError::Unsupported)
    }

    /// [`Self::rotate_scoped`] that lets the predecessor keep working for
    /// `overlap_secs` more instead of revoking it.
    async fn rotate_with_overlap(
        &self,
        _previous: &ApiKeyRecord,
        _new_record: ApiKeyRecord,
        _now_unix: u64,
        _overlap_secs: u64,
    ) -> Result<(), ApiKeyMutationError> {
        Err(ApiKeyMutationError::Unsupported)
    }

    async fn revoke_scoped(
        &self,
        _previous: &ApiKeyRecord,
        _now_unix: u64,
    ) -> Result<bool, ApiKeyMutationError> {
        Err(ApiKeyMutationError::Unsupported)
    }

    async fn put(&self, record: ApiKeyRecord) -> Result<(), String>;
    async fn get_by_prefix(&self, key_prefix: &str) -> Result<Option<ApiKeyRecord>, String>;
    async fn list_for_principal(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
    ) -> Result<Vec<ApiKeyRecord>, String>;
    async fn list_for_principal_page(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ApiKeyRecord>, usize), String> {
        let all = self
            .list_for_principal(principal_id, active_only, now_unix)
            .await?;
        let total = all.len();
        Ok((all.into_iter().skip(offset).take(limit).collect(), total))
    }
    async fn list_for_principal_status_page(
        &self,
        principal_id: &str,
        status: ApiKeyStatus,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ApiKeyRecord>, usize), String> {
        let mut all = self
            .list_for_principal(principal_id, false, now_unix)
            .await?;
        match status {
            ApiKeyStatus::Unspecified => {}
            ApiKeyStatus::Active => {
                all.retain(|rec| !rec.is_revoked() && !rec.is_expired(now_unix));
            }
            ApiKeyStatus::Revoked => all.retain(ApiKeyRecord::is_revoked),
            ApiKeyStatus::Expired => {
                all.retain(|rec| !rec.is_revoked() && rec.is_expired(now_unix));
            }
        }
        let total = all.len();
        Ok((all.into_iter().skip(offset).take(limit).collect(), total))
    }
    async fn revoke(&self, key_prefix: &str, now_unix: u64) -> Result<bool, String>;
    /// Best-effort `last_used_at` stamp on a successful validation. Default
    /// no-op so non-persistent/unavailable stores need not implement it; the
    /// Postgres store overrides it with an UPDATE.
    async fn touch_last_used(&self, _key_prefix: &str, _now_unix: u64) -> Result<(), String> {
        Ok(())
    }
    /// Legacy prefix entrypoint. Stores without atomic support fail closed.
    /// Callers that resolved a predecessor must use rotate_scoped instead.
    async fn rotate(
        &self,
        old_key_prefix: &str,
        new_record: ApiKeyRecord,
        now_unix: u64,
    ) -> Result<(), String> {
        let _ = (old_key_prefix, new_record, now_unix);
        Err(ApiKeyMutationError::Unsupported.to_string())
    }
}

#[async_trait]
pub trait UserStore: Send + Sync {
    async fn put_user(&self, record: UserRecord) -> Result<(), String>;

    /// Persist `record` on an existing transaction connection so it commits
    /// atomically with the caller's other writes (e.g. an audit/outbox event).
    /// Default: non-atomic `put_user` for stores without a transactional impl.
    async fn put_user_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        record: UserRecord,
    ) -> Result<(), String> {
        self.put_user(record).await
    }

    /// The backing Postgres pool when this store is Postgres-backed, so a service
    /// built from stores alone can run the multi-statement transactions the atomic
    /// paths need (e.g. `create_user`'s user+OTP+outbox-event commit) WITHOUT a
    /// separately-wired `.with_postgres()`. Default `None` for non-Postgres stores.
    fn backing_pool(&self) -> Option<PgPool> {
        None
    }
    async fn get_user_by_id(&self, user_id: &str) -> Result<Option<UserRecord>, String>;
    /// Like `get_user_by_id`, but also finds an account that was deleted: its row
    /// still holds the person's data until an erasure replaces it.
    async fn get_user_by_id_with_deleted(
        &self,
        user_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        self.get_user_by_id(user_id).await
    }
    async fn get_user_by_username(&self, username: &str) -> Result<Option<UserRecord>, String>;
    async fn get_user_by_email(&self, email: &str) -> Result<Option<UserRecord>, String>;
    async fn get_user_by_id_in_tenant(
        &self,
        user_id: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        let tenant_id = tenant_id.trim();
        if tenant_id.is_empty() {
            return Ok(None);
        }
        Ok(self
            .get_user_by_id(user_id)
            .await?
            .filter(|rec| rec.tenant_id == tenant_id))
    }
    async fn get_user_by_username_in_tenant(
        &self,
        username: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        let tenant_id = tenant_id.trim();
        if tenant_id.is_empty() {
            return Ok(None);
        }
        Ok(self
            .get_user_by_username(username)
            .await?
            .filter(|rec| rec.tenant_id == tenant_id))
    }
    async fn get_user_by_email_in_tenant(
        &self,
        email: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        let tenant_id = tenant_id.trim();
        if tenant_id.is_empty() {
            return Ok(None);
        }
        Ok(self
            .get_user_by_email(email)
            .await?
            .filter(|rec| rec.tenant_id == tenant_id))
    }
    async fn list_users(
        &self,
        tenant_id: &str,
        account_kind: AccountKind,
        status: AccountStatus,
    ) -> Result<Vec<UserRecord>, String>;
    async fn list_users_page(
        &self,
        tenant_id: &str,
        account_kind: AccountKind,
        status: AccountStatus,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<UserRecord>, usize), String> {
        let all = self.list_users(tenant_id, account_kind, status).await?;
        let total = all.len();
        Ok((all.into_iter().skip(offset).take(limit).collect(), total))
    }
    async fn delete_user(
        &self,
        user_id: &str,
        deleted_by: &str,
        now_unix: u64,
    ) -> Result<bool, String>;
    async fn put_otp(&self, record: OtpRecord) -> Result<(), String>;

    /// Persist a new OTP while atomically enforcing the per-(user, type)
    /// cooldown. `Some(ready_at)` refuses issuance without writing a row;
    /// `None` means the OTP is durable. Stores without atomic support fail
    /// closed when a cooldown is configured.
    async fn put_otp_with_cooldown(
        &self,
        record: OtpRecord,
        cooldown_secs: u64,
    ) -> Result<Option<u64>, String> {
        if cooldown_secs != 0 {
            return Err("atomic OTP cooldown is not supported by this user store".into());
        }
        self.put_otp(record).await?;
        Ok(None)
    }

    /// Persist `record` on an existing transaction connection so the OTP row
    /// commits atomically with the caller's other writes (e.g. the `create_user`
    /// upsert + its audit/outbox event). Default: non-atomic `put_otp` for stores
    /// without a transactional impl.
    async fn put_otp_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        record: OtpRecord,
    ) -> Result<(), String> {
        self.put_otp(record).await
    }
    async fn get_otp(&self, otp_id: &str) -> Result<Option<OtpRecord>, String>;
    async fn update_otp(&self, record: OtpRecord) -> Result<(), String>;
    /// Most recent OTP `created_at_unix` for (user, otp_type), used for send /
    /// resend cooldown enforcement. Default `None` (cooldown not enforced) —
    /// overridden by the Postgres store.
    async fn latest_otp_created_at(
        &self,
        _user_id: &str,
        _otp_type: i32,
    ) -> Result<Option<u64>, String> {
        Ok(None)
    }
    /// Atomically flip a PENDING OTP to USED, returning true only for the caller
    /// that won the race. Guarantees single-use even under concurrent submissions
    /// of the same otp_id. Default fails closed (no consume).
    async fn consume_otp_pending(&self, _otp_id: &str, _now_unix: u64) -> Result<bool, String> {
        Ok(false)
    }
    /// Atomically count one more guess against a PENDING OTP that still has
    /// guesses left, returning the new count. `None` means no guess is left (or
    /// the code is no longer PENDING). Taken BEFORE the code is compared, so
    /// parallel guesses cannot exceed the limit. Default fails closed.
    async fn reserve_otp_attempt(
        &self,
        _otp_id: &str,
        _max_attempts: i32,
    ) -> Result<Option<i32>, String> {
        Ok(None)
    }
    /// Replace the user's MFA recovery codes with `code_hashes` (prior codes are
    /// discarded). Default fails closed; overridden by the Postgres store.
    async fn replace_recovery_codes(
        &self,
        _user_id: &str,
        _tenant_id: &str,
        _code_hashes: &[String],
    ) -> Result<(), String> {
        Err("recovery codes require the Postgres user store".to_string())
    }
    /// Atomically consume one unused recovery code matching `code_hash` for the
    /// user, returning true on a successful single-use match. Default: no match.
    async fn consume_recovery_code(
        &self,
        _user_id: &str,
        _code_hash: &str,
        _now_unix: u64,
    ) -> Result<bool, String> {
        Ok(false)
    }
    /// Upsert the per-tenant MFA-enforcement policy. `allow_sms = None` keeps
    /// the stored SMS choice. Default fails closed.
    async fn put_mfa_policy(
        &self,
        _tenant_id: &str,
        _require_mfa: bool,
        _allow_sms: Option<bool>,
    ) -> Result<(), String> {
        Err("MFA policy requires the Postgres user store".to_string())
    }
    /// The tenant's stored MFA policy; the default (nothing required, SMS never
    /// decided) without a row. Default: no policy store.
    async fn tenant_mfa_policy(&self, _tenant_id: &str) -> Result<TenantMfaPolicy, String> {
        Ok(TenantMfaPolicy::default())
    }
    /// Whether the tenant requires MFA for password login. Default: false (no
    /// policy store) — enforcement is additive and must never fail open here.
    async fn tenant_requires_mfa(&self, _tenant_id: &str) -> Result<bool, String> {
        Ok(false)
    }
    /// Set the user's phone number (clearing any prior verification). Default
    /// fails closed; overridden by the Postgres store.
    async fn set_user_phone(&self, _user_id: &str, _phone: &str) -> Result<(), String> {
        Err("phone verification requires the Postgres user store".to_string())
    }
    /// [`Self::set_user_phone`] on the caller's transaction connection, so the
    /// number commits atomically with the user it belongs to (`CreateUser`).
    /// Default fails closed; overridden by the Postgres store.
    async fn set_user_phone_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        _user_id: &str,
        _phone: &str,
    ) -> Result<(), String> {
        Err("phone verification requires the Postgres user store".to_string())
    }
    /// Mark the user's phone number verified, only while it still is `phone`
    /// (the number the code was sent to). An already verified number keeps its
    /// first verification time. `false` = the account's phone is another number
    /// now, nothing was changed. Default fails closed.
    async fn mark_phone_verified(
        &self,
        _user_id: &str,
        _phone: &str,
        _now_unix: u64,
    ) -> Result<bool, String> {
        Err("phone verification requires the Postgres user store".to_string())
    }
    /// Make `phone` the user's SMS second factor and turn MFA on. `false` =
    /// `phone` is no longer the account's verified phone, nothing was changed.
    /// An authenticator enrolment that was started but never confirmed is
    /// dropped, so it cannot count as a second factor. Default fails closed.
    async fn enroll_sms_factor(
        &self,
        _user_id: &str,
        _phone: &str,
        _now_unix: u64,
    ) -> Result<bool, String> {
        Err("an SMS second factor requires the Postgres user store".to_string())
    }
    /// Remove the user's SMS second factor. MFA stays on only while an
    /// authenticator app or a passkey remains. Default fails closed.
    async fn clear_sms_factor(&self, _user_id: &str) -> Result<(), String> {
        Err("an SMS second factor requires the Postgres user store".to_string())
    }
    /// Set (`Some(now)`) or clear (`None`) the account's
    /// `password_change_required_at` on the caller's transaction, so it commits
    /// with the password it belongs to. Updates exactly one live row or fails.
    /// Default fails closed; overridden by the Postgres store.
    async fn set_password_change_required_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        _user_id: &str,
        _required_at_unix: Option<u64>,
    ) -> Result<(), String> {
        Err("a temporary password requires the Postgres user store".to_string())
    }
}

/// Store placeholder used when native auth is enabled without Postgres wiring.
/// It fails closed; tests/local helpers must opt in to the in-memory stores.
#[derive(Default)]
pub struct UnavailableSessionStore;

#[async_trait]
impl SessionStore for UnavailableSessionStore {
    async fn put(&self, _record: &SessionRecord) -> Result<(), String> {
        Err("Postgres session store is not configured".to_string())
    }

    async fn get(&self, _session_id_hash: &str) -> Result<Option<SessionRecord>, String> {
        Err("Postgres session store is not configured".to_string())
    }

    async fn revoke(&self, _session_id_hash: &str, _now_unix: u64) -> Result<bool, String> {
        Err("Postgres session store is not configured".to_string())
    }

    async fn extend(
        &self,
        _session_id_hash: &str,
        _now_unix: u64,
        _idle_ttl_secs: u64,
        _expires_at_unix: u64,
    ) -> Result<Option<SessionRecord>, String> {
        Err("Postgres session store is not configured".to_string())
    }

    async fn revoke_all_for_principal(
        &self,
        _principal_id: &str,
        _now_unix: u64,
    ) -> Result<usize, String> {
        Err("Postgres session store is not configured".to_string())
    }

    async fn list_for_principal(
        &self,
        _principal_id: &str,
        _active_only: bool,
        _now_unix: u64,
    ) -> Result<Vec<SessionRecord>, String> {
        Err("Postgres session store is not configured".to_string())
    }
}

/// API-key store placeholder used by production constructors without Postgres.
#[derive(Default)]
pub struct UnavailableApiKeyStore;

#[async_trait]
impl ApiKeyStore for UnavailableApiKeyStore {
    async fn put(&self, _record: ApiKeyRecord) -> Result<(), String> {
        Err("Postgres API-key store is not configured".to_string())
    }

    async fn get_by_prefix(&self, _key_prefix: &str) -> Result<Option<ApiKeyRecord>, String> {
        Err("Postgres API-key store is not configured".to_string())
    }

    async fn list_for_principal(
        &self,
        _principal_id: &str,
        _active_only: bool,
        _now_unix: u64,
    ) -> Result<Vec<ApiKeyRecord>, String> {
        Err("Postgres API-key store is not configured".to_string())
    }

    async fn revoke(&self, _key_prefix: &str, _now_unix: u64) -> Result<bool, String> {
        Err("Postgres API-key store is not configured".to_string())
    }
}

#[derive(Default)]
pub struct UnavailableUserStore;

#[async_trait]
impl UserStore for UnavailableUserStore {
    async fn put_user(&self, _record: UserRecord) -> Result<(), String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn get_user_by_id(&self, _user_id: &str) -> Result<Option<UserRecord>, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn get_user_by_username(&self, _username: &str) -> Result<Option<UserRecord>, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn get_user_by_email(&self, _email: &str) -> Result<Option<UserRecord>, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn list_users(
        &self,
        _tenant_id: &str,
        _account_kind: AccountKind,
        _status: AccountStatus,
    ) -> Result<Vec<UserRecord>, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn delete_user(
        &self,
        _user_id: &str,
        _deleted_by: &str,
        _now_unix: u64,
    ) -> Result<bool, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn put_otp(&self, _record: OtpRecord) -> Result<(), String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn get_otp(&self, _otp_id: &str) -> Result<Option<OtpRecord>, String> {
        Err("Postgres user store is not configured".to_string())
    }

    async fn update_otp(&self, _record: OtpRecord) -> Result<(), String> {
        Err("Postgres user store is not configured".to_string())
    }
}

// ── Native service catalog DDL ──────────────────────────────────────────────

/// Back-compat wrapper for older call sites. Native authn DDL is generated from
/// `proto/udb/core/authn/entity/**` through the normal UDB proto migration path.
pub fn auth_catalog_ddl(_schema: &str) -> Vec<String> {
    crate::runtime::native_catalog::native_service_catalog_ddl()
        .into_iter()
        .filter(|sql| sql.contains("udb_authn"))
        .collect()
}

fn native_compile_context() -> CompileContext<'static> {
    CompileContext::new(crate::runtime::native_catalog::native_manifest())
}

const SESSION_MSG: &str = "udb.core.authn.entity.v1.Session";
const API_KEY_MSG: &str = "udb.core.apikey.entity.v1.ApiKey";
const USER_MSG: &str = "udb.core.authn.entity.v1.User";
const OTP_MSG: &str = "udb.core.authn.entity.v1.OTP";
const RECOVERY_CODE_MSG: &str = "udb.core.authn.entity.v1.RecoveryCode";
const MFA_POLICY_MSG: &str = "udb.core.authn.entity.v1.MfaPolicy";
const WEBAUTHN_CREDENTIAL_MSG: &str = "udb.core.authn.entity.v1.WebAuthnCredential";

fn logical_ts(unix: u64) -> Result<LogicalValue, String> {
    chrono::DateTime::from_timestamp(unix as i64, 0)
        .map(LogicalValue::Timestamp)
        .ok_or_else(|| format!("unix timestamp {unix} is out of range"))
}

fn logical_ts_or_null(unix: u64) -> Result<LogicalValue, String> {
    if unix == 0 {
        Ok(LogicalValue::Null)
    } else {
        logical_ts(unix)
    }
}

fn uuid_or_null(value: &str) -> LogicalValue {
    if value.trim().is_empty() {
        LogicalValue::Null
    } else {
        LogicalValue::String(value.trim().to_string())
    }
}

fn eq(field: &str, value: LogicalValue) -> LogicalFilter {
    LogicalFilter::Comparison {
        field: field.to_string(),
        op: ComparisonOp::Eq,
        value,
    }
}

/// `SET` items that remove the SMS second factor from the user row aliased `u`
/// and keep MFA on only while an authenticator app or a passkey remains. An
/// account without an SMS factor keeps its `mfa_enabled` as it is.
fn clear_sms_factor_assignments(users: &NativeModel) -> String {
    let passkeys = native_model(WEBAUTHN_CREDENTIAL_MSG, &["user_id"]);
    format!(
        "{enrolled} = NULL, \
         {mfa} = CASE WHEN u.{enrolled} IS NULL THEN u.{mfa} \
                 ELSE u.{mfa} AND (COALESCE(u.{totp}, '') <> '' \
                      OR EXISTS (SELECT 1 FROM {passkeys} p WHERE p.{passkey_user} = u.{uid})) END, \
         {updated} = NOW()",
        enrolled = users.q("sms_mfa_enrolled_at"),
        mfa = users.q("mfa_enabled"),
        totp = users.q("totp_secret_enc"),
        passkeys = passkeys.relation,
        passkey_user = passkeys.q("user_id"),
        uid = users.q("user_id"),
        updated = users.q("updated_at"),
    )
}

/// Record `phone` on the user, clear any prior verification of it, and remove
/// the SMS second factor that was tied to the previous number.
async fn set_user_phone_on<'c, E>(
    executor: E,
    users: &NativeModel,
    user_id: &str,
    phone: &str,
) -> Result<u64, String>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query(&format!(
        "UPDATE {rel} AS u SET {phone} = $2, {verified} = NULL, {clear} WHERE u.{uid} = $1::UUID",
        rel = users.relation,
        phone = users.q("phone"),
        verified = users.q("phone_verified_at"),
        clear = clear_sms_factor_assignments(users),
        uid = users.q("user_id"),
    ))
    .bind(user_id)
    .bind(phone)
    .execute(executor)
    .await
    .map(|done| done.rows_affected())
    .map_err(|err| format!("set user phone failed: {err}"))
}

async fn execute_typed_update_on<'c, E>(executor: E, op: LogicalUpdate) -> Result<u64, String>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let ctx = native_compile_context();
    let compiled = crate::runtime::service::handlers_data::compile_logical_update_dispatch(
        &BackendKind::Postgres,
        &op,
        &ctx,
    )
    .map_err(|err| format!("compile typed authn update failed: {err}"))?;
    let spec: serde_json::Value = serde_json::from_str(&compiled.spec_json)
        .map_err(|err| format!("typed authn update JSON failed: {err}"))?;
    let sql = spec
        .get("sql")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "typed authn update did not compile to SQL".to_string())?;
    crate::runtime::core::validate_pg_mutation_sql(sql).map_err(|err| err.to_string())?;
    let mut params = crate::runtime::core::dispatch_params(&spec).map_err(|err| err.to_string())?;
    strip_nul_text_params(&mut params, "authn update");
    let param_types =
        crate::runtime::core::dispatch_param_types(&spec).map_err(|err| err.to_string())?;
    let result = crate::runtime::core::bind_typed_generic_pg_params(
        sqlx::query(sql),
        &params,
        param_types.as_deref(),
    )
    .map_err(|err| err.to_string())?
    .execute(executor)
    .await
    .map_err(|err| {
        crate::runtime::executor_utils::sqlx_error_to_tagged_string(
            "typed authn update failed",
            &err,
        )
    })?;
    Ok(result.rows_affected())
}

async fn execute_typed_write_on<'c, E>(executor: E, op: LogicalWrite) -> Result<u64, String>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let ctx = native_compile_context();
    let compiled = crate::runtime::service::handlers_data::compile_logical_write_dispatch(
        &BackendKind::Postgres,
        &op,
        &ctx,
    )
    .map_err(|err| format!("compile typed authn write failed: {err}"))?;
    let spec: serde_json::Value = serde_json::from_str(&compiled.spec_json)
        .map_err(|err| format!("typed authn write JSON failed: {err}"))?;
    let sql = spec
        .get("sql")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "typed authn write did not compile to SQL".to_string())?;
    crate::runtime::core::validate_pg_mutation_sql(sql).map_err(|err| err.to_string())?;
    let mut params = crate::runtime::core::dispatch_params(&spec).map_err(|err| err.to_string())?;
    strip_nul_text_params(&mut params, "authn write");
    let param_types =
        crate::runtime::core::dispatch_param_types(&spec).map_err(|err| err.to_string())?;
    let bound = crate::runtime::core::bind_typed_generic_pg_params(
        sqlx::query(sql),
        &params,
        param_types.as_deref(),
    )
    .map_err(|err| err.to_string())?;
    match bound.execute(executor).await {
        Ok(result) => Ok(result.rows_affected()),
        Err(err) => {
            let msg = err.to_string();
            if msg.contains("0x00") || msg.contains("invalid byte sequence") {
                // B14 DIAG: locate the NUL definitively — is it in the SQL text or a
                // specific param (and of what param_type)?
                tracing::error!(
                    sql_has_nul = sql.contains('\u{0}'),
                    "B14 DIAG typed authn write 0x00; dumping params"
                );
                for (i, p) in params.iter().enumerate() {
                    let txt = p.to_string();
                    if txt.contains('\u{0}') {
                        let pt = param_types
                            .as_ref()
                            .and_then(|t| t.get(i))
                            .cloned()
                            .unwrap_or_default();
                        tracing::error!(idx = i, ptype = %pt, "B14 DIAG param CONTAINS NUL");
                    }
                }
            }
            Err(crate::runtime::executor_utils::sqlx_error_to_tagged_string(
                "typed authn write failed",
                &err,
            ))
        }
    }
}

/// B14: A NUL byte (`0x00`) cannot exist in a Postgres `text`/`varchar`/`json`
/// value — the server rejects the whole statement with
/// `invalid byte sequence for encoding "UTF8": 0x00`. A typed authn write value
/// that carries one is upstream corruption (a binary/random value bound as text
/// instead of being hex/base64-encoded), and it can never be persisted as-is, so
/// failing the Login/Refresh hard helps nobody. Strip the NUL(s) so the
/// credential/session write succeeds, and warn so the un-encoded source field can
/// be found and fixed at the root. Operates on the JSON params just before binding,
/// the single chokepoint shared by every typed authn write/update.
fn strip_nul_text_params(params: &mut [serde_json::Value], op: &str) {
    let mut stripped = 0usize;
    for param in params.iter_mut() {
        stripped += strip_nul_in_json(param);
    }
    if stripped > 0 {
        tracing::warn!(
            op = %op,
            stripped,
            "typed {op}: stripped NUL byte(s) from text param(s) (B14) — an upstream \
             authn field is binding un-encoded binary as text; encode it (hex/base64) \
             or store it as bytea at the source"
        );
    }
}

/// Recursively strip NUL (`\u{0}`) bytes from every string anywhere in a JSON
/// param — top-level strings, array elements, and object values alike — and
/// return how many strings were rewritten. A NUL can never be stored in a
/// Postgres `text`/`varchar`/`text[]` value, so this is always safe; it just
/// turns a hard write failure into a successful one. (See [`strip_nul_text_params`].)
fn strip_nul_in_json(value: &mut serde_json::Value) -> usize {
    match value {
        serde_json::Value::String(text) => {
            if text.contains('\u{0}') {
                *text = text.replace('\u{0}', "");
                1
            } else {
                0
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().map(strip_nul_in_json).sum(),
        serde_json::Value::Object(map) => map.values_mut().map(strip_nul_in_json).sum(),
        _ => 0,
    }
}

async fn execute_typed_write(pool: &PgPool, op: LogicalWrite) -> Result<u64, String> {
    execute_typed_write_on(pool, op).await
}

async fn execute_typed_delete_on<'c, E>(executor: E, op: LogicalDelete) -> Result<u64, String>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let ctx = native_compile_context();
    let compiled = crate::runtime::service::handlers_data::compile_logical_delete_dispatch(
        &BackendKind::Postgres,
        &op,
        &ctx,
    )
    .map_err(|err| format!("compile typed authn delete failed: {err}"))?;
    let spec: serde_json::Value = serde_json::from_str(&compiled.spec_json)
        .map_err(|err| format!("typed authn delete JSON failed: {err}"))?;
    let sql = spec
        .get("sql")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "typed authn delete did not compile to SQL".to_string())?;
    crate::runtime::core::validate_pg_mutation_sql(sql).map_err(|err| err.to_string())?;
    let params = crate::runtime::core::dispatch_params(&spec).map_err(|err| err.to_string())?;
    let param_types =
        crate::runtime::core::dispatch_param_types(&spec).map_err(|err| err.to_string())?;
    let result = crate::runtime::core::bind_typed_generic_pg_params(
        sqlx::query(sql),
        &params,
        param_types.as_deref(),
    )
    .map_err(|err| err.to_string())?
    .execute(executor)
    .await
    .map_err(|err| format!("typed authn delete failed: {err}"))?;
    Ok(result.rows_affected())
}

/// Postgres-backed session store for native auth serving.
pub struct PostgresSessionStore {
    pool: PgPool,
    model: NativeModel,
}

impl PostgresSessionStore {
    pub fn new(pool: PgPool, schema: impl Into<String>) -> Self {
        let _ = schema.into();
        Self {
            pool,
            model: native_model(
                "udb.core.authn.entity.v1.Session",
                &[
                    "session_id",
                    "user_id",
                    "session_type",
                    "session_token_lookup",
                    "session_token_hash",
                    "device_type",
                    "device_name",
                    "is_active",
                    "expires_at",
                    "last_active_at",
                    "created_at",
                    "tenant_id",
                    "project_id",
                    "principal_id",
                    "auth_method",
                    "scopes_json",
                    "metadata_json",
                    "revoke_reason",
                ],
            ),
        }
    }

    fn relation(&self) -> String {
        self.model.relation.clone()
    }

    fn record_projection(&self) -> String {
        let m = &self.model;
        let session_token_lookup = m.q("session_token_lookup");
        let principal_id_select = m.select("principal_id");
        let user_id_select = m.text("user_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let tenant_id_select = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let roles = m.json_coalesce_as("metadata_json", "roles", "[]", "roles");
        let relationship_version = m.json_get_as(
            "metadata_json",
            "relationship_version",
            "relationship_version",
        );
        let client_fingerprint =
            m.json_get_as("metadata_json", "client_fingerprint", "client_fingerprint");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let updated_at_unix = m.timestamp_unix_as("last_active_at", "updated_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let is_active = m.q("is_active");
        let last_active_at = m.q("last_active_at");
        format!(
            "{session_token_lookup} AS session_id_hash, {principal_id_select}, {user_id_select}, {service_identity}, {tenant_id_select}, {project_id}, {scopes}, \
             {roles}, {relationship_version}, {client_fingerprint}, \
             {created_at_unix}, {updated_at_unix}, {expires_at_unix}, \
             CASE WHEN {is_active} THEN 0 ELSE COALESCE(EXTRACT(EPOCH FROM {last_active_at})::BIGINT, 1) END AS revoked_at_unix"
        )
    }
}

impl PostgresSessionStore {
    /// `revoke_all_for_principal` over any executor — `&self.pool` for a standalone
    /// revoke, or a `&mut PgConnection` so it commits in the caller's transaction.
    pub(crate) async fn revoke_all_for_principal_on<'c, E>(
        &self,
        executor: E,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String>
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "is_active".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::Bool(false),
            },
        );
        assignments.insert(
            "last_active_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        assignments.insert(
            "revoke_reason".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String("principal_revoke".to_string()),
            },
        );
        execute_typed_update_on(
            executor,
            LogicalUpdate {
                message_type: SESSION_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq(
                        "principal_id",
                        LogicalValue::String(principal_id.to_string()),
                    ),
                    eq("is_active", LogicalValue::Bool(true)),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await
        .map(|rows| rows as usize)
    }
}

#[async_trait]
impl SessionStore for PostgresSessionStore {
    async fn put(&self, record: &SessionRecord) -> Result<(), String> {
        let rel = self.relation();
        let m = &self.model;
        let session_id = m.q("session_id");
        let principal_id = m.q("principal_id");
        let user_id = m.q("user_id");
        let tenant_id = m.q("tenant_id");
        let project_id = m.q("project_id");
        let scopes_json = m.q("scopes_json");
        let metadata_json_col = m.q("metadata_json");
        let last_active_at = m.q("last_active_at");
        let expires_at = m.q("expires_at");
        let is_active = m.q("is_active");
        let revoke_reason = m.q("revoke_reason");
        let session_type = m.q("session_type");
        let session_token_lookup = m.q("session_token_lookup");
        let session_token_hash = m.q("session_token_hash");
        let device_type = m.q("device_type");
        let device_name = m.q("device_name");
        let auth_method = m.q("auth_method");
        let metadata_json = serde_json::json!({
            "roles": record.roles,
            "relationship_version": record.relationship_version,
            "client_fingerprint": record.client_fingerprint,
            "service_identity": record.service_identity,
        })
        .to_string();
        // `device_name` is only a label in a VARCHAR(150) column: a long user
        // agent must not fail the sign-in. `metadata_json` keeps the whole
        // fingerprint, and that is the copy read back.
        sqlx::query(&format!(
            "WITH updated AS ( \
               UPDATE {rel} SET {principal_id} = $2, {user_id} = $3::UUID, {tenant_id} = $4, {project_id} = $5, {scopes_json} = $6::JSONB, \
                 {metadata_json_col} = $7::JSONB, {last_active_at} = to_timestamp($9::DOUBLE PRECISION), \
                 {expires_at} = to_timestamp($10::DOUBLE PRECISION), {is_active} = ($11::BIGINT = 0), \
                 {revoke_reason} = CASE WHEN $11::BIGINT > 0 THEN 'revoked' ELSE '' END \
               WHERE {session_token_lookup} = $1 RETURNING {session_id} \
             ) \
             INSERT INTO {rel} \
               ({user_id}, {session_type}, {session_token_lookup}, {session_token_hash}, {device_type}, {device_name}, {is_active}, {expires_at}, {last_active_at}, {tenant_id}, {project_id}, {principal_id}, {auth_method}, {scopes_json}, {metadata_json_col}) \
             SELECT $3::UUID, 'SERVER_SIDE', $1, $1, 'API', LEFT($8::TEXT, 150), ($11::BIGINT = 0), to_timestamp($10::DOUBLE PRECISION), \
                    to_timestamp($9::DOUBLE PRECISION), $4, $5, $2, 'session', $6::JSONB, $7::JSONB \
             WHERE NOT EXISTS (SELECT 1 FROM updated)"
        ))
        .bind(&record.session_id_hash)
        .bind(&record.principal_id)
        .bind(&record.user_id)
        .bind(&record.tenant_id)
        .bind(&record.project_id)
        .bind(string_list_to_json(&record.scopes))
        .bind(metadata_json)
        .bind(&record.client_fingerprint)
        .bind(record.updated_at_unix as i64)
        .bind(record.expires_at_unix as i64)
        .bind(record.revoked_at_unix as i64)
        .execute(&self.pool)
        .await
        .map_err(|err| format!("put session failed: {err}"))?;
        Ok(())
    }

    async fn get(&self, session_id_hash: &str) -> Result<Option<SessionRecord>, String> {
        let rel = self.relation();
        let m = &self.model;
        let session_token_lookup = m.q("session_token_lookup");
        let projection = self.record_projection();
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {session_token_lookup} = $1"
        ))
        .bind(session_id_hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get session failed: {err}"))?;
        row.as_ref()
            .map(session_from_row)
            .transpose()
            .map_err(|err| format!("decode session failed: {err}"))
    }

    async fn extend(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        expires_at_unix: u64,
    ) -> Result<Option<SessionRecord>, String> {
        let m = &self.model;
        let last_active = m.q("last_active_at");
        let expires = m.q("expires_at");
        // The boundaries `validate_and_touch` checks.
        let expires_epoch =
            format!("GREATEST(COALESCE(EXTRACT(EPOCH FROM {expires})::BIGINT, 0), 0)");
        let active_epoch =
            format!("GREATEST(COALESCE(EXTRACT(EPOCH FROM {last_active})::BIGINT, 0), 0)");
        let row = sqlx::query(&format!(
            "UPDATE {rel} SET {last_active} = to_timestamp($2::BIGINT::DOUBLE PRECISION), \
                    {expires} = to_timestamp($4::BIGINT::DOUBLE PRECISION) \
             WHERE {token} = $1 AND {is_active} \
               AND ({expires_epoch} = 0 OR $2::BIGINT < {expires_epoch}) \
               AND ($3::BIGINT = 0 OR {active_epoch} = 0 \
                    OR $2::BIGINT - {active_epoch} <= $3::BIGINT) \
             RETURNING {projection}",
            rel = self.relation(),
            token = m.q("session_token_lookup"),
            is_active = m.q("is_active"),
            projection = self.record_projection(),
        ))
        .bind(session_id_hash)
        .bind(i64::try_from(now_unix).unwrap_or(i64::MAX))
        .bind(i64::try_from(idle_ttl_secs).unwrap_or(i64::MAX))
        .bind(i64::try_from(expires_at_unix).unwrap_or(i64::MAX))
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("extend session failed: {err}"))?;
        row.as_ref()
            .map(session_from_row)
            .transpose()
            .map_err(|err| format!("decode extended session failed: {err}"))
    }

    async fn validate_and_touch(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        expected: Option<&SessionValidationScope>,
    ) -> Result<Option<SessionRecord>, String> {
        let now = i64::try_from(now_unix).map_err(|_| {
            crate::runtime::executor_utils::store_string_from_status(
                "session_validate_and_touch",
                &crate::runtime::executor_utils::invalid_argument_fields(
                    "session validation time exceeds the supported range",
                    [(
                        "now_unix",
                        "must fit within the supported signed Unix time range",
                    )],
                ),
            )
        })?;
        // `extend` checks the same boundaries; change both together.
        // The decoded epoch values are clamped to zero. Use those same integer
        // expressions in the predicate, including the zero/indefinite and
        // future-last-active cases, rather than changing timestamp boundaries.
        let m = &self.model;
        let token = m.q("session_token_lookup");
        let active = m.q("is_active");
        let last_active = m.q("last_active_at");
        let expires = m.q("expires_at");
        let principal = m.q("principal_id");
        let tenant = m.q("tenant_id");
        let project = m.q("project_id");
        let metadata = m.q("metadata_json");
        let expires_epoch =
            format!("GREATEST(COALESCE(EXTRACT(EPOCH FROM {expires})::BIGINT, 0), 0)");
        let active_epoch =
            format!("GREATEST(COALESCE(EXTRACT(EPOCH FROM {last_active})::BIGINT, 0), 0)");
        let projection = self.record_projection();
        // Every bearer call validates its session here. Writing last_active_at on
        // each one made every call a durable write, and one user's concurrent
        // calls queued on the session row's lock behind each other's commits
        // (seconds per call on a busy database). The stamp is written only when
        // it is older than the touch interval; otherwise the same predicates are
        // read, which takes no lock. Revocation, expiry, idle time and scope are
        // still checked on every call, in one statement: the UPDATE branch
        // rechecks them after a concurrent revocation's lock is released, and the
        // read branch sees only committed state.
        let valid = format!(
            "{token} = $1 AND {active} \
             AND ({expires_epoch} = 0 OR $2::BIGINT < {expires_epoch}) \
             AND ($3::BIGINT = 0 OR {active_epoch} = 0 OR $2::BIGINT - {active_epoch} <= $3::BIGINT) \
             AND ($4::TEXT IS NULL OR ({principal}::TEXT = $4 AND {tenant}::TEXT = $5 \
                  AND COALESCE({project}::TEXT, '') = $6 \
                  AND COALESCE({metadata}->>'service_identity', '') = $7))"
        );
        // A session whose stamp is stale is answered only by the UPDATE, which
        // rechecks every predicate after a concurrent revocation's lock is
        // released; the read branch answers only sessions that were fresh, so a
        // stale snapshot can never vouch for a row the UPDATE just refused.
        let stale = format!("({active_epoch} = 0 OR $2::BIGINT - {active_epoch} >= $8::BIGINT)");
        let sql = format!(
            "/* udb_session_validate_and_touch */ WITH touched AS ( \
               UPDATE {rel} SET {last_active} = to_timestamp($2::BIGINT::DOUBLE PRECISION) \
               WHERE {valid} AND {stale} \
               RETURNING {projection}) \
             SELECT * FROM touched \
             UNION ALL \
             SELECT {projection} FROM {rel} \
             WHERE {valid} AND NOT {stale} AND NOT EXISTS (SELECT 1 FROM touched)",
            rel = self.relation(),
        );
        // Run when the statement above yields nothing: the session is invalid, or
        // it needed a stamp and a concurrent statement changed it first (another
        // call stamped it, or a revocation committed). A new statement reads the
        // committed state, so the first case stays refused and the second is
        // answered from the row as it now is. Rare, so the common path stays one
        // statement.
        let recheck = format!(
            "/* udb_session_validate_recheck */ SELECT {projection} FROM {rel} WHERE {valid}",
            rel = self.relation(),
        );
        let row = sqlx::query(&sql)
            .bind(session_id_hash)
            .bind(now)
            .bind(i64::try_from(idle_ttl_secs).unwrap_or(i64::MAX))
            .bind(expected.map(|scope| scope.principal_id.as_str()))
            .bind(expected.map(|scope| scope.tenant_id.as_str()))
            .bind(expected.map(|scope| scope.project_id.as_str()))
            .bind(expected.map(|scope| scope.service_identity.as_str()))
            .bind(session_touch_interval_secs(idle_ttl_secs))
            .fetch_optional(&self.pool)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_tagged_string(
                    "session_validate_and_touch",
                    &err,
                )
            })?;
        let row = match row {
            Some(row) => Some(row),
            None => sqlx::query(&recheck)
                .bind(session_id_hash)
                .bind(now)
                .bind(i64::try_from(idle_ttl_secs).unwrap_or(i64::MAX))
                .bind(expected.map(|scope| scope.principal_id.as_str()))
                .bind(expected.map(|scope| scope.tenant_id.as_str()))
                .bind(expected.map(|scope| scope.project_id.as_str()))
                .bind(expected.map(|scope| scope.service_identity.as_str()))
                .fetch_optional(&self.pool)
                .await
                .map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_tagged_string(
                        "session_validate_recheck",
                        &err,
                    )
                })?,
        };
        row.as_ref()
            .map(session_from_row)
            .transpose()
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_tagged_string(
                    "session_validate_and_touch_decode",
                    &err,
                )
            })
    }

    async fn revoke(&self, session_id_hash: &str, now_unix: u64) -> Result<bool, String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "is_active".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::Bool(false),
            },
        );
        assignments.insert(
            "last_active_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        assignments.insert(
            "revoke_reason".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String("revoked".to_string()),
            },
        );
        let affected = execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: SESSION_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq(
                        "session_token_lookup",
                        LogicalValue::String(session_id_hash.to_string()),
                    ),
                    eq("is_active", LogicalValue::Bool(true)),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(affected > 0)
    }

    async fn touch_last_active(&self, session_id_hash: &str, now_unix: u64) -> Result<(), String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "last_active_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: SESSION_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq(
                        "session_token_lookup",
                        LogicalValue::String(session_id_hash.to_string()),
                    ),
                    eq("is_active", LogicalValue::Bool(true)),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(())
    }

    async fn revoke_all_for_principal(
        &self,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String> {
        self.revoke_all_for_principal_on(&self.pool, principal_id, now_unix)
            .await
    }

    async fn revoke_all_for_principal_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String> {
        self.revoke_all_for_principal_on(&mut *conn, principal_id, now_unix)
            .await
    }

    async fn list_for_principal(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
    ) -> Result<Vec<SessionRecord>, String> {
        let rel = self.relation();
        let m = &self.model;
        let session_token_lookup = m.q("session_token_lookup");
        let principal_id_col = m.q("principal_id");
        let user_id_col = m.q("user_id");
        let principal_id_select = m.select("principal_id");
        let user_id_select = m.text("user_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let tenant_id_select = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let roles = m.json_coalesce_as("metadata_json", "roles", "[]", "roles");
        let relationship_version = m.json_get_as(
            "metadata_json",
            "relationship_version",
            "relationship_version",
        );
        let client_fingerprint =
            m.json_get_as("metadata_json", "client_fingerprint", "client_fingerprint");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let updated_at_unix = m.timestamp_unix_as("last_active_at", "updated_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let is_active = m.q("is_active");
        let last_active_at = m.q("last_active_at");
        let expires_at = m.q("expires_at");
        let active_clause = if active_only {
            format!("AND {is_active} = TRUE AND {expires_at} > to_timestamp($2::DOUBLE PRECISION)")
        } else {
            String::new()
        };
        let (owner, owner_user_id) = session_owner_clause(
            &principal_id_col,
            &user_id_col,
            principal_id,
            if active_only { 3 } else { 2 },
        );
        let sql = format!(
            "SELECT {session_token_lookup} AS session_id_hash, {principal_id_select}, {user_id_select}, {service_identity}, {tenant_id_select}, {project_id}, {scopes}, \
                    {roles}, {relationship_version}, {client_fingerprint}, \
                    {created_at_unix}, {updated_at_unix}, {expires_at_unix}, \
                    CASE WHEN {is_active} THEN 0 ELSE COALESCE(EXTRACT(EPOCH FROM {last_active_at})::BIGINT, 1) END AS revoked_at_unix \
             FROM {rel} WHERE {owner} {active_clause} ORDER BY {last_active_at} DESC"
        );
        let mut query = sqlx::query(&sql).bind(principal_id);
        if active_only {
            query = query.bind(now_unix as i64);
        }
        if let Some(user_id) = owner_user_id {
            query = query.bind(user_id);
        }
        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|err| format!("list sessions failed: {err}"))?;
        rows.iter()
            .map(session_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode sessions failed: {err}"))
    }

    async fn list_for_principal_page(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<SessionRecord>, usize), String> {
        let rel = self.relation();
        let m = &self.model;
        let session_token_lookup = m.q("session_token_lookup");
        let principal_id_col = m.q("principal_id");
        let user_id_col = m.q("user_id");
        let principal_id_select = m.select("principal_id");
        let user_id_select = m.text("user_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let tenant_id_select = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let roles = m.json_coalesce_as("metadata_json", "roles", "[]", "roles");
        let relationship_version = m.json_get_as(
            "metadata_json",
            "relationship_version",
            "relationship_version",
        );
        let client_fingerprint =
            m.json_get_as("metadata_json", "client_fingerprint", "client_fingerprint");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let updated_at_unix = m.timestamp_unix_as("last_active_at", "updated_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let is_active = m.q("is_active");
        let last_active_at = m.q("last_active_at");
        let expires_at = m.q("expires_at");
        let active_clause = if active_only {
            format!("AND {is_active} = TRUE AND {expires_at} > to_timestamp($2::DOUBLE PRECISION)")
        } else {
            String::new()
        };
        let (limit_param, offset_param) = if active_only {
            ("$3", "$4")
        } else {
            ("$2", "$3")
        };
        let (owner, owner_user_id) = session_owner_clause(
            &principal_id_col,
            &user_id_col,
            principal_id,
            if active_only { 5 } else { 4 },
        );
        let sql = format!(
            "SELECT {session_token_lookup} AS session_id_hash, {principal_id_select}, {user_id_select}, {service_identity}, {tenant_id_select}, {project_id}, {scopes}, \
                    {roles}, {relationship_version}, {client_fingerprint}, \
                    {created_at_unix}, {updated_at_unix}, {expires_at_unix}, \
                    CASE WHEN {is_active} THEN 0 ELSE COALESCE(EXTRACT(EPOCH FROM {last_active_at})::BIGINT, 1) END AS revoked_at_unix, \
                    COUNT(*) OVER ()::BIGINT AS total_count \
             FROM {rel} WHERE {owner} {active_clause} ORDER BY {last_active_at} DESC LIMIT {limit_param} OFFSET {offset_param}"
        );
        let mut query = sqlx::query(&sql).bind(principal_id);
        if active_only {
            query = query.bind(now_unix as i64);
        }
        query = query.bind(limit as i64).bind(offset as i64);
        if let Some(user_id) = owner_user_id {
            query = query.bind(user_id);
        }
        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|err| format!("list sessions failed: {err}"))?;
        // The page carries the total (one statement). Only a page past the end
        // has no row to carry it, and then the total is counted on its own.
        let total = match rows.first() {
            Some(row) => row
                .try_get::<i64, _>("total_count")
                .map_err(|err| format!("decode session count failed: {err}"))?
                .max(0) as usize,
            None if offset == 0 => 0,
            None => {
                let (count_owner, count_user_id) = session_owner_clause(
                    &principal_id_col,
                    &user_id_col,
                    principal_id,
                    if active_only { 3 } else { 2 },
                );
                let count_sql = format!(
                    "SELECT COUNT(*)::BIGINT AS total_count FROM {rel} WHERE {count_owner} {active_clause}"
                );
                let mut count_query = sqlx::query(&count_sql).bind(principal_id);
                if active_only {
                    count_query = count_query.bind(now_unix as i64);
                }
                if let Some(user_id) = count_user_id {
                    count_query = count_query.bind(user_id);
                }
                count_query
                    .fetch_one(&self.pool)
                    .await
                    .map_err(|err| format!("count sessions failed: {err}"))?
                    .try_get::<i64, _>("total_count")
                    .map_err(|err| format!("decode session count failed: {err}"))?
                    .max(0) as usize
            }
        };
        let items = rows
            .iter()
            .map(session_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode sessions failed: {err}"))?;
        Ok((items, total))
    }
}

/// The WHERE condition selecting one owner's sessions: by principal id, or by
/// user id when the caller's id is a UUID. The user id is compared as a UUID
/// parameter, never by casting the column to text, so both columns' indexes
/// serve the lookup instead of a scan of every session. Returns the condition
/// and the user id to bind as `$user_param` (None: no user-id branch).
fn session_owner_clause(
    principal_col: &str,
    user_col: &str,
    principal_id: &str,
    user_param: usize,
) -> (String, Option<uuid::Uuid>) {
    match uuid::Uuid::parse_str(principal_id.trim()) {
        Ok(user_id) => (
            format!("({principal_col} = $1 OR {user_col} = ${user_param})"),
            Some(user_id),
        ),
        Err(_) => (format!("{principal_col} = $1"), None),
    }
}

#[cfg(feature = "redis")]
pub struct RedisSessionStore {
    client: redis::Client,
    key_prefix: String,
    ttl_secs: u64,
}

#[cfg(feature = "redis")]
impl RedisSessionStore {
    pub fn new(client: redis::Client, key_prefix: impl Into<String>, ttl_secs: u64) -> Self {
        Self {
            client,
            key_prefix: key_prefix.into(),
            ttl_secs,
        }
    }

    pub fn from_url(
        url: &str,
        key_prefix: impl Into<String>,
        ttl_secs: u64,
    ) -> Result<Self, String> {
        redis::Client::open(url)
            .map(|client| Self::new(client, key_prefix, ttl_secs))
            .map_err(|err| format!("invalid Redis session URL: {err}"))
    }

    fn session_key(&self, session_id_hash: &str) -> String {
        format!("{}:session:{}", self.key_prefix, session_id_hash)
    }

    fn principal_key(&self, principal_id: &str) -> String {
        format!("{}:principal:{}", self.key_prefix, principal_id)
    }

    async fn connection(&self) -> Result<redis::aio::ConnectionManager, String> {
        crate::runtime::redis_shared::connection(&self.client)
            .await
            .map_err(|err| format!("redis session connection failed: {err}"))
    }
}

#[cfg(feature = "redis")]
impl RedisSessionStore {
    /// Stamp an active session's activity and apply `change`, unless the stored
    /// session changed since it was read. A plain read and write would put back a
    /// session that a logout ended in between.
    async fn update_active(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        change: impl Fn(&mut SessionRecord) + Send + Sync,
    ) -> Result<Option<SessionRecord>, String> {
        const REPLACE_IF_UNCHANGED: &str = "if redis.call('GET', KEYS[1]) ~= ARGV[1] then \
             return 0 end \
             redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3]) \
             redis.call('SADD', KEYS[2], ARGV[4]) \
             if redis.call('TTL', KEYS[2]) < tonumber(ARGV[3]) then \
             redis.call('EXPIRE', KEYS[2], ARGV[3]) end \
             return 1";
        const ATTEMPTS: usize = 16;
        let mut conn = self.connection().await?;
        let key = self.session_key(session_id_hash);
        for _ in 0..ATTEMPTS {
            let stored: Option<String> = conn
                .get(&key)
                .await
                .map_err(|err| format!("redis session GET failed: {err}"))?;
            let Some(stored) = stored else {
                return Ok(None);
            };
            let mut record: SessionRecord = serde_json::from_str(&stored)
                .map_err(|err| format!("decode redis session failed: {err}"))?;
            if !record.is_active_with_idle(now_unix, idle_ttl_secs) {
                return Ok(None);
            }
            record.updated_at_unix = now_unix;
            change(&mut record);
            let ttl = if record.expires_at_unix > 0 {
                record.expires_at_unix.saturating_sub(now_unix).max(1)
            } else {
                self.ttl_secs.max(1)
            };
            let json = serde_json::to_string(&record)
                .map_err(|err| format!("encode redis session failed: {err}"))?;
            let replaced: i64 = redis::Script::new(REPLACE_IF_UNCHANGED)
                .key(&key)
                .key(self.principal_key(&record.principal_id))
                .arg(&stored)
                .arg(&json)
                .arg(ttl)
                .arg(&record.session_id_hash)
                .invoke_async(&mut conn)
                .await
                .map_err(|err| format!("redis session update failed: {err}"))?;
            if replaced == 1 {
                return Ok(Some(record));
            }
        }
        Err("redis session update kept losing to concurrent updates".to_string())
    }
}

#[cfg(feature = "redis")]
#[async_trait]
impl SessionStore for RedisSessionStore {
    async fn put(&self, record: &SessionRecord) -> Result<(), String> {
        let mut conn = self.connection().await?;
        let key = self.session_key(&record.session_id_hash);
        let index_key = self.principal_key(&record.principal_id);
        let ttl = if record.expires_at_unix > 0 {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            record.expires_at_unix.saturating_sub(now).max(1)
        } else {
            self.ttl_secs.max(1)
        };
        let json = serde_json::to_string(&record)
            .map_err(|err| format!("encode redis session failed: {err}"))?;
        let _: () = conn
            .set_ex(&key, json, ttl)
            .await
            .map_err(|err| format!("redis session SETEX failed: {err}"))?;
        let _: () = conn
            .sadd(&index_key, &record.session_id_hash)
            .await
            .map_err(|err| format!("redis session SADD failed: {err}"))?;
        let _: () = conn
            .expire(&index_key, ttl as i64)
            .await
            .map_err(|err| format!("redis session EXPIRE failed: {err}"))?;
        Ok(())
    }

    async fn get(&self, session_id_hash: &str) -> Result<Option<SessionRecord>, String> {
        let mut conn = self.connection().await?;
        let key = self.session_key(session_id_hash);
        let raw: Option<String> = conn
            .get(&key)
            .await
            .map_err(|err| format!("redis session GET failed: {err}"))?;
        raw.map(|json| {
            serde_json::from_str(&json).map_err(|err| format!("decode redis session failed: {err}"))
        })
        .transpose()
    }

    async fn extend(
        &self,
        session_id_hash: &str,
        now_unix: u64,
        idle_ttl_secs: u64,
        expires_at_unix: u64,
    ) -> Result<Option<SessionRecord>, String> {
        self.update_active(session_id_hash, now_unix, idle_ttl_secs, |record| {
            record.expires_at_unix = expires_at_unix;
        })
        .await
    }

    async fn touch_last_active(&self, session_id_hash: &str, now_unix: u64) -> Result<(), String> {
        self.update_active(session_id_hash, now_unix, 0, |_| {})
            .await
            .map(|_| ())
    }

    async fn revoke(&self, session_id_hash: &str, now_unix: u64) -> Result<bool, String> {
        let Some(mut rec) = self.get(session_id_hash).await? else {
            return Ok(false);
        };
        rec.revoked_at_unix = now_unix.max(1);
        self.put(&rec).await?;
        Ok(true)
    }

    async fn revoke_all_for_principal(
        &self,
        principal_id: &str,
        now_unix: u64,
    ) -> Result<usize, String> {
        let mut conn = self.connection().await?;
        let index_key = self.principal_key(principal_id);
        let ids: Vec<String> = conn
            .smembers(&index_key)
            .await
            .map_err(|err| format!("redis session SMEMBERS failed: {err}"))?;
        if ids.is_empty() {
            return Ok(0);
        }
        let keys = ids
            .iter()
            .map(|id| self.session_key(id))
            .collect::<Vec<_>>();
        let raws: Vec<Option<String>> = conn
            .get(&keys)
            .await
            .map_err(|err| format!("redis session MGET failed: {err}"))?;
        let mut pipe = redis::pipe();
        let mut revoked = 0usize;
        for raw in raws.into_iter().flatten() {
            let mut rec: SessionRecord = serde_json::from_str(&raw)
                .map_err(|err| format!("decode redis session failed: {err}"))?;
            if rec.revoked_at_unix > 0 {
                continue;
            }
            rec.revoked_at_unix = now_unix.max(1);
            let key = self.session_key(&rec.session_id_hash);
            let ttl = self.ttl_secs.max(1);
            let json = serde_json::to_string(&rec)
                .map_err(|err| format!("encode redis session failed: {err}"))?;
            pipe.cmd("SETEX").arg(key).arg(ttl).arg(json);
            revoked += 1;
        }
        if revoked > 0 {
            let _: () = pipe
                .query_async(&mut conn)
                .await
                .map_err(|err| format!("redis session revoke pipeline failed: {err}"))?;
        }
        Ok(revoked)
    }

    async fn list_for_principal(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
    ) -> Result<Vec<SessionRecord>, String> {
        let mut conn = self.connection().await?;
        let index_key = self.principal_key(principal_id);
        let ids: Vec<String> = conn
            .smembers(&index_key)
            .await
            .map_err(|err| format!("redis session SMEMBERS failed: {err}"))?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = ids
            .iter()
            .map(|id| self.session_key(id))
            .collect::<Vec<_>>();
        let raws: Vec<Option<String>> = conn
            .get(&keys)
            .await
            .map_err(|err| format!("redis session MGET failed: {err}"))?;
        let mut out = Vec::new();
        for raw in raws.into_iter().flatten() {
            let rec: SessionRecord = serde_json::from_str(&raw)
                .map_err(|err| format!("decode redis session failed: {err}"))?;
            if !active_only || rec.is_active(now_unix) {
                out.push(rec);
            }
        }
        Ok(out)
    }
}

/// Postgres-backed API-key store for native auth serving.
pub struct PostgresApiKeyStore {
    pool: PgPool,
    model: NativeModel,
}

fn api_key_write_op(record: &ApiKeyRecord, status: ApiKeyStatus) -> Result<LogicalWrite, String> {
    let mut metadata_json = serde_json::json!({
        "service_identity": record.service_identity,
        "grant_revision": record.grant_revision,
    });
    if !record.rotated_to.is_empty() {
        metadata_json["rotated_to"] = serde_json::Value::String(record.rotated_to.clone());
    }
    let mut row = LogicalRecord::new();
    row.insert(
        "key_prefix".to_string(),
        LogicalValue::String(record.key_prefix.clone()),
    );
    row.insert(
        "key_hash".to_string(),
        LogicalValue::String(record.key_hash.clone()),
    );
    row.insert(
        "name".to_string(),
        LogicalValue::String(if record.name.trim().is_empty() {
            record.key_prefix.clone()
        } else {
            record.name.clone()
        }),
    );
    row.insert(
        "description".to_string(),
        LogicalValue::String(record.description.clone()),
    );
    row.insert(
        "owner_type".to_string(),
        LogicalValue::String("SERVICE_ACCOUNT".to_string()),
    );
    row.insert(
        "owner_id".to_string(),
        LogicalValue::String(record.principal_id.clone()),
    );
    row.insert(
        "scopes_json".to_string(),
        LogicalValue::Json(
            serde_json::from_str(&string_list_to_json(&record.scopes))
                .map_err(|err| format!("api key scopes JSON failed: {err}"))?,
        ),
    );
    row.insert(
        "status".to_string(),
        LogicalValue::String(api_key_status_to_db(status).to_string()),
    );
    row.insert(
        "last_used_at".to_string(),
        logical_ts_or_null(record.last_used_at_unix)?,
    );
    row.insert(
        "expires_at".to_string(),
        logical_ts_or_null(record.expires_at_unix)?,
    );
    row.insert(
        "created_by".to_string(),
        LogicalValue::String(record.principal_id.clone()),
    );
    row.insert(
        "tenant_id".to_string(),
        LogicalValue::String(record.tenant_id.clone()),
    );
    row.insert(
        "project_id".to_string(),
        LogicalValue::String(record.project_id.clone()),
    );
    row.insert(
        "metadata_json".to_string(),
        LogicalValue::Json(metadata_json),
    );
    row.insert(
        "deleted_at".to_string(),
        logical_ts_or_null(record.revoked_at_unix)?,
    );
    row.insert(
        "deleted_by".to_string(),
        LogicalValue::String(if record.revoked_at_unix > 0 {
            record.principal_id.clone()
        } else {
            String::new()
        }),
    );
    // Persist per-key budgets only when explicitly set (> 0). Omitting them lets
    // the column defaults (`rate_limit_per_minute` 60, `rate_limit_per_day`
    // 10000) stand, so an unset request never writes 0 and forces a key below
    // the intended default.
    if record.rate_limit_per_minute > 0 {
        row.insert(
            "rate_limit_per_minute".to_string(),
            LogicalValue::Int(record.rate_limit_per_minute),
        );
    }
    if record.rate_limit_per_day > 0 {
        row.insert(
            "rate_limit_per_day".to_string(),
            LogicalValue::Int(record.rate_limit_per_day),
        );
    }
    Ok(LogicalWrite {
        message_type: API_KEY_MSG.to_string(),
        records: vec![row],
        conflict: ConflictStrategy::update_on(
            vec![
                "key_prefix".to_string(),
                "name".to_string(),
                "description".to_string(),
                "owner_id".to_string(),
                "scopes_json".to_string(),
                "status".to_string(),
                "last_used_at".to_string(),
                "expires_at".to_string(),
                "tenant_id".to_string(),
                "project_id".to_string(),
                "metadata_json".to_string(),
                "deleted_at".to_string(),
                "deleted_by".to_string(),
            ],
            vec!["key_hash".to_string()],
        ),
        return_fields: Vec::new(),
    })
}

impl PostgresApiKeyStore {
    /// Insert the successor and end the predecessor in one transaction: revoke
    /// it, or with `overlap_secs` set its expiry that far ahead (never later
    /// than the expiry it already had).
    async fn swap_key(
        &self,
        previous: &ApiKeyRecord,
        new_record: ApiKeyRecord,
        now_unix: u64,
        overlap_secs: u64,
    ) -> Result<(), ApiKeyMutationError> {
        if previous.key_hash.is_empty()
            || previous.principal_id != new_record.principal_id
            || previous.tenant_id != new_record.tenant_id
            || previous.project_id != new_record.project_id
            || previous.expires_at_unix != new_record.expires_at_unix
            || previous.key_hash == new_record.key_hash
            || previous.key_prefix == new_record.key_prefix
            || !previous.rotated_to.is_empty()
            || new_record.revoked_at_unix != 0
        {
            return Err(ApiKeyMutationError::Stale);
        }
        let keep = (overlap_secs > 0).then(|| {
            (
                overlap_end(previous.expires_at_unix, now_unix, overlap_secs),
                new_record.key_prefix.clone(),
            )
        });
        let storage =
            |err| ApiKeyMutationError::Storage(format!("rotate API key transaction failed: {err}"));
        let mut tx = self.pool.begin().await.map_err(storage)?;
        if let Err(err) = self
            .revoke_predecessor_on(&mut tx, previous, now_unix, true, keep)
            .await
        {
            tx.rollback().await.map_err(storage)?;
            return Err(err);
        }
        let mut insert = api_key_write_op(&new_record, ApiKeyStatus::Active)
            .map_err(ApiKeyMutationError::Storage)?;
        insert.conflict = ConflictStrategy::Error;
        let inserted = execute_typed_write_on(&mut *tx, insert)
            .await
            .map_err(ApiKeyMutationError::Storage)?;
        if inserted != 1 {
            tx.rollback().await.map_err(storage)?;
            return Err(ApiKeyMutationError::Stale);
        }
        tx.commit().await.map_err(storage)?;
        Ok(())
    }

    /// Both mutation paths lock the same immutable predecessor. Expiry is
    /// evaluated AFTER the row lock, using DB wall time rather than tx-start
    /// time. Standalone revocation intentionally remains valid after expiry.
    async fn revoke_predecessor_on(
        &self,
        conn: &mut sqlx::PgConnection,
        previous: &ApiKeyRecord,
        now_unix: u64,
        rotating: bool,
        // Rotation with an overlap: (when the predecessor ends, successor prefix).
        keep_until: Option<(u64, String)>,
    ) -> Result<(), ApiKeyMutationError> {
        let rel = self.relation();
        let m = &self.model;
        let key_id = m.q("key_id");
        let prefix = m.q("key_prefix");
        let hash = m.q("key_hash");
        let owner = m.q("owner_id");
        let tenant = m.q("tenant_id");
        let project = m.q("project_id");
        let status = m.q("status");
        let deleted = m.q("deleted_at");
        let deleted_by = m.q("deleted_by");
        let revoked_by = m.q("revoked_by");
        let reason = m.q("revoke_reason");
        let expires = m.q("expires_at");
        let selected: Option<String> = sqlx::query_scalar(&format!(
            "SELECT {key_id}::text FROM {rel} WHERE {prefix} = $1 AND {hash} = $2 AND {owner} = $3 AND {tenant} = $4 AND COALESCE({project}, '') = $5 FOR UPDATE"
        ))
        .bind(&previous.key_prefix)
        .bind(&previous.key_hash)
        .bind(&previous.principal_id)
        .bind(&previous.tenant_id)
        .bind(&previous.project_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|err| ApiKeyMutationError::Storage(format!("lock API key predecessor failed: {err}")))?;
        let selected = selected.ok_or(ApiKeyMutationError::Stale)?;
        let expiry = if rotating {
            format!(" AND ({expires} IS NULL OR {expires} > clock_timestamp())")
        } else {
            String::new()
        };
        let eligible_status = if rotating {
            format!("{status} = 'ACTIVE'")
        } else {
            format!("{status} IN ('ACTIVE', 'EXPIRED')")
        };
        // A rotation copies the predecessor's scopes, grant revision and budgets
        // into the successor. They were read before this transaction, so the
        // swap succeeds only if they are still what the caller read: a
        // concurrent UpdateApiKey makes the rotation stale instead of letting
        // the successor carry superseded scopes or limits.
        let unchanged = if rotating {
            let scopes = m.q("scopes_json");
            let metadata = m.q("metadata_json");
            let per_minute = m.q("rate_limit_per_minute");
            let per_day = m.q("rate_limit_per_day");
            format!(
                " AND ({metadata}::jsonb->>'rotated_to') IS NULL \
                 AND {scopes}::jsonb = $9::jsonb \
                 AND COALESCE(NULLIF({metadata}::jsonb->>'grant_revision', ''), '0') = $10 \
                 AND {per_minute}::bigint = $11 AND {per_day}::bigint = $12"
            )
        } else {
            String::new()
        };
        // `$7` is the instant of the transition: the revocation time, or the
        // expiry the overlap gives the predecessor.
        let assignments = if keep_until.is_some() {
            let metadata = m.q("metadata_json");
            format!(
                "{expires} = to_timestamp($7::DOUBLE PRECISION), \
                 {metadata} = (COALESCE({metadata}::jsonb, '{{}}'::jsonb) \
                     || jsonb_build_object('rotated_to', $13::TEXT))"
            )
        } else {
            format!(
                "{status} = 'REVOKED', {deleted} = to_timestamp($7::DOUBLE PRECISION), {deleted_by} = {owner}, {revoked_by} = {owner}, {reason} = 'revoked'"
            )
        };
        let update = format!(
            "UPDATE {rel} SET {assignments} WHERE {key_id}::text = $1 AND {hash} = $2 AND {prefix} = $3 AND {owner} = $4 AND {tenant} = $5 AND COALESCE({project}, '') = $6 AND COALESCE(EXTRACT(EPOCH FROM {expires})::BIGINT, 0) = $8 AND {eligible_status} AND {deleted} IS NULL{expiry}{unchanged}"
        );
        let mut query = sqlx::query(&update)
            .bind(selected)
            .bind(&previous.key_hash)
            .bind(&previous.key_prefix)
            .bind(&previous.principal_id)
            .bind(&previous.tenant_id)
            .bind(&previous.project_id)
            .bind(keep_until.as_ref().map_or(now_unix, |(until, _)| *until) as i64)
            .bind(previous.expires_at_unix as i64);
        if rotating {
            query = query
                .bind(serde_json::to_string(&previous.scopes).map_err(|err| {
                    ApiKeyMutationError::Storage(format!("encode predecessor scopes: {err}"))
                })?)
                .bind(previous.grant_revision.to_string())
                .bind(previous.rate_limit_per_minute)
                .bind(previous.rate_limit_per_day);
        }
        if let Some((_, successor)) = keep_until {
            query = query.bind(successor);
        }
        let result = query.execute(&mut *conn).await.map_err(|err| {
            ApiKeyMutationError::Storage(format!("transition API key predecessor failed: {err}"))
        })?;
        if result.rows_affected() != 1 {
            return Err(ApiKeyMutationError::Stale);
        }
        Ok(())
    }

    pub fn new(pool: PgPool, schema: impl Into<String>) -> Self {
        let _ = schema.into();
        Self {
            pool,
            model: native_model(
                "udb.core.apikey.entity.v1.ApiKey",
                &[
                    "key_id",
                    "key_prefix",
                    "key_hash",
                    "name",
                    "description",
                    "owner_type",
                    "owner_id",
                    "scopes_json",
                    "status",
                    "last_used_at",
                    "expires_at",
                    "created_at",
                    "created_by",
                    "tenant_id",
                    "project_id",
                    "metadata_json",
                    "deleted_at",
                    "deleted_by",
                    "revoked_by",
                    "revoke_reason",
                ],
            ),
        }
    }

    fn relation(&self) -> String {
        self.model.relation.clone()
    }
}

#[async_trait]
impl ApiKeyStore for PostgresApiKeyStore {
    async fn rotate_scoped(
        &self,
        previous: &ApiKeyRecord,
        new_record: ApiKeyRecord,
        now_unix: u64,
    ) -> Result<(), ApiKeyMutationError> {
        self.swap_key(previous, new_record, now_unix, 0).await
    }

    async fn rotate_with_overlap(
        &self,
        previous: &ApiKeyRecord,
        new_record: ApiKeyRecord,
        now_unix: u64,
        overlap_secs: u64,
    ) -> Result<(), ApiKeyMutationError> {
        self.swap_key(previous, new_record, now_unix, overlap_secs)
            .await
    }

    async fn revoke_scoped(
        &self,
        previous: &ApiKeyRecord,
        now_unix: u64,
    ) -> Result<bool, ApiKeyMutationError> {
        let storage =
            |err| ApiKeyMutationError::Storage(format!("revoke API key transaction failed: {err}"));
        let mut tx = self.pool.begin().await.map_err(storage)?;
        if let Err(err) = self
            .revoke_predecessor_on(&mut tx, previous, now_unix, false, None)
            .await
        {
            tx.rollback().await.map_err(storage)?;
            return Err(err);
        }
        tx.commit().await.map_err(storage)?;
        Ok(true)
    }

    async fn put(&self, record: ApiKeyRecord) -> Result<(), String> {
        let status = if record.revoked_at_unix > 0 {
            ApiKeyStatus::Revoked
        } else {
            ApiKeyStatus::Active
        };
        execute_typed_write(&self.pool, api_key_write_op(&record, status)?).await?;
        Ok(())
    }

    async fn rotate(
        &self,
        old_key_prefix: &str,
        new_record: ApiKeyRecord,
        now_unix: u64,
    ) -> Result<(), String> {
        let previous = self
            .get_by_prefix(old_key_prefix)
            .await?
            .ok_or_else(|| ApiKeyMutationError::Stale.to_string())?;
        self.rotate_scoped(&previous, new_record, now_unix)
            .await
            .map_err(|err| err.to_string())
    }

    async fn get_by_prefix(&self, key_prefix: &str) -> Result<Option<ApiKeyRecord>, String> {
        let rel = self.relation();
        let m = &self.model;
        let key_prefix_col = m.q("key_prefix");
        let key_hash = m.select("key_hash");
        let name = m.text_or_empty("name");
        let description = m.text_or_empty("description");
        let owner_id = m.select_as("owner_id", "principal_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let grant_revision = m.json_get_as("metadata_json", "grant_revision", "grant_revision");
        let rotated_to = m.json_get_as("metadata_json", "rotated_to", "rotated_to");
        let tenant_id = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let last_used_at_unix = m.timestamp_unix_as("last_used_at", "last_used_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let revoked_at_unix = m.timestamp_unix_as("deleted_at", "revoked_at_unix");
        let created_at = m.q("created_at");
        let deleted_at = m.q("deleted_at");
        let budgets = api_key_budget_select_clause(m);
        let row = sqlx::query(&format!(
            "SELECT {key_prefix_col} AS key_prefix, {key_hash}, {name}, {description}, {owner_id}, {service_identity}, {grant_revision}, {rotated_to}, {tenant_id}, {project_id}, {scopes}, \
                    {created_at_unix}, {last_used_at_unix}, {expires_at_unix}, {revoked_at_unix}, \
                    {budgets} \
             FROM {rel} WHERE {key_prefix_col} = $1 AND {deleted_at} IS NULL ORDER BY {created_at} DESC LIMIT 1"
        ))
        .bind(key_prefix)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get api key failed: {err}"))?;
        row.as_ref()
            .map(api_key_from_row)
            .transpose()
            .map_err(|err| format!("decode api key failed: {err}"))
    }

    async fn list_for_principal(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
    ) -> Result<Vec<ApiKeyRecord>, String> {
        let rel = self.relation();
        let m = &self.model;
        let key_prefix_col = m.select("key_prefix");
        let key_hash = m.select("key_hash");
        let name = m.text_or_empty("name");
        let description = m.text_or_empty("description");
        let owner_id = m.select_as("owner_id", "principal_id");
        let owner_id_col = m.q("owner_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let grant_revision = m.json_get_as("metadata_json", "grant_revision", "grant_revision");
        let rotated_to = m.json_get_as("metadata_json", "rotated_to", "rotated_to");
        let service_identity_expr = format!("{}->>'service_identity'", m.q("metadata_json"));
        let tenant_id = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let last_used_at_unix = m.timestamp_unix_as("last_used_at", "last_used_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let revoked_at_unix = m.timestamp_unix_as("deleted_at", "revoked_at_unix");
        let deleted_at = m.q("deleted_at");
        let status_col = m.q("status");
        let expires_at = m.q("expires_at");
        let created_at = m.q("created_at");
        let budgets = api_key_budget_select_clause(m);
        let active_clause = if active_only {
            format!(
                "AND {deleted_at} IS NULL AND {status_col} = 'ACTIVE' AND ({expires_at} IS NULL OR {expires_at} > to_timestamp($2::DOUBLE PRECISION))"
            )
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT {key_prefix_col}, {key_hash}, {name}, {description}, {owner_id}, {service_identity}, {grant_revision}, {rotated_to}, {tenant_id}, {project_id}, {scopes}, \
                    {created_at_unix}, {last_used_at_unix}, {expires_at_unix}, {revoked_at_unix}, {budgets} \
             FROM {rel} WHERE ({owner_id_col} = $1 OR {service_identity_expr} = $1) {active_clause} ORDER BY {created_at} DESC"
        );
        let mut query = sqlx::query(&sql).bind(principal_id);
        if active_only {
            query = query.bind(now_unix as i64);
        }
        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|err| format!("list api keys failed: {err}"))?;
        rows.iter()
            .map(api_key_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode api keys failed: {err}"))
    }

    async fn list_for_principal_page(
        &self,
        principal_id: &str,
        active_only: bool,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ApiKeyRecord>, usize), String> {
        let rel = self.relation();
        let m = &self.model;
        let key_prefix_col = m.select("key_prefix");
        let key_hash = m.select("key_hash");
        let name = m.text_or_empty("name");
        let description = m.text_or_empty("description");
        let owner_id = m.select_as("owner_id", "principal_id");
        let owner_id_col = m.q("owner_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let grant_revision = m.json_get_as("metadata_json", "grant_revision", "grant_revision");
        let rotated_to = m.json_get_as("metadata_json", "rotated_to", "rotated_to");
        let service_identity_expr = format!("{}->>'service_identity'", m.q("metadata_json"));
        let tenant_id = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let last_used_at_unix = m.timestamp_unix_as("last_used_at", "last_used_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let revoked_at_unix = m.timestamp_unix_as("deleted_at", "revoked_at_unix");
        let deleted_at = m.q("deleted_at");
        let status_col = m.q("status");
        let expires_at = m.q("expires_at");
        let created_at = m.q("created_at");
        let budgets = api_key_budget_select_clause(m);
        let active_clause = if active_only {
            format!(
                "AND {deleted_at} IS NULL AND {status_col} = 'ACTIVE' AND ({expires_at} IS NULL OR {expires_at} > to_timestamp($2::DOUBLE PRECISION))"
            )
        } else {
            String::new()
        };
        let count_sql = format!(
            "SELECT COUNT(*)::BIGINT AS total_count FROM {rel} WHERE ({owner_id_col} = $1 OR {service_identity_expr} = $1) {active_clause}"
        );
        let mut count_query = sqlx::query(&count_sql).bind(principal_id);
        if active_only {
            count_query = count_query.bind(now_unix as i64);
        }
        let total = count_query
            .fetch_one(&self.pool)
            .await
            .map_err(|err| format!("count api keys failed: {err}"))?
            .try_get::<i64, _>("total_count")
            .map_err(|err| format!("decode api key count failed: {err}"))?
            .max(0) as usize;
        let (limit_param, offset_param) = if active_only {
            ("$3", "$4")
        } else {
            ("$2", "$3")
        };
        let sql = format!(
            "SELECT {key_prefix_col}, {key_hash}, {name}, {description}, {owner_id}, {service_identity}, {grant_revision}, {rotated_to}, {tenant_id}, {project_id}, {scopes}, \
                    {created_at_unix}, {last_used_at_unix}, {expires_at_unix}, {revoked_at_unix}, {budgets} \
             FROM {rel} WHERE ({owner_id_col} = $1 OR {service_identity_expr} = $1) {active_clause} ORDER BY {created_at} DESC LIMIT {limit_param} OFFSET {offset_param}"
        );
        let mut query = sqlx::query(&sql).bind(principal_id);
        if active_only {
            query = query.bind(now_unix as i64);
        }
        let rows = query
            .bind(limit as i64)
            .bind(offset as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(|err| format!("list api keys failed: {err}"))?;
        let items = rows
            .iter()
            .map(api_key_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode api keys failed: {err}"))?;
        Ok((items, total))
    }

    async fn list_for_principal_status_page(
        &self,
        principal_id: &str,
        status: ApiKeyStatus,
        now_unix: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ApiKeyRecord>, usize), String> {
        let rel = self.relation();
        let m = &self.model;
        let key_prefix_col = m.select("key_prefix");
        let key_hash = m.select("key_hash");
        let name = m.text_or_empty("name");
        let description = m.text_or_empty("description");
        let owner_id = m.select_as("owner_id", "principal_id");
        let owner_id_col = m.q("owner_id");
        let service_identity =
            m.json_get_as("metadata_json", "service_identity", "service_identity");
        let grant_revision = m.json_get_as("metadata_json", "grant_revision", "grant_revision");
        let rotated_to = m.json_get_as("metadata_json", "rotated_to", "rotated_to");
        let service_identity_expr = format!("{}->>'service_identity'", m.q("metadata_json"));
        let tenant_id = m.select("tenant_id");
        let project_id = m.select("project_id");
        let scopes = m.json_text_as("scopes_json", "scopes");
        let created_at_unix = m.timestamp_unix_as("created_at", "created_at_unix");
        let last_used_at_unix = m.timestamp_unix_as("last_used_at", "last_used_at_unix");
        let expires_at_unix = m.timestamp_unix_as("expires_at", "expires_at_unix");
        let revoked_at_unix = m.timestamp_unix_as("deleted_at", "revoked_at_unix");
        let deleted_at = m.q("deleted_at");
        let status_col = m.q("status");
        let expires_at = m.q("expires_at");
        let created_at = m.q("created_at");
        let budgets = api_key_budget_select_clause(m);
        let status_clause = match status {
            ApiKeyStatus::Unspecified => String::new(),
            ApiKeyStatus::Active => format!(
                "AND {deleted_at} IS NULL AND {status_col} = 'ACTIVE' AND ({expires_at} IS NULL OR {expires_at} > to_timestamp($2::DOUBLE PRECISION))"
            ),
            ApiKeyStatus::Revoked => {
                format!("AND ({deleted_at} IS NOT NULL OR {status_col} = 'REVOKED')")
            }
            ApiKeyStatus::Expired => format!(
                "AND {deleted_at} IS NULL AND ({status_col} = 'EXPIRED' OR ({status_col} = 'ACTIVE' AND {expires_at} IS NOT NULL AND {expires_at} <= to_timestamp($2::DOUBLE PRECISION)))"
            ),
        };
        let count_sql = format!(
            "SELECT COUNT(*)::BIGINT AS total_count FROM {rel} WHERE ({owner_id_col} = $1 OR {service_identity_expr} = $1) {status_clause}"
        );
        let mut count_query = sqlx::query(&count_sql).bind(principal_id);
        if matches!(status, ApiKeyStatus::Active | ApiKeyStatus::Expired) {
            count_query = count_query.bind(now_unix as i64);
        }
        let total = count_query
            .fetch_one(&self.pool)
            .await
            .map_err(|err| format!("count api keys failed: {err}"))?
            .try_get::<i64, _>("total_count")
            .map_err(|err| format!("decode api key count failed: {err}"))?
            .max(0) as usize;
        let (limit_param, offset_param) =
            if matches!(status, ApiKeyStatus::Active | ApiKeyStatus::Expired) {
                ("$3", "$4")
            } else {
                ("$2", "$3")
            };
        let sql = format!(
            "SELECT {key_prefix_col}, {key_hash}, {name}, {description}, {owner_id}, {service_identity}, {grant_revision}, {rotated_to}, {tenant_id}, {project_id}, {scopes}, \
                    {created_at_unix}, {last_used_at_unix}, {expires_at_unix}, {revoked_at_unix}, {budgets} \
             FROM {rel} WHERE ({owner_id_col} = $1 OR {service_identity_expr} = $1) {status_clause} ORDER BY {created_at} DESC LIMIT {limit_param} OFFSET {offset_param}"
        );
        let mut query = sqlx::query(&sql).bind(principal_id);
        if matches!(status, ApiKeyStatus::Active | ApiKeyStatus::Expired) {
            query = query.bind(now_unix as i64);
        }
        let rows = query
            .bind(limit as i64)
            .bind(offset as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(|err| format!("list api keys failed: {err}"))?;
        let items = rows
            .iter()
            .map(api_key_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode api keys failed: {err}"))?;
        Ok((items, total))
    }

    async fn revoke(&self, key_prefix: &str, now_unix: u64) -> Result<bool, String> {
        let Some(previous) = self.get_by_prefix(key_prefix).await? else {
            return Ok(false);
        };
        match self.revoke_scoped(&previous, now_unix).await {
            Ok(value) => Ok(value),
            Err(ApiKeyMutationError::Stale) => Ok(false),
            Err(err) => Err(err.to_string()),
        }
    }

    async fn touch_last_used(&self, key_prefix: &str, now_unix: u64) -> Result<(), String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "last_used_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: API_KEY_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq("key_prefix", LogicalValue::String(key_prefix.to_string())),
                    LogicalFilter::IsNull("deleted_at".to_string()),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(())
    }
}

pub struct PostgresUserStore {
    pool: PgPool,
    users_model: NativeModel,
    otps_model: NativeModel,
    mfa_policies_model: NativeModel,
}

impl PostgresUserStore {
    pub fn new(pool: PgPool, schema: impl Into<String>) -> Self {
        let _ = schema.into();
        Self {
            pool,
            users_model: native_model(
                "udb.core.authn.entity.v1.User",
                &[
                    "user_id",
                    "username",
                    "email",
                    "password_hash",
                    "account_kind",
                    "status",
                    "tenant_id",
                    "full_name",
                    "totp_secret_enc",
                    "mfa_enabled",
                    "failed_login_count",
                    "locked_until",
                    "email_verified_at",
                    "last_login_at",
                    "created_by",
                    "created_at",
                    "updated_at",
                    "deleted_at",
                    "deleted_by",
                    "project_id",
                    "external_provider_id",
                    "external_subject",
                    "profile_attributes_json",
                    "phone",
                    "phone_verified_at",
                ],
            ),
            otps_model: native_model(
                "udb.core.authn.entity.v1.OTP",
                &[
                    "otp_id",
                    "user_id",
                    "otp_type",
                    "code_hash",
                    "delivery_channel",
                    "delivery_address",
                    "status",
                    "attempt_count",
                    "superseded_by_id",
                    "expires_at",
                    "used_at",
                    "created_at",
                    "correlation_id",
                ],
            ),
            mfa_policies_model: native_model(
                "udb.core.authn.entity.v1.MfaPolicy",
                &[
                    "policy_id",
                    "tenant_id",
                    "require_mfa",
                    "allow_sms",
                    "created_at",
                    "updated_at",
                ],
            ),
        }
    }

    fn users_relation(&self) -> String {
        self.users_model.relation.clone()
    }

    fn otps_relation(&self) -> String {
        self.otps_model.relation.clone()
    }

    fn user_select_projection(&self) -> String {
        let m = &self.users_model;
        [
            m.text("user_id"),
            m.select("username"),
            m.select("email"),
            m.select("password_hash"),
            m.select("account_kind"),
            m.select("status"),
            m.select("tenant_id"),
            m.select("full_name"),
            m.text_or_empty_as("totp_secret_enc", "totp_secret_hash"),
            m.select("mfa_enabled"),
            m.select("failed_login_count"),
            uuid_or_empty_as_text(m, "created_by"),
            uuid_or_empty_as_text(m, "deleted_by"),
            m.text_or_empty("project_id"),
            m.text_or_empty("external_provider_id"),
            m.text_or_empty("external_subject"),
            m.json_text_as("profile_attributes_json", "profile_attributes_json"),
            m.text_or_empty("phone"),
            m.timestamp_unix_as("phone_verified_at", "phone_verified_at_unix"),
            m.text_or_empty("locale"),
            m.timestamp_unix_as("locked_until", "locked_until_unix"),
            m.timestamp_unix_as("email_verified_at", "email_verified_at_unix"),
            m.timestamp_unix_as("last_login_at", "last_login_at_unix"),
            m.timestamp_unix_as("created_at", "created_at_unix"),
            m.timestamp_unix_as("updated_at", "updated_at_unix"),
            m.timestamp_unix_as("deleted_at", "deleted_at_unix"),
            m.timestamp_unix_as(
                "password_change_required_at",
                "password_change_required_at_unix",
            ),
            m.timestamp_unix_as("sms_mfa_enrolled_at", "sms_mfa_enrolled_at_unix"),
        ]
        .join(", ")
    }

    fn otp_select_projection(&self) -> String {
        let m = &self.otps_model;
        [
            m.text("otp_id"),
            m.text("user_id"),
            m.select("otp_type"),
            m.select("code_hash"),
            m.select("delivery_channel"),
            m.text_or_empty("delivery_address"),
            m.select("status"),
            m.select("attempt_count"),
            m.text_or_empty("superseded_by_id"),
            m.text_or_empty("correlation_id"),
            m.text_or_empty("tenant_id"),
            m.timestamp_unix_as("expires_at", "expires_at_unix"),
            m.timestamp_unix_as("used_at", "used_at_unix"),
            m.timestamp_unix_as("created_at", "created_at_unix"),
        ]
        .join(", ")
    }
}

impl PostgresUserStore {
    /// `put_user` over any executor — `&self.pool` for a standalone write, or a
    /// `&mut PgConnection` so the upsert commits inside the caller's transaction
    /// (used by `put_user_in_tx` for enterprise auth-mutation atomicity).
    pub(crate) async fn put_user_on<'c, E>(
        &self,
        executor: E,
        record: UserRecord,
    ) -> Result<(), String>
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        let mut row = LogicalRecord::new();
        row.insert("user_id".to_string(), LogicalValue::String(record.user_id));
        row.insert(
            "username".to_string(),
            LogicalValue::String(record.username),
        );
        row.insert("email".to_string(), LogicalValue::String(record.email));
        row.insert(
            "password_hash".to_string(),
            LogicalValue::String(record.password_hash),
        );
        row.insert(
            "account_kind".to_string(),
            LogicalValue::String(record.account_kind.to_db().to_string()),
        );
        row.insert(
            "status".to_string(),
            LogicalValue::String(record.status.to_db().to_string()),
        );
        row.insert(
            "tenant_id".to_string(),
            LogicalValue::String(record.tenant_id),
        );
        row.insert(
            "full_name".to_string(),
            LogicalValue::String(record.full_name),
        );
        row.insert(
            "totp_secret_enc".to_string(),
            LogicalValue::String(record.totp_secret_hash),
        );
        row.insert(
            "mfa_enabled".to_string(),
            LogicalValue::Bool(record.mfa_enabled),
        );
        row.insert(
            "failed_login_count".to_string(),
            LogicalValue::Int(record.failed_login_count.into()),
        );
        row.insert(
            "locked_until".to_string(),
            logical_ts_or_null(record.locked_until_unix)?,
        );
        row.insert(
            "email_verified_at".to_string(),
            logical_ts_or_null(record.email_verified_at_unix)?,
        );
        row.insert(
            "last_login_at".to_string(),
            logical_ts_or_null(record.last_login_at_unix)?,
        );
        row.insert("created_by".to_string(), uuid_or_null(&record.created_by));
        row.insert(
            "created_at".to_string(),
            logical_ts(record.created_at_unix)?,
        );
        row.insert(
            "updated_at".to_string(),
            logical_ts(record.updated_at_unix)?,
        );
        row.insert(
            "deleted_at".to_string(),
            logical_ts_or_null(record.deleted_at_unix)?,
        );
        row.insert("deleted_by".to_string(), uuid_or_null(&record.deleted_by));
        row.insert(
            "project_id".to_string(),
            LogicalValue::String(record.project_id),
        );
        row.insert(
            "external_provider_id".to_string(),
            LogicalValue::String(record.external_provider_id),
        );
        row.insert(
            "external_subject".to_string(),
            LogicalValue::String(record.external_subject),
        );
        row.insert(
            "profile_attributes_json".to_string(),
            LogicalValue::Json(
                serde_json::from_str(&json_object_or_empty(&record.profile_attributes_json))
                    .map_err(|err| format!("profile attributes JSON failed: {err}"))?,
            ),
        );
        execute_typed_write_on(
            executor,
            LogicalWrite {
                message_type: USER_MSG.to_string(),
                records: vec![row],
                conflict: ConflictStrategy::update(vec![
                    "username".to_string(),
                    "email".to_string(),
                    "password_hash".to_string(),
                    "account_kind".to_string(),
                    "status".to_string(),
                    "tenant_id".to_string(),
                    "full_name".to_string(),
                    "totp_secret_enc".to_string(),
                    "mfa_enabled".to_string(),
                    "failed_login_count".to_string(),
                    "locked_until".to_string(),
                    "email_verified_at".to_string(),
                    "last_login_at".to_string(),
                    "updated_at".to_string(),
                    "deleted_at".to_string(),
                    "deleted_by".to_string(),
                    "project_id".to_string(),
                    "external_provider_id".to_string(),
                    "external_subject".to_string(),
                    "profile_attributes_json".to_string(),
                ]),
                return_fields: Vec::new(),
            },
        )
        .await?;
        Ok(())
    }

    /// `put_otp` over any executor — `&self.pool` for a standalone write, or a
    /// `&mut PgConnection` so the OTP upsert commits inside the caller's
    /// transaction (used by `put_otp_in_tx` for `create_user` atomicity).
    pub(crate) async fn put_otp_on<'c, E>(
        &self,
        executor: E,
        record: OtpRecord,
    ) -> Result<(), String>
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        let mut row = LogicalRecord::new();
        row.insert("otp_id".to_string(), LogicalValue::String(record.otp_id));
        row.insert("user_id".to_string(), LogicalValue::String(record.user_id));
        row.insert(
            "otp_type".to_string(),
            LogicalValue::String(otp_type_to_db(record.otp_type).to_string()),
        );
        row.insert(
            "code_hash".to_string(),
            LogicalValue::String(record.code_hash),
        );
        row.insert(
            "delivery_channel".to_string(),
            LogicalValue::String(record.delivery_channel),
        );
        row.insert(
            "delivery_address".to_string(),
            LogicalValue::String(record.delivery_address),
        );
        row.insert(
            "status".to_string(),
            LogicalValue::String(otp_status_to_db(record.status).to_string()),
        );
        row.insert(
            "attempt_count".to_string(),
            LogicalValue::Int(record.attempt_count.into()),
        );
        row.insert(
            "superseded_by_id".to_string(),
            uuid_or_null(&record.superseded_by_id),
        );
        row.insert(
            "expires_at".to_string(),
            logical_ts(record.expires_at_unix)?,
        );
        row.insert(
            "used_at".to_string(),
            logical_ts_or_null(record.used_at_unix)?,
        );
        row.insert(
            "created_at".to_string(),
            logical_ts(record.created_at_unix)?,
        );
        row.insert(
            "correlation_id".to_string(),
            LogicalValue::String(record.correlation_id),
        );
        row.insert(
            "tenant_id".to_string(),
            if record.tenant_id.trim().is_empty() {
                LogicalValue::Null
            } else {
                LogicalValue::String(record.tenant_id)
            },
        );
        execute_typed_write_on(
            executor,
            LogicalWrite {
                message_type: OTP_MSG.to_string(),
                records: vec![row],
                conflict: ConflictStrategy::update(vec![
                    "status".to_string(),
                    "attempt_count".to_string(),
                    "superseded_by_id".to_string(),
                    "used_at".to_string(),
                ]),
                return_fields: Vec::new(),
            },
        )
        .await?;
        Ok(())
    }
    async fn latest_otp_created_at_on<'c, E>(
        &self,
        executor: E,
        user_id: &str,
        otp_type: i32,
    ) -> Result<Option<u64>, String>
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        let rel = self.otps_relation();
        let user_col = self.otps_model.q("user_id");
        let type_col = self.otps_model.q("otp_type");
        let created_col = self.otps_model.q("created_at");
        // The same query serves preflight reads and the authoritative read on
        // the locked issuance connection. OTP types use their short DB token.
        let epoch: Option<i64> = sqlx::query_scalar(&format!(
            "SELECT EXTRACT(EPOCH FROM MAX({created_col}))::BIGINT \
             FROM {rel} WHERE {user_col} = $1::UUID AND {type_col} = $2"
        ))
        .bind(user_id)
        .bind(otp_type_to_db(otp_type))
        .fetch_one(executor)
        .await
        .map_err(|err| format!("latest otp lookup failed: {err}"))?;
        Ok(epoch.map(|v| v.max(0) as u64))
    }
}

#[async_trait]
impl UserStore for PostgresUserStore {
    async fn put_user(&self, record: UserRecord) -> Result<(), String> {
        self.put_user_on(&self.pool, record).await
    }

    fn backing_pool(&self) -> Option<PgPool> {
        Some(self.pool.clone())
    }

    /// Atomic variant: upsert the user on the caller's transaction connection so
    /// it commits with the caller's other writes (e.g. its audit/outbox event).
    async fn put_user_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        record: UserRecord,
    ) -> Result<(), String> {
        self.put_user_on(&mut *conn, record).await
    }

    async fn get_user_by_id(&self, user_id: &str) -> Result<Option<UserRecord>, String> {
        self.get_user_by("user_id", user_id).await
    }

    async fn get_user_by_id_with_deleted(
        &self,
        user_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        if uuid::Uuid::parse_str(user_id.trim()).is_err() {
            return Ok(None);
        }
        let row = sqlx::query(&format!(
            "SELECT {} FROM {} WHERE {} = $1::UUID",
            self.user_select_projection(),
            self.users_relation(),
            self.users_model.q("user_id"),
        ))
        .bind(user_id.trim())
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get user failed: {err}"))?;
        row.as_ref()
            .map(user_from_row)
            .transpose()
            .map_err(|err| format!("decode user failed: {err}"))
    }

    async fn get_user_by_username(&self, username: &str) -> Result<Option<UserRecord>, String> {
        self.get_user_by("username", username).await
    }

    async fn get_user_by_email(&self, email: &str) -> Result<Option<UserRecord>, String> {
        self.get_user_by("email", email).await
    }

    async fn get_user_by_id_in_tenant(
        &self,
        user_id: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        self.get_user_by_in_tenant("user_id", user_id, tenant_id)
            .await
    }

    async fn get_user_by_username_in_tenant(
        &self,
        username: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        self.get_user_by_in_tenant("username", username, tenant_id)
            .await
    }

    async fn get_user_by_email_in_tenant(
        &self,
        email: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        self.get_user_by_in_tenant("email", email, tenant_id).await
    }

    async fn list_users(
        &self,
        tenant_id: &str,
        account_kind: AccountKind,
        status: AccountStatus,
    ) -> Result<Vec<UserRecord>, String> {
        let rel = self.users_relation();
        let projection = self.user_select_projection();
        let tenant_id_col = self.users_model.q("tenant_id");
        let account_kind_col = self.users_model.q("account_kind");
        let status_col = self.users_model.q("status");
        let created_at = self.users_model.q("created_at");
        let deleted_at = self.users_model.q("deleted_at");
        let account_kind_filter = account_kind.to_db();
        let status_filter = status.to_db();
        // An invitation's not-yet-accepted invitee account is an internal
        // placeholder (it only anchors the acceptance code or passkey), not a
        // tenant member: keep it out of user listings.
        let invitee_placeholder = format!(
            "({status_col} = 'PENDING_VERIFICATION' AND {username} LIKE 'invitee-%' AND COALESCE({profile} ->> 'invitation_id', '') <> '')",
            username = self.users_model.q("username"),
            profile = self.users_model.q("profile_attributes_json"),
        );
        let rows = sqlx::query(&format!(
            "SELECT {projection} \
             FROM {rel} WHERE {deleted_at} IS NULL AND ($1 = '' OR {tenant_id_col} = $1) AND ($2 = 'UNSPECIFIED' OR {account_kind_col} = $2) AND ($3 = 'UNSPECIFIED' OR {status_col} = $3) AND NOT {invitee_placeholder} ORDER BY {created_at} DESC"
        ))
        .bind(tenant_id)
        .bind(account_kind_filter)
        .bind(status_filter)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| format!("list users failed: {err}"))?;
        rows.iter()
            .map(user_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode users failed: {err}"))
    }

    async fn list_users_page(
        &self,
        tenant_id: &str,
        account_kind: AccountKind,
        status: AccountStatus,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<UserRecord>, usize), String> {
        let rel = self.users_relation();
        let projection = self.user_select_projection();
        let tenant_id_col = self.users_model.q("tenant_id");
        let account_kind_col = self.users_model.q("account_kind");
        let status_col = self.users_model.q("status");
        let created_at = self.users_model.q("created_at");
        let deleted_at = self.users_model.q("deleted_at");
        let account_kind_filter = account_kind.to_db();
        let status_filter = status.to_db();
        // An invitation's not-yet-accepted invitee account is an internal
        // placeholder (it only anchors the acceptance code or passkey), not a
        // tenant member: keep it out of user listings.
        let invitee_placeholder = format!(
            "({status_col} = 'PENDING_VERIFICATION' AND {username} LIKE 'invitee-%' AND COALESCE({profile} ->> 'invitation_id', '') <> '')",
            username = self.users_model.q("username"),
            profile = self.users_model.q("profile_attributes_json"),
        );
        let where_clause = format!(
            "{deleted_at} IS NULL AND ($1 = '' OR {tenant_id_col} = $1) AND ($2 = 'UNSPECIFIED' OR {account_kind_col} = $2) AND ($3 = 'UNSPECIFIED' OR {status_col} = $3) AND NOT {invitee_placeholder}"
        );
        let total = sqlx::query(&format!(
            "SELECT COUNT(*)::BIGINT AS total_count FROM {rel} WHERE {where_clause}"
        ))
        .bind(tenant_id)
        .bind(account_kind_filter)
        .bind(status_filter)
        .fetch_one(&self.pool)
        .await
        .map_err(|err| format!("count users failed: {err}"))?
        .try_get::<i64, _>("total_count")
        .map_err(|err| format!("decode user count failed: {err}"))?
        .max(0) as usize;
        let rows = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {where_clause} ORDER BY {created_at} DESC LIMIT $4 OFFSET $5"
        ))
        .bind(tenant_id)
        .bind(account_kind_filter)
        .bind(status_filter)
        .bind(limit as i64)
        .bind(offset as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| format!("list users failed: {err}"))?;
        let items = rows
            .iter()
            .map(user_from_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("decode users failed: {err}"))?;
        Ok((items, total))
    }

    async fn delete_user(
        &self,
        user_id: &str,
        deleted_by: &str,
        now_unix: u64,
    ) -> Result<bool, String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "deleted_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        assignments.insert(
            "deleted_by".to_string(),
            LogicalAssignment::Set {
                value: uuid_or_null(deleted_by),
            },
        );
        assignments.insert(
            "updated_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        let affected = execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: USER_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq("user_id", LogicalValue::String(user_id.to_string())),
                    LogicalFilter::IsNull("deleted_at".to_string()),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(affected > 0)
    }

    async fn put_otp(&self, record: OtpRecord) -> Result<(), String> {
        self.put_otp_on(&self.pool, record).await
    }

    async fn put_otp_with_cooldown(
        &self,
        record: OtpRecord,
        cooldown_secs: u64,
    ) -> Result<Option<u64>, String> {
        if cooldown_secs == 0 {
            self.put_otp(record).await?;
            return Ok(None);
        }
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|err| format!("OTP cooldown transaction begin failed: {err}"))?;
        // A durable owner-row lock serializes issuance across broker nodes,
        // including when no OTP of this type exists yet. The lookup and write
        // must use this same transaction; a separate preflight can race.
        let rel = self.users_relation();
        let user_col = self.users_model.q("user_id");
        let owner = sqlx::query(&format!(
            "/* udb_otp_cooldown_lock */ SELECT {user_col} FROM {rel} \
             WHERE {user_col} = $1::UUID FOR UPDATE"
        ))
        .bind(&record.user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| format!("OTP cooldown owner lock failed: {err}"))?;
        if owner.is_none() {
            return Err("OTP cooldown owner no longer exists".into());
        }
        if let Some(last) = self
            .latest_otp_created_at_on(&mut *tx, &record.user_id, record.otp_type)
            .await?
        {
            let ready_at = last.saturating_add(cooldown_secs);
            if record.created_at_unix < ready_at {
                return Ok(Some(ready_at));
            }
        }
        self.put_otp_on(&mut *tx, record).await?;
        tx.commit()
            .await
            .map_err(|err| format!("OTP cooldown commit failed: {err}"))?;
        Ok(None)
    }

    /// Atomic variant: upsert the OTP on the caller's transaction connection so
    /// it commits with the caller's other writes (e.g. `create_user`'s user
    /// upsert + audit/outbox event).
    async fn put_otp_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        record: OtpRecord,
    ) -> Result<(), String> {
        self.put_otp_on(&mut *conn, record).await
    }

    async fn get_otp(&self, otp_id: &str) -> Result<Option<OtpRecord>, String> {
        let rel = self.otps_relation();
        let projection = self.otp_select_projection();
        let otp_id_col = self.otps_model.q("otp_id");
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {otp_id_col} = $1::UUID"
        ))
        .bind(otp_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get otp failed: {err}"))?;
        row.as_ref()
            .map(otp_from_row)
            .transpose()
            .map_err(|err| format!("decode otp failed: {err}"))
    }

    async fn update_otp(&self, record: OtpRecord) -> Result<(), String> {
        self.put_otp(record).await
    }

    async fn latest_otp_created_at(
        &self,
        user_id: &str,
        otp_type: i32,
    ) -> Result<Option<u64>, String> {
        self.latest_otp_created_at_on(&self.pool, user_id, otp_type)
            .await
    }

    async fn reserve_otp_attempt(
        &self,
        otp_id: &str,
        max_attempts: i32,
    ) -> Result<Option<i32>, String> {
        let m = &self.otps_model;
        sqlx::query_scalar(&format!(
            "UPDATE {rel} SET {attempts} = {attempts} + 1 \
             WHERE {id} = $1::UUID AND {status} = $2 AND {attempts} < $3 RETURNING {attempts}",
            rel = m.relation,
            attempts = m.q("attempt_count"),
            id = m.q("otp_id"),
            status = m.q("status"),
        ))
        .bind(otp_id)
        .bind(otp_status_to_db(OtpStatus::Pending.as_i32()))
        .bind(max_attempts)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("count otp attempt failed: {err}"))
    }

    async fn consume_otp_pending(&self, otp_id: &str, now_unix: u64) -> Result<bool, String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "status".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String(otp_status_to_db(OtpStatus::Used.as_i32()).to_string()),
            },
        );
        assignments.insert(
            "used_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        let affected = execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: OTP_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq("otp_id", LogicalValue::String(otp_id.to_string())),
                    eq(
                        "status",
                        LogicalValue::String(
                            otp_status_to_db(OtpStatus::Pending.as_i32()).to_string(),
                        ),
                    ),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(affected > 0)
    }

    async fn replace_recovery_codes(
        &self,
        user_id: &str,
        tenant_id: &str,
        code_hashes: &[String],
    ) -> Result<(), String> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|err| format!("recovery codes tx begin failed: {err}"))?;
        execute_typed_delete_on(
            &mut *tx,
            LogicalDelete {
                message_type: RECOVERY_CODE_MSG.to_string(),
                filter: eq("user_id", LogicalValue::String(user_id.to_string())),
                return_fields: Vec::new(),
            },
        )
        .await
        .map_err(|err| format!("recovery codes clear failed: {err}"))?;
        for hash in code_hashes {
            let mut row = LogicalRecord::new();
            row.insert(
                "user_id".to_string(),
                LogicalValue::String(user_id.to_string()),
            );
            row.insert("code_hash".to_string(), LogicalValue::String(hash.clone()));
            row.insert(
                "tenant_id".to_string(),
                if tenant_id.trim().is_empty() {
                    LogicalValue::Null
                } else {
                    LogicalValue::String(tenant_id.to_string())
                },
            );
            execute_typed_write_on(
                &mut *tx,
                LogicalWrite {
                    message_type: RECOVERY_CODE_MSG.to_string(),
                    records: vec![row],
                    conflict: ConflictStrategy::Error,
                    return_fields: Vec::new(),
                },
            )
            .await
            .map_err(|err| format!("recovery code insert failed: {err}"))?;
        }
        tx.commit()
            .await
            .map_err(|err| format!("recovery codes tx commit failed: {err}"))
    }

    async fn consume_recovery_code(
        &self,
        user_id: &str,
        code_hash: &str,
        now_unix: u64,
    ) -> Result<bool, String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "used_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        let affected = execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: RECOVERY_CODE_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq("user_id", LogicalValue::String(user_id.to_string())),
                    eq("code_hash", LogicalValue::String(code_hash.to_string())),
                    LogicalFilter::IsNull("used_at".to_string()),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        Ok(affected > 0)
    }

    async fn put_mfa_policy(
        &self,
        tenant_id: &str,
        require_mfa: bool,
        allow_sms: Option<bool>,
    ) -> Result<(), String> {
        let mut row = LogicalRecord::new();
        let mut updated = vec!["require_mfa".to_string(), "updated_at".to_string()];
        if let Some(allow_sms) = allow_sms {
            row.insert("allow_sms".to_string(), LogicalValue::Bool(allow_sms));
            updated.push("allow_sms".to_string());
        }
        row.insert(
            "tenant_id".to_string(),
            LogicalValue::String(tenant_id.to_string()),
        );
        row.insert("require_mfa".to_string(), LogicalValue::Bool(require_mfa));
        row.insert(
            "updated_at".to_string(),
            LogicalValue::Timestamp(chrono::Utc::now()),
        );
        execute_typed_write(
            &self.pool,
            LogicalWrite {
                message_type: MFA_POLICY_MSG.to_string(),
                records: vec![row],
                conflict: ConflictStrategy::update_on(updated, vec!["tenant_id".to_string()]),
                return_fields: Vec::new(),
            },
        )
        .await?;
        Ok(())
    }

    async fn tenant_requires_mfa(&self, tenant_id: &str) -> Result<bool, String> {
        let rel = self.mfa_policies_model.relation.clone();
        let tenant_col = self.mfa_policies_model.q("tenant_id");
        let require_col = self.mfa_policies_model.q("require_mfa");
        let value: Option<bool> = sqlx::query_scalar(&format!(
            "SELECT {require_col} FROM {rel} WHERE {tenant_col} = $1"
        ))
        .bind(tenant_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get mfa policy failed: {err}"))?;
        Ok(value.unwrap_or(false))
    }

    async fn tenant_mfa_policy(&self, tenant_id: &str) -> Result<TenantMfaPolicy, String> {
        let m = &self.mfa_policies_model;
        let row: Option<(bool, Option<bool>)> = sqlx::query_as(&format!(
            "SELECT {require}, {sms} FROM {rel} WHERE {tenant} = $1",
            require = m.q("require_mfa"),
            sms = m.q("allow_sms"),
            rel = m.relation,
            tenant = m.q("tenant_id"),
        ))
        .bind(tenant_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get mfa policy failed: {err}"))?;
        Ok(row
            .map(|(require_mfa, allow_sms)| TenantMfaPolicy {
                require_mfa,
                allow_sms,
            })
            .unwrap_or_default())
    }

    async fn set_user_phone(&self, user_id: &str, phone: &str) -> Result<(), String> {
        set_user_phone_on(&self.pool, &self.users_model, user_id, phone).await?;
        Ok(())
    }

    async fn set_user_phone_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        user_id: &str,
        phone: &str,
    ) -> Result<(), String> {
        // The row was written earlier in this same transaction: a miss is a
        // broken invariant, not a no-op.
        let affected = set_user_phone_on(&mut *conn, &self.users_model, user_id, phone).await?;
        if affected != 1 {
            return Err(format!(
                "set user phone in transaction updated {affected} rows, expected 1"
            ));
        }
        Ok(())
    }

    async fn enroll_sms_factor(
        &self,
        user_id: &str,
        phone: &str,
        now_unix: u64,
    ) -> Result<bool, String> {
        let m = &self.users_model;
        let affected = sqlx::query(&format!(
            "UPDATE {rel} AS u SET \
                {enrolled} = GREATEST(to_timestamp($3::DOUBLE PRECISION), u.{verified}), \
                {totp} = CASE WHEN u.{mfa} THEN u.{totp} ELSE NULL END, \
                {mfa} = TRUE, {updated} = NOW() \
             WHERE u.{uid} = $1::UUID AND u.{phone} = $2 AND u.{verified} IS NOT NULL",
            rel = m.relation,
            enrolled = m.q("sms_mfa_enrolled_at"),
            verified = m.q("phone_verified_at"),
            totp = m.q("totp_secret_enc"),
            mfa = m.q("mfa_enabled"),
            updated = m.q("updated_at"),
            uid = m.q("user_id"),
            phone = m.q("phone"),
        ))
        .bind(user_id)
        .bind(phone)
        .bind(now_unix as f64)
        .execute(&self.pool)
        .await
        .map_err(|err| format!("enrol SMS second factor failed: {err}"))?
        .rows_affected();
        Ok(affected > 0)
    }

    async fn clear_sms_factor(&self, user_id: &str) -> Result<(), String> {
        let m = &self.users_model;
        sqlx::query(&format!(
            "UPDATE {rel} AS u SET {clear} WHERE u.{uid} = $1::UUID",
            rel = m.relation,
            clear = clear_sms_factor_assignments(m),
            uid = m.q("user_id"),
        ))
        .bind(user_id)
        .execute(&self.pool)
        .await
        .map_err(|err| format!("remove SMS second factor failed: {err}"))?;
        Ok(())
    }

    async fn mark_phone_verified(
        &self,
        user_id: &str,
        phone: &str,
        now_unix: u64,
    ) -> Result<bool, String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "phone_verified_at".to_string(),
            LogicalAssignment::Set {
                value: logical_ts(now_unix)?,
            },
        );
        assignments.insert("updated_at".to_string(), LogicalAssignment::ServerNow);
        let affected = execute_typed_update_on(
            &self.pool,
            LogicalUpdate {
                message_type: USER_MSG.to_string(),
                filter: LogicalFilter::And(vec![
                    eq("user_id", LogicalValue::String(user_id.to_string())),
                    eq("phone", LogicalValue::String(phone.to_string())),
                    LogicalFilter::IsNull("phone_verified_at".to_string()),
                ]),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        if affected > 0 {
            return Ok(true);
        }
        Ok(self
            .get_user_by_id(user_id)
            .await?
            .is_some_and(|user| user.phone == phone && user.phone_verified_at_unix > 0))
    }

    async fn set_password_change_required_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        user_id: &str,
        required_at_unix: Option<u64>,
    ) -> Result<(), String> {
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "password_change_required_at".to_string(),
            LogicalAssignment::Set {
                value: match required_at_unix {
                    Some(at) => logical_ts(at)?,
                    None => LogicalValue::Null,
                },
            },
        );
        assignments.insert("updated_at".to_string(), LogicalAssignment::ServerNow);
        let affected = execute_typed_update_on(
            &mut *conn,
            LogicalUpdate {
                message_type: USER_MSG.to_string(),
                filter: eq("user_id", LogicalValue::String(user_id.to_string())),
                assignments,
                return_fields: Vec::new(),
                require_affected: false,
            },
        )
        .await?;
        // The row was read and written earlier in this same transaction: a
        // miss is a broken invariant, not a no-op.
        if affected != 1 {
            return Err(format!(
                "set password_change_required updated {affected} rows, expected 1"
            ));
        }
        Ok(())
    }
}

impl PostgresUserStore {
    async fn get_user_by(&self, column: &str, value: &str) -> Result<Option<UserRecord>, String> {
        // A non-UUID value can never match the UUID user_id column - return
        // "no such user" instead of letting the $1::UUID cast surface as a raw
        // DB INTERNAL (22P02), so callers produce their typed precondition
        // errors rather than an opaque 500.
        if column == "user_id" && uuid::Uuid::parse_str(value.trim()).is_err() {
            return Ok(None);
        }
        let rel = self.users_relation();
        let col = self.users_model.q(column);
        let projection = self.user_select_projection();
        let deleted_at = self.users_model.q("deleted_at");
        let value_expr = if column == "user_id" {
            "$1::UUID"
        } else {
            "$1"
        };
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {col} = {value_expr} AND {deleted_at} IS NULL"
        ))
        .bind(value)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get user failed: {err}"))?;
        row.as_ref()
            .map(user_from_row)
            .transpose()
            .map_err(|err| format!("decode user failed: {err}"))
    }

    async fn get_user_by_in_tenant(
        &self,
        column: &str,
        value: &str,
        tenant_id: &str,
    ) -> Result<Option<UserRecord>, String> {
        if tenant_id.trim().is_empty() {
            return Ok(None);
        }
        // A non-UUID value can never match the UUID user_id column - return
        // "no such user" instead of letting the $1::UUID cast surface as a raw
        // DB INTERNAL (22P02), so callers produce their typed precondition
        // errors rather than an opaque 500.
        if column == "user_id" && uuid::Uuid::parse_str(value.trim()).is_err() {
            return Ok(None);
        }
        let rel = self.users_relation();
        let col = self.users_model.q(column);
        let tenant_col = self.users_model.q("tenant_id");
        let projection = self.user_select_projection();
        let deleted_at = self.users_model.q("deleted_at");
        let value_expr = if column == "user_id" {
            "$1::UUID"
        } else {
            "$1"
        };
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {col} = {value_expr} AND {tenant_col} = $2 AND {deleted_at} IS NULL"
        ))
        .bind(value)
        .bind(tenant_id.trim())
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("get tenant-scoped user failed: {err}"))?;
        row.as_ref()
            .map(user_from_row)
            .transpose()
            .map_err(|err| format!("decode tenant-scoped user failed: {err}"))
    }
}

/// How old a session's last_active_at may be before validation writes it again.
/// Validation runs on every bearer call; writing on each one made every call a
/// durable write that queued on the session row. A stale stamp only makes the idle
/// check stricter, by at most this interval, so it stays a small part of the idle
/// TTL: a tenth of it, at most 60 s, at least 1 s.
pub fn session_touch_interval_secs(idle_ttl_secs: u64) -> i64 {
    const MAX_TOUCH_INTERVAL_SECS: u64 = 60;
    let interval = if idle_ttl_secs == 0 {
        MAX_TOUCH_INTERVAL_SECS
    } else {
        (idle_ttl_secs / 10).clamp(1, MAX_TOUCH_INTERVAL_SECS)
    };
    interval as i64
}

/// Validate a raw session id against the store at `now_unix`, returning the
/// record only when it exists and is active. Hashing keeps raw ids out of storage.
pub async fn validate_session(
    store: &dyn SessionStore,
    raw_session_id: &str,
    hash_key: &[u8],
    now_unix: u64,
    idle_ttl_secs: u64,
) -> Result<Option<SessionRecord>, String> {
    let hash = hash_secret(raw_session_id, hash_key);
    store
        .validate_and_touch(&hash, now_unix, idle_ttl_secs, None)
        .await
}

/// Validate a session-backed JWT without touching a different durable identity.
pub async fn validate_session_for_scope(
    store: &dyn SessionStore,
    raw_session_id: &str,
    hash_key: &[u8],
    now_unix: u64,
    idle_ttl_secs: u64,
    expected: &SessionValidationScope,
) -> Result<Option<SessionRecord>, String> {
    let hash = hash_secret(raw_session_id, hash_key);
    store
        .validate_and_touch(&hash, now_unix, idle_ttl_secs, Some(expected))
        .await
}

/// Refresh an active session: extend its absolute expiry to `now_unix +
/// ttl_secs` and stamp `updated_at`. Returns the refreshed record, or `None`
/// when the session is missing or already inactive (expired, idle or revoked
/// sessions cannot be revived, also not by a refresh that races the revocation).
pub async fn refresh_session(
    store: &dyn SessionStore,
    raw_session_id: &str,
    hash_key: &[u8],
    now_unix: u64,
    ttl_secs: u64,
    idle_ttl_secs: u64,
) -> Result<Option<SessionRecord>, String> {
    let hash = hash_secret(raw_session_id, hash_key);
    store
        .extend(
            &hash,
            now_unix,
            idle_ttl_secs,
            now_unix.saturating_add(ttl_secs),
        )
        .await
}

/// When a predecessor rotated with an overlap stops working: `now + overlap`,
/// but never later than the expiry it already had (`0` = none).
pub fn overlap_end(expires_at_unix: u64, now_unix: u64, overlap_secs: u64) -> u64 {
    let end = now_unix.saturating_add(overlap_secs);
    match expires_at_unix {
        0 => end,
        expires => expires.min(end),
    }
}

/// Validate a raw API key (`<prefix>.<secret>`) against the store: prefix lookup
/// then constant-form hash compare, returning the record only when active.
pub async fn validate_api_key(
    store: &dyn ApiKeyStore,
    raw_key: &str,
    hash_key: &[u8],
    now_unix: u64,
) -> Result<Option<ApiKeyRecord>, String> {
    let prefix = api_key_prefix(raw_key);
    let Some(rec) = store.get_by_prefix(&prefix).await? else {
        return Ok(None);
    };
    if !constant_time_eq(&rec.key_hash, &hash_secret(raw_key, hash_key)) {
        return Ok(None);
    }
    Ok(rec.is_active(now_unix).then_some(rec))
}

/// Rotate an API key: store `new_raw_key` (carrying the principal/tenant/scopes
/// from `template`) and revoke the old key by prefix. Returns the new record.
/// The two raw keys are never stored — only their `hash_secret` digests.
pub async fn rotate_api_key(
    store: &dyn ApiKeyStore,
    old_key_prefix: &str,
    new_raw_key: &str,
    hash_key: &[u8],
    now_unix: u64,
    template: ApiKeyRecord,
) -> Result<ApiKeyRecord, String> {
    let previous = store
        .get_by_prefix(old_key_prefix)
        .await?
        .ok_or_else(|| ApiKeyMutationError::Stale.to_string())?;
    if template.principal_id != previous.principal_id
        || template.tenant_id != previous.tenant_id
        || template.project_id != previous.project_id
        || template.scopes != previous.scopes
        || template.expires_at_unix != previous.expires_at_unix
    {
        return Err(ApiKeyMutationError::Stale.to_string());
    }
    let mut new_rec = previous.clone();
    new_rec.key_prefix = api_key_prefix(new_raw_key);
    new_rec.key_hash = hash_secret(new_raw_key, hash_key);
    new_rec.created_at_unix = now_unix;
    new_rec.revoked_at_unix = 0;
    // #209: atomic insert-new + revoke-old (single transaction in the Postgres
    // store) so a revoke failure can't leave both keys active. Avoids the prior
    // `put(clone())` + separate `revoke()` split-brain window.
    store
        .rotate_scoped(&previous, new_rec.clone(), now_unix)
        .await
        .map_err(|err| err.to_string())?;
    Ok(new_rec)
}

/// Constant-time equality for secret digests — avoids the byte-wise early-exit
/// timing leak of `==`. In practice both inputs are fixed-length HMAC hex
/// digests, so a length mismatch (only on a corrupt/absent stored hash) returns
/// false without revealing which position differed.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Argon2id hasher peppered with the deployment hash key (used as the Argon2
/// "secret" parameter). The pepper means a leaked password-hash column alone
/// cannot be brute-forced offline without also stealing the server secret.
fn argon2_with_pepper(hash_key: &[u8]) -> argon2::Argon2<'_> {
    if hash_key.is_empty() {
        argon2::Argon2::default()
    } else {
        argon2::Argon2::new_with_secret(
            hash_key,
            argon2::Algorithm::Argon2id,
            argon2::Version::V0x13,
            argon2::Params::default(),
        )
        .unwrap_or_else(|_| argon2::Argon2::default())
    }
}

/// Hash a password with Argon2id (PHC string, self-describing salt + params).
/// Replaces the previous keyed-HMAC scheme; [`verify_password`] still accepts
/// legacy `hmac-sha256:` hashes so existing credentials keep working and are
/// transparently re-hashed on the next password change.
pub fn hash_password(password: &str, hash_key: &[u8]) -> String {
    use argon2::PasswordHasher;
    use argon2::password_hash::SaltString;

    // A random per-password salt from UUIDv4 entropy (no extra RNG dependency).
    let salt_bytes = *uuid::Uuid::new_v4().as_bytes();
    match SaltString::encode_b64(&salt_bytes) {
        Ok(salt) => match argon2_with_pepper(hash_key).hash_password(password.as_bytes(), &salt) {
            Ok(hash) => hash.to_string(),
            // Argon2 only errors on pathological params; fall back to the keyed
            // HMAC so account creation never hard-fails on a hashing hiccup.
            Err(_) => hash_secret(&format!("password:{password}"), hash_key),
        },
        Err(_) => hash_secret(&format!("password:{password}"), hash_key),
    }
}

/// Verify a password against either an Argon2id PHC hash (new) or a legacy
/// keyed-HMAC hash (`hmac-sha256:`), so the KDF upgrade is non-breaking.
pub fn verify_password(password: &str, hash_key: &[u8], stored_hash: &str) -> bool {
    use argon2::PasswordVerifier;
    use argon2::password_hash::PasswordHash;

    if stored_hash.is_empty() {
        return false;
    }
    if stored_hash.starts_with("$argon2") {
        return match PasswordHash::new(stored_hash) {
            Ok(parsed) => argon2_with_pepper(hash_key)
                .verify_password(password.as_bytes(), &parsed)
                .is_ok(),
            Err(_) => false,
        };
    }
    // Legacy keyed-HMAC fallback (constant-time) for pre-Argon2 stored hashes.
    constant_time_eq(
        &hash_secret(&format!("password:{password}"), hash_key),
        stored_hash,
    )
}

/// True when a stored hash uses the legacy keyed-HMAC scheme and should be
/// re-hashed with Argon2id on the next successful authentication.
pub fn password_hash_needs_upgrade(stored_hash: &str) -> bool {
    !stored_hash.is_empty() && !stored_hash.starts_with("$argon2")
}

/// Password complexity policy, configurable via env — makes real the contract
/// the authn proto advertises ("Min 10 chars; 1 upper, 1 lower, 1 digit, 1
/// special"). Centralized so every password-setting RPC enforces the same rules
/// instead of an ad-hoc length check per call site.
#[derive(Debug, Clone)]
pub struct PasswordPolicy {
    pub min_length: usize,
    pub max_length: usize,
    pub require_upper: bool,
    pub require_lower: bool,
    pub require_digit: bool,
    pub require_symbol: bool,
}

impl Default for PasswordPolicy {
    fn default() -> Self {
        Self {
            min_length: 10,
            max_length: 1024,
            require_upper: true,
            require_lower: true,
            require_digit: true,
            require_symbol: true,
        }
    }
}

impl PasswordPolicy {
    /// Read the policy from the environment, falling back to the secure default.
    /// Knobs: `UDB_PASSWORD_MIN_LENGTH`, `UDB_PASSWORD_MAX_LENGTH`,
    /// `UDB_PASSWORD_REQUIRE_{UPPER,LOWER,DIGIT,SYMBOL}`.
    pub fn from_env() -> Self {
        let d = Self::default();
        Self {
            min_length: password_env_usize("UDB_PASSWORD_MIN_LENGTH", d.min_length),
            max_length: password_env_usize("UDB_PASSWORD_MAX_LENGTH", d.max_length),
            require_upper: password_env_flag("UDB_PASSWORD_REQUIRE_UPPER", d.require_upper),
            require_lower: password_env_flag("UDB_PASSWORD_REQUIRE_LOWER", d.require_lower),
            require_digit: password_env_flag("UDB_PASSWORD_REQUIRE_DIGIT", d.require_digit),
            require_symbol: password_env_flag("UDB_PASSWORD_REQUIRE_SYMBOL", d.require_symbol),
        }
    }

    /// Validate `password`, returning a human-readable reason on rejection.
    pub fn validate(&self, password: &str) -> Result<(), String> {
        let len = password.chars().count();
        if len < self.min_length {
            return Err(format!(
                "password must be at least {} characters",
                self.min_length
            ));
        }
        if len > self.max_length {
            return Err(format!(
                "password must be at most {} characters",
                self.max_length
            ));
        }
        if self.require_upper && !password.chars().any(char::is_uppercase) {
            return Err("password must contain an uppercase letter".to_string());
        }
        if self.require_lower && !password.chars().any(char::is_lowercase) {
            return Err("password must contain a lowercase letter".to_string());
        }
        if self.require_digit && !password.chars().any(|c| c.is_ascii_digit()) {
            return Err("password must contain a digit".to_string());
        }
        if self.require_symbol
            && !password
                .chars()
                .any(|c| !c.is_alphanumeric() && !c.is_whitespace())
        {
            return Err("password must contain a symbol".to_string());
        }
        Ok(())
    }
}

fn password_env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn password_env_flag(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

/// Whether [`deliver_otp`] can reach the operator's gateway at all: the
/// webhook URL is configured and this build carries the HTTP client. A caller
/// that must not create an account whose only code channel cannot be delivered
/// (a phone-only `CreateUser`) checks this BEFORE committing.
pub fn otp_delivery_webhook_configured() -> bool {
    cfg!(feature = "http-client")
        && std::env::var("UDB_OTP_DELIVERY_WEBHOOK_URL")
            .ok()
            .is_some_and(|url| !url.trim().is_empty())
}

/// Best-effort outbound OTP delivery: [`try_deliver_otp`] with the failure
/// logged instead of returned.
pub async fn deliver_otp(
    channel: &str,
    address: &str,
    code: &str,
    otp_type: i32,
    user_id: &str,
    link: Option<&str>,
) {
    match try_deliver_otp(channel, address, code, otp_type, user_id, link).await {
        Ok(()) => tracing::info!(channel, "OTP delivered via webhook"),
        Err(reason) => tracing::error!(channel, reason = %reason, "OTP not delivered via webhook"),
    }
}

/// Outbound OTP delivery to the operator's channel gateway via a
/// generic HTTP webhook. The operator sets `UDB_OTP_DELIVERY_WEBHOOK_URL` (and
/// optionally `UDB_OTP_DELIVERY_AUTH_HEADER`) to their email/SMS relay; UDB POSTs
/// `{channel, address, code, otp_type, user_id}` as JSON, plus `link` when the
/// code is sent as a link the relay must deliver (a magic link). `Ok` only when
/// the relay answered 2xx. The error names what went wrong and never carries the
/// code, the address or the relay URL.
pub async fn try_deliver_otp(
    channel: &str,
    address: &str,
    code: &str,
    otp_type: i32,
    user_id: &str,
    link: Option<&str>,
) -> Result<(), String> {
    let Some(url) = std::env::var("UDB_OTP_DELIVERY_WEBHOOK_URL")
        .ok()
        .filter(|u| !u.trim().is_empty())
    else {
        return Err("UDB_OTP_DELIVERY_WEBHOOK_URL is not configured".to_string());
    };
    if !crate::runtime::security::outbound_delivery_enabled() {
        return Err(crate::runtime::security::OUTBOUND_DELIVERY_OFF.to_string());
    }
    #[cfg(feature = "http-client")]
    {
        // The body carries a live login code (or magic link): never send it over
        // plaintext to a non-loopback host while UDB_OUTBOUND_TLS_REQUIRED is on.
        crate::runtime::transport_policy::check_secret_url(
            url.trim(),
            "UDB_OTP_DELIVERY_WEBHOOK_URL",
        )?;
        let mut body = serde_json::json!({
            "channel": channel,
            "address": address,
            "code": code,
            "otp_type": otp_type,
            "user_id": user_id,
        });
        if let Some(link) = link {
            body["link"] = serde_json::Value::String(link.to_string());
        }
        let mut builder = otp_delivery_client().post(url.trim()).json(&body);
        if let Ok(auth) = std::env::var("UDB_OTP_DELIVERY_AUTH_HEADER") {
            if !auth.trim().is_empty() {
                builder = builder.header("authorization", auth);
            }
        }
        match builder.send().await {
            Ok(resp) if resp.status().is_success() => Ok(()),
            Ok(resp) => Err(format!("the webhook answered status {}", resp.status())),
            Err(err) => Err(format!("the webhook request failed: {}", err.without_url())),
        }
    }
    #[cfg(not(feature = "http-client"))]
    {
        let _ = (url, channel, address, code, otp_type, user_id, link);
        Err("this build lacks the http-client feature".to_string())
    }
}

#[cfg(feature = "http-client")]
fn otp_delivery_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        // Bounded so a slow relay cannot pile up OTP tasks, and no redirects so
        // an https:// relay cannot bounce the code to a plaintext URL.
        reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|err| panic!("OTP delivery HTTP client could not be built: {err}"))
    })
}

pub fn hash_otp_code(code: &str, hash_key: &[u8]) -> String {
    hash_secret(&format!("otp:{}", code.trim()), hash_key)
}

pub fn verify_otp_code(code: &str, hash_key: &[u8], stored_hash: &str) -> bool {
    !stored_hash.is_empty() && constant_time_eq(&hash_otp_code(code, hash_key), stored_hash)
}

/// Keyed digest of an MFA recovery code; consumed by matching this hash against
/// stored rows (never stored or compared in plaintext).
pub fn hash_recovery_code(code: &str, hash_key: &[u8]) -> String {
    hash_secret(&format!("recovery:{}", code.trim()), hash_key)
}

#[cfg(test)]
mod tests;
