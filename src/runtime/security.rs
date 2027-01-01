#![allow(clippy::result_large_err)]

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Mutex, OnceLock, RwLock};
use tonic::{Request, Status};
use x509_parser::prelude::parse_x509_certificate;

use crate::broker::resolve_table_for_message;
use crate::generation::{CatalogManifest, ManifestColumn};
use crate::runtime::authz::{AuthzPolicy, Effect};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SecurityContext {
    pub tenant_id: String,
    pub purpose: String,
    /// True only when `purpose` came from the verified credential (a signed
    /// token claim). A purpose taken from the `x-purpose` request header is the
    /// caller's own statement: it is recorded and audited, but it never unlocks
    /// PII or encrypted columns.
    #[serde(default)]
    pub purpose_verified: bool,
    pub correlation_id: String,
    pub user_id: String,
    pub scopes: Vec<String>,
    pub service_identity: String,
    /// Verified credential kind (`udb.core.common.v1.CredentialType`).
    #[serde(default)]
    pub credential_type: i32,
    /// Non-secret durable credential lineage (`jti`, key prefix, binding ID).
    #[serde(default)]
    pub credential_id: String,
    /// Authentication method recorded by the verified credential issuer.
    #[serde(default)]
    pub auth_method: String,
    /// Absolute verified credential expiry in Unix seconds. `0` means the
    /// credential itself has no expiry; long-lived streams still impose a
    /// bounded reconnect age so revocation and policy changes are rechecked.
    #[serde(default)]
    pub expires_at_unix: i64,
    pub trace_id: String,
    /// Optional project identifier extracted from `x-udb-project-id` header.
    /// Empty string means single-project mode (default).
    pub project_id: String,
    pub consistency: String,
    pub max_replica_lag_ms: u64,
    pub client_catalog_version: String,
    pub target_backend: String,
    pub target_instance: String,
    pub routing_policy: String,
    pub primary_read: bool,
    pub eventual_consistency_allowed: bool,
    pub read_fence_json: String,
    /// Per-key data-plane budget carried from the verified credential
    /// (`api_keys.rate_limit_per_minute`), so the rate limiter can apply a
    /// per-principal override without a per-request store lookup. `0` = none
    /// (the tenant default applies). Only populated for API-key principals.
    #[serde(default)]
    pub rate_limit_per_minute: i64,
}

/// Phase 9: Security configuration
static INSTALLED_SECURITY_CONFIG: OnceLock<Mutex<SecurityConfig>> = OnceLock::new();

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    /// Require TLS for production gRPC
    pub tls_required: bool,
    /// Require TLS for PostgreSQL connections
    pub pg_tls_required: bool,
    /// Require TLS for Redis connections
    pub redis_tls_required: bool,
    /// Require TLS for Kafka connections
    pub kafka_tls_required: bool,
    /// Require service identity on all non-health RPCs
    pub service_identity_required: bool,
    /// JWT public key path or inline PEM
    pub jwt_public_key: Option<String>,
    /// mTLS required (vs optional header fallback)
    pub mtls_required: bool,
    /// Allow header-based scopes (dev only)
    pub allow_header_scopes: bool,
    /// Field-level encryption key rotation enabled
    pub encryption_key_rotation_enabled: bool,
    /// Current encryption key ID
    pub current_encryption_key_id: String,
    /// Audit sink URL (HTTP endpoint for audit logs)
    pub audit_sink_url: String,
    /// PII-safe logging enabled
    pub pii_safe_logging: bool,
    /// Metric endpoint allowlist (comma-separated IPs or CIDRs)
    pub metric_endpoint_allowlist: Vec<String>,
    /// Expected JWT issuer (`UDB_JWT_ISSUER`). `None` disables issuer validation.
    pub jwt_issuer: Option<String>,
    /// Expected JWT audience (`UDB_JWT_AUDIENCE`). `None` disables audience
    /// validation (tokens are accepted regardless of any `aud` claim).
    pub jwt_audience: Option<String>,
    /// Allowed JWT signing algorithms (`UDB_JWT_ALLOWED_ALGS`, comma-separated,
    /// e.g. `RS256,EdDSA`). Empty = the default asymmetric set.
    pub jwt_allowed_algs: Vec<String>,
    /// Clock-skew leeway in seconds applied to `exp`/`nbf`
    /// (`UDB_JWT_CLOCK_SKEW_SECONDS`). Defaults to 60.
    pub jwt_clock_skew_secs: u64,
    /// JWKS endpoint for asymmetric JWT verification (`UDB_JWT_JWKS_URL`).
    pub jwt_jwks_url: Option<String>,
    /// JWKS cache TTL (`UDB_JWT_JWKS_CACHE_TTL_SECONDS`). Defaults to 300.
    pub jwt_jwks_cache_ttl_secs: u64,
    /// RSA private key (inline PEM or path) UDB uses to *sign* the access tokens
    /// it issues (`UDB_JWT_PRIVATE_KEY`). `None` disables UDB-issued JWTs — login
    /// then falls back to server-side session tokens only.
    pub jwt_private_key: Option<String>,
    /// Lifetime of UDB-issued access tokens in seconds
    /// (`UDB_JWT_ACCESS_TTL_SECONDS`). Defaults to 900 (15 minutes).
    pub jwt_access_ttl_secs: u64,
    /// Longest lifetime a delegated job token (`ExchangeTokenForJob`) may have,
    /// in seconds (`UDB_DELEGATED_TOKEN_MAX_TTL`: plain seconds or a number
    /// with an `s`/`m`/`h`/`d` suffix). Defaults to 86400 (24 hours).
    pub delegated_token_max_ttl_secs: u64,
}

// Manual `Debug` redacting the inline RSA `jwt_private_key` UDB signs tokens
// with. The JWT *public* key, issuer/audience and JWKS URL are non-secret and
// print normally.
impl std::fmt::Debug for SecurityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityConfig")
            .field("tls_required", &self.tls_required)
            .field("pg_tls_required", &self.pg_tls_required)
            .field("redis_tls_required", &self.redis_tls_required)
            .field("kafka_tls_required", &self.kafka_tls_required)
            .field("service_identity_required", &self.service_identity_required)
            .field("jwt_public_key", &self.jwt_public_key)
            .field("mtls_required", &self.mtls_required)
            .field("allow_header_scopes", &self.allow_header_scopes)
            .field(
                "encryption_key_rotation_enabled",
                &self.encryption_key_rotation_enabled,
            )
            .field("current_encryption_key_id", &self.current_encryption_key_id)
            .field("audit_sink_url", &self.audit_sink_url)
            .field("pii_safe_logging", &self.pii_safe_logging)
            .field("metric_endpoint_allowlist", &self.metric_endpoint_allowlist)
            .field("jwt_issuer", &self.jwt_issuer)
            .field("jwt_audience", &self.jwt_audience)
            .field("jwt_allowed_algs", &self.jwt_allowed_algs)
            .field("jwt_clock_skew_secs", &self.jwt_clock_skew_secs)
            .field("jwt_jwks_url", &self.jwt_jwks_url)
            .field("jwt_jwks_cache_ttl_secs", &self.jwt_jwks_cache_ttl_secs)
            .field(
                "jwt_private_key",
                &self.jwt_private_key.as_ref().map(|_| "[redacted]"),
            )
            .field("jwt_access_ttl_secs", &self.jwt_access_ttl_secs)
            .field(
                "delegated_token_max_ttl_secs",
                &self.delegated_token_max_ttl_secs,
            )
            .finish()
    }
}

#[cfg(test)]
mod secret_no_leak {
    use super::*;

    #[test]
    fn security_config_debug_redacts_private_key() {
        let canary = "udb-canary-SECRET";
        let cfg = SecurityConfig {
            jwt_private_key: Some(canary.to_string()),
            ..Default::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(
            !dbg.contains(canary),
            "SecurityConfig leaked jwt_private_key: {dbg}"
        );
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            tls_required: true,
            pg_tls_required: true,
            redis_tls_required: true,
            kafka_tls_required: true,
            service_identity_required: true,
            jwt_public_key: None,
            mtls_required: true,
            allow_header_scopes: false,
            encryption_key_rotation_enabled: false,
            current_encryption_key_id: "default".to_string(),
            audit_sink_url: String::new(),
            pii_safe_logging: true,
            metric_endpoint_allowlist: Vec::new(),
            jwt_issuer: None,
            jwt_audience: None,
            jwt_allowed_algs: Vec::new(),
            jwt_clock_skew_secs: 60,
            jwt_jwks_url: None,
            jwt_jwks_cache_ttl_secs: 300,
            jwt_private_key: None,
            jwt_access_ttl_secs: 900,
            delegated_token_max_ttl_secs: DEFAULT_DELEGATED_TOKEN_MAX_TTL_SECS,
        }
    }
}

impl SecurityConfig {
    pub fn install_global(config: Self) {
        let cell = INSTALLED_SECURITY_CONFIG.get_or_init(|| Mutex::new(Self::from_env()));
        if let Ok(mut guard) = cell.lock() {
            *guard = config;
        }
    }

    /// Central resolver for a PEM value that may be supplied either inline
    /// (starts with `-----BEGIN`) or as a filesystem path. Returns `None` for an
    /// empty/whitespace value; surfaces a read error for a non-empty path that
    /// cannot be read. Single source of truth so signing, JWKS publication and
    /// the registry seed all interpret `UDB_JWT_*` keys identically.
    pub fn resolve_pem(key_src: &str) -> Result<Option<String>, String> {
        let trimmed = key_src.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        if trimmed.contains("-----BEGIN") {
            return Ok(Some(key_src.to_string()));
        }
        std::fs::read_to_string(trimmed)
            .map(Some)
            .map_err(|e| format!("failed to read PEM from path '{trimmed}': {e}"))
    }

    /// Private signing PEM (`UDB_JWT_PRIVATE_KEY`), resolved inline-or-path.
    pub fn jwt_private_pem(&self) -> Option<String> {
        self.jwt_private_key
            .as_deref()
            .and_then(|src| Self::resolve_pem(src).ok().flatten())
    }

    /// Public verification PEM (`UDB_JWT_PUBLIC_KEY`), resolved inline-or-path.
    pub fn jwt_public_pem(&self) -> Option<String> {
        self.jwt_public_key
            .as_deref()
            .and_then(|src| Self::resolve_pem(src).ok().flatten())
    }

    pub fn current() -> Self {
        INSTALLED_SECURITY_CONFIG
            .get()
            .and_then(|cell| cell.lock().ok().map(|guard| guard.clone()))
            .unwrap_or_else(Self::from_env)
    }

    pub fn from_env() -> Self {
        let defaults = Self::default();

        // Detect production mode
        let is_production = std::env::var("UDB_ENV")
            .map(|v| v.to_lowercase() == "production" || v.to_lowercase() == "prod")
            .unwrap_or(false);

        Self {
            tls_required: std::env::var("UDB_TLS_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(is_production),
            pg_tls_required: std::env::var("UDB_PG_TLS_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(is_production),
            redis_tls_required: std::env::var("UDB_REDIS_TLS_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(is_production),
            kafka_tls_required: std::env::var("UDB_KAFKA_TLS_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(is_production),
            service_identity_required: std::env::var("UDB_SERVICE_IDENTITY_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(is_production),
            jwt_public_key: std::env::var("UDB_JWT_PUBLIC_KEY").ok(),
            mtls_required: std::env::var("UDB_MTLS_REQUIRED")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(true),
            // Parse as a boolean, not mere presence — `UDB_ALLOW_HEADER_SCOPES=0`
            // / `=false` must DISABLE the dev header-scope fallback, not enable it.
            allow_header_scopes: std::env::var("UDB_ALLOW_HEADER_SCOPES")
                .map(|v| {
                    matches!(
                        v.trim().to_ascii_lowercase().as_str(),
                        "1" | "true" | "yes" | "on"
                    )
                })
                .unwrap_or(false),
            encryption_key_rotation_enabled: std::env::var("UDB_ENCRYPTION_KEY_ROTATION")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(false),
            current_encryption_key_id: std::env::var("UDB_ENCRYPTION_KEY_ID")
                .unwrap_or(defaults.current_encryption_key_id),
            audit_sink_url: std::env::var("UDB_AUDIT_SINK_URL").unwrap_or_default(),
            pii_safe_logging: std::env::var("UDB_PII_SAFE_LOGGING")
                .map(|v| !matches!(v.as_str(), "0" | "false" | "no"))
                .unwrap_or(defaults.pii_safe_logging),
            metric_endpoint_allowlist: std::env::var("UDB_METRIC_ENDPOINT_ALLOWLIST")
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default(),
            jwt_issuer: non_empty_env("UDB_JWT_ISSUER"),
            jwt_audience: non_empty_env("UDB_JWT_AUDIENCE"),
            jwt_allowed_algs: csv_env("UDB_JWT_ALLOWED_ALGS"),
            jwt_clock_skew_secs: std::env::var("UDB_JWT_CLOCK_SKEW_SECONDS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(60),
            jwt_jwks_url: non_empty_env("UDB_JWT_JWKS_URL"),
            jwt_jwks_cache_ttl_secs: std::env::var("UDB_JWT_JWKS_CACHE_TTL_SECONDS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(300),
            jwt_private_key: non_empty_env("UDB_JWT_PRIVATE_KEY"),
            jwt_access_ttl_secs: std::env::var("UDB_JWT_ACCESS_TTL_SECONDS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(900),
            delegated_token_max_ttl_secs: delegated_token_max_ttl_from_env()
                .unwrap_or(DEFAULT_DELEGATED_TOKEN_MAX_TTL_SECS),
        }
    }

    pub fn merge_env(&mut self) {
        let is_production = std::env::var("UDB_ENV")
            .map(|v| v.to_lowercase() == "production" || v.to_lowercase() == "prod")
            .unwrap_or(false);
        if let Ok(v) = std::env::var("UDB_TLS_REQUIRED") {
            self.tls_required = !matches!(v.as_str(), "0" | "false" | "no");
        } else if is_production {
            self.tls_required = true;
        }
        if let Ok(v) = std::env::var("UDB_PG_TLS_REQUIRED") {
            self.pg_tls_required = !matches!(v.as_str(), "0" | "false" | "no");
        } else if is_production {
            self.pg_tls_required = true;
        }
        if let Ok(v) = std::env::var("UDB_REDIS_TLS_REQUIRED") {
            self.redis_tls_required = !matches!(v.as_str(), "0" | "false" | "no");
        } else if is_production {
            self.redis_tls_required = true;
        }
        if let Ok(v) = std::env::var("UDB_KAFKA_TLS_REQUIRED") {
            self.kafka_tls_required = !matches!(v.as_str(), "0" | "false" | "no");
        } else if is_production {
            self.kafka_tls_required = true;
        }
        if let Ok(v) = std::env::var("UDB_SERVICE_IDENTITY_REQUIRED") {
            self.service_identity_required = !matches!(v.as_str(), "0" | "false" | "no");
        } else if is_production {
            self.service_identity_required = true;
        }
        if let Ok(v) = std::env::var("UDB_JWT_PUBLIC_KEY") {
            self.jwt_public_key = Some(v);
        }
        if let Ok(v) = std::env::var("UDB_MTLS_REQUIRED") {
            self.mtls_required = !matches!(v.as_str(), "0" | "false" | "no");
        }
        if let Ok(v) = std::env::var("UDB_ALLOW_HEADER_SCOPES") {
            self.allow_header_scopes = matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            );
        }
        if let Ok(v) = std::env::var("UDB_ENCRYPTION_KEY_ROTATION") {
            self.encryption_key_rotation_enabled = !matches!(v.as_str(), "0" | "false" | "no");
        }
        if let Ok(v) = std::env::var("UDB_ENCRYPTION_KEY_ID") {
            self.current_encryption_key_id = v;
        }
        if let Ok(v) = std::env::var("UDB_AUDIT_SINK_URL") {
            self.audit_sink_url = v;
        }
        if let Ok(v) = std::env::var("UDB_PII_SAFE_LOGGING") {
            self.pii_safe_logging = !matches!(v.as_str(), "0" | "false" | "no");
        }
        if let Ok(raw) = std::env::var("UDB_METRIC_ENDPOINT_ALLOWLIST") {
            self.metric_endpoint_allowlist = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
        }
        if let Some(v) = non_empty_env("UDB_JWT_ISSUER") {
            self.jwt_issuer = Some(v);
        }
        if let Some(v) = non_empty_env("UDB_JWT_AUDIENCE") {
            self.jwt_audience = Some(v);
        }
        if std::env::var("UDB_JWT_ALLOWED_ALGS").is_ok() {
            self.jwt_allowed_algs = csv_env("UDB_JWT_ALLOWED_ALGS");
        }
        if let Ok(v) = std::env::var("UDB_JWT_CLOCK_SKEW_SECONDS")
            && let Ok(secs) = v.parse::<u64>()
        {
            self.jwt_clock_skew_secs = secs;
        }
        if let Some(v) = non_empty_env("UDB_JWT_JWKS_URL") {
            self.jwt_jwks_url = Some(v);
        }
        if let Ok(v) = std::env::var("UDB_JWT_JWKS_CACHE_TTL_SECONDS")
            && let Ok(secs) = v.parse::<u64>()
        {
            self.jwt_jwks_cache_ttl_secs = secs;
        }
        // Without these in the merged-config path, UDB-issued JWT signing
        // (`sign_access_token`) silently no-ops even when the key is configured.
        if let Some(v) = non_empty_env("UDB_JWT_PRIVATE_KEY") {
            self.jwt_private_key = Some(v);
        }
        if let Ok(v) = std::env::var("UDB_JWT_ACCESS_TTL_SECONDS")
            && let Ok(secs) = v.parse::<u64>()
            && secs > 0
        {
            self.jwt_access_ttl_secs = secs;
        }
        if let Some(secs) = delegated_token_max_ttl_from_env() {
            self.delegated_token_max_ttl_secs = secs;
        }
    }

    /// Returns true if the system is in production mode.
    ///
    /// CFG-D1: an explicit `UDB_ENV=production` is authoritative and MUST engage
    /// production posture even when an operator toggled a `*_REQUIRED` flag off —
    /// otherwise `fail_closed_mode()` and `validate_production()` silently
    /// disengage in a JWT-only / TLS-terminated-upstream production deployment,
    /// failing OPEN on token-revocation, per-key rate-limit, JWKS-publication and
    /// signing-key-custody errors.
    ///
    /// A `UDB_ENV` that names another environment (`staging`, `development`, …)
    /// is believed too: requiring TLS there secures the transport and nothing
    /// else. Only when `UDB_ENV` is unset does `tls_required &&
    /// service_identity_required` (both on by default) mean production, so a
    /// broker that was told nothing still starts hardened.
    pub fn is_production(&self) -> bool {
        self.is_production_for(&std::env::var("UDB_ENV").unwrap_or_default())
    }

    /// [`Self::is_production`] for a given `UDB_ENV` value.
    pub(crate) fn is_production_for(&self, udb_env: &str) -> bool {
        match udb_env.trim().to_ascii_lowercase().as_str() {
            "production" | "prod" => true,
            "" => self.hardened_transport(),
            _ => false,
        }
    }

    /// TLS and service identity are both required. In a named non-production
    /// `UDB_ENV` this was the production posture before 0.6.27; startup warns
    /// there, because the production-only gates are now off.
    pub(crate) fn hardened_transport(&self) -> bool {
        self.tls_required && self.service_identity_required
    }

    /// Validate security configuration for production readiness. Resolves the two
    /// env-derived escape hatches (trusted-transport acknowledgment + durable
    /// Postgres audit sink) and delegates to the pure [`validate_production_with`],
    /// which is unit-tested without touching the process environment.
    pub fn validate_production(&self) -> Result<(), Vec<String>> {
        let mut errors = self
            .validate_production_with(
                trusted_transport_acknowledged(),
                durable_audit_sink_declared(),
            )
            .err()
            .unwrap_or_default();
        // A durable auth-plane export or SIEM URL satisfies the gate above, but it
        // does not cover data-plane mutations: an explicit non-durable data-plane
        // sink (`UDB_AUDIT_SINK=stdout`) is its own violation. `serve()` repeats
        // this against the fully-resolved (YAML + env) sink config.
        if let Some(violation) = crate::runtime::core::audit::data_plane_audit_durability_violation(
            &crate::runtime::config::AuditSinkConfig::from_env(),
        ) {
            errors.push(violation);
        }
        // The dev default-allow escape hatch is an explicit misconfiguration in
        // production: refuse it (startup aborts via `hardened_startup_violations`)
        // rather than silently ignoring the operator's flag. Keyed on an explicit
        // `UDB_ENV=production`: this list is also enforced in fail-closed /
        // enterprise-transport posture, which non-production environments (CI
        // smoke, staging) use while still relying on the dev hatch.
        if let Some(violation) = default_allow_production_violation(
            udb_env_is_production() && abac_default_allow_requested(),
        ) {
            errors.push(violation);
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Pure production-readiness check: `trusted_transport` and `durable_audit` are
    /// the resolved operator acknowledgments (env-derived by the public wrapper),
    /// passed in so this decision is deterministic and race-free under test.
    pub(crate) fn validate_production_with(
        &self,
        trusted_transport: bool,
        durable_audit: bool,
    ) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();

        // Transport hardening (TLS + service identity) can be satisfied EITHER by
        // the broker terminating TLS itself, OR by an explicit operator
        // acknowledgment that transport is secured upstream (proxy / mesh / trusted
        // network) via `UDB_TRUSTED_TRANSPORT=true`. The acknowledgment lets a
        // fail-closed AUDIT deployment run without UDB owning certs; unset, both
        // gates stay enforced.
        if !self.tls_required && !trusted_transport {
            errors.push(
                "Transport must be secured in production: enable broker TLS (UDB_TLS_REQUIRED=true \
                 with a cert/key), OR acknowledge externally-terminated transport \
                 (UDB_TRUSTED_TRANSPORT=true for a TLS proxy / service mesh / trusted network)."
                    .to_string(),
            );
        }
        if !self.service_identity_required && !trusted_transport {
            errors.push(
                "Service identity must be required in production (UDB_SERVICE_IDENTITY_REQUIRED=true), \
                 or acknowledge externally-terminated transport (UDB_TRUSTED_TRANSPORT=true)."
                    .to_string(),
            );
        }
        if self.allow_header_scopes {
            errors.push("Header-based scopes must be disabled in production (remove UDB_ALLOW_HEADER_SCOPES)".to_string());
        }
        if self.jwt_public_key.is_none() && self.jwt_jwks_url.is_none() && !self.mtls_required {
            errors.push("Either JWT or mTLS must be configured for authentication".to_string());
        }
        // A durable audit sink is required. Two ways to satisfy it: an external
        // HTTP/SIEM sink (`UDB_AUDIT_SINK_URL`), OR the always-on durable Postgres
        // audit log (`udb_system.auth_audit_log`, which `udb compliance evidence`
        // chain-exports) declared via `UDB_AUDIT_SINK=postgres`. The latter lets a
        // single-node/Postgres deployment turn on fail-closed without standing up
        // an external endpoint.
        if self.audit_sink_url.is_empty() && !durable_audit {
            errors.push(
                "A durable audit sink must be configured in production: set an HTTP/SIEM sink \
                 (UDB_AUDIT_SINK_URL=…) or declare the durable Postgres audit log \
                 (UDB_AUDIT_SINK=postgres)."
                    .to_string(),
            );
        }
        if !self.pii_safe_logging {
            errors.push(
                "PII-safe logging must be enabled in production (UDB_PII_SAFE_LOGGING=true)"
                    .to_string(),
            );
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    pub fn validate_compliance_profile(
        &self,
        profile: ComplianceProfile,
        facts: &ComplianceProfileFacts,
    ) -> Result<(), Vec<String>> {
        let mut errors = self.validate_production().err().unwrap_or_default();
        match profile {
            ComplianceProfile::Soc2Type2 => {}
            ComplianceProfile::Iso27001And27017 => {
                if !facts.encryption_key_source_configured {
                    errors.push(
                        "ISO 27001/27017 profile requires encryption-at-rest key source"
                            .to_string(),
                    );
                }
                if !self.encryption_key_rotation_enabled {
                    errors.push(
                        "ISO 27001/27017 profile requires encryption key rotation".to_string(),
                    );
                }
            }
            ComplianceProfile::PciHipaa => {
                if !facts.encryption_key_source_configured {
                    errors.push(
                        "PCI/HIPAA profile requires encryption-at-rest key source".to_string(),
                    );
                }
                if !self.encryption_key_rotation_enabled {
                    errors.push("PCI/HIPAA profile requires encryption key rotation".to_string());
                }
                if !self.mtls_required {
                    errors.push("PCI/HIPAA profile requires mTLS".to_string());
                }
                if !facts.fail_closed_enabled {
                    errors.push("PCI/HIPAA profile requires fail-closed mode".to_string());
                }
                if !facts.durable_audit_sink_configured {
                    errors.push("PCI/HIPAA profile requires a durable audit sink".to_string());
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Derive the runtime [`ComplianceProfileFacts`] from this config so the
    /// startup compliance gate (`serve()`) can validate the selected profile
    /// against actual deployment state rather than test fixtures.
    ///
    /// C12: `encryption_configured` is the REAL encryption-at-rest fact
    /// (`report.encryption_configured`, derived from `EncryptionSettings.keys`) —
    /// NOT the `current_encryption_key_id` label, which defaults to the non-empty
    /// placeholder `"default"` and would otherwise satisfy the PCI/HIPAA
    /// encryption-key gate unconditionally with zero keys configured.
    pub fn compliance_profile_facts(&self, encryption_configured: bool) -> ComplianceProfileFacts {
        ComplianceProfileFacts {
            encryption_key_source_configured: encryption_configured,
            fail_closed_enabled: fail_closed_mode(),
            durable_audit_sink_configured: !self.audit_sink_url.trim().is_empty(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComplianceProfile {
    Soc2Type2,
    Iso27001And27017,
    PciHipaa,
}

impl ComplianceProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Soc2Type2 => "soc2_type2",
            Self::Iso27001And27017 => "iso27001_27017",
            Self::PciHipaa => "pci_hipaa",
        }
    }
}

/// The compliance profile the operator selected via `UDB_COMPLIANCE_PROFILE`
/// (`soc2` / `iso27001` / `pci_hipaa`), or `None` when unset/`none`. The startup
/// path validates the selected profile and refuses to serve on violation, so a
/// declared profile is an ENFORCED runtime posture, not just documentation.
pub fn selected_compliance_profile() -> Option<ComplianceProfile> {
    let raw = std::env::var("UDB_COMPLIANCE_PROFILE").ok()?;
    match raw
        .trim()
        .to_ascii_lowercase()
        .replace([' ', '/', '-'], "_")
        .as_str()
    {
        "" | "none" => None,
        "soc2" | "soc2_type2" | "soc2type2" => Some(ComplianceProfile::Soc2Type2),
        "iso27001" | "iso_27001" | "iso27001_27017" | "iso27017" | "iso" => {
            Some(ComplianceProfile::Iso27001And27017)
        }
        "pci" | "hipaa" | "pci_hipaa" | "pcihipaa" | "pci_dss" => Some(ComplianceProfile::PciHipaa),
        // Unknown value: caller logs a warning. Returning None keeps an obvious
        // typo from silently passing as a stricter profile.
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ComplianceProfileFacts {
    pub encryption_key_source_configured: bool,
    pub fail_closed_enabled: bool,
    pub durable_audit_sink_configured: bool,
}

/// Single source of truth for whether security-sensitive paths must FAIL CLOSED
/// (deny on dependency/store error) rather than fail open (degrade to allow).
///
/// Phase 5 ("Security Depth"): in a hardened/enterprise deployment a revocation
/// lookup error, signing-key/JWKS store error, or rate-limit store error must
/// DENY, never silently allow. This is true when the process is in a production
/// security posture (`is_production()`) OR enterprise audit mode is on
/// (`UDB_ENTERPRISE_AUDIT`) OR it is explicitly requested (`UDB_FAIL_CLOSED`).
/// Dev/test default is fail-open so a missing local dependency does not block work.
/// Whether the operator declared the durable Postgres audit log as their audit
/// sink (`UDB_AUDIT_SINK` ∈ {postgres, database, durable, pg}). That is the
/// always-on auth_service `PostgresAuditLogSink` (append-only
/// `udb_system.auth_audit_log`, the source `udb compliance evidence` chain-hashes),
/// so it satisfies the fail-closed durable-audit requirement WITHOUT an external
/// HTTP/SIEM endpoint — the right escape hatch for a single-node Postgres deploy.
pub(crate) fn durable_audit_sink_declared() -> bool {
    // Data-plane audit sink persisting to Postgres (`UDB_AUDIT_SINK=postgres` +
    // `UDB_AUDIT_PG_TABLE`, wired in `core::audit`). Only `postgres`/`pg` are
    // accepted — `database`/`durable` are NOT valid `AuditSinkKind` values (they
    // resolve to `None` = no sink), so accepting them here would be a lie.
    let data_plane_pg = std::env::var("UDB_AUDIT_SINK")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "postgres" | "pg"
            )
        })
        .unwrap_or(false);
    // Auth-plane durable audit export: the always-createable
    // `PostgresAuditLogSink` (`udb_system.auth_audit_log`, chain-hashed by
    // `udb compliance evidence`) enabled with `UDB_AUDIT_EXPORT_POSTGRES=1`.
    let auth_export_pg = std::env::var("UDB_AUDIT_EXPORT_POSTGRES")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false);
    data_plane_pg || auth_export_pg
}

/// Whether the operator has explicitly acknowledged that transport security is
/// terminated OUTSIDE the broker — a TLS-terminating reverse proxy, a service
/// mesh (mTLS sidecars), or a trusted private network — via
/// `UDB_TRUSTED_TRANSPORT=true`. This is the escape hatch that decouples the
/// fail-closed AUDIT posture (deny-on-error + durable audit sink) from the broker
/// TERMINATING its own TLS: it satisfies the `tls_required` / `service_identity_required`
/// production gates so a fail-closed deployment can run behind existing transport
/// security without UDB owning certs. It is a deliberate, auditable operator
/// acknowledgment (mirrors `UDB_ALLOW_CROSS_TENANT_BACKUP`), NOT a silent bypass —
/// unset, every transport gate stays enforced exactly as before.
pub(crate) fn trusted_transport_acknowledged() -> bool {
    std::env::var("UDB_TRUSTED_TRANSPORT")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

/// Canonical `UDB_ENV=production|prod` check — the single authority consulted by
/// [`SecurityConfig::is_production`] (and therefore [`fail_closed_mode`]). Trims
/// and lowercases so a Windows CRLF `.env` value (`production\r`) or trailing
/// whitespace cannot silently disable the production posture (CFG-D1 / the
/// UDB_ENV-CRLF hygiene gap).
pub fn udb_env_is_production() -> bool {
    std::env::var("UDB_ENV")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "production" | "prod"
            )
        })
        .unwrap_or(false)
}

/// Whether the operator asked for the dev default-allow escape hatch
/// (`UDB_ABAC_DEFAULT_ALLOW`, which `services.yaml` `system.abac_default_allow`
/// is also mapped onto). Same truthiness the runtime config uses.
pub fn abac_default_allow_requested() -> bool {
    std::env::var("UDB_ABAC_DEFAULT_ALLOW")
        .map(|v| {
            is_per_tenant_default_allow(&v)
                || matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
        })
        .unwrap_or(false)
}

/// `UDB_ABAC_DEFAULT_ALLOW=per-tenant`: default-allow ends tenant by tenant, at
/// the first operator rule that governs that tenant, instead of everywhere at
/// the first rule of any tenant. An explicit value, so `true` keeps its meaning.
pub(crate) fn is_per_tenant_default_allow(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "per-tenant" | "per_tenant"
    )
}

pub(crate) fn abac_default_allow_per_tenant() -> bool {
    std::env::var("UDB_ABAC_DEFAULT_ALLOW").is_ok_and(|v| is_per_tenant_default_allow(&v))
}

/// Pure production rule for default-allow: when requested it is a violation
/// (the validate-production list is only enforced in a production/fail-closed
/// posture, so dev bootstrap keeps working).
pub(crate) fn default_allow_production_violation(default_allow: bool) -> Option<String> {
    default_allow.then(|| {
        "UDB_ABAC_DEFAULT_ALLOW must not be set in production: it allows EVERY request while \
         no operator policy exists. Unset it and apply policy (`udb policy apply -f \
         <policies.yaml> --tenant <uuid>`)."
            .to_string()
    })
}

pub fn fail_closed_mode() -> bool {
    if SecurityConfig::current().is_production() {
        return true;
    }
    for key in ["UDB_FAIL_CLOSED", "UDB_ENTERPRISE_AUDIT"] {
        if let Ok(value) = std::env::var(key) {
            if matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            ) {
                return true;
            }
        }
    }
    false
}

/// Startup posture gate for Phase 5 ("Enterprise mode refuses insecure transport
/// unless explicitly configured for development").
///
/// Returns the combined list of production/secure-transport violations that must
/// ABORT startup when the process is hardened — i.e. in a production security
/// posture ([`SecurityConfig::is_production`]) or [`fail_closed_mode`] is on.
/// In a dev posture (not production, not fail-closed) it returns an empty list so
/// a plaintext, no-TLS local deployment is still permitted; the caller logs those
/// same advisory findings instead of aborting.
///
/// `transport_violations` is supplied by the caller (the service layer owns the
/// `validate_secure_transport` check over `ServiceSettings`/`TlsSettings`); this
/// keeps `security.rs` free of a dependency on the service config types while
/// still centralizing the hardened-vs-dev decision.
pub fn hardened_startup_violations(transport_violations: &[String]) -> Vec<String> {
    if !(SecurityConfig::current().is_production() || fail_closed_mode()) {
        return Vec::new();
    }
    let mut violations = SecurityConfig::current()
        .validate_production()
        .err()
        .unwrap_or_default();
    violations.extend(transport_violations.iter().cloned());
    violations
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum PolicyEffect {
    #[default]
    Allow,
    Deny,
}

impl SecurityContext {
    pub fn request_context(&self) -> crate::RequestContext {
        crate::RequestContext {
            tenant_id: self.tenant_id.clone(),
            purpose: self.purpose.clone(),
            correlation_id: self.correlation_id.clone(),
            user_id: self.user_id.clone(),
            scopes: self.scopes.clone(),
            project_id: self.project_id.clone(),
            consistency: self.consistency.clone(),
            max_replica_lag_ms: self.max_replica_lag_ms,
            client_catalog_version: self.client_catalog_version.clone(),
            target_backend: self.target_backend.clone(),
            target_instance: self.target_instance.clone(),
            routing_policy: self.routing_policy.clone(),
            primary_read: self.primary_read,
            eventual_consistency_allowed: self.eventual_consistency_allowed,
            read_fence_json: self.read_fence_json.clone(),
            service_identity: self.service_identity.clone(),
            decision_id: String::new(),
        }
    }

    /// Same as [`request_context`](Self::request_context) but stamps the
    /// authorization `decision_id` so the backend context can emit
    /// `app.current_decision_id` for row-level audit correlation (Stage 2).
    pub fn request_context_with_decision(&self, decision_id: &str) -> crate::RequestContext {
        let mut ctx = self.request_context();
        ctx.decision_id = decision_id.to_string();
        ctx
    }

    /// The tenant this caller is confined to, for DataBroker handlers whose store
    /// is not tenant-scoped itself; `None` for a platform admin. The data listener
    /// installs no claim context, so `method_security`'s helpers see nothing here.
    pub(crate) fn confined_tenant(&self) -> Option<String> {
        (!crate::runtime::service::method_security::has_cross_tenant_platform_authority(
            &self.tenant_id,
            &self.project_id,
            &self.scopes,
            &[],
        ))
        .then(|| self.tenant_id.trim().to_string())
    }

    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes
            .iter()
            .any(|candidate| candidate == scope || candidate == "udb:*" || candidate == "*")
    }

    pub fn log_safe(&self) -> LogSafeSecurityContext {
        LogSafeSecurityContext {
            tenant_id: self.tenant_id.clone(),
            purpose: self.purpose.clone(),
            correlation_id: self.correlation_id.clone(),
            service_identity: self.service_identity.clone(),
            credential_type: self.credential_type,
            credential_id: self.credential_id.clone(),
            auth_method: self.auth_method.clone(),
            user_id: if self.user_id.is_empty() {
                String::new()
            } else {
                "***MASKED***".to_string()
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LogSafeSecurityContext {
    pub tenant_id: String,
    pub purpose: String,
    pub correlation_id: String,
    pub service_identity: String,
    pub credential_type: i32,
    pub credential_id: String,
    pub auth_method: String,
    pub user_id: String,
}

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SecurityClaims {
    pub tenant_id: Option<String>,
    pub purpose: Option<String>,
    pub scopes: Option<Vec<String>>,
    /// OAuth2 singular `scope` claim — a space/comma-separated string. Used when
    /// the array `scopes` claim is absent.
    #[serde(default)]
    pub scope: Option<String>,
    pub service_identity: Option<String>,
    pub project_id: Option<String>,
    /// Expiry (unix seconds). `jsonwebtoken` validates `exp` during decode; we ALSO
    /// map it (a numeric claim — safe, unlike `aud`) so the data-plane validation
    /// cache can refuse to serve a cached hit past the token's own expiry.
    #[serde(default)]
    pub exp: Option<i64>,
    /// Issued-at (unix seconds). Minted into UDB JWTs; mapped here so the
    /// tenant-level revocation kill (3.3 `tenant_denied_after`) can compare a
    /// token's age against the tenant cutoff. Optional — absent on external IdP
    /// tokens that omit `iat`.
    #[serde(default)]
    pub iat: Option<i64>,
    // Registered/UDB claims parsed for mapping. `nbf`, `aud`, and `iss` are
    // validated by `jsonwebtoken`'s `Validation` (not mapped here) — adding
    // `aud` here as a String would break tokens whose `aud` is an array.
    #[serde(default)]
    pub sub: Option<String>,
    #[serde(default)]
    pub iss: Option<String>,
    #[serde(default)]
    pub jti: Option<String>,
    /// RBAC roles — parsed now; wired into `SecurityContext`/`Decision` in a
    /// later phase (policy model upgrade).
    #[serde(default)]
    pub roles: Option<Vec<String>>,
    /// ReBAC snapshot version for relationship-cache invalidation (later phase).
    #[serde(default)]
    pub relationships_version: Option<String>,
    /// Authentication method that minted this token ("pwd", "mfa", "oidc",
    /// "refresh", "service", …). Lets resource servers make step-up / assurance
    /// decisions from the token alone (zero-trust).
    #[serde(default)]
    pub auth_method: Option<String>,
    /// Authentication Context Class Reference — the assurance level ("aal1" for
    /// single-factor, "aal2" for MFA/WebAuthn), derived from `auth_method`.
    #[serde(default)]
    pub acr: Option<String>,
    /// Account classification (proto `AccountKind` numeric tag) minted into
    /// UDB-issued access tokens so a resource server can assert "this bearer is a
    /// service account" from the token alone. Optional — absent on external IdP
    /// tokens and on legacy tokens minted before this claim existed, which map to
    /// `ACCOUNT_KIND_UNSPECIFIED`.
    #[serde(default)]
    pub account_kind: Option<i32>,
    /// Tenant-membership tokens only (`ExchangeServiceTokenForTenant`): the
    /// service account's HOME tenant, while `tenant_id` is the target tenant
    /// the token acts in.
    #[serde(default)]
    pub home_tenant_id: Option<String>,
    /// Tenant-membership tokens only: the membership pin
    /// `"<membership_id>:<revision>"`. A token carrying it validates only while
    /// that membership is ACTIVE at exactly that revision.
    #[serde(default)]
    pub mbr: Option<String>,
    /// Delegated job tokens only (`ExchangeTokenForJob`): the RFC 8693 actor
    /// claim naming the service that acts for `sub`.
    #[serde(default)]
    pub act: Option<ActorClaim>,
    /// Delegated job tokens only: the job the token was minted for.
    #[serde(default)]
    pub job_id: Option<String>,
    /// Delegated job tokens only: always `true`. Such a token is never
    /// refreshed and never exchanged again.
    #[serde(default)]
    pub delegated: Option<bool>,
}

/// The RFC 8693 `act` (actor) claim of a delegated job token: the service
/// acting for the token's subject. `sub` is the service identity of the
/// service's typed grant and `account_id` the service account holding it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ActorClaim {
    #[serde(default)]
    pub sub: Option<String>,
    #[serde(default)]
    pub account_id: Option<String>,
}

impl SecurityClaims {
    /// Whether the token carries ANY delegation marker (`delegated`, `act` or
    /// `job_id`). Every such token is treated as a delegated job token: it is
    /// validated as one, and it is never accepted where a user's own token is
    /// required.
    pub fn is_delegated(&self) -> bool {
        self.delegated.unwrap_or(false) || self.act.is_some() || self.job_id.is_some()
    }

    /// Resolve scopes from either the array `scopes` claim or the OAuth2
    /// singular `scope` string (space/comma-separated). The array form wins when
    /// both are present.
    pub fn resolved_scopes(&self) -> Vec<String> {
        if let Some(scopes) = &self.scopes {
            return scopes.clone();
        }
        if let Some(scope) = &self.scope {
            return scope
                .split([' ', ','])
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
        }
        Vec::new()
    }
}

#[derive(Clone)]
struct JwksCacheEntry {
    url: String,
    fetched_at_unix: u64,
    jwks: JwkSet,
}

static JWT_JWKS_CACHE: OnceLock<Mutex<Option<JwksCacheEntry>>> = OnceLock::new();

/// Test-only JWKS override: when set, `cached_jwks` returns it directly for both
/// the fresh and refresh paths, so JWKS verification (kid lookup + rotation) can
/// be exercised offline without a network fetch.
#[cfg(test)]
static TEST_JWKS_OVERRIDE: OnceLock<Mutex<Option<JwkSet>>> = OnceLock::new();

#[cfg(test)]
pub(crate) fn set_test_jwks(jwks: Option<JwkSet>) {
    let cell = TEST_JWKS_OVERRIDE.get_or_init(|| Mutex::new(None));
    if let Ok(mut guard) = cell.lock() {
        *guard = jwks;
    }
}

/// Test-only counter of LIVE `fetch_jwks` invocations. The forced-refresh
/// rate-limit test asserts a garbage-`kid` token flood drives AT MOST ONE outbound
/// fetch per `JWKS_MIN_REFRESH_INTERVAL_SECS` cooldown window — not one per
/// request. Kept `#[cfg(test)]` so neither the counter nor its reads exist in the
/// release binary.
#[cfg(test)]
static JWKS_FETCH_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn jwks_fetch_count() -> u64 {
    JWKS_FETCH_COUNT.load(std::sync::atomic::Ordering::SeqCst)
}

/// Test-only: seed `JWT_JWKS_CACHE` with a known set for `url`, stamped at NOW so
/// the entry is inside BOTH the freshness TTL and the forced-refresh cooldown
/// window. Unlike [`set_test_jwks`] (which short-circuits `cached_jwks` before the
/// cache/cooldown logic), this exercises the real cache path so the cooldown that
/// gates `refresh=true` re-fetches can be observed. `#[cfg(test)]`-only.
#[cfg(test)]
pub(crate) fn prime_jwks_cache(url: &str, jwks: JwkSet) {
    let cache = JWT_JWKS_CACHE.get_or_init(|| Mutex::new(None));
    if let Ok(mut guard) = cache.lock() {
        *guard = Some(JwksCacheEntry {
            url: url.to_string(),
            fetched_at_unix: unix_now(),
            jwks,
        });
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// DoS guard: bound every JWKS HTTPS fetch so a slow/hung IdP endpoint cannot
/// park the tokio worker thread indefinitely (the fetch runs via
/// `reqwest::blocking` inline on the async bearer-verify path).
const JWKS_FETCH_TIMEOUT_SECS: u64 = 5;
/// DoS guard: the MINIMUM seconds between two live JWKS fetches, even for a
/// forced (`refresh=true`) refresh triggered by an unknown `kid`. Without this,
/// a replayed token carrying a garbage `kid` forces one blocking outbound fetch
/// PER REQUEST (failed validations are never cached), starving the worker pool
/// and hammering the IdP. Within the cooldown a forced refresh serves the cached
/// set and the unknown kid fails cleanly with no network round-trip. Kept short
/// so a genuine key rotation is still picked up promptly.
const JWKS_MIN_REFRESH_INTERVAL_SECS: u64 = 10;

#[cfg(feature = "http-client")]
fn fetch_jwks(url: &str) -> Result<JwkSet, String> {
    // Test-only: count every LIVE fetch attempt so the forced-refresh cooldown in
    // `cached_jwks` can be asserted (a garbage-kid token flood must NOT drive one
    // outbound fetch per request). Incremented BEFORE the network call so a failing
    // fetch still counts. Compiles to nothing in the release binary.
    #[cfg(test)]
    JWKS_FETCH_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    // Refuse plaintext JWKS URLs: an http(s)-downgraded or MITM'd JWKS lets an
    // attacker inject their own signing keys and forge tokens. Verification keys
    // must be fetched over TLS.
    if !url.trim().to_ascii_lowercase().starts_with("https://") {
        return Err(format!(
            "JWKS URL must use https:// (refusing non-TLS endpoint to prevent key-injection MITM): {url}"
        ));
    }
    // Bounded timeout: `reqwest::blocking::get` has NONE, so a hung endpoint would
    // block the worker forever. Build a client with an explicit connect+read cap.
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(JWKS_FETCH_TIMEOUT_SECS))
        .build()
        .map_err(|err| format!("JWKS client build failed: {err}"))?;
    client
        .get(url)
        .send()
        .map_err(|err| format!("JWKS fetch failed: {err}"))?
        .error_for_status()
        .map_err(|err| format!("JWKS fetch returned an error status: {err}"))?
        .json::<JwkSet>()
        .map_err(|err| format!("JWKS JSON parse failed: {err}"))
}

#[cfg(not(feature = "http-client"))]
fn fetch_jwks(_url: &str) -> Result<JwkSet, String> {
    // Test-only fetch counter (see the http-client variant). Kept in both variants
    // so the cooldown test is feature-agnostic.
    #[cfg(test)]
    JWKS_FETCH_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    Err("JWKS validation requires the http-client feature".to_string())
}

fn cached_jwks(config: &SecurityConfig, refresh: bool) -> Result<JwkSet, String> {
    #[cfg(test)]
    if let Some(cell) = TEST_JWKS_OVERRIDE.get()
        && let Ok(guard) = cell.lock()
        && let Some(jwks) = guard.as_ref()
    {
        return Ok(jwks.clone());
    }
    let url = config
        .jwt_jwks_url
        .as_deref()
        .filter(|url| !url.trim().is_empty())
        .ok_or_else(|| "UDB_JWT_JWKS_URL is not configured".to_string())?;
    let now = unix_now();
    let cache = JWT_JWKS_CACHE.get_or_init(|| Mutex::new(None));
    if !refresh
        && let Ok(guard) = cache.lock()
        && let Some(entry) = guard.as_ref()
        && entry.url == url
        && now.saturating_sub(entry.fetched_at_unix) <= config.jwt_jwks_cache_ttl_secs
    {
        return Ok(entry.jwks.clone());
    }
    // DoS guard: rate-limit FORCED refreshes. An unknown `kid` sets refresh=true,
    // and failed validations are never cached, so without this a garbage-kid token
    // replayed would trigger a blocking outbound fetch on every request. When the
    // cached set is younger than the cooldown, serve it (the unknown kid then fails
    // cleanly with no round-trip); a real key rotation is still picked up once the
    // short cooldown elapses.
    if refresh
        && let Ok(guard) = cache.lock()
        && let Some(entry) = guard.as_ref()
        && entry.url == url
        && now.saturating_sub(entry.fetched_at_unix) < JWKS_MIN_REFRESH_INTERVAL_SECS
    {
        return Ok(entry.jwks.clone());
    }
    let jwks = fetch_jwks(url)?;
    if let Ok(mut guard) = cache.lock() {
        *guard = Some(JwksCacheEntry {
            url: url.to_string(),
            fetched_at_unix: now,
            jwks: jwks.clone(),
        });
    }
    Ok(jwks)
}

fn jwks_decoding_key(
    config: &SecurityConfig,
    header: &jsonwebtoken::Header,
) -> Result<DecodingKey, String> {
    let kid = header
        .kid
        .as_deref()
        .filter(|kid| !kid.trim().is_empty())
        .ok_or_else(|| "JWT header missing kid for JWKS verification".to_string())?;
    for refresh in [false, true] {
        let jwks = cached_jwks(config, refresh)?;
        if let Some(jwk) = jwks
            .keys
            .iter()
            .find(|jwk| jwk.common.key_id.as_deref() == Some(kid))
        {
            return DecodingKey::from_jwk(jwk)
                .map_err(|err| format!("invalid JWKS key for kid '{kid}': {err}"));
        }
    }
    Err(format!("JWT kid '{kid}' not found in JWKS"))
}

/// Sign a UDB-issued access token (RS256) from the configured private key
/// (`UDB_JWT_PRIVATE_KEY`, inline PEM or path). The emitted claims mirror
/// [`SecurityClaims`] so the token validates through the same
/// [`validate_bearer_token`] path. Returns `Ok(None)` when no signing key is
/// configured (the caller then falls back to server-side sessions only); `Err`
/// Key id (`kid`) for the default UDB-issued RS256 signing key. Stamped into
/// both the JWT header (`sign_access_token`) and the published JWK
/// (`rsa_jwk_from_pem`) so JWKS consumers can select the verification key by
/// `kid`. One named const keeps header and JWKS provably consistent. When the
/// DB-backed signing-key registry has an ACTIVE key, that key's `kid` supersedes
/// this static id for newly-issued tokens; this remains the env/dev fallback kid.
pub const UDB_RS256_KID: &str = "udb-rs256-1";

/// Process-global snapshot of the DB-backed JWT signing-key registry, kept in
/// sync by the async auth control plane (`signing_keys::refresh_signing_key_cache`).
///
/// The signing path ([`sign_access_token`]) and the validation path
/// ([`validate_bearer_token`]) are synchronous and have no DB/runtime handle, so
/// the async registry reads + at-rest decryption happen out of band (at startup
/// seed and on rotation) and the resolved material is published here:
///   - `active` — the ACTIVE key's decrypted private PEM + its `kid`, used to
///     SIGN new tokens (so a rotated key actually signs, not just publishes).
///   - `public_by_kid` — ACTIVE + VERIFYING public PEMs keyed by `kid`, used to
///     VERIFY tokens during the rotation overlap window without a JWKS URL.
///
/// Empty by default (no registry / dev-unseeded): callers fall back to the env
/// `jwt_private_key` + [`UDB_RS256_KID`] for signing and `jwt_public_key` for
/// validation, so single-key deployments keep working unchanged. The fallback
/// never applies to a key the registry marks COMPROMISED or RETIRED: that key material is
/// refused for signing and for verification, whatever `kid` a token names.
#[derive(Default, Clone, PartialEq, Eq)]
pub struct SigningKeyRegistrySnapshot {
    /// ACTIVE key: (kid, decrypted private PEM). `None` when the registry is
    /// empty/unseeded — signing then uses the env key.
    pub active: Option<(String, String)>,
    /// ACTIVE + VERIFYING public PEMs keyed by `kid` for verification.
    pub public_by_kid: HashMap<String, String>,
    /// Public material no token may be signed or verified with: every COMPROMISED
    /// key, and every key that was retired or whose rotation grace period ended. As
    /// [`public_key_material`] normalizes it. Matched by material and not by `kid`, because a
    /// replacement env key reuses the static [`UDB_RS256_KID`].
    pub refused_public: std::collections::BTreeSet<String>,
}

/// A PEM's key material: the base64 body without armor or whitespace, so the
/// same key compares equal however its lines are wrapped.
pub fn public_key_material(pem: &str) -> String {
    pem.lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("-----"))
        .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
        .collect()
}

static SIGNING_KEY_REGISTRY_CACHE: OnceLock<RwLock<SigningKeyRegistrySnapshot>> = OnceLock::new();

fn signing_key_registry_cache() -> &'static RwLock<SigningKeyRegistrySnapshot> {
    SIGNING_KEY_REGISTRY_CACHE.get_or_init(|| RwLock::new(SigningKeyRegistrySnapshot::default()))
}

/// Publish a fresh registry snapshot (called by the async auth control plane at
/// startup seed, after a key is compromised, and periodically). Overwrites the
/// previous snapshot wholesale. Returns whether anything changed.
pub fn install_signing_key_registry_snapshot(snapshot: SigningKeyRegistrySnapshot) -> bool {
    let mut guard = signing_key_registry_cache()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if *guard == snapshot {
        return false;
    }
    *guard = snapshot;
    true
}

/// The currently published registry snapshot.
pub(crate) fn signing_key_registry_snapshot() -> SigningKeyRegistrySnapshot {
    signing_key_registry_cache()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Whether the registry says this public key may no longer be used: revoked as
/// COMPROMISED, retired, or past its rotation grace period.
pub(crate) fn public_key_is_refused(public_pem: &str) -> bool {
    let guard = signing_key_registry_cache()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    !guard.refused_public.is_empty()
        && guard
            .refused_public
            .contains(&public_key_material(public_pem))
}

/// The env signing key (`UDB_JWT_PRIVATE_KEY`), the fallback when the registry
/// has no ACTIVE key. `Ok(None)` when none is configured. Refused when the
/// matching env public key was revoked or retired: signing with it would undo
/// that decision.
fn env_signing_key(config: &SecurityConfig) -> Result<Option<String>, String> {
    let Some(key_src) = config.jwt_private_key.as_deref() else {
        return Ok(None);
    };
    let Some(pem) = SecurityConfig::resolve_pem(key_src)? else {
        return Ok(None);
    };
    if config
        .jwt_public_pem()
        .is_some_and(|public| public_key_is_refused(&public))
    {
        return Err(
            "the configured JWT signing key was revoked or retired and the registry has no \
             other; create one with `udb auth signing-key rotate`, or install a new \
             UDB_JWT_PRIVATE_KEY / UDB_JWT_PUBLIC_KEY pair and restart the broker"
                .to_string(),
        );
    }
    Ok(Some(pem))
}

/// The ACTIVE signing key (decrypted private PEM, kid) when the registry has one.
/// `None` falls the signing path back to the env key + [`UDB_RS256_KID`].
pub fn active_signing_key() -> Option<(String, String)> {
    signing_key_registry_cache()
        .read()
        .ok()
        .and_then(|g| g.active.clone())
}

/// The registry public PEM for `kid` (ACTIVE or VERIFYING), if published. Used by
/// [`validate_bearer_token`] to resolve a decoding key by the token header `kid`
/// across multiple live keys during a rotation overlap window.
fn registry_public_pem_for_kid(kid: &str) -> Option<String> {
    signing_key_registry_cache()
        .read()
        .ok()
        .and_then(|g| g.public_by_kid.get(kid).cloned())
}

/// JWS `typ` of an erasure receipt. A receipt carries no `exp` and its own
/// `typ`, so it can never pass bearer-token validation.
pub const ERASURE_RECEIPT_TYP: &str = "udb-erasure-receipt+jwt";

/// Holds the validated signing key for an erasure. Resolve it before deleting
/// any rows, and keep the same key even if the registry rotates during the purge.
pub struct ErasureReceiptSigner {
    key: jsonwebtoken::EncodingKey,
    header: jsonwebtoken::Header,
}

impl ErasureReceiptSigner {
    pub fn configured() -> Result<Self, String> {
        let (kid, private_pem) = match active_signing_key() {
            Some(active) => active,
            None => {
                let pem = env_signing_key(&SecurityConfig::current())?.ok_or("configure an active signing key or UDB_JWT_PRIVATE_KEY before erasing a subject")?;
                (UDB_RS256_KID.to_string(), pem)
            }
        };
        let key = jsonwebtoken::EncodingKey::from_rsa_pem(private_pem.as_bytes())
            .map_err(|e| format!("invalid signing key: {e}"))?;
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
        header.kid = Some(kid);
        header.typ = Some(ERASURE_RECEIPT_TYP.to_string());
        Ok(Self { key, header })
    }

    pub fn sign(&self, claims: &serde_json::Value) -> Result<String, String> {
        jsonwebtoken::encode(&self.header, claims, &self.key)
            .map_err(|e| format!("sign erasure receipt failed: {e}"))
    }
}

/// Verify an erasure receipt against `public_pem` and return its claims.
pub fn verify_erasure_receipt(jws: &str, public_pem: &str) -> Result<serde_json::Value, String> {
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
    let header = decode_header(jws.trim()).map_err(|e| format!("not a JWS: {e}"))?;
    if header.typ.as_deref() != Some(ERASURE_RECEIPT_TYP) {
        return Err(format!(
            "not an erasure receipt (typ {:?}, expected {ERASURE_RECEIPT_TYP})",
            header.typ
        ));
    }
    let key = DecodingKey::from_rsa_pem(public_pem.as_bytes())
        .map_err(|e| format!("invalid public key: {e}"))?;
    let mut validation = Validation::new(Algorithm::RS256);
    validation.required_spec_claims.clear();
    validation.validate_exp = false;
    validation.validate_aud = false;
    decode::<serde_json::Value>(jws.trim(), &key, &validation)
        .map(|data| data.claims)
        .map_err(|e| format!("signature does not verify: {e}"))
}

/// Sign a UDB-issued access token (RS256) from the configured env private key
/// (`UDB_JWT_PRIVATE_KEY`, inline PEM or path), stamping [`UDB_RS256_KID`]. This
/// is the single-key fallback used when the signing-key registry has no ACTIVE
/// key; the registry path calls [`sign_access_token_with_key`] directly. Returns
/// `Ok(None)` when no env key is configured (caller falls back to server-side
/// sessions only); `Err` only on a real key/signing failure. `iss`/`aud` are
/// stamped when configured.
#[allow(clippy::too_many_arguments)]
pub fn sign_access_token(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    auth_method: &str,
    account_kind: i32,
    now_unix: u64,
) -> Result<Option<(String, i64)>, String> {
    // Default/fallback signer: env private key (inline PEM or path) stamped with
    // the static [`UDB_RS256_KID`]. The registry-key path delegates here only when
    // the registry has no ACTIVE key (dev/unseeded), so single-key deployments are
    // unchanged. `Ok(None)` when no env key is configured (sessions-only).
    let Some(private_pem) = env_signing_key(config)? else {
        return Ok(None);
    };
    sign_access_token_with_key(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        roles,
        service_identity,
        jti,
        auth_method,
        account_kind,
        now_unix,
        &private_pem,
        UDB_RS256_KID,
    )
    .map(Some)
}

/// Sign a UDB-issued RS256 access token with an *explicit* private PEM + `kid`.
///
/// This is the registry-aware signer: the auth control plane resolves the ACTIVE
/// signing key's decrypted PEM + `kid` (via the signing-key registry) and calls
/// this so the token is signed by — and its header `kid` names — the key that is
/// actually live. [`sign_access_token`] delegates here with the env key +
/// [`UDB_RS256_KID`] as the single-key fallback. Returns `(token, exp_unix)`;
/// `Err` only on a real key-parse/sign failure.
#[allow(clippy::too_many_arguments)]
pub fn sign_access_token_with_key(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    auth_method: &str,
    account_kind: i32,
    now_unix: u64,
    private_pem: &str,
    kid: &str,
) -> Result<(String, i64), String> {
    sign_access_token_claims(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        roles,
        service_identity,
        jti,
        auth_method,
        account_kind,
        now_unix,
        private_pem,
        kid,
        config.jwt_access_ttl_secs.max(1),
        None,
        None,
        None,
    )
}

/// Sign an access token for a session opened on the strength of an EARLIER
/// authentication (an approved device sign-in): `auth_method` and
/// `auth_time_unix` are the original sign-in's, so the token never states a
/// fresher proof than the user gave. An `auth_time_unix` of zero or less is
/// unknown and leaves the claim out. Uses the ACTIVE registry key, else the
/// env key; `Ok(None)` when no signing key is configured.
#[allow(clippy::too_many_arguments)]
pub fn sign_access_token_proven_at(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    auth_method: &str,
    auth_time_unix: i64,
    account_kind: i32,
    now_unix: u64,
) -> Result<Option<(String, i64)>, String> {
    let (kid, private_pem) = match active_signing_key() {
        Some(active) => active,
        None => {
            let Some(pem) = env_signing_key(config)? else {
                return Ok(None);
            };
            (UDB_RS256_KID.to_string(), pem)
        }
    };
    sign_access_token_claims(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        roles,
        service_identity,
        jti,
        auth_method,
        account_kind,
        now_unix,
        &private_pem,
        &kid,
        config.jwt_access_ttl_secs.max(1),
        None,
        None,
        Some(auth_time_unix),
    )
    .map(Some)
}

/// [`sign_access_token`] with a lifetime of at most `ttl_secs` (never more than
/// the configured access lifetime), for a token that must not outlive the
/// credential it was exchanged from. Uses the ACTIVE registry key, else the env
/// key; `Ok(None)` when no signing key is configured.
#[allow(clippy::too_many_arguments)]
pub fn sign_access_token_bounded(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    auth_method: &str,
    account_kind: i32,
    now_unix: u64,
    ttl_secs: u64,
) -> Result<Option<(String, i64)>, String> {
    let (kid, private_pem) = match active_signing_key() {
        Some(active) => active,
        None => {
            let Some(pem) = env_signing_key(config)? else {
                return Ok(None);
            };
            (UDB_RS256_KID.to_string(), pem)
        }
    };
    sign_access_token_claims(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        roles,
        service_identity,
        jti,
        auth_method,
        account_kind,
        now_unix,
        &private_pem,
        &kid,
        ttl_secs.clamp(1, config.jwt_access_ttl_secs.max(1)),
        None,
        None,
        None,
    )
    .map(Some)
}

/// The `auth_method` claim of every tenant-membership access token.
pub const MEMBERSHIP_TOKEN_AUTH_METHOD: &str = "membership_exchange";

/// What pins a tenant-membership access token to the membership it was minted
/// from (`ExchangeServiceTokenForTenant`): the service account's home tenant
/// and the `"<membership_id>:<revision>"` pin, stamped as the
/// `home_tenant_id` and `mbr` claims.
#[derive(Debug, Clone, Copy)]
pub struct MembershipPin<'a> {
    pub home_tenant_id: &'a str,
    pub membership: &'a str,
}

/// Sign a tenant-membership access token (RS256) with the ACTIVE registry key,
/// else the env key — the same key choice as every other UDB access token.
/// `ttl_secs` is the caller's bound (never past the membership's expiry); the
/// token carries no roles beyond `roles` and is always a service-account
/// token. `Ok(None)` when no signing key is configured at all.
#[allow(clippy::too_many_arguments)]
pub fn sign_membership_access_token(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    account_kind: i32,
    now_unix: u64,
    ttl_secs: u64,
    pin: MembershipPin<'_>,
) -> Result<Option<(String, i64)>, String> {
    let (kid, private_pem) = match active_signing_key() {
        Some(active) => active,
        None => {
            let Some(pem) = env_signing_key(config)? else {
                return Ok(None);
            };
            (UDB_RS256_KID.to_string(), pem)
        }
    };
    sign_access_token_claims(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        roles,
        service_identity,
        jti,
        MEMBERSHIP_TOKEN_AUTH_METHOD,
        account_kind,
        now_unix,
        &private_pem,
        &kid,
        ttl_secs.max(1),
        Some(pin),
        None,
        None,
    )
    .map(Some)
}

/// The `auth_method` claim of every delegated job token.
pub const DELEGATED_TOKEN_AUTH_METHOD: &str = "delegated_job";

/// What a delegated job token (`ExchangeTokenForJob`) states beyond an
/// ordinary access token: the acting service (the RFC 8693 `act` claim), the
/// job, the signed purpose, and the `delegated` marker.
#[derive(Debug, Clone, Copy)]
pub struct DelegationClaims<'a> {
    /// The acting service's grant service identity (`act.sub`).
    pub actor_service_identity: &'a str,
    /// The service account holding that grant (`act.account_id`).
    pub actor_account_id: &'a str,
    pub job_id: &'a str,
    pub purpose: &'a str,
}

/// Sign a delegated job token (RS256, the ACTIVE registry key else the env
/// key, like every UDB access token). The subject, tenant, project, scopes and
/// account kind are the user's; the token carries no roles and no service
/// identity, so it is validated as a user bearer plus the delegation checks.
/// `ttl_secs` is already bounded by the caller. `Ok(None)` when no signing key
/// is configured.
#[allow(clippy::too_many_arguments)]
pub fn sign_delegated_access_token(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    jti: &str,
    account_kind: i32,
    now_unix: u64,
    ttl_secs: u64,
    delegation: DelegationClaims<'_>,
) -> Result<Option<(String, i64)>, String> {
    let (kid, private_pem) = match active_signing_key() {
        Some(active) => active,
        None => {
            let Some(pem) = env_signing_key(config)? else {
                return Ok(None);
            };
            (UDB_RS256_KID.to_string(), pem)
        }
    };
    sign_access_token_claims(
        config,
        subject,
        tenant_id,
        project_id,
        scopes,
        &[],
        "",
        jti,
        DELEGATED_TOKEN_AUTH_METHOD,
        account_kind,
        now_unix,
        &private_pem,
        &kid,
        ttl_secs.max(1),
        None,
        Some(delegation),
        None,
    )
    .map(Some)
}

/// The `acr` (assurance level) a token minted by `auth_method` states:
/// `aal2` for a second factor or a phishing-resistant passkey, else `aal1`.
/// Password logins completed with a second factor use the `pwd_*` methods.
pub fn acr_for_auth_method(auth_method: &str) -> &'static str {
    if matches!(
        auth_method,
        "mfa"
            | "webauthn"
            | "passkey"
            | "totp"
            | "pwd_otp"
            | "pwd_sms"
            | "pwd_totp"
            | "pwd_recovery"
            | "pwd_webauthn"
            | STEP_UP_AUTH_METHOD
    ) {
        "aal2"
    } else {
        "aal1"
    }
}

/// The RFC 8176 `amr` values a token minted by `auth_method` carries, or
/// `None` when the token is not the result of the user authenticating (a
/// refresh, an API-key or membership exchange, a service account): those keep
/// no `amr`/`auth_time`. `webauthn` (a passkey), `fed` (an OIDC identity
/// provider) and `invitation` (an accepted invitation's proven channel) name
/// methods RFC 8176 has no value for.
pub fn amr_for_auth_method(auth_method: &str) -> Option<&'static [&'static str]> {
    let amr: &'static [&'static str] = match auth_method {
        "pwd" | "password" => &["pwd"],
        // A one-time code: emailed code, authenticator app, recovery code.
        "pwd_otp" | "pwd_totp" | "pwd_recovery" => &["pwd", "otp"],
        "pwd_sms" => &["pwd", "sms"],
        "pwd_webauthn" => &["pwd", "webauthn"],
        "mfa" => &["pwd", "mfa"],
        "otp" | "magic_link" | "totp" => &["otp"],
        "webauthn" | "passkey" => &["webauthn"],
        "oidc" => &["fed"],
        "invitation" => &["invitation"],
        _ => return None,
    };
    Some(amr)
}

/// The `auth_method` claim of every step-up token.
pub const STEP_UP_AUTH_METHOD: &str = "step_up";

/// The `amr` value a step-up proven with an `AuthFactorKind` short name
/// (`TOTP`, `EMAIL_OTP`, `SMS_OTP`, `RECOVERY_CODE`, `WEBAUTHN`) states.
pub fn amr_for_step_up_factor(factor: &str) -> Option<&'static str> {
    match factor {
        "TOTP" | "EMAIL_OTP" | "RECOVERY_CODE" => Some("otp"),
        "SMS_OTP" => Some("sms"),
        "WEBAUTHN" => Some("webauthn"),
        _ => None,
    }
}

/// What a step-up token is minted for: the session subject that just proved
/// a second factor, the action it unlocks, and the factor used.
#[derive(Debug, Clone, Copy)]
pub struct StepUpGrant<'a> {
    pub subject: &'a str,
    pub tenant_id: &'a str,
    pub project_id: &'a str,
    /// The `jti`: the caller's own session-bound access-token id (`sess_…` /
    /// `rtf_…`) so revoking that session also kills the step-up token.
    pub jti: &'a str,
    pub action: &'a str,
    /// `AuthFactorKind` short name, e.g. `EMAIL_OTP`.
    pub factor: &'a str,
}

/// Sign a short-lived step-up token (RS256, the ACTIVE registry key else the
/// env key, like every UDB token). It carries `acr = aal2`, `amr` for the
/// proven factor, `auth_time = now`, `step_up_action`, `step_up_factor` and
/// `token_use = "step_up"`, and no scopes or roles: [`validate_bearer_token`]
/// refuses it as an access token. `Ok(None)` when no signing key is
/// configured.
pub fn sign_step_up_token(
    config: &SecurityConfig,
    grant: StepUpGrant<'_>,
    now_unix: u64,
    ttl_secs: u64,
) -> Result<Option<(String, i64)>, String> {
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde_json::json;

    let (kid, private_pem) = match active_signing_key() {
        Some(active) => active,
        None => {
            let Some(pem) = env_signing_key(config)? else {
                return Ok(None);
            };
            (UDB_RS256_KID.to_string(), pem)
        }
    };
    let encoding_key = EncodingKey::from_rsa_pem(private_pem.as_bytes())
        .map_err(|e| format!("invalid JWT private key: {e}"))?;
    let exp = now_unix.saturating_add(ttl_secs.max(1)) as i64;
    let amr: Vec<&str> = amr_for_step_up_factor(grant.factor).into_iter().collect();
    let mut claims = serde_json::Map::new();
    claims.insert("sub".into(), json!(grant.subject));
    claims.insert("iat".into(), json!(now_unix as i64));
    claims.insert("exp".into(), json!(exp));
    claims.insert("jti".into(), json!(grant.jti));
    if !grant.tenant_id.is_empty() {
        claims.insert("tenant_id".into(), json!(grant.tenant_id));
    }
    if !grant.project_id.is_empty() {
        claims.insert("project_id".into(), json!(grant.project_id));
    }
    claims.insert("token_use".into(), json!(STEP_UP_TOKEN_USE));
    claims.insert("auth_method".into(), json!(STEP_UP_AUTH_METHOD));
    claims.insert("acr".into(), json!("aal2"));
    claims.insert("amr".into(), json!(amr));
    claims.insert("auth_time".into(), json!(now_unix as i64));
    claims.insert("step_up_action".into(), json!(grant.action));
    claims.insert("step_up_factor".into(), json!(grant.factor));
    if let Some(iss) = &config.jwt_issuer {
        claims.insert("iss".into(), json!(iss));
    }
    if let Some(aud) = &config.jwt_audience {
        claims.insert("aud".into(), json!(aud));
    }
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(kid);
    let token = encode(&header, &serde_json::Value::Object(claims), &encoding_key)
        .map_err(|e| format!("failed to sign step-up token: {e}"))?;
    Ok(Some((token, exp)))
}

#[allow(clippy::too_many_arguments)]
fn sign_access_token_claims(
    config: &SecurityConfig,
    subject: &str,
    tenant_id: &str,
    project_id: &str,
    scopes: &[String],
    roles: &[String],
    service_identity: &str,
    jti: &str,
    auth_method: &str,
    account_kind: i32,
    now_unix: u64,
    private_pem: &str,
    kid: &str,
    ttl: u64,
    membership: Option<MembershipPin<'_>>,
    delegation: Option<DelegationClaims<'_>>,
    // When the user proved `auth_method`: `None` is now (an ordinary sign-in);
    // zero or less is unknown and states no `auth_time`.
    auth_time_unix: Option<i64>,
) -> Result<(String, i64), String> {
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde_json::json;

    let encoding_key = EncodingKey::from_rsa_pem(private_pem.as_bytes())
        .map_err(|e| format!("invalid JWT private key: {e}"))?;
    let exp = now_unix.saturating_add(ttl) as i64;
    let mut claims = serde_json::Map::new();
    claims.insert("sub".into(), json!(subject));
    claims.insert("iat".into(), json!(now_unix as i64));
    claims.insert("exp".into(), json!(exp));
    claims.insert("jti".into(), json!(jti));
    if !tenant_id.is_empty() {
        claims.insert("tenant_id".into(), json!(tenant_id));
    }
    if !project_id.is_empty() {
        claims.insert("project_id".into(), json!(project_id));
    }
    if !scopes.is_empty() {
        claims.insert("scopes".into(), json!(scopes));
    }
    if !roles.is_empty() {
        claims.insert("roles".into(), json!(roles));
    }
    if !service_identity.is_empty() {
        claims.insert("service_identity".into(), json!(service_identity));
    }
    // Carry the account classification so `AuthenticateBearer`/`ValidateToken`
    // can return it on the verified principal (a service account must be
    // assertable as such from the token alone). Omitted when UNSPECIFIED (tag 0)
    // so legacy verifiers and person tokens are unchanged.
    if account_kind != 0 {
        claims.insert("account_kind".into(), json!(account_kind));
    }
    if let Some(pin) = membership {
        claims.insert("home_tenant_id".into(), json!(pin.home_tenant_id));
        claims.insert("mbr".into(), json!(pin.membership));
    }
    if let Some(delegation) = delegation {
        claims.insert(
            "act".into(),
            json!({
                "sub": delegation.actor_service_identity,
                "account_id": delegation.actor_account_id,
            }),
        );
        claims.insert("job_id".into(), json!(delegation.job_id));
        claims.insert("purpose".into(), json!(delegation.purpose));
        claims.insert("delegated".into(), json!(true));
    }
    if !auth_method.is_empty() {
        claims.insert("auth_method".into(), json!(auth_method));
        // Assurance level (ACR): multi-factor / phishing-resistant methods are
        // AAL2; everything else is AAL1. Resource servers gate step-up on this.
        claims.insert("acr".into(), json!(acr_for_auth_method(auth_method)));
        // RFC 8176 authentication methods and the time the user proved them.
        // Only a token minted by an actual sign-in carries them: a refreshed or
        // exchanged token does not re-authenticate the user, so it states no
        // `amr`/`auth_time` rather than a misleading "now".
        if let Some(amr) = amr_for_auth_method(auth_method) {
            claims.insert("amr".into(), json!(amr));
            let auth_time = auth_time_unix.unwrap_or(now_unix as i64);
            if auth_time > 0 {
                claims.insert("auth_time".into(), json!(auth_time));
            }
        }
    }
    if let Some(iss) = &config.jwt_issuer {
        claims.insert("iss".into(), json!(iss));
    }
    if let Some(aud) = &config.jwt_audience {
        claims.insert("aud".into(), json!(aud));
    }
    let mut header = Header::new(Algorithm::RS256);
    // Stamp the signing key's `kid` so JWKS consumers can select the verification
    // key by `kid`. For the env fallback this is `UDB_RS256_KID`; for a registry
    // ACTIVE key it is that key's id (matching the JWK published in JWKS).
    header.kid = Some(kid.to_string());
    let token = encode(&header, &serde_json::Value::Object(claims), &encoding_key)
        .map_err(|e| format!("failed to sign access token: {e}"))?;
    Ok((token, exp))
}

/// Decode and validate a raw bearer JWT against the configured public key and
/// validation rules, returning the mapped claims. This shares one validation
/// path with the per-request broker flow (`security_from_request`) so the auth
/// service's `Authenticate` RPC enforces the same `exp`/`nbf`/`iss`/`aud`/alg
/// rules. `Err` carries a caller-safe message (no key material).
///
/// A step-up token ([`STEP_UP_TOKEN_USE`]) is refused here: it proves a recent
/// second factor for one action and carries no scopes, so it must never pass
/// as an access token. [`validate_step_up_token`] is its only validator.
pub fn validate_bearer_token(
    config: &SecurityConfig,
    token: &str,
) -> Result<SecurityClaims, String> {
    validate_bearer_token_with_assurance(config, token).map(|(claims, _)| claims)
}

/// [`validate_bearer_token`] plus the token's [`TokenAssurance`] claims
/// (`acr`, `amr`, `auth_time`), from one signature verification.
pub fn validate_bearer_token_with_assurance(
    config: &SecurityConfig,
    token: &str,
) -> Result<(SecurityClaims, TokenAssurance), String> {
    let payload = decode_verified_jwt_payload(config, token)?;
    if payload.get("token_use").and_then(serde_json::Value::as_str) == Some(STEP_UP_TOKEN_USE) {
        return Err("invalid JWT token: a step-up token is not an access token".to_string());
    }
    let assurance = TokenAssurance::from_payload(&payload);
    let claims = serde_json::from_value::<SecurityClaims>(payload)
        .map_err(|e| format!("invalid JWT token: {e}"))?;
    Ok((claims, assurance))
}

/// Validate a step-up token minted by [`sign_step_up_token`]: the same
/// signature/`exp`/`iss`/`aud`/alg rules as an access token, and it must carry
/// `token_use = "step_up"` and a non-empty `step_up_action`. Returns the
/// subject claims (scopes/roles empty) and the assurance claims.
pub fn validate_step_up_token(
    config: &SecurityConfig,
    token: &str,
) -> Result<(SecurityClaims, TokenAssurance), String> {
    let payload = decode_verified_jwt_payload(config, token)?;
    if payload.get("token_use").and_then(serde_json::Value::as_str) != Some(STEP_UP_TOKEN_USE) {
        return Err("invalid step-up token: not a step-up token".to_string());
    }
    let assurance = TokenAssurance::from_payload(&payload);
    if assurance.step_up_action.trim().is_empty() {
        return Err("invalid step-up token: no step_up_action".to_string());
    }
    let claims = serde_json::from_value::<SecurityClaims>(payload)
        .map_err(|e| format!("invalid step-up token: {e}"))?;
    Ok((claims, assurance))
}

/// The `token_use` claim value that marks a step-up token.
pub const STEP_UP_TOKEN_USE: &str = "step_up";

/// Authentication-assurance claims of a verified UDB token: the assurance
/// level, the methods used (RFC 8176 `amr`), when the user authenticated, and
/// for a step-up token the action and second factor it was minted for.
/// Fields are empty/0 when the token does not carry them (refreshed tokens,
/// tokens minted before 0.6.6, external IdP tokens).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenAssurance {
    pub acr: String,
    pub amr: Vec<String>,
    pub auth_time: i64,
    pub step_up_action: String,
    /// The `AuthFactorKind` short name (`TOTP`, `EMAIL_OTP`, `SMS_OTP`,
    /// `WEBAUTHN`, `RECOVERY_CODE`) a step-up token was proven with.
    pub step_up_factor: String,
}

impl TokenAssurance {
    fn from_payload(payload: &serde_json::Value) -> Self {
        let text = |key: &str| {
            payload
                .get(key)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        Self {
            acr: text("acr"),
            amr: payload
                .get("amr")
                .and_then(serde_json::Value::as_array)
                .map(|values| {
                    values
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default(),
            auth_time: payload
                .get("auth_time")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
            step_up_action: text("step_up_action"),
            step_up_factor: text("step_up_factor"),
        }
    }
}

/// Signature/`exp`/`nbf`/`iss`/`aud`/alg verification shared by every UDB JWT
/// validator; returns the raw claim payload.
fn decode_verified_jwt_payload(
    config: &SecurityConfig,
    token: &str,
) -> Result<serde_json::Value, String> {
    // Pick the decoding-key constructor by the token's declared algorithm
    // family. A blind `from_rsa_pem().or_else(from_ec_pem)…` chain can build a
    // wrong-family key from a PEM that several constructors accept by tag, which
    // then surfaces as a confusing `InvalidAlgorithm` at verification time.
    let header =
        jsonwebtoken::decode_header(token).map_err(|e| format!("invalid JWT header: {e}"))?;
    // Registry-by-kid resolution (rotation overlap window): when the DB-backed
    // signing-key registry has published an ACTIVE/VERIFYING public key matching
    // the token's `kid`, verify against THAT key. This lets tokens signed by a
    // just-rotated ACTIVE key (or an about-to-retire VERIFYING key) validate even
    // without a JWKS URL — covering the whole overlap window, not just the env
    // key's single kid. Registry keys are RS256; non-RSA tokens skip this and use
    // the env path. Falls through to the env public key when the kid is unknown.
    let registry_key = header
        .kid
        .as_deref()
        .filter(|kid| !kid.trim().is_empty())
        .and_then(registry_public_pem_for_kid)
        .filter(|_| {
            matches!(
                header.alg,
                Algorithm::RS256
                    | Algorithm::RS384
                    | Algorithm::RS512
                    | Algorithm::PS256
                    | Algorithm::PS384
                    | Algorithm::PS512
            )
        });
    let decoding_key = if config.jwt_jwks_url.is_some() {
        jwks_decoding_key(config, &header)?
    } else if let Some(pem) = registry_key {
        DecodingKey::from_rsa_pem(pem.as_bytes())
            .map_err(|e| format!("invalid registry JWT public key format: {e}"))?
    } else {
        let Some(jwt_key_env) = config.jwt_public_key.clone() else {
            return Err(
                "JWT validation is not configured (set UDB_JWT_PUBLIC_KEY or UDB_JWT_JWKS_URL)"
                    .to_string(),
            );
        };
        let public_pem = SecurityConfig::resolve_pem(&jwt_key_env)?.ok_or_else(|| {
            "JWT validation is not configured (set UDB_JWT_PUBLIC_KEY or UDB_JWT_JWKS_URL)"
                .to_string()
        })?;
        if public_key_is_refused(&public_pem) {
            return Err(
                "invalid JWT token: its signing key was revoked or retired; authenticate again"
                    .to_string(),
            );
        }
        let key_bytes = public_pem.into_bytes();
        match header.alg {
            Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512 => DecodingKey::from_rsa_pem(&key_bytes),
            Algorithm::ES256 | Algorithm::ES384 => DecodingKey::from_ec_pem(&key_bytes),
            Algorithm::EdDSA => DecodingKey::from_ed_pem(&key_bytes),
            Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512 => {
                return Err(
                    "symmetric (HMAC) JWTs are not supported; configure an asymmetric key"
                        .to_string(),
                );
            }
        }
        .map_err(|e| format!("invalid JWT public key format: {e}"))?
    };
    let mut validation = build_jwt_validation(config);
    // jsonwebtoken's verifier rejects the token if ANY algorithm in
    // `validation.algorithms` belongs to a different key family than the decoding
    // key (it returns `InvalidAlgorithm` before even checking the signature). The
    // default allow-list spans RSA, EC, and EdDSA families, so an RSA key paired
    // with the (multi-family) default set would otherwise fail every token. Narrow
    // the allowed set to the presented token's family; an empty result means the
    // token's algorithm family is not permitted by the configured allow-list.
    let presented_family = jwt_algorithm_family(header.alg);
    validation
        .algorithms
        .retain(|alg| jwt_algorithm_family(*alg) == presented_family);
    if validation.algorithms.is_empty() {
        return Err(format!(
            "JWT algorithm {:?} is not permitted by the configured allowed algorithms",
            header.alg
        ));
    }
    decode::<serde_json::Value>(token, &decoding_key, &validation)
        .map(|data| data.claims)
        .map_err(|e| match e.kind() {
            jsonwebtoken::errors::ErrorKind::ExpiredSignature => {
                format!("{BEARER_EXPIRED_MESSAGE}: its exp has passed")
            }
            _ => format!("invalid JWT token: {e}"),
        })
}

/// Start of every bearer refusal message that means "the token expired".
/// [`bearer_refusal_reason`] maps it to `UDB_TOKEN_EXPIRED`.
pub const BEARER_EXPIRED_MESSAGE: &str = "bearer token expired";

/// Start of every bearer refusal message that means "the token is no longer
/// backed by live state" (revoked jti, session or family; inactive or revoked
/// user or tenant; a delegated token's actor no longer allowed).
/// [`bearer_refusal_reason`] maps it to `UDB_TOKEN_REVOKED`.
pub const BEARER_REVOKED_MESSAGE: &str = "bearer token revoked";

/// The stable reason a bearer refusal message stands for, if any: expired →
/// `UDB_TOKEN_EXPIRED`, revoked → `UDB_TOKEN_REVOKED`. Any other refusal (bad
/// signature, wrong issuer, malformed) has no specific reason and keeps the
/// generic authentication-failed one.
pub(crate) fn bearer_refusal_reason(
    message: &str,
) -> Option<crate::runtime::error_reasons::ErrorReason> {
    let message = message.trim_start();
    if message.starts_with(BEARER_EXPIRED_MESSAGE) {
        Some(crate::runtime::error_reasons::TOKEN_EXPIRED)
    } else if message.starts_with(BEARER_REVOKED_MESSAGE) {
        Some(crate::runtime::error_reasons::TOKEN_REVOKED)
    } else {
        None
    }
}

/// The Unauthenticated status for a refused bearer whose refusal message is
/// `message`: an expired or revoked token carries `UDB_TOKEN_EXPIRED` /
/// `UDB_TOKEN_REVOKED` (and says so in its message); anything else keeps
/// `fallback_message` and the generic reason. `decision_id` is the
/// `policy_decision_id` the refusal records.
pub(crate) fn bearer_refusal_status(
    decision_id: &str,
    message: &str,
    fallback_message: &str,
) -> tonic::Status {
    match bearer_refusal_reason(message) {
        Some(reason) => {
            let public = if reason.code == crate::runtime::error_reasons::TOKEN_EXPIRED.code {
                "bearer token expired; refresh it or sign in again"
            } else {
                "bearer token revoked or no longer valid; sign in again"
            };
            crate::runtime::error_reasons::annotate(
                crate::runtime::executor_utils::unauthenticated_status(decision_id, public),
                reason,
                None,
                None,
            )
        }
        None => {
            crate::runtime::executor_utils::unauthenticated_status(decision_id, fallback_message)
        }
    }
}

// ── Data-plane token-validation cache ─────────────────────────────────────────
// The data plane re-validates the SAME bearer on every request (e.g. a PHP-FPM
// app reusing one admin/user token), so the broker was doing PEM-parse + RSA
// signature verification — asymmetric crypto — on EVERY call. This short-TTL cache
// turns the repeated case into a map lookup, which is the latency a high-volume
// client (PHP especially) actually feels.
//
// SAFETY (this is the auth hot path, so the invariants are explicit):
//   * Keyed by the FULL token string — never a hash — so no collision can swap one
//     token's claims for another's.
//   * A hit is served ONLY while BOTH the TTL window is open AND the token's own
//     `exp` has not passed; a cached entry can never outlive the token.
//   * The TTL (default 5s) bounds how long a *revoked* token could still be served
//     under the optional hardened-revocation posture; `UDB_TOKEN_VALIDATION_CACHE_TTL_SECS=0`
//     disables the cache entirely.
//   * Fail-safe: a poisoned lock or any miss falls through to full validation.
//   * `validate_bearer_token` itself stays UNCACHED — the AuthnService RPCs
//     (Authenticate / ValidateToken / refresh) always perform a fresh verify.
const TOKEN_CACHE_CAPACITY: usize = 4096;

fn token_validation_cache_ttl() -> std::time::Duration {
    static TTL: OnceLock<std::time::Duration> = OnceLock::new();
    *TTL.get_or_init(|| {
        let secs = std::env::var("UDB_TOKEN_VALIDATION_CACHE_TTL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(5);
        std::time::Duration::from_secs(secs)
    })
}

#[allow(clippy::type_complexity)]
fn token_validation_cache()
-> &'static Mutex<HashMap<String, (SecurityClaims, Option<i64>, std::time::Instant)>> {
    static CACHE: OnceLock<
        Mutex<HashMap<String, (SecurityClaims, Option<i64>, std::time::Instant)>>,
    > = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Data-plane bearer validation with a short-TTL result cache (see the notes
/// above). Semantically identical to [`validate_bearer_token`] on a miss; used by
/// [`security_from_request`] so the high-volume data plane does not pay RSA
/// verification on every repeat of the same token.
pub fn validate_bearer_token_cached(
    config: &SecurityConfig,
    token: &str,
) -> Result<SecurityClaims, String> {
    let ttl = token_validation_cache_ttl();
    if ttl.is_zero() {
        return validate_bearer_token(config, token);
    }
    let now = std::time::Instant::now();
    let now_unix = unix_now() as i64;
    if let Ok(cache) = token_validation_cache().lock() {
        if let Some((claims, exp, cached_at)) = cache.get(token) {
            let fresh = now.duration_since(*cached_at) < ttl;
            let unexpired = exp.map(|e| now_unix < e).unwrap_or(true);
            if fresh && unexpired {
                return Ok(claims.clone());
            }
        }
    }
    let claims = validate_bearer_token(config, token)?;
    let exp = claims.exp;
    if let Ok(mut cache) = token_validation_cache().lock() {
        // Bounded memory: drop stale entries first, then hard-clear if still full.
        if cache.len() >= TOKEN_CACHE_CAPACITY {
            cache.retain(|_, (_, _, at)| now.duration_since(*at) < ttl);
            if cache.len() >= TOKEN_CACHE_CAPACITY {
                cache.clear();
            }
        }
        cache.insert(token.to_string(), (claims.clone(), exp, now));
    }
    Ok(claims)
}

// ── API-key data-plane principal (UDB-AUTH-004) ───────────────────────────────
// A scoped service `x-api-key` authenticates DataBroker CRUD only after the
// async credential layer has validated it against the durable key and grant
// stores. This synchronous consumer never performs I/O or owns a fallback
// resolver.

/// Project the shared verified-principal contract back into the claim shape
/// consumed by existing scope/role/tenant gates. This performs no validation;
/// the principal was already verified by the asynchronous credential layer.
pub(crate) fn claims_from_verified_principal(
    principal: &crate::runtime::credential_layer::VerifiedPrincipal,
) -> SecurityClaims {
    SecurityClaims {
        sub: Some(principal.subject.clone()),
        tenant_id: Some(principal.tenant_id.clone()),
        project_id: Some(principal.project_id.clone()),
        scopes: Some(principal.scopes.clone()),
        roles: Some(principal.roles.clone()),
        // Empty ⇒ `None` so the JWT branch's `unwrap_or_else(|| "unknown")`
        // renders "unknown" rather than an empty service identity (matches the
        // pre-verified-principal claim mapping).
        service_identity: non_empty(principal.service_identity.clone()),
        jti: Some(principal.credential_id.clone()),
        auth_method: Some(principal.auth_method.clone()),
        exp: (principal.expires_at_unix > 0).then_some(principal.expires_at_unix),
        account_kind: principal.account_kind,
        acr: principal.acr.clone(),
        // The signed token's purpose claim, so the served path marks it
        // verified exactly like the direct JWT path does.
        purpose: principal.purpose.clone(),
        ..Default::default()
    }
}

/// Fail-closed reconciliation of a resolved API-key principal against the caller's
/// headers. Returns the canonical principal DERIVED FROM THE RECORD, or a denial.
///
/// Security rules (mirroring the AUTH-005 `x-user-id` rule for the JWT path):
///   * async resolution not performed → `Unauthenticated`.
///   * unknown/revoked/expired key → `Unauthenticated`.
///   * key-store error → `Unauthenticated` (deny; never fail open, no key material).
///   * a non-empty `x-user-id`/`x-tenant-id`/`x-udb-project-id` that DISAGREES with
///     the record → `PermissionDenied`. These headers may only echo the record;
///     they can never redirect the principal or move the key to another
///     tenant/project. `x-scopes`/`x-service-identity` are ignored entirely.
fn reconcile_api_key_principal(
    resolved: Result<Option<crate::runtime::credential_layer::VerifiedPrincipal>, String>,
    resolution_performed: bool,
    header_user_id: &str,
    header_tenant_id: &str,
    header_project_id: &str,
) -> Result<crate::runtime::credential_layer::VerifiedPrincipal, Status> {
    if !resolution_performed {
        return Err(crate::runtime::executor_utils::unauthenticated_status(
            "api_key_resolver_absent",
            "x-api-key authentication is not available on this listener (the async credential \
             resolver did not run). Send 'authorization: Bearer <jwt>' instead, or enable \
             API-key authentication on the broker.",
        ));
    }
    let principal = match resolved {
        Ok(Some(principal)) => principal,
        Ok(None) => {
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "api_key_invalid",
                "x-api-key is invalid, revoked, or expired",
            ));
        }
        Err(_) => {
            // Fail closed on a key-store error, but signal it as a DEPENDENCY
            // outage, not an auth failure: a key that cannot be validated because
            // the store is unreachable (e.g. Postgres down) is UNAVAILABLE
            // (retryable), never UNAUTHENTICATED — otherwise a database outage
            // masquerades as "your credential is bad" (UDB-DB-READINESS-001).
            // Still fail closed: never fall back to header trust or fail open;
            // the caller-facing status carries no key material or store detail.
            return Err(crate::runtime::executor_utils::retryable_status(
                "authn",
                "api_key_validate",
                1000,
                "x-api-key could not be validated (key store unavailable); retry once the \
                 credential store is reachable",
            ));
        }
    };
    if !header_user_id.is_empty() && header_user_id != principal.subject {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "api_key_user_id_mismatch",
            "x-user-id does not match the API key owner; the request principal is the key's \
             stored owner. Do not send a different id in x-user-id.",
        ));
    }
    if !header_tenant_id.is_empty() && header_tenant_id != principal.tenant_id {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "api_key_tenant_mismatch",
            "x-tenant-id does not match the API key's tenant; a key is bound to its stored \
             tenant and cannot be used for another.",
        ));
    }
    if !header_project_id.is_empty() && header_project_id != principal.project_id {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "api_key_project_mismatch",
            "x-udb-project-id does not match the API key's project; a key is bound to its \
             stored project.",
        ));
    }
    Ok(principal)
}

/// The scope that lets a service send the bearers of the people it serves over
/// a connection that presents the service's own certificate. It has to be on the
/// certificate binding, so it is approved per certificate and only by somebody
/// who may grant it.
pub(crate) const FORWARD_PERSON_BEARER_SCOPE: &str = "udb:authn:forward-person-bearer";

/// Whether a credential may be used over a connection that presents the
/// certificate behind `binding`. The credential stays the authorization
/// principal; the certificate never adds a scope to it.
///
/// - A service's own bearer or API key: same service, tenant and project
///   ([`enforce_certificate_credential_composition_for_home`]).
/// - A delegated job token: the certificate must be the acting service's.
/// - A person's bearer: only when the binding carries
///   [`FORWARD_PERSON_BEARER_SCOPE`]. The person has no service identity to
///   compare, so this is the explicit approval that the service handles
///   people's tokens; tenant and project still have to match.
pub(crate) fn enforce_certificate_matches_credential(
    binding: &crate::runtime::credential_layer::VerifiedPrincipal,
    credential: &crate::runtime::credential_layer::VerifiedPrincipal,
) -> Result<(), Status> {
    if let Some(actor) = credential.delegated_actor.as_deref() {
        // An actor-less delegation must not match a binding by both being blank.
        let actor = if actor.trim().is_empty() {
            "unnamed delegation actor"
        } else {
            actor
        };
        return enforce_certificate_credential_composition(
            binding,
            actor,
            &credential.tenant_id,
            &credential.project_id,
        );
    }
    if crate::runtime::service::method_security::is_person_bearer(credential) {
        if !binding.scopes.iter().any(|scope| {
            scope
                .trim()
                .eq_ignore_ascii_case(FORWARD_PERSON_BEARER_SCOPE)
        }) {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "certificate_credential_identity_mismatch",
                "a person's bearer needs a client certificate whose binding has the scope \
                 udb:authn:forward-person-bearer",
            ));
        }
        return enforce_certificate_credential_composition(
            binding,
            &binding.service_identity,
            &credential.tenant_id,
            &credential.project_id,
        );
    }
    enforce_certificate_credential_composition_for_home(
        binding,
        &credential.service_identity,
        &credential.tenant_id,
        &credential.project_id,
        &credential.home_tenant_id,
    )
}

pub(crate) fn enforce_certificate_credential_composition(
    binding: &crate::runtime::credential_layer::VerifiedPrincipal,
    credential_service_identity: &str,
    credential_tenant: &str,
    credential_project: &str,
) -> Result<(), Status> {
    enforce_certificate_credential_composition_for_home(
        binding,
        credential_service_identity,
        credential_tenant,
        credential_project,
        "",
    )
}

/// [`enforce_certificate_credential_composition`] for a bearer that may be a
/// tenant-membership token. A certificate binding always resolves through the
/// service account's HOME grant, so for a membership token
/// (`credential_home_tenant` non-empty) the binding must belong to that home
/// tenant; the token's own tenant/project are the target's and are re-checked
/// against the membership on every use. The service identity must match
/// either way. Every other bearer composes exactly as before.
pub(crate) fn enforce_certificate_credential_composition_for_home(
    binding: &crate::runtime::credential_layer::VerifiedPrincipal,
    credential_service_identity: &str,
    credential_tenant: &str,
    credential_project: &str,
    credential_home_tenant: &str,
) -> Result<(), Status> {
    if !credential_home_tenant.trim().is_empty() {
        if credential_service_identity.trim() != binding.service_identity.trim() {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "certificate_credential_identity_mismatch",
                "the client certificate binding belongs to a different service identity",
            ));
        }
        if credential_home_tenant.trim() != binding.tenant_id.trim() {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "certificate_credential_tenant_mismatch",
                "the client certificate binding belongs to a different tenant",
            ));
        }
        return Ok(());
    }
    if credential_service_identity.trim() != binding.service_identity.trim() {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "certificate_credential_identity_mismatch",
            "the client certificate binding belongs to a different service identity",
        ));
    }
    if credential_tenant.trim() != binding.tenant_id.trim() {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "certificate_credential_tenant_mismatch",
            "the client certificate binding belongs to a different tenant",
        ));
    }
    if credential_project.trim() != binding.project_id.trim() {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "certificate_credential_project_mismatch",
            "the client certificate binding belongs to a different project",
        ));
    }
    Ok(())
}

pub fn security_from_request<T>(request: &Request<T>) -> Result<SecurityContext, Status> {
    resolve_request_security(request, false).map(|(security, _)| security)
}

/// Return the exact credential lineage that produced the security context.
/// Durable ownership must use this raw identity, not the audit display fallback
/// used by `SecurityContext.service_identity` when a human has no service claim.
/// Header-only development requests intentionally have no verified principal.
pub(crate) fn security_and_verified_principal_from_request<T>(
    request: &Request<T>,
) -> Result<
    (
        SecurityContext,
        Option<crate::runtime::credential_layer::VerifiedPrincipal>,
    ),
    Status,
> {
    resolve_request_security(request, true)
}

fn resolve_request_security<T>(
    request: &Request<T>,
    retain_principal: bool,
) -> Result<
    (
        SecurityContext,
        Option<crate::runtime::credential_layer::VerifiedPrincipal>,
    ),
    Status,
> {
    let config = SecurityConfig::current();
    let metadata = request.metadata();
    let header = |name: &str| {
        metadata
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string()
    };

    let trace_id = non_empty(header("traceparent"))
        .and_then(|traceparent| traceparent.split('-').nth(1).map(ToString::to_string))
        .or_else(|| non_empty(header("x-trace-id")))
        .unwrap_or_default();

    let correlation_id = header("x-correlation-id");
    let user_id = header("x-user-id");
    let consistency = header("x-udb-consistency");
    let client_catalog_version = header("x-udb-client-catalog-version");
    let target_backend = header("x-udb-target-backend");
    let target_instance = header("x-udb-target-instance");
    let routing_policy = header("x-udb-routing-policy");
    let read_fence_json = header("x-udb-read-fence");
    let project_id_header = non_empty(header("x-udb-project-id"))
        .or_else(|| non_empty(header("x-project-id")))
        .unwrap_or_default();
    let primary_read = header_bool("x-udb-primary-read", &header);
    let eventual_consistency_allowed = header_bool("x-udb-eventual-consistency-allowed", &header)
        || matches!(
            consistency.to_ascii_lowercase().replace('-', "_").as_str(),
            "eventual" | "eventual_consistency"
        );
    let max_replica_lag_ms = header("x-udb-max-replica-lag-ms")
        .parse::<u64>()
        .unwrap_or_default();
    let auth_header = header("authorization");
    let bearer = auth_header.strip_prefix("Bearer ");
    let api_key_header =
        non_empty(header("x-api-key")).or_else(|| non_empty(header("x-udb-api-key")));
    let session_header = non_empty(header("x-udb-session"))
        .or_else(|| non_empty(header("x-udb-session-id")))
        .or_else(|| non_empty(header("x-session-id")));
    if (bearer.is_some() && (api_key_header.is_some() || session_header.is_some()))
        || (api_key_header.is_some() && session_header.is_some())
    {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "multiple_credentials",
            "send exactly one application credential; a bearer cannot be combined with an API key or session",
        ));
    }
    if session_header.is_some() {
        return Err(crate::runtime::executor_utils::unauthenticated_status(
            "session_credential_rejected",
            "direct session credentials are not accepted by DataBroker; exchange the session for a bearer token",
        ));
    }
    if request
        .extensions()
        .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
        .map(|resolved| resolved.certificate_resolution_unavailable)
        .unwrap_or(false)
    {
        // A transient DB outage while resolving the certificate binding is a
        // retryable dependency failure, not a bad certificate. See
        // UDB-DB-READINESS-001.
        return Err(crate::runtime::executor_utils::retryable_status(
            "authn",
            "certificate_resolution",
            crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
            "credential store temporarily unavailable",
        ));
    }
    if request
        .extensions()
        .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
        .map(|resolved| {
            resolved.certificate_resolution_failed
                || (resolved.certificate_present && resolved.certificate_principal.is_none())
        })
        .unwrap_or(false)
    {
        return Err(crate::runtime::executor_utils::unauthenticated_status(
            "certificate_binding_unverified",
            "client certificate binding could not be verified; request denied",
        ));
    }

    if config.jwt_public_key.is_some()
        || config.jwt_jwks_url.is_some()
        || bearer.is_some()
        || api_key_header.is_some()
    {
        // Every application credential enters this branch. API-key validation
        // must not depend on JWT configuration, while a bearer presented
        // without any verifier must fail closed instead of falling through to
        // the insecure development/header path. JWKS-only deployments also
        // belong here; `validate_bearer_token` resolves their key dynamically.
        let token = match bearer {
            Some(token) => token,
            None => {
                // UDB-AUTH-004: no Bearer JWT — a scoped service `x-api-key` may
                // authenticate the DataBroker data plane. Validate it against
                // UDB's STORED key record via the installed principal resolver
                // (which reuses the single key validator `authn::validate_api_key`)
                // and derive the principal ENTIRELY from that record — never from
                // caller headers. Fail closed on an unknown/revoked/expired key, a
                // key-store error, a mismatched tenant/project, or a resolver that
                // is not wired. When neither a Bearer nor an `x-api-key` is present,
                // name both supported paths.
                let api_key = api_key_header.clone().unwrap_or_default();
                if api_key.trim().is_empty() {
                    // UDB-AUTH-007: a VERIFIED peer certificate may authenticate
                    // an mTLS-only service even though JWT verification is
                    // configured — but only through a SERVER-CONTROLLED
                    // registration: the certificate identity must resolve (via
                    // the installed grant resolver) to exactly one ACTIVE
                    // service account, whose stored tenant/project/approved
                    // scopes become the principal. No scope, tenant, or subject
                    // ever comes from a header on this path; a disagreeing
                    // header is rejected. Unregistered/unresolvable
                    // certificates keep failing closed exactly as before.
                    // fix_plan §3: the durable certificate-binding chain
                    // (binding → current grant, resolved async by the layer)
                    // is authoritative when present.
                    if let Some(principal) = request
                        .extensions()
                        .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
                        .and_then(|pre| pre.certificate_principal.clone())
                    {
                        let header_tenant = header("x-tenant-id");
                        if !user_id.trim().is_empty() && user_id.trim() != principal.subject {
                            return Err(crate::runtime::executor_utils::policy_status_with_code(
                                tonic::Code::PermissionDenied,
                                "authenticate",
                                "mtls_user_id_mismatch",
                                "x-user-id disagrees with the certificate-bound service account",
                            ));
                        }
                        if !header_tenant.trim().is_empty()
                            && header_tenant.trim() != principal.tenant_id
                        {
                            return Err(crate::runtime::executor_utils::policy_status_with_code(
                                tonic::Code::PermissionDenied,
                                "authenticate",
                                "mtls_tenant_mismatch",
                                "x-tenant-id disagrees with the certificate-bound tenant",
                            ));
                        }
                        if !project_id_header.trim().is_empty()
                            && project_id_header.trim() != principal.project_id
                        {
                            return Err(crate::runtime::executor_utils::policy_status_with_code(
                                tonic::Code::PermissionDenied,
                                "authenticate",
                                "mtls_project_mismatch",
                                "x-udb-project-id disagrees with the certificate-bound project",
                            ));
                        }
                        let verified_principal = retain_principal.then(|| principal.clone());
                        return Ok((
                            SecurityContext {
                                tenant_id: principal.tenant_id,
                                purpose: header("x-purpose"),
                                purpose_verified: false,
                                correlation_id: correlation_id.clone(),
                                user_id: principal.subject,
                                scopes: principal.scopes,
                                service_identity: principal.service_identity,
                                credential_type: principal.credential_type,
                                credential_id: principal.credential_id,
                                auth_method: principal.auth_method,
                                expires_at_unix: principal.expires_at_unix,
                                trace_id: trace_id.clone(),
                                project_id: principal.project_id,
                                consistency: consistency.clone(),
                                max_replica_lag_ms,
                                client_catalog_version: client_catalog_version.clone(),
                                target_backend: target_backend.clone(),
                                target_instance: target_instance.clone(),
                                routing_policy: routing_policy.clone(),
                                primary_read,
                                eventual_consistency_allowed,
                                read_fence_json: read_fence_json.clone(),
                                rate_limit_per_minute: principal.rate_limit_per_minute,
                            },
                            verified_principal,
                        ));
                    }
                    // CRIT-1: the durable certificate-binding chain (resolved
                    // asynchronously by the credential layer above) is the ONLY
                    // mTLS authority. There is deliberately NO weaker fallback —
                    // a binding miss stays a fail-closed missing-credential
                    // denial, never a lookup against mutable profile state.
                    return Err(crate::runtime::executor_utils::unauthenticated_status(
                        "missing_credentials",
                        "missing credentials: send 'authorization: Bearer <jwt>' (obtain the JWT \
                         via login), a scoped 'x-api-key', or connect with a REGISTERED mTLS \
                         service certificate.",
                    ));
                }
                // fix_plan §1: prefer the ASYNC layer's pre-resolved outcome
                // (durable lookup already awaited before dispatch — no worker
                // blocking). The sync trait seam below remains only for
                // requests that never traversed the layer (direct handler
                // construction in tests).
                let preresolved = request
                    .extensions()
                    .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
                    .and_then(|pre| pre.api_key.clone());
                let resolution_performed = preresolved.is_some();
                let resolved = preresolved.unwrap_or(Ok(None));
                let principal = reconcile_api_key_principal(
                    resolved,
                    resolution_performed,
                    user_id.trim(),
                    header("x-tenant-id").trim(),
                    project_id_header.trim(),
                )?;
                if let Some(binding) = request
                    .extensions()
                    .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
                    .and_then(|pre| pre.certificate_principal.as_ref())
                {
                    enforce_certificate_matches_credential(binding, &principal)?;
                }
                // Authz identity comes from the record: the owner is the request
                // principal (`user_id`), so a subject-bound ABAC policy for the key
                // owner applies. `service_identity` prefers the record's stored
                // value, else falls back to the owner id so the authz `Principal`
                // always has a stable, verified identity. Scopes are the record's
                // scopes — `x-scopes`/`x-service-identity` are never read here, so a
                // caller can never widen a key through request metadata.
                let service_identity = non_empty(principal.service_identity.clone())
                    .unwrap_or_else(|| principal.subject.clone());
                let verified_principal = retain_principal.then(|| principal.clone());
                return Ok((
                    SecurityContext {
                        tenant_id: principal.tenant_id,
                        purpose: header("x-purpose"),
                        purpose_verified: false,
                        correlation_id: correlation_id.clone(),
                        user_id: principal.subject,
                        scopes: principal.scopes,
                        service_identity,
                        credential_type: principal.credential_type,
                        credential_id: principal.credential_id,
                        auth_method: principal.auth_method,
                        expires_at_unix: principal.expires_at_unix,
                        trace_id: trace_id.clone(),
                        project_id: principal.project_id,
                        consistency: consistency.clone(),
                        max_replica_lag_ms,
                        client_catalog_version: client_catalog_version.clone(),
                        target_backend: target_backend.clone(),
                        target_instance: target_instance.clone(),
                        routing_policy: routing_policy.clone(),
                        primary_read,
                        eventual_consistency_allowed,
                        read_fence_json: read_fence_json.clone(),
                        // Carry the key's per-minute budget so the opt-in per-key
                        // limiter can raise this credential without a store lookup.
                        rate_limit_per_minute: principal.rate_limit_per_minute,
                    },
                    verified_principal,
                ));
            }
        };

        // Served requests consume the asynchronous layer's already-verified
        // bearer principal. Direct in-process tests that do not traverse the
        // layer retain the cached verifier fallback.
        let (claims, bearer_lineage) = match request
            .extensions()
            .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
            .and_then(|resolved| resolved.bearer.as_ref())
        {
            Some(Ok(principal)) => (claims_from_verified_principal(principal), principal.clone()),
            Some(Err(reason)) => {
                // A transient outage while consulting the durable typed-grant
                // store is a retryable dependency failure, not a bad credential.
                // The resolver TAGS a store outage as Unavailable; a genuine
                // invalid/ungranted bearer is an untagged string that stays
                // Unauthenticated (fail closed). See UDB-DB-READINESS-001.
                let status =
                    crate::runtime::executor_utils::status_from_store_string(reason.clone());
                if status.code() == tonic::Code::Unavailable {
                    return Err(status);
                }
                // An expired or revoked token says so (UDB_TOKEN_EXPIRED /
                // UDB_TOKEN_REVOKED); any other refusal stays generic.
                return Err(bearer_refusal_status(
                    "invalid_bearer_token",
                    reason,
                    "invalid bearer token",
                ));
            }
            None => {
                let claims = validate_bearer_token_cached(&config, token)
                    .map_err(|e| bearer_refusal_status("bearer_verification_failed", &e, &e))?;
                let principal =
                    crate::runtime::credential_layer::VerifiedPrincipal::from_verified_bearer_claims(
                        &claims,
                    );
                (claims, principal)
            }
        };

        // AUTH-005: the authorization principal is the VERIFIED JWT `sub` — never
        // the untrusted `x-user-id` header. A bearer for subject A carrying
        // `x-user-id: B` must NOT be able to authorize as B (identity confusion →
        // any subject-bound policy for B becomes reachable). Bind the principal to
        // the signed subject and reject a non-empty header that disagrees (fail
        // closed). End-user/on-behalf-of attribution belongs in a distinct field,
        // never in the authorization principal.
        let subject = claims.sub.clone().unwrap_or_default();
        if subject.trim().is_empty() {
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "jwt_subject_missing",
                "JWT subject claim is required",
            ));
        }
        if !user_id.trim().is_empty() && user_id.trim() != subject {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "user_id_subject_mismatch",
                "x-user-id does not match the verified bearer subject; the request principal is \
                 the signed JWT 'sub'. Do not send an end-user id in x-user-id — it is not an \
                 authorization principal.",
            ));
        }
        let user_id = subject;
        let claim_tenant = claims.tenant_id.as_deref().unwrap_or_default().trim();
        if claim_tenant.is_empty() {
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "jwt_tenant_missing",
                "JWT tenant_id claim is required",
            ));
        }
        let header_tenant = header("x-tenant-id");
        if !header_tenant.trim().is_empty() && header_tenant.trim() != claim_tenant {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "tenant_claim_mismatch",
                "x-tenant-id does not match the verified bearer tenant",
            ));
        }
        let claim_project = claims.project_id.as_deref().unwrap_or_default().trim();
        if !project_id_header.trim().is_empty() && project_id_header.trim() != claim_project {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "authenticate",
                "project_claim_mismatch",
                "project metadata does not match the verified bearer project",
            ));
        }
        // fix_plan §1.3: a verified peer certificate presented ALONGSIDE a
        // bearer is transport identity — it may only AGREE with the bearer's
        // service identity, never replace or widen it. A cert whose identity
        // disagrees with a bearer-carried service identity is a spliced
        // credential pair and is rejected. (A cert with no bearer-carried
        // service identity to compare against composes silently — the bearer
        // remains the authorization principal.)
        let preresolved_cert = request
            .extensions()
            .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
            .cloned();
        // HIGH-1: when the certificate resolves a SERVER-CONTROLLED binding,
        // its bound service identity, tenant and project must all AGREE with
        // the bearer. The selector text (fingerprint/SAN/CN) is not itself the
        // service identity and must never be compared as though it were.
        if let Some(binding) = preresolved_cert
            .as_ref()
            .and_then(|pre| pre.certificate_principal.as_ref())
        {
            enforce_certificate_matches_credential(binding, &bearer_lineage)?;
        }
        // Compute before the struct literal: the literal partially moves `claims`.
        let resolved_scopes = claims.resolved_scopes();
        let expires_at_unix = claims.exp.unwrap_or_default();
        // A purpose the signed token carries is verified; one only the
        // `x-purpose` header carries is not.
        let claim_purpose = claims
            .purpose
            .clone()
            .filter(|purpose| !purpose.trim().is_empty());
        let purpose_verified = claim_purpose.is_some();

        let verified_principal = retain_principal.then(|| bearer_lineage.clone());
        return Ok((
            SecurityContext {
                tenant_id: claim_tenant.to_string(),
                purpose: claim_purpose.unwrap_or_else(|| header("x-purpose")),
                purpose_verified,
                correlation_id,
                user_id,
                scopes: resolved_scopes,
                service_identity: claims
                    .service_identity
                    .unwrap_or_else(|| "unknown".to_string()),
                credential_type: bearer_lineage.credential_type,
                credential_id: bearer_lineage.credential_id,
                auth_method: bearer_lineage.auth_method,
                expires_at_unix,
                trace_id,
                project_id: claim_project.to_string(),
                consistency,
                max_replica_lag_ms,
                client_catalog_version: client_catalog_version.clone(),
                target_backend,
                target_instance,
                routing_policy,
                primary_read,
                eventual_consistency_allowed,
                read_fence_json,
                // Bearer/JWT principals carry no per-key budget — tenant default.
                rate_limit_per_minute: bearer_lineage.rate_limit_per_minute,
            },
            verified_principal,
        ));
    }

    // Development / local-test identity — the original pre-verified-principal
    // non-JWT tail, restored verbatim and gated on `allow_header_scopes`, which
    // `SecurityConfig` validation FORBIDS under any production posture. A signed
    // bearer / scoped API key / registered certificate was already fully
    // resolved and returned above, so headers are never an authority when a real
    // credential is present, and this block cannot execute in production
    // (which always configures a JWT verifier and reaches the branch above). An
    // optional verified peer certificate — or the legacy client-identity headers
    // — names the service identity; header scopes hydrate the dev principal.
    if config.allow_header_scopes {
        let service_identity = if config.mtls_required {
            request
                .peer_certs()
                .as_deref()
                .and_then(|certs| certs.first())
                .and_then(|cert| service_identity_from_der(cert.as_ref()))
                .ok_or_else(|| {
                    crate::runtime::executor_utils::unauthenticated_status(
                        "mtls_certificate_required",
                        "mTLS client certificate required — header fallback disabled",
                    )
                })?
        } else {
            request
                .peer_certs()
                .as_deref()
                .and_then(|certs| certs.first())
                .and_then(|cert| service_identity_from_der(cert.as_ref()))
                .or_else(|| non_empty(header("x-client-cert-cn")))
                .or_else(|| non_empty(header("x-service-identity")))
                .unwrap_or_else(|| "unknown".to_string())
        };
        let scopes = header("x-scopes")
            .split(',')
            .map(str::trim)
            .filter(|scope| !scope.is_empty())
            .map(ToString::to_string)
            .collect();
        return Ok((
            SecurityContext {
                tenant_id: header("x-tenant-id"),
                purpose: header("x-purpose"),
                purpose_verified: false,
                correlation_id,
                user_id,
                scopes,
                service_identity,
                credential_type: 0,
                credential_id: String::new(),
                auth_method: "header".to_string(),
                expires_at_unix: 0,
                trace_id,
                project_id: project_id_header,
                consistency,
                max_replica_lag_ms,
                client_catalog_version: client_catalog_version.clone(),
                target_backend,
                target_instance,
                routing_policy,
                primary_read,
                eventual_consistency_allowed,
                read_fence_json,
                // Dev header path (no verified credential) — tenant default.
                rate_limit_per_minute: 0,
            },
            None,
        ));
    }

    // The VERIFIED peer certificate (never a header) is the authoritative
    // identity signal on this branch when present.
    let cert_identity = request
        .peer_certs()
        .as_deref()
        .and_then(|certs| certs.first())
        .and_then(|cert| service_identity_from_der(cert.as_ref()));
    cert_identity.as_ref().ok_or_else(|| {
        crate::runtime::executor_utils::unauthenticated_status(
            "credentials_required",
            "a bearer, scoped API key, or registered mTLS client certificate is required",
        )
    })?;

    // CRIT-1: the durable certificate-binding chain (resolved asynchronously
    // by the credential layer) is the ONLY certificate authority — never a
    // profile-derived lookup. Absent/failed resolution stays fail-closed.
    let grant = request
        .extensions()
        .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
        .and_then(|pre| pre.certificate_principal.clone())
        .ok_or_else(|| {
            crate::runtime::executor_utils::unauthenticated_status(
                "certificate_not_registered",
                "client certificate is not registered to an active service-account grant",
            )
        })?;
    let service_identity = grant.service_identity.clone();

    // A non-empty `x-user-id` may only echo the certificate-bound account; it
    // never replaces the durable binding's subject.
    let bound_user_id = grant.subject.clone();
    if !user_id.trim().is_empty() && user_id.trim() != bound_user_id {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "mtls_user_id_mismatch",
            "x-user-id disagrees with the certificate-verified identity",
        ));
    }
    let user_id = bound_user_id;

    // Tenant/project: the resolved grant is authoritative; headers may only
    // echo it.
    let header_tenant = header("x-tenant-id");
    if !header_tenant.trim().is_empty() && header_tenant.trim() != grant.tenant_id {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "mtls_tenant_mismatch",
            "x-tenant-id disagrees with the certificate-bound tenant",
        ));
    }
    if !project_id_header.trim().is_empty() && project_id_header.trim() != grant.project_id {
        return Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "authenticate",
            "mtls_project_mismatch",
            "x-udb-project-id disagrees with the certificate-bound project",
        ));
    }
    let verified_principal = retain_principal.then(|| grant.clone());
    let tenant_id = grant.tenant_id;
    let project_id = grant.project_id;
    let scopes = grant.scopes;

    Ok((
        SecurityContext {
            tenant_id,
            purpose: header("x-purpose"),
            purpose_verified: false,
            correlation_id,
            user_id,
            scopes,
            service_identity,
            credential_type: grant.credential_type,
            credential_id: grant.credential_id,
            auth_method: grant.auth_method,
            expires_at_unix: grant.expires_at_unix,
            trace_id,
            project_id,
            consistency,
            max_replica_lag_ms,
            client_catalog_version: client_catalog_version.clone(),
            target_backend,
            target_instance,
            routing_policy,
            primary_read,
            eventual_consistency_allowed,
            read_fence_json,
            // mTLS-grant principals carry no per-key budget — tenant default.
            rate_limit_per_minute: grant.rate_limit_per_minute,
        },
        verified_principal,
    ))
}

fn header_bool(name: &str, header: &impl Fn(&str) -> String) -> bool {
    matches!(
        header(name).to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Derive the service identity from a client certificate.
///
/// Modern service identity lives in the Subject Alternative Name, so we prefer
/// it over the legacy CN: a URI SAN first (e.g. a SPIFFE id
/// `spiffe://trust-domain/ns/sa`), then a DNS SAN, and only then fall back to
/// the subject Common Name. The resolved value flows into
/// `SecurityContext.service_identity` and therefore into the authz `Principal`.
pub fn service_identity_from_der(der: &[u8]) -> Option<String> {
    use x509_parser::extensions::GeneralName;
    let (_, cert) = parse_x509_certificate(der).ok()?;
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        let names = &san.value.general_names;
        if let Some(uri) = names.iter().find_map(|gn| match gn {
            GeneralName::URI(uri) if !uri.is_empty() => Some(uri.to_string()),
            _ => None,
        }) {
            return Some(uri);
        }
        if let Some(dns) = names.iter().find_map(|gn| match gn {
            GeneralName::DNSName(dns) if !dns.is_empty() => Some(dns.to_string()),
            _ => None,
        }) {
            return Some(dns);
        }
    }
    cert.subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok())
        .map(ToString::to_string)
}

/// Every relevant identity a client certificate carries, each under its REAL
/// selector kind (HIGH-2): a URI SAN must never match a DNS/CN binding and vice
/// versa. Parsed once per certificate.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CertificateSelectors {
    pub uri_sans: Vec<String>,
    pub dns_sans: Vec<String>,
    pub subject_cn: Option<String>,
}

/// Parse the DER once into the full typed selector set (all URI SANs, all DNS
/// SANs, the subject CN). An unparseable certificate yields the empty set —
/// callers fail closed on no selector match.
pub fn certificate_selectors_from_der(der: &[u8]) -> CertificateSelectors {
    use x509_parser::extensions::GeneralName;
    let Ok((_, cert)) = parse_x509_certificate(der) else {
        return CertificateSelectors::default();
    };
    let mut selectors = CertificateSelectors::default();
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        for name in &san.value.general_names {
            match name {
                GeneralName::URI(uri) if !uri.is_empty() => {
                    selectors.uri_sans.push(uri.to_string());
                }
                GeneralName::DNSName(dns) if !dns.is_empty() => {
                    selectors.dns_sans.push(dns.to_string());
                }
                _ => {}
            }
        }
    }
    selectors.subject_cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok())
        .map(ToString::to_string)
        .filter(|cn| !cn.trim().is_empty());
    selectors
}

/// Whether the caller's purpose is one of the privileged purposes (export,
/// verification, audit) AND was asserted by its verified credential. A purpose
/// the caller only states in the `x-purpose` header is recorded for policy and
/// audit, but it never unlocks PII or encrypted columns: anyone can send a
/// header.
pub fn privileged_purpose(context: &SecurityContext) -> bool {
    context.purpose_verified
        && matches!(
            context.purpose.as_str(),
            "export" | "verification" | "audit"
        )
}

/// Whether the caller may read PII and encrypted column values: scope
/// `udb:pii:read`, or a privileged purpose its credential asserts.
pub fn may_read_protected_columns(context: &SecurityContext) -> bool {
    context.has_scope("udb:pii:read") || privileged_purpose(context)
}

pub fn enforce_select_export_controls(
    manifest: &CatalogManifest,
    context: &SecurityContext,
    message_type: &str,
    selected_fields: &[String],
) -> Result<(), Status> {
    if may_read_protected_columns(context) {
        return Ok(());
    }
    let message_types = message_type
        .split([',', '+'])
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>();
    if message_types.len() > 1 {
        for (index, nested) in message_types.iter().enumerate() {
            let Ok(table) = resolve_table_for_message(manifest, nested) else {
                // Recurse so the unknown type is reported as on a single read.
                enforce_select_export_controls(manifest, context, nested, &[])?;
                continue;
            };
            let qualifiers = table_qualifiers(nested, table);
            // A joined field names its table as `<type>.<column>` (the short
            // or the full message name); an unqualified field belongs to the
            // first table, as the join planner reads it.
            let nested_fields = selected_fields
                .iter()
                .filter_map(|field| match strip_table_qualifier(field, &qualifiers) {
                    Some(column) => Some(column.to_string()),
                    None if index == 0 && !field.contains('.') => Some(field.clone()),
                    None => None,
                })
                .collect::<Vec<_>>();
            // A join's default projection leaves out every PII and encrypted
            // column (it cannot decrypt), so only named fields need the check.
            if nested_fields.is_empty() {
                continue;
            }
            enforce_select_export_controls(manifest, context, nested, &nested_fields)?;
        }
        return Ok(());
    }
    let table = resolve_table_for_message(manifest, message_type).map_err(|error| {
        crate::runtime::executor_utils::invalid_argument_fields(
            error.to_string(),
            [("message_type", "must identify exactly one catalog entity")],
        )
    })?;
    // An implicit read (no `fields`) never returns a PII or encrypted column:
    // the planner leaves them out of `SELECT *`. Only a read that NAMES one
    // needs the scope; refusing every bare read of a table that merely has a
    // PII column forced every service onto `udb:pii:read`.
    if selected_fields.is_empty() {
        // The planner's implicit column list drops `security.is_pii` and
        // `security.is_encrypted` columns; a column marked only by the legacy
        // `encrypted` flag would still be returned, so it keeps the check.
        let returned_protected = table
            .columns
            .iter()
            .filter(|column| !column.security.is_pii && !column.security.is_encrypted)
            .find(|column| is_aead_or_pii_column(column));
        return match returned_protected {
            Some(column) => Err(crate::runtime::error_reasons::annotate_with(
                export_control_policy_status(
                    "pii_export_scope_required",
                    "PII/encrypted fields require purpose export, verification, or audit, or scope udb:pii:read",
                ),
                crate::runtime::error_reasons::SCOPE_MISSING,
                Some(&column.column_name),
                None,
                &[("scope", "udb:pii:read")],
            )),
            None => Ok(()),
        };
    }
    let resolver = crate::planning::broker::column_resolver(table);
    let selected = selected_fields
        .iter()
        .map(|field| crate::planning::broker::resolve_column(&resolver, field))
        .collect::<Vec<_>>();
    let blocked = table
        .columns
        .iter()
        .filter(|column| selected.iter().any(|field| field == &column.column_name))
        .find(|column| is_aead_or_pii_column(column));
    match blocked {
        Some(column) => Err(crate::runtime::error_reasons::annotate_with(
            export_control_policy_status(
                "pii_export_scope_required",
                "PII/encrypted fields require purpose export, verification, or audit, or scope udb:pii:read",
            ),
            crate::runtime::error_reasons::SCOPE_MISSING,
            Some(&column.column_name),
            None,
            &[("scope", "udb:pii:read")],
        )),
        None => Ok(()),
    }
}

/// Filtering or sorting on a PII or encrypted column reads it: a caller who
/// may not see the value could still test guesses (`national_id = X` matches
/// a row or not). So a filter or sort naming such a column needs the same
/// `udb:pii:read` scope (or purpose export, verification or audit asserted by
/// the verified credential) as selecting it. Blind-index equality lookups on
/// an encrypted column are included: they answer the same question. So are
/// `mask_in_logs` columns, which a read returns masked.
pub fn enforce_filter_export_controls(
    manifest: &CatalogManifest,
    context: &SecurityContext,
    message_type: &str,
    filter: Option<&prost_types::Struct>,
    sort_fields: &[String],
) -> Result<(), Status> {
    if may_read_protected_columns(context) {
        return Ok(());
    }
    let mut keys: Vec<String> = sort_fields.to_vec();
    fn collect(value: &prost_types::Value, keys: &mut Vec<String>) {
        use prost_types::value::Kind;
        match &value.kind {
            Some(Kind::StructValue(nested)) => collect_struct(nested, keys),
            Some(Kind::ListValue(list)) => {
                for item in &list.values {
                    collect(item, keys);
                }
            }
            _ => {}
        }
    }
    fn collect_struct(filter: &prost_types::Struct, keys: &mut Vec<String>) {
        for (key, value) in &filter.fields {
            keys.push(key.clone());
            collect(value, keys);
        }
    }
    if let Some(filter) = filter {
        collect_struct(filter, &mut keys);
    }
    match first_protected_column_named(manifest, message_type, &keys) {
        Some(column) => Err(crate::runtime::error_reasons::annotate_with(
            export_control_policy_status(
                "pii_filter_scope_required",
                "filtering or sorting on a PII/encrypted field requires purpose export, \
                 verification, or audit, or scope udb:pii:read",
            ),
            crate::runtime::error_reasons::SCOPE_MISSING,
            Some(&column),
            None,
            &[("scope", "udb:pii:read")],
        )),
        None => Ok(()),
    }
}

/// A write that asserts an `expected` field map (compare-and-swap) reads those
/// columns: a refused write tells the caller its guess differs from the stored
/// value, a matched one that it equals it. Naming a PII or encrypted column
/// there needs the same scope as filtering on it. The write's row filter goes
/// through [`enforce_filter_export_controls`].
pub fn enforce_expected_export_controls(
    manifest: &CatalogManifest,
    context: &SecurityContext,
    message_type: &str,
    expected: Option<&prost_types::Struct>,
) -> Result<(), Status> {
    if may_read_protected_columns(context) {
        return Ok(());
    }
    let Some(expected) = expected else {
        return Ok(());
    };
    let keys: Vec<String> = expected.fields.keys().cloned().collect();
    match first_protected_column_named(manifest, message_type, &keys) {
        Some(column) => Err(crate::runtime::error_reasons::annotate_with(
            export_control_policy_status(
                "pii_cas_scope_required",
                "an expected (compare-and-swap) value on a PII/encrypted field requires \
                 purpose export, verification, or audit, or scope udb:pii:read",
            ),
            crate::runtime::error_reasons::SCOPE_MISSING,
            Some(&column),
            None,
            &[("scope", "udb:pii:read")],
        )),
        None => Ok(()),
    }
}

/// A write with `skip_unchanged` answers whether the row already holds the values
/// sent, so it reads every column it names: the same rule as `expected`.
pub fn enforce_skip_unchanged_export_controls(
    manifest: &CatalogManifest,
    context: &SecurityContext,
    message_type: &str,
    written: &serde_json::Value,
) -> Result<(), Status> {
    if may_read_protected_columns(context) {
        return Ok(());
    }
    let keys: Vec<String> = written
        .as_object()
        .map(|fields| fields.keys().cloned().collect())
        .unwrap_or_default();
    match first_protected_column_named(manifest, message_type, &keys) {
        Some(column) => Err(crate::runtime::error_reasons::annotate_with(
            export_control_policy_status(
                "pii_cas_scope_required",
                "skip_unchanged on a PII/encrypted field tells whether the stored value is the \
                 same, so it requires purpose export, verification, or audit, or scope \
                 udb:pii:read; write without it otherwise",
            ),
            crate::runtime::error_reasons::SCOPE_MISSING,
            Some(&column),
            None,
            &[("scope", "udb:pii:read")],
        )),
        None => Ok(()),
    }
}

/// Filter or sort on a write: the row filter and the `expected` map of an
/// Update, Delete, BulkCas item or transactional mutation. Both read the
/// columns they name, so both follow the read rule.
pub fn enforce_write_predicate_export_controls(
    manifest: &CatalogManifest,
    context: &SecurityContext,
    message_type: &str,
    filter: Option<&prost_types::Struct>,
    expected: Option<&prost_types::Struct>,
) -> Result<(), Status> {
    enforce_filter_export_controls(manifest, context, message_type, filter, &[])?;
    enforce_expected_export_controls(manifest, context, message_type, expected)
}

/// The spellings a key may use to qualify a column with its table: the message
/// type as the caller wrote it, the short message name, and the
/// package-qualified name. A joined read written `pkg.v1.A,pkg.v1.B` filters on
/// `A.email`, so the short name must match as well as the full one.
fn table_qualifiers(part: &str, table: &crate::generation::ManifestTable) -> Vec<String> {
    let mut names = vec![part.to_string(), table.message_name.clone()];
    for written in [part, table.message_name.as_str()] {
        if let Some((_, short)) = written.rsplit_once('.') {
            names.push(short.to_string());
        }
    }
    names.push(table.message_fqn());
    names.retain(|name| !name.trim().is_empty());
    names.sort();
    names.dedup();
    names
}

/// The rest of `key` after a `<qualifier>.` prefix naming this table, if any.
/// The longest matching qualifier wins, so `pkg.v1.A.email` strips the whole
/// package-qualified name rather than stopping at `pkg`.
fn strip_table_qualifier<'k>(key: &'k str, qualifiers: &[String]) -> Option<&'k str> {
    qualifiers
        .iter()
        .filter_map(|qualifier| {
            let head = key.get(..qualifier.len())?;
            let rest = key.get(qualifier.len()..)?.strip_prefix('.')?;
            head.eq_ignore_ascii_case(qualifier).then_some(rest)
        })
        .min_by_key(|rest| rest.len())
}

/// The first PII, encrypted or masked column that `keys` (filter keys, sort
/// fields, `expected` keys) name in `message_type`, which may be a joined
/// `A,B` read. A dotted remainder is a path into a JSON column, whose first
/// segment names the column.
fn first_protected_column_named(
    manifest: &CatalogManifest,
    message_type: &str,
    keys: &[String],
) -> Option<String> {
    if keys.is_empty() {
        return None;
    }
    let message_types = message_type
        .split([',', '+'])
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>();
    let joined = message_types.len() > 1;
    for part in message_types {
        let Ok(table) = resolve_table_for_message(manifest, part) else {
            // The read or write path reports an unknown message type itself.
            continue;
        };
        let qualifiers = table_qualifiers(part, table);
        let resolver = crate::planning::broker::column_resolver(table);
        let mut named: Vec<String> = Vec::new();
        for key in keys {
            let column_part = match strip_table_qualifier(key, &qualifiers) {
                Some(rest) => rest,
                // A joined read names other tables' columns as `<type>.<column>`.
                None if joined && key.contains('.') => continue,
                None => key.as_str(),
            };
            named.push(crate::planning::broker::resolve_column(
                &resolver,
                column_part,
            ));
            if let Some((head, _)) = column_part.split_once('.') {
                named.push(crate::planning::broker::resolve_column(&resolver, head));
            }
        }
        if let Some(column) = table
            .columns
            .iter()
            .filter(|column| named.iter().any(|name| name == &column.column_name))
            .find(|column| is_filter_protected_column(column))
        {
            return Some(column.column_name.clone());
        }
    }
    None
}

fn export_control_policy_status(
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        "select_export_controls",
        policy_decision_id,
        message,
    )
}

fn is_aead_or_pii_column(column: &ManifestColumn) -> bool {
    column.encrypted || column.security.is_encrypted || column.security.is_pii
}

/// A column a caller without `udb:pii:read` may not filter, sort or
/// compare-and-swap on. Wider than [`is_aead_or_pii_column`]: a `mask_in_logs`
/// column may be selected, because the read hands it back masked, but a filter
/// on it would answer the question the mask hides.
fn is_filter_protected_column(column: &ManifestColumn) -> bool {
    is_aead_or_pii_column(column) || column.security.mask_in_logs
}

fn non_empty(value: String) -> Option<String> {
    if value.trim().is_empty() {
        None
    } else {
        Some(value)
    }
}

/// Read an env var, returning `None` when unset or blank.
fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().and_then(non_empty)
}

/// Default for [`SecurityConfig::delegated_token_max_ttl_secs`]: 24 hours.
pub const DEFAULT_DELEGATED_TOKEN_MAX_TTL_SECS: u64 = 24 * 60 * 60;

/// Parse a lifetime setting: plain seconds (`3600`) or a positive number with
/// an `s`, `m`, `h` or `d` suffix (`90m`, `24h`, `2d`). `None` for anything
/// else, including zero.
pub fn parse_ttl_setting(raw: &str) -> Option<u64> {
    let raw = raw.trim().to_ascii_lowercase();
    let (digits, unit) = match raw.char_indices().last()? {
        (index, 's') => (&raw[..index], 1),
        (index, 'm') => (&raw[..index], 60),
        (index, 'h') => (&raw[..index], 60 * 60),
        (index, 'd') => (&raw[..index], 24 * 60 * 60),
        _ => (raw.as_str(), 1),
    };
    let value = digits.trim().parse::<u64>().ok()?;
    value.checked_mul(unit).filter(|secs| *secs > 0)
}

/// `UDB_DELEGATED_TOKEN_MAX_TTL`, parsed. An unset variable is `None`; a set
/// but unparseable one is reported and ignored, so the default stays in force.
fn delegated_token_max_ttl_from_env() -> Option<u64> {
    let raw = non_empty_env("UDB_DELEGATED_TOKEN_MAX_TTL")?;
    let parsed = parse_ttl_setting(&raw);
    if parsed.is_none() {
        tracing::warn!(
            value = %raw,
            "UDB_DELEGATED_TOKEN_MAX_TTL is not a positive duration (seconds, or a number with \
             s/m/h/d); the default of 24h applies"
        );
    }
    parsed
}

/// Read a comma-separated env var into a trimmed, non-empty `Vec<String>`.
fn csv_env(key: &str) -> Vec<String> {
    std::env::var(key)
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Map JWT algorithm names (`"RS256"`, `"EdDSA"`, …) to `Algorithm`. Unknown
/// names are skipped. Symmetric algorithms (HS*) are intentionally not mapped —
/// UDB's JWT path is public-key only.
fn parse_jwt_algorithms(spec: &[String]) -> Vec<Algorithm> {
    spec.iter()
        .filter_map(|name| match name.trim().to_ascii_uppercase().as_str() {
            "RS256" => Some(Algorithm::RS256),
            "RS384" => Some(Algorithm::RS384),
            "RS512" => Some(Algorithm::RS512),
            "ES256" => Some(Algorithm::ES256),
            "ES384" => Some(Algorithm::ES384),
            "PS256" => Some(Algorithm::PS256),
            "PS384" => Some(Algorithm::PS384),
            "PS512" => Some(Algorithm::PS512),
            "EDDSA" => Some(Algorithm::EdDSA),
            _ => None,
        })
        .collect()
}

/// The default asymmetric algorithm set when `UDB_JWT_ALLOWED_ALGS` is unset.
fn default_jwt_algorithms() -> Vec<Algorithm> {
    vec![
        Algorithm::RS256,
        Algorithm::RS384,
        Algorithm::RS512,
        Algorithm::ES256,
        Algorithm::ES384,
        Algorithm::EdDSA,
    ]
}

/// Key-family discriminant for a JWT algorithm. `jsonwebtoken::Algorithm::family`
/// is crate-private, so we mirror its grouping here: a decoding key and the
/// algorithms it is validated against must belong to the same family. Distinct
/// values per family are all that callers compare.
fn jwt_algorithm_family(alg: Algorithm) -> u8 {
    match alg {
        Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512 => 0,
        Algorithm::RS256
        | Algorithm::RS384
        | Algorithm::RS512
        | Algorithm::PS256
        | Algorithm::PS384
        | Algorithm::PS512 => 1,
        Algorithm::ES256 | Algorithm::ES384 => 2,
        Algorithm::EdDSA => 3,
    }
}

/// Build the `jsonwebtoken::Validation` from the security config. Pure (no env,
/// no key material) so it can be unit-tested directly.
///
/// Hardening over the previous inline logic:
/// - `exp` AND `nbf` are validated (was `exp` only).
/// - `leeway` is operator-tunable clock-skew tolerance (was the crate default).
/// - issuer is validated when `UDB_JWT_ISSUER` is set.
/// - audience is validated when `UDB_JWT_AUDIENCE` is set, and audience
///   validation is explicitly **disabled** otherwise (the crate default leaves
///   it on, which can reject tokens that merely carry an `aud` claim).
pub(crate) fn build_jwt_validation(config: &SecurityConfig) -> Validation {
    let mut validation = Validation::new(Algorithm::RS256);
    validation.algorithms = if config.jwt_allowed_algs.is_empty() {
        default_jwt_algorithms()
    } else {
        let parsed = parse_jwt_algorithms(&config.jwt_allowed_algs);
        if parsed.is_empty() {
            default_jwt_algorithms()
        } else {
            parsed
        }
    };
    validation.validate_exp = true;
    validation.validate_nbf = true;
    validation.leeway = config.jwt_clock_skew_secs;
    if let Some(iss) = config.jwt_issuer.as_deref().filter(|s| !s.is_empty()) {
        validation.set_issuer(&[iss]);
    }
    match config.jwt_audience.as_deref().filter(|s| !s.is_empty()) {
        Some(aud) => validation.set_audience(&[aud]),
        None => validation.validate_aud = false,
    }
    validation
}

// ── Phase 9: Audit Logging ────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub audit_id: String,
    pub actor: String,
    pub operation: String,
    pub target: String,
    pub request_json: serde_json::Value,
    pub result: String,
    pub tenant_id: String,
    pub project_id: String,
    pub correlation_id: String,
    pub service_identity: String,
    #[serde(default)]
    pub credential_type: i32,
    #[serde(default)]
    pub credential_id: String,
    #[serde(default)]
    pub auth_method: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub duration_ms: u64,
    pub error_message: Option<String>,
}

impl AuditLogEntry {
    pub fn new(
        context: &SecurityContext,
        operation: &str,
        target: &str,
        request_json: serde_json::Value,
    ) -> Self {
        Self {
            audit_id: uuid::Uuid::new_v4().to_string(),
            actor: context.user_id.clone(),
            operation: operation.to_string(),
            target: target.to_string(),
            request_json,
            result: "ok".to_string(),
            tenant_id: context.tenant_id.clone(),
            project_id: context.project_id.clone(),
            correlation_id: context.correlation_id.clone(),
            service_identity: context.service_identity.clone(),
            credential_type: context.credential_type,
            credential_id: context.credential_id.clone(),
            auth_method: context.auth_method.clone(),
            timestamp: chrono::Utc::now(),
            duration_ms: 0,
            error_message: None,
        }
    }

    pub fn with_error(mut self, error: &str) -> Self {
        self.result = "error".to_string();
        self.error_message = Some(error.to_string());
        self
    }

    pub fn with_duration(mut self, duration_ms: u64) -> Self {
        self.duration_ms = duration_ms;
        self
    }

    /// Mask PII fields in the audit log entry
    pub fn mask_pii(mut self) -> Self {
        if let Some(obj) = self.request_json.as_object_mut() {
            for (key, value) in obj.iter_mut() {
                if is_pii_field_name(key) {
                    *value = serde_json::Value::String("***MASKED***".to_string());
                }
            }
        }
        self
    }
}

/// Send audit log entry to configured audit sink
pub async fn send_audit_log(config: &SecurityConfig, entry: AuditLogEntry) -> Result<(), String> {
    if config.audit_sink_url.is_empty() {
        // No audit sink configured, log locally
        tracing::info!(
            audit_id = %entry.audit_id,
            actor = %entry.actor,
            operation = %entry.operation,
            target = %entry.target,
            result = %entry.result,
            tenant_id = %entry.tenant_id,
            correlation_id = %entry.correlation_id,
            service_identity = %entry.service_identity,
            credential_type = entry.credential_type,
            credential_id = %entry.credential_id,
            auth_method = %entry.auth_method,
            "audit_log"
        );
        return Ok(());
    }

    // U34: HTTP audit sink requires the `http-client` feature. Without it
    // the broker falls back to local logging (same as the empty-URL branch)
    // so the slim postgres-only build can still be deployed without `reqwest`.
    #[cfg(feature = "http-client")]
    {
        // Audit entries name actors, tenants and operations, so the sink gets
        // the same transport rule as any client that sends a secret: plaintext
        // http:// to a non-loopback host is refused when
        // UDB_OUTBOUND_TLS_REQUIRED is on.
        crate::runtime::transport_policy::check_secret_url(
            &config.audit_sink_url,
            "UDB_AUDIT_SINK_URL",
        )?;
        if !outbound_delivery_enabled() {
            return Err(OUTBOUND_DELIVERY_OFF.to_string());
        }
        let client = audit_sink_client(&config.audit_sink_url)?;
        let masked_entry = if config.pii_safe_logging {
            entry.mask_pii()
        } else {
            entry
        };

        let response = client
            .post(&config.audit_sink_url)
            .json(&masked_entry)
            .send()
            .await
            .map_err(|e| format!("failed to send audit log: {}", e))?;
        // Redirects are not followed, so a 3xx is a delivery failure, as is
        // any other non-success status: the sink did not accept the entry.
        if !response.status().is_success() {
            return Err(format!(
                "audit sink refused the audit log entry: HTTP {}",
                response.status()
            ));
        }

        return Ok(());
    }
    #[cfg(not(feature = "http-client"))]
    {
        let _ = entry; // suppress unused warning
        tracing::warn!(
            audit_sink_url = %config.audit_sink_url,
            "audit_sink_url configured but `http-client` feature is disabled; \
             falling back to local audit_log only. Enable the `http-client` \
             feature (or any HTTP-using backend) to deliver to the sink."
        );
        Ok(())
    }
}

/// The audit sink's HTTP client, built once per sink URL and reused (a new
/// client per entry reloaded the TLS roots and opened a fresh connection every
/// time). Bounded request and connect timeouts so a hung sink cannot hold a
/// request; no redirects, so a sink cannot bounce entries to another host or
/// down to http://; https-only when the URL is https, or when the outbound TLS
/// rule applies to a non-loopback host.
#[cfg(feature = "http-client")]
fn audit_sink_client(url: &str) -> Result<reqwest::Client, String> {
    static CLIENT: OnceLock<std::sync::Mutex<Option<(String, reqwest::Client)>>> = OnceLock::new();
    let cell = CLIENT.get_or_init(|| std::sync::Mutex::new(None));
    let mut guard = cell.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((cached_url, client)) = guard.as_ref()
        && cached_url == url
    {
        return Ok(client.clone());
    }
    let client = outbound_secret_http_client(url)?;
    *guard = Some((url.to_string(), client.clone()));
    Ok(client)
}

/// An HTTP client for an endpoint that receives secrets or sensitive records:
/// a connect timeout (at most 5 s) and the given whole-request timeout, no
/// redirects, and https-only per
/// [`crate::runtime::transport_policy::https_only_for`]. Callers must also run
/// [`crate::runtime::transport_policy::check_secret_url`] so a plaintext
/// non-loopback URL is refused with a named setting rather than a bare
/// transport error.
#[cfg(feature = "http-client")]
pub(crate) fn outbound_secret_http_client_with_timeout(
    url: &str,
    timeout: std::time::Duration,
) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout.min(std::time::Duration::from_secs(5)))
        .redirect(reqwest::redirect::Policy::none())
        .https_only(crate::runtime::transport_policy::https_only_for(url, true))
        .build()
        .map_err(|err| format!("outbound HTTP client could not be built: {err}"))
}

/// [`outbound_secret_http_client_with_timeout`] with the audit sink's 5 s
/// request timeout.
#[cfg(feature = "http-client")]
fn outbound_secret_http_client(url: &str) -> Result<reqwest::Client, String> {
    outbound_secret_http_client_with_timeout(url, std::time::Duration::from_secs(5))
}

/// The refusal every send point returns while [`outbound_delivery_enabled`] is off.
pub(crate) const OUTBOUND_DELIVERY_OFF: &str =
    "outbound delivery is off on this broker (UDB_OUTBOUND_DELIVERY)";

/// Whether this broker may send anything to the outside: messages, codes, webhooks, events
/// to Kafka, audit and evidence exports, notices. `UDB_OUTBOUND_DELIVERY=false` is for a
/// broker on a copy of a real database: it serves and records as usual, what waits to be
/// sent keeps waiting, and a call that has to send is refused. Only a clear yes, or no
/// setting at all, sends: a misspelled value must not reach real people.
pub(crate) fn outbound_delivery_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        outbound_delivery_setting(std::env::var("UDB_OUTBOUND_DELIVERY").ok().as_deref())
    })
}

fn outbound_delivery_setting(value: Option<&str>) -> bool {
    let value = value.unwrap_or_default().trim().to_ascii_lowercase();
    matches!(value.as_str(), "" | "1" | "true" | "yes" | "on")
}

#[cfg(test)]
mod outbound_delivery_tests {
    use super::outbound_delivery_setting;

    #[test]
    fn only_a_clear_yes_or_no_setting_sends() {
        for value in [None, Some(""), Some("true"), Some(" ON "), Some("1")] {
            assert!(outbound_delivery_setting(value), "{value:?}");
        }
        for value in ["false", "0", "off", "no", "flase", "disabled"] {
            assert!(!outbound_delivery_setting(Some(value)), "{value}");
        }
    }
}

fn is_pii_field_name(field: &str) -> bool {
    let lower = field.to_lowercase();
    lower.contains("email")
        || lower.contains("phone")
        || lower.contains("ssn")
        || lower.contains("passport")
        || lower.contains("address")
        || lower.contains("name")
        || lower.contains("dob")
        || lower.contains("birth")
        || lower.contains("account")
        || lower.contains("nid")
        || lower.contains("tin")
        || lower.contains("mobile")
        || lower.contains("national_id")
        // Credential/secret-bearing field names must never be logged in clear.
        || lower.contains("password")
        || lower.contains("passwd")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("authorization")
        || lower.contains("key_hash")
        || lower.contains("private_key")
        || lower.contains("session_id")
        || lower.contains("plain_key")
}

// ── Phase 9: PII-Safe Logging ─────────────────────────────────────────────────

/// Mask PII fields in a JSON value for safe logging
pub fn mask_pii_in_json(mut value: serde_json::Value) -> serde_json::Value {
    if let Some(obj) = value.as_object_mut() {
        for (key, val) in obj.iter_mut() {
            if is_pii_field_name(key) {
                *val = serde_json::Value::String("***MASKED***".to_string());
            } else if val.is_object() || val.is_array() {
                *val = mask_pii_in_json(val.clone());
            }
        }
    } else if let Some(arr) = value.as_array_mut() {
        for item in arr.iter_mut() {
            *item = mask_pii_in_json(item.clone());
        }
    }
    value
}

/// Check if a request should be allowed based on IP allowlist
pub fn check_ip_allowlist(peer_addr: Option<&str>, allowlist: &[String]) -> Result<(), Status> {
    if allowlist.is_empty() {
        return Ok(());
    }

    let Some(addr) = peer_addr else {
        return Err(ip_allowlist_policy_status(
            "peer_address_missing",
            "peer address not available",
        ));
    };

    let ip = peer_ip_from_addr(addr).ok_or_else(|| {
        ip_allowlist_policy_status(
            "peer_address_invalid",
            format!("peer address '{addr}' is not a valid IP address"),
        )
    })?;

    for allowed in allowlist {
        if ip_matches_allow_entry(ip, allowed) {
            return Ok(());
        }
    }

    Err(ip_allowlist_policy_status(
        "ip_not_in_allowlist",
        format!("IP {} not in allowlist", ip),
    ))
}

fn ip_allowlist_policy_status(
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        "ip_allowlist",
        policy_decision_id,
        message,
    )
}

fn peer_ip_from_addr(addr: &str) -> Option<IpAddr> {
    addr.parse::<SocketAddr>()
        .map(|addr| addr.ip())
        .or_else(|_| addr.parse::<IpAddr>())
        .ok()
}

/// Match an IP against one allowlist entry.
///
/// Supports `*`, exact IPv4/IPv6 addresses, and IPv4/IPv6 CIDR blocks.
pub fn ip_matches_allow_entry(ip: IpAddr, entry: &str) -> bool {
    let entry = entry.trim();
    if entry == "*" {
        return true;
    }
    if let Ok(exact) = entry.parse::<IpAddr>() {
        return ip == exact;
    }
    parse_cidr(entry)
        .map(|(net, prefix_len)| ip_in_cidr(ip, net, prefix_len))
        .unwrap_or(false)
}

/// Parse a CIDR string like `10.0.0.0/8` or `2001:db8::/32`.
pub fn parse_cidr(cidr: &str) -> Option<(IpAddr, u8)> {
    let (addr_str, prefix_str) = cidr.trim().split_once('/')?;
    let addr: IpAddr = addr_str.parse().ok()?;
    let prefix: u8 = prefix_str.parse().ok()?;
    let max = match addr {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    if prefix > max {
        return None;
    }
    Some((addr, prefix))
}

/// Returns true if `ip` falls within the network defined by `net/prefix_len`.
pub fn ip_in_cidr(ip: IpAddr, net: IpAddr, prefix_len: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(ip), IpAddr::V4(net)) => {
            let ip_u32 = u32::from(ip);
            let net_u32 = u32::from(net);
            let mask = if prefix_len == 0 {
                0u32
            } else {
                !0u32 << (32 - prefix_len)
            };
            (ip_u32 & mask) == (net_u32 & mask)
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) => {
            let ip_u128 = u128::from(ip);
            let net_u128 = u128::from(net);
            let mask = if prefix_len == 0 {
                0u128
            } else {
                !0u128 << (128 - prefix_len)
            };
            (ip_u128 & mask) == (net_u128 & mask)
        }
        _ => false,
    }
}

#[cfg(feature = "http-client")]
use reqwest;
use uuid;

// ── RFC 2104 HMAC ─────────────────────────────────────────────────────────────

/// Generic RFC 2104 HMAC over a `sha1`/`sha2` `Digest` whose block size is 64
/// bytes (true for both SHA-1 and SHA-256). Returns the raw MAC bytes.
///
/// This is the single source of truth for the keyed-HMAC construction used by
/// session/API-key hashing, policy-bundle signing, plan-approval signatures, and
/// RFC 6238 TOTP — all of which previously hand-rolled the identical loop. The
/// output is byte-for-byte identical to those implementations (block size 64,
/// ipad `0x36`, opad `0x5c`, key shortened via the same digest when longer than
/// the block, zero-padded otherwise).
fn hmac<H>(key: &[u8], msg: &[u8]) -> sha2::digest::Output<H>
where
    H: sha2::digest::Digest,
{
    const BLOCK: usize = 64;
    let mut k = if key.len() > BLOCK {
        H::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    k.resize(BLOCK, 0);
    let mut ipad = vec![0x36u8; BLOCK];
    let mut opad = vec![0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = H::new();
    inner.update(&ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();
    let mut outer = H::new();
    outer.update(&opad);
    outer.update(inner_hash);
    outer.finalize()
}

/// HMAC-SHA256 over `msg` keyed by `key`, returning the raw 32-byte digest.
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    hmac::<sha2::Sha256>(key, msg).into()
}

/// HMAC-SHA1 over `msg` keyed by `key`, returning the raw 20-byte digest.
/// SHA-1 here is only the RFC 6238 TOTP HMAC (authenticator-app interop), not a
/// security primitive for new constructions.
pub fn hmac_sha1(key: &[u8], msg: &[u8]) -> [u8; 20] {
    hmac::<sha1::Sha1>(key, msg).into()
}

/// Mint a coturn long-term-secret REST credential (RFC 5766-bis / coturn
/// `use-auth-secret`): `username = "<expiry-unix>:<principal>"`,
/// `credential = base64(HMAC-SHA1(secret, username))`. Shared by the native
/// WebRTC `TurnService` and the ws:// signalling bridge so one TURN secret and
/// one formula drive both.
pub fn turn_rest_credential(secret: &[u8], principal: &str, expiry_unix: i64) -> (String, String) {
    use base64::Engine as _;
    let username = format!("{expiry_unix}:{principal}");
    let mac = hmac_sha1(secret, username.as_bytes());
    let credential = base64::engine::general_purpose::STANDARD.encode(mac);
    (username, credential)
}

/// Resolve the shared coturn secret used to mint TURN REST credentials from its
/// OWN dedicated `UDB_TURN_SECRET` — never the data-at-rest master key
/// (`UDB_ENCRYPTION_KEY`): the TURN secret is shared with the coturn server, so
/// reusing the master key would hand it to a third component. **Fails closed in
/// any fail-closed posture** ([`fail_closed_mode`]: `UDB_ENV=production`, the
/// hardened TLS + service-identity posture, `UDB_FAIL_CLOSED` or
/// `UDB_ENTERPRISE_AUDIT`): a missing secret returns `None`, so callers
/// advertise STUN only / reject credential minting rather than minting against
/// a well-known dev secret. Otherwise a fixed dev secret is used (with a
/// warning) so local flows work without configuration.
/// Shared by the native WebRTC `TurnService` and the ws:// signalling bridge.
pub fn resolve_turn_secret() -> Option<Vec<u8>> {
    resolve_turn_secret_with(
        std::env::var("UDB_TURN_SECRET").ok().as_deref(),
        fail_closed_mode(),
    )
}

/// The pure TURN-secret decision behind [`resolve_turn_secret`]: an explicit
/// non-blank `turn_secret` wins; otherwise a fail-closed posture yields `None`
/// and a dev posture the dev fallback. There is deliberately no master-key
/// fallback. Unit-tested without touching the process environment.
pub(crate) fn resolve_turn_secret_with(
    turn_secret: Option<&str>,
    fail_closed: bool,
) -> Option<Vec<u8>> {
    if let Some(secret) = turn_secret.filter(|s| !s.trim().is_empty()) {
        return Some(secret.trim().as_bytes().to_vec());
    }
    if fail_closed {
        tracing::warn!(
            "no TURN secret configured (set UDB_TURN_SECRET); TURN credential minting \
             is disabled in a fail-closed posture"
        );
        None
    } else {
        tracing::warn!(
            "no TURN secret configured; using a dev fallback secret (set \
             UDB_TURN_SECRET; fail-closed and production postures refuse the fallback)"
        );
        Some(b"udb-dev-turn-secret".to_vec())
    }
}

#[cfg(test)]
mod turn_secret_tests {
    use super::resolve_turn_secret_with;

    #[test]
    fn production_requires_an_explicit_turn_secret() {
        assert_eq!(resolve_turn_secret_with(None, true), None);
        assert_eq!(resolve_turn_secret_with(Some("   "), true), None);
        assert_eq!(
            resolve_turn_secret_with(Some("coturn-shared"), true),
            Some(b"coturn-shared".to_vec())
        );
    }

    #[test]
    fn non_production_uses_the_explicit_secret_or_the_dev_fallback() {
        assert_eq!(
            resolve_turn_secret_with(Some("coturn-shared"), false),
            Some(b"coturn-shared".to_vec())
        );
        assert_eq!(
            resolve_turn_secret_with(None, false),
            Some(b"udb-dev-turn-secret".to_vec())
        );
    }
}

// ── Policy linting ────────────────────────────────────────────────────────────

/// A single finding from `lint_policies`.
#[derive(Debug, Clone, Serialize)]
pub struct PolicyLintFinding {
    /// Severity: "warning" or "error"
    pub severity: String,
    /// Category: "deny_by_default", "shadowed_policy", "broad_wildcard", etc.
    pub category: String,
    /// Human-readable description.
    pub message: String,
    /// Zero-based index of the policy that triggered this finding (None = global).
    pub policy_index: Option<usize>,
}

/// Lint a set of authorization policies and return a list of findings.
///
/// Checks performed:
/// - `deny_by_default`: warn if no Allow policy covers `*`/`*` (broad default allow missing).
/// - `shadowed_policy`: warn when an earlier Allow policy makes a later Allow policy
///   for the same (subject, tenant, purpose, resource, action) unreachable.
/// - `broad_wildcard`: warn when a Deny policy uses `*` for tenant or purpose,
///   which could silently block unintended callers.
/// Report entities that no policy can possibly reach.
///
/// Policies are authored per entity, so a newly added entity starts with **no
/// rules at all** and the first access is a runtime permission denial. The
/// natural order of work is proto -> code -> deploy -> policy, and the middle
/// two steps give no signal that the last one is missing — the same class of
/// omission as an index nothing references, and just as cheap to detect.
///
/// An entity is covered when an enabled ALLOW rule names its message type or
/// its table, exactly or by a pattern (`acme.v1.*`, `*`), as the broker
/// matches it.
pub fn lint_policy_entity_coverage(
    policies: &[AuthzPolicy],
    entities: &[(String, String)],
) -> Vec<PolicyLintFinding> {
    // `lint_policies` already reports the empty/deny-by-default case; adding
    // one finding per entity on top would bury it.
    if !policies.iter().any(|policy| policy.enabled) {
        return Vec::new();
    }
    entities
        .iter()
        .filter(|(message_type, schema_table)| {
            let selectors = entity_selectors(message_type, schema_table);
            !policies
                .iter()
                .any(|policy| crate::runtime::authz::allow_names(policy, &selectors, &[]))
        })
        .map(|(message_type, schema_table)| {
            coverage_finding(
                "entity_without_policy",
                format!(
                    "no enabled policy names {message_type} ({schema_table}); every access to it will be denied until a rule covers it"
                ),
            )
        })
        .collect()
}

/// Report entities that none of the services' roles can reach. The rules may
/// still let people in, so [`lint_policy_entity_coverage`] stays silent, and
/// the first call by a service is denied.
pub fn lint_policy_service_role_coverage(
    policies: &[AuthzPolicy],
    entities: &[(String, String)],
    service_roles: &[String],
) -> Vec<PolicyLintFinding> {
    let roles: Vec<&str> = service_roles
        .iter()
        .map(|role| role.trim())
        .filter(|role| !role.is_empty())
        .collect();
    if roles.is_empty() || !policies.iter().any(|policy| policy.enabled) {
        return Vec::new();
    }
    entities
        .iter()
        .filter(|(message_type, schema_table)| {
            let selectors = entity_selectors(message_type, schema_table);
            let named = policies
                .iter()
                .any(|policy| crate::runtime::authz::allow_names(policy, &selectors, &[]));
            let by_service = policies.iter().any(|policy| {
                let role = policy.role.trim();
                (role.is_empty() || role == "*" || roles.contains(&role))
                    && crate::runtime::authz::allow_names(policy, &selectors, &[])
            });
            // An entity nobody reaches is already reported by the other lint.
            named && !by_service
        })
        .map(|(message_type, schema_table)| {
            coverage_finding(
                "entity_without_service_policy",
                format!(
                    "no policy lets a service role ({}) use {message_type} ({schema_table}); only other roles are named, so a call by a service is denied",
                    roles.join(", ")
                ),
            )
        })
        .collect()
}

/// Report event topics that no rule lets anyone publish to or subscribe to.
/// `events` are topics the application enqueues (EnqueueOutboxEvent and
/// PublishCDC are both needed); `cdc` are topics the broker writes for a table
/// (only PublishCDC, to subscribe).
pub fn lint_policy_topic_coverage(
    policies: &[AuthzPolicy],
    events: &[String],
    cdc: &[String],
) -> Vec<PolicyLintFinding> {
    if !policies.iter().any(|policy| policy.enabled) {
        return Vec::new();
    }
    let needs = events
        .iter()
        .flat_map(|topic| {
            [
                (topic, "EnqueueOutboxEvent", "publish to"),
                (topic, "PublishCDC", "subscribe to"),
            ]
        })
        .chain(
            cdc.iter()
                .map(|topic| (topic, "PublishCDC", "subscribe to")),
        );
    let mut seen = std::collections::BTreeSet::new();
    needs
        .filter(|(topic, action, _)| !topic.trim().is_empty() && seen.insert((*topic, *action)))
        .filter(|(topic, action, _)| {
            !policies.iter().any(|policy| {
                crate::runtime::authz::allow_names(policy, &[topic.as_str()], &[*action])
            })
        })
        .map(|(topic, action, verb)| {
            coverage_finding(
                "topic_without_policy",
                format!(
                    "no policy allows {action} on event topic {topic}; nobody can {verb} it until a rule names it, e.g. {{action: \"{action}\", resource: \"{topic}\"}}"
                ),
            )
        })
        .collect()
}

fn coverage_finding(category: &str, message: String) -> PolicyLintFinding {
    PolicyLintFinding {
        severity: "warning".to_string(),
        category: category.to_string(),
        message,
        policy_index: None,
    }
}

/// The names a rule may give an entity: full and short message type, table
/// with and without its schema.
fn entity_selectors<'a>(message_type: &'a str, schema_table: &'a str) -> [&'a str; 4] {
    let last = |name: &'a str| name.rsplit('.').next().unwrap_or(name);
    [
        message_type,
        last(message_type),
        schema_table,
        last(schema_table),
    ]
}

pub fn lint_policies(policies: &[AuthzPolicy]) -> Vec<PolicyLintFinding> {
    let mut findings = Vec::new();

    // 1. deny_by_default: if there are no policies at all, all RPCs are gated
    //    by the default_allow flag, which defaults to false (deny).
    if policies.is_empty() {
        findings.push(PolicyLintFinding {
            severity: "warning".to_string(),
            category: "deny_by_default".to_string(),
            message: "No authorization policies are loaded. All RPCs will be denied by default \
                      unless UDB_ABAC_DEFAULT_ALLOW=true is set."
                .to_string(),
            policy_index: None,
        });
        return findings;
    }

    // 2. shadowed_policy: detect duplicate Allow policies (same key tuple).
    let mut seen_allow_keys: Vec<(usize, String)> = Vec::new();
    for (idx, policy) in policies.iter().enumerate() {
        if policy.effect != Effect::Allow {
            continue;
        }
        let key = format!(
            "{}|{}|{}|{}|{}",
            policy.subject, policy.tenant, policy.purpose, policy.resource, policy.action
        );
        if let Some((prior_idx, _)) = seen_allow_keys.iter().find(|(_, k)| k == &key) {
            findings.push(PolicyLintFinding {
                severity: "warning".to_string(),
                category: "shadowed_policy".to_string(),
                message: format!(
                    "Policy #{idx} (Allow {}/{}) is shadowed by the identical Allow at \
                     policy #{prior_idx}. Remove the duplicate.",
                    policy.resource, policy.action
                ),
                policy_index: Some(idx),
            });
        } else {
            seen_allow_keys.push((idx, key));
        }
    }

    // 3. broad_wildcard on Deny policies.
    for (idx, policy) in policies.iter().enumerate() {
        if policy.effect != Effect::Deny {
            continue;
        }
        if policy.tenant == "*" {
            findings.push(PolicyLintFinding {
                severity: "warning".to_string(),
                category: "broad_wildcard".to_string(),
                message: format!(
                    "Policy #{idx} (Deny {}/{}) uses wildcard tenant='*'. \
                     This will deny access for ALL tenants. Narrow the scope.",
                    policy.resource, policy.action
                ),
                policy_index: Some(idx),
            });
        }
        if policy.purpose == "*" {
            findings.push(PolicyLintFinding {
                severity: "warning".to_string(),
                category: "broad_wildcard".to_string(),
                message: format!(
                    "Policy #{idx} (Deny {}/{}) uses wildcard purpose='*'. \
                     This will deny access regardless of declared purpose. Narrow the scope.",
                    policy.resource, policy.action
                ),
                policy_index: Some(idx),
            });
        }
        if policy.resource == "*" && policy.action == "*" {
            findings.push(PolicyLintFinding {
                severity: "warning".to_string(),
                category: "broad_wildcard".to_string(),
                message: format!(
                    "Policy #{idx} is a blanket Deny (resource='*', action='*'). \
                     This will silently deny all RPCs for matched identities."
                ),
                policy_index: Some(idx),
            });
        }
    }

    findings
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    #[test]
    fn default_allow_is_a_production_violation() {
        assert!(default_allow_production_violation(false).is_none());
        let violation =
            default_allow_production_violation(true).expect("default-allow must be refused");
        assert!(violation.contains("UDB_ABAC_DEFAULT_ALLOW"));
        assert!(violation.contains("production"));
    }

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present")
            .to_bytes()
            .expect("typed detail trailer decodes to bytes");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_ip_allowlist_policy_detail(status: &Status, policy_decision_id: &str, message: &str) {
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "ip_allowlist");
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn sign_access_token_stamps_kid_header() {
        let config = SecurityConfig {
            jwt_private_key: Some(include_str!("testdata/jwt_rs256_private.pem").to_string()),
            ..SecurityConfig::default()
        };
        let (token, _exp) = sign_access_token(
            &config,
            "user-1",
            "acme",
            "billing",
            &[],
            &[],
            "",
            "jti-1",
            "pwd",
            0,
            1_700_000_000,
        )
        .expect("signing should not error")
        .expect("a private key is configured, so a token is issued");
        let header = jsonwebtoken::decode_header(&token).expect("valid JWT header");
        // The header kid must equal the published JWKS kid so consumers can
        // select the verification key.
        assert_eq!(header.kid.as_deref(), Some(UDB_RS256_KID));
        assert_eq!(header.alg, jsonwebtoken::Algorithm::RS256);
    }

    /// Sign-in methods map to RFC 8176 `amr` values and an assurance level;
    /// a password login completed with a second factor is aal2, and a token
    /// that does not re-authenticate the user (refresh, exchange) states no amr.
    #[test]
    fn auth_methods_map_to_amr_and_acr() {
        let amr = |method: &str| amr_for_auth_method(method).map(|v| v.to_vec());
        assert_eq!(amr("pwd"), Some(vec!["pwd"]));
        assert_eq!(amr("pwd_otp"), Some(vec!["pwd", "otp"]));
        assert_eq!(amr("pwd_totp"), Some(vec!["pwd", "otp"]));
        assert_eq!(amr("pwd_sms"), Some(vec!["pwd", "sms"]));
        assert_eq!(amr("pwd_recovery"), Some(vec!["pwd", "otp"]));
        assert_eq!(amr("pwd_webauthn"), Some(vec!["pwd", "webauthn"]));
        assert_eq!(amr("otp"), Some(vec!["otp"]));
        assert_eq!(amr("magic_link"), Some(vec!["otp"]));
        assert_eq!(amr("webauthn"), Some(vec!["webauthn"]));
        assert_eq!(amr("oidc"), Some(vec!["fed"]));
        assert_eq!(amr("invitation"), Some(vec!["invitation"]));
        for none in [
            "refresh",
            "api_key",
            MEMBERSHIP_TOKEN_AUTH_METHOD,
            "service",
            "",
        ] {
            assert_eq!(amr(none), None, "{none}");
        }
        assert_eq!(acr_for_auth_method("pwd"), "aal1");
        assert_eq!(acr_for_auth_method("otp"), "aal1");
        assert_eq!(acr_for_auth_method("refresh"), "aal1");
        for aal2 in [
            "pwd_otp",
            "pwd_sms",
            "pwd_totp",
            "pwd_recovery",
            "pwd_webauthn",
            "webauthn",
            "mfa",
        ] {
            assert_eq!(acr_for_auth_method(aal2), "aal2", "{aal2}");
        }
        assert_eq!(amr_for_step_up_factor("SMS_OTP"), Some("sms"));
        assert_eq!(amr_for_step_up_factor("EMAIL_OTP"), Some("otp"));
        assert_eq!(amr_for_step_up_factor("WEBAUTHN"), Some("webauthn"));
        assert_eq!(amr_for_step_up_factor("PASSWORD"), None);
    }

    /// A login token carries `amr` + `auth_time`; a refreshed one carries
    /// neither; a step-up token validates only through its own validator and
    /// is refused as an access token.
    #[test]
    fn amr_auth_time_and_step_up_tokens_round_trip() {
        let config = SecurityConfig {
            jwt_private_key: Some(include_str!("testdata/jwt_rs256_private.pem").to_string()),
            jwt_public_key: Some(include_str!("testdata/jwt_rs256_public.pem").to_string()),
            ..SecurityConfig::default()
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after unix epoch")
            .as_secs();
        let sign = |method: &str| {
            sign_access_token(
                &config,
                "user-1",
                "acme",
                "billing",
                &[],
                &[],
                "",
                "sess_x",
                method,
                0,
                now,
            )
            .expect("sign")
            .expect("key configured")
            .0
        };
        let (_, login) =
            validate_bearer_token_with_assurance(&config, &sign("pwd_otp")).expect("login token");
        assert_eq!(login.acr, "aal2");
        assert_eq!(login.amr, ["pwd", "otp"]);
        assert_eq!(login.auth_time, now as i64);
        let (_, refreshed) =
            validate_bearer_token_with_assurance(&config, &sign("refresh")).expect("refresh token");
        assert_eq!(refreshed.acr, "aal1");
        assert!(refreshed.amr.is_empty());
        assert_eq!(refreshed.auth_time, 0);

        // A session opened on an earlier sign-in states that sign-in's time,
        // and none at all when it is not known.
        for (proven_at, stated) in [(now as i64 - 300, now as i64 - 300), (0, 0)] {
            let (token, _) = sign_access_token_proven_at(
                &config,
                "user-1",
                "acme",
                "billing",
                &[],
                &[],
                "",
                "sess_x",
                "pwd",
                proven_at,
                0,
                now,
            )
            .expect("sign")
            .expect("key configured");
            let (_, earlier) =
                validate_bearer_token_with_assurance(&config, &token).expect("earlier sign-in");
            assert_eq!(earlier.amr, ["pwd"]);
            assert_eq!(earlier.auth_time, stated);
        }

        let (step_up, _) = sign_step_up_token(
            &config,
            StepUpGrant {
                subject: "user-1",
                tenant_id: "acme",
                project_id: "billing",
                jti: "sess_x",
                action: "payments.approve",
                factor: "EMAIL_OTP",
            },
            now,
            120,
        )
        .expect("sign step-up")
        .expect("key configured");
        assert!(
            validate_bearer_token(&config, &step_up).is_err(),
            "a step-up token is never an access token"
        );
        let (claims, assurance) =
            validate_step_up_token(&config, &step_up).expect("step-up token validates");
        assert_eq!(claims.sub.as_deref(), Some("user-1"));
        assert!(claims.resolved_scopes().is_empty());
        assert_eq!(assurance.acr, "aal2");
        assert_eq!(assurance.amr, ["otp"]);
        assert_eq!(assurance.step_up_action, "payments.approve");
        assert_eq!(assurance.step_up_factor, "EMAIL_OTP");
        assert!(
            validate_step_up_token(&config, &sign("pwd")).is_err(),
            "an access token is not a step-up token"
        );
    }

    #[test]
    fn access_token_carries_account_kind_claim_round_trip() {
        // A service account's classification must survive mint → verify so
        // `AuthenticateBearer`/`ValidateToken` can assert "I am a service account"
        // from the token alone — the bug being guarded here.
        let config = SecurityConfig {
            jwt_private_key: Some(include_str!("testdata/jwt_rs256_private.pem").to_string()),
            jwt_public_key: Some(include_str!("testdata/jwt_rs256_public.pem").to_string()),
            ..SecurityConfig::default()
        };
        // proto `AccountKind::ACCOUNT_KIND_SERVICE_ACCOUNT` numeric tag.
        const SERVICE_ACCOUNT_TAG: i32 = 2;
        // A recent `iat` so the minted token is inside its own `exp` window during
        // verification (jsonwebtoken validates `exp` against the real clock).
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after unix epoch")
            .as_secs();

        let (token, _exp) = sign_access_token(
            &config,
            "svc-1",
            "acme",
            "billing",
            &[],
            &[],
            "ambucore.authz",
            "jti-svc",
            "pwd",
            SERVICE_ACCOUNT_TAG,
            now,
        )
        .expect("signing should not error")
        .expect("a private key is configured, so a token is issued");
        let claims = validate_bearer_token(&config, &token).expect("service token verifies");
        assert_eq!(claims.account_kind, Some(SERVICE_ACCOUNT_TAG));
        assert_eq!(claims.service_identity.as_deref(), Some("ambucore.authz"));

        // A person token (UNSPECIFIED, tag 0) omits the claim entirely, so legacy
        // verifiers and human principals are unchanged.
        let (person_token, _exp) = sign_access_token(
            &config,
            "user-1",
            "acme",
            "billing",
            &[],
            &[],
            "",
            "jti-p",
            "pwd",
            0,
            now,
        )
        .expect("signing should not error")
        .expect("token issued");
        let person_claims =
            validate_bearer_token(&config, &person_token).expect("person token verifies");
        assert_eq!(person_claims.account_kind, None);
    }

    fn make_allow_policy(
        service: &str,
        purpose: &str,
        operation: &str,
        scope: &str,
    ) -> AuthzPolicy {
        AuthzPolicy {
            effect: Effect::Allow,
            subject: service.to_string(),
            tenant: "*".to_string(),
            purpose: purpose.to_string(),
            resource: "*".to_string(),
            action: operation.to_string(),
            required_scopes: if scope.is_empty() {
                Vec::new()
            } else {
                vec![scope.to_string()]
            },
            ..AuthzPolicy::default()
        }
    }

    fn make_context(
        tenant: &str,
        purpose: &str,
        identity: &str,
        scopes: &[&str],
    ) -> SecurityContext {
        SecurityContext {
            tenant_id: tenant.to_string(),
            purpose: purpose.to_string(),
            service_identity: identity.to_string(),
            scopes: scopes.iter().map(|s| s.to_string()).collect(),
            ..SecurityContext::default()
        }
    }

    #[test]
    fn ip_allowlist_supports_ipv4_cidr_and_socket_addr() {
        let allowlist = vec!["10.20.0.0/16".to_string()];
        assert!(check_ip_allowlist(Some("10.20.30.40:443"), &allowlist).is_ok());
        let err = check_ip_allowlist(Some("10.21.30.40:443"), &allowlist)
            .expect_err("outside-CIDR peer must be denied");
        assert_ip_allowlist_policy_detail(
            &err,
            "ip_not_in_allowlist",
            "IP 10.21.30.40 not in allowlist",
        );
    }

    #[test]
    fn ip_allowlist_supports_ipv6_cidr() {
        let allowlist = vec!["2001:db8::/32".to_string()];
        assert!(check_ip_allowlist(Some("[2001:db8::1]:443"), &allowlist).is_ok());
        let err = check_ip_allowlist(Some("2001:db9::1"), &allowlist)
            .expect_err("outside-CIDR IPv6 peer must be denied");
        assert_ip_allowlist_policy_detail(
            &err,
            "ip_not_in_allowlist",
            "IP 2001:db9::1 not in allowlist",
        );
    }

    #[test]
    fn ip_allowlist_missing_or_invalid_peer_carries_policy_detail() {
        let allowlist = vec!["10.20.0.0/16".to_string()];
        let missing =
            check_ip_allowlist(None, &allowlist).expect_err("configured allowlist requires peer");
        assert_ip_allowlist_policy_detail(
            &missing,
            "peer_address_missing",
            "peer address not available",
        );

        let invalid = check_ip_allowlist(Some("not an ip"), &allowlist)
            .expect_err("invalid peer address must be denied");
        assert_ip_allowlist_policy_detail(
            &invalid,
            "peer_address_invalid",
            "peer address 'not an ip' is not a valid IP address",
        );
    }

    fn pii_manifest() -> CatalogManifest {
        CatalogManifest {
            tables: vec![crate::generation::ManifestTable {
                message_name: "Customer".to_string(),
                schema: "billing".to_string(),
                table: "customers".to_string(),
                columns: vec![
                    ManifestColumn {
                        field_name: "id".to_string(),
                        column_name: "id".to_string(),
                        proto_type: "string".to_string(),
                        sql_type: "TEXT".to_string(),
                        ..ManifestColumn::default()
                    },
                    ManifestColumn {
                        field_name: "email".to_string(),
                        column_name: "email".to_string(),
                        proto_type: "string".to_string(),
                        sql_type: "TEXT".to_string(),
                        security: crate::generation::ManifestColumnSecurity {
                            is_pii: true,
                            ..crate::generation::ManifestColumnSecurity::default()
                        },
                        ..ManifestColumn::default()
                    },
                ],
                ..crate::generation::ManifestTable::default()
            }],
            ..CatalogManifest::default()
        }
    }

    #[test]
    fn select_export_controls_pii_denial_carries_policy_detail() {
        let manifest = pii_manifest();
        let context = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..SecurityContext::default()
        };
        let err =
            enforce_select_export_controls(&manifest, &context, "Customer", &["email".to_string()])
                .expect_err("PII field selection requires export purpose or pii scope");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            err.message(),
            "PII/encrypted fields require purpose export, verification, or audit, or scope udb:pii:read"
        );
        let detail = decode_detail(&err);
        assert_eq!(detail.kind, ErrorKind::Permission as i32);
        assert_eq!(detail.reason, "UDB_SCOPE_MISSING");
        assert_eq!(
            detail.missing.get("scope").map(String::as_str),
            Some("udb:pii:read")
        );
        assert_eq!(detail.operation, "select_export_controls");
        assert_eq!(detail.policy_decision_id, "pii_export_scope_required");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn select_export_controls_let_a_bare_read_through_and_name_the_column_otherwise() {
        let manifest = pii_manifest();
        let context = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..SecurityContext::default()
        };
        // No `fields`: the implicit column list already leaves PII out.
        enforce_select_export_controls(&manifest, &context, "Customer", &[])
            .expect("a bare read never returns a PII column, so it needs no PII scope");
        // Naming the PII column still needs the scope, and the refusal says which.
        let err =
            enforce_select_export_controls(&manifest, &context, "Customer", &["EMAIL".to_string()])
                .expect_err("naming a PII column needs the scope");
        let detail = decode_detail(&err);
        assert_eq!(detail.reason, "UDB_SCOPE_MISSING");
        assert_eq!(detail.column, "email");
    }

    #[test]
    fn filtering_or_sorting_on_a_pii_column_needs_the_pii_scope() {
        use prost_types::{ListValue, Struct, Value, value::Kind};
        let manifest = pii_manifest();
        let reader = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..SecurityContext::default()
        };
        let text = |value: &str| Value {
            kind: Some(Kind::StringValue(value.to_string())),
        };
        let filter = |key: &str, value: Value| Struct {
            fields: [(key.to_string(), value)].into_iter().collect(),
        };
        // A filter on a column that is not PII is fine, and so is no filter.
        enforce_filter_export_controls(&manifest, &reader, "Customer", None, &[])
            .expect("no filter, no sort");
        enforce_filter_export_controls(
            &manifest,
            &reader,
            "Customer",
            Some(&filter("id", text("c-1"))),
            &["id".to_string()],
        )
        .expect("a filter on a column that is not PII");
        // Probing the PII column: directly, through an operator, inside $or,
        // or by sorting on it.
        let direct = filter("email", text("a@example.com"));
        let operator = filter(
            "EMAIL",
            Value {
                kind: Some(Kind::StructValue(filter("$eq", text("a@example.com")))),
            },
        );
        let nested = filter(
            "$or",
            Value {
                kind: Some(Kind::ListValue(ListValue {
                    values: vec![
                        Value {
                            kind: Some(Kind::StructValue(filter("id", text("c-1")))),
                        },
                        Value {
                            kind: Some(Kind::StructValue(direct.clone())),
                        },
                    ],
                })),
            },
        );
        for probe in [&direct, &operator, &nested] {
            let err =
                enforce_filter_export_controls(&manifest, &reader, "Customer", Some(probe), &[])
                    .expect_err("a filter on a PII column needs the scope");
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
            let detail = decode_detail(&err);
            assert_eq!(detail.reason, "UDB_SCOPE_MISSING");
            assert_eq!(detail.column, "email");
        }
        enforce_filter_export_controls(
            &manifest,
            &reader,
            "Customer",
            None,
            &["email".to_string()],
        )
        .expect_err("sorting on a PII column needs the scope");
        // The scope, or an export/verification/audit purpose, allows it.
        let scoped = SecurityContext {
            scopes: vec!["udb:read".to_string(), "udb:pii:read".to_string()],
            ..reader.clone()
        };
        enforce_filter_export_controls(&manifest, &scoped, "Customer", Some(&direct), &[])
            .expect("udb:pii:read may filter on PII");
        let verification = SecurityContext {
            purpose: "verification".to_string(),
            purpose_verified: true,
            ..reader.clone()
        };
        enforce_filter_export_controls(&manifest, &verification, "Customer", Some(&direct), &[])
            .expect("a verification purpose the credential asserts may filter on PII");
        // The same purpose sent only as the `x-purpose` header unlocks nothing.
        let header_verification = SecurityContext {
            purpose: "verification".to_string(),
            purpose_verified: false,
            ..reader
        };
        enforce_filter_export_controls(
            &manifest,
            &header_verification,
            "Customer",
            Some(&direct),
            &[],
        )
        .expect_err("a self-declared purpose must not unlock a PII filter");
    }

    #[test]
    fn a_header_purpose_never_unlocks_pii_or_encrypted_columns() {
        let manifest = pii_manifest();
        for purpose in ["export", "verification", "audit"] {
            let header_only = SecurityContext {
                purpose: purpose.to_string(),
                scopes: vec!["udb:read".to_string()],
                ..SecurityContext::default()
            };
            assert!(!privileged_purpose(&header_only));
            enforce_select_export_controls(
                &manifest,
                &header_only,
                "Customer",
                &["email".to_string()],
            )
            .expect_err("a purpose from a request header is the caller's own claim");
            let from_token = SecurityContext {
                purpose_verified: true,
                ..header_only
            };
            assert!(privileged_purpose(&from_token));
            enforce_select_export_controls(
                &manifest,
                &from_token,
                "Customer",
                &["email".to_string()],
            )
            .expect("a privileged purpose the token asserts may read PII");
        }
        // A verified but ordinary purpose is not privileged.
        let billing = SecurityContext {
            purpose: "billing".to_string(),
            purpose_verified: true,
            ..SecurityContext::default()
        };
        assert!(!privileged_purpose(&billing));
    }

    #[test]
    fn a_joined_filter_names_its_table_by_the_short_message_name() {
        use prost_types::{Struct, Value, value::Kind};
        let column = |name: &str, pii: bool| ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            proto_type: "string".to_string(),
            sql_type: "TEXT".to_string(),
            security: crate::generation::ManifestColumnSecurity {
                is_pii: pii,
                ..crate::generation::ManifestColumnSecurity::default()
            },
            ..ManifestColumn::default()
        };
        let manifest = CatalogManifest {
            tables: vec![
                crate::generation::ManifestTable {
                    message_name: "A".to_string(),
                    proto_package: "pkg.v1".to_string(),
                    schema: "pkg".to_string(),
                    table: "a".to_string(),
                    columns: vec![column("id", false), column("email", true)],
                    ..crate::generation::ManifestTable::default()
                },
                crate::generation::ManifestTable {
                    message_name: "B".to_string(),
                    proto_package: "pkg.v1".to_string(),
                    schema: "pkg".to_string(),
                    table: "b".to_string(),
                    columns: vec![column("id", false), column("a_id", false)],
                    ..crate::generation::ManifestTable::default()
                },
            ],
            ..CatalogManifest::default()
        };
        let reader = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..SecurityContext::default()
        };
        let filter = |key: &str| Struct {
            fields: [(
                key.to_string(),
                Value {
                    kind: Some(Kind::StringValue("x".to_string())),
                },
            )]
            .into_iter()
            .collect(),
        };
        for key in ["A.email", "a.EMAIL", "pkg.v1.A.email"] {
            let err = enforce_filter_export_controls(
                &manifest,
                &reader,
                "pkg.v1.A,pkg.v1.B",
                Some(&filter(key)),
                &[],
            )
            .expect_err("a joined filter on A's PII column needs the scope");
            assert_eq!(decode_detail(&err).column, "email", "{key}");
        }
        enforce_filter_export_controls(
            &manifest,
            &reader,
            "pkg.v1.A,pkg.v1.B",
            Some(&filter("B.a_id")),
            &["A.id".to_string()],
        )
        .expect("a joined filter on plain columns");
        // A joined select of A's PII column by its short name is checked too.
        enforce_select_export_controls(
            &manifest,
            &reader,
            "pkg.v1.A,pkg.v1.B",
            &["A.email".to_string()],
        )
        .expect_err("a joined select of A's PII column needs the scope");
        enforce_select_export_controls(&manifest, &reader, "pkg.v1.A,pkg.v1.B", &[])
            .expect("a join's default projection leaves PII out");
    }

    #[test]
    fn filters_and_expected_values_cover_masked_and_encrypted_columns() {
        use prost_types::{Struct, Value, value::Kind};
        let mut manifest = pii_manifest();
        manifest.tables[0].columns.push(ManifestColumn {
            field_name: "phone".to_string(),
            column_name: "phone".to_string(),
            proto_type: "string".to_string(),
            sql_type: "TEXT".to_string(),
            security: crate::generation::ManifestColumnSecurity {
                mask_in_logs: true,
                ..crate::generation::ManifestColumnSecurity::default()
            },
            ..ManifestColumn::default()
        });
        manifest.tables[0].columns.push(ManifestColumn {
            field_name: "national_id".to_string(),
            column_name: "national_id".to_string(),
            proto_type: "string".to_string(),
            sql_type: "TEXT".to_string(),
            encrypted: true,
            ..ManifestColumn::default()
        });
        let writer = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:write".to_string()],
            ..SecurityContext::default()
        };
        let on = |key: &str| Struct {
            fields: [(
                key.to_string(),
                Value {
                    kind: Some(Kind::StringValue("x".to_string())),
                },
            )]
            .into_iter()
            .collect(),
        };
        // A mask_in_logs column may be selected (the read masks it) but not
        // filtered or sorted on.
        enforce_select_export_controls(&manifest, &writer, "Customer", &["phone".to_string()])
            .expect("a masked column is returned masked");
        enforce_filter_export_controls(&manifest, &writer, "Customer", Some(&on("phone")), &[])
            .expect_err("a filter on a masked column answers what the mask hides");
        // A JSON path into a protected column names that column.
        enforce_filter_export_controls(
            &manifest,
            &writer,
            "Customer",
            Some(&on("email.domain")),
            &[],
        )
        .expect_err("a path into a PII column reads it");
        // A write's filter and its compare-and-swap `expected` map.
        for key in ["email", "phone", "national_id"] {
            enforce_write_predicate_export_controls(
                &manifest,
                &writer,
                "Customer",
                Some(&on(key)),
                None,
            )
            .expect_err("a write filter on a protected column needs the scope");
            let err = enforce_write_predicate_export_controls(
                &manifest,
                &writer,
                "Customer",
                Some(&on("id")),
                Some(&on(key)),
            )
            .expect_err("an expected value on a protected column needs the scope");
            assert_eq!(
                decode_detail(&err).policy_decision_id,
                "pii_cas_scope_required"
            );
        }
        enforce_write_predicate_export_controls(
            &manifest,
            &writer,
            "Customer",
            Some(&on("id")),
            Some(&on("id")),
        )
        .expect("plain columns need no PII scope");
        let scoped = SecurityContext {
            scopes: vec!["udb:write".to_string(), "udb:pii:read".to_string()],
            ..writer
        };
        enforce_write_predicate_export_controls(
            &manifest,
            &scoped,
            "Customer",
            Some(&on("email")),
            Some(&on("national_id")),
        )
        .expect("udb:pii:read may name protected columns");
    }

    #[test]
    fn select_export_controls_allow_export_purpose_or_pii_scope() {
        let manifest = pii_manifest();
        let export_context = SecurityContext {
            purpose: "export".to_string(),
            // Asserted by the verified token, not a request header.
            purpose_verified: true,
            scopes: vec!["udb:read".to_string()],
            ..SecurityContext::default()
        };
        enforce_select_export_controls(
            &manifest,
            &export_context,
            "Customer",
            &["email".to_string()],
        )
        .expect("export purpose may read PII fields");

        let pii_scope_context = SecurityContext {
            purpose: "billing".to_string(),
            scopes: vec!["udb:read".to_string(), "udb:pii:read".to_string()],
            ..SecurityContext::default()
        };
        enforce_select_export_controls(
            &manifest,
            &pii_scope_context,
            "Customer",
            &["email".to_string()],
        )
        .expect("pii scope may read PII fields");
    }

    #[test]
    fn lint_policies_empty_gives_deny_by_default_warning() {
        let findings = lint_policies(&[]);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].category, "deny_by_default");
        assert_eq!(findings[0].severity, "warning");
    }

    #[test]
    fn lint_policies_detects_shadowed_allow() {
        let p = AuthzPolicy {
            effect: Effect::Allow,
            subject: "s".to_string(),
            tenant: "t".to_string(),
            purpose: "p".to_string(),
            resource: "M".to_string(),
            action: "Select".to_string(),
            ..AuthzPolicy::default()
        };
        let findings = lint_policies(&[p.clone(), p]);
        assert!(findings.iter().any(|f| f.category == "shadowed_policy"));
    }

    #[test]
    fn lint_policies_detects_broad_wildcard_on_deny() {
        let p = AuthzPolicy {
            effect: Effect::Deny,
            subject: "s".to_string(),
            tenant: "*".to_string(),
            purpose: "p".to_string(),
            resource: "M".to_string(),
            action: "Select".to_string(),
            ..AuthzPolicy::default()
        };
        let findings = lint_policies(&[p]);
        assert!(findings.iter().any(|f| f.category == "broad_wildcard"));
    }

    // ── Phase 12: ABAC service policy checks ─────────────────────────────────

    #[test]
    fn abac_deny_policy_overrides_allow() {
        let _ctx = make_context("tenant-1", "ocr", "example.ocr.python", &["udb:write"]);
        let policies = vec![
            make_allow_policy("example.ocr.python", "ocr", "Upsert", "udb:write"),
            AuthzPolicy {
                effect: Effect::Deny,
                subject: "example.ocr.python".to_string(),
                tenant: "tenant-1".to_string(),
                purpose: "*".to_string(),
                resource: "*".to_string(),
                action: "Upsert".to_string(),
                ..AuthzPolicy::default()
            },
        ];
        // Deny rule targets exact tenant — should be caught by lint_policies broad_wildcard check
        let findings = lint_policies(&policies);
        assert!(findings.iter().any(|f| f.category == "broad_wildcard"));
    }

    // ── Phase 12: PII masking ─────────────────────────────────────────────────

    #[test]
    fn pii_mask_replaces_known_sensitive_fields() {
        let value = serde_json::json!({
            "full_name": "John Doe",
            "email": "john@example.com",
            "phone_number": "01700000000",
            "account_number": "0123456789",
            "balance": 5000
        });
        let masked = mask_pii_in_json(value);
        assert_eq!(masked["email"], "***MASKED***", "email should be masked");
        assert_eq!(
            masked["phone_number"], "***MASKED***",
            "phone_number should be masked"
        );
        assert_eq!(
            masked["account_number"], "***MASKED***",
            "account_number should be masked"
        );
        assert_eq!(
            masked["full_name"], "***MASKED***",
            "full_name should be masked"
        );
        // Non-PII numeric field must be untouched
        assert_eq!(masked["balance"], 5000);
    }

    #[test]
    fn pii_mask_handles_nested_objects() {
        let value = serde_json::json!({
            "customer": {
                "email": "secret@example.com",
                "age": 30
            }
        });
        let masked = mask_pii_in_json(value);
        assert_eq!(masked["customer"]["email"], "***MASKED***");
        assert_eq!(masked["customer"]["age"], 30);
    }

    #[test]
    fn pii_mask_handles_arrays() {
        let value = serde_json::json!([
            { "email": "a@b.com", "id": 1 },
            { "email": "c@d.com", "id": 2 }
        ]);
        let masked = mask_pii_in_json(value);
        assert_eq!(masked[0]["email"], "***MASKED***");
        assert_eq!(masked[1]["email"], "***MASKED***");
        assert_eq!(masked[0]["id"], 1);
    }

    // ── JWT validation hardening (Phase 2) ─────────────────────────────────

    #[test]
    fn jwt_algorithm_parsing_maps_known_and_skips_unknown() {
        let algs = parse_jwt_algorithms(&[
            "RS256".into(),
            "eddsa".into(), // case-insensitive
            "ES384".into(),
            "HS256".into(), // symmetric — intentionally skipped
            "garbage".into(),
        ]);
        assert_eq!(
            algs,
            vec![Algorithm::RS256, Algorithm::EdDSA, Algorithm::ES384]
        );
    }

    #[test]
    fn jwt_validation_defaults_disable_aud_and_validate_exp_nbf() {
        let cfg = SecurityConfig::default();
        let v = build_jwt_validation(&cfg);
        assert!(v.validate_exp, "exp must be validated");
        assert!(v.validate_nbf, "nbf must be validated");
        // No audience configured → audience validation must be OFF so a token
        // that merely carries an `aud` claim is not rejected.
        assert!(!v.validate_aud);
        assert!(v.aud.is_none());
        assert!(v.iss.is_none(), "no issuer configured → no issuer check");
        assert_eq!(v.leeway, 60, "default clock-skew leeway");
        assert_eq!(v.algorithms, default_jwt_algorithms());
    }

    #[test]
    fn jwt_validation_enables_issuer_and_audience_when_configured() {
        let cfg = SecurityConfig {
            jwt_issuer: Some("https://issuer.example".into()),
            jwt_audience: Some("udb".into()),
            jwt_clock_skew_secs: 5,
            ..SecurityConfig::default()
        };
        let v = build_jwt_validation(&cfg);
        assert_eq!(v.leeway, 5);
        assert!(v.validate_aud);
        assert!(
            v.aud.as_ref().is_some_and(|set| set.contains("udb")),
            "audience set must contain the configured aud"
        );
        assert!(
            v.iss
                .as_ref()
                .is_some_and(|set| set.contains("https://issuer.example")),
            "issuer set must contain the configured iss"
        );
    }

    #[test]
    fn jwt_validation_explicit_algs_override_default() {
        let cfg = SecurityConfig {
            jwt_allowed_algs: vec!["EdDSA".into()],
            ..SecurityConfig::default()
        };
        let v = build_jwt_validation(&cfg);
        assert_eq!(v.algorithms, vec![Algorithm::EdDSA]);
    }

    #[test]
    fn jwt_validation_all_unknown_algs_fall_back_to_default() {
        let cfg = SecurityConfig {
            jwt_allowed_algs: vec!["HS256".into(), "nonsense".into()],
            ..SecurityConfig::default()
        };
        let v = build_jwt_validation(&cfg);
        // All entries unmappable → fall back to the safe default set rather than
        // an empty algorithm list (which would reject every token).
        assert_eq!(v.algorithms, default_jwt_algorithms());
    }

    #[test]
    fn security_claims_parse_registered_and_udb_claims() {
        let json = serde_json::json!({
            "sub": "user_123",
            "iss": "https://issuer.example",
            "jti": "tok-1",
            "tenant_id": "acme",
            "roles": ["admin", "billing"],
            "relationships_version": "v42"
        });
        let claims: SecurityClaims = serde_json::from_value(json).unwrap();
        assert_eq!(claims.sub.as_deref(), Some("user_123"));
        assert_eq!(claims.tenant_id.as_deref(), Some("acme"));
        assert_eq!(claims.roles.unwrap(), vec!["admin", "billing"]);
        assert_eq!(claims.relationships_version.as_deref(), Some("v42"));
    }

    #[test]
    fn security_claims_tolerate_array_audience() {
        // Regression guard: an `aud` array must not break claim deserialization
        // (we intentionally do not model `aud` as a String in SecurityClaims).
        let json = serde_json::json!({
            "sub": "u1",
            "aud": ["a", "b"],
            "exp": 9999999999i64
        });
        let claims: SecurityClaims = serde_json::from_value(json).unwrap();
        assert_eq!(claims.sub.as_deref(), Some("u1"));
    }

    #[test]
    fn production_validation_rejects_dev_header_scopes() {
        // Header-based scopes are a dev-only fallback; production must reject them.
        let cfg = SecurityConfig {
            allow_header_scopes: true,
            ..SecurityConfig::default()
        };
        let errors = cfg.validate_production().unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("Header-based scopes")),
            "production validation must reject UDB_ALLOW_HEADER_SCOPES, got: {errors:?}"
        );
    }

    /// Phase 5 acceptance: a hardened compliance posture must PASS
    /// `validate_production`, and an insecure/dev posture must FAIL it — proving
    /// the posture is enforced in code, not merely documented in a profile.
    #[test]
    fn compliance_hardened_posture_passes_dev_posture_fails() {
        // Mirrors the keys set by `configs/compliance-hardened.yaml`: TLS + service
        // identity + mTLS required, header scopes off, audit sink configured,
        // PII-safe logging on.
        let hardened = SecurityConfig {
            tls_required: true,
            service_identity_required: true,
            mtls_required: true,
            allow_header_scopes: false,
            audit_sink_url: "https://audit.internal.example/api/events".to_string(),
            pii_safe_logging: true,
            ..SecurityConfig::default()
        };
        assert!(
            hardened.validate_production().is_ok(),
            "hardened compliance posture must pass validate_production, got: {:?}",
            hardened.validate_production()
        );
        assert!(
            hardened.is_production_for(""),
            "hardened posture must report is_production() so the startup gate is fatal"
        );

        // The insecure/dev posture mirrored from `configs/services.yaml`
        // (plaintext, header scopes on, no audit sink) must be rejected.
        let dev = SecurityConfig {
            tls_required: false,
            service_identity_required: false,
            mtls_required: false,
            allow_header_scopes: true,
            audit_sink_url: String::new(),
            pii_safe_logging: true,
            ..SecurityConfig::default()
        };
        let errors = dev
            .validate_production_with(false, false)
            .expect_err("dev posture must fail validate_production");
        assert!(
            errors.iter().any(|e| e.contains("UDB_TLS_REQUIRED")),
            "dev posture must be rejected for missing TLS, got: {errors:?}"
        );
        assert!(
            !dev.is_production_for(""),
            "dev posture must NOT report is_production() so plaintext stays allowed"
        );
    }

    /// Requiring TLS secures the transport; the environment name decides the
    /// production posture. A broker with no `UDB_ENV` still starts hardened.
    #[test]
    fn a_named_environment_decides_the_production_posture_not_the_tls_flag() {
        let tls_and_identity = SecurityConfig {
            tls_required: true,
            service_identity_required: true,
            ..SecurityConfig::default()
        };
        for env in ["staging", "development", "Test"] {
            assert!(!tls_and_identity.is_production_for(env), "{env}");
        }
        for env in ["production", " PROD ", ""] {
            assert!(tls_and_identity.is_production_for(env), "{env:?}");
        }
        assert!(SecurityConfig::default().is_production_for(""));

        let plaintext = SecurityConfig {
            tls_required: false,
            ..SecurityConfig::default()
        };
        assert!(!plaintext.is_production_for(""));
        assert!(plaintext.is_production_for("production"));
    }

    /// The `UDB_TRUSTED_TRANSPORT` escape hatch: a fail-closed AUDIT deployment
    /// that terminates TLS upstream (proxy / mesh / trusted network) must pass the
    /// transport gates WITHOUT the broker owning certs — while every OTHER gate
    /// stays enforced, and unset the transport gates are still fatal. Uses the pure
    /// `validate_production_with` so it is deterministic (no process-env toggling).
    #[test]
    fn trusted_transport_ack_satisfies_only_the_transport_gates() {
        // No broker TLS, no service identity — but auth (JWT) is configured and the
        // durable audit sink is declared (postgres), mirroring the single-node
        // fail-closed-behind-a-proxy deployment.
        let behind_proxy = SecurityConfig {
            tls_required: false,
            service_identity_required: false,
            mtls_required: false,
            allow_header_scopes: false,
            jwt_public_key: Some("-----BEGIN PUBLIC KEY-----…".to_string()),
            audit_sink_url: String::new(),
            pii_safe_logging: true,
            ..SecurityConfig::default()
        };

        // WITHOUT the acknowledgment: the transport gates are fatal.
        let without = behind_proxy
            .validate_production_with(false, true)
            .expect_err("no ack → transport must be required");
        assert!(
            without.iter().any(|e| e.contains("UDB_TLS_REQUIRED")),
            "unset, the TLS gate must still fire, got: {without:?}"
        );

        // WITH the acknowledgment (trusted_transport = true) + durable audit sink
        // (postgres): the whole checklist passes — the deployment boots fail-closed.
        assert!(
            behind_proxy.validate_production_with(true, true).is_ok(),
            "UDB_TRUSTED_TRANSPORT + UDB_AUDIT_SINK=postgres must satisfy validate_production, got: {:?}",
            behind_proxy.validate_production_with(true, true)
        );

        // The ack does NOT paper over non-transport gates: still missing auth +
        // header-scopes-on must fail even with the ack.
        let insecure_auth = SecurityConfig {
            tls_required: false,
            service_identity_required: false,
            mtls_required: false,
            allow_header_scopes: true,
            jwt_public_key: None,
            jwt_jwks_url: None,
            audit_sink_url: String::new(),
            pii_safe_logging: true,
            ..SecurityConfig::default()
        };
        let still = insecure_auth
            .validate_production_with(true, true)
            .expect_err("ack must not satisfy auth/header-scope gates");
        assert!(
            still.iter().any(|e| e.contains("JWT or mTLS"))
                && still.iter().any(|e| e.contains("Header-based scopes")),
            "ack must leave the auth + header-scope gates enforced, got: {still:?}"
        );
    }

    fn hardened_compliance_config() -> SecurityConfig {
        SecurityConfig {
            tls_required: true,
            service_identity_required: true,
            mtls_required: true,
            allow_header_scopes: false,
            audit_sink_url: "https://audit.internal.example/api/events".to_string(),
            pii_safe_logging: true,
            encryption_key_rotation_enabled: true,
            ..SecurityConfig::default()
        }
    }

    #[test]
    fn soc2_profile_accepts_hardened_production_posture() {
        let cfg = hardened_compliance_config();
        assert_eq!(
            cfg.validate_compliance_profile(
                ComplianceProfile::Soc2Type2,
                &ComplianceProfileFacts::default()
            ),
            Ok(())
        );
    }

    /// C12: the encryption-at-rest fact must come from REAL configured keys, not
    /// the `current_encryption_key_id="default"` placeholder that would otherwise
    /// satisfy the PCI/HIPAA encryption-key gate with zero keys.
    #[test]
    fn encryption_fact_reflects_real_keys_not_placeholder() {
        let cfg = hardened_compliance_config();
        // Default config carries the non-empty placeholder key id "default"…
        assert_eq!(cfg.current_encryption_key_id, "default");
        // …but with no real encryption keys the derived fact must be false.
        let facts_no_keys = cfg.compliance_profile_facts(false);
        assert!(!facts_no_keys.encryption_key_source_configured);
        let errors = cfg
            .validate_compliance_profile(ComplianceProfile::PciHipaa, &facts_no_keys)
            .expect_err("PCI/HIPAA must fail with zero encryption keys");
        assert!(
            errors
                .iter()
                .any(|e| e.contains("encryption-at-rest key source"))
        );
        // With real keys the fact flips true.
        assert!(
            cfg.compliance_profile_facts(true)
                .encryption_key_source_configured
        );
    }

    #[test]
    fn iso_profile_requires_encryption_key_source_and_rotation() {
        let mut cfg = hardened_compliance_config();
        cfg.encryption_key_rotation_enabled = false;
        let errors = cfg
            .validate_compliance_profile(
                ComplianceProfile::Iso27001And27017,
                &ComplianceProfileFacts::default(),
            )
            .expect_err("ISO profile must require encryption source and rotation");
        assert!(errors.iter().any(|e| e.contains("key source")));
        assert!(errors.iter().any(|e| e.contains("key rotation")));

        cfg.encryption_key_rotation_enabled = true;
        assert_eq!(
            cfg.validate_compliance_profile(
                ComplianceProfile::Iso27001And27017,
                &ComplianceProfileFacts {
                    encryption_key_source_configured: true,
                    ..ComplianceProfileFacts::default()
                },
            ),
            Ok(())
        );
    }

    #[test]
    fn pci_hipaa_profile_requires_fail_closed_mtls_audit_and_encryption() {
        let mut cfg = hardened_compliance_config();
        cfg.mtls_required = false;
        cfg.encryption_key_rotation_enabled = false;
        let errors = cfg
            .validate_compliance_profile(
                ComplianceProfile::PciHipaa,
                &ComplianceProfileFacts::default(),
            )
            .expect_err("PCI/HIPAA profile must reject missing hardening facts");
        assert!(errors.iter().any(|e| e.contains("key source")));
        assert!(errors.iter().any(|e| e.contains("key rotation")));
        assert!(errors.iter().any(|e| e.contains("mTLS")));
        assert!(errors.iter().any(|e| e.contains("fail-closed")));
        assert!(errors.iter().any(|e| e.contains("durable audit sink")));

        cfg.mtls_required = true;
        cfg.encryption_key_rotation_enabled = true;
        assert_eq!(
            cfg.validate_compliance_profile(
                ComplianceProfile::PciHipaa,
                &ComplianceProfileFacts {
                    encryption_key_source_configured: true,
                    fail_closed_enabled: true,
                    durable_audit_sink_configured: true,
                },
            ),
            Ok(())
        );
    }

    #[test]
    fn security_claims_resolve_scope_string_or_array() {
        let from = |v: serde_json::Value| -> SecurityClaims { serde_json::from_value(v).unwrap() };
        // Array `scopes`.
        assert_eq!(
            from(serde_json::json!({"scopes": ["a", "b"]})).resolved_scopes(),
            vec!["a", "b"]
        );
        // OAuth2 singular space-separated `scope`.
        assert_eq!(
            from(serde_json::json!({"scope": "a b c"})).resolved_scopes(),
            vec!["a", "b", "c"]
        );
        // Comma-separated tolerated.
        assert_eq!(
            from(serde_json::json!({"scope": "a, b"})).resolved_scopes(),
            vec!["a", "b"]
        );
        // Neither → empty.
        assert!(from(serde_json::json!({})).resolved_scopes().is_empty());
        // Array wins when both present.
        assert_eq!(
            from(serde_json::json!({"scopes": ["x"], "scope": "y z"})).resolved_scopes(),
            vec!["x"]
        );
    }

    // ── Signed JWT end-to-end coverage (sign → validate_bearer_token) ───────────
    //
    // These exercise the full `validate_bearer_token` path with a real RS256
    // keypair (generated under `src/runtime/testdata/`), proving signature,
    // `exp`, `nbf`, `iss`, and `aud` enforcement rather than only config wiring.

    /// RS256 keypair used solely for tests. NOT a production secret.
    const TEST_JWT_PRIVATE_PEM: &str = include_str!("testdata/jwt_rs256_private.pem");
    const TEST_JWT_PUBLIC_PEM: &str = include_str!("testdata/jwt_rs256_public.pem");

    fn unix_now() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before unix epoch")
            .as_secs() as i64
    }

    /// Sign `claims` into an RS256 JWT using the test private key.
    /// D4: an erasure receipt verifies with the signing public key, and a
    /// JWS without the receipt `typ` (an access token) is refused.
    #[test]
    fn erasure_receipt_verifies_and_rejects_other_tokens() {
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
        let key = EncodingKey::from_rsa_pem(TEST_JWT_PRIVATE_PEM.as_bytes()).expect("test key");
        let claims = serde_json::json!({"typ": "udb.erasure-receipt.v1", "total_deleted": 3});
        let mut header = Header::new(Algorithm::RS256);
        header.typ = Some(ERASURE_RECEIPT_TYP.to_string());
        let receipt = encode(&header, &claims, &key).expect("sign");
        let verified = verify_erasure_receipt(&receipt, TEST_JWT_PUBLIC_PEM).expect("verifies");
        assert_eq!(verified["total_deleted"], 3);
        let token = sign_rs256(&serde_json::json!({"sub": "u", "exp": 9_999_999_999i64}));
        assert!(verify_erasure_receipt(&token, TEST_JWT_PUBLIC_PEM).is_err());
        let mut tampered = receipt.clone();
        tampered.push('x');
        assert!(verify_erasure_receipt(&tampered, TEST_JWT_PUBLIC_PEM).is_err());
    }

    fn sign_rs256(claims: &serde_json::Value) -> String {
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
        let key = EncodingKey::from_rsa_pem(TEST_JWT_PRIVATE_PEM.as_bytes())
            .expect("load test RSA private key");
        encode(&Header::new(Algorithm::RS256), claims, &key).expect("sign test JWT")
    }

    /// `SecurityConfig` that trusts the test public key, plus any overrides.
    fn jwt_verify_config() -> SecurityConfig {
        SecurityConfig {
            jwt_public_key: Some(TEST_JWT_PUBLIC_PEM.to_string()),
            ..SecurityConfig::default()
        }
    }

    #[test]
    fn jwt_signed_valid_token_round_trips() {
        let now = unix_now();
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "tenant_id": "acme",
            "scopes": ["udb:read", "udb:write"],
            "iat": now,
            "nbf": now - 5,
            "exp": now + 3600,
        }));
        let claims = validate_bearer_token(&jwt_verify_config(), &token)
            .expect("a correctly-signed, unexpired token must validate");
        assert_eq!(claims.sub.as_deref(), Some("user_42"));
        assert_eq!(claims.tenant_id.as_deref(), Some("acme"));
        assert_eq!(claims.resolved_scopes(), vec!["udb:read", "udb:write"]);
    }

    #[test]
    fn jwt_signed_bad_signature_is_rejected() {
        let now = unix_now();
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "exp": now + 3600,
        }));
        // Tamper the signature segment (3rd dot-delimited part) so the body is
        // intact but the RSA signature no longer verifies.
        let mut parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3, "JWT must have header.payload.signature");
        let sig = parts[2];
        // Flip the first signature char to a different base64url char.
        let first = sig.chars().next().unwrap();
        let replacement = if first == 'A' { 'B' } else { 'A' };
        let tampered_sig = format!("{replacement}{}", &sig[1..]);
        parts[2] = &tampered_sig;
        let tampered = parts.join(".");
        let err = validate_bearer_token(&jwt_verify_config(), &tampered)
            .expect_err("a token with a tampered signature must be rejected");
        assert!(
            err.contains("invalid JWT token"),
            "unexpected error for bad signature: {err}"
        );
    }

    #[test]
    fn jwt_signed_expired_token_is_rejected() {
        let now = unix_now();
        // exp well past the default 60s leeway.
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "iat": now - 7200,
            "exp": now - 3600,
        }));
        let err = validate_bearer_token(&jwt_verify_config(), &token)
            .expect_err("an expired token must be rejected");
        assert!(
            err.starts_with(BEARER_EXPIRED_MESSAGE),
            "unexpected error for expired token: {err}"
        );
        // Served refusals of it carry UDB_TOKEN_EXPIRED and stay Unauthenticated.
        let status = bearer_refusal_status("invalid_bearer_token", &err, "invalid bearer token");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            crate::runtime::error_reasons::reason_of(&status).as_deref(),
            Some("UDB_TOKEN_EXPIRED")
        );
    }

    #[test]
    fn bearer_refusals_name_expired_and_revoked_tokens_and_nothing_else() {
        let revoked = bearer_refusal_status(
            "invalid_bearer_token",
            &format!("{BEARER_REVOKED_MESSAGE}: the session ended"),
            "invalid bearer token",
        );
        assert_eq!(revoked.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            crate::runtime::error_reasons::reason_of(&revoked).as_deref(),
            Some("UDB_TOKEN_REVOKED")
        );
        // A bad signature is neither: the generic authentication reason, and
        // the caller's own message.
        let other = bearer_refusal_status(
            "invalid_bearer_token",
            "invalid JWT token: InvalidSignature",
            "invalid bearer token",
        );
        assert_eq!(other.code(), tonic::Code::Unauthenticated);
        assert_eq!(other.message(), "invalid bearer token");
        assert_eq!(
            crate::runtime::error_reasons::reason_of(&other).as_deref(),
            Some("UDB_AUTHENTICATION_FAILED")
        );
    }

    #[test]
    fn delegated_token_ttl_setting_accepts_seconds_and_suffixes() {
        assert_eq!(parse_ttl_setting("3600"), Some(3600));
        assert_eq!(parse_ttl_setting("90m"), Some(5400));
        assert_eq!(parse_ttl_setting(" 24h "), Some(86_400));
        assert_eq!(parse_ttl_setting("2d"), Some(172_800));
        assert_eq!(parse_ttl_setting("45s"), Some(45));
        for bad in ["", "0", "0h", "-5", "h", "1w", "ten"] {
            assert_eq!(parse_ttl_setting(bad), None, "{bad:?}");
        }
        assert_eq!(
            SecurityConfig::default().delegated_token_max_ttl_secs,
            DEFAULT_DELEGATED_TOKEN_MAX_TTL_SECS
        );
    }

    #[test]
    fn a_delegated_token_carries_actor_job_purpose_and_marker() {
        let cfg = SecurityConfig {
            jwt_private_key: Some(TEST_JWT_PRIVATE_PEM.to_string()),
            ..jwt_verify_config()
        };
        let now = unix_now() as u64;
        let (token, exp) = sign_delegated_access_token(
            &cfg,
            "7d1f3c2a-4b5e-4f60-8a71-9b8c7d6e5f40",
            "acme",
            "billing",
            &["udb:read".to_string()],
            "dlg_abc",
            1,
            now,
            600,
            DelegationClaims {
                actor_service_identity: "spiffe://acme/exporter",
                actor_account_id: "0b3c5d7e-1f2a-4b6c-8d9e-0a1b2c3d4e5f",
                job_id: "export-42",
                purpose: "export",
            },
        )
        .expect("sign")
        .expect("a signing key is configured");
        assert_eq!(exp, (now + 600) as i64);
        let claims = validate_bearer_token(&cfg, &token).expect("verifies");
        assert!(claims.is_delegated());
        assert_eq!(claims.delegated, Some(true));
        assert_eq!(claims.job_id.as_deref(), Some("export-42"));
        assert_eq!(claims.purpose.as_deref(), Some("export"));
        assert_eq!(claims.service_identity, None);
        assert_eq!(claims.roles, None);
        assert_eq!(
            claims.auth_method.as_deref(),
            Some(DELEGATED_TOKEN_AUTH_METHOD)
        );
        let act = claims.act.expect("act claim");
        assert_eq!(act.sub.as_deref(), Some("spiffe://acme/exporter"));
        assert_eq!(
            act.account_id.as_deref(),
            Some("0b3c5d7e-1f2a-4b6c-8d9e-0a1b2c3d4e5f")
        );
    }

    #[test]
    fn jwt_signed_not_before_in_future_is_rejected() {
        let now = unix_now();
        // nbf well beyond the default 60s leeway; exp still in the future so only
        // the not-before constraint can fail.
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "nbf": now + 3600,
            "exp": now + 7200,
        }));
        let err = validate_bearer_token(&jwt_verify_config(), &token)
            .expect_err("a token whose nbf is in the future must be rejected");
        assert!(
            err.contains("invalid JWT token"),
            "unexpected error for not-yet-valid token: {err}"
        );
    }

    #[test]
    fn jwt_signed_wrong_issuer_is_rejected() {
        let now = unix_now();
        let cfg = SecurityConfig {
            jwt_issuer: Some("https://issuer.example".into()),
            ..jwt_verify_config()
        };
        // Valid signature & timing, but the issuer claim does not match.
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "iss": "https://evil.example",
            "exp": now + 3600,
        }));
        let err = validate_bearer_token(&cfg, &token)
            .expect_err("a token with the wrong issuer must be rejected");
        assert!(
            err.contains("invalid JWT token"),
            "unexpected error for wrong issuer: {err}"
        );
        // Sanity: the matching issuer is accepted under the same config.
        let good = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "iss": "https://issuer.example",
            "exp": now + 3600,
        }));
        assert!(
            validate_bearer_token(&cfg, &good).is_ok(),
            "the configured issuer must be accepted"
        );
    }

    #[test]
    fn jwt_signed_wrong_audience_is_rejected() {
        let now = unix_now();
        let cfg = SecurityConfig {
            jwt_audience: Some("udb".into()),
            ..jwt_verify_config()
        };
        // Valid signature & timing, but the audience claim does not match.
        let token = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "aud": "some-other-service",
            "exp": now + 3600,
        }));
        let err = validate_bearer_token(&cfg, &token)
            .expect_err("a token with the wrong audience must be rejected");
        assert!(
            err.contains("invalid JWT token"),
            "unexpected error for wrong audience: {err}"
        );
        // Sanity: the matching audience is accepted under the same config.
        let good = sign_rs256(&serde_json::json!({
            "sub": "user_42",
            "aud": "udb",
            "exp": now + 3600,
        }));
        assert!(
            validate_bearer_token(&cfg, &good).is_ok(),
            "the configured audience must be accepted"
        );
    }

    /// Base64url modulus (`n`) of the test RSA public key (`jwt_rs256_public.pem`),
    /// extracted with `openssl rsa -pubin -modulus`. Paired with the standard
    /// exponent `AQAB` (65537) it forms a JWK that verifies tokens signed by
    /// `jwt_rs256_private.pem`.
    const TEST_JWK_N: &str = "pbvbMYOK95BdLQvc4SaGOwUp1MTQzVtSHsy-9Jr8wuMTQCJVVOfuCOjdgCwAf1DrOkO9zqSxUnvIilarUI_EPHiqWZVdESGGNY0TReKg0rp3iDh6SJXBjgXzJEY_wr79IRoG-sE7PN4o2C2L9zdOJ9GQLJBxUo2UFa8Yyy9WGtcBX1p_tYKb42bItRpiT-Nwt3HFGTMxNhNXhWUSwY9mwR4rPGCeT6NxwQg7UAmTQAzJPz4LWECAmsKcdecsH_dEU3Jl8TN35OTbx6KGySW-gIrMfzqK12pkgEBn3Zmw5UdOA9sMgjSfjVN-MTfnIl-8VmuaAsnIEi13Embmw8kpeQ";

    /// Build a single-key JWKS advertising the test key under `kid`.
    fn jwks_with_kid(kid: &str) -> jsonwebtoken::jwk::JwkSet {
        let json = format!(
            r#"{{"keys":[{{"kty":"RSA","use":"sig","alg":"RS256","kid":"{kid}","n":"{TEST_JWK_N}","e":"AQAB"}}]}}"#
        );
        serde_json::from_str(&json).expect("parse test JWKS")
    }

    /// Sign a test JWT carrying an explicit `kid` header (JWKS key selection).
    fn sign_rs256_kid(claims: &serde_json::Value, kid: &str) -> String {
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
        let key = EncodingKey::from_rsa_pem(TEST_JWT_PRIVATE_PEM.as_bytes())
            .expect("load test RSA private key");
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(kid.to_string());
        encode(&header, claims, &key).expect("sign test JWT")
    }

    /// `SecurityConfig` that resolves keys via a (test-overridden) JWKS endpoint
    /// rather than a static public key, so the `kid`-lookup path is exercised.
    fn jwt_jwks_config() -> SecurityConfig {
        SecurityConfig {
            jwt_jwks_url: Some("https://test.local/.well-known/jwks.json".to_string()),
            ..SecurityConfig::default()
        }
    }

    /// Serializes the tests that touch the process-global JWKS state
    /// (`JWT_JWKS_CACHE`, the `TEST_JWKS_OVERRIDE`, and the fetch counter), so one
    /// test's `set_test_jwks` override cannot perturb another's cooldown counting.
    fn jwks_test_guard() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        LOCK.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    #[test]
    fn jwt_jwks_kid_rotation_and_lookup() {
        let _serial = jwks_test_guard();
        let now = unix_now();
        let claims = serde_json::json!({ "sub": "user_42", "exp": now + 3600 });
        let cfg = jwt_jwks_config();

        // The published key set advertises kid "k1": a token signed under k1
        // resolves the right JWK and validates.
        set_test_jwks(Some(jwks_with_kid("k1")));
        let t1 = sign_rs256_kid(&claims, "k1");
        assert!(
            validate_bearer_token(&cfg, &t1).is_ok(),
            "a token whose kid is published in the JWKS must validate"
        );

        // A token whose kid is absent from the JWKS is rejected (no silent
        // fall-through to an arbitrary key).
        let unknown = sign_rs256_kid(&claims, "not-published");
        assert!(
            validate_bearer_token(&cfg, &unknown).is_err(),
            "a token with an unpublished kid must be rejected"
        );

        // Rotate the JWKS to kid "k2": tokens under the new kid validate, and
        // the retired kid is no longer accepted (key rotation is picked up).
        set_test_jwks(Some(jwks_with_kid("k2")));
        let t2 = sign_rs256_kid(&claims, "k2");
        assert!(
            validate_bearer_token(&cfg, &t2).is_ok(),
            "a token signed under the rotated kid must validate"
        );
        assert!(
            validate_bearer_token(&cfg, &t1).is_err(),
            "after rotation, a token under the retired kid must be rejected"
        );

        set_test_jwks(None);
    }

    /// JWKS forced-refresh rate-limit / cooldown (the half that could not be tested
    /// without a fetch-count seam): an attacker replays a FLOOD of RS256 tokens each
    /// carrying a DISTINCT, unpublished `kid`. Every unknown kid sets `refresh=true`
    /// in `jwks_decoding_key`, and failed validations are never cached, so WITHOUT
    /// the `JWKS_MIN_REFRESH_INTERVAL_SECS` cooldown in `cached_jwks` this would
    /// drive one blocking outbound JWKS fetch PER REQUEST — starving the worker pool
    /// and hammering the IdP. With the cooldown, a forced refresh inside the window
    /// serves the cached set and the unknown kid fails cleanly with NO network
    /// round-trip.
    ///
    /// This drives the SAME `validate_bearer_token` path a bearer takes on the data
    /// plane (JWKS mode), priming the real `JWT_JWKS_CACHE` (NOT the `set_test_jwks`
    /// override, which short-circuits before the cooldown). The cache is primed
    /// FRESH, so the fix performs ZERO live fetches across the whole flood.
    ///
    /// Revert-proof: delete the forced-refresh cooldown branch in `cached_jwks` and
    /// each of the FLOOD unknown-kid tokens falls through to `fetch_jwks`, so the
    /// counter delta becomes FLOOD (32) and the `delta <= 1` assertion fails.
    #[test]
    fn jwt_jwks_forced_refresh_is_rate_limited_under_unknown_kid_flood() {
        let _serial = jwks_test_guard();
        // Clear any override a sibling test left set, so `cached_jwks` proceeds to
        // the real cache + cooldown logic under test rather than returning early.
        set_test_jwks(None);

        // JWKS-mode config pointed at a fast-FAILING URL: on the fix path fetch_jwks
        // is never reached; if a regression DID reach it, connection-refused returns
        // immediately, so the reverted test fails fast instead of on a 5s timeout
        // per token.
        let url = "https://127.0.0.1:1/.well-known/jwks.json";
        let cfg = SecurityConfig {
            jwt_jwks_url: Some(url.to_string()),
            ..SecurityConfig::default()
        };

        // Prime the cache FRESH (stamped NOW) advertising one known kid — inside
        // both the TTL and the forced-refresh cooldown, so every unknown-kid token
        // must be served from it with no fetch.
        prime_jwks_cache(url, jwks_with_kid("primed-kid"));

        let now = unix_now();
        let claims = serde_json::json!({ "sub": "flood", "exp": now + 3600 });

        let before = jwks_fetch_count();
        const FLOOD: usize = 32;
        for i in 0..FLOOD {
            let kid = format!("unknown-kid-{i}");
            let token = sign_rs256_kid(&claims, &kid);
            assert!(
                validate_bearer_token(&cfg, &token).is_err(),
                "a token whose kid is absent from the JWKS must never validate"
            );
        }
        let delta = jwks_fetch_count() - before;

        assert!(
            delta <= 1,
            "forced JWKS refresh must be rate-limited to <=1 live fetch per cooldown \
             window, but observed {delta} fetches across {FLOOD} distinct unknown-kid \
             tokens (JWKS_MIN_REFRESH_INTERVAL_SECS cooldown reverted?)"
        );

        // Reset the primed entry so later tests observe a pristine cache.
        if let Some(cache) = JWT_JWKS_CACHE.get()
            && let Ok(mut guard) = cache.lock()
        {
            *guard = None;
        }
    }

    // ── UDB-AUTH-004: API-key data-plane principal reconciliation ──────────────
    //
    // These exercise the fail-closed reconciliation that turns a resolved
    // `x-api-key` principal into the request's authorization identity. They cover
    // the security-critical decisions without the process-global resolver so they
    // stay deterministic under parallel test execution.

    fn api_key_principal_fixture() -> crate::runtime::credential_layer::VerifiedPrincipal {
        crate::runtime::credential_layer::VerifiedPrincipal {
            credential_type: 3,
            subject: "svc-owner-uuid".to_string(),
            service_identity: "acme.partner".to_string(),
            tenant_id: "tenant-1".to_string(),
            project_id: "portal".to_string(),
            scopes: vec!["udb:read".to_string(), "udb:write".to_string()],
            roles: Vec::new(),
            credential_id: "udbk_test".to_string(),
            auth_method: "api_key".to_string(),
            expires_at_unix: 4_102_444_800,
            certificate_identity: None,
            rate_limit_per_minute: 0,
            account_kind: None,
            acr: None,
            purpose: None,
            home_tenant_id: String::new(),
            delegated_actor: None,
        }
    }

    #[test]
    fn api_key_principal_derives_from_record_not_headers() {
        // A valid key with agreeing (or absent) headers yields the record's
        // principal verbatim — scopes come from the record, never from headers.
        let principal = reconcile_api_key_principal(
            Ok(Some(api_key_principal_fixture())),
            true,
            "", // no x-user-id
            "", // no x-tenant-id
            "", // no x-udb-project-id
        )
        .expect("a valid key with no conflicting headers authenticates");
        assert_eq!(principal, api_key_principal_fixture());
    }

    #[test]
    fn api_key_resolver_not_installed_fails_closed() {
        let err = reconcile_api_key_principal(Ok(None), false, "", "", "")
            .expect_err("an unwired resolver must deny, never fail open");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().contains("not available"));
    }

    #[test]
    fn api_key_invalid_or_revoked_fails_closed() {
        // `Ok(None)` is the resolver's signal for unknown/revoked/expired.
        let err = reconcile_api_key_principal(Ok(None), true, "", "", "")
            .expect_err("an invalid/revoked/expired key must be denied");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().contains("invalid, revoked, or expired"));
    }

    #[test]
    fn api_key_store_error_fails_closed_as_unavailable() {
        let err = reconcile_api_key_principal(Err("db down".to_string()), true, "", "", "")
            .expect_err("a key-store error must deny (fail closed), never fall back to headers");
        // UDB-DB-READINESS-001: a store outage is a DEPENDENCY failure (retryable
        // UNAVAILABLE), never UNAUTHENTICATED — a DB outage must not look like a
        // bad credential. Still fail closed.
        assert_eq!(err.code(), tonic::Code::Unavailable);
        // The caller-facing message must not leak the underlying store error.
        assert!(!err.message().contains("db down"));
    }

    #[test]
    fn api_key_rejects_conflicting_user_id_header() {
        let err = reconcile_api_key_principal(
            Ok(Some(api_key_principal_fixture())),
            true,
            "someone-else",
            "",
            "",
        )
        .expect_err("x-user-id that disagrees with the key owner must be denied");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(err.message().contains("x-user-id"));
    }

    #[test]
    fn api_key_rejects_wrong_tenant_and_project_headers() {
        let wrong_tenant = reconcile_api_key_principal(
            Ok(Some(api_key_principal_fixture())),
            true,
            "",
            "tenant-2",
            "",
        )
        .expect_err("a key cannot be used against a different tenant via x-tenant-id");
        assert_eq!(wrong_tenant.code(), tonic::Code::PermissionDenied);
        assert!(wrong_tenant.message().contains("tenant"));

        let wrong_project = reconcile_api_key_principal(
            Ok(Some(api_key_principal_fixture())),
            true,
            "",
            "",
            "other-project",
        )
        .expect_err("a key cannot be used against a different project via x-udb-project-id");
        assert_eq!(wrong_project.code(), tonic::Code::PermissionDenied);
        assert!(wrong_project.message().contains("project"));
    }

    #[test]
    fn api_key_accepts_matching_identity_headers() {
        // A caller MAY echo the record's own identity for audit convenience; a
        // matching header must not be treated as a conflict.
        let principal = reconcile_api_key_principal(
            Ok(Some(api_key_principal_fixture())),
            true,
            "svc-owner-uuid",
            "tenant-1",
            "portal",
        )
        .expect("headers that match the record are accepted");
        assert_eq!(principal.subject, "svc-owner-uuid");
        assert_eq!(principal.scopes, vec!["udb:read", "udb:write"]);
    }

    fn request_with_verified_bearer(
        principal: crate::runtime::credential_layer::VerifiedPrincipal,
    ) -> Request<()> {
        let mut request = Request::new(());
        request.metadata_mut().insert(
            "authorization",
            "Bearer already-verified"
                .parse()
                .expect("authorization metadata"),
        );
        request
            .extensions_mut()
            .insert(crate::runtime::credential_layer::PreresolvedCredentials {
                bearer: Some(Ok(principal)),
                ..Default::default()
            });
        request
    }

    fn bearer_principal_fixture() -> crate::runtime::credential_layer::VerifiedPrincipal {
        crate::runtime::credential_layer::VerifiedPrincipal {
            credential_type: 1,
            subject: "user-a".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            scopes: vec!["udb:read".to_string()],
            credential_id: "jwt-a".to_string(),
            auth_method: "password".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn verified_bearer_headers_are_echo_only_and_cannot_widen_scopes() {
        let mut request = request_with_verified_bearer(bearer_principal_fixture());
        request
            .metadata_mut()
            .insert("x-user-id", "user-a".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-tenant-id", "tenant-a".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-udb-project-id", "project-a".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-scopes", "udb:admin".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-service-identity", "caller-controlled".parse().unwrap());

        let context = security_from_request(&request).expect("matching echoes are accepted");
        assert_eq!(context.user_id, "user-a");
        assert_eq!(context.tenant_id, "tenant-a");
        assert_eq!(context.project_id, "project-a");
        assert_eq!(context.scopes, vec!["udb:read"]);
        assert_eq!(context.service_identity, "unknown");
        assert_eq!(context.credential_type, 1);
        assert_eq!(context.credential_id, "jwt-a");
        assert_eq!(context.auth_method, "password");

        let audit = AuditLogEntry::new(
            &context,
            "select",
            "acme.data.v1.Invoice",
            serde_json::json!({"invoice_id": "inv-1"}),
        );
        assert_eq!(audit.credential_type, 1);
        assert_eq!(audit.credential_id, "jwt-a");
        assert_eq!(audit.auth_method, "password");
        assert_eq!(audit.service_identity, "unknown");

        let safe = context.log_safe();
        assert_eq!(safe.credential_type, 1);
        assert_eq!(safe.credential_id, "jwt-a");
        assert_eq!(safe.auth_method, "password");
    }

    #[test]
    fn verified_bearer_purpose_claim_survives_the_served_path() {
        // The token's signed purpose rides the verified principal into the
        // context and counts as verified; a header cannot override it.
        let mut principal = bearer_principal_fixture();
        principal.purpose = Some("audit".to_string());
        let mut request = request_with_verified_bearer(principal);
        request
            .metadata_mut()
            .insert("x-purpose", "export".parse().unwrap());
        let context = security_from_request(&request).expect("verified bearer");
        assert_eq!(context.purpose, "audit");
        assert!(context.purpose_verified);
        assert!(privileged_purpose(&context));
        assert!(may_read_protected_columns(&context));

        // Without a purpose claim the header purpose is recorded but stays
        // unverified, so it unlocks nothing.
        let mut request = request_with_verified_bearer(bearer_principal_fixture());
        request
            .metadata_mut()
            .insert("x-purpose", "export".parse().unwrap());
        let context = security_from_request(&request).expect("verified bearer");
        assert_eq!(context.purpose, "export");
        assert!(!context.purpose_verified);
        assert!(!privileged_purpose(&context));
        assert!(!may_read_protected_columns(&context));
    }

    /// The audit sink client does not follow redirects: a sink answering 302
    /// is a failed delivery, never a silent hop to another host (or down to
    /// http://). A 2xx answer is a delivery.
    #[cfg(feature = "http-client")]
    #[tokio::test]
    async fn audit_sink_refuses_redirects_and_reports_non_success() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        async fn one_shot_sink(response: &'static str) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback sink");
            let address = listener.local_addr().expect("sink address");
            tokio::spawn(async move {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buffer = vec![0u8; 16 * 1024];
                    let _ = socket.read(&mut buffer).await;
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
            format!("http://{address}/audit")
        }
        let entry = || {
            AuditLogEntry::new(
                &SecurityContext::default(),
                "select",
                "acme.data.v1.Invoice",
                serde_json::json!({}),
            )
        };

        let redirecting = SecurityConfig {
            audit_sink_url: one_shot_sink(
                "HTTP/1.1 302 Found\r\nLocation: http://192.0.2.1/elsewhere\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await,
            ..SecurityConfig::default()
        };
        let error = send_audit_log(&redirecting, entry())
            .await
            .expect_err("a redirect is not a delivery");
        assert!(error.contains("302"), "{error}");

        let accepting = SecurityConfig {
            audit_sink_url: one_shot_sink(
                "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await,
            ..SecurityConfig::default()
        };
        send_audit_log(&accepting, entry())
            .await
            .expect("a 2xx answer is a delivery");
    }

    #[test]
    fn verified_principal_carries_the_signed_purpose_claim() {
        let claims = SecurityClaims {
            sub: Some("user-a".to_string()),
            tenant_id: Some("tenant-a".to_string()),
            purpose: Some("verification".to_string()),
            ..Default::default()
        };
        let principal =
            crate::runtime::credential_layer::VerifiedPrincipal::from_verified_bearer_claims(
                &claims,
            );
        assert_eq!(principal.purpose.as_deref(), Some("verification"));
        assert_eq!(
            claims_from_verified_principal(&principal)
                .purpose
                .as_deref(),
            Some("verification")
        );
        let blank = SecurityClaims {
            purpose: Some("  ".to_string()),
            ..claims
        };
        assert_eq!(
            crate::runtime::credential_layer::VerifiedPrincipal::from_verified_bearer_claims(
                &blank
            )
            .purpose,
            None
        );
    }

    #[test]
    fn verified_bearer_rejects_subject_tenant_and_project_header_mismatches() {
        for (header, value) in [
            ("x-user-id", "user-b"),
            ("x-tenant-id", "tenant-b"),
            ("x-udb-project-id", "project-b"),
        ] {
            let mut request = request_with_verified_bearer(bearer_principal_fixture());
            request
                .metadata_mut()
                .insert(header, value.parse().unwrap());
            let error = security_from_request(&request)
                .expect_err("identity metadata may only echo verified bearer claims");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{header}");
        }
    }

    #[test]
    fn verified_bearer_missing_tenant_claim_fails_closed_even_with_header() {
        let mut principal = bearer_principal_fixture();
        principal.tenant_id.clear();
        let mut request = request_with_verified_bearer(principal);
        request
            .metadata_mut()
            .insert("x-tenant-id", "tenant-a".parse().unwrap());
        let error = security_from_request(&request)
            .expect_err("a caller header must not supply a missing tenant claim");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("tenant_id claim"));
    }

    #[test]
    fn verified_bearer_cannot_hide_an_unbound_presented_certificate() {
        let mut request = request_with_verified_bearer(bearer_principal_fixture());
        request
            .extensions_mut()
            .insert(crate::runtime::credential_layer::PreresolvedCredentials {
                bearer: Some(Ok(bearer_principal_fixture())),
                certificate_present: true,
                certificate_identity: Some("spiffe://test.udb/unbound".to_string()),
                certificate_principal: None,
                ..Default::default()
            });

        let error = security_from_request(&request)
            .expect_err("a presented unbound certificate must fail credential composition");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("certificate binding"));
    }

    #[test]
    fn certificate_composition_requires_exact_service_tenant_and_project_lineage() {
        let binding = crate::runtime::credential_layer::VerifiedPrincipal {
            service_identity: "spiffe://test.udb/workload".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            ..Default::default()
        };
        enforce_certificate_credential_composition(
            &binding,
            "spiffe://test.udb/workload",
            "tenant-a",
            "project-a",
        )
        .expect("matching credential lineage composes");
        for (identity, tenant, project) in [
            ("spiffe://test.udb/other", "tenant-a", "project-a"),
            ("spiffe://test.udb/workload", "tenant-b", "project-a"),
            ("spiffe://test.udb/workload", "tenant-a", "project-b"),
        ] {
            let error =
                enforce_certificate_credential_composition(&binding, identity, tenant, project)
                    .expect_err("spliced certificate/application credentials must be denied");
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
    }

    #[test]
    fn a_person_bearer_needs_a_binding_that_may_forward_it() {
        use crate::runtime::credential_layer::VerifiedPrincipal;
        let binding = |scopes: &[&str]| VerifiedPrincipal {
            service_identity: "spiffe://test.udb/api".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            scopes: scopes.iter().map(|scope| (*scope).to_string()).collect(),
            ..Default::default()
        };
        let forwarding = binding(&["udb:read", FORWARD_PERSON_BEARER_SCOPE]);
        let person = VerifiedPrincipal {
            credential_type: 1,
            subject: "person-1".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            auth_method: "password".to_string(),
            ..Default::default()
        };
        enforce_certificate_matches_credential(&forwarding, &person)
            .expect("an approved service forwards a person's bearer");

        let refused = enforce_certificate_matches_credential(&binding(&["udb:read"]), &person)
            .expect_err("without the scope the pair is refused");
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        assert!(refused.message().contains(FORWARD_PERSON_BEARER_SCOPE));

        // The scope is about people only: it opens nothing across tenants or
        // projects, and nothing for another service's credential.
        let other = |change: &dyn Fn(&mut VerifiedPrincipal)| {
            let mut credential = person.clone();
            change(&mut credential);
            enforce_certificate_matches_credential(&forwarding, &credential)
        };
        assert!(other(&|c| c.tenant_id = "tenant-b".to_string()).is_err());
        assert!(other(&|c| c.project_id = "project-b".to_string()).is_err());
        assert!(other(&|c| c.service_identity = "spiffe://test.udb/other".to_string()).is_err());
        assert!(
            other(&|c| {
                c.account_kind = Some(
                    crate::proto::udb::core::authn::entity::v1::AccountKind::ServiceAccount as i32,
                )
            })
            .is_err()
        );
        assert!(other(&|c| c.auth_method = "api_key".to_string()).is_err());
    }

    #[test]
    fn a_delegated_job_token_composes_only_with_the_acting_services_certificate() {
        use crate::runtime::credential_layer::VerifiedPrincipal;
        let binding = VerifiedPrincipal {
            service_identity: "spiffe://test.udb/worker".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            // Forwarding people must not open somebody else's delegation.
            scopes: vec![FORWARD_PERSON_BEARER_SCOPE.to_string()],
            ..Default::default()
        };
        let job = |actor: &str| VerifiedPrincipal {
            subject: "person-1".to_string(),
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            delegated_actor: Some(actor.to_string()),
            ..Default::default()
        };
        enforce_certificate_matches_credential(&binding, &job("spiffe://test.udb/worker"))
            .expect("the acting service uses its own certificate");
        for actor in ["spiffe://test.udb/other", ""] {
            assert!(enforce_certificate_matches_credential(&binding, &job(actor)).is_err());
        }
        let unnamed = VerifiedPrincipal {
            service_identity: String::new(),
            ..binding.clone()
        };
        assert!(enforce_certificate_matches_credential(&unnamed, &job("")).is_err());
    }

    #[test]
    fn a_resolved_bearer_keeps_what_its_certificate_is_checked_against() {
        use crate::runtime::credential_layer::VerifiedPrincipal;
        let membership = VerifiedPrincipal::from_verified_bearer_claims(&SecurityClaims {
            sub: Some("svc-1".to_string()),
            service_identity: Some("spiffe://test.udb/worker".to_string()),
            tenant_id: Some("target-tenant".to_string()),
            project_id: Some("target-project".to_string()),
            home_tenant_id: Some("home-tenant".to_string()),
            ..Default::default()
        });
        let binding = VerifiedPrincipal {
            service_identity: "spiffe://test.udb/worker".to_string(),
            tenant_id: "home-tenant".to_string(),
            project_id: "home-project".to_string(),
            ..Default::default()
        };
        enforce_certificate_matches_credential(&binding, &membership)
            .expect("a membership token composes with its home binding");

        let job = VerifiedPrincipal::from_verified_bearer_claims(&SecurityClaims {
            sub: Some("person-1".to_string()),
            act: Some(ActorClaim {
                sub: Some("spiffe://test.udb/worker".to_string()),
                account_id: None,
            }),
            ..Default::default()
        });
        assert_eq!(
            job.delegated_actor.as_deref(),
            Some("spiffe://test.udb/worker")
        );
    }

    #[test]
    fn certificate_composition_with_a_membership_token_binds_the_home_tenant() {
        let binding = crate::runtime::credential_layer::VerifiedPrincipal {
            service_identity: "spiffe://test.udb/workload".to_string(),
            tenant_id: "home-tenant".to_string(),
            project_id: "home-project".to_string(),
            ..Default::default()
        };
        // A membership token acts in the target tenant/project; its
        // certificate binding belongs to the home tenant.
        enforce_certificate_credential_composition_for_home(
            &binding,
            "spiffe://test.udb/workload",
            "target-tenant",
            "target-project",
            "home-tenant",
        )
        .expect("home-tenant binding composes with a membership token");
        for (identity, home) in [
            ("spiffe://test.udb/other", "home-tenant"),
            ("spiffe://test.udb/workload", "third-tenant"),
        ] {
            let error = enforce_certificate_credential_composition_for_home(
                &binding,
                identity,
                "target-tenant",
                "target-project",
                home,
            )
            .expect_err("a membership token from another lineage must not compose");
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
        // Without a home tenant the strict target comparison still applies.
        assert!(
            enforce_certificate_credential_composition_for_home(
                &binding,
                "spiffe://test.udb/workload",
                "target-tenant",
                "target-project",
                "",
            )
            .is_err()
        );
    }
}
