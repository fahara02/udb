//! Native `VaultService` (master-plan 9.1, flagship) — secrets management built
//! into the broker.
//!
//! Mirrors `tenant_service`/`lock_service`: proto-driven, no in-memory store, no
//! hand-mapped schema. Three engines share ONE crypto stack — the broker
//! AES-256-GCM-SIV envelope reused from [`crate::runtime::encryption`] via
//! [`DataBrokerRuntime::encrypt_secret_at_rest`] /
//! [`DataBrokerRuntime::decrypt_secret_at_rest`]:
//!
//!   * KV      — versioned, envelope-encrypted secrets at hierarchical paths
//!               (`tenant/<t>/app/<path>`), with compare-and-swap, soft delete +
//!               undelete (restore), and crypto-shred destroy.
//!   * Transit — encrypt/decrypt (+ batch encrypt/decrypt)/sign/verify/hmac by
//!               key NAME (+ envelope
//!               generate-data-key/rewrap and, for ed25519 signing keys,
//!               get-transit-public-key); private key material is never exported
//!               (only the ed25519 PUBLIC key is); versioned keys with an
//!               ACTIVE/VERIFYING rotation overlap modelled on the auth-service
//!               signing-key registry.
//!   * Seal    — every handler checks the seal state FIRST and fails closed
//!               (`failed_precondition`) when the master key is unavailable;
//!               `SealStatus` reports the state.
//!
//! Envelope encryption: the secret VALUE (and each transit operation's payload)
//! is sealed under a random per-secret / per-key data-encryption key (DEK) with
//! the SAME `aes_gcm_siv` primitive `encryption.rs` uses; the DEK is itself
//! wrapped by the master key-encryption key (KEK) via `encrypt_secret_at_rest`.
//! Only ciphertext is stored. Every secret-bearing type carries a redacting
//! `Debug` from day one (mirroring `encryption.rs::RedactedKeyVersions`).
//!
//! Doctrine: tenant is taken from the VERIFIED claim (cross-tenant request
//! bodies are rejected by `validate_request_tenant`); per-RPC authorization is
//! enforced by the `method_security` tower from each RPC's
//! `endpoint_security.decision_resource` (the same casbin decision engine
//! `auth_service::decide_action_native` consults) before the handler runs; the
//! sensitive reads (`GetSecret`, `Decrypt`) are audited via the outbox
//! compliance envelope.
//!
//! Module layout (no god file): [`config`] the statics + audit topics + the
//! lease-reaper cadence, [`errors`] the typed statuses + field-violation helpers,
//! [`crypto`] the ISOLATED crypto stack (DEK wrap/seal/open, HMAC, envelope
//! parse, algorithm allow-list) + the redacting secret-bearing types, [`model`]
//! the durable-row DTOs + JSON decoders + version selectors, [`store`] the
//! neutral-IR read/record builders, [`dynamic`] the dynamic DB-credential engine
//! helpers, [`events`] the audit emit, [`workers`] the leader-elected lease
//! reaper, [`handlers`] the twenty RPCs — `mod.rs` keeps only the struct, the
//! builders/require-guard/seal-gate/read helpers, and one-line trait delegators.

use std::sync::Arc;

use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::metrics::{MetricsRecorder, NoopMetrics};
use crate::proto::udb::core::vault::services::v1 as vault_pb;
use crate::proto::udb::core::vault::services::v1::vault_service_server::VaultService;
use crate::runtime::DataBrokerRuntime;
use crate::runtime::catalog::{CatalogManager, DEFAULT_PROJECT_ID};
use crate::runtime::channels::ChannelManager;

pub use crate::proto::udb::core::vault::services::v1::vault_service_server::VaultServiceServer;

use super::DataBrokerService;

mod config;
mod crypto;
mod dynamic;
mod errors;
mod events;
mod handlers;
mod lifecycle;
mod listings;
#[cfg(test)]
mod listings_live;
mod model;
mod oauth;
pub(crate) mod path_rules;
#[cfg(test)]
mod project_store_live;
mod quota;
mod store;
#[cfg(test)]
mod tests;
mod workers;

use config::{SEAL_PROBE, VAULT_MASTER_KEY_UNAVAILABLE_MESSAGE, VAULT_RUNTIME_REQUIRED_MESSAGE};
use errors::{vault_capability_status, vault_master_key_unavailable_status};
use model::{
    StoredSecret, StoredTransitKey, stored_secret_from_json, stored_transit_key_from_json,
};
use store::{secret_path_read, transit_key_read};

// Re-exported at the module root for `serve()`, which spawns the leader-elected
// Vault DB-credential lease reaper and reads the env-resolved cadence/batch knobs.
// The byte-stable `VAULT_DB_LEASE_REAPER_BATCH` default stays in `config` (its
// only readers are that module and the unit tests); callers outside the module
// take the env-governed `vault_db_lease_reaper_batch()`. The `serve()`
// spawn in `service/mod.rs` already passes `vault_db_lease_reaper_batch()` (env
// `UDB_VAULT_DB_LEASE_REAPER_BATCH`), and the reaper body in `workers.rs` clamps
// against the same knob — so the batch size is fully wired through, not inert.
pub use config::{vault_db_lease_reaper_batch, vault_db_lease_reaper_interval};
pub use workers::run_vault_db_lease_reaper_once;

/// Postgres-backed `VaultService` handler.
#[derive(Clone)]
pub struct VaultServiceImpl {
    /// Runtime handle for the master-key envelope (KEK wrap/unwrap) and typed
    /// native-entity dispatch.
    pub(crate) runtime: Option<Arc<DataBrokerRuntime>>,
    /// Live project registry. Raw-SQL paths must resolve an explicitly active
    /// project instead of inheriting the catalog's unknown-project fallback.
    pub(crate) catalog: Option<Arc<CatalogManager>>,
    /// Configured outbox relation; `None` disables event emission (best-effort).
    pub(crate) outbox_relation: Option<String>,
    /// Shared per-tenant fair-admission manager (same one the data plane uses).
    pub(crate) channels: Option<ChannelManager>,
    pub(crate) metrics: Arc<dyn MetricsRecorder>,
    /// The live policy set, for the rules about single names ([`path_rules`]).
    pub(crate) authz_snapshot: Option<Arc<arc_swap::ArcSwap<crate::runtime::authz::AuthzSnapshot>>>,
    /// Test-only seal override. `Some(true)` forces SEALED (exercise the
    /// fail-closed gate); `Some(false)` forces UNSEALED (exercise the
    /// cross-tenant guard without a configured master key); `None` in production
    /// probes the real master KEK. Never set by `build_vault_service`.
    pub(crate) seal_override: Option<bool>,
}

impl VaultServiceImpl {
    pub fn new() -> Self {
        Self {
            runtime: None,
            catalog: None,
            outbox_relation: None,
            authz_snapshot: None,
            channels: None,
            metrics: Arc::new(NoopMetrics),
            seal_override: None,
        }
    }

    pub(crate) fn with_runtime(mut self, runtime: Option<Arc<DataBrokerRuntime>>) -> Self {
        self.runtime = runtime;
        self
    }

    pub(crate) fn with_authz_snapshot(
        mut self,
        snapshot: Option<Arc<arc_swap::ArcSwap<crate::runtime::authz::AuthzSnapshot>>>,
    ) -> Self {
        self.authz_snapshot = snapshot;
        self
    }

    pub(crate) fn with_catalog(mut self, catalog: Option<Arc<CatalogManager>>) -> Self {
        self.catalog = catalog;
        self
    }

    pub(crate) fn with_outbox(mut self, relation: Option<String>) -> Self {
        self.outbox_relation = relation;
        self
    }

    pub(crate) fn with_channels(mut self, channels: Option<ChannelManager>) -> Self {
        self.channels = channels;
        self
    }

    pub(crate) fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_seal_override(mut self, sealed: bool) -> Self {
        self.seal_override = Some(sealed);
        self
    }

    /// Vault state is durable-only: fail closed when no runtime dispatch exists.
    pub(crate) fn require_runtime(&self) -> Result<&DataBrokerRuntime, Status> {
        self.runtime.as_deref().ok_or_else(|| {
            vault_capability_status(
                "native_entity_dispatch",
                "runtime_native_entity_dispatch",
                VAULT_RUNTIME_REQUIRED_MESSAGE,
            )
        })
    }

    /// The SEAL GATE. Every operating handler calls this FIRST: a sealed vault
    /// (master key unavailable) refuses to serve — never degrade to plaintext.
    /// In production this probes the real master KEK via `encrypt_secret_at_rest`
    /// (which fails closed when `fail_closed_mode` is on and no key is set). The
    /// test override short-circuits the probe.
    pub(crate) fn check_seal(&self) -> Result<(), Status> {
        match self.seal_override {
            Some(true) => {
                return Err(vault_master_key_unavailable_status(
                    VAULT_MASTER_KEY_UNAVAILABLE_MESSAGE,
                ));
            }
            Some(false) => return Ok(()),
            None => {}
        }
        let runtime = self.runtime.as_deref().ok_or_else(|| {
            vault_master_key_unavailable_status("vault is sealed: no runtime / master key wired")
        })?;
        let probe = runtime.encrypt_secret_at_rest(SEAL_PROBE).map_err(|err| {
            vault_master_key_unavailable_status(format!(
                "vault is sealed: master key unavailable ({err})"
            ))
        })?;
        // A dev passthrough returns the plaintext probe unchanged (no `udb-aead:`
        // envelope), meaning DEKs would be stored in the clear. Vault is a secrets
        // engine, so a real KEK is mandatory in every served posture; there is no
        // opt-in environment switch that can silently turn plaintext wrapping on.
        let has_real_kek = probe != SEAL_PROBE && probe.starts_with("udb-aead:");
        if !has_real_kek {
            return Err(vault_master_key_unavailable_status(
                "vault is sealed: a real master KEK is required but none is configured — set \
                 UDB_ENCRYPTION_KEY / a Vault KEK to unseal",
            ));
        }
        Ok(())
    }

    /// Whether the vault is currently sealed (for `SealStatus`).
    pub(crate) fn is_sealed(&self) -> bool {
        self.check_seal().is_err()
    }

    /// Whether a REAL master KEK is configured (vs the dev passthrough where
    /// `encrypt_secret_at_rest` returns the cleartext unchanged). Used by
    /// `SealStatus` to report honest posture.
    pub(crate) fn kek_configured(&self) -> bool {
        if self.seal_override.is_some() {
            return false;
        }
        match self.runtime.as_deref() {
            Some(runtime) => runtime
                .encrypt_secret_at_rest(SEAL_PROBE)
                .map(|env| env.starts_with("udb-aead:"))
                .unwrap_or(false),
            None => false,
        }
    }

    /// Resolve and pin one active project's Postgres Vault store. The returned
    /// context carries the selected physical instance so subsequent typed-native
    /// calls cannot re-run weighted selection and drift away from the raw SQL.
    pub(crate) fn resolve_project_store(
        &self,
        mut context: crate::RequestContext,
        write: bool,
        operation: &str,
    ) -> Result<(crate::RequestContext, PgPool), Status> {
        context.project_id = match context.project_id.trim() {
            "" => DEFAULT_PROJECT_ID.to_string(),
            project_id => project_id.to_string(),
        };
        // Preserve the service's primary capability ordering: a missing runtime
        // is the first actionable setup failure. The catalog validation below
        // still fails closed before any project store is selected or touched.
        let runtime = self.require_runtime()?;
        let catalog = self.catalog.as_deref().ok_or_else(|| {
            vault_capability_status(
                operation,
                "active_project_catalog",
                "vault direct-store operation requires the live project catalog",
            )
        })?;
        if !catalog
            .active_project_ids()
            .iter()
            .any(|active| active == &context.project_id)
        {
            return Err(vault_capability_status(
                operation,
                "active_project_catalog",
                format!(
                    "vault project '{}' has no ACTIVE catalog, and another project's is never used for it: run `udb up`, or `udb catalog bootstrap --project <id>`",
                    context.project_id
                ),
            ));
        }
        let (pool, instance) =
            runtime.native_store_postgres_binding_for_service("vault", write, &context)?;
        context.target_backend = "postgres".to_string();
        context.target_instance = instance.unwrap_or_default();
        Ok((context, pool))
    }

    /// All durable secret versions for one path (bounded scan).
    pub(crate) async fn read_secret_versions(
        &self,
        runtime: &DataBrokerRuntime,
        context: &crate::RequestContext,
        tenant_id: &str,
        secret_path: &str,
    ) -> Result<Vec<StoredSecret>, Status> {
        let rows = runtime
            .native_entity_read_for_service(
                "vault",
                context,
                secret_path_read(tenant_id, secret_path),
            )
            .await?;
        Ok(rows.iter().map(stored_secret_from_json).collect())
    }

    /// All durable transit-key versions for one key name (bounded scan).
    pub(crate) async fn read_transit_versions(
        &self,
        runtime: &DataBrokerRuntime,
        context: &crate::RequestContext,
        tenant_id: &str,
        key_name: &str,
    ) -> Result<Vec<StoredTransitKey>, Status> {
        let rows = runtime
            .native_entity_read_for_service("vault", context, transit_key_read(tenant_id, key_name))
            .await?;
        Ok(rows.iter().map(stored_transit_key_from_json).collect())
    }
}

impl Default for VaultServiceImpl {
    fn default() -> Self {
        Self::new()
    }
}

#[tonic::async_trait]
impl VaultService for VaultServiceImpl {
    // ── KV engine ─────────────────────────────────────────────────────────────

    async fn put_secret(
        &self,
        request: Request<vault_pb::PutSecretRequest>,
    ) -> Result<Response<vault_pb::PutSecretResponse>, Status> {
        handlers::put_secret(self, request).await
    }

    async fn get_secret(
        &self,
        request: Request<vault_pb::GetSecretRequest>,
    ) -> Result<Response<vault_pb::GetSecretResponse>, Status> {
        handlers::get_secret(self, request).await
    }

    async fn lease_o_auth_token(
        &self,
        request: Request<vault_pb::LeaseOAuthTokenRequest>,
    ) -> Result<Response<vault_pb::LeaseOAuthTokenResponse>, Status> {
        oauth::lease_oauth_token(self, request).await
    }

    async fn list_secrets(
        &self,
        request: Request<vault_pb::ListSecretsRequest>,
    ) -> Result<Response<vault_pb::ListSecretsResponse>, Status> {
        handlers::list_secrets(self, request).await
    }

    async fn delete_secret(
        &self,
        request: Request<vault_pb::DeleteSecretRequest>,
    ) -> Result<Response<vault_pb::DeleteSecretResponse>, Status> {
        handlers::delete_secret(self, request).await
    }

    async fn undelete_secret(
        &self,
        request: Request<vault_pb::UndeleteSecretRequest>,
    ) -> Result<Response<vault_pb::UndeleteSecretResponse>, Status> {
        handlers::undelete_secret(self, request).await
    }

    async fn destroy_secret(
        &self,
        request: Request<vault_pb::DestroySecretRequest>,
    ) -> Result<Response<vault_pb::DestroySecretResponse>, Status> {
        handlers::destroy_secret(self, request).await
    }

    // ── Transit engine ────────────────────────────────────────────────────────

    async fn create_transit_key(
        &self,
        request: Request<vault_pb::CreateTransitKeyRequest>,
    ) -> Result<Response<vault_pb::CreateTransitKeyResponse>, Status> {
        handlers::create_transit_key(self, request).await
    }

    async fn rotate_transit_key(
        &self,
        request: Request<vault_pb::RotateTransitKeyRequest>,
    ) -> Result<Response<vault_pb::RotateTransitKeyResponse>, Status> {
        handlers::rotate_transit_key(self, request).await
    }

    async fn encrypt(
        &self,
        request: Request<vault_pb::EncryptRequest>,
    ) -> Result<Response<vault_pb::EncryptResponse>, Status> {
        handlers::encrypt(self, request).await
    }

    async fn decrypt(
        &self,
        request: Request<vault_pb::DecryptRequest>,
    ) -> Result<Response<vault_pb::DecryptResponse>, Status> {
        handlers::decrypt(self, request).await
    }

    async fn list_transit_keys(
        &self,
        request: Request<vault_pb::ListTransitKeysRequest>,
    ) -> Result<Response<vault_pb::ListTransitKeysResponse>, Status> {
        listings::list_transit_keys(self, request).await
    }

    async fn list_secret_versions(
        &self,
        request: Request<vault_pb::ListSecretVersionsRequest>,
    ) -> Result<Response<vault_pb::ListSecretVersionsResponse>, Status> {
        listings::list_secret_versions(self, request).await
    }

    async fn list_database_credentials(
        &self,
        request: Request<vault_pb::ListDatabaseCredentialsRequest>,
    ) -> Result<Response<vault_pb::ListDatabaseCredentialsResponse>, Status> {
        listings::list_database_credentials(self, request).await
    }

    async fn batch_encrypt(
        &self,
        request: Request<vault_pb::BatchEncryptRequest>,
    ) -> Result<Response<vault_pb::BatchEncryptResponse>, Status> {
        handlers::batch_encrypt(self, request).await
    }

    async fn batch_decrypt(
        &self,
        request: Request<vault_pb::BatchDecryptRequest>,
    ) -> Result<Response<vault_pb::BatchDecryptResponse>, Status> {
        handlers::batch_decrypt(self, request).await
    }

    async fn generate_data_key(
        &self,
        request: Request<vault_pb::GenerateDataKeyRequest>,
    ) -> Result<Response<vault_pb::GenerateDataKeyResponse>, Status> {
        handlers::generate_data_key(self, request).await
    }

    async fn rewrap(
        &self,
        request: Request<vault_pb::RewrapRequest>,
    ) -> Result<Response<vault_pb::RewrapResponse>, Status> {
        handlers::rewrap(self, request).await
    }

    async fn get_transit_key(
        &self,
        request: Request<vault_pb::GetTransitKeyRequest>,
    ) -> Result<Response<vault_pb::GetTransitKeyResponse>, Status> {
        handlers::get_transit_key(self, request).await
    }

    async fn get_transit_public_key(
        &self,
        request: Request<vault_pb::GetTransitPublicKeyRequest>,
    ) -> Result<Response<vault_pb::GetTransitPublicKeyResponse>, Status> {
        handlers::get_transit_public_key(self, request).await
    }

    async fn sign(
        &self,
        request: Request<vault_pb::SignRequest>,
    ) -> Result<Response<vault_pb::SignResponse>, Status> {
        handlers::sign(self, request).await
    }

    async fn verify(
        &self,
        request: Request<vault_pb::VerifyRequest>,
    ) -> Result<Response<vault_pb::VerifyResponse>, Status> {
        handlers::verify(self, request).await
    }

    async fn hmac(
        &self,
        request: Request<vault_pb::HmacRequest>,
    ) -> Result<Response<vault_pb::HmacResponse>, Status> {
        handlers::hmac(self, request).await
    }

    // ── Seal engine ─────────────────────────────────────────────────────────

    async fn seal_status(
        &self,
        request: Request<vault_pb::SealStatusRequest>,
    ) -> Result<Response<vault_pb::SealStatusResponse>, Status> {
        handlers::seal_status(self, request).await
    }

    // ── Dynamic database credentials ─────────────────────────────────────────

    async fn generate_database_credentials(
        &self,
        request: Request<vault_pb::GenerateDatabaseCredentialsRequest>,
    ) -> Result<Response<vault_pb::GenerateDatabaseCredentialsResponse>, Status> {
        lifecycle::generate_database_credentials(self, request).await
    }

    async fn revoke_database_credentials(
        &self,
        request: Request<vault_pb::RevokeDatabaseCredentialsRequest>,
    ) -> Result<Response<vault_pb::RevokeDatabaseCredentialsResponse>, Status> {
        lifecycle::revoke_database_credentials(self, request).await
    }

    async fn emergency_revoke_database_credentials(
        &self,
        request: Request<vault_pb::EmergencyRevokeDatabaseCredentialsRequest>,
    ) -> Result<Response<vault_pb::EmergencyRevokeDatabaseCredentialsResponse>, Status> {
        lifecycle::emergency_revoke_database_credentials(self, request).await
    }
}

impl DataBrokerService {
    /// Build the native `VaultService`, wired to the runtime's project-aware
    /// Postgres authority resolver, live catalog, master-key envelope, and shared
    /// outbox. No default/startup pool is captured: every durable RPC resolves
    /// and pins its active project's write authority at request time.
    pub(crate) fn build_vault_service(&self) -> VaultServiceImpl {
        let runtime = self.runtime.load_full();
        let outbox = runtime.config().cdc.outbox_relation();
        let channels = Some(runtime.channels().clone());
        VaultServiceImpl::new()
            .with_runtime(Some(runtime))
            .with_catalog(Some(self.catalog.clone()))
            .with_authz_snapshot(Some(self.authz_snapshot()))
            .with_outbox(Some(outbox))
            .with_channels(channels)
            .with_metrics(self.metrics.clone())
    }
}
