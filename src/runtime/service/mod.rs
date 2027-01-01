#![allow(clippy::result_large_err)]

use std::fs;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_stream::{Stream, StreamExt as _};
use tonic::transport::{Certificate, Identity, ServerTlsConfig};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::ast::ProtoSchema;
use crate::cdc::{CdcEngine, CdcRedactionMode};
use crate::engine::FsmState;
use crate::generation::CatalogManifest;
use crate::lifecycle::run_startup_lifecycle;
use crate::metrics::{MetricsRecorder, NoopMetrics, PrometheusMetrics};
use crate::proto::data_broker_server::{DataBroker, DataBrokerServer};
use crate::proto::{
    AdminAuditLogRecord, AdminAuditLogRequest, AdminAuditLogResponse, AdminAuditVerifyRequest,
    AdminAuditVerifyResponse, AdminBackendSummary, AdminCatalogSummary, AdminCdcSummary,
    AdminSagaSummary, AdminSummaryRequest, AdminSummaryResponse, BackendInstanceStatus,
    BulkCasRequest, BulkCasResponse, BulkUpsertRequest, BulkUpsertResponse, CapabilitiesRequest,
    CapabilitiesResponse, CatalogManifestRequest, CatalogManifestResponse,
    CatalogValidationResponse, CatalogVersionListResponse, CatalogVersionRequest,
    CatalogVersionResponse, CdcControlRequest, CdcEnvelope, CdcRedactionPreviewRequest,
    CdcRedactionPreviewResponse, CdcStatusResponse, CdcSubscriptionRequest, Chunk, DeleteRequest,
    DlqActionRequest, DlqEventRecord, DlqEventRequest, DlqEventResponse, DlqListRequest,
    DlqListResponse, EnqueueOutboxEventRequest, EnqueueOutboxEventResponse, EnsureBaselineRequest,
    EnsureBaselineResponse, EnsureProjectRequest, GenericDispatchRequest, GenericDispatchResponse,
    HealthReportRequest, HealthReportResponse, MessageFieldDescriptor, MessageSchemaDescriptor,
    MessageSchemaListRequest, MessageSchemaListResponse, MessageSchemaLookupRequest,
    MessageSchemaLookupResponse, MigrationApplyRequest, MigrationPlanRequest,
    MigrationPlanResponse, MigrationRunListRequest, MigrationRunListResponse, MigrationRunRequest,
    MigrationStatusResponse, MultipartUploadRequest, MultipartUploadResponse, Mutation,
    MutationResponse, PolicyLintResponse, PolicyListRequest, PolicyListResponse, PolicyRecord,
    PolicyRequest, ProjectListRequest, ProjectListResponse, ProjectRecord,
    ProjectionDriftDivergentRow, ProjectionDriftScanRequest, ProjectionDriftScanResponse,
    ProjectionDriftTargetReport, RecordSet, ResourceAdminRequest, ResourceListResponse,
    SagaListRequest, SagaListResponse, SagaRecord, SagaRequest, SagaResponse, SelectRequest,
    StageCatalogRequest, TxStatus, UpdateRequest, UpsertRequest, UrlRequest, UrlResponse,
    VectorHybridSearchRequest, VectorSearchRequest, VectorSet, VectorUpsertRequest, ViewDefinition,
};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::authz::{AuthzQuery, AuthzSnapshot, Principal, ResourceRef};
use crate::security::{
    SecurityConfig, SecurityContext, enforce_select_export_controls, ip_matches_allow_entry,
    security_from_request, validate_bearer_token,
};

mod analytics_service;
mod asset_service;
// `pub(crate)` so the leader-elected compliance-evidence export worker
// (`crate::runtime::evidence_export`, master-plan 4.4) can REUSE the canonical
// `events::ComplianceEnvelope` + `build_native_compliance_envelope` instead of
// defining a parallel evidence envelope. Only widens visibility within the crate.
pub(crate) mod auth_service;
pub(crate) mod cross_tenant_read;
mod wrong_listener;

/// The delegated-allow audit window in force
/// (`UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW`), for `udb cleanup show`.
pub fn delegated_allow_audit_window() -> std::time::Duration {
    auth_service::authz::allow_audit::configured_window()
}
// Phase 9.10: native BackupService — tenant-level logical backup and restore.
// The leader wires `build_backup_service` + `add_service(backup_service::
// BackupServiceServer::new(...))` in `serve()`, mirroring `tenant_service`/
// `lock_service` (`BackupServiceServer` is pub-used inside the module).
mod backup_service;
// W13: native CacheService (master-plan 9.6) — a cache that invalidates itself.
// The leader wires `build_cache_service` + `add_service(cache_service::
// CacheServiceServer::new(...))` in `serve()`, mirroring `tenant_service`/
// `lock_service` (`CacheServiceServer` is pub-used inside the module), and spawns
// the CDC-journal invalidation worker under
// `NativeWorkerHost::spawn_while_leader(WORKER_CACHE_INVALIDATOR, ..)`.
mod cache_service;
// W15 (Phase 9.8): native ConfigService — feature flags + runtime configuration
// with a PURE, byte-identical EvaluateFlags (scope precedence + stable-hash
// percentage rollout). The leader wires `build_config_service`
// + `add_service(config_service::ConfigServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`lock_service` (`ConfigServiceServer` is pub-used
// inside the module). No background worker (evaluation is request-driven).
mod config_service;
// Phase 10: top-level `udb doctor` folds auth-readiness into one shared
// readiness fact set; re-export the adapter so the bin crate can reach it.
pub use auth_service::auth_readiness_triples;
// urgent_fix #20: offline root-bootstrap entry point for the `udb auth bootstrap`
// CLI (the bin crate can only reach `pub` items re-exported to this level).
/// Wildcard CDC topic patterns covering every native auth/authz/apikey/idp/ops
/// event. Re-exported so the CDC config (`crate::runtime::cdc`) can guarantee a
/// tightened operator topic allowlist never silences auth security/audit events
/// — see `CdcConfig::normalize`. (The `auth_service` module is private to this
/// `service` module, so this `pub(crate)` re-export is the reachable handle.)
pub(crate) use auth_service::events::topics::AUTH_TOPIC_PATTERNS;
pub use auth_service::{
    BootstrapAdmin, SigningKeyAction, bootstrap_admin_user, bootstrap_platform_admin_user,
    cli_api_key_list, cli_api_key_revoke, migrate_service_account_grants, served_bootstrap_admin,
    signing_key_admin,
};
pub use auth_service::{
    PLATFORM_POLICY_DOMAIN, PolicyChangePreview, PolicyReconcileOptions, PolicyReconcileReport,
    export_authz_policies_offline, normalize_declared_policies, preview_authz_policies_offline,
    reconcile_authz_policies_offline, reconcile_authz_policies_offline_with,
};
/// Validate declarative CLI scopes through the same canonical service-account
/// validator used by serving create/replace/key attenuation. This preflight does
/// not authorize a caller or replace the native handler's own validation.
pub fn validate_declared_service_scopes(
    requested: &[String],
    approved: &[String],
) -> Result<Vec<String>, tonic::Status> {
    auth_service::grants::validate_service_scopes(requested, approved)
}

// W17: native LiveQueryService (master-plan 9.7). Server-streaming tenant-scoped
// live queries: an initial mediated Snapshot then a fail-closed-filtered stream
// of CDC Change deltas. The leader wires `build_livequery_service`
// + `add_service(livequery_service::LiveQueryServiceServer::new(livequery_service))`
// in `serve()`, mirroring `tenant_service`/`lock_service` (`LiveQueryServiceServer`
// is pub-used inside the module). No leader-elected worker is needed — the delta
// forwarder task is spawned per subscription inside the `Subscribe` handler.
mod listener;
mod livequery_service;
// W12: native LockService (master-plan 9.2). The leader wires `build_lock_service`
// + `add_service(lock_service::LockServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service` (`LockServiceServer` is pub-used inside the module).
// `pub(crate)` so the DataBroker mutation path (gate 25 lock-fencing-at-commit)
// can reuse the LockService's entity name + pure fencing-token freshness check
// (re-exported from `lock_service`) without duplicating any lock logic.
pub(crate) mod lock_service;
// 0.6.0: native MessagingService - the MLS delivery service and key directory for
// end-to-end encrypted messaging. Mounted with every native service through
// `NativeControlPlaneServices`; its inbox retention worker is spawned in `serve()`
// under leader election, like the lock expiry reaper.
pub(crate) mod messaging_service;
// W16 (Phase 9.9): native MeteringService — usage metering and quotas. Usage is a
// durable, append-only `UsageEvent` stream fed by `metering_service::record_usage`
// (a cheap single-INSERT seam the leader calls from `native_helpers::admit_on`,
// which must NEVER fail the metered request); quotas are durable `QuotaRule` rows
// and `CheckQuota` is a pure windowed SUM vs the limit (availability-first / fail
// OPEN on a store outage). The leader wires `build_metering_service`
// + `add_service(metering_service::MeteringServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`lock_service` (`MeteringServiceServer` is pub-used
// inside the module), and adds the one-line `record_usage` call inside `admit_on`.
mod metering_service;
// W18 (Phase 9.11): native EmbeddingService — the AI data plane. Inference runs in
// SIDECARS ONLY (no embedding model is ever linked into the broker): on a source
// row change (and on Backfill) the broker emits `udb.embedding.work.v1` events
// carrying ONLY {tenant_id, source, row_pk, text, model_id, target_collection}
// (NEVER credentials) and accepts the computed vector back via the internal-only
// `ReportEmbedding` callback, upserting it (tenant-tagged) through the SAME runtime
// vector seam the asset service uses. `Retrieve` is deadline-bounded and delegates
// to the SearchService (9.5) hybrid-search seam with a server-side tenant filter.
// The leader wires `build_embedding_service`
// + `add_service(embedding_service::EmbeddingServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`lock_service`/`search_service` (`EmbeddingServiceServer`
// is pub-used inside the module), and spawns
// `embedding_service::run_embedding_work_emitter_once` under a leader-elected worker
// that joins active sources to the durable CDC journal.
mod embedding_service;
pub(crate) mod method_security;
/// Credential-type admission per native RPC, for `udb authz explain`.
pub use method_security::{RpcAdmission, describe_rpc_admission};
// These crate-path re-exports exist solely for the feature-gated
// `bench_internals` shims (lib.rs D.2); in-tree callers use the module path
// directly. Gate them the same way so the default build carries no dead use.
#[cfg(feature = "bench-internals")]
pub(crate) use method_security::{
    build_registry as build_method_security_registry, method_security, method_security_registry,
};
pub(crate) mod native_entity_store;
#[cfg(test)]
mod native_entity_store_tests;
mod native_helpers;
// Storage-layout startup check (core::storage_layout) resolves the same
// default bucket the storage service uses.
pub(crate) use native_helpers::storage_object_defaults as storage_object_defaults_pub;

/// The native StorageService object-store contract as the broker will resolve
/// it at startup: `(backend, bucket)` from `UDB_STORAGE_OBJECT_BACKEND` /
/// `UDB_STORAGE_BUCKET` with the built-in defaults. Public so the CLI
/// `requirements` command surfaces the SAME bucket the service will presign
/// against — a green `requirements` run followed by an HTTP 404 on the first
/// presigned PUT (bucket never provisioned) cost a consumer hours.
pub fn storage_service_object_contract() -> (String, String) {
    native_helpers::storage_object_defaults(
        std::env::var("UDB_STORAGE_OBJECT_BACKEND").ok(),
        std::env::var("UDB_STORAGE_BUCKET").ok(),
    )
}
pub mod native_registry;
pub(crate) mod native_runtime;
pub(crate) mod native_store_binding;
pub(crate) mod notification_service;
// Phase 9.3: native SchedulerService (cron + one-shot jobs). The leader-elected
// tick worker (`run_scheduler_tick_once`) is spawned in `serve()` under
// `run_while_leader(WORKER_SCHEDULER_TICK, ..)`; see scheduler_service::mod.
mod scheduler_service;
// W15 (Phase 9.5): native SearchService — one search box over everything.
// Full-text/vector/hybrid indexes registered per tenant; queries ride the
// mediated vector dispatch (server-side tenant filter injected) and cross-index
// results are fused with pure RRF. The leader wires `build_search_service`
// + `add_service(search_service::SearchServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`lock_service` (`SearchServiceServer` is pub-used
// inside the module). The leader also spawns two singleton workers in `serve()`:
// `run_index_freshness_consumer` (WORKER_SEARCH_FRESHNESS, CDC-driven index
// freshness) and `run_search_reindex_once` (WORKER_SEARCH_REINDEX, reindex +
// engine teardown).
mod search_service;
mod storage_service;
mod tenant_service;
// W14 (Phase 9.4): native WebhookService — tenant-scoped domain events delivered
// to external HTTPS endpoints (HMAC-signed, SSRF-guarded). The leader wires
// `build_webhook_service` + `add_service(webhook_service::WebhookServiceServer::new(...))`
// in `serve()`, mirroring `tenant_service`/`lock_service`
// (`WebhookServiceServer` is pub-used inside the module). With `http-client`, it
// also spawns the durable CDC-journal delivery worker under
// `NativeWorkerHost::spawn_while_leader(WORKER_WEBHOOK_DELIVERY, ..)`.
mod webhook_service;
// W13 (Phase 9): native VaultService (master-plan 9.1, flagship) — KV + transit
// + seal secrets management. The leader wires `build_vault_service`
// + `add_service(vault_service::VaultServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`lock_service` (`VaultServiceServer` is pub-used
// inside the module).
mod vault_service;
mod webrtc_service;
// W17 (Phase 9.12): native WorkflowService — durable multi-step operations with
// compensation. REUSES the existing saga engine (`runtime::saga`): StartWorkflow
// records a saga via the additive `saga::start_workflow_saga` seam tagged with
// `SagaKind::Workflow`, and CancelWorkflow flips that saga into the recoverable
// state so the EXISTING `SagaRecoveryWorker` runs reverse-order compensation — no
// second orchestration loop. The leader wires `build_workflow_service`
// + `add_service(workflow_service::WorkflowServiceServer::new(...))` in `serve()`,
// mirroring `tenant_service`/`scheduler_service` (`WorkflowServiceServer` is
// pub-used inside the module), and spawns `workflow_service::run_workflow_tick_once`
// under `NativeWorkerHost::spawn_while_leader(WORKER_WORKFLOW_TICK, ..)`.
mod workflow_service;

const UDB_FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("udb_descriptor");

const GRPC_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const GRPC_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// All broker listeners share transport liveness, including an idle streaming
/// connection and the optional Unix socket. HTTP/2 pings complement LiveQuery's
/// application heartbeat and close a connection whose peer stops acknowledging.
fn grpc_server_builder() -> tonic::transport::Server {
    tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(GRPC_HTTP2_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(GRPC_HTTP2_KEEPALIVE_TIMEOUT))
}

/// The initial authorization snapshot for a fresh broker cell: EMPTY
/// (deny-by-default), carrying only the dev `default_allow` escape hatch
/// (`UDB_ABAC_DEFAULT_ALLOW`). The real policy set is PG-warmed into the shared
/// cell from `udb_authz.policy_rules` by the AuthzService warmer — there is no
/// env-JSON ABAC policy source. Operators configure authorization exclusively
/// through the AuthzService (Casbin, policy_rules).
fn initial_authz_snapshot(default_allow: bool) -> AuthzSnapshot {
    AuthzSnapshot {
        default_allow,
        default_allow_per_tenant: crate::runtime::security::abac_default_allow_per_tenant(),
        ..AuthzSnapshot::default()
    }
}

fn startup_bool_env(key: &str) -> bool {
    std::env::var(key)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

/// Fold the uniform RPC prologue shared by ~46 handlers: start the timing
/// clock, extract the [`SecurityContext`] from request metadata, and run the
/// standard control gate (`authorize_control(security, method)`, which skips
/// the data policy — see [`DataBrokerService::authorize_control`]). On any
/// failure it returns
/// from the enclosing handler via `self.record_grpc(method, started, Err(..))`
/// so per-method gRPC metrics stay accurate.
///
/// Binds `started` and `security` into the caller's scope:
///
/// ```ignore
/// let (started, security) = authorized_call!(self, request, "ListPolicies");
/// ```
///
/// Only applicable to handlers whose prologue is exactly this triple. Handlers
/// that need the `authorize` decision id, a data-policy check on a message
/// type, or other bespoke setup (e.g. `delete_inner`) must keep their
/// hand-written prologue.
macro_rules! authorized_call {
    ($self:expr, $request:expr, $method:literal) => {{
        let started = Instant::now();
        let security = match security_from_request(&$request) {
            Ok(s) => s,
            Err(e) => return $self.record_grpc($method, started, Err(e)),
        };
        if let Err(err) = $self.authorize_control(&security, $method).await {
            return $self.record_grpc($method, started, Err(err));
        }
        (started, security)
    }};
}

/// Data-plane message types are caller-influenced. The wildcard `"*"` and the
/// empty string name no executable resource; accepting them would either skip
/// the data policy (the old control bypass) or authorize something other than
/// what runs. Refuse both before any policy evaluation.
pub(crate) fn reject_wildcard_data_message_type(
    message_type: &str,
    operation: &str,
) -> Result<(), Status> {
    let trimmed = message_type.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return Err(crate::runtime::executor_utils::invalid_argument_fields(
            format!(
                "{operation}: message_type must name a concrete resource; '*' and empty are not accepted on data RPCs"
            ),
            [(
                "message_type",
                "must name a concrete message type / resource, not '*' or empty",
            )],
        ));
    }
    Ok(())
}

/// Count one data operation on a catalog entity, for calls per table. Requests
/// that carry many operations (BeginTx, the batch and bulk RPCs) count each one.
/// Only an entity the active catalog declares becomes a label; a topic, bucket,
/// collection or unknown name is not counted, so callers cannot grow the series.
pub(crate) fn record_entity_operation(
    metrics: &dyn MetricsRecorder,
    manifest: &crate::generation::CatalogManifest,
    message_type: &str,
    operation: &str,
    allowed: bool,
) {
    if let Ok(table) = crate::broker::resolve_table_for_message(manifest, message_type) {
        metrics.record_entity_operation(
            &format!("{}.{}", table.schema, table.table),
            operation,
            if allowed { "allowed" } else { "refused" },
        );
    }
}

/// Data-plane staleness bound: a last-good policy snapshot older than
/// `UDB_AUTHZ_SNAPSHOT_MAX_STALENESS_SECS` (default 600s, `0` disables) fails
/// the decision closed (retryable) instead of honoring possibly-revoked grants
/// while the durable policy store is unreachable.
pub(crate) fn ensure_authz_snapshot_fresh(operation: &str) -> Result<(), Status> {
    match crate::runtime::authz::snapshot_stale_age_secs() {
        None => Ok(()),
        Some(age) => {
            tracing::error!(
                target: "udb.audit.authz",
                snapshot_age_secs = age,
                operation,
                "authz policy snapshot exceeded its staleness bound; failing closed until a reload succeeds"
            );
            Err(crate::runtime::executor_utils::retryable_status(
                "authz",
                "authz_snapshot_stale",
                crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                format!(
                    "authorization policy snapshot is {age}s old (past UDB_AUTHZ_SNAPSHOT_MAX_STALENESS_SECS); request refused until the policy store reload succeeds"
                ),
            ))
        }
    }
}

/// `redis::aio::ConnectionManager` does not implement `Debug`, and
/// `DataBrokerService` derives it. Wrapping the handle keeps the derive working
/// without hand-writing `Debug` for the whole service. The manager is an opaque
/// reconnecting handle with no diagnosable state, so the placeholder loses
/// nothing.
#[cfg(feature = "redis")]
#[derive(Clone)]
pub(crate) struct RateLimitRedisConnection(pub(crate) redis::aio::ConnectionManager);

#[cfg(feature = "redis")]
impl std::fmt::Debug for RateLimitRedisConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RateLimitRedisConnection(..)")
    }
}

#[derive(Debug, Clone)]
pub struct DataBrokerService {
    pub catalog: Arc<crate::runtime::catalog::CatalogManager>,
    pub manifest: CatalogManifest,
    pub runtime: Arc<ArcSwap<DataBrokerRuntime>>,
    lifecycle_state: Arc<RwLock<FsmState>>,
    /// The single, atomically-swappable Casbin authorization snapshot, shared with
    /// the native AuthzService (`build_auth_services` wires the SAME cell) and
    /// PG-warmed from the `udb_authz.policy_rules` governance table by the authz
    /// service's warmer. The broker's data-plane `authorize()` reads THIS cell, so
    /// what an operator configures through AuthzService is what actually enforces —
    /// there is no separate env-JSON ABAC policy lane.
    authz_snapshot: Arc<ArcSwap<AuthzSnapshot>>,
    metrics: Arc<dyn MetricsRecorder>,
    cdc_engine: Option<Arc<CdcEngine>>,
    projection_engine: Option<Arc<crate::runtime::projection::ProjectionEngine>>,
    /// Serializes each node's durable-catalog snapshot publication. Every pass
    /// queries after taking this lock, so concurrent handlers cannot publish an
    /// older snapshot after a newer transition.
    catalog_reconcile_lock: Arc<tokio::sync::Mutex<()>>,
    catalog_generation: Arc<AtomicI64>,
    #[cfg(feature = "redis")]
    rate_limit_redis: Arc<tokio::sync::Mutex<Option<RateLimitRedisConnection>>>,
    /// W4: set while the limiter is running on its declared failure-mode
    /// fallback (Redis unreachable, mode `local`/`open`); surfaced as a
    /// health-report warning + the rate_limit_degraded metric.
    rate_limit_degraded: Arc<std::sync::atomic::AtomicBool>,
    /// W4 `local` mode: per-process fixed windows (`key -> (window, count)`),
    /// pruned per hit; enforcement loosens to N×limit across N replicas while
    /// Redis is down instead of vanishing (open) or refusing (closed).
    rate_limit_local: Arc<tokio::sync::Mutex<std::collections::HashMap<String, (u64, u64)>>>,
}

pub(crate) const UDB_PROTOCOL_VERSION: &str = "1.0.0";
/// Default backstop cadence of the durable catalog reconcile behind the
/// `udb_catalog_reload` LISTEN channel. Each tick is one generation read; the
/// full reconcile runs only when the generation moved.
const DEFAULT_CATALOG_RECONCILE_INTERVAL_MS: u64 = 2_000;

/// `UDB_CATALOG_RECONCILE_INTERVAL_MS` (default 2000). Read once at the
/// listener spawn, never per request.
fn catalog_reconcile_interval() -> Duration {
    Duration::from_millis(crate::runtime::cdc::resolve_poll_interval_ms(
        std::env::var("UDB_CATALOG_RECONCILE_INTERVAL_MS")
            .ok()
            .as_deref(),
        DEFAULT_CATALOG_RECONCILE_INTERVAL_MS,
    ))
}

/// Whether the privilege-creating dev/bench baseline seed (`EnsureBaseline`) is
/// enabled. Fail-closed: disabled unless the operator sets `UDB_ENABLE_ADMIN_SEED`.
/// Read here (an allowlisted startup/config boundary) rather than inside the request
/// handler, so `handlers_*` stay free of direct env access (see connection_manager
/// hot-path/env-confinement tests).
pub(crate) fn admin_seed_enabled() -> bool {
    std::env::var("UDB_ENABLE_ADMIN_SEED")
        .map(|value| {
            let value = value.trim();
            value.eq_ignore_ascii_case("1") || value.eq_ignore_ascii_case("true")
        })
        .unwrap_or(false)
}

pub(crate) const SUPPORTED_RPC_NAMES: &[&str] = &[
    "Select",
    "BatchSelect",
    "SelectV2",
    "Insert",
    "Upsert",
    "BatchUpsert",
    "Delete",
    "Update",
    "BulkCas",
    "BulkUpsert",
    "VectorSearch",
    "VectorHybridSearch",
    "VectorUpsert",
    "VectorBatchUpsert",
    "PutObject",
    "GetObject",
    "GeneratePresignedUrl",
    "InitiateMultipartUpload",
    "CompleteMultipartUpload",
    "AbortMultipartUpload",
    "BeginTx",
    "PublishCDC",
    "AckCdcEvents",
    "NackCdcEvents",
    "ClaimCdcEvents",
    "SettleCdcEvents",
    "PurgeSubject",
    "EnqueueOutboxEvent",
    "StageCatalog",
    "ActivateCatalog",
    "RollbackCatalog",
    "ValidateCatalog",
    "GetCatalogVersions",
    "GetCatalogVersion",
    "PlanMigration",
    "ApplyMigration",
    "GetMigrationStatus",
    "ListMigrationRuns",
    "ApproveMigrationPlan",
    "ListDlqEvents",
    "GetDlqEvent",
    "ReplayDlqEvent",
    "DismissDlqEvent",
    "QuarantineDlqEvent",
    "GetCdcStatus",
    "PauseCdc",
    "ResumeCdc",
    "StepDownCdcLeader",
    "PreviewCdcRedaction",
    "ScanProjectionDrift",
    "ListSagas",
    "GetSaga",
    "RetrySagaCompensation",
    "MarkSagaReviewed",
    "ListPolicies",
    "DeletePolicy",
    "ReloadPolicies",
    "LintPolicies",
    "GenericDispatch",
    "EnsureResource",
    "DropResource",
    "ListResources",
    "CreateMaterializedView",
    "CacheGet",
    "CacheSet",
    "CacheDelete",
    "CacheScan",
    "DocumentGet",
    "DocumentFind",
    "DocumentUpsert",
    "DocumentDelete",
    "GraphQuery",
    "GraphMutate",
    "TimeSeriesWrite",
    "TimeSeriesQuery",
    "AnalyticalQuery",
    "GetCapabilities",
    "GetCatalogManifest",
    "LookupMessageSchema",
    "ListMessageSchemas",
    "GetHealthReport",
    "EnsureProject",
    "EnsureBaseline",
    "ListProjects",
    "GetAdminSummary",
    "ListAdminAuditLogs",
    "VerifyAdminAuditLog",
];

fn log_rate_limit_posture(runtime: &DataBrokerRuntime) {
    #[cfg(not(feature = "redis"))]
    {
        let _ = runtime;
        tracing::warn!("rate limiting disabled in this build because the redis feature is off");
    }
    #[cfg(feature = "redis")]
    {
        let settings = &runtime.config().service;
        tracing::info!(
            enabled = settings.rate_limit_enabled,
            max_per_window = settings.rate_limit_max_per_window,
            window_secs = settings.rate_limit_window_secs.max(1),
            operation_overrides = ?settings.rate_limit_max_per_operation,
            bucket_scope = if settings.rate_limit_per_key_enabled { "tenant+credential+operation" } else { "tenant+operation" },
            redis_configured = runtime.redis_clone().is_some(),
            failure_mode = %settings.rate_limit_failure_mode,
            "effective data-plane rate limit configuration"
        );
    }
}

impl DataBrokerService {
    pub fn new(manifest: CatalogManifest) -> Self {
        let catalog = Arc::new(crate::runtime::catalog::CatalogManager::new(
            manifest.clone(),
        ));
        Self {
            catalog,
            manifest,
            runtime: Arc::new(ArcSwap::from_pointee(DataBrokerRuntime::planning_only())),
            lifecycle_state: Arc::new(RwLock::new(FsmState::Idle)),
            authz_snapshot: Arc::new(ArcSwap::from_pointee(initial_authz_snapshot(false))),
            metrics: service_metrics_recorder(),
            cdc_engine: None,
            projection_engine: None,
            catalog_reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            catalog_generation: Arc::new(AtomicI64::new(-1)),
            #[cfg(feature = "redis")]
            rate_limit_redis: Arc::new(tokio::sync::Mutex::new(None)),
            rate_limit_degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rate_limit_local: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    pub fn with_runtime(manifest: CatalogManifest, runtime: DataBrokerRuntime) -> Self {
        log_rate_limit_posture(&runtime);
        let catalog = Arc::new(crate::runtime::catalog::CatalogManager::new(
            manifest.clone(),
        ));
        Self {
            catalog,
            manifest,
            runtime: Arc::new(ArcSwap::from_pointee(runtime)),
            lifecycle_state: Arc::new(RwLock::new(FsmState::Completed)),
            authz_snapshot: Arc::new(ArcSwap::from_pointee(initial_authz_snapshot(false))),
            metrics: service_metrics_recorder(),
            cdc_engine: None,
            projection_engine: None,
            catalog_reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            catalog_generation: Arc::new(AtomicI64::new(-1)),
            #[cfg(feature = "redis")]
            rate_limit_redis: Arc::new(tokio::sync::Mutex::new(None)),
            rate_limit_degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rate_limit_local: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    pub fn with_runtime_and_state(
        manifest: CatalogManifest,
        runtime: DataBrokerRuntime,
        lifecycle_state: Arc<RwLock<FsmState>>,
        metrics: Arc<dyn MetricsRecorder>,
        cdc_engine: Option<Arc<CdcEngine>>,
        abac_default_allow: bool,
    ) -> Self {
        log_rate_limit_posture(&runtime);
        let catalog = Arc::new(crate::runtime::catalog::CatalogManager::new(
            manifest.clone(),
        ));
        Self {
            catalog,
            manifest,
            runtime: Arc::new(ArcSwap::from_pointee(runtime)),
            lifecycle_state,
            authz_snapshot: Arc::new(ArcSwap::from_pointee(initial_authz_snapshot(
                abac_default_allow,
            ))),
            metrics,
            cdc_engine,
            projection_engine: None,
            catalog_reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            catalog_generation: Arc::new(AtomicI64::new(-1)),
            #[cfg(feature = "redis")]
            rate_limit_redis: Arc::new(tokio::sync::Mutex::new(None)),
            rate_limit_degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rate_limit_local: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    /// The single shared Casbin authorization snapshot cell — the SAME
    /// `Arc<ArcSwap<AuthzSnapshot>>` the native AuthzService owns and PG-warms from
    /// `udb_authz.policy_rules`. `build_auth_services` wires this exact cell into the
    /// authn/authz services, and the broker's `authorize()` reads it, so operator
    /// policy configured through AuthzService is what the data plane enforces.
    pub(crate) fn authz_snapshot(&self) -> Arc<ArcSwap<AuthzSnapshot>> {
        self.authz_snapshot.clone()
    }

    /// Load the current authorization snapshot (the live PG-warmed policy set).
    fn current_authz_snapshot(&self) -> Arc<AuthzSnapshot> {
        self.authz_snapshot.load_full()
    }

    pub fn runtime_snapshot(&self) -> Arc<DataBrokerRuntime> {
        self.runtime.load_full()
    }

    pub async fn reload_runtime_from_config(
        &self,
        config: crate::runtime::config::UdbConfig,
        options: crate::runtime::ConfigReloadOptions,
    ) -> crate::runtime::ConfigReloadReport {
        let mut next = self.runtime.load_full().as_ref().clone();
        let report = next.reload_from_config(config, options).await;
        if report.applied {
            self.runtime.store(Arc::new(next));
        }
        report
    }

    pub async fn reload_runtime_from_env(
        &self,
        reason: impl Into<String>,
    ) -> crate::runtime::ConfigReloadReport {
        self.reload_runtime_from_config(
            crate::runtime::config::UdbConfig::from_merged_env(),
            crate::runtime::ConfigReloadOptions {
                reason: reason.into(),
                require_connected_backends: true,
                rollback_on_failed_health: true,
                ..crate::runtime::ConfigReloadOptions::default()
            },
        )
        .await
    }

    pub(crate) fn ensure_ready(&self) -> Result<(), Status> {
        let state = self
            .lifecycle_state
            .read()
            .map(|state| state.clone())
            .unwrap_or(FsmState::Error);
        if state == FsmState::Completed {
            Ok(())
        } else {
            Err(crate::runtime::executor_utils::retryable_status(
                "data_broker",
                "startup_not_ready",
                crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                format!(
                    "UDB startup lifecycle is {}, DataBroker is not ready",
                    state.as_str()
                ),
            ))
        }
    }

    /// Authorize a DATA-plane RPC against the data policy for `message_type`
    /// (the resource the handler will actually execute against). On allow,
    /// returns the decision id so callers can stamp it into the backend context
    /// (`app.current_decision_id`) for row-level audit correlation. On deny,
    /// returns a `permission_denied`/`unauthenticated` status.
    ///
    /// `message_type` is caller-influenced on every data RPC, so the wildcard
    /// `"*"` and the empty string are REFUSED here with `InvalidArgument`: they
    /// used to select the control-plane bypass and skip the data policy
    /// entirely. Control RPCs use [`Self::authorize_control`] (via
    /// `authorized_call!`), never this entry point.
    pub(crate) async fn authorize(
        &self,
        security: &SecurityContext,
        message_type: &str,
        operation: &str,
    ) -> Result<String, Status> {
        reject_wildcard_data_message_type(message_type, operation)?;
        let decision = self
            .authorize_gate(security, Some(message_type), operation)
            .await;
        record_entity_operation(
            self.metrics.as_ref(),
            &self.catalog.active_for(&security.project_id).manifest,
            message_type,
            operation,
            decision.is_ok(),
        );
        decision
    }

    /// Control/meta RPC gate (`authorized_call!`). Runs readiness, catalog
    /// authority/compatibility and rate limiting but NOT the data policy:
    /// control RPCs are governed by their own `require_admin_scope` /
    /// method-security gates, and subjecting them to data policy would lock the
    /// cluster out after the first policy insert.
    pub(crate) async fn authorize_control(
        &self,
        security: &SecurityContext,
        operation: &str,
    ) -> Result<String, Status> {
        self.authorize_gate(security, None, operation).await
    }

    /// Data-policy gate for a caller-supplied PATTERN object (a CDC topic
    /// pattern). Unlike [`Self::authorize`] the literal `"*"` is a legitimate
    /// value here ("every topic"), and it is evaluated BY the data policy: only
    /// a policy whose object is itself `*` grants it. It never selects the
    /// control bypass.
    pub(crate) async fn authorize_pattern(
        &self,
        security: &SecurityContext,
        pattern: &str,
        operation: &str,
    ) -> Result<String, Status> {
        let pattern = if pattern.trim().is_empty() {
            "*"
        } else {
            pattern
        };
        self.authorize_gate(security, Some(pattern), operation)
            .await
    }

    /// Shared authorization core. `message_type: None` = control RPC (no data
    /// policy); `Some(object)` = data policy evaluated for that exact object.
    async fn authorize_gate(
        &self,
        security: &SecurityContext,
        message_type: Option<&str>,
        operation: &str,
    ) -> Result<String, Status> {
        self.ensure_ready()?;

        if !self.catalog.authority_is_fresh() {
            return Err(crate::runtime::executor_utils::retryable_status(
                "catalog",
                "catalog_authority_stale",
                1_000,
                "project catalog authority is stale; request refused until durable reconciliation succeeds",
            ));
        }
        // These control-plane handlers either establish catalog authority,
        // diagnose it, or resolve an explicit body project under platform
        // authority. They perform their own exact target checks. Comparing the
        // caller's project/version here would block the operation needed to
        // repair a missing or incompatible catalog.
        let catalog_control_operation = matches!(
            operation,
            "GetCatalogManifest"
                | "StageCatalog"
                | "ValidateCatalog"
                | "ActivateCatalog"
                | "RollbackCatalog"
                | "GetCatalogVersion"
                | "GetCatalogVersions"
                | "EnsureProject"
                | "GetHealthReport"
                | "GetCapabilities"
                | "PlanMigration"
                | "ApplyMigration"
                | "GetMigrationStatus"
                | "ListMigrationRuns"
                | "ApproveMigrationPlan"
                | "LookupMessageSchema"
                | "ListMessageSchemas"
                | "ScanProjectionDrift"
                | "GetAdminSummary"
        );
        if security.project_id.trim() != crate::runtime::catalog::DEFAULT_PROJECT_ID
            && !catalog_control_operation
            && self
                .catalog
                .active_exact_for(&security.project_id)
                .is_none()
        {
            // Name the project and the remedy. This refusal is the first thing a
            // deployment predating the project-catalog model hits after an
            // upgrade — every service authenticating under a named project fails
            // its first call — and the message used to name neither the project
            // nor any way out, so the operator had to read the source to learn
            // that StageCatalog + ActivateCatalog is what unblocks it.
            let project = security.project_id.trim();
            return Err(crate::runtime::executor_utils::schema_status(
                tonic::Code::FailedPrecondition,
                "catalog",
                operation,
                "catalog_project_not_active",
                format!(
                    "project '{project}' has no ACTIVE catalog, and falling back to the default project is refused because it would serve another project's schema. Run `udb up --project {project}` (or `udb catalog bootstrap --project {project}`, or CatalogService StageCatalog then ActivateCatalog). A deployment created before projects had catalogs has no rows in the catalog-version or project-binding tables and needs this once per project."
                ),
            ));
        }

        // Phase 4 - Catalog Version Compatibility. A bootstrap operation for a
        // project that has no exact ACTIVE catalog cannot be compared against
        // a catalog version yet. Authn, Casbin and admin-scope checks still run;
        // only this version comparison is deferred until activation succeeds.
        let exact_active_catalog = self.catalog.active_exact_for(&security.project_id);
        let compatibility_detail = if catalog_control_operation {
            None
        } else {
            self.catalog
                .compatibility_error(&security.client_catalog_version, &security.project_id)
        };
        if let Some(detail) = compatibility_detail {
            let warn_only = self
                .runtime_snapshot()
                .config()
                .service
                .catalog_compat_warn_only;

            let msg = format!(
                "incompatible catalog version: client is '{}', active is '{}': {}",
                security.client_catalog_version,
                exact_active_catalog
                    .as_ref()
                    .map(|active| active.metadata.version.clone())
                    .unwrap_or_default(),
                detail
            );

            if warn_only {
                tracing::warn!(
                    trace_id = security.trace_id,
                    project_id = security.project_id,
                    "{}",
                    msg
                );
            } else {
                return Err(catalog_compatibility_status(operation, msg));
            }
        }

        let safe = security.log_safe();

        // GAP 40: Per-tenant fixed-window rate limiting (the key embeds
        // `unix_epoch / window_secs`, so each window is a discrete bucket — not
        // a true sliding window).
        if self.runtime_snapshot().config().service.rate_limit_enabled && !safe.tenant_id.is_empty()
        {
            self.check_rate_limit(
                &safe.tenant_id,
                operation,
                &safe.credential_id,
                security.rate_limit_per_minute,
                &security.user_id,
            )
            .await?;
        }

        tracing::debug!(
            trace_id = security.trace_id,
            correlation_id = safe.correlation_id,
            tenant_id = safe.tenant_id,
            purpose = safe.purpose,
            service_identity = safe.service_identity,
            message_type = message_type.unwrap_or("<control>"),
            operation = operation,
            "authorizing UDB request"
        );
        // #5 lockout fix — control/meta RPCs reach this gate WITHOUT a message
        // type (`authorize_control`, from `authorized_call!`); data operations
        // pass the resource they execute. Control RPCs are authorized by their
        // own coarse `require_admin_scope` gate, and the auth listener keeps the
        // public routes (Login/Authenticate/RefreshToken) open — NEITHER is
        // governed by the data-plane policy set. Subjecting control RPCs to
        // policy-match-or-deny means the FIRST user policy insert (matching no
        // control method) would deny `GetCapabilities` and every control RPC,
        // locking out the cluster. Deny-by-default governs ONLY real data ops.
        // The bypass is selected by the call site (an internal entry point),
        // never by a caller-supplied string.
        let Some(message_type) = message_type else {
            return Ok(Uuid::new_v4().to_string());
        };
        // Block 2 (auth_fix.md) — the data plane decides through the SAME Casbin
        // engine the native AuthzService uses (`casbin_authorize`): no hand-rolled
        // matcher, no legacy `evaluate_abac`, no v2 flag. Deny-by-default. A data
        // operation must carry tenant + purpose.
        if security.tenant_id.trim().is_empty() {
            return Err(Status::unauthenticated("tenant_id is required"));
        }
        if security.purpose.trim().is_empty() {
            return Err(data_plane_purpose_required(
                "data_plane_authorize",
                operation,
                message_type,
            ));
        }
        // Shared (global) tables: every tenant reads them, only a platform admin
        // or a holder of the global-write scope writes them. The write planners
        // enforce the same rule for every write path (batch items, transaction
        // mutations); refusing here first gives the single-message verbs a
        // PermissionDenied before any work. The reserved shared tenant marker is
        // never a caller identity.
        let shared_refusal = if crate::broker::is_shared_tenant_marker(&security.tenant_id) {
            Some(format!(
                "permission denied: tenant id '{}' is reserved for shared data",
                crate::broker::SHARED_TENANT_MARKER
            ))
        } else if matches!(
            operation,
            "Upsert" | "Insert" | "Update" | "Delete" | "BulkCas"
        ) {
            let catalog = self.catalog.active_for(&security.project_id);
            crate::broker::resolve_table_for_message(&catalog.manifest, message_type)
                .ok()
                .and_then(|table| {
                    crate::broker::global_table_write_error(&security.request_context(), table)
                })
        } else {
            None
        };
        if let Some(message) = shared_refusal {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                operation,
                "shared_table_write_denied",
                message,
            ));
        }
        let principal = Principal::from_security_context(security, Vec::new());
        let resource = ResourceRef::message(message_type);
        let attributes = std::collections::BTreeMap::new();
        ensure_authz_snapshot_fresh("data_plane_authorize")?;
        let snapshot = self.current_authz_snapshot();
        let decision = snapshot
            .casbin_authorize(&AuthzQuery {
                principal: &principal,
                resource: &resource,
                action: operation,
                purpose: &security.purpose,
                attributes: &attributes,
            })
            .await;
        tracing::debug!(
            trace_id = security.trace_id,
            decision_id = decision.decision_id,
            allowed = decision.allowed,
            "authz casbin decision"
        );
        if decision.allowed {
            Ok(decision.decision_id)
        } else {
            let stale_snapshot = crate::runtime::authz::stale_snapshot_hint().await;
            Err(data_plane_denial(
                "data_plane_authorize",
                decision,
                operation,
                &resource,
                stale_snapshot.as_deref(),
            ))
        }
    }

    /// #112: per-item authorization usable from inside a `'static` batch stream.
    /// `authorize` itself borrows `&self` (catalog-compat + rate-limit prologue)
    /// and can't be moved into the streaming closure, but the decision core only
    /// needs the cloneable cached `Arc<AuthzSnapshot>`, which the batch handlers
    /// capture once and call this with per streamed item. Casbin-only: it runs the
    /// EXACT same `casbin_authorize` path the single-item gate uses (deny-by-
    /// default; a Casbin engine error fails closed to deny inside `casbin_authorize`).
    /// Returns the per-item `decision_id` on allow.
    pub(crate) async fn authorize_message_item(
        snapshot: &AuthzSnapshot,
        security: &SecurityContext,
        message_type: &str,
        operation: &str,
    ) -> Result<String, Status> {
        if security.tenant_id.trim().is_empty() {
            return Err(Status::unauthenticated("tenant_id is required"));
        }
        if security.purpose.trim().is_empty() {
            return Err(data_plane_purpose_required(
                "data_plane_authorize_item",
                operation,
                message_type,
            ));
        }
        let principal = Principal::from_security_context(security, Vec::new());
        let resource = ResourceRef::message(message_type);
        let attributes = std::collections::BTreeMap::new();
        ensure_authz_snapshot_fresh("data_plane_authorize_item")?;
        let decision = snapshot
            .casbin_authorize(&AuthzQuery {
                principal: &principal,
                resource: &resource,
                action: operation,
                purpose: &security.purpose,
                attributes: &attributes,
            })
            .await;
        if decision.allowed {
            Ok(decision.decision_id)
        } else {
            let stale_snapshot = crate::runtime::authz::stale_snapshot_hint().await;
            Err(data_plane_denial(
                "data_plane_authorize_item",
                decision,
                operation,
                &resource,
                stale_snapshot.as_deref(),
            ))
        }
    }

    pub(crate) fn require_portal_permission(
        &self,
        security: &SecurityContext,
        operation: &str,
        mutation: bool,
    ) -> Result<(), Status> {
        let allowed = if security.has_scope("udb:admin") {
            true
        } else if mutation {
            security.has_scope("udb:portal:operator") || security.has_scope("udb:portal:admin")
        } else {
            security.has_scope("udb:portal:viewer")
                || security.has_scope("udb:portal:operator")
                || security.has_scope("udb:portal:admin")
        };
        if allowed {
            Ok(())
        } else {
            Err(service_policy_denied(
                "portal_permission",
                if mutation {
                    "portal_operator_required"
                } else {
                    "portal_viewer_required"
                },
                format!(
                    "scope udb:admin{} is required for {operation}",
                    if mutation {
                        " or udb:portal:operator"
                    } else {
                        " or udb:portal:viewer"
                    }
                ),
            ))
        }
    }

    // GAP 40: Distributed rate limiter via Redis (no-op when the redis feature is off).
    #[cfg(not(feature = "redis"))]
    pub(crate) async fn check_rate_limit(
        &self,
        _tenant_id: &str,
        _operation: &str,
        _principal_id: &str,
        _per_key_per_minute: i64,
        _subject: &str,
    ) -> Result<(), Status> {
        Ok(())
    }

    #[cfg(feature = "redis")]
    pub(crate) async fn check_rate_limit(
        &self,
        tenant_id: &str,
        operation: &str,
        principal_id: &str,
        per_key_per_minute: i64,
        subject: &str,
    ) -> Result<(), Status> {
        self.rate_limit_handle()
            .check(
                tenant_id,
                operation,
                principal_id,
                per_key_per_minute,
                subject,
            )
            .await
    }

    /// A cloneable limiter handle for call sites that cannot borrow `&self` -
    /// notably the `'static` batch stream closures, which is why those streams
    /// were rate-limited once at establishment and never again.
    pub(crate) fn rate_limit_handle(&self) -> RateLimitHandle {
        #[cfg(feature = "redis")]
        {
            RateLimitHandle {
                runtime: self.runtime_snapshot(),
                redis_conn: self.rate_limit_redis.clone(),
                degraded: self.rate_limit_degraded.clone(),
                metrics: self.metrics.clone(),
                local_counters: self.rate_limit_local.clone(),
            }
        }
        #[cfg(not(feature = "redis"))]
        {
            RateLimitHandle
        }
    }

    pub(crate) fn record_grpc<T>(
        &self,
        method: &'static str,
        started: Instant,
        result: Result<Response<T>, Status>,
    ) -> Result<Response<T>, Status> {
        let status = result
            .as_ref()
            .map(|_| "ok".to_string())
            .unwrap_or_else(|err| format!("{:?}", err.code()).to_ascii_lowercase());
        self.metrics
            .record_grpc(method, &status, started.elapsed().as_secs_f64());
        result
    }

    pub(crate) fn with_catalog_response_headers<T>(
        &self,
        mut response: Response<T>,
        context: &crate::RequestContext,
    ) -> Response<T> {
        let active = self.catalog.active_for(&context.project_id);
        let metadata = response.metadata_mut();
        insert_ascii_header(metadata, "x-udb-project-id", &active.metadata.project_id);
        insert_ascii_header(metadata, "x-udb-catalog-version", &active.metadata.version);
        insert_ascii_header(
            metadata,
            "x-udb-manifest-checksum",
            &active.metadata.checksum,
        );
        let mut consistency = crate::runtime::consistency::ConsistencyPolicy::from_request_context(
            &context.consistency,
            context.max_replica_lag_ms,
            context.primary_read,
            context.eventual_consistency_allowed,
        );
        let mut read_fence_invalid = false;
        if !context.read_fence_json.trim().is_empty() {
            match serde_json::from_str::<crate::runtime::consistency::ReadFence>(
                &context.read_fence_json,
            ) {
                Ok(fence) => {
                    consistency = consistency.with_fence(fence);
                }
                Err(_) => {
                    read_fence_invalid = true;
                }
            }
        }
        // Report the mode reads are actually served under: a request that
        // named no consistency is `replica_bounded` when replicas serve
        // default reads (see `read_consistency_policy`).
        let served_mode = if self.runtime_snapshot().default_read_applies(context) {
            crate::runtime::consistency::ConsistencyMode::ReplicaBounded
        } else {
            consistency.mode
        };
        insert_ascii_header(metadata, "x-udb-consistency-mode", served_mode.as_str());
        insert_ascii_header(
            metadata,
            "x-udb-read-fence-present",
            if !consistency.fence.is_empty() {
                "true"
            } else {
                "false"
            },
        );
        insert_ascii_header(
            metadata,
            "x-udb-read-fence-honored",
            if !consistency.fence.is_empty() && consistency.mode.honours_fence() {
                "true"
            } else {
                "false"
            },
        );
        insert_ascii_header(
            metadata,
            "x-udb-read-fence-invalid",
            if read_fence_invalid { "true" } else { "false" },
        );
        insert_ascii_header(
            metadata,
            "x-udb-primary-read",
            if context.primary_read {
                "true"
            } else {
                "false"
            },
        );
        insert_ascii_header(
            metadata,
            "x-udb-eventual-consistency-allowed",
            if context.eventual_consistency_allowed {
                "true"
            } else {
                "false"
            },
        );
        response
    }

    pub(crate) async fn with_mutation_response_headers(
        &self,
        mut mutation: MutationResponse,
        context: &crate::RequestContext,
    ) -> Response<MutationResponse> {
        let active = self.catalog.active_for(&context.project_id);
        let receipt = if let Some(receipt) = mutation.write_receipt.as_ref() {
            crate::runtime::consistency::WriteReceipt::from_proto(receipt)
        } else if !mutation.write_receipt_json.trim().is_empty() {
            serde_json::from_str::<crate::runtime::consistency::WriteReceipt>(
                &mutation.write_receipt_json,
            )
            .unwrap_or_else(|_| crate::runtime::consistency::WriteReceipt::empty())
        } else {
            self.runtime_snapshot()
                .current_write_receipt(&active.metadata.checksum)
                .await
        };
        // Automatic read-after-write: this caller's next default read on this
        // node is fenced on the write's primary position (or sent to the
        // primary when the position is unknown).
        self.runtime_snapshot()
            .record_own_write(context, &receipt.source_lsn);
        let receipt_json = serde_json::to_string(&receipt).unwrap_or_default();
        mutation.write_receipt_json = receipt_json.clone();
        mutation.write_receipt = Some(receipt.to_proto());
        let mut response = self.with_catalog_response_headers(Response::new(mutation), context);
        insert_write_receipt_header(response.metadata_mut(), &receipt_json);
        response
    }

    pub(crate) async fn execute_with_channel<F, Fut, T>(
        &self,
        op: crate::runtime::channels::OperationChannel,
        f: F,
    ) -> Result<T, Status>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, Status>>,
    {
        self.execute_with_channel_scoped(op, None, None, f).await
    }

    pub(crate) async fn execute_with_channel_scoped<F, Fut, T>(
        &self,
        op: crate::runtime::channels::OperationChannel,
        context: Option<&crate::RequestContext>,
        backend: Option<&str>,
        f: F,
    ) -> Result<T, Status>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, Status>>,
    {
        let runtime = self.runtime_snapshot();
        let channels = runtime.channels();
        let project = context
            .map(|context| context.project_id.as_str())
            .unwrap_or("default");
        let tenant = context
            .map(|context| context.tenant_id.as_str())
            .unwrap_or("anonymous");
        let tenant_hash = tenant_hash_label(tenant);
        let backend_label = backend
            .or_else(|| context.and_then(|context| non_empty(&context.target_backend)))
            .unwrap_or("default");
        let instance_label = context
            .and_then(|context| non_empty(&context.target_instance))
            .unwrap_or("default");
        let cost = op.default_cost();
        let _permit = match channels
            .acquire_fair_with_backpressure(
                op,
                context.map(|context| context.tenant_id.as_str()),
                context.map(|context| context.project_id.as_str()),
                Some(backend_label),
                context.map(|context| context.target_instance.as_str()),
                cost,
            )
            .await
        {
            Ok(permit) => {
                self.metrics.record_fair_admission(
                    project,
                    &tenant_hash,
                    backend_label,
                    instance_label,
                    op.as_str(),
                    "accepted",
                );
                self.metrics.add_fair_cost(
                    project,
                    &tenant_hash,
                    backend_label,
                    instance_label,
                    op.as_str(),
                    f64::from(cost),
                );
                permit
            }
            Err(e) => {
                self.metrics.inc_channel_rejected(op.as_str());
                self.metrics.record_fair_admission(
                    project,
                    &tenant_hash,
                    backend_label,
                    instance_label,
                    op.as_str(),
                    "rejected",
                );
                return Err(e);
            }
        };

        let execution_metrics = crate::runtime::metrics::ChannelExecutionMetrics::new(
            self.metrics.clone(),
            op.as_str(),
        );

        let timeout_secs = channels.deadline_secs(op, backend);
        let res = tokio::time::timeout(Duration::from_secs(timeout_secs), f()).await;

        drop(execution_metrics);

        match res {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(e)) => Err(e),
            Err(_) => {
                self.metrics.inc_channel_timeout(op.as_str());
                Err(crate::runtime::executor_utils::deadline_exceeded_status(
                    backend_label,
                    format!("{} channel", op.as_str()),
                    crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                    format!("{} channel timeout", op.as_str()),
                ))
            }
        }
    }
}

fn service_metrics_recorder() -> Arc<dyn MetricsRecorder> {
    match PrometheusMetrics::new() {
        Ok(metrics) => Arc::new(metrics),
        Err(err) => {
            tracing::warn!("prometheus metrics disabled: {err}");
            Arc::new(NoopMetrics)
        }
    }
}

async fn admit_stream_batch_item(
    channels: &crate::runtime::channels::ChannelManager,
    metrics: &Arc<dyn MetricsRecorder>,
    context: &crate::RequestContext,
    op: crate::runtime::channels::OperationChannel,
    backend: &'static str,
) -> Result<crate::runtime::channels::ChannelPermit, Status> {
    let project = non_empty(&context.project_id).unwrap_or("default");
    let tenant_hash = tenant_hash_label(&context.tenant_id);
    let instance = non_empty(&context.target_instance).unwrap_or("default");
    match channels
        .acquire_fair_with_backpressure(
            op,
            Some(&context.tenant_id),
            Some(&context.project_id),
            Some(backend),
            Some(&context.target_instance),
            op.default_cost(),
        )
        .await
    {
        Ok(permit) => {
            metrics.record_fair_admission(
                project,
                &tenant_hash,
                backend,
                instance,
                op.as_str(),
                "accepted",
            );
            metrics.add_fair_cost(
                project,
                &tenant_hash,
                backend,
                instance,
                op.as_str(),
                f64::from(op.default_cost()),
            );
            Ok(permit)
        }
        Err(err) => {
            metrics.inc_channel_rejected(op.as_str());
            metrics.record_fair_admission(
                project,
                &tenant_hash,
                backend,
                instance,
                op.as_str(),
                "rejected",
            );
            Err(err)
        }
    }
}

fn check_backend_capability(
    backend: &str,
    operation: &str,
    capability_fn: impl Fn(&crate::planning::backend::BackendCapability) -> bool,
) -> Result<(), Status> {
    use crate::planning::backend::BackendKind;
    let backend_base = backend_selector_base(backend);
    let Some(kind) = BackendKind::from_store_kind("", backend_base) else {
        return Err(unknown_backend_status(backend));
    };
    let state = crate::backend::support_state_for_kind(&kind);
    if !state.is_runtime_supported() {
        return Err(backend_runtime_unsupported_status(
            backend,
            operation,
            state.diagnostic(kind.as_str()),
        ));
    }
    let cap = kind.capabilities();
    if capability_fn(&cap) {
        Ok(())
    } else {
        Err(crate::runtime::executor_utils::capability_status(
            backend,
            operation,
            crate::backend::UNSUPPORTED_OPERATION_CODE,
            format!(
                "{}: backend '{backend}' does not support operation '{operation}'",
                crate::backend::UNSUPPORTED_OPERATION_CODE
            ),
        ))
    }
}

fn check_generic_dispatch_operation(backend: &str, operation: &str) -> Result<(), Status> {
    use crate::planning::backend::BackendKind;
    let backend_base = backend_selector_base(backend);
    let Some(kind) = BackendKind::from_store_kind("", backend_base) else {
        return Err(unknown_backend_status(backend));
    };
    let state = crate::backend::support_state_for_kind(&kind);
    if !state.is_runtime_supported() {
        return Err(backend_runtime_unsupported_status(
            backend,
            operation,
            state.diagnostic(kind.as_str()),
        ));
    }
    let supported = match operation {
        "ping" | "probe" | "ensure_resource" | "drop_resource" | "list_resources" | "query"
        | "mutate" | "transaction" | "search" | "get_object" | "put_object" | "delete_object" => {
            kind.supports_operation(operation)
        }
        other => {
            return Err(unknown_generic_operation_status(other));
        }
    };
    if supported {
        Ok(())
    } else {
        Err(crate::runtime::executor_utils::capability_status(
            backend,
            operation,
            crate::backend::UNSUPPORTED_OPERATION_CODE,
            format!(
                "{}: backend '{backend}' does not support operation '{operation}'",
                crate::backend::UNSUPPORTED_OPERATION_CODE
            ),
        ))
    }
}

fn backend_runtime_unsupported_status(backend: &str, operation: &str, message: String) -> Status {
    crate::runtime::executor_utils::capability_status(
        backend,
        operation,
        "backend_runtime_support",
        message,
    )
}

fn unknown_backend_status(backend: &str) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        format!("unknown backend '{backend}'"),
        [("backend", "must name a supported backend")],
    )
}

fn unknown_generic_operation_status(operation: &str) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        format!(
            "unknown operation '{operation}'; allowed: ping, probe, ensure_resource, drop_resource, list_resources, query, mutate, transaction, search, get_object, put_object, delete_object"
        ),
        [(
            "operation",
            "must be a supported generic dispatch operation",
        )],
    )
}

fn backend_selector_base(selector: &str) -> &str {
    selector
        .split_once(':')
        .map(|(backend, _)| backend)
        .or_else(|| selector.split_once('.').map(|(backend, _)| backend))
        .unwrap_or(selector)
}

fn bounded_list_limit(limit: i32) -> i32 {
    if limit <= 0 { 100 } else { limit.min(1000) }
}

fn non_empty(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

fn catalog_compatibility_status(operation: &str, message: String) -> Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::FailedPrecondition,
        "catalog",
        operation,
        "catalog_version_incompatible",
        message,
    )
}

/// A data-plane authorization denial carrying reason `UDB_POLICY_DENIED` and
/// `missing.rule`: the action + object an allow rule must name for this call
/// (the Casbin action is the RPC method, the object the message type), plus
/// the decision's closest caller-tenant rule and failed attributes.
fn data_plane_denial(
    operation: &str,
    decision: crate::runtime::authz::Decision,
    action: &str,
    resource: &crate::runtime::authz::ResourceRef,
    stale_snapshot: Option<&str>,
) -> Status {
    let rule = format!("{action} {}", resource.resource_name);
    let message = match stale_snapshot {
        Some(note) => format!("{}. {note}", decision.deny_reason),
        None => decision.deny_reason,
    };
    let mut missing = decision.missing;
    missing.insert("rule".to_string(), rule);
    let fields: Vec<(&str, &str)> = missing
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    crate::runtime::error_reasons::annotate_with(
        service_policy_denied(operation, decision.decision_id, message),
        crate::runtime::error_reasons::POLICY_DENIED,
        None,
        None,
        &fields,
    )
}

fn data_plane_purpose_required(operation: &str, action: &str, message_type: &str) -> Status {
    let rule = format!("{action} {message_type}");
    crate::runtime::error_reasons::annotate_with(
        service_policy_denied(operation, "purpose_required", "purpose is required"),
        crate::runtime::error_reasons::POLICY_DENIED,
        None,
        None,
        &[("purpose", ""), ("rule", rule.as_str())],
    )
}

fn service_policy_denied(
    operation: impl Into<String>,
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        operation,
        policy_decision_id,
        message,
    )
}

/// Require that the caller carries the `udb:admin` scope (or a matching
/// wildcard) for admin-only RPCs. Delegates to [`SecurityContext::has_scope`],
/// which honors the exact `udb:admin` scope as well as the `udb:*` and `*`
/// wildcards. On failure returns a `permission_denied` `Status`; call sites map
/// it through their own `record_grpc(...)` so per-method metrics stay accurate.
/// Whether operations that change the server for every tenant take a platform admin
/// (`UDB_SERVER_OPERATIONS_PLATFORM_ADMIN_ONLY`): on unless it is set to `false`.
fn server_operations_platform_admin_only() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        !std::env::var("UDB_SERVER_OPERATIONS_PLATFORM_ADMIN_ONLY").is_ok_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
    })
}

/// [`require_admin_scope`] for an operation that is not limited to the caller's
/// tenant: shared resources, the schema of a project, event delivery.
fn require_server_operator(
    security: &SecurityContext,
    operation: &'static str,
) -> Result<(), Status> {
    require_admin_scope(security)?;
    server_operator_decision(security, operation, server_operations_platform_admin_only())
}

fn server_operator_decision(
    security: &SecurityContext,
    operation: &'static str,
    platform_admin_only: bool,
) -> Result<(), Status> {
    if security.confined_tenant().is_none() {
        return Ok(());
    }
    if platform_admin_only {
        return Err(service_policy_denied(
            operation,
            "server_operation_platform_admin",
            "this operation affects every tenant and takes a platform admin; until your deploy \
             credential is one, UDB_SERVER_OPERATIONS_PLATFORM_ADMIN_ONLY=false on the broker \
             also lets a tenant's administrator run it",
        ));
    }
    tracing::warn!(
        target: "udb.audit.authz",
        operation,
        tenant_id = %security.tenant_id,
        user_id = %security.user_id,
        service_identity = %security.service_identity,
        "an administrator of one tenant ran an operation that affects every tenant, because \
         UDB_SERVER_OPERATIONS_PLATFORM_ADMIN_ONLY is off"
    );
    Ok(())
}

#[cfg(test)]
mod server_operator_tests {
    use super::*;

    #[test]
    fn a_tenant_admin_is_refused_only_when_the_setting_is_on() {
        let caller = |scope: &str| SecurityContext {
            tenant_id: "acme".to_string(),
            scopes: vec!["udb:admin".to_string(), scope.to_string()],
            ..Default::default()
        };
        let tenant_admin = caller("udb:*");
        assert!(server_operator_decision(&tenant_admin, "DropResource", false).is_ok());
        let refused = server_operator_decision(&tenant_admin, "DropResource", true)
            .expect_err("a tenant admin");
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        let platform = caller("udb:platform_admin");
        assert!(server_operator_decision(&platform, "DropResource", true).is_ok());
    }
}

fn require_admin_scope(security: &SecurityContext) -> Result<(), Status> {
    if security.has_scope("udb:admin") {
        Ok(())
    } else {
        Err(service_policy_denied(
            "admin_scope",
            "admin_scope_required",
            "scope udb:admin is required",
        ))
    }
}

fn rls_bypass_ack(spec_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(spec_json)
        .ok()
        .and_then(|value| {
            value
                .get("udb_allow_rls_bypass")
                .or_else(|| value.get("allow_rls_bypass"))
                .and_then(|flag| flag.as_bool())
        })
        .unwrap_or(false)
}

fn contains_rls_bypass_sql(spec_json: &str) -> bool {
    let lower = spec_json.to_ascii_lowercase();
    lower.contains("truncate ")
        || lower.contains(" truncate")
        || lower.contains(" cascade")
        || lower.contains("disable row level security")
        || lower.contains("alter table")
        || lower.contains("drop table")
        || lower.contains("create unique index")
        || lower.contains(" unique ")
        || lower.contains(" primary key")
}

fn guard_rls_bypass_operation(operation: &str, spec_json: &str) -> Result<(), Status> {
    let bypass_like = matches!(operation, "drop_resource")
        || (matches!(operation, "query" | "mutate" | "transaction")
            && contains_rls_bypass_sql(spec_json));
    if bypass_like && !rls_bypass_ack(spec_json) {
        return Err(crate::runtime::executor_utils::policy_status(
            "generic_dispatch_rls_bypass",
            "rls_bypass_review_required",
            "operation may bypass tenant isolation/RLS; set spec_json.udb_allow_rls_bypass=true after explicit tenant-scope review",
        ));
    }
    Ok(())
}

#[derive(Clone)]
struct WebrtcPeerTokenAuth {
    security: SecurityConfig,
}

impl WebrtcPeerTokenAuth {
    fn new() -> Self {
        Self {
            security: SecurityConfig::current(),
        }
    }
}

impl tonic::service::Interceptor for WebrtcPeerTokenAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let metadata = request.metadata();
        let auth_header = metadata
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        let token = auth_header.strip_prefix("Bearer ").ok_or_else(|| {
            Status::unauthenticated(
                "missing or invalid authorization header (WebRTC peer bearer required)",
            )
        })?;
        let claims =
            validate_bearer_token(&self.security, token).map_err(Status::unauthenticated)?;
        let scopes = claims.resolved_scopes();
        let allowed = scopes.iter().any(|scope| {
            matches!(
                scope.as_str(),
                "*" | "udb:*" | "udb:webrtc:*" | "udb:webrtc:peer" | "udb:webrtc:signal"
            )
        });
        if !allowed {
            return Err(service_policy_denied(
                "webrtc_peer_token",
                "webrtc_peer_scope_required",
                "scope udb:webrtc:peer or udb:webrtc:signal is required",
            ));
        }
        if let Some(header_tenant) = metadata
            .get("x-tenant-id")
            .and_then(|value| value.to_str().ok())
            && !header_tenant.trim().is_empty()
            && claims.tenant_id.as_deref().unwrap_or_default() != header_tenant
        {
            return Err(service_policy_denied(
                "webrtc_peer_token",
                "webrtc_peer_tenant_mismatch",
                "x-tenant-id must match the peer token tenant",
            ));
        }
        Ok(request)
    }
}

fn tenant_hash_label(tenant: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(tenant.as_bytes());
    let digest = hasher.finalize();
    digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
}

fn page_offset(page_token: &str) -> i32 {
    page_token.parse::<i32>().unwrap_or_default().max(0)
}

fn next_page_token(offset: i32, limit: i32, returned: i32) -> String {
    if returned >= limit {
        (offset + returned).to_string()
    } else {
        String::new()
    }
}

pub fn context_from_metadata(metadata: &tonic::metadata::MetadataMap) -> crate::RequestContext {
    let header = |name: &str| {
        metadata
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string()
    };
    crate::RequestContext {
        tenant_id: header("x-tenant-id"),
        purpose: header("x-purpose"),
        correlation_id: header("x-correlation-id"),
        user_id: header("x-user-id"),
        project_id: header("x-udb-project-id"),
        scopes: header("x-scopes")
            .split(',')
            .map(str::trim)
            .filter(|scope| !scope.is_empty())
            .map(ToString::to_string)
            .collect(),
        consistency: header("x-udb-consistency"),
        max_replica_lag_ms: header("x-udb-max-replica-lag-ms")
            .parse::<u64>()
            .unwrap_or_default(),
        client_catalog_version: header("x-udb-client-catalog-version"),
        target_backend: header("x-udb-target-backend"),
        target_instance: header("x-udb-target-instance"),
        routing_policy: header("x-udb-routing-policy"),
        primary_read: matches!(
            header("x-udb-primary-read").to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        eventual_consistency_allowed: matches!(
            header("x-udb-eventual-consistency-allowed")
                .to_ascii_lowercase()
                .as_str(),
            "1" | "true" | "yes" | "on"
        ) || matches!(
            header("x-udb-consistency")
                .to_ascii_lowercase()
                .replace('-', "_")
                .as_str(),
            "eventual" | "eventual_consistency"
        ),
        read_fence_json: header("x-udb-read-fence"),
        service_identity: header("x-service-identity"),
        decision_id: String::new(),
    }
}

fn backend_instance_status(
    instance: &crate::runtime::core::RuntimeBackendInstance,
) -> BackendInstanceStatus {
    BackendInstanceStatus {
        backend: instance.backend.clone(),
        instance_name: instance.name.clone(),
        role: instance.role.clone(),
        enabled: instance.enabled,
        configured: instance.configured,
        connected: instance.connected,
        read_weight: instance.read_weight,
        write_weight: instance.write_weight,
        labels: instance.labels.clone(),
        capabilities: instance.capabilities.clone(),
        routing_status: if !instance.enabled {
            "disabled".to_string()
        } else if instance.circuit_open {
            "circuit_open".to_string()
        } else if instance.connected {
            "available".to_string()
        } else if instance.configured {
            "degraded".to_string()
        } else {
            "unconfigured".to_string()
        },
        healthy: instance.healthy,
        circuit_open: instance.circuit_open,
    }
}

fn parse_catalog_manifest_payload(bytes: &[u8]) -> Result<CatalogManifest, Status> {
    if bytes.is_empty() {
        return Err(crate::runtime::executor_utils::invalid_argument_fields(
            "manifest_json is required",
            [(
                "manifest_json",
                "must contain a CatalogManifest JSON payload",
            )],
        ));
    }
    serde_json::from_slice::<CatalogManifest>(bytes).map_err(|err| {
        crate::runtime::executor_utils::invalid_argument_fields(
            format!("manifest_json is not a CatalogManifest: {err}"),
            [("manifest_json", "must decode as a CatalogManifest")],
        )
    })
}

fn catalog_payload_version(
    bytes: &[u8],
    manifest: &CatalogManifest,
    fallback_active_version: &str,
) -> String {
    if !bytes.is_empty()
        && let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes)
        && let Some(version) = value.get("version").and_then(|v| v.as_str())
        && !version.trim().is_empty()
    {
        return version.trim().to_string();
    }
    if !fallback_active_version.trim().is_empty() {
        return fallback_active_version.trim().to_string();
    }
    if !manifest.generator_version.trim().is_empty() {
        return format!("generator-{}", manifest.generator_version.trim());
    }
    if !manifest.checksum_sha256.trim().is_empty() {
        return manifest.checksum_sha256.chars().take(12).collect();
    }
    "unversioned".to_string()
}

/// Optional Unix-domain-socket DataBroker listener for co-located clients (e.g.
/// a PHP sidecar) — removes the TCP/loopback+NAT hop that dominates the per-RPC
/// latency for a same-host caller (PERF_TODO §3). OFF unless `UDB_DATA_UDS_PATH`
/// is set; Unix-only. The SAME security/timeout/concurrency tower layer wraps it
/// (the UDS path NEVER bypasses `MethodSecurityLayer`/auth — it is a transport
/// swap, not a trust boundary). A bind failure logs and is non-fatal: the TCP
/// listener keeps serving. Returns `None` when unconfigured so the caller can
/// `let _ =` it without branching.
#[cfg(unix)]
fn spawn_uds_data_plane(
    service: DataBrokerService,
    grpc_timeout: Duration,
    grpc_max_concurrent: usize,
    max_message_bytes: usize,
) -> Option<tokio::task::JoinHandle<()>> {
    let path = std::env::var("UDB_DATA_UDS_PATH")
        .ok()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())?;
    Some(tokio::spawn(async move {
        // A stale socket file from a prior run makes bind() fail with EADDRINUSE;
        // remove it first (best-effort — a missing file is the normal case).
        let _ = tokio::fs::remove_file(&path).await;
        let listener = match tokio::net::UnixListener::bind(&path) {
            Ok(listener) => listener,
            Err(err) => {
                tracing::error!(
                    uds_path = %path,
                    error = %err,
                    "UDB UDS data-plane bind failed; TCP listener still serving"
                );
                return;
            }
        };
        tracing::info!(uds_path = %path, "UDB DataBroker UDS listener ready");
        // Turn the accept loop into an `incoming` stream of connections for
        // tonic. `futures::stream::unfold` avoids needing tokio-stream's `net`
        // feature; `tokio::net::UnixStream` implements tonic's `Connected`.
        let incoming = futures::stream::unfold(listener, |listener| async move {
            let conn = listener.accept().await.map(|(stream, _addr)| stream);
            Some((conn, listener))
        });
        // Rebuild the SAME layer stack the TCP listener uses (security is applied
        // by the wrapped services + this timeout/concurrency envelope).
        let layer = tower::ServiceBuilder::new()
            .layer(crate::runtime::otel::TraceExtractLayer::new())
            // fix_plan §1: ONE async credential-resolution pass (scoped API keys,
            // registered mTLS bindings) whose verified outcome rides the request
            // extensions; the sync security layer only consumes it.
            .layer(crate::runtime::credential_layer::CredentialResolveLayer::new())
            .timeout(grpc_timeout)
            .concurrency_limit(grpc_max_concurrent)
            .into_inner();
        let reflection = match tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(UDB_FILE_DESCRIPTOR_SET)
            .build_v1()
        {
            Ok(reflection) => reflection,
            Err(err) => {
                tracing::error!(error = %err, "UDB UDS reflection build failed; UDS listener aborted");
                return;
            }
        };
        if let Err(err) = grpc_server_builder()
            .layer(layer)
            .add_service(reflection)
            .add_service(
                DataBrokerServer::new(service)
                    .max_decoding_message_size(max_message_bytes)
                    .max_encoding_message_size(max_message_bytes),
            )
            .serve_with_incoming_shutdown(incoming, shutdown_signal())
            .await
        {
            tracing::error!(uds_path = %path, error = %err, "UDB UDS data-plane listener exited with error");
        }
    }))
}

/// Every native control-plane service the internal listener mounts. `serve()`
/// builds these (some with startup side effects, e.g. the authz snapshot warmer)
/// and hands them here; live tests build them from a broker via `from_broker`.
/// Both then mount through [`Self::into_routes`], so the served test stack and
/// production cannot drift on which services exist or how they are wrapped.
struct NativeControlPlaneServices {
    authn: auth_service::AuthnServiceImpl,
    authz: auth_service::AuthzServiceImpl,
    api_key: auth_service::ApiKeyServiceImpl,
    identity_provider: auth_service::IdentityProviderServiceImpl,
    control_plane: auth_service::ControlPlaneServiceImpl,
    tenant: tenant_service::TenantServiceImpl,
    lock: lock_service::LockServiceImpl,
    messaging: messaging_service::MessagingServiceImpl,
    scheduler: scheduler_service::SchedulerServiceImpl,
    vault: vault_service::VaultServiceImpl,
    cache: cache_service::CacheServiceImpl,
    webhook: webhook_service::WebhookServiceImpl,
    backup: backup_service::BackupServiceImpl,
    search: search_service::SearchServiceImpl,
    config: config_service::ConfigServiceImpl,
    metering: metering_service::MeteringServiceImpl,
    livequery: livequery_service::LiveQueryServiceImpl,
    workflow: workflow_service::WorkflowServiceImpl,
    embedding: embedding_service::EmbeddingServiceImpl,
    notification: notification_service::NotificationServiceImpl,
    analytics: analytics_service::AnalyticsServiceImpl,
    storage: storage_service::StorageServiceImpl,
    asset: asset_service::AssetServiceImpl,
    webrtc: webrtc_service::WebrtcServiceImpl,
}

impl NativeControlPlaneServices {
    /// Build every native service from one broker, the way `serve()` does, for
    /// tests that drive the served native plane.
    #[cfg(test)]
    fn from_broker(service: &DataBrokerService) -> Self {
        let (authn, authz, api_key) = service.build_auth_services();
        Self {
            authn,
            authz,
            api_key,
            identity_provider: service.build_identity_provider_service(),
            control_plane: service.build_control_plane_service(),
            tenant: service.build_tenant_service(),
            lock: service.build_lock_service(),
            messaging: service.build_messaging_service(),
            scheduler: service.build_scheduler_service(),
            vault: service.build_vault_service(),
            cache: service.build_cache_service(),
            webhook: service.build_webhook_service(),
            backup: service.build_backup_service(),
            search: service.build_search_service(),
            config: service.build_config_service(),
            metering: service.build_metering_service(),
            livequery: service.build_livequery_service(),
            workflow: service.build_workflow_service(),
            embedding: service.build_embedding_service(),
            notification: service.build_notification_service(),
            analytics: service.build_analytics_service(),
            storage: service.build_storage_service(),
            asset: service.build_asset_service(),
            webrtc: service.build_webrtc_service(),
        }
    }

    /// Mount every native control-plane service behind the proto-driven
    /// method-security layer. The caller adds the transport layers (credential
    /// resolution, timeouts) and, in production, the listener health service.
    fn into_routes(self, msec: &method_security::MethodSecurityLayer) -> tonic::service::Routes {
        // The broker's own notifications (auth codes) go through the same
        // NotificationService instance the RPCs serve.
        let notification = std::sync::Arc::new(self.notification);
        tonic::service::Routes::new(msec.wrap(auth_service::AuthnServiceServer::new(
            self.authn.with_system_notifier(notification.clone()),
        )))
        .add_service(msec.wrap(auth_service::AuthzServiceServer::new(self.authz)))
        .add_service(msec.wrap(auth_service::ApiKeyServiceServer::new(self.api_key)))
        .add_service(msec.wrap(auth_service::IdentityProviderServiceServer::new(
            self.identity_provider,
        )))
        .add_service(msec.wrap(auth_service::ControlPlaneServiceServer::new(
            self.control_plane,
        )))
        .add_service(msec.wrap(tenant_service::TenantServiceServer::new(self.tenant)))
        .add_service(msec.wrap(lock_service::LockServiceServer::new(self.lock)))
        .add_service(msec.wrap(messaging_service::MessagingServiceServer::new(
            self.messaging,
        )))
        .add_service(msec.wrap(scheduler_service::SchedulerServiceServer::new(
            self.scheduler,
        )))
        .add_service(msec.wrap(vault_service::VaultServiceServer::new(self.vault)))
        .add_service(msec.wrap(cache_service::CacheServiceServer::new(self.cache)))
        .add_service(msec.wrap(webhook_service::WebhookServiceServer::new(self.webhook)))
        .add_service(msec.wrap(backup_service::BackupServiceServer::new(self.backup)))
        .add_service(msec.wrap(search_service::SearchServiceServer::new(self.search)))
        .add_service(msec.wrap(config_service::ConfigServiceServer::new(self.config)))
        .add_service(msec.wrap(metering_service::MeteringServiceServer::new(self.metering)))
        .add_service(msec.wrap(livequery_service::LiveQueryServiceServer::new(
            self.livequery,
        )))
        .add_service(msec.wrap(workflow_service::WorkflowServiceServer::new(self.workflow)))
        .add_service(msec.wrap(embedding_service::EmbeddingServiceServer::new(
            self.embedding,
        )))
        .add_service(
            msec.wrap(notification_service::NotificationServiceServer::from_arc(
                notification,
            )),
        )
        .add_service(msec.wrap(analytics_service::AnalyticsServiceServer::new(
            self.analytics,
        )))
        .add_service(msec.wrap(storage_service::StorageServiceServer::new(self.storage)))
        .add_service(msec.wrap(asset_service::AssetServiceServer::new(self.asset)))
        // WebRTC ships five tonic services on one (Clone) impl; each mounts with
        // the same proto-driven method-security layer.
        .add_service(msec.wrap(webrtc_service::RoomServiceServer::new(self.webrtc.clone())))
        .add_service(msec.wrap(webrtc_service::PeerServiceServer::new(self.webrtc.clone())))
        .add_service(msec.wrap(webrtc_service::TrackServiceServer::new(self.webrtc.clone())))
        .add_service(msec.wrap(webrtc_service::TurnServiceServer::new(self.webrtc.clone())))
        .add_service(msec.wrap(webrtc_service::SignalingServiceServer::new(self.webrtc)))
    }
}

/// Every refusal `serve` decides before it changes anything, apart from the schema
/// lifecycle. `serve` and [`would_start`] both call it, so they cannot disagree.
async fn startup_gates(
    runtime: &DataBrokerRuntime,
    runtime_config: &crate::runtime::config::UdbConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    // Storage layout (C5): objects written before tenant-namespaced keys are
    // invisible to the object RPCs. Warn by default; UDB_STORAGE_LAYOUT_STRICT
    // refuses to start until `udb migrate storage` has copied them.
    #[cfg(feature = "s3")]
    runtime
        .check_storage_layout_at_startup(
            &crate::runtime::core::storage_layout::StorageLayoutSettings {
                strict: std::env::var("UDB_STORAGE_LAYOUT_STRICT").is_ok_and(|value| {
                    matches!(
                        value.trim().to_ascii_lowercase().as_str(),
                        "1" | "true" | "yes" | "on"
                    )
                }),
                object_backend: std::env::var("UDB_STORAGE_OBJECT_BACKEND").ok(),
                bucket: std::env::var("UDB_STORAGE_BUCKET").ok(),
            },
        )
        .await
        .map_err(|err| {
            std::io::Error::other(format!("storage layout startup gate failed: {err}"))
        })?;
    // Encryption-at-rest key gate: when the key is mandatory (fail-closed
    // posture, UDB_ENV=production, or explicitly required) and none LOADED —
    // missing, undecodable, or a failed Vault export — refuse to start here,
    // naming UDB_ENCRYPTION_KEY, instead of failing at the first secret write.
    crate::runtime::preflight::enforce_encryption_key(runtime_config, runtime.init_report())?;
    // Size password-KDF admission now so a memory-limited container's warning
    // (naming UDB_PASSWORD_KDF_MAX_CONCURRENCY) is in the boot log.
    crate::runtime::authn::password_cpu::init_admission();
    // Secure-transport gate (always fatal when the operator has explicitly
    // enabled UDB_REQUIRE_SECURE_TRANSPORT / UDB_MTLS_REQUIRED but left certs
    // unconfigured).
    let transport_violation = validate_secure_transport(&runtime_config.service).err();
    // A staged-rollout setting that contradicts the required transport is an
    // operator error in any posture: neither side is silently picked.
    runtime_config
        .service
        .tls
        .validate_rollout(
            runtime_config.service.require_secure_transport,
            any_mtls_required(&runtime_config.service),
        )
        .map_err(|err| {
            std::io::Error::other(format!("secure transport startup gate failed: {err}"))
        })?;
    {
        let security = crate::runtime::security::SecurityConfig::current();
        if security.hardened_transport() && !security.is_production() {
            tracing::warn!(
                "TLS and service identity are required, and UDB_ENV names a non-production \
                 environment: the production-only gates (raw dispatch, test identity providers, \
                 OTP dev echo, WebAuthn origin) are off. Before 0.6.27 these two settings turned \
                 them on; set UDB_ENV=production to keep them, and UDB_FAIL_CLOSED=true for \
                 fail-closed lookups"
            );
        }
    }
    if let Some(err) = &transport_violation {
        // Explicit secure-transport request without certs is a hard error
        // regardless of posture (matches prior behavior).
        if runtime_config.service.require_secure_transport || runtime_config.service.mtls_required {
            return Err(std::io::Error::other(format!(
                "secure transport startup gate failed: {err}"
            ))
            .into());
        }
    }
    // Phase 5 fail-closed posture gate: in production / fail-closed mode a
    // non-empty production-validation or secure-transport violation list ABORTS
    // startup. In a dev posture (not production, not fail-closed) these are
    // advisory only, so a plaintext local deployment is still permitted.
    {
        let transport = transport_violation.into_iter().collect::<Vec<_>>();
        let violations = crate::runtime::security::hardened_startup_violations(&transport);
        if violations.is_empty() {
            // Dev posture (or clean prod): if there were advisory findings, surface
            // them without aborting.
            if !transport.is_empty()
                || crate::runtime::security::SecurityConfig::current()
                    .validate_production()
                    .is_err()
            {
                tracing::warn!(
                    "security posture advisory (not enforced in dev mode): set UDB_ENV=production \
                     or UDB_FAIL_CLOSED to make these fatal"
                );
            }
        } else {
            return Err(std::io::Error::other(format!(
                "production/secure-transport startup gate failed (enterprise mode refuses \
                 insecure transport): {}",
                violations.join("; ")
            ))
            .into());
        }
    }
    // Phase 5 / urgent_fix #3: compliance-profile startup gate. When an operator
    // selects a profile (`UDB_COMPLIANCE_PROFILE=soc2|iso27001|pci_hipaa`), validate
    // it against actual deployment facts and REFUSE to serve on violation — making
    // the profile an enforced runtime posture, not a documentation claim. Previously
    // `validate_compliance_profile` was only exercised by tests.
    {
        let raw_profile = std::env::var("UDB_COMPLIANCE_PROFILE").unwrap_or_default();
        match crate::runtime::security::selected_compliance_profile() {
            Some(profile) => {
                let cfg = crate::runtime::security::SecurityConfig::current();
                // C12: the encryption-at-rest fact must reflect REAL configured
                // keys, not the `current_encryption_key_id="default"` placeholder.
                let encryption_configured = !runtime_config.encryption.keys.is_empty();
                let facts = cfg.compliance_profile_facts(encryption_configured);
                if let Err(violations) = cfg.validate_compliance_profile(profile, &facts) {
                    return Err(std::io::Error::other(format!(
                        "compliance profile '{}' startup gate failed: {}",
                        profile.as_str(),
                        violations.join("; ")
                    ))
                    .into());
                }
                tracing::info!(profile = profile.as_str(), "compliance profile gate passed");
            }
            None if !raw_profile.trim().is_empty()
                && !raw_profile.trim().eq_ignore_ascii_case("none") =>
            {
                return Err(std::io::Error::other(format!(
                    "unknown UDB_COMPLIANCE_PROFILE '{}' (expected soc2 | iso27001 | pci_hipaa)",
                    raw_profile.trim()
                ))
                .into());
            }
            None => {}
        }
    }
    // urgent_fix #30: backup / replication tenant-scope startup gate. UDB does not
    // perform bulk data movement in-process (the external DBs / operator do — §0
    // doctrine: "databases own data replication"); UDB owns the tenant-scope
    // CONTRACT for it. When a backup DB is configured, REACH the fail-closed
    // `tenant_movement` guard at startup so the contract is enforced runtime
    // behavior, not a test-only validator: a backup copies the whole broker store
    // across tenants, so an enterprise deployment must EITHER scope it to one
    // tenant (`UDB_BACKUP_TENANT_ID`) OR explicitly acknowledge the privileged
    // cross-tenant copy (`UDB_ALLOW_CROSS_TENANT_BACKUP=true`), else we refuse to
    // serve.
    if runtime_config.has_backup() {
        let backup_tenant = std::env::var("UDB_BACKUP_TENANT_ID").unwrap_or_default();
        let backup_tenant = backup_tenant.trim();
        let privileged = std::env::var("UDB_ALLOW_CROSS_TENANT_BACKUP")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        let movement = crate::runtime::tenant_movement::TenantMovementRequest {
            operation: crate::runtime::tenant_movement::TenantMovementOperation::BackupExport,
            tenant_id: backup_tenant,
            target_tenant_id: None,
            tenant_filter_present: !backup_tenant.is_empty(),
            privileged_cross_tenant: privileged,
        };
        match crate::runtime::tenant_movement::validate_tenant_movement_scope(&movement) {
            Ok(()) => tracing::info!(
                tenant_scoped = !backup_tenant.is_empty(),
                privileged_cross_tenant = privileged,
                "backup tenant-scope gate passed"
            ),
            Err(violation) if crate::runtime::security::fail_closed_mode() => {
                return Err(std::io::Error::other(format!(
                    "backup tenant-scope startup gate failed: {violation}. Set \
                     UDB_BACKUP_TENANT_ID=<tenant> for a tenant-scoped backup, or \
                     UDB_ALLOW_CROSS_TENANT_BACKUP=true to acknowledge a privileged \
                     broker-wide backup."
                ))
                .into());
            }
            Err(violation) => tracing::warn!(
                violation = %violation,
                "backup tenant-scope advisory (not enforced in dev mode): set \
                 UDB_FAIL_CLOSED or UDB_ENV=production to make this fatal"
            ),
        }
    }
    // urgent_fix #34: resolve the descriptor-derived method-security registry
    // EAGERLY at startup so a corrupt/empty embedded descriptor fails fast here
    // (fail-closed) rather than lazily on the first RPC after we are already
    // serving. `method_security_registry()` aborts on a zero-service / undecodable
    // manifest via `descriptor_contract_manifest_static()`.
    let _ = crate::runtime::service::method_security::method_security_registry();

    if !runtime.postgres_configured() {
        // Distinguish "no PostgreSQL config supplied at all" from "config was
        // supplied (URL or libpq-style PGHOST/… components) but the server was
        // unreachable". `postgres_configured()` only flips true once the pool
        // actually connects, so a misleading "UDB_PG_DSN is required" used to be
        // emitted even when a perfectly valid DSN had been resolved.
        let primary = &runtime.config().primary;
        match crate::runtime::core::postgres_dsn_from_config(primary) {
            Some(resolved_dsn) => {
                return Err(format!(
                    "PostgreSQL startup health gate failed: a connection string was resolved \
                     ({}) but the database could not be reached. Verify the host/port, \
                     credentials and TLS settings.",
                    crate::generation::dsn::redact_dsn(&resolved_dsn)
                )
                .into());
            }
            None => {
                return Err(
                    "PostgreSQL startup health gate failed: no PostgreSQL configuration found. \
                     Provide a connection URL via UDB_PG_DSN / DATABASE_URL, or libpq-style \
                     component variables (PGHOST + PGDATABASE [+ PGUSER/PGPASSWORD/PGPORT/\
                     PGSSLMODE])."
                        .into(),
                );
            }
        }
    }
    // Fail fast on a malformed operator-supplied Casbin model (UDB_AUTHZ_CASBIN_MODEL[_PATH])
    // rather than denying every authorization at runtime.
    crate::runtime::authz::validate_casbin_model()
        .await
        .map_err(|err| std::io::Error::other(format!("authz startup gate failed: {err}")))?;
    if !runtime.qdrant_configured() {
        tracing::warn!("Qdrant startup health gate degraded: vector RPCs will return UNAVAILABLE");
    }
    #[cfg(feature = "s3")]
    if !runtime.s3_configured() {
        tracing::warn!(
            "S3/MinIO startup health gate degraded: object RPCs will return UNAVAILABLE"
        );
    }
    if runtime.pg_pool_clone().is_some() {
        runtime.check_catalog_provenance().await.map_err(|err| {
            std::io::Error::other(format!(
                "this version cannot serve the stored catalog, so it changed nothing: {}. The \
                 version that ran before still starts on this database",
                err.message()
            ))
        })?;
    }
    Ok(())
}

/// The answer of [`would_start`].
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct StartCheck {
    /// Whether a start of this version would get past every check made here.
    pub starts: bool,
    /// Why it would be refused, in the words of the start itself.
    pub reasons: Vec<String>,
    /// The release that last started on the schema recorded as current.
    pub ledger_version: Option<String>,
    /// What a start would change in the schema.
    pub pending: Vec<PendingStartChange>,
    pub warnings: Vec<String>,
    /// What only a real start can find out, because finding it out writes.
    pub not_checked: Vec<String>,
}

/// One change a start would apply, or refuse.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PendingStartChange {
    pub kind: String,
    pub object: String,
    /// `SafeAuto`, `RequiresReview` or `Blocked`.
    pub safety: String,
    pub reason: String,
}

fn pending_start_change(change: &crate::migration::diff::ChangeOperation) -> PendingStartChange {
    PendingStartChange {
        kind: format!("{:?}", change.kind),
        object: [&change.schema, &change.table, &change.column]
            .into_iter()
            .filter(|part| !part.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join("."),
        safety: format!("{:?}", change.safety),
        reason: change.blocked_reason.clone(),
    }
}

/// The errors of the report a failed start carries, or the message as it is.
fn start_refusal_reasons(err: String) -> Vec<String> {
    match serde_json::from_str::<crate::lifecycle::StartupLifecycleReport>(&err) {
        Ok(report) if !report.errors.is_empty() => report.errors,
        _ => vec![err],
    }
}

/// Whether `serve` with these protos and `config` would start, without changing
/// anything in the database: the checks `serve` itself runs before its first
/// change, then the schema lifecycle as a dry run that also refuses.
pub async fn would_start(
    config: crate::runtime::config::UdbConfig,
    manifest: CatalogManifest,
    schemas: Vec<ProtoSchema>,
) -> StartCheck {
    let mut check = StartCheck {
        not_checked: vec![
            "whether the database role may create and alter what the pending changes and the \
             broker's own system tables need"
                .to_string(),
            "whether the pending changes apply to the database (only a real apply proves it), \
             and the live verification that follows them"
                .to_string(),
            "the listener addresses and their TLS files, which are opened last".to_string(),
        ],
        ..StartCheck::default()
    };
    if let Err(err) = crate::runtime::preflight::enforce_expected_version() {
        check.reasons.push(err.to_string());
    }
    if let Err(err) = crate::runtime::transport_policy::enforce_at_startup(&config) {
        check.reasons.push(err.to_string());
    }
    let runtime = match DataBrokerRuntime::try_from_config_inspecting(config).await {
        Ok(runtime) => runtime,
        Err(err) => {
            check
                .reasons
                .push(format!("UDB startup config validation failed: {err}"));
            return check;
        }
    };
    let runtime_config = runtime.config().clone();
    native_registry::install_native_service_runtime_config(&runtime_config);
    if let Err(err) = startup_gates(&runtime, &runtime_config).await {
        check.reasons.push(err.to_string());
    }
    if runtime.postgres_configured() {
        match runtime.ledger_broker_version().await {
            Ok(version) => check.ledger_version = version,
            Err(err) => check.warnings.push(format!(
                "the schema ledger could not be read: {}",
                err.message()
            )),
        }
        match crate::control::lifecycle::pending_start_changes(&runtime, &manifest, &schemas).await
        {
            Ok(changes) => check.pending = changes.iter().map(pending_start_change).collect(),
            Err(err) => check
                .warnings
                .push(format!("the pending changes could not be planned: {err}")),
        }
        match crate::control::lifecycle::check_startup_lifecycle(
            &runtime,
            &manifest,
            &schemas,
            startup_bool_env("UDB_STARTUP_FORCE_SYNC"),
        )
        .await
        {
            Ok(report) => {
                check.warnings.extend(report.warnings);
                if let Err(err) = runtime.establish_identity_pools().await {
                    check.reasons.push(err);
                }
            }
            Err(err) => check.reasons.extend(start_refusal_reasons(err)),
        }
    }
    check.starts = check.reasons.is_empty();
    check
}

pub async fn serve(
    manifest: CatalogManifest,
    schemas: Vec<ProtoSchema>,
    addr: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    crate::runtime::preflight::enforce_expected_version()?;
    crate::runtime::transport_policy::enforce_at_startup(
        &crate::runtime::config::UdbConfig::from_merged_env(),
    )?;
    let runtime = DataBrokerRuntime::try_from_env().await.map_err(|err| {
        std::io::Error::other(format!("UDB startup config validation failed: {err}"))
    })?;
    let runtime_config = runtime.config().clone();
    native_registry::install_native_service_runtime_config(&runtime_config);
    // evaluate ALL enterprise prerequisites once, up front, and
    // emit a single consolidated report — instead of the operator discovering
    // them one-restart-at-a-time. Advisory only here (the per-capability guards
    // still enforce at use); `udb doctor --enterprise` runs the identical set.
    crate::runtime::preflight::log_findings(&crate::runtime::preflight::evaluate(
        &runtime_config,
        addr,
    ));
    startup_gates(&runtime, &runtime_config).await?;
    let system_report = runtime.ensure_system_catalog().await?;
    tracing::info!(
        schema = system_report.schema,
        statements_applied = system_report.statements_applied,
        "UDB internal system catalog is ready"
    );
    let prometheus_metrics = match PrometheusMetrics::new() {
        Ok(metrics) => Some(Arc::new(metrics)),
        Err(err) => {
            tracing::warn!("prometheus metrics disabled: {err}");
            None
        }
    };
    let metrics: Arc<dyn MetricsRecorder> = prometheus_metrics
        .as_ref()
        .map(|metrics| metrics.clone() as Arc<dyn MetricsRecorder>)
        .unwrap_or_else(|| Arc::new(NoopMetrics));
    let metrics_socket: SocketAddr = runtime_config.service.metrics_addr.parse()?;
    if let Some(prometheus_metrics) = prometheus_metrics.clone() {
        tokio::spawn(metrics_http_server(
            prometheus_metrics,
            runtime.clone(),
            metrics_socket,
            runtime_config.service.metrics_allowed_cidr.clone(),
        ));
    }
    tokio::spawn(cdc_metrics_poller(runtime.clone(), metrics.clone()));

    let lifecycle_state = Arc::new(RwLock::new(FsmState::Initialising));
    // Item 8: time the startup migration run and emit the (now wired) migration
    // metrics — run count by terminal status + run duration.
    let lifecycle_started = Instant::now();
    let startup_force_sync = startup_bool_env("UDB_STARTUP_FORCE_SYNC");
    let startup_dry_run = startup_bool_env("UDB_STARTUP_DRY_RUN");
    tracing::info!(
        startup_force_sync,
        startup_dry_run,
        "running UDB startup lifecycle"
    );
    // Carry the startup-report counts forward to the single "UDB DataBroker is
    // ready" line so success is as legible as failure. The match yields the
    // counts (Err diverges) so there is no unread placeholder assignment.
    let (ready_sql_artifacts, ready_vector_collections, ready_object_buckets) =
        match run_startup_lifecycle(
            &runtime,
            &manifest,
            &schemas,
            startup_force_sync,
            startup_dry_run,
        )
        .await
        {
            Ok(report) => {
                let elapsed = lifecycle_started.elapsed().as_secs_f64();
                metrics.inc_runs_total("completed");
                metrics.observe_run_duration("completed", elapsed);
                metrics.set_pending_files(report.pending_migration_files);
                for op in &report.migration_metric_operations {
                    metrics.inc_operations_total(&op.kind, &op.schema, &op.safety);
                    if op.safety == "blocked" || op.safety == "requires_review" {
                        metrics.set_blocked_operations(&op.schema, &op.kind, 1);
                    }
                }
                // Surface lint warnings the run accumulated (kind label is the
                // recorder's coarse "startup" bucket — detailed kinds are emitted by
                // the lint pass itself once instrumented).
                for _ in &report.warnings {
                    metrics.inc_lint_warnings("startup");
                }
                tracing::info!(
                    run_id = report.run_id,
                    applied_sql_artifacts = report.applied_sql_artifacts,
                    verified_tables = report.verified_tables,
                    "UDB startup lifecycle completed"
                );
                if let Ok(mut state) = lifecycle_state.write() {
                    *state = FsmState::Completed;
                }
                let counts = (
                    report.applied_sql_artifacts,
                    report.verified_vector_collections,
                    report.verified_object_buckets,
                );
                // Block 1 (auth_fix.md, change-point 1): seed the system authz
                // defaults the bootstrap admin path depends on — the global
                // `organization_owner` role + the `org_owner ⇒ allow(*, *)` policy.
                // Post-DDL so the tables exist, idempotent, every startup; skipped on
                // dry-run (it must not write). Non-fatal.
                // Before anything reads or seeds identity tables: a role that row
                // security filters there needs the identity pool.
                runtime
                    .establish_identity_pools()
                    .await
                    .map_err(std::io::Error::other)?;
                if !startup_dry_run {
                    if let Ok(pool) = runtime.pg_pool() {
                        let pool =
                            crate::runtime::system_scope::identity_pool("authz", pool.clone());
                        if let Err(err) = auth_service::seed_system_authz_defaults(&pool).await {
                            tracing::warn!(error = %err, "seed system authz defaults failed (non-fatal)");
                        }
                    }
                }
                counts
            }
            Err(err) => {
                metrics.inc_runs_total("error");
                metrics.observe_run_duration("error", lifecycle_started.elapsed().as_secs_f64());
                if let Ok(mut state) = lifecycle_state.write() {
                    *state = FsmState::Error;
                }
                return Err(err.into());
            }
        };
    if let Err(err) = runtime.ensure_postgres_canonical_store().await {
        let message = format!(
            "the PostgreSQL system store could not be registered: {err}. Writes with an \
             idempotency key and saga recovery need it, so the broker does not serve without it"
        );
        if !startup_dry_run {
            return Err(message.into());
        }
        tracing::warn!("{message}");
    }
    if runtime.pg_pool_clone().is_some() {
        runtime
            .upgrade_and_validate_catalog_provenance()
            .await
            .map_err(|err| {
                std::io::Error::other(format!(
                    "catalog provenance upgrade failed: {}",
                    err.message()
                ))
            })?;
    }
    runtime.mark_indeterminate_sagas().await;
    // Items 3/5/23/24: XA recovery — drive in-doubt ledger rows terminal and
    // run the ledger-aware presumed-abort sweep over aged `udb-%` prepared
    // transactions. Runs immediately at startup and then on every
    // `RecoveryConfig.interval` tick, lease-gated so exactly one node sweeps
    // at a time. Configured MySQL instances are registered as in-doubt
    // participants so MySQL `XA RECOVER` xids are driven terminal too. Rows
    // that keep failing past `RecoveryConfig.max_attempts` are parked as
    // `manual_review`. Grace window via UDB_XA_RECOVERY_GRACE_SECS (default
    // 300s) leaves prepares from in-flight requests untouched.
    if let Some(pg_pool) = runtime.pg_pool_clone() {
        let sys_config = crate::runtime::system::SystemCatalogConfig::current();
        let singleton_relation = runtime_config.cdc.lock_log_relation();
        let recovery_config = crate::runtime::xa_recovery::RecoveryConfig::default();
        let grace = std::env::var("UDB_XA_RECOVERY_GRACE_SECS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(300);
        #[allow(unused_mut)]
        let mut registry = crate::runtime::xa_recovery::default_indoubt_registry(&pg_pool);
        #[cfg(feature = "mysql")]
        {
            let mut instance_names: Vec<&String> = runtime.mysql_instances.keys().collect();
            instance_names.sort();
            for name in instance_names {
                if let Some(mysql_pool) = runtime.mysql_instances.get(name) {
                    registry.register(std::sync::Arc::new(
                        crate::runtime::xa_recovery::MysqlInDoubtParticipant {
                            label: format!("mysql:{name}"),
                            pool: mysql_pool.clone(),
                        },
                    ));
                }
            }
            // Bare-backend fallback (mirrors the Postgres registration) so
            // ledger rows labelled plain "mysql" still resolve to the primary.
            if let Some(mysql_pool) = runtime.mysql_pool_for_instance("primary") {
                registry.register(std::sync::Arc::new(
                    crate::runtime::xa_recovery::MysqlInDoubtParticipant {
                        label: "mysql".to_string(),
                        pool: mysql_pool.clone(),
                    },
                ));
            }
        }
        let xa_recovery_lease_ttl = std::cmp::max(
            recovery_config.interval,
            crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
        );
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(recovery_config.interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                // The first tick completes immediately, preserving the
                // startup-recovery semantics of the old one-shot call.
                interval.tick().await;
                // Fenced + heartbeated: the pass re-verifies the lease's
                // fencing token before each phase that drives prepared xids.
                match crate::runtime::singleton::run_once_fenced(
                    &pg_pool,
                    &singleton_relation,
                    crate::runtime::singleton::WORKER_XA_RECOVERY,
                    xa_recovery_lease_ttl,
                    |fence| {
                        let (pool, sys_config, registry, recovery_config) =
                            (&pg_pool, &sys_config, &registry, &recovery_config);
                        async move {
                            crate::runtime::xa_recovery::run_xa_recovery_pass_fenced(
                                pool,
                                sys_config,
                                registry,
                                recovery_config,
                                grace,
                                &fence,
                            )
                            .await
                        }
                    },
                )
                .await
                {
                    Ok(Some(Ok((ledger, abandoned)))) => {
                        if ledger > 0 {
                            tracing::warn!(
                                "XA recovery: drove {ledger} ledger in-doubt transaction(s) terminal"
                            );
                        }
                        if abandoned > 0 {
                            tracing::warn!(
                                "XA recovery: drove {abandoned} aged prepared transaction(s) terminal"
                            );
                        }
                    }
                    Ok(Some(Err(e))) => tracing::warn!("XA recovery sweep failed: {e}"),
                    Ok(None) => {
                        tracing::debug!("XA recovery skipped: singleton lease held by peer")
                    }
                    Err(e) => tracing::warn!("XA recovery sweep failed: {e}"),
                }
            }
        });
        tracing::info!("XA recovery worker started (periodic, lease-gated)");
    }
    if crate::runtime::saga::SagaRecoveryWorker::is_enabled_with_settings(&runtime_config.saga) {
        // NW1-3c: route through the SystemStores registry instead of
        // the bare PG pool. Slim deployments without a canonical
        // store skip the worker entirely.
        if let Some(store) = runtime.default_system_stores() {
            let worker = crate::runtime::saga::SagaRecoveryWorker::with_settings(
                store,
                &runtime_config.saga,
            )
            .with_compensators(runtime.saga_compensator_registry())
            .with_metrics(metrics.clone());
            tokio::spawn(async move { worker.run_forever().await });
            tracing::info!("saga recovery worker started");
        } else {
            tracing::warn!("saga recovery worker disabled: no canonical store is registered");
        }
    }
    let abac_default_allow = runtime_config.service.abac_default_allow;
    let mut service = DataBrokerService::with_runtime_and_state(
        manifest,
        runtime,
        lifecycle_state,
        metrics.clone(),
        None,
        abac_default_allow,
    );
    // Project catalogs are durable control-plane state. Hydrate every exact
    // ACTIVE binding before the listener can serve, then poll on every replica
    // (not leader-only) so activation on one node reaches all peers and survives
    // restarts. A failed startup hydration is fail-closed: serving only the
    // bootstrap default would silently route customer projects through it.
    if let Some(catalog_pool) = service.runtime_snapshot().pg_pool_clone() {
        service
            .reconcile_durable_active_project_catalogs()
            .await
            .map_err(|err| {
                std::io::Error::other(format!(
                    "catalog startup hydration failed: {}",
                    err.message()
                ))
            })?;
        // Physical tables carry no project prefix: say loudly when unlabeled
        // backends serve several projects, and when ACTIVE catalogs already
        // share a table (activated before activation refused it).
        match service
            .runtime_snapshot()
            .project_storage_isolation_findings()
            .await
        {
            Ok(findings) => {
                for finding in findings {
                    tracing::warn!(target: "udb::project_isolation", "{finding}");
                }
            }
            Err(err) => tracing::warn!(
                target: "udb::project_isolation",
                error = %err.message(),
                "could not check project storage isolation of the ACTIVE catalogs"
            ),
        }
        // Subscribe before catalog-dependent workers start or the service can
        // admit traffic. Otherwise hydration could mark authority fresh while
        // the listener task had not yet run (or had already failed to connect).
        service.catalog.set_authority_fresh(false);
        let mut initial_catalog_listener = sqlx::postgres::PgListener::connect_with(&catalog_pool)
            .await
            .map_err(|err| {
                std::io::Error::other(format!(
                    "catalog reload listener startup connect failed closed: {err}"
                ))
            })?;
        initial_catalog_listener
            .listen("udb_catalog_reload")
            .await
            .map_err(|err| {
                std::io::Error::other(format!(
                    "catalog reload listener startup subscribe failed closed: {err}"
                ))
            })?;
        // Re-read after LISTEN so a transition committed between the first
        // hydration and subscription is included before readiness is restored.
        service
            .reconcile_durable_active_project_catalogs()
            .await
            .map_err(|err| {
                std::io::Error::other(format!(
                    "catalog post-subscribe hydration failed: {}",
                    err.message()
                ))
            })?;
        let scheduled_views = service
            .runtime_snapshot()
            .start_materialized_view_refresh(service.catalog.clone());
        if scheduled_views > 0 {
            tracing::info!(
                scheduled_views = scheduled_views,
                "scheduled materialized view auto-refresh tasks"
            );
        }
        {
            let runtime = service.runtime_snapshot();
            service.cdc_engine = start_cdc_engine(runtime.as_ref(), metrics.clone()).await;
        }
        let catalog_service = service.clone();
        tokio::spawn(async move {
            let mut startup_listener = Some(initial_catalog_listener);
            loop {
                let mut listener = if let Some(listener) = startup_listener.take() {
                    listener
                } else {
                    let mut listener = match sqlx::postgres::PgListener::connect_with(&catalog_pool)
                        .await
                    {
                        Ok(listener) => listener,
                        Err(err) => {
                            catalog_service.catalog.set_authority_fresh(false);
                            tracing::error!(error = %err, "catalog reload listener connect failed closed");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    };
                    if let Err(err) = listener.listen("udb_catalog_reload").await {
                        catalog_service.catalog.set_authority_fresh(false);
                        tracing::error!(error = %err, "catalog reload listener subscribe failed closed");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                    catalog_service.catalog.set_authority_fresh(false);
                    match tokio::time::timeout(
                        Duration::from_secs(2),
                        catalog_service.reconcile_durable_active_project_catalogs(),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {}
                        Ok(Err(err)) => {
                            tracing::error!(error = %err, "catalog reload listener reconnect reconciliation failed closed");
                        }
                        Err(_) => {
                            tracing::error!(
                                "catalog reload listener reconnect reconciliation timed out and failed closed"
                            );
                        }
                    }
                    listener
                };
                let mut interval = tokio::time::interval(catalog_reconcile_interval());
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                loop {
                    let listener_ok = tokio::select! {
                        _ = interval.tick() => true,
                        notification = listener.recv() => match notification {
                            Ok(_) => {
                                catalog_service.catalog.set_authority_fresh(false);
                                true
                            },
                            Err(err) => {
                                catalog_service.catalog.set_authority_fresh(false);
                                tracing::error!(error = %err, "catalog reload listener failed closed");
                                false
                            }
                        },
                    };
                    if !listener_ok {
                        break;
                    }
                    match tokio::time::timeout(
                        Duration::from_secs(2),
                        catalog_service.reconcile_durable_active_project_catalogs_if_changed(),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            catalog_service.catalog.set_authority_fresh(false);
                            tracing::error!(error = %err, "durable project catalog reconciliation failed closed");
                        }
                        Err(_) => {
                            catalog_service.catalog.set_authority_fresh(false);
                            tracing::error!(
                                "durable project catalog reconciliation timed out and failed closed"
                            );
                        }
                    }
                }
            }
        });
    }
    spawn_config_reload_watcher(service.clone());

    // Authorization policy is warmed into the shared snapshot cell from the Casbin
    // governance table (`udb_authz.policy_rules`) by the AuthzService warmer +
    // interval (below); there is no separate env-JSON ABAC refresh loop.

    // ── U3 + NW1-3b: Projection materialization engine ────────────────────
    // The engine needs a `SystemStores` trait object for the projection
    // task ledger AND a PG pool for canonical source replay. If
    // either is missing we disable the engine.
    if let (Some(pg_pool), Some(store)) = (
        service.runtime_snapshot().pg_pool_clone(),
        service.runtime_snapshot().default_system_stores(),
    ) {
        use crate::runtime::projection::{
            ProjectionEngine, ProjectionWorker, ReconciliationWorker,
        };
        let config = crate::runtime::system::SystemCatalogConfig::current();
        let engine = Arc::new(ProjectionEngine::new(pg_pool.clone(), config));
        service.projection_engine = Some(Arc::clone(&engine));

        let singleton_relation = service.runtime_snapshot().config().cdc.lock_log_relation();
        if ProjectionWorker::is_enabled() {
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            let singleton_pool = pg_pool.clone();
            let singleton_relation = singleton_relation.clone();
            let runtime = service.runtime_snapshot().clone();
            let catalog = service.catalog.clone();
            let store = store.clone();
            tokio::spawn(async move {
                loop {
                    let metrics = metrics.clone();
                    let runtime = runtime.clone();
                    let catalog = catalog.clone();
                    let store = store.clone();
                    match crate::runtime::singleton::run_while_leader_fenced(
                        &singleton_pool,
                        &singleton_relation,
                        crate::runtime::singleton::WORKER_PROJECTION_MATERIALIZER,
                        crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
                        |fence| async move {
                            ProjectionWorker::new(store, runtime, metrics, catalog)
                                .run_forever_fenced(fence)
                                .await;
                            Ok::<(), String>(())
                        },
                    )
                    .await
                    {
                        Ok(Some(Ok(()))) => {}
                        Ok(Some(Err(err))) => {
                            tracing::warn!("projection materialization worker exited: {err}")
                        }
                        Ok(None) => tracing::debug!(
                            "projection materialization worker idle: singleton lease held by peer"
                        ),
                        Err(err) => tracing::warn!(
                            "projection materialization worker singleton lease failed: {err}"
                        ),
                    }
                    tokio::time::sleep(crate::runtime::singleton::WORKER_SINGLETON_RETRY_SLEEP)
                        .await;
                }
            });
            tracing::info!("projection materialization worker started");
        }
        // P6: declared pipeline units (UDB_PIPELINES_FILE). Each tick is
        // serialized across replicas by a per-unit advisory lock.
        if let Ok(path) = std::env::var("UDB_PIPELINES_FILE")
            && !path.trim().is_empty()
        {
            match std::fs::read_to_string(path.trim())
                .map_err(|err| format!("read {path}: {err}"))
                .and_then(|text| crate::runtime::core::pipelines::parse_pipeline_specs(&text))
            {
                Ok(specs) => {
                    for spec in specs {
                        let runtime = service.runtime_snapshot().clone();
                        let catalog = service.catalog.clone();
                        tracing::info!(pipeline = %spec.name, topic = %spec.source_topic, target = %spec.target_message_type, "pipeline unit started");
                        tokio::spawn(async move {
                            let mut waiting_for_catalog = false;
                            loop {
                                let Some(active) = catalog.active_exact_for(&spec.project) else {
                                    if !waiting_for_catalog {
                                        tracing::warn!(pipeline = %spec.name, project = %spec.project, "pipeline is waiting for its active project catalog");
                                        waiting_for_catalog = true;
                                    }
                                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                                    continue;
                                };
                                waiting_for_catalog = false;
                                let manifest = active.manifest.clone();
                                let consumed = match runtime
                                    .run_pipeline_tick(&spec, &manifest, 100)
                                    .await
                                {
                                    Ok(consumed) => consumed,
                                    Err(err) => {
                                        tracing::warn!(pipeline = %spec.name, error = %err, "pipeline tick failed");
                                        0
                                    }
                                };
                                if consumed == 0 {
                                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                                }
                            }
                        });
                    }
                }
                Err(err) => {
                    return Err(std::io::Error::other(format!(
                        "UDB_PIPELINES_FILE is invalid: {err}"
                    ))
                    .into());
                }
            }
        }
        if ReconciliationWorker::is_enabled() {
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            let catalog = service.catalog.clone();
            let runtime = service.runtime_snapshot().clone();
            let singleton_pool = pg_pool.clone();
            let singleton_relation = singleton_relation.clone();
            let worker_pool = pg_pool.clone();
            let store = store.clone();
            tokio::spawn(async move {
                loop {
                    let metrics = metrics.clone();
                    let catalog = catalog.clone();
                    let runtime = runtime.clone();
                    let store = store.clone();
                    let worker_pool = worker_pool.clone();
                    match crate::runtime::singleton::run_while_leader_fenced(
                        &singleton_pool,
                        &singleton_relation,
                        crate::runtime::singleton::WORKER_PROJECTION_RECONCILIATION,
                        crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
                        |fence| async move {
                            ReconciliationWorker::new(
                                worker_pool,
                                store,
                                metrics,
                                catalog,
                                runtime,
                            )
                            .run_forever_fenced(fence)
                            .await;
                            Ok::<(), String>(())
                        },
                    )
                    .await
                    {
                        Ok(Some(Ok(()))) => {}
                        Ok(Some(Err(err))) => {
                            tracing::warn!("projection reconciliation worker exited: {err}")
                        }
                        Ok(None) => tracing::debug!(
                            "projection reconciliation worker idle: singleton lease held by peer"
                        ),
                        Err(err) => tracing::warn!(
                            "projection reconciliation worker singleton lease failed: {err}"
                        ),
                    }
                    tokio::time::sleep(crate::runtime::singleton::WORKER_SINGLETON_RETRY_SLEEP)
                        .await;
                }
            });
            tracing::info!("projection reconciliation worker started");
        }
    } else {
        tracing::warn!(
            "projection engine disabled: PostgreSQL pool and/or canonical store not available"
        );
    }
    let health_runtime = service.runtime_snapshot();
    let health_service = handlers_meta::build_listener_health_service(
        handlers_meta::HealthPlane::DataBroker,
        &runtime_config,
        Some(health_runtime.as_ref()),
    )
    .await;

    // ── Startup summary log ───────────────────────────────────────────────────
    {
        use sha2::Digest;
        let mut hasher = sha2::Sha256::new();
        for t in &service.catalog.active().manifest.tables {
            hasher.update(t.message_name.as_bytes());
        }
        let checksum = format!("{:x}", hasher.finalize());
        let mut enabled_backends = service.runtime_snapshot().enabled_backend_names();
        enabled_backends.sort();
        enabled_backends.dedup();
        // The control plane binds a separate listener at
        // control_plane_addr (defaults to loopback public_port+10). Surface the
        // resolved auth address in the ready line so operators don't reverse-
        // engineer it from UNIMPLEMENTED errors.
        let auth_addr = {
            let cp = runtime_config.native_services.control_plane_addr.trim();
            if cp.is_empty() {
                format!("127.0.0.1:{}", addr.port().saturating_add(10))
            } else {
                cp.to_string()
            }
        };
        let table_count = service.catalog.active().manifest.tables.len();
        tracing::info!(
            data_addr = %addr,
            auth_addr = %auth_addr,
            schema_checksum = %checksum,
            schemas = table_count,
            table_count,
            store_count = service.catalog.active().manifest.stores.len(),
            sql_artifacts = ready_sql_artifacts,
            vector_collections = ready_vector_collections,
            object_buckets = ready_object_buckets,
            enabled_backends = ?enabled_backends,
            protocol_version = UDB_PROTOCOL_VERSION,
            cdc_enabled = service.cdc_engine.is_some(),
            supported_rpcs = SUPPORTED_RPC_NAMES.len(),
            "UDB DataBroker is ready: data={addr} auth={auth_addr} schemas={table_count} \
             sql_artifacts={ready_sql_artifacts} vector_collections={ready_vector_collections} \
             object_buckets={ready_object_buckets}"
        );
    }

    // ── gRPC server with timeout + concurrency limit (GAP 22) ────────────────
    let grpc_timeout = Duration::from_secs(runtime_config.service.grpc_timeout_secs);
    let grpc_max_concurrent: usize = runtime_config.service.grpc_max_concurrent;
    // tonic defaults to 4 MiB, which is smaller than a real catalog manifest, so
    // StageCatalog was refused on large deployments before any validation ran.
    let grpc_max_message_bytes: usize = runtime_config.service.grpc_max_message_bytes;

    let make_layer = || {
        tower::ServiceBuilder::new()
            // Phase 10: outermost layer extracts the inbound W3C `traceparent`
            // into the per-request trace-context task-local so compliance
            // envelopes carry trace/span ids and CDC publish can re-inject them.
            .layer(crate::runtime::otel::TraceExtractLayer::new())
            // fix_plan §1: ONE async credential-resolution pass (scoped API keys,
            // registered mTLS bindings) whose verified outcome rides the request
            // extensions; the sync security layer only consumes it.
            .layer(crate::runtime::credential_layer::CredentialResolveLayer::new())
            .timeout(grpc_timeout)
            // Global: a listener that serves TLS and plaintext clones this layer
            // into two servers, which share the one limit.
            .layer(tower::limit::GlobalConcurrencyLimitLayer::new(
                grpc_max_concurrent,
            ))
            .into_inner()
    };

    // A native call that reaches this DataBroker listener is told where native services
    // listen, instead of a bare UNIMPLEMENTED. Same address the control plane binds below.
    let control_plane_hint =
        native_registry::any_control_plane_enabled(&runtime_config).then(|| {
            let configured = runtime_config.native_services.control_plane_addr.trim();
            if configured.is_empty() {
                format!("127.0.0.1:{}", addr.port().wrapping_add(10))
            } else {
                configured.to_string()
            }
        });
    let server = listener::ListenerServer::new(
        "data-plane",
        grpc_server_builder()
            .layer(make_layer())
            .layer(wrong_listener::WrongListenerLayer::new(control_plane_hint)),
        &runtime_config.service.tls,
    )?;
    let reflection_service = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(UDB_FILE_DESCRIPTOR_SET)
        .build_v1()?;

    let native_control_plane_enabled = native_registry::any_control_plane_enabled(&runtime_config);
    let native_webrtc_peer_enabled = native_registry::any_webrtc_peer_enabled(&runtime_config);
    if !native_control_plane_enabled && !native_webrtc_peer_enabled {
        tracing::info!(
            public_addr = %addr,
            "native services disabled or no native listener selected; only the public DataBroker listener will start"
        );
        // UDB-AUTH-004/007: a DataBroker-only deployment must still authenticate
        // scoped `x-api-key`s and REGISTERED mTLS service certificates — the
        // resolver install used to live only in `build_auth_services`, which
        // this early return skips, leaving the data plane fail-closed for want
        // of wiring rather than by policy.
        // Build and immediately drop the native service adapters. The builder
        // installs a clone of the fully wired AuthnService into the shared
        // credential layer, including its configured session backend and
        // durable revocation authority. The public listener still mounts only
        // DataBroker; this call supplies authentication dependencies, not RPCs.
        drop(service.build_auth_services());
        // Optional co-located UDS data-plane (PERF_TODO §3) — clone before the
        // service is moved into the TCP builder below. No-op unless configured.
        #[cfg(unix)]
        let _uds_data_plane = spawn_uds_data_plane(
            service.clone(),
            grpc_timeout,
            grpc_max_concurrent,
            grpc_max_message_bytes,
        );
        let cdc_engine = service.cdc_engine.clone();
        let routes = tonic::service::Routes::new(reflection_service)
            .add_service(health_service)
            .add_service(
                DataBrokerServer::new(service)
                    .max_decoding_message_size(grpc_max_message_bytes)
                    .max_encoding_message_size(grpc_max_message_bytes),
            );
        server
            .serve(routes, addr, shutdown_signal())
            .await
            .map_err(|err| -> Box<dyn std::error::Error> { err })?;
        if let Some(engine) = cdc_engine {
            engine.stop_tailer().await;
        }
        return Ok(());
    }

    // Stage 1 native auth control plane, seeded from the broker's loaded policies.
    let (authn_service, authz_service, api_key_service) = service.build_auth_services();
    // Phase 9: spawn the canary evaluator (metric-based auto-rollback of bad
    // policy canaries before fleet-wide promotion). Detached background task.
    let _canary_evaluator = authz_service.spawn_canary_evaluator();

    // Block 1 (auth_fix.md, Decision A): eager-warm the SHARED authz snapshot
    // from Postgres before serving, then keep it warm on an interval. The cell is
    // built from ABAC at boot and otherwise only reloads lazily on an authz RPC,
    // so the FIRST login on a cold broker would see no role bindings. The authn
    // login path reads this same shared cell to project roles→scopes.
    // `warm_shared_snapshot` retains the last good snapshot on a reload error
    // (GAP-36 posture).
    if service.runtime_snapshot().pg_pool_clone().is_some() {
        authz_service.warm_shared_snapshot().await;
        let warmer = authz_service.clone();
        let warm_interval = warmer.snapshot_ttl().max(std::time::Duration::from_secs(5));
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(warm_interval);
            interval.tick().await; // consume the immediate first tick (eager warm already ran)
            loop {
                interval.tick().await;
                // One revision read per tick; the full reload runs only when
                // the durable authz revision moved (or a grant expired, or the
                // UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS bound elapsed).
                warmer.refresh_shared_snapshot().await;
            }
        });
    }

    // Phase 3 (I2.1): seed the DB-backed JWT signing-key registry from the env
    // key when the registry is empty, so existing single-key deployments keep
    // working and JWKS publishes from the registry. Best-effort (never fatal).
    let runtime_snapshot = service.runtime_snapshot();
    // C11: fail-closed signing-key provider gate. A selected non-`env` provider
    // (e.g. aws-kms) that is unavailable must abort startup rather than silently
    // signing with the local env key.
    if let Err(err) = authn_service.signing_provider_startup_gate() {
        return Err(std::io::Error::other(format!(
            "signing-key provider startup gate failed: {err}"
        ))
        .into());
    }
    authn_service
        .seed_signing_key_registry(runtime_snapshot.as_ref())
        .await;
    if let Err(err) = authn_service.usable_signing_key_gate() {
        return Err(std::io::Error::other(err).into());
    }
    if runtime_snapshot.pg_pool_clone().is_some() {
        // Follow key changes made on other broker nodes (an emergency revoke, a
        // rotated ACTIVE key). Two small indexed reads per tick, off the request path.
        let refresher = authn_service.clone();
        let refresh_runtime = runtime_snapshot.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(auth_service::SIGNING_KEY_REFRESH_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await; // the seed above already refreshed once
            let mut failing = false;
            loop {
                interval.tick().await;
                match refresher
                    .refresh_signing_key_cache(Some(refresh_runtime.as_ref()))
                    .await
                {
                    Ok(()) => failing = false,
                    Err(err) if !failing => {
                        failing = true;
                        tracing::warn!(error = %err, "signing-key cache refresh failed; keeping the previous keys and retrying");
                    }
                    Err(_) => {}
                }
            }
        });
    }

    // Phase 6: auth-plane readiness — surface JWT key / Casbin model
    // misconfiguration loudly at boot instead of failing the first request.
    // Non-fatal (an operator may intentionally run sessions-only with no keys);
    // a failed check logs at error level so it is visible in startup logs.
    {
        let readiness =
            auth_service::readiness::check_auth_readiness(&SecurityConfig::current()).await;
        for check in &readiness.checks {
            if check.ok {
                tracing::info!(check = %check.name, detail = %check.detail, "auth readiness ok");
            } else {
                tracing::error!(check = %check.name, detail = %check.detail, "auth readiness FAILED");
            }
        }
        if !readiness.ok {
            tracing::error!(
                "auth-plane readiness checks failed; serving anyway — review the failed checks above"
            );
            // Emit the operations-plane readiness-failure event so a degraded auth
            // boot is visible on the audit/ops stream (not only in startup logs).
            // The body names exactly which probes failed; their `detail` strings
            // are caller-safe — they never carry key material, by construction in
            // `readiness.rs`. Best-effort: a publish failure is logged, never
            // blocks serving.
            let failed: Vec<serde_json::Value> = readiness
                .checks
                .iter()
                .filter(|c| !c.ok)
                .map(|c| serde_json::json!({ "check": c.name, "detail": c.detail }))
                .collect();
            let failed_names = readiness
                .checks
                .iter()
                .filter(|c| !c.ok)
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
                .join(",");
            let operation_id = uuid::Uuid::new_v4().to_string();
            authn_service
                .emit_ops_event(
                    auth_service::events::AuthEvent::new(
                        auth_service::events::topics::OPS_READINESS_FAILURE,
                        operation_id.clone(),
                        String::new(),
                        serde_json::json!({
                            "operation_id": operation_id,
                            "failed_checks": failed,
                        }),
                    )
                    .with_correlation(operation_id.clone())
                    .with_compliance(
                        auth_service::events::ComplianceEnvelope {
                            actor: "udb.auth.readiness".to_string(),
                            target_resource: "auth-plane".to_string(),
                            operation: "readiness_check".to_string(),
                            outcome: "failure".to_string(),
                            reason_code: if failed_names.is_empty() {
                                "auth_readiness_failed".to_string()
                            } else {
                                format!("auth_readiness_failed:{failed_names}")
                            },
                            ..auth_service::events::ComplianceEnvelope::default()
                        },
                    ),
                )
                .await;
        }
    }

    // Phase J: native enterprise IdP control-plane service (providers, SAML,
    // SCIM, JIT, external-identity linking). Proto-driven Postgres CRUD.
    let identity_provider_service = service.build_identity_provider_service();
    // Tier-7 #31: a second IdP impl (same pool/runtime/sink) backs the optional
    // SCIM 2.0 HTTP/REST surface. Built here while `service` is still in scope
    // (it is moved into the data-plane server below). The listener only binds
    // when UDB_SCIM_HTTP_ADDR is set, so this is otherwise an idle Arc.
    let scim_http_idp = std::sync::Arc::new(service.build_identity_provider_service());
    // W9 (4.2): SAML 2.0 Web-SSO ACS over HTTP — off unless UDB_SAML_HTTP_ADDR is set.
    let saml_http_idp = std::sync::Arc::new(service.build_identity_provider_service());

    // Phase 9: versioned control-plane policy distribution (xDS-style) — streams
    // versioned resources to nodes with ACK/NACK/nonce + ordered delivery.
    let control_plane_service = service.build_control_plane_service();

    // Native tenant + notification + analytics control-plane services
    // (proto-driven Postgres CRUD).
    let tenant_service = service.build_tenant_service();
    let notification_service = service.build_notification_service();
    let analytics_service = service.build_analytics_service();
    // W12 (Phase 9): native LockService (9.2) + SchedulerService (9.3).
    let lock_service = service.build_lock_service();
    // 0.6.0: MessagingService (E2EE delivery service + key directory).
    let messaging_service = service.build_messaging_service();
    let scheduler_service = service.build_scheduler_service();
    // W13 (Phase 9): flagship VaultService (9.1) + CacheService (9.6).
    let vault_service = service.build_vault_service();
    let cache_service = service.build_cache_service();
    // W14 (Phase 9): WebhookService (9.4) + BackupService (9.10).
    let webhook_service = service.build_webhook_service();
    let backup_service = service.build_backup_service();
    // W15 (Phase 9): SearchService (9.5) + ConfigService (9.8).
    let search_service = service.build_search_service();
    let config_service = service.build_config_service();
    // W16 (Phase 9): MeteringService (9.9). Usage rows are rolled up by a
    // leader-elected worker into `udb.metering.rollup.v1` outbox events for
    // billing/export consumers. 9.13 ReportDelivery rides on the already-wired
    // NotificationService (no new registration); with `http-client`, a
    // leader-elected generic provider worker drains queued notification intents.
    let metering_service = service.build_metering_service();
    // W17 (Phase 9): LiveQueryService (9.7) + WorkflowService (9.12).
    let livequery_service = service.build_livequery_service();
    let workflow_service = service.build_workflow_service();
    // W18 (Phase 9): EmbeddingService (9.11). Inference runs in sidecars; the
    // broker only emits deduped work events from the durable CDC journal and
    // accepts the computed vectors through ReportEmbedding.
    let embedding_service = service.build_embedding_service();
    // Durable Postgres audit sink readiness: if UDB_AUDIT_SINK=postgres, create the
    // audit table NOW so a broken sink surfaces at boot (loud error, fail-closed
    // when hardened) instead of a detached writer task dying quietly and every audit
    // silently going to stdout — the failure that made 0.4.34 look broken. The emit
    // path itself is regression-covered by
    // `runtime::core::audit::tests::repro_real_config_and_emit_persists`.
    {
        let audit_runtime = service.runtime.load_full();
        let audit_pool = audit_runtime.pg_pool_clone();
        // A data-plane sink that keeps nothing (stdout, the unwired kafka
        // transport) is not a durable audit trail: refuse it when hardened,
        // say so loudly in dev.
        if let Some(violation) = crate::runtime::core::audit::data_plane_audit_durability_violation(
            &audit_runtime.config().audit_sink,
        ) {
            if crate::runtime::security::fail_closed_mode() {
                return Err(std::io::Error::other(format!(
                    "durable audit startup check failed: {violation}"
                ))
                .into());
            }
            tracing::warn!(
                "{violation} (advisory in dev; fatal under UDB_ENV=production / UDB_FAIL_CLOSED)"
            );
        }
        match crate::runtime::core::audit::ensure_pg_audit_sink_ready(
            &audit_runtime.config().audit_sink,
            audit_pool.as_ref(),
        )
        .await
        {
            Ok(()) => {
                if audit_runtime.config().audit_sink.kind
                    == crate::runtime::config::AuditSinkKind::Postgres
                {
                    tracing::info!(
                        table = audit_runtime
                            .config()
                            .audit_sink
                            .pg_table
                            .as_deref()
                            .unwrap_or(""),
                        "durable Postgres audit sink ready (table created/verified)"
                    );
                }
            }
            Err(err) if crate::runtime::security::fail_closed_mode() => {
                return Err(std::io::Error::other(format!(
                    "durable Postgres audit sink is unusable (UDB_AUDIT_SINK=postgres): {err}. \
                     Fix UDB_AUDIT_PG_TABLE / grant CREATE on the schema, or drop fail-closed."
                ))
                .into());
            }
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "durable Postgres audit sink is unusable; audit events will fall back to stdout"
                );
            }
        }
    }
    // 9.1: leader-elected Vault DB-credential lease reaper — revokes expired
    // generated Postgres login roles and marks their durable lease rows REVOKED.
    {
        let vault_runtime = service.runtime.load_full();
        let vault_catalog = service.catalog.clone();
        let leader_pool = vault_catalog
            .active_project_ids()
            .into_iter()
            .find_map(|project_id| {
                let context = crate::RequestContext {
                    project_id,
                    ..crate::RequestContext::default()
                };
                vault_runtime
                    .native_store_postgres_binding_for_service("vault", true, &context)
                    .ok()
                    .map(|(pool, _instance)| pool)
            });
        if let Some(leader_pool) = leader_pool {
            let singleton_relation = vault_runtime.config().cdc.lock_log_relation();
            let lease_pool = leader_pool.clone();
            let worker_runtime = vault_runtime.clone();
            let worker_catalog = vault_catalog.clone();
            let worker_outbox_relation = vault_runtime.config().cdc.outbox_relation();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_VAULT_LEASE_REAPER,
                "vault DB credential leases revoked expired login roles",
                lease_pool,
                singleton_relation,
                crate::runtime::service::vault_service::vault_db_lease_reaper_interval(),
                move || {
                    let runtime = worker_runtime.clone();
                    let catalog = worker_catalog.clone();
                    let outbox_relation = worker_outbox_relation.clone();
                    async move {
                        let mut revoked = 0i64;
                        let mut failures = Vec::new();
                        for project_id in catalog.active_project_ids() {
                            let context = crate::RequestContext {
                                project_id: project_id.clone(),
                                ..crate::RequestContext::default()
                            };
                            match runtime.native_store_postgres_binding_for_service(
                                "vault", true, &context,
                            ) {
                                Ok((pool, _instance)) => {
                                    match crate::runtime::service::vault_service::run_vault_db_lease_reaper_once(
                                        &runtime,
                                        &pool,
                                        &project_id,
                                        Some(&outbox_relation),
                                        crate::runtime::service::vault_service::vault_db_lease_reaper_batch(),
                                    )
                                    .await
                                    {
                                        Ok(count) => revoked += count,
                                        Err(err) => failures.push(format!("{project_id}: {err}")),
                                    }
                                }
                                Err(err) => failures.push(format!("{project_id}: {err}")),
                            }
                        }
                        if failures.is_empty() {
                            Ok(revoked)
                        } else {
                            Err(format!(
                                "vault DB lease reaper project failures: {}",
                                failures.join("; ")
                            ))
                        }
                    }
                },
            );
        }
    }
    // 9.9: leader-elected metering rollup — aggregates closed durable usage
    // windows and emits deduped billing/export work events.
    // Its only output is outbox events, deduped against the outbox and journal, so with
    // CDC delivery off it would re-derive the same windows on every pass and write nothing.
    if !crate::runtime::cdc::cdc_delivery_enabled() {
        tracing::info!("metering rollup worker disabled: UDB_CDC_ENABLED=false");
    } else {
        let metering_runtime = service.runtime.load_full();
        if let Ok(metering_pool) =
            metering_runtime.native_store_pool_for_service("metering", true, "")
        {
            let singleton_relation = metering_runtime.config().cdc.lock_log_relation();
            let outbox_relation = metering_runtime.config().cdc.outbox_relation();
            let journal_relation =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            let lease_pool = metering_pool.clone();
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_METERING_ROLLUP,
                "metering rollup emitted closed usage windows",
                lease_pool,
                singleton_relation,
                crate::runtime::service::metering_service::metering_rollup_interval(),
                move || {
                    let pool = metering_pool.clone();
                    let outbox = outbox_relation.clone();
                    let journal = journal_relation.clone();
                    let metrics = metrics.clone();
                    async move {
                        crate::runtime::service::metering_service::run_metering_rollup_once(
                            &pool,
                            &outbox,
                            &journal,
                            crate::runtime::service::metering_service::METERING_ROLLUP_BATCH,
                            Some(&metrics),
                        )
                        .await
                    }
                },
            );
        }
    }
    // 16.1.5: leader-elected analytics percentile rollup — recomputes
    // p50/p95/p99 per (tenant, stage, hour) over the trailing window from the
    // durable hourly accumulators (percentiles over hourly means; raw
    // per-request latencies are not persisted).
    {
        let analytics_runtime = service.runtime.load_full();
        if let Ok(analytics_pool) =
            analytics_runtime.native_store_pool_for_service("analytics", true, "")
        {
            let singleton_relation = analytics_runtime.config().cdc.lock_log_relation();
            let lease_pool = analytics_pool.clone();
            let rollup_interval = std::time::Duration::from_secs(
                std::env::var("UDB_ANALYTICS_ROLLUP_INTERVAL_SECS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v > 0)
                    .unwrap_or(300),
            );
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_ANALYTICS_ROLLUP,
                "analytics rollup refreshed percentile snapshots",
                lease_pool,
                singleton_relation,
                rollup_interval,
                move || {
                    let pool = analytics_pool.clone();
                    async move {
                        crate::runtime::service::analytics_service::run_analytics_rollup_once(&pool)
                            .await
                            .map(|rows| i64::try_from(rows).unwrap_or(i64::MAX))
                    }
                },
            );
        }
    }
    {
        let embedding_worker_service = std::sync::Arc::new(service.build_embedding_service());
        let embedding_runtime = service.runtime.load_full();
        if let Ok(embedding_pool) =
            embedding_runtime.native_store_pool_for_service("embedding", true, "")
        {
            let singleton_relation = embedding_runtime.config().cdc.lock_log_relation();
            let journal_relation =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_EMBEDDING_WORK_EMITTER,
                "embedding work emitted source changes",
                embedding_pool,
                singleton_relation,
                crate::runtime::service::embedding_service::embedding_work_emitter_interval(),
                move || {
                    let service = embedding_worker_service.clone();
                    let journal = journal_relation.clone();
                    async move {
                        crate::runtime::service::embedding_service::run_embedding_work_emitter_once(
                            service,
                            &journal,
                            crate::runtime::service::embedding_service::EMBEDDING_WORK_EMITTER_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // 16.2.1: leader-elected search index-freshness consumer — joins published
    // CDC-journal source changes to ACTIVE indexes and re-upserts changed rows
    // through the mediated vector seam, deduped per source event.
    {
        let search_worker_service = std::sync::Arc::new(service.build_search_service());
        let search_runtime = service.runtime.load_full();
        if let Ok(search_pool) = search_runtime.native_store_pool_for_service("search", true, "") {
            let singleton_relation = search_runtime.config().cdc.lock_log_relation();
            let journal_relation =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            let freshness_service = search_worker_service.clone();
            let freshness_journal = journal_relation.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_SEARCH_FRESHNESS,
                "search freshness applied source changes",
                search_pool.clone(),
                singleton_relation.clone(),
                crate::runtime::service::search_service::search_freshness_interval(),
                move || {
                    let service = freshness_service.clone();
                    let journal = freshness_journal.clone();
                    async move {
                        crate::runtime::service::search_service::run_index_freshness_consumer(
                            service,
                            &journal,
                            crate::runtime::service::search_service::SEARCH_FRESHNESS_BATCH,
                        )
                        .await
                    }
                },
            );
            // 16.2.2/16.2.3: leader-elected reindex + engine-teardown worker —
            // consumes `reindex.requested` jobs (rebuild, REINDEXING -> ACTIVE
            // writeback) and `index.deleted` teardown jobs (engine point purge).
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_SEARCH_REINDEX,
                "search reindex rebuilt requested indexes",
                search_pool,
                singleton_relation,
                crate::runtime::service::search_service::search_reindex_interval(),
                move || {
                    let service = search_worker_service.clone();
                    let journal = journal_relation.clone();
                    async move {
                        crate::runtime::service::search_service::run_search_reindex_once(
                            service,
                            &journal,
                            crate::runtime::service::search_service::SEARCH_REINDEX_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // 9.3: leader-elected scheduler tick — claims DUE jobs (FOR UPDATE SKIP LOCKED)
    // and FIRES them as `udb.scheduler.job.fired.v1` outbox events (never executes
    // payloads in-process). One winner cluster-wide via the singleton lease.
    {
        let scheduler_runtime = service.runtime.load_full();
        if let Ok(scheduler_pool) =
            scheduler_runtime.native_store_pool_for_service("scheduler", true, "")
        {
            let singleton_relation = scheduler_runtime.config().cdc.lock_log_relation();
            let outbox_relation = scheduler_runtime.config().cdc.outbox_relation();
            let lease_pool = scheduler_pool.clone();
            let tick_interval = std::time::Duration::from_secs(
                std::env::var("UDB_SCHEDULER_TICK_INTERVAL_SECS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v > 0)
                    .unwrap_or(30),
            );
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_SCHEDULER_TICK,
                "scheduler tick fired due jobs",
                lease_pool,
                singleton_relation,
                tick_interval,
                move || {
                    let pool = scheduler_pool.clone();
                    let outbox = outbox_relation.clone();
                    async move {
                        crate::runtime::service::scheduler_service::run_scheduler_tick_once(
                            &pool,
                            Some(&outbox),
                            crate::runtime::service::scheduler_service::SCHEDULER_TICK_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // 16.5.1: leader-elected lock expiry reaper — flips lapsed HELD locks to
    // EXPIRED (FOR UPDATE SKIP LOCKED) with the expired event in the same
    // transaction, so lapsed leases stop exhausting tenant quotas. Every pass
    // sweeps the lock store of EVERY active project (project-bound instances
    // included), not just the default pool.
    {
        let lock_runtime = service.runtime.load_full();
        if let Ok(lock_pool) = lock_runtime.native_store_pool_for_service("lock", true, "") {
            let singleton_relation = lock_runtime.config().cdc.lock_log_relation();
            let outbox_relation = lock_runtime.config().cdc.outbox_relation();
            let lock_catalog = service.catalog.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_LOCK_EXPIRY_REAPER,
                "lock expiry reaper flipped lapsed leases",
                lock_pool,
                singleton_relation,
                crate::runtime::service::lock_service::lock_expiry_interval(),
                move || {
                    let runtime = lock_runtime.clone();
                    let catalog = lock_catalog.clone();
                    let outbox = outbox_relation.clone();
                    async move {
                        crate::runtime::service::lock_service::run_lock_expiry_all_projects(
                            runtime.as_ref(),
                            catalog.active_project_ids(),
                            Some(&outbox),
                            crate::runtime::service::lock_service::LOCK_EXPIRY_SWEEP_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // 0.6.0: leader-elected messaging inbox retention - deletes inbox rows their
    // device acknowledged or that outlived UDB_MESSAGING_INBOX_TTL (and spent
    // KeyPackages), over the messaging store of every active project.
    {
        let messaging_runtime = service.runtime.load_full();
        if let Ok(messaging_pool) =
            messaging_runtime.native_store_pool_for_service("messaging", true, "")
        {
            let singleton_relation = messaging_runtime.config().cdc.lock_log_relation();
            let messaging_catalog = service.catalog.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_MESSAGING_INBOX_RETENTION,
                "messaging inbox retention collected rows",
                messaging_pool,
                singleton_relation,
                crate::runtime::service::messaging_service::inbox_retention_interval(),
                move || {
                    let runtime = messaging_runtime.clone();
                    let catalog = messaging_catalog.clone();
                    async move {
                        crate::runtime::service::messaging_service::run_inbox_retention_all_projects(
                            runtime.as_ref(),
                            catalog.active_project_ids(),
                            crate::runtime::service::messaging_service::inbox_ttl(),
                            crate::runtime::service::messaging_service::INBOX_RETENTION_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // Leader-elected backup maintenance: enforce each enabled BackupPolicy's
    // retention (prune old runs + their objects) and fire due scheduled backups.
    // One winner cluster-wide via the singleton lease. The shared cron evaluator
    // is injected so the grammar stays single-sourced in scheduler_service.
    {
        let backup_runtime = service.runtime.load_full();
        if let Ok(backup_pool) = backup_runtime.native_store_pool_for_service("backup", true, "") {
            let singleton_relation = backup_runtime.config().cdc.lock_log_relation();
            let lease_pool = backup_pool.clone();
            let backup_service = std::sync::Arc::new(service.build_backup_service());
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_BACKUP_RETENTION,
                "backup maintenance pruned runs / fired scheduled backups",
                lease_pool,
                singleton_relation,
                crate::runtime::service::backup_service::config::backup_maintenance_interval(),
                move || {
                    let svc = backup_service.clone();
                    async move {
                        let pruned =
                            crate::runtime::service::backup_service::retention::run_backup_retention_once(&svc)
                                .await?;
                        let fired =
                            crate::runtime::service::backup_service::retention::run_scheduled_backups_once(
                                &svc,
                                crate::runtime::service::scheduler_service::cron::next_cron_after,
                            )
                            .await?;
                        Ok::<i64, tonic::Status>(pruned + fired)
                    }
                },
            );
        }
    }
    // Leader-elected upkeep of UDB's own append-only tables: time partitions are
    // created ahead of writes (without pg_partman nothing else does), and the
    // per-table UDB_CLEANUP_RETENTION is applied (partitions dropped, log rows
    // deleted in batches).
    let cleanup_settings = crate::runtime::cleanup::CleanupSettings::from_env();
    if !cleanup_settings.enabled {
        tracing::info!("cleanup worker disabled: UDB_CLEANUP_ENABLED=false");
    } else {
        match cleanup_settings.describe() {
            Ok(tables) => tracing::info!(
                tables = %serde_json::Value::Array(tables),
                "cleanup retention in force (UDB_CLEANUP_RETENTION)"
            ),
            Err(why) => tracing::error!("{why}; no table is pruned until it is fixed"),
        }
        let retention_runtime = service.runtime.load_full();
        let cleanup_catalog = service.catalog.clone();
        if let Ok(lease_pool) = retention_runtime.native_store_pool_for_service("authz", true, "") {
            let singleton_relation = retention_runtime.config().cdc.lock_log_relation();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_SYSTEM_CLEANUP,
                "cleanup created/dropped partitions and deleted expired log rows",
                lease_pool,
                singleton_relation,
                cleanup_settings.interval,
                move || {
                    let runtime = retention_runtime.clone();
                    let settings = cleanup_settings.clone();
                    let catalog = cleanup_catalog.clone();
                    async move {
                        let native =
                            crate::runtime::cleanup::run_cleanup_once(runtime.as_ref(), &settings)
                                .await;
                        // App tables: partitions kept ahead of writes even
                        // when the native pass reported a problem.
                        let app = crate::runtime::cleanup::run_app_partition_upkeep(
                            runtime.as_ref(),
                            &catalog,
                            &settings,
                        )
                        .await;
                        match (native, app) {
                            (Ok(native), Ok(app)) => Ok(native + app),
                            (Err(why), Ok(_)) | (Ok(_), Err(why)) => Err(why),
                            (Err(native), Err(app)) => Err(format!("{native}; {app}")),
                        }
                    }
                },
            );
        }
    }
    // 9.12: leader-elected workflow tick — claims DUE workflow instances (FOR
    // UPDATE SKIP LOCKED) and atomically advances durable state + outbox
    // transition events. Since 16.3.2 the tick also owns application-level
    // compensation: it emits reverse-order `udb.workflow.compensate.step.v1`
    // events and drives COMPENSATING -> COMPENSATED; the saga recovery worker
    // keeps handling data-plane backend compensations only.
    {
        let workflow_runtime = service.runtime.load_full();
        if let Ok(workflow_pool) =
            workflow_runtime.native_store_pool_for_service("workflow", true, "")
        {
            let singleton_relation = workflow_runtime.config().cdc.lock_log_relation();
            let outbox_relation = workflow_runtime.config().cdc.outbox_relation();
            let stores = workflow_runtime.default_system_stores();
            let lease_pool = workflow_pool.clone();
            let tick_interval = std::time::Duration::from_secs(
                std::env::var("UDB_WORKFLOW_TICK_INTERVAL_SECS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v > 0)
                    .unwrap_or(30),
            );
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_WORKFLOW_TICK,
                "workflow tick advanced due instances",
                lease_pool,
                singleton_relation,
                tick_interval,
                move || {
                    let pool = workflow_pool.clone();
                    let outbox = outbox_relation.clone();
                    let stores = stores.clone();
                    async move {
                        crate::runtime::service::workflow_service::run_workflow_tick_once(
                            &pool,
                            Some(&outbox),
                            stores,
                            crate::runtime::service::workflow_service::WORKFLOW_TICK_BATCH,
                        )
                        .await
                    }
                },
            );
        }
    }
    // 9.4: leader-elected webhook delivery — reads published CDC-journal events,
    // joins them to active tenant-bound endpoints, POSTs with HMAC signatures,
    // and writes terminal delivery journal rows. One winner cluster-wide via the
    // singleton lease; no `http-client` feature means no external HTTP worker.
    let sends = crate::runtime::security::outbound_delivery_enabled();
    if !sends {
        tracing::warn!(
            "UDB_OUTBOUND_DELIVERY is off: no message, code, webhook, Kafka event or export \
             leaves this broker; what is due stays queued"
        );
    }
    #[cfg(feature = "http-client")]
    if sends {
        let webhook_runtime = service.runtime.load_full();
        if let Ok(webhook_pool) = webhook_runtime.native_store_pool_for_service("webhook", true, "")
        {
            let singleton_relation = webhook_runtime.config().cdc.lock_log_relation();
            let outbox_relation = webhook_runtime.config().cdc.outbox_relation();
            let journal_relation =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            let lease_pool = webhook_pool.clone();
            // Defense-in-depth on the shared client: no redirect following (an
            // endpoint can't 302 the delivery toward a link-local/metadata host)
            // and a bounded per-request timeout. The webhook worker additionally
            // builds a per-delivery IP-pinned client, so this is belt-and-braces.
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(crate::runtime::service::webhook_service::webhook_delivery_timeout())
                .build()
                .unwrap_or_else(|_| reqwest::Client::new());
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            // NTF1: hand the runtime to the delivery worker so it can decrypt the
            // at-rest-sealed signing secret to its plaintext HMAC key before signing.
            let webhook_rt = webhook_runtime.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_WEBHOOK_DELIVERY,
                "webhook delivery posted events",
                lease_pool,
                singleton_relation,
                crate::runtime::service::webhook_service::webhook_delivery_interval(),
                move || {
                    let pool = webhook_pool.clone();
                    let http = http.clone();
                    let outbox = outbox_relation.clone();
                    let journal = journal_relation.clone();
                    let metrics = metrics.clone();
                    let rt = webhook_rt.clone();
                    async move {
                        crate::runtime::service::webhook_service::run_webhook_delivery_worker_once(
                            &http,
                            &pool,
                            Some(&outbox),
                            &journal,
                            crate::runtime::service::webhook_service::WEBHOOK_DELIVERY_BATCH,
                            Some(&metrics),
                            rt.as_ref(),
                        )
                        .await
                    }
                },
            );
        }
    }
    // 9.6: leader-elected cache invalidation — reads published CDC-journal
    // events, derives tenant scope fail-closed, sweeps the corresponding native
    // cache namespace with Redis SCAN, and emits `udb.cache.invalidated.v1`.
    // Requires both Redis and the cache native Postgres store.
    #[cfg(feature = "redis")]
    {
        let cache_runtime = service.runtime.load_full();
        if let (Some(cache_redis), Ok(cache_pool)) = (
            cache_runtime.redis_clone(),
            cache_runtime.native_store_pool_for_service("cache", true, ""),
        ) {
            let singleton_relation = cache_runtime.config().cdc.lock_log_relation();
            let outbox_relation = cache_runtime.config().cdc.outbox_relation();
            let journal_relation =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            let lease_pool = cache_pool.clone();
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_CACHE_INVALIDATOR,
                "cache invalidation swept namespaces",
                lease_pool,
                singleton_relation,
                crate::runtime::service::cache_service::cache_invalidation_interval(),
                move || {
                    let redis = cache_redis.clone();
                    let pool = cache_pool.clone();
                    let outbox = outbox_relation.clone();
                    let journal = journal_relation.clone();
                    let metrics = metrics.clone();
                    async move {
                        crate::runtime::service::cache_service::run_cache_invalidation_worker_once(
                            &redis,
                            &pool,
                            &outbox,
                            &journal,
                            crate::runtime::service::cache_service::CACHE_INVALIDATION_BATCH,
                            Some(&metrics),
                        )
                        .await
                    }
                },
            );
        }
    }
    // 9.13: leader-elected notification delivery — drains queued PENDING
    // NotificationLog rows through the generic HTTP provider adapter. Provider
    // SDKs remain out-of-broker sidecars; this worker only uses endpoint +
    // wrapped credential envelopes from the current config.
    #[cfg(feature = "http-client")]
    if sends {
        let notification_runtime = service.runtime.load_full();
        let notification_catalog = service.catalog.clone();
        let leader_pool = notification_catalog
            .active_project_ids()
            .into_iter()
            .find_map(|project_id| {
                let context = crate::RequestContext {
                    project_id,
                    ..crate::RequestContext::default()
                };
                notification_runtime
                    .native_store_postgres_binding_for_service("notification", true, &context)
                    .ok()
                    .map(|(pool, _instance)| pool)
            });
        if let Some(leader_pool) = leader_pool {
            let singleton_relation = notification_runtime.config().cdc.lock_log_relation();
            let outbox_relation = notification_runtime.config().cdc.outbox_relation();
            // Bounded per request, so one hung provider can't stall the whole
            // sequential delivery batch (UDB_NOTIFICATION_DELIVERY_TIMEOUT_SECS).
            let http =
                crate::runtime::service::notification_service::provider_http_client().clone();
            // The swappable runtime: a config reload changes the providers the
            // next pass uses.
            let live_runtime = service.runtime.clone();
            let lease_pool = leader_pool.clone();
            let worker_runtime = notification_runtime.clone();
            let worker_catalog = notification_catalog.clone();
            let metrics: Arc<dyn MetricsRecorder> = service.metrics.clone();
            crate::runtime::service::native_runtime::NativeWorkerHost::spawn_while_leader(
                crate::runtime::singleton::WORKER_NOTIFICATION_DELIVERY,
                "notification delivery processed queued intents",
                lease_pool,
                singleton_relation,
                crate::runtime::service::notification_service::notification_delivery_interval(),
                move || {
                    let runtime = worker_runtime.clone();
                    let catalog = worker_catalog.clone();
                    let outbox = outbox_relation.clone();
                    let http = http.clone();
                    let metrics = metrics.clone();
                    let providers =
                        crate::runtime::service::notification_service::notification_delivery_providers(
                            live_runtime.load().config(),
                        );
                    async move {
                        let mut delivered = 0i64;
                        let mut failures = Vec::new();
                        for project_id in catalog.active_project_ids() {
                            let context = crate::RequestContext {
                                project_id: project_id.clone(),
                                ..crate::RequestContext::default()
                            };
                            match runtime.native_store_postgres_binding_for_service(
                                "notification",
                                true,
                                &context,
                            ) {
                                Ok((pool, _instance)) => {
                                    match crate::runtime::service::notification_service::run_notification_delivery_worker_once(
                                        &http,
                                        runtime.clone(),
                                        &pool,
                                        &project_id,
                                        Some(&outbox),
                                        crate::runtime::service::notification_service::notification_delivery_batch(),
                                        Some(&metrics),
                                        &providers,
                                    )
                                    .await
                                    {
                                        Ok(count) => delivered += count,
                                        Err(err) => failures.push(format!("{project_id}: {err}")),
                                    }
                                }
                                Err(err) => failures.push(format!("{project_id}: {err}")),
                            }
                        }
                        if failures.is_empty() {
                            Ok(delivered)
                        } else {
                            Err(format!(
                                "notification delivery project failures: {}",
                                failures.join("; ")
                            ))
                        }
                    }
                },
            );
        }
    }
    // 4.4: leader-elected compliance-evidence export — periodically writes the
    // audit window as chain-hashed JSONL (tamper-evident) to the compliance bucket
    // through the object-store helper. One winner cluster-wide via the singleton
    // lease (mirrors the scheduler tick). Off unless explicitly enabled
    // (`UDB_COMPLIANCE_EVIDENCE_EXPORT_ENABLED`) AND a compliance store resolves;
    // exports the auth audit log plus the general Postgres audit sink table.
    if sends {
        let evidence_runtime = service.runtime.load_full();
        if let Ok(evidence_pool) =
            evidence_runtime.native_store_pool_for_service("compliance", true, "")
        {
            let singleton_relation = evidence_runtime.config().cdc.lock_log_relation();
            let config = crate::runtime::evidence_export::EvidenceExportConfig::from_env();
            crate::runtime::evidence_export::spawn_evidence_export_worker(
                evidence_runtime,
                evidence_pool,
                singleton_relation,
                config,
            );
        }
    }
    // Native storage (metadata/lifecycle), asset-management (pipelines), and
    // WebRTC (rooms/peers/tracks/TURN/signaling) control-plane services.
    let storage_service = service.build_storage_service();
    let asset_service = service.build_asset_service();
    let webrtc_service = service.build_webrtc_service();

    // storage→asset auto-trigger: a detached Kafka consumer that turns finalized
    // storage files (`udb.storage.file.finalized.v1`) into asset pipelines. Only
    // when the kafka feature is built, brokers are configured, AND CDC delivery
    // is enabled — so UDB_CDC_ENABLED=false silences this consumer too (a no-Kafka
    // deployment would otherwise still spawn it and log resolve failures).
    #[cfg(feature = "kafka")]
    if sends && crate::runtime::cdc::cdc_delivery_enabled() {
        if let Some(brokers) = runtime_config.kafka_brokers.clone() {
            std::sync::Arc::new(service.build_asset_service())
                .spawn_storage_finalized_consumer(brokers);
        }
    } else {
        tracing::info!(
            "storage→asset auto-trigger consumer disabled: UDB_CDC_ENABLED or \
             UDB_OUTBOUND_DELIVERY is off"
        );
    }

    // 5.2: leader-elected Kafka trigger-manager — reconciles one consumer per
    // distinct pipeline `trigger_topic` (fail-closed if a topic is absent; no
    // auto-create), so arbitrary topics (not just storage-finalized) can fire
    // pipelines. Leader-only (one set of consumers cluster-wide via the lease).
    #[cfg(feature = "kafka")]
    if sends && crate::runtime::cdc::cdc_delivery_enabled() {
        if let Some(brokers) = runtime_config.kafka_brokers.clone() {
            let trigger_runtime = service.runtime.load_full();
            if let Ok(trigger_pool) =
                trigger_runtime.native_store_pool_for_service("asset", true, "")
            {
                let singleton_relation = trigger_runtime.config().cdc.lock_log_relation();
                std::sync::Arc::new(service.build_asset_service()).spawn_trigger_manager(
                    brokers,
                    trigger_pool,
                    singleton_relation,
                );
            }
        }
    }

    // Network-isolate the native auth control plane. `AuthnService` /
    // `AuthzService` / `ApiKeyService` trust their caller — they are a policy
    // decision point that accepts the subject principal as input, plus a
    // verified-external-claims bridge — so they must NOT be exposed on the public
    // `DataBroker` listener where any client could assert arbitrary identity,
    // roles, or scopes. They bind to a separate address (`UDB_AUTH_GRPC_ADDR`),
    // defaulting to loopback so only trusted same-host PEPs/gateways can reach
    // them out of the box; operators set it to an internal interface for
    // cross-host PEPs.
    let auth_addr: SocketAddr = match runtime_config.native_services.control_plane_addr.as_str() {
        raw if !raw.trim().is_empty() => raw
            .trim()
            .parse()
            .map_err(|err| format!("invalid UDB_AUTH_GRPC_ADDR '{raw}': {err}"))?,
        _ => SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            addr.port().wrapping_add(10),
        ),
    };
    tracing::info!(
        %auth_addr,
        public_addr = %addr,
        "native auth control plane (Authn/Authz/ApiKey) bound to an internal \
         listener, isolated from the public DataBroker port; set \
         UDB_AUTH_GRPC_ADDR to expose it on a trusted interface"
    );

    // Peer-facing WebRTC listener. Admin/control-plane WebRTC RPCs stay on the
    // native listener above; browser/app peers use this separate listener with
    // room/peer JWT scopes instead of `udb:admin`.
    let webrtc_addr: SocketAddr = match runtime_config.native_services.webrtc_peer_addr.as_str() {
        raw if !raw.trim().is_empty() => raw
            .trim()
            .parse()
            .map_err(|err| format!("invalid UDB_WEBRTC_GRPC_ADDR '{raw}': {err}"))?,
        _ => SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            addr.port().wrapping_add(20),
        ),
    };
    tracing::info!(
        %webrtc_addr,
        public_addr = %addr,
        "WebRTC peer listener bound with peer-token auth; set \
         UDB_WEBRTC_GRPC_ADDR to expose it on a trusted interface"
    );

    let auth_server = listener::ListenerServer::new(
        "native-control-plane",
        grpc_server_builder().layer(make_layer()),
        &runtime_config.service.tls,
    )?;
    // Phase 1: per-RPC auth is driven by the proto `endpoint_security`
    // annotations (see `method_security`). A tower layer is used instead of a
    // tonic interceptor because only the layer sees the request URI/path needed
    // to select per-method policy.
    let msec = method_security::MethodSecurityLayer::new().with_metrics(metrics.clone());
    // Phase 10: gRPC health reporting for the native control-plane listener
    // (DataBroker already has one); marks each native service Serving iff mounted.
    let native_health_runtime = service.runtime_snapshot();
    let native_health = handlers_meta::build_listener_health_service(
        handlers_meta::HealthPlane::NativeControlPlane,
        &runtime_config,
        Some(native_health_runtime.as_ref()),
    )
    .await;
    let (listener_shutdown_tx, listener_shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = listener_shutdown_tx.send(true);
    });
    // The native service set is mounted by the same function the served-stack
    // conformance tests use, so production and tests cannot drift.
    let native_routes = NativeControlPlaneServices {
        authn: authn_service,
        authz: authz_service,
        api_key: api_key_service,
        identity_provider: identity_provider_service,
        control_plane: control_plane_service,
        tenant: tenant_service,
        lock: lock_service,
        messaging: messaging_service,
        scheduler: scheduler_service,
        vault: vault_service,
        cache: cache_service,
        webhook: webhook_service,
        backup: backup_service,
        search: search_service,
        config: config_service,
        metering: metering_service,
        livequery: livequery_service,
        workflow: workflow_service,
        embedding: embedding_service,
        notification: notification_service,
        analytics: analytics_service,
        storage: storage_service,
        asset: asset_service,
        webrtc: webrtc_service.clone(),
    }
    .into_routes(&msec);
    let auth_fut = auth_server.serve(
        native_routes.add_service(native_health),
        auth_addr,
        listener_shutdown_signal(listener_shutdown_rx.clone()),
    );

    let webrtc_peer_server = listener::ListenerServer::new(
        "webrtc-peer",
        grpc_server_builder().layer(make_layer()),
        &runtime_config.service.tls,
    )?;
    let peer_auth = WebrtcPeerTokenAuth::new();
    let webrtc_health_runtime = service.runtime_snapshot();
    let webrtc_peer_health = handlers_meta::build_listener_health_service(
        handlers_meta::HealthPlane::WebRtcPeer,
        &runtime_config,
        Some(webrtc_health_runtime.as_ref()),
    )
    .await;
    let webrtc_peer_routes = tonic::service::Routes::new(webrtc_peer_health)
        .add_service(
            msec.wrap(webrtc_service::PeerServiceServer::with_interceptor(
                webrtc_service.clone(),
                peer_auth.clone(),
            )),
        )
        .add_service(
            msec.wrap(webrtc_service::TrackServiceServer::with_interceptor(
                webrtc_service.clone(),
                peer_auth.clone(),
            )),
        )
        .add_service(
            msec.wrap(webrtc_service::TurnServiceServer::with_interceptor(
                webrtc_service.clone(),
                peer_auth.clone(),
            )),
        )
        .add_service(
            msec.wrap(webrtc_service::SignalingServiceServer::with_interceptor(
                webrtc_service,
                peer_auth,
            )),
        );
    let webrtc_peer_fut = webrtc_peer_server.serve(
        webrtc_peer_routes,
        webrtc_addr,
        listener_shutdown_signal(listener_shutdown_rx.clone()),
    );

    // Optional co-located UDS data-plane (PERF_TODO §3) — clone before the
    // service is moved into the TCP builder. No-op unless UDB_DATA_UDS_PATH is set.
    #[cfg(unix)]
    let _uds_data_plane = spawn_uds_data_plane(
        service.clone(),
        grpc_timeout,
        grpc_max_concurrent,
        grpc_max_message_bytes,
    );
    let cdc_engine = service.cdc_engine.clone();
    let data_routes = tonic::service::Routes::new(reflection_service)
        .add_service(health_service)
        .add_service(
            DataBrokerServer::new(service)
                .max_decoding_message_size(grpc_max_message_bytes)
                .max_encoding_message_size(grpc_max_message_bytes),
        );
    let main_fut = server.serve(
        data_routes,
        addr,
        listener_shutdown_signal(listener_shutdown_rx.clone()),
    );

    // Optional ws:// signalling bridge (feature `ws-signalling`, activated by
    // UDB_WS_SIGNALLING_ADDR). Runs as a detached task bound to the same shutdown
    // signal as tonic: a signalling failure logs but never brings down the data
    // plane.
    #[cfg(feature = "ws-signalling")]
    let _ws_signalling = crate::runtime::signalling::SignalingServer::spawn_from_env_with_shutdown(
        shutdown_signal(),
    );

    // Tier-7 #31: optional SCIM 2.0 HTTP/REST surface for off-the-shelf
    // provisioners (Okta/Entra/OneLogin). OFF by default; binds only when
    // UDB_SCIM_HTTP_ADDR is set (and a bearer token is configured). Maps HTTP
    // requests onto the SAME gRPC SCIM handlers, so persistence + IdP events are
    // not duplicated. Detached task bound to the shared shutdown signal.
    let _scim_http = auth_service::spawn_scim_http_from_env(scim_http_idp, shutdown_signal());
    // W9 (4.2): SAML ACS/metadata HTTP listener — mirrors SCIM (off by default,
    // fail-closed, reuses the gRPC IdP saml_acs handler + its XML-DSig check).
    let _saml_http = auth_service::spawn_saml_http_from_env(saml_http_idp, shutdown_signal());

    // Run selected listeners together; if one exits (error, graceful shutdown, or
    // unexpected listener completion), bring down all. `try_join!` waits after an
    // `Ok(())`, which allowed one native listener to disappear while the public
    // data-plane kept serving.
    match (native_control_plane_enabled, native_webrtc_peer_enabled) {
        (true, true) => {
            tokio::pin!(main_fut);
            tokio::pin!(auth_fut);
            tokio::pin!(webrtc_peer_fut);
            tokio::select! {
                result = &mut main_fut => listener_finished("data-plane", result, *listener_shutdown_rx.borrow())?,
                result = &mut auth_fut => listener_finished("native-control-plane", result, *listener_shutdown_rx.borrow())?,
                result = &mut webrtc_peer_fut => listener_finished("webrtc-peer", result, *listener_shutdown_rx.borrow())?,
            }
        }
        (true, false) => {
            tokio::pin!(main_fut);
            tokio::pin!(auth_fut);
            tokio::select! {
                result = &mut main_fut => listener_finished("data-plane", result, *listener_shutdown_rx.borrow())?,
                result = &mut auth_fut => listener_finished("native-control-plane", result, *listener_shutdown_rx.borrow())?,
            }
        }
        (false, true) => {
            tokio::pin!(main_fut);
            tokio::pin!(webrtc_peer_fut);
            tokio::select! {
                result = &mut main_fut => listener_finished("data-plane", result, *listener_shutdown_rx.borrow())?,
                result = &mut webrtc_peer_fut => listener_finished("webrtc-peer", result, *listener_shutdown_rx.borrow())?,
            }
        }
        (false, false) => unreachable!("handled before native service construction"),
    }
    if let Some(engine) = cdc_engine {
        engine.stop_tailer().await;
    }
    Ok(())
}

async fn listener_shutdown_signal(mut shutdown: tokio::sync::watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.changed().await;
}

fn listener_finished(
    listener: &'static str,
    result: Result<(), Box<dyn std::error::Error + Send + Sync>>,
    shutdown_requested: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    match result {
        Ok(()) if shutdown_requested => {
            tracing::info!(listener, "gRPC listener exited after shutdown signal");
            Ok(())
        }
        Ok(()) => {
            let err =
                std::io::Error::other(format!("{listener} gRPC listener exited unexpectedly"));
            tracing::error!(
                listener,
                error = %err,
                "gRPC listener exited without shutdown; shutting down sibling listeners"
            );
            Err(err.into())
        }
        Err(err) => {
            // tonic says only "transport error"; the reason, such as an address that is
            // already in use, is in the sources.
            let mut reason = err.to_string();
            let mut source = err.source();
            while let Some(cause) = source {
                reason.push_str(&format!(": {cause}"));
                source = cause.source();
            }
            tracing::error!(
                listener,
                error = %reason,
                "gRPC listener failed; shutting down sibling listeners"
            );
            Err(std::io::Error::other(format!("{listener} gRPC listener failed: {reason}")).into())
        }
    }
}

async fn start_cdc_engine(
    runtime: &DataBrokerRuntime,
    metrics: Arc<dyn MetricsRecorder>,
) -> Option<Arc<CdcEngine>> {
    // Honor UDB_CDC_ENABLED=false — don't start the tailer at all (the documented
    // single-node / load-test mitigation). Default = enabled when unset.
    if !crate::runtime::cdc::cdc_delivery_enabled() {
        tracing::info!("CDC tailer disabled: UDB_CDC_ENABLED=false");
        return None;
    }
    // Events are still recorded in the outbox; nothing drains it on this broker.
    // The journal-only tailer sends nothing: it feeds the journal and local streams.
    if !crate::runtime::security::outbound_delivery_enabled() && !runtime.config().cdc.journal_only
    {
        tracing::info!("CDC tailer disabled: UDB_OUTBOUND_DELIVERY is off");
        return None;
    }
    let kafka_brokers = runtime
        .config()
        .kafka_brokers
        .clone()
        .or_else(|| runtime.config().cdc.journal_only.then(String::new));
    let Some(kafka_brokers) = kafka_brokers else {
        tracing::info!("CDC tailer disabled: kafka_brokers is not configured");
        return None;
    };
    let Some(pg_pool) = runtime.pg_pool_clone() else {
        tracing::warn!("CDC tailer disabled: PostgreSQL pool is not configured");
        return None;
    };
    let pg_dsn = if !runtime.config().primary.direct_dsn.trim().is_empty() {
        runtime.config().primary.direct_dsn.trim().to_string()
    } else {
        runtime.config().primary.pooler_dsn.trim().to_string()
    };
    if pg_dsn.is_empty() {
        tracing::warn!("CDC tailer disabled: primary PostgreSQL DSN is not configured");
        return None;
    };
    let singleton_pool = pg_pool.clone();
    let singleton_relation = runtime.config().cdc.lock_log_relation();

    #[cfg(feature = "redis")]
    let engine = CdcEngine::new(
        pg_pool,
        runtime.redis_clone(),
        &kafka_brokers,
        pg_dsn,
        metrics,
        runtime.config().cdc.clone(),
    );
    #[cfg(not(feature = "redis"))]
    let engine = CdcEngine::new(
        pg_pool,
        &kafka_brokers,
        pg_dsn,
        metrics,
        runtime.config().cdc.clone(),
    );
    match engine {
        Ok(engine) => {
            // A policy dependency failure is not an empty allowlist. Refuse to
            // expose/start this CDC engine until one complete generation loads.
            if let Err(err) = engine.load_topic_policies().await {
                tracing::error!("CDC engine start refused: topic policy load failed: {err}");
                return None;
            }
            // Capture enrollment must complete before native ACK can delete
            // original outbox rows. A configured but unready source refuses the
            // CDC engine rather than advertising an incomplete source guarantee.
            // Source capture (and its destination binding) feeds Kafka; a
            // journal-only build has neither.
            #[cfg(feature = "kafka")]
            let postgres_source = match std::env::var("UDB_CDC_POSTGRES_SOURCE_DSN") {
                Ok(dsn) if !dsn.trim().is_empty() => {
                    let factory = crate::runtime::cdc::source::PostgresCdcSource {
                        dsn,
                        publication: std::env::var("UDB_CDC_POSTGRES_SOURCE_TABLE")
                            .unwrap_or_else(|_| runtime.config().cdc.outbox_relation()),
                        slot: std::env::var("UDB_CDC_POSTGRES_SOURCE_SLOT")
                            .unwrap_or_else(|_| "udb-postgres-source".into()),
                    };
                    match crate::runtime::cdc::postgres_source::prepare(&factory).await {
                        Ok(source) => Some(source),
                        Err(err) => {
                            tracing::error!(
                                "CDC engine start refused: source capture enrollment failed: {err}"
                            );
                            return None;
                        }
                    }
                }
                _ => None,
            };
            #[cfg(feature = "kafka")]
            if let Some(source) = postgres_source.as_ref() {
                if let Err(err) = engine.bind_source_destination(source.as_ref()).await {
                    tracing::error!(
                        "CDC engine start refused: source destination binding failed: {err}"
                    );
                    return None;
                }
            }
            let engine = Arc::new(engine);
            tokio::spawn({
                let engine = engine.clone();
                async move {
                    engine.run_topic_policy_reload_loop().await;
                }
            });
            // U21: reset in-doubt `publishing` rows left by a prior process epoch
            // before tailing (no-op outside KafkaTransactional mode).
            if let Err(err) = engine.run_indoubt_recovery_on_startup().await {
                tracing::warn!("CDC in-doubt recovery on startup failed: {err}");
            }
            tokio::spawn({
                let engine = engine.clone();
                async move {
                    engine.run_advisory_lock_loop().await;
                }
            });
            tokio::spawn({
                let engine = engine.clone();
                async move {
                    shutdown_signal().await;
                    engine.stop_tailer().await;
                }
            });
            // Item 6: wire the generic `CdcSource` path for configured native
            // source adapters. Each source persists offsets through the same
            // `tail_source` loop; operators opt in per backend with env config.
            #[cfg(feature = "kafka")]
            if let Some(source) = postgres_source {
                let engine = engine.clone();
                let singleton_pool = singleton_pool.clone();
                let singleton_relation = singleton_relation.clone();
                tokio::spawn(async move {
                    loop {
                        let engine = engine.clone();
                        let source = source.clone();
                        match crate::runtime::singleton::run_while_leader_fenced(
                                &singleton_pool,
                                &singleton_relation,
                                crate::runtime::singleton::WORKER_CDC_POSTGRES_SOURCE,
                                crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
                                |fence| async move {
                                    engine.tail_source_fenced(source, Some(&fence)).await
                                },
                            )
                            .await
                            {
                                Ok(Some(Ok(()))) => {}
                                Ok(Some(Err(err))) if err.starts_with("CDC_SOURCE_DESTINATION_REFUSED:") || err.starts_with("CDC_SOURCE_BINDING_REFUSED:") => {
                                    tracing::error!("CDC Postgres source tailer refused its durable binding: {err}");
                                    break;
                                }
                                Ok(Some(Err(err))) => {
                                    tracing::warn!("CDC Postgres source tailer exited: {err}")
                                }
                                Ok(None) => tracing::debug!(
                                    "CDC Postgres source tailer idle: singleton lease held by peer"
                                ),
                                Err(err) => {
                                    tracing::warn!("CDC Postgres source tailer lease failed: {err}")
                                }
                            }
                        tokio::time::sleep(crate::runtime::singleton::WORKER_SINGLETON_RETRY_SLEEP)
                            .await;
                    }
                });
                tracing::info!("CDC Postgres captured table source tailer started");
            }
            #[cfg(all(feature = "kafka", feature = "mysql"))]
            if let Ok(dsn) = std::env::var("UDB_CDC_MYSQL_SOURCE_DSN") {
                if !dsn.trim().is_empty() {
                    let server_id = std::env::var("UDB_CDC_MYSQL_SOURCE_SERVER_ID")
                        .ok()
                        .and_then(|v| v.parse::<u32>().ok())
                        .unwrap_or(5401);
                    let source: std::sync::Arc<dyn crate::runtime::cdc::CdcSource> =
                        std::sync::Arc::new(crate::runtime::cdc::source::MysqlBinlogSource {
                            dsn,
                            server_id,
                        });
                    let engine = engine.clone();
                    let singleton_pool = singleton_pool.clone();
                    let singleton_relation = singleton_relation.clone();
                    tokio::spawn(async move {
                        loop {
                            let engine = engine.clone();
                            let source = source.clone();
                            match crate::runtime::singleton::run_while_leader_fenced(
                                &singleton_pool,
                                &singleton_relation,
                                crate::runtime::singleton::WORKER_CDC_MYSQL_SOURCE,
                                crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
                                |fence| async move {
                                    engine.tail_source_fenced(source, Some(&fence)).await
                                },
                            )
                            .await
                            {
                                Ok(Some(Ok(()))) => {}
                                Ok(Some(Err(err))) => {
                                    tracing::warn!("CDC MySQL source tailer exited: {err}")
                                }
                                Ok(None) => tracing::debug!(
                                    "CDC MySQL source tailer idle: singleton lease held by peer"
                                ),
                                Err(err) => {
                                    tracing::warn!("CDC MySQL source tailer lease failed: {err}")
                                }
                            }
                            tokio::time::sleep(
                                crate::runtime::singleton::WORKER_SINGLETON_RETRY_SLEEP,
                            )
                            .await;
                        }
                    });
                    tracing::info!("CDC MySQL table source tailer started");
                }
            }
            #[cfg(all(feature = "kafka", feature = "mongodb-native"))]
            if let Ok(uri) = std::env::var("UDB_CDC_MONGO_SOURCE_URI") {
                let database = std::env::var("UDB_CDC_MONGO_SOURCE_DB").unwrap_or_default();
                if !uri.trim().is_empty() && !database.trim().is_empty() {
                    let collection = std::env::var("UDB_CDC_MONGO_SOURCE_COLLECTION")
                        .ok()
                        .filter(|v| !v.trim().is_empty());
                    let source: std::sync::Arc<dyn crate::runtime::cdc::CdcSource> =
                        std::sync::Arc::new(crate::runtime::cdc::source::MongoCdcSource {
                            uri,
                            database,
                            collection,
                        });
                    let engine = engine.clone();
                    let singleton_pool = singleton_pool.clone();
                    let singleton_relation = singleton_relation.clone();
                    tokio::spawn(async move {
                        loop {
                            let engine = engine.clone();
                            let source = source.clone();
                            match crate::runtime::singleton::run_while_leader_fenced(
                                &singleton_pool,
                                &singleton_relation,
                                crate::runtime::singleton::WORKER_CDC_MONGODB_SOURCE,
                                crate::runtime::singleton::WORKER_SINGLETON_LEASE_TTL,
                                |fence| async move {
                                    engine.tail_source_fenced(source, Some(&fence)).await
                                },
                            )
                            .await
                            {
                                Ok(Some(Ok(()))) => {}
                                Ok(Some(Err(err))) => {
                                    tracing::warn!("CDC MongoDB source tailer exited: {err}")
                                }
                                Ok(None) => tracing::debug!(
                                    "CDC MongoDB source tailer idle: singleton lease held by peer"
                                ),
                                Err(err) => {
                                    tracing::warn!("CDC MongoDB source tailer lease failed: {err}")
                                }
                            }
                            tokio::time::sleep(
                                crate::runtime::singleton::WORKER_SINGLETON_RETRY_SLEEP,
                            )
                            .await;
                        }
                    });
                    tracing::info!("CDC MongoDB change-stream source tailer started");
                }
            }
            Some(engine)
        }
        Err(err) => {
            tracing::warn!("CDC tailer disabled: Kafka producer initialization failed: {err}");
            None
        }
    }
}

async fn metrics_http_server(
    metrics: Arc<PrometheusMetrics>,
    runtime: DataBrokerRuntime,
    addr: SocketAddr,
    allowed_cidr: Option<String>,
) {
    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::warn!("metrics endpoint disabled: {err}");
            return;
        }
    };

    // GAP 18: Optional IP-allowlist for the metrics scrape endpoint.
    let allowed_cidr: Option<String> = allowed_cidr
        .map(|cidr| cidr.trim().to_string())
        .filter(|cidr| !cidr.is_empty());

    loop {
        let Ok((mut socket, peer)) = listener.accept().await else {
            continue;
        };

        // GAP 18: Enforce IP allowlist when configured.
        if let Some(allow) = &allowed_cidr
            && !ip_matches_allow_entry(peer.ip(), allow)
        {
            tracing::debug!(peer = %peer.ip(), "metrics scrape rejected: not in allowed CIDR");
            continue;
        }

        refresh_native_service_degraded_metrics(&runtime, metrics.as_ref());
        let text = metrics.gather_text(&format!(
            "{}{}",
            runtime.cache_metrics_text(),
            format!(
                "{}{}",
                runtime.encryption_metrics_text(),
                runtime.pg_pool_metrics_text()
            )
        ));
        let ready_runtime = runtime.clone();
        let ready_metrics = metrics.clone();
        tokio::spawn(async move {
            // GAP 18: Read the incoming request with a 5-second deadline.
            // Without this, port scanners get a 200 OK with full metrics data
            // before sending a single byte, and slow-loris clients hold
            // connections open indefinitely.
            let mut buf = [0u8; 256];
            let n = tokio::time::timeout(Duration::from_secs(5), socket.read(&mut buf))
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or(0);
            // Phase 10: the metrics listener also answers HTTP liveness/readiness
            // probes (`/healthz`, `/readyz`). `/readyz` is derived from the same
            // ReadinessFacts as GetHealthReport and doctor, so the scrape
            // listener cannot claim a disconnected static readiness posture.
            let request = String::from_utf8_lossy(&buf[..n]);
            let path = request
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("/");
            let response = if path == "/healthz" {
                let body = "ok\n";
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
            } else if path == "/readyz" {
                let (status, body) =
                    metrics_readiness_response(&ready_runtime, ready_metrics.as_ref()).await;
                format!(
                    "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
            } else {
                // GAP 18: charset=utf-8 is required by the Prometheus text format spec.
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain; version=0.0.4; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    text.len(),
                    text
                )
            };
            let _ = socket.write_all(response.as_bytes()).await;
        });
    }
}

async fn metrics_readiness_response(
    runtime: &DataBrokerRuntime,
    metrics: &dyn MetricsRecorder,
) -> (&'static str, String) {
    let native_statuses =
        crate::runtime::service::native_registry::resolved_native_service_statuses(
            runtime.config(),
        );
    refresh_native_service_degraded_metrics(runtime, metrics);
    let auth_triples = auth_readiness_triples(&SecurityConfig::current()).await;
    let readiness = crate::runtime::slo::build_readiness_facts(
        &runtime.current_init_report(),
        &native_statuses,
        &auth_triples,
    );
    if readiness.passed() {
        return ("200 OK", "ready\n".to_string());
    }

    let mut body = String::from("not ready\n");
    for err in readiness.errors() {
        body.push_str("error: ");
        body.push_str(&err);
        body.push('\n');
    }
    for warn in readiness.warnings() {
        body.push_str("warning: ");
        body.push_str(&warn);
        body.push('\n');
    }
    ("503 Service Unavailable", body)
}

fn refresh_native_service_degraded_metrics(
    runtime: &DataBrokerRuntime,
    metrics: &dyn MetricsRecorder,
) {
    for status in
        crate::runtime::service::native_registry::resolved_native_service_statuses(runtime.config())
    {
        metrics.set_native_service_degraded(
            &status.service_id,
            status.degraded || (status.enabled && !status.mounted),
        );
    }
}

async fn cdc_metrics_poller(runtime: DataBrokerRuntime, metrics: Arc<dyn MetricsRecorder>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
    loop {
        interval.tick().await;
        if let Ok((lag, depth)) = runtime.cdc_outbox_metrics().await {
            metrics.set_cdc_lag_seconds(lag);
            metrics.set_cdc_outbox_depth(depth);
        }
    }
}

fn any_mtls_required(service: &crate::runtime::config::ServiceSettings) -> bool {
    service.mtls_required
        || service.broker_to_broker_mtls_required
        || service.internal_control_mtls_required
}

fn validate_secure_transport(
    service: &crate::runtime::config::ServiceSettings,
) -> Result<(), String> {
    if service.require_secure_transport && !service.tls.has_server_identity() {
        return Err(
            "UDB_REQUIRE_SECURE_TRANSPORT/UDB_TLS_REQUIRED is enabled but TLS cert/key is not configured"
                .to_string(),
        );
    }
    if any_mtls_required(service) {
        if !service.tls.has_server_identity() {
            return Err("mTLS is enabled but TLS cert/key is not configured".to_string());
        }
        if !service.tls.has_client_ca() {
            return Err(
                "mTLS is enabled but UDB_MTLS_CLIENT_CA_PEM/PATH is not configured".to_string(),
            );
        }
    }
    Ok(())
}

fn tls_config_from_settings(
    settings: &crate::runtime::config::TlsSettings,
) -> Result<Option<ServerTlsConfig>, Box<dyn std::error::Error>> {
    let Some(cert) = config_bytes(settings.cert_pem.as_deref(), settings.cert_path.as_deref())?
    else {
        return Ok(None);
    };
    let Some(key) = config_bytes(settings.key_pem.as_deref(), settings.key_path.as_deref())? else {
        return Ok(None);
    };
    let mut tls = ServerTlsConfig::new().identity(Identity::from_pem(cert, key));
    if let Some(ca) = config_bytes(
        settings.client_ca_pem.as_deref(),
        settings.client_ca_path.as_deref(),
    )? {
        tls = tls
            .client_ca_root(Certificate::from_pem(ca))
            .client_auth_optional(settings.client_cert_optional());
    }
    Ok(Some(tls))
}

fn config_bytes(
    pem: Option<&str>,
    path: Option<&str>,
) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
    if let Some(value) = pem.filter(|value| !value.trim().is_empty()) {
        return Ok(Some(value.as_bytes().to_vec()));
    }
    if let Some(value) = path.filter(|value| !value.trim().is_empty()) {
        return Ok(Some(fs::read(value)?));
    }
    Ok(None)
}

fn proto_cdc_envelope(envelope: crate::cdc::CdcEnvelope) -> CdcEnvelope {
    CdcEnvelope {
        event_id: envelope.event_id,
        topic: envelope.topic,
        partition_key: envelope.partition_key,
        payload_json: envelope.payload_json,
        published_at: Some(prost_types::Timestamp {
            seconds: envelope.published_at.timestamp(),
            nanos: envelope.published_at.timestamp_subsec_nanos() as i32,
        }),
        progress_only: envelope.progress_only,
        journal_position: envelope.journal_position,
    }
}

type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .unwrap_or_else(|err| {
                    // Signal handler installation can fail in some restricted container
                    // environments. Log the error but don't crash — ctrl-c will still work.
                    tracing::warn!(
                        "failed to install SIGTERM handler: {}; only SIGINT (ctrl-c) will trigger graceful shutdown",
                        err
                    );
                    // Return a signal stream that never fires as a safe fallback.
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                        .expect("install SIGHUP fallback handler")
                });
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn spawn_config_reload_watcher(service: DataBrokerService) {
    #[cfg(unix)]
    tokio::spawn(async move {
        let mut hangup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        {
            Ok(signal) => signal,
            Err(err) => {
                tracing::warn!("failed to install SIGHUP reload handler: {err}");
                return;
            }
        };
        while hangup.recv().await.is_some() {
            let report = service.reload_runtime_from_env("sighup").await;
            if report.applied {
                tracing::info!(
                    reload_id = report.reload_id,
                    previous_generation = report.previous_generation,
                    new_generation = report.new_generation,
                    previous_client_count = report.previous_client_count,
                    active_client_count = report.active_client_count,
                    changed_instances = ?report.changed_instances,
                    warnings = ?report.warnings,
                    "UDB runtime config reload applied"
                );
            } else {
                tracing::warn!(
                    reload_id = report.reload_id,
                    accepted = report.accepted,
                    rolled_back = report.rolled_back,
                    validation_errors = ?report.validation_errors,
                    failed_health_checks = ?report.failed_health_checks,
                    warnings = ?report.warnings,
                    "UDB runtime config reload rejected"
                );
            }
        }
    });

    #[cfg(not(unix))]
    {
        let _ = service;
    }
}

fn saga_record_to_proto(r: crate::runtime::saga::SagaAdminRecord) -> SagaRecord {
    SagaRecord {
        saga_id: r.saga_id,
        tx_id: r.tx_id,
        tenant_id: r.tenant_id,
        correlation_id: r.correlation_id,
        status: r.status,
        current_step: r.current_step,
        steps_json: r.steps_json.to_string().into_bytes(),
        compensations_json: r.compensations_json.to_string().into_bytes(),
        last_error: r.last_error,
        created_at_unix: r.created_at.timestamp(),
        updated_at_unix: r.updated_at.timestamp(),
    }
}

/// The longest write receipt sent as a header. The receipt names every projection
/// task of the write, so it grows with the rows, while gRPC clients refuse a
/// response whose metadata passes 8 to 16 KiB in all: the caller would get an
/// error for a write that is committed.
const MAX_WRITE_RECEIPT_HEADER_BYTES: usize = 4096;

/// The write receipt as a header, for callers that read no body field. A longer
/// receipt is only in the body (`write_receipt`, `write_receipt_json`), whole.
fn insert_write_receipt_header(metadata: &mut tonic::metadata::MetadataMap, receipt_json: &str) {
    if receipt_json.len() <= MAX_WRITE_RECEIPT_HEADER_BYTES {
        insert_ascii_header(metadata, "x-udb-write-receipt", receipt_json);
    }
}

fn insert_ascii_header(
    metadata: &mut tonic::metadata::MetadataMap,
    key: &'static str,
    value: &str,
) {
    if value.trim().is_empty() {
        return;
    }
    if let Ok(parsed) = value.parse() {
        metadata.insert(key, parsed);
    }
}

// Phase G: service.rs split — inherent RPC handler bodies + tests.
mod handlers_admin;
mod handlers_catalog;
mod handlers_cdc_group;
pub(crate) mod handlers_data;
mod handlers_meta;
mod handlers_object;
mod handlers_policy;
mod handlers_purge;
mod handlers_resource;
mod handlers_stores;
mod handlers_tx;
mod handlers_vector;
pub(crate) mod schema_permission;

#[tonic::async_trait]

impl DataBroker for DataBrokerService {
    type BatchSelectStream = ResponseStream<RecordSet>;
    type SelectV2Stream = ResponseStream<crate::proto::RecordBatchV2>;
    type BatchUpsertStream = ResponseStream<MutationResponse>;
    type VectorBatchUpsertStream = ResponseStream<MutationResponse>;
    type GetObjectStream = ResponseStream<Chunk>;
    type BeginTxStream = ResponseStream<TxStatus>;
    type PublishCDCStream = ResponseStream<CdcEnvelope>;

    async fn select(&self, request: Request<SelectRequest>) -> Result<Response<RecordSet>, Status> {
        self.select_inner(request).await
    }

    async fn select_v2(
        &self,
        request: Request<SelectRequest>,
    ) -> Result<Response<Self::SelectV2Stream>, Status> {
        self.select_v2_inner(request).await
    }

    async fn batch_select(
        &self,
        request: Request<tonic::Streaming<SelectRequest>>,
    ) -> Result<Response<Self::BatchSelectStream>, Status> {
        self.batch_select_inner(request).await
    }

    async fn insert(
        &self,
        request: Request<UpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.insert_inner(request).await
    }

    async fn upsert(
        &self,
        request: Request<UpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.upsert_inner(request).await
    }

    async fn batch_upsert(
        &self,
        request: Request<tonic::Streaming<UpsertRequest>>,
    ) -> Result<Response<Self::BatchUpsertStream>, Status> {
        self.batch_upsert_inner(request).await
    }

    async fn vector_search(
        &self,
        request: Request<VectorSearchRequest>,
    ) -> Result<Response<VectorSet>, Status> {
        self.vector_search_inner(request).await
    }

    async fn vector_hybrid_search(
        &self,
        request: Request<VectorHybridSearchRequest>,
    ) -> Result<Response<VectorSet>, Status> {
        self.vector_hybrid_search_inner(request).await
    }

    async fn vector_upsert(
        &self,
        request: Request<VectorUpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.vector_upsert_inner(request).await
    }

    async fn vector_batch_upsert(
        &self,
        request: Request<tonic::Streaming<VectorUpsertRequest>>,
    ) -> Result<Response<Self::VectorBatchUpsertStream>, Status> {
        self.vector_batch_upsert_inner(request).await
    }

    async fn put_object(
        &self,
        request: Request<tonic::Streaming<Chunk>>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.put_object_inner(request).await
    }

    async fn get_object(
        &self,
        request: Request<crate::proto::ObjectRequest>,
    ) -> Result<Response<Self::GetObjectStream>, Status> {
        self.get_object_inner(request).await
    }

    async fn generate_presigned_url(
        &self,
        request: Request<UrlRequest>,
    ) -> Result<Response<UrlResponse>, Status> {
        self.generate_presigned_url_inner(request).await
    }

    async fn initiate_multipart_upload(
        &self,
        request: Request<MultipartUploadRequest>,
    ) -> Result<Response<MultipartUploadResponse>, Status> {
        self.initiate_multipart_upload_inner(request).await
    }

    async fn complete_multipart_upload(
        &self,
        request: Request<crate::proto::CompleteMultipartUploadRequest>,
    ) -> Result<Response<crate::proto::CompleteMultipartUploadResponse>, Status> {
        self.complete_multipart_upload_inner(request).await
    }

    async fn abort_multipart_upload(
        &self,
        request: Request<crate::proto::AbortMultipartUploadRequest>,
    ) -> Result<Response<crate::proto::AbortMultipartUploadResponse>, Status> {
        self.abort_multipart_upload_inner(request).await
    }

    async fn begin_tx(
        &self,
        request: Request<tonic::Streaming<Mutation>>,
    ) -> Result<Response<Self::BeginTxStream>, Status> {
        self.begin_tx_inner(request).await
    }

    async fn publish_cdc(
        &self,
        request: Request<CdcSubscriptionRequest>,
    ) -> Result<Response<Self::PublishCDCStream>, Status> {
        self.publish_cdc_inner(request).await
    }

    async fn create_materialized_view(
        &self,
        request: Request<ViewDefinition>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.create_materialized_view_inner(request).await
    }

    async fn enqueue_outbox_event(
        &self,
        request: Request<EnqueueOutboxEventRequest>,
    ) -> Result<Response<EnqueueOutboxEventResponse>, Status> {
        self.enqueue_outbox_event_inner(request).await
    }

    async fn ack_cdc_events(
        &self,
        request: Request<crate::proto::AckCdcEventsRequest>,
    ) -> Result<Response<crate::proto::AckCdcEventsResponse>, Status> {
        self.ack_cdc_events_inner(request).await
    }

    async fn nack_cdc_events(
        &self,
        request: Request<crate::proto::NackCdcEventsRequest>,
    ) -> Result<Response<crate::proto::AckCdcEventsResponse>, Status> {
        self.nack_cdc_events_inner(request).await
    }

    async fn claim_cdc_events(
        &self,
        request: Request<crate::proto::ClaimCdcEventsRequest>,
    ) -> Result<Response<crate::proto::ClaimCdcEventsResponse>, Status> {
        self.claim_cdc_events_inner(request).await
    }

    async fn settle_cdc_events(
        &self,
        request: Request<crate::proto::SettleCdcEventsRequest>,
    ) -> Result<Response<crate::proto::SettleCdcEventsResponse>, Status> {
        self.settle_cdc_events_inner(request).await
    }

    async fn get_capabilities(
        &self,
        request: Request<CapabilitiesRequest>,
    ) -> Result<Response<CapabilitiesResponse>, Status> {
        self.get_capabilities_inner(request).await
    }

    async fn get_catalog_manifest(
        &self,
        request: Request<CatalogManifestRequest>,
    ) -> Result<Response<CatalogManifestResponse>, Status> {
        self.get_catalog_manifest_inner(request).await
    }

    async fn lookup_message_schema(
        &self,
        request: Request<MessageSchemaLookupRequest>,
    ) -> Result<Response<MessageSchemaLookupResponse>, Status> {
        self.lookup_message_schema_inner(request).await
    }

    async fn list_message_schemas(
        &self,
        request: Request<MessageSchemaListRequest>,
    ) -> Result<Response<MessageSchemaListResponse>, Status> {
        self.list_message_schemas_inner(request).await
    }

    async fn get_health_report(
        &self,
        request: Request<HealthReportRequest>,
    ) -> Result<Response<HealthReportResponse>, Status> {
        self.get_health_report_inner(request).await
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.delete_inner(request).await
    }

    async fn update(
        &self,
        request: Request<UpdateRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.update_inner(request).await
    }

    async fn bulk_cas(
        &self,
        request: Request<BulkCasRequest>,
    ) -> Result<Response<BulkCasResponse>, Status> {
        self.bulk_cas_inner(request).await
    }

    async fn bulk_upsert(
        &self,
        request: Request<BulkUpsertRequest>,
    ) -> Result<Response<BulkUpsertResponse>, Status> {
        self.bulk_upsert_inner(request).await
    }

    async fn generic_dispatch(
        &self,
        request: Request<GenericDispatchRequest>,
    ) -> Result<Response<GenericDispatchResponse>, Status> {
        self.generic_dispatch_inner(request).await
    }

    async fn ensure_resource(
        &self,
        request: Request<ResourceAdminRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.ensure_resource_inner(request).await
    }

    async fn drop_resource(
        &self,
        request: Request<ResourceAdminRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.drop_resource_inner(request).await
    }

    async fn list_resources(
        &self,
        request: Request<ResourceAdminRequest>,
    ) -> Result<Response<ResourceListResponse>, Status> {
        self.list_resources_inner(request).await
    }

    async fn stage_catalog(
        &self,
        request: Request<StageCatalogRequest>,
    ) -> Result<Response<CatalogVersionResponse>, Status> {
        self.stage_catalog_inner(request).await
    }

    async fn activate_catalog(
        &self,
        request: Request<CatalogVersionRequest>,
    ) -> Result<Response<CatalogVersionResponse>, Status> {
        self.activate_catalog_inner(request).await
    }

    async fn rollback_catalog(
        &self,
        request: Request<CatalogVersionRequest>,
    ) -> Result<Response<CatalogVersionResponse>, Status> {
        self.rollback_catalog_inner(request).await
    }

    async fn validate_catalog(
        &self,
        request: Request<StageCatalogRequest>,
    ) -> Result<Response<CatalogValidationResponse>, Status> {
        self.validate_catalog_inner(request).await
    }

    async fn get_catalog_versions(
        &self,
        request: Request<CatalogManifestRequest>,
    ) -> Result<Response<CatalogVersionListResponse>, Status> {
        self.get_catalog_versions_inner(request).await
    }

    async fn get_catalog_version(
        &self,
        request: Request<CatalogVersionRequest>,
    ) -> Result<Response<CatalogVersionResponse>, Status> {
        self.get_catalog_version_inner(request).await
    }

    async fn plan_migration(
        &self,
        request: Request<MigrationPlanRequest>,
    ) -> Result<Response<MigrationPlanResponse>, Status> {
        self.plan_migration_inner(request).await
    }

    async fn apply_migration(
        &self,
        request: Request<MigrationApplyRequest>,
    ) -> Result<Response<MigrationStatusResponse>, Status> {
        self.apply_migration_inner(request).await
    }

    async fn get_migration_status(
        &self,
        request: Request<MigrationRunRequest>,
    ) -> Result<Response<MigrationStatusResponse>, Status> {
        self.get_migration_status_inner(request).await
    }

    async fn list_migration_runs(
        &self,
        request: Request<MigrationRunListRequest>,
    ) -> Result<Response<MigrationRunListResponse>, Status> {
        self.list_migration_runs_inner(request).await
    }

    async fn approve_migration_plan(
        &self,
        request: Request<MigrationRunRequest>,
    ) -> Result<Response<MigrationStatusResponse>, Status> {
        self.approve_migration_plan_inner(request).await
    }

    async fn list_dlq_events(
        &self,
        request: Request<DlqListRequest>,
    ) -> Result<Response<DlqListResponse>, Status> {
        self.list_dlq_events_inner(request).await
    }

    async fn get_dlq_event(
        &self,
        request: Request<DlqEventRequest>,
    ) -> Result<Response<DlqEventResponse>, Status> {
        self.get_dlq_event_inner(request).await
    }

    async fn replay_dlq_event(
        &self,
        request: Request<DlqActionRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.replay_dlq_event_inner(request).await
    }

    async fn dismiss_dlq_event(
        &self,
        request: Request<DlqActionRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.dismiss_dlq_event_inner(request).await
    }

    async fn quarantine_dlq_event(
        &self,
        request: Request<DlqActionRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.quarantine_dlq_event_inner(request).await
    }

    async fn get_cdc_status(
        &self,
        request: Request<CdcControlRequest>,
    ) -> Result<Response<CdcStatusResponse>, Status> {
        self.get_cdc_status_inner(request).await
    }

    async fn pause_cdc(
        &self,
        request: Request<CdcControlRequest>,
    ) -> Result<Response<CdcStatusResponse>, Status> {
        self.pause_cdc_inner(request).await
    }

    async fn resume_cdc(
        &self,
        request: Request<CdcControlRequest>,
    ) -> Result<Response<CdcStatusResponse>, Status> {
        self.resume_cdc_inner(request).await
    }

    async fn step_down_cdc_leader(
        &self,
        request: Request<CdcControlRequest>,
    ) -> Result<Response<CdcStatusResponse>, Status> {
        self.step_down_cdc_leader_inner(request).await
    }

    async fn preview_cdc_redaction(
        &self,
        request: Request<CdcRedactionPreviewRequest>,
    ) -> Result<Response<CdcRedactionPreviewResponse>, Status> {
        self.preview_cdc_redaction_inner(request).await
    }

    async fn scan_projection_drift(
        &self,
        request: Request<ProjectionDriftScanRequest>,
    ) -> Result<Response<ProjectionDriftScanResponse>, Status> {
        self.scan_projection_drift_inner(request).await
    }

    async fn purge_subject(
        &self,
        request: Request<crate::proto::PurgeSubjectRequest>,
    ) -> Result<Response<crate::proto::PurgeSubjectResponse>, Status> {
        self.purge_subject_inner(request).await
    }

    async fn list_sagas(
        &self,
        request: Request<SagaListRequest>,
    ) -> Result<Response<SagaListResponse>, Status> {
        self.list_sagas_inner(request).await
    }

    async fn get_saga(
        &self,
        request: Request<SagaRequest>,
    ) -> Result<Response<SagaResponse>, Status> {
        self.get_saga_inner(request).await
    }

    async fn retry_saga_compensation(
        &self,
        request: Request<SagaRequest>,
    ) -> Result<Response<SagaResponse>, Status> {
        self.retry_saga_compensation_inner(request).await
    }

    async fn mark_saga_reviewed(
        &self,
        request: Request<SagaRequest>,
    ) -> Result<Response<SagaResponse>, Status> {
        self.mark_saga_reviewed_inner(request).await
    }

    async fn ensure_baseline(
        &self,
        request: Request<EnsureBaselineRequest>,
    ) -> Result<Response<EnsureBaselineResponse>, Status> {
        self.ensure_baseline_inner(request).await
    }

    async fn list_policies(
        &self,
        request: Request<PolicyListRequest>,
    ) -> Result<Response<PolicyListResponse>, Status> {
        self.list_policies_inner(request).await
    }

    async fn delete_policy(
        &self,
        request: Request<PolicyRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.delete_policy_inner(request).await
    }

    async fn reload_policies(
        &self,
        request: Request<CapabilitiesRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.reload_policies_inner(request).await
    }

    async fn lint_policies(
        &self,
        request: Request<CapabilitiesRequest>,
    ) -> Result<Response<PolicyLintResponse>, Status> {
        self.lint_policies_inner(request).await
    }

    async fn ensure_project(
        &self,
        request: Request<EnsureProjectRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.ensure_project_inner(request).await
    }

    async fn list_projects(
        &self,
        request: Request<ProjectListRequest>,
    ) -> Result<Response<ProjectListResponse>, Status> {
        self.list_projects_inner(request).await
    }

    async fn get_admin_summary(
        &self,
        request: Request<AdminSummaryRequest>,
    ) -> Result<Response<AdminSummaryResponse>, Status> {
        self.get_admin_summary_inner(request).await
    }

    async fn list_admin_audit_logs(
        &self,
        request: Request<AdminAuditLogRequest>,
    ) -> Result<Response<AdminAuditLogResponse>, Status> {
        self.list_admin_audit_logs_inner(request).await
    }

    async fn verify_admin_audit_log(
        &self,
        request: Request<AdminAuditVerifyRequest>,
    ) -> Result<Response<AdminAuditVerifyResponse>, Status> {
        self.verify_admin_audit_log_inner(request).await
    }

    // ── Cache / Document / Graph / Time-series / Analytical ────────────────────
    // Typed store RPCs added by the 2026-06 proto reorg. Each resolves the
    // backend from its `StoreResource` and runs the real backend executor
    // (`query`/`mutate`/`search`) — implementations in `handlers_stores.rs`.
    async fn cache_get(
        &self,
        request: Request<crate::proto::CacheGetRequest>,
    ) -> Result<Response<crate::proto::CacheGetResponse>, Status> {
        self.cache_get_inner(request).await
    }

    async fn cache_set(
        &self,
        request: Request<crate::proto::CacheSetRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.cache_set_inner(request).await
    }

    async fn cache_delete(
        &self,
        request: Request<crate::proto::CacheDeleteRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.cache_delete_inner(request).await
    }

    async fn cache_scan(
        &self,
        request: Request<crate::proto::CacheScanRequest>,
    ) -> Result<Response<crate::proto::CacheScanResponse>, Status> {
        self.cache_scan_inner(request).await
    }

    async fn document_get(
        &self,
        request: Request<crate::proto::DocumentGetRequest>,
    ) -> Result<Response<crate::proto::DocumentSet>, Status> {
        self.document_get_inner(request).await
    }

    async fn document_find(
        &self,
        request: Request<crate::proto::DocumentFindRequest>,
    ) -> Result<Response<crate::proto::DocumentSet>, Status> {
        self.document_find_inner(request).await
    }

    async fn document_upsert(
        &self,
        request: Request<crate::proto::DocumentUpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.document_upsert_inner(request).await
    }

    async fn document_delete(
        &self,
        request: Request<crate::proto::DocumentDeleteRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.document_delete_inner(request).await
    }

    async fn graph_query(
        &self,
        request: Request<crate::proto::GraphQueryRequest>,
    ) -> Result<Response<crate::proto::GraphResultSet>, Status> {
        self.graph_query_inner(request).await
    }

    async fn graph_mutate(
        &self,
        request: Request<crate::proto::GraphMutationRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.graph_mutate_inner(request).await
    }

    async fn time_series_write(
        &self,
        request: Request<crate::proto::TimeSeriesWriteRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.time_series_write_inner(request).await
    }

    async fn time_series_query(
        &self,
        request: Request<crate::proto::TimeSeriesQueryRequest>,
    ) -> Result<Response<crate::proto::TimeSeriesQueryResponse>, Status> {
        self.time_series_query_inner(request).await
    }

    async fn analytical_query(
        &self,
        request: Request<crate::proto::AnalyticalQueryRequest>,
    ) -> Result<Response<crate::proto::AnalyticalQueryResponse>, Status> {
        self.analytical_query_inner(request).await
    }
}

/// Resolve the DataBroker rate-limit bucket key and the effective per-window
/// budget for one request.
///
/// - Per-key OFF (default): one bucket per `(tenant, operation)`; the budget is
///   `base_max_per_window` unchanged — byte-identical to the historical
///   per-tenant limiter.
/// - Per-key ON with a credential present: one bucket per
///   `(tenant, principal, operation)`, and the key's `per_key_per_minute`
///   RAISES the window budget above the tenant default (`per_minute × window /
///   60`). It is **raise-only**: a low/default column value (the column is
///   `NOT NULL DEFAULT 60`) never lowers a key below the tenant default, so
///   enabling the feature can only relax pressure, never strangle default keys.
#[cfg(feature = "redis")]
fn resolve_rate_limit_bucket(
    per_key_enabled: bool,
    tenant_id: &str,
    principal_id: &str,
    operation: &str,
    window_index: u64,
    base_max_per_window: u32,
    window_secs: u64,
    per_key_per_minute: i64,
) -> (String, u32) {
    if per_key_enabled && !principal_id.is_empty() {
        let mut max_per_window = base_max_per_window;
        if per_key_per_minute > 0 {
            let per_window = per_key_per_minute
                .saturating_mul(window_secs as i64)
                .checked_div(60)
                .unwrap_or(0)
                .clamp(0, i64::from(u32::MAX)) as u32;
            max_per_window = max_per_window.max(per_window);
        }
        (
            format!("udb:ratelimit:{tenant_id}:{principal_id}:{operation}:{window_index}"),
            max_per_window,
        )
    } else {
        (
            format!("udb:ratelimit:{tenant_id}:{operation}:{window_index}"),
            base_max_per_window,
        )
    }
}

/// C5: when NO rate-limit backend (Redis) is configured, decide from the failure
/// mode whether to allow (only explicit `open`) or apply the local per-process
/// limiter (every other mode, including the default `closed`). Pure so it is
/// unit-testable; the actual limiting is done by `apply_local_rate_limit`.
fn rate_limit_absent_backend_allows_open(failure_mode: &str) -> bool {
    failure_mode.trim().eq_ignore_ascii_case("open")
}

#[cfg(all(test, feature = "redis"))]
mod rate_limit_bucket_tests {
    use super::{rate_limit_absent_backend_allows_open, resolve_rate_limit_bucket};

    #[test]
    fn absent_backend_only_allows_on_explicit_open() {
        // C5: the default (closed) and `local` must NOT fail open — they route to
        // the local per-process limiter. Only an explicit `open` allows.
        assert!(rate_limit_absent_backend_allows_open("open"));
        assert!(rate_limit_absent_backend_allows_open("OPEN"));
        assert!(!rate_limit_absent_backend_allows_open("closed"));
        assert!(!rate_limit_absent_backend_allows_open("local"));
        assert!(!rate_limit_absent_backend_allows_open(""));
    }

    #[test]
    fn per_key_off_is_the_unchanged_per_tenant_bucket_and_budget() {
        // Flag off → tenant-scoped bucket, base budget, even with a principal and
        // a per-key value present. This is the zero-regression guarantee.
        let (key, max) =
            resolve_rate_limit_bucket(false, "t1", "udbk_abc", "Select", 42, 1000, 60, 1_000_000);
        assert_eq!(key, "udb:ratelimit:t1:Select:42");
        assert_eq!(max, 1000);
    }

    #[test]
    fn per_key_on_isolates_the_principal_and_raises_the_budget() {
        let (key, max) =
            resolve_rate_limit_bucket(true, "t1", "udbk_abc", "Select", 42, 1000, 60, 5000);
        assert_eq!(key, "udb:ratelimit:t1:udbk_abc:Select:42");
        // 5000/min over a 60s window = 5000; raised above the 1000 default.
        assert_eq!(max, 5000);
    }

    #[test]
    fn per_key_is_raise_only_never_below_the_tenant_default() {
        // A default/low column value (60/min) must NOT strangle the key below the
        // tenant default of 1000 — the column is NOT NULL DEFAULT 60.
        let (_key, max) =
            resolve_rate_limit_bucket(true, "t1", "udbk_abc", "Select", 1, 1000, 60, 60);
        assert_eq!(max, 1000);
    }

    #[test]
    fn per_key_budget_scales_to_a_non_default_window() {
        // 1200/min over a 30s window = 600; still below the 1000 default → floor.
        let (_k, max) = resolve_rate_limit_bucket(true, "t", "p", "Select", 0, 1000, 30, 1200);
        assert_eq!(max, 1000);
        // 6000/min over a 30s window = 3000 → raised.
        let (_k2, max2) = resolve_rate_limit_bucket(true, "t", "p", "Select", 0, 1000, 30, 6000);
        assert_eq!(max2, 3000);
    }

    #[test]
    fn per_key_on_without_a_principal_falls_back_to_tenant_bucket() {
        // No credential id (e.g. a non-API-key principal) → tenant bucket, base
        // budget, so per-key mode never breaks unauthenticated-shaped contexts.
        let (key, max) = resolve_rate_limit_bucket(true, "t1", "", "Select", 7, 1000, 60, 999_999);
        assert_eq!(key, "udb:ratelimit:t1:Select:7");
        assert_eq!(max, 1000);
    }

    #[test]
    fn per_key_zero_value_uses_the_tenant_default_in_a_principal_bucket() {
        let (key, max) = resolve_rate_limit_bucket(true, "t1", "udbk_x", "Upsert", 3, 1000, 60, 0);
        assert_eq!(key, "udb:ratelimit:t1:udbk_x:Upsert:3");
        assert_eq!(max, 1000);
    }
}

#[cfg(test)]
pub(crate) mod live_tests;
// Build-time ratchet against a SILENT breakage class: a native handler that lets
// `native_service_context` fall back to the x-udb-project-id header, which the entity
// layer then applies as a query predicate. Runs on every `cargo test`; no DB needed.
#[cfg(test)]
mod native_context_posture_tests;
#[cfg(test)]
mod tests;

/// The rate limiter dependencies, detached from `&DataBrokerService`.
///
/// Batch RPCs authorize each streamed item from inside a `'static` stream
/// closure that cannot borrow `&self`. That is why per-item authorization went
/// through the Casbin-only `authorize_message_item` and the per-minute quota was
/// checked ONCE, at stream establishment; the stream then ran until the client
/// closed it with no aggregate cap, so one authorized open let a tenant push
/// unlimited operations past a quota it was nominally subject to.
///
/// Every dependency the limiter touches is already behind an `Arc`, so this is
/// cheap to clone and can be captured beside `abac_snapshot`. The limiter logic
/// is unchanged - only its receiver moved.
#[cfg(feature = "redis")]
#[derive(Clone)]
pub(crate) struct RateLimitHandle {
    metrics: Arc<dyn MetricsRecorder>,
    local_counters: Arc<tokio::sync::Mutex<std::collections::HashMap<String, (u64, u64)>>>,
    runtime: Arc<DataBrokerRuntime>,
    redis_conn: Arc<tokio::sync::Mutex<Option<RateLimitRedisConnection>>>,
    degraded: Arc<std::sync::atomic::AtomicBool>,
}

/// Stand-in so batch call sites compile without redis, where the limiter is
/// already a warn-once no-op.
#[cfg(not(feature = "redis"))]
#[derive(Clone)]
pub(crate) struct RateLimitHandle;

#[cfg(not(feature = "redis"))]
impl RateLimitHandle {
    pub(crate) async fn check(
        &self,
        _tenant_id: &str,
        _operation: &str,
        _principal_id: &str,
        _per_key_per_minute: i64,
        _subject: &str,
    ) -> Result<(), Status> {
        Ok(())
    }

    pub(crate) async fn check_weighted(
        &self,
        _tenant_id: &str,
        _operation: &str,
        _principal_id: &str,
        _per_key_per_minute: i64,
        _subject: &str,
        _cost: u64,
    ) -> Result<(), Status> {
        Ok(())
    }
}

#[cfg(feature = "redis")]
impl RateLimitHandle {
    /// Charge one unit to the `(tenant, operation)` bucket.
    pub(crate) async fn check(
        &self,
        tenant_id: &str,
        operation: &str,
        principal_id: &str,
        per_key_per_minute: i64,
        subject: &str,
    ) -> Result<(), Status> {
        self.check_weighted(
            tenant_id,
            operation,
            principal_id,
            per_key_per_minute,
            subject,
            1,
        )
        .await
    }

    /// Charge `cost` units to the bucket at once. A call whose charge takes
    /// the bucket past its ceiling is refused like a unit call; the units stay
    /// counted for the window, exactly as a refused unit call's one unit does.
    /// `cost` 0 charges nothing and always passes.
    pub(crate) async fn check_weighted(
        &self,
        tenant_id: &str,
        operation: &str,
        principal_id: &str,
        per_key_per_minute: i64,
        subject: &str,
        cost: u64,
    ) -> Result<(), Status> {
        if cost == 0 {
            return Ok(());
        }
        let redis = self.runtime.redis_clone();
        let window_secs = self.runtime.config().service.rate_limit_window_secs.max(1);
        let per_key_enabled = self.runtime.config().service.rate_limit_per_key_enabled;
        let operation_max = self
            .runtime
            .config()
            .service
            .rate_limit_max_for_operation(operation);
        let base_max_rps =
            operation_max.unwrap_or(self.runtime.config().service.rate_limit_max_per_window);

        let unix_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let window_index = unix_epoch / window_secs;

        let (key, mut max_rps) = resolve_rate_limit_bucket(
            per_key_enabled,
            tenant_id,
            principal_id,
            operation,
            window_index,
            base_max_rps,
            window_secs,
            per_key_per_minute,
        );
        if let Some(limit) = operation_max {
            max_rps = limit;
        }

        // C5: no Redis configured — do NOT silently fail OPEN. Explicit
        // `UDB_RATE_LIMIT_FAILURE_MODE=open` allows; every other mode (including the
        // default `closed`) applies the local per-process limiter so requests are
        // still bounded rather than unconditionally allowed.
        let Some(redis) = redis else {
            let mode = self
                .runtime
                .config()
                .service
                .rate_limit_failure_mode
                .clone();
            if rate_limit_absent_backend_allows_open(&mode) {
                return Ok(());
            }
            return self
                .apply_local_rate_limit(
                    &key,
                    operation,
                    window_secs,
                    max_rps,
                    unix_epoch,
                    "no_backend",
                    subject,
                    cost,
                )
                .await;
        };

        let mut conn = {
            let mut guard = self.redis_conn.lock().await;
            if guard.is_none() {
                match redis::aio::ConnectionManager::new(redis.clone()).await {
                    Ok(conn) => *guard = Some(RateLimitRedisConnection(conn)),
                    Err(err) => {
                        drop(guard);
                        let status = crate::runtime::executor_utils::retryable_status(
                            "redis",
                            "rate_limit_connection",
                            crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                            format!("rate limit redis error: {err}"),
                        );
                        return self
                            .rate_limit_failure_fallback(
                                &key,
                                operation,
                                window_secs,
                                max_rps,
                                unix_epoch,
                                status,
                                subject,
                                cost,
                            )
                            .await;
                    }
                }
            }
            guard
                .as_ref()
                .expect("rate limit redis connection just initialized")
                .0
                .clone()
        };

        // INCR + EXPIRE-on-first-hit must be atomic and fail-CLOSED:
        //  - A bare INCR followed by a separate EXPIRE can orphan a key without
        //    a TTL (crash/EXPIRE-error between the two), which then counts
        //    forever and permanently blocks the tenant.
        //  - `unwrap_or(0)` on errors fails OPEN (a Redis blip disables the
        //    limiter entirely). A rate limiter that silently stops limiting is
        //    worse than one that rejects on infra failure.
        // A single Lua eval does both atomically and propagates errors.
        // INCRBY carries a weighted charge (a BulkUpsert batch); the key is new
        // exactly when the post-increment count equals the charge.
        const RATE_LIMIT_LUA: &str = "local c = redis.call('INCRBY', KEYS[1], ARGV[2]) \
             if c == tonumber(ARGV[2]) then redis.call('EXPIRE', KEYS[1], ARGV[1]) end \
             return c";
        let script = redis::Script::new(RATE_LIMIT_LUA);
        let first_attempt: Result<u64, redis::RedisError> = script
            .key(&key)
            .arg(window_secs)
            .arg(cost)
            .invoke_async(&mut conn)
            .await;
        let count: u64 = match first_attempt {
            Ok(count) => {
                self.degraded
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                count
            }
            Err(err) => {
                // The Lua body mutates state before the response arrives, so an I/O
                // error is an uncertain outcome and MUST NOT be replayed in-call.
                // ConnectionManager returns this failure while reconnecting in the
                // background; the next request uses the replacement connection.
                let status = crate::runtime::executor_utils::retryable_status(
                    "redis",
                    "rate_limit_eval",
                    crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                    format!("rate limit redis error: {err}"),
                );
                return self
                    .rate_limit_failure_fallback(
                        &key,
                        operation,
                        window_secs,
                        max_rps,
                        unix_epoch,
                        status,
                        subject,
                        cost,
                    )
                    .await;
            }
        };

        if count > u64::from(max_rps) {
            self.metrics.record_rate_limit_denied(operation);
            // The first refusal of a window logs, so a sustained overload writes one
            // line per bucket per window rather than one per request.
            if count.saturating_sub(cost) <= u64::from(max_rps) {
                tracing::warn!(
                    tenant_id,
                    operation,
                    limit = max_rps,
                    window_secs,
                    "data-plane rate limit reached; refusing requests until the window ends \
                     (raise UDB_RATE_LIMIT_MAX_PER_WINDOW to increase the budget)"
                );
            }
            let retry_after_ms =
                (window_secs.saturating_sub(unix_epoch % window_secs).max(1) as i64) * 1_000;
            let limit = max_rps.to_string();
            let window = format!("{window_secs}s");
            return Err(crate::runtime::error_reasons::annotate_with(
                crate::runtime::executor_utils::quota_status(
                    "data_broker",
                    "distributed rate limit",
                    retry_after_ms,
                    // Name the governing knob and the bucket identity so operators can
                    // attribute the pressure and raise the ceiling without grepping
                    // the binary. The budget is per (tenant, operation) — every
                    // principal in the tenant shares it — so callers know the fix is a
                    // higher tenant budget, not a per-principal one.
                    format!(
                        "rate limit exceeded for tenant '{}' on {}: {}/{} requests per {}s window \
                     (raise UDB_RATE_LIMIT_MAX_PER_WINDOW to increase the per-tenant budget)",
                        tenant_id, operation, count, max_rps, window_secs
                    ),
                ),
                crate::runtime::error_reasons::RATE_LIMITED,
                None,
                None,
                &[
                    ("bucket", key.as_str()),
                    ("principal", subject),
                    ("limit", limit.as_str()),
                    ("window", window.as_str()),
                ],
            ));
        }
        Ok(())
    }
    /// Per-process fixed-window limiter used when the distributed (Redis) limiter
    /// is unavailable — either after a connection/command failure (`local` failure
    /// mode) or when no Redis is configured at all (C5). Sets the degraded flag so the
    /// health report surfaces the degraded state. `N×limit` across N replicas —
    /// degraded but NOT absent (never a silent fail-open).
    #[cfg(feature = "redis")]
    #[allow(clippy::too_many_arguments)]
    async fn apply_local_rate_limit(
        &self,
        key: &str,
        operation: &str,
        window_secs: u64,
        max_rps: u32,
        unix_epoch: u64,
        degraded_label: &'static str,
        subject: &str,
        cost: u64,
    ) -> Result<(), Status> {
        self.degraded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.metrics.record_rate_limit_degraded(degraded_label);
        let window = unix_epoch / window_secs;
        let count = {
            let mut windows = self.local_counters.lock().await;
            // Prune expired windows so an outage never grows the map beyond the
            // currently-active keys.
            windows.retain(|_, (w, _)| *w == window);
            let entry = windows.entry(key.to_string()).or_insert((window, 0));
            entry.1 += cost;
            entry.1
        };
        if count > u64::from(max_rps) {
            self.metrics.record_rate_limit_denied(operation);
            if count.saturating_sub(cost) <= u64::from(max_rps) {
                tracing::warn!(
                    bucket = key,
                    operation,
                    limit = max_rps,
                    window_secs,
                    "data-plane rate limit reached on the per-process limiter; refusing \
                     requests until the window ends (raise UDB_RATE_LIMIT_MAX_PER_WINDOW to \
                     increase the budget)"
                );
            }
            let retry_after_ms =
                (window_secs.saturating_sub(unix_epoch % window_secs).max(1) as i64) * 1_000;
            let limit = max_rps.to_string();
            let window = format!("{window_secs}s");
            return Err(crate::runtime::error_reasons::annotate_with(
                crate::runtime::executor_utils::quota_status(
                    "data_broker",
                    "local rate limit (degraded)",
                    retry_after_ms,
                    format!(
                        "rate limit exceeded: {}/{} requests per {}s window \
                     (per-process fallback; raise UDB_RATE_LIMIT_MAX_PER_WINDOW \
                     to increase the budget)",
                        count, max_rps, window_secs
                    ),
                ),
                crate::runtime::error_reasons::RATE_LIMITED,
                None,
                None,
                &[
                    ("bucket", key),
                    ("principal", subject),
                    ("limit", limit.as_str()),
                    ("window", window.as_str()),
                ],
            ));
        }
        Ok(())
    }

    /// W4: the limiter's DECLARED behavior when Redis is unreachable
    /// (`service.rate_limit_failure_mode`):
    /// `closed` returns the typed retryable status; `local` enforces a
    /// per-process fixed window (N×limit across N replicas — degraded but not
    /// absent); `open` allows. `local`/`open` set the degraded flag, which the
    /// health report surfaces as a warning until Redis recovers.
    #[cfg(feature = "redis")]
    #[allow(clippy::too_many_arguments)]
    async fn rate_limit_failure_fallback(
        &self,
        key: &str,
        operation: &str,
        window_secs: u64,
        max_rps: u32,
        unix_epoch: u64,
        closed_status: Status,
        subject: &str,
        cost: u64,
    ) -> Result<(), Status> {
        let mode = self
            .runtime
            .config()
            .service
            .rate_limit_failure_mode
            .clone();
        match mode.as_str() {
            "local" => {
                self.apply_local_rate_limit(
                    key,
                    operation,
                    window_secs,
                    max_rps,
                    unix_epoch,
                    "local",
                    subject,
                    cost,
                )
                .await
            }
            "open" => {
                self.degraded
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                self.metrics.record_rate_limit_degraded("open");
                Ok(())
            }
            // "closed" and anything unrecognized keep the fail-closed stance.
            _ => Err(closed_status),
        }
    }
}
