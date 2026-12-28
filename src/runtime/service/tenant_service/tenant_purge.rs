//! Bug #2 — PRIVILEGED cross-tenant purge (`TenantService.AdminPurgeTenant`).
//!
//! The self-purge [`super::handlers::purge_tenant`] deliberately forces the body
//! tenant to equal the verified claim (`privileged_cross_tenant:false`), so a
//! delegated operator could never purge a DIFFERENT tenant, and tenant-less /
//! control-plane tables were only ever reported as `excluded`. This SEPARATE RPC
//! closes that gap WITHOUT weakening the self-purge:
//!
//!   * it is gated by a DISTINCT, default-deny scope (`udb:tenant:admin-purge`)
//!     enforced first at the transport gate (descriptor `endpoint_security.scopes`)
//!     and re-checked here (D2 defense-in-depth via [`authorize_action`]);
//!   * it routes the movement with `privileged_cross_tenant:true` through the
//!     shared [`validate_tenant_movement_scope`] fail-closed validator;
//!   * it binds the VERIFIED delegated actor (a forged body actor is rejected for
//!     any caller that is not a genuine cross-tenant admin);
//!   * it treats control-plane / tenant-less tables EXPLICITLY per mode — HARD
//!     hard-deletes tenant-columned tables and RETAINS+REPORTS the tenant-less
//!     ones (never blind-deletes shared control-plane rows); SOFT deactivates the
//!     tenant control record and RETAINS+REPORTS every tenant-owned table;
//!   * it is idempotent + auditable via a durable ledger row bound to a request
//!     hash (a replay with the same key returns the original outcome; the same key
//!     with different inputs is a conflict), and it writes an immutable
//!     audit/outcome record (the ledger row + the compliance outbox event).

use std::collections::BTreeSet;

use sqlx::Row;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::generation::CatalogManifest;
use crate::proto::udb::core::tenant::services::v1 as tenant_pb;
use crate::runtime::channels::OperationChannel;
use crate::runtime::core::ResolvedBackendSelector;
use crate::runtime::executor_utils::{
    failed_precondition_fields, policy_status_with_code, qi_runtime, retryable_aborted_status,
};
use crate::runtime::service::method_security::{
    authorize_action, claim_context_present, current_claim_context,
};
use crate::runtime::tenant_movement::{
    TenantMovementOperation, TenantMovementRequest, tenant_movement_policy_status,
    validate_tenant_movement_scope,
};

use super::super::embedding_service::{
    TenantVectorTarget, purge_tenant_vectors, tenant_embedding_vector_targets,
};
use super::super::native_helpers::{admit_on as native_admit_on, parse_uuid};
use super::super::search_service::tenant_search_vector_targets;
use super::TenantServiceImpl;
use super::config::{
    ACTION_TENANT_ADMIN_PURGE, ADMIN_PURGE_LEDGER_SCHEMA, ADMIN_PURGE_LEDGER_TABLE,
    SCOPE_TENANT_ADMIN_PURGE, TENANT_STATUS_INACTIVE_DB,
};
use super::errors::{
    tenant_field_violation, tenant_internal_status, tenant_not_found_status, tenant_required_field,
};
use super::gate;
use super::model::tenant_model;

/// Suggested client backoff for the retryable "purge already in progress" /
/// optimistic-version-conflict refusals (a named const, not a bare literal).
const ADMIN_PURGE_RETRY_BACKOFF_MS: i64 = 250;

/// PRIVILEGED cross-tenant purge. See the module doc for the full contract.
pub(crate) async fn admin_purge_tenant(
    svc: &TenantServiceImpl,
    request: Request<tenant_pb::AdminPurgeTenantRequest>,
) -> Result<Response<tenant_pb::AdminPurgeTenantResponse>, Status> {
    let req = request.into_inner();

    // ── 1. Field validation (fail closed, before any authz / pool / DB access) ──
    let target_raw = req.target_tenant_id.trim().to_string();
    if target_raw.is_empty() {
        return Err(tenant_required_field(
            "target_tenant_id",
            "must be a non-empty tenant id",
            "target_tenant_id is required",
        ));
    }
    let target_uuid = parse_uuid("target_tenant_id", &target_raw)?;
    let target = target_uuid.to_string();

    let mode = tenant_pb::AdminPurgeMode::try_from(req.mode)
        .unwrap_or(tenant_pb::AdminPurgeMode::Unspecified);
    if mode == tenant_pb::AdminPurgeMode::Unspecified {
        return Err(tenant_field_violation(
            "mode",
            "must be ADMIN_PURGE_MODE_HARD or ADMIN_PURGE_MODE_SOFT",
            "mode is required (HARD or SOFT)",
        ));
    }
    let mode_str = admin_purge_mode_str(mode);

    if req.reason.trim().is_empty() {
        return Err(tenant_required_field(
            "reason",
            "must be a non-empty justification (recorded in the audit record)",
            "reason is required",
        ));
    }
    let reason = req.reason.trim().to_string();

    // DESTRUCTIVE cross-tenant confirmation: the token MUST equal target_tenant_id.
    // An empty or non-matching token fails closed so a fat-fingered purge of the
    // wrong tenant cannot proceed (compared as UUIDs so case/format cannot bypass).
    let confirmation = req.confirmation_token.trim();
    if confirmation.is_empty() {
        return Err(tenant_required_field(
            "confirmation_token",
            "must equal target_tenant_id to confirm this irreversible cross-tenant purge",
            "confirmation_token is required",
        ));
    }
    match Uuid::parse_str(confirmation) {
        Ok(confirm_uuid) if confirm_uuid == target_uuid => {}
        _ => {
            return Err(tenant_field_violation(
                "confirmation_token",
                "must equal target_tenant_id",
                "confirmation_token must equal target_tenant_id",
            ));
        }
    }

    let idempotency_key = req.idempotency_key.trim().to_string();
    if idempotency_key.is_empty() {
        return Err(tenant_required_field(
            "idempotency_key",
            "must be a non-empty caller-supplied idempotency key",
            "idempotency_key is required",
        ));
    }

    // ── 2. Default-deny per-action authz (DISTINCT scope, D2 defense-in-depth) ──
    // The transport gate already required `udb:tenant:admin-purge` (or a broad
    // control-plane admin scope); this records the concrete per-action decision and
    // rejects a caller that reached the handler without it. Returns the decision id
    // threaded into the immutable audit record below.
    let claim_ctx = current_claim_context();
    let decision_id = authorize_action(
        &claim_ctx,
        ACTION_TENANT_ADMIN_PURGE,
        &[SCOPE_TENANT_ADMIN_PURGE],
    )?;

    // ── 3. Bind the VERIFIED delegated actor (attribution cannot be forged) ─────
    // Authoritative actor = the validated bearer subject. A body `delegated_actor`
    // that disagrees with the caller is accepted ONLY from a genuine cross-tenant
    // admin; otherwise rejected. Empty inherits the caller. Skipped on the
    // in-process/loopback path (no claim context installed), matching create_user.
    let verified_actor = claim_ctx.subject.trim().to_string();
    let body_actor = req.delegated_actor.trim().to_string();
    let delegated_actor = if !claim_context_present() {
        if body_actor.is_empty() {
            verified_actor.clone()
        } else {
            body_actor
        }
    } else if body_actor.is_empty() {
        verified_actor.clone()
    } else if body_actor != verified_actor && !claim_ctx.is_cross_tenant_admin() {
        return Err(policy_status_with_code(
            tonic::Code::PermissionDenied,
            "admin_purge_tenant",
            "delegated_actor_mismatch",
            "delegated_actor must match the authenticated principal unless the caller is a cross-tenant admin",
        ));
    } else {
        body_actor
    };

    // ── 4. Privileged cross-tenant movement scope (the Bug #2 pivot) ────────────
    // Unlike the self-purge, `privileged_cross_tenant:true` — the shared validator
    // then permits acting on a tenant other than the caller's own claim tenant.
    let movement = TenantMovementRequest {
        operation: TenantMovementOperation::TenantPurge,
        tenant_id: &target,
        target_tenant_id: None,
        tenant_filter_present: true,
        privileged_cross_tenant: true,
    };
    validate_tenant_movement_scope(&movement)
        .map_err(|err| tenant_movement_policy_status(movement.operation, err))?;

    // ── 5. Per-tenant fair admission, charged to the TARGET tenant ──────────────
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "tenant",
        OperationChannel::Admin,
        &target,
        None,
    )
    .await?;

    let pool = svc.require_pool()?;
    let manifest = svc.require_manifest()?;
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    // ── 6. Idempotency + immutable audit ledger ─────────────────────────────────
    ensure_admin_purge_ledger(pool).await?;
    let relation = admin_purge_ledger_relation();
    let request_hash = admin_purge_request_hash(
        &target,
        mode_str,
        &reason,
        req.expected_version,
        &delegated_actor,
        &verified_actor,
    );

    // Prior outcome for this key: replay on an identical request; conflict on a
    // reused key with different inputs; in-progress on a concurrent duplicate.
    if let Some(replay) =
        admin_purge_lookup(pool, &relation, &idempotency_key, &request_hash, &target).await?
    {
        return Ok(Response::new(replay));
    }

    // ── 7. Existence + optimistic-concurrency guard (BEFORE claiming) ───────────
    let m = tenant_model();
    let version = read_target_tenant_version(pool, &m, &target)
        .await?
        .ok_or_else(|| tenant_not_found_status("admin_purge_tenant"))?;
    if req.expected_version != 0 && req.expected_version != version {
        return Err(retryable_aborted_status(
            "tenant",
            "admin_purge_tenant",
            ADMIN_PURGE_RETRY_BACKOFF_MS,
            format!(
                "tenant version conflict: expected {}, current {}",
                req.expected_version, version
            ),
        ));
    }

    // ── 8. Claim the idempotency key (fail closed on a lost race) ───────────────
    let outcome_id = Uuid::new_v4().to_string();
    let claimed = admin_purge_try_claim(
        pool,
        &relation,
        &AdminPurgeLedgerRow {
            idempotency_key: &idempotency_key,
            request_hash: &request_hash,
            target_tenant_id: &target,
            mode: mode_str,
            delegated_actor: &delegated_actor,
            verified_actor: &verified_actor,
            reason: &reason,
            decision_id: &decision_id,
            outcome_id: &outcome_id,
        },
    )
    .await?;
    if !claimed {
        // Another request claimed the same key between our lookup and INSERT.
        if let Some(replay) =
            admin_purge_lookup(pool, &relation, &idempotency_key, &request_hash, &target).await?
        {
            return Ok(Response::new(replay));
        }
        return Err(retryable_aborted_status(
            "tenant",
            "admin_purge_tenant",
            ADMIN_PURGE_RETRY_BACKOFF_MS,
            "an admin purge for this idempotency key is already in progress",
        ));
    }

    // ── 9. Execute the chosen treatment ─────────────────────────────────────────
    let exec = match mode {
        tenant_pb::AdminPurgeMode::Hard => {
            execute_hard_purge(svc, pool, manifest, &target, now_unix).await
        }
        tenant_pb::AdminPurgeMode::Soft => {
            let actor_uuid = Uuid::parse_str(&delegated_actor).ok();
            execute_soft_purge(svc, pool, manifest, &m, &target, actor_uuid, now_unix).await
        }
        // UNSPECIFIED was rejected in step 1.
        tenant_pb::AdminPurgeMode::Unspecified => unreachable!("mode validated non-unspecified"),
    };
    let exec = match exec {
        Ok(exec) => exec,
        Err(err) => {
            // Release the PENDING claim so a corrected retry with the same key can
            // proceed (a failed purge must not strand the key forever).
            release_admin_purge_claim(pool, &relation, &idempotency_key).await;
            return Err(err);
        }
    };

    // ── 10. Immutable outcome record: finalize the ledger + emit the audit ──────
    let outcome_json = serde_json::json!({
        "mode": mode_str,
        "purged": exec.purged,
        "excluded": exec.excluded,
        "total_deleted": exec.total_deleted,
        "tenant_denylisted": exec.tenant_denylisted,
        "principals_denylisted": exec.principals_denylisted,
        "soft_deactivated": exec.soft_deactivated,
        "purged_version": version,
        "outcome_id": outcome_id,
        "delegated_actor": delegated_actor,
        "verified_actor": verified_actor,
        "reason": reason,
    });
    let mut audit_payload = outcome_json.clone();
    if let Some(obj) = audit_payload.as_object_mut() {
        obj.insert(
            "target_tenant_id".to_string(),
            serde_json::Value::String(target.clone()),
        );
    }
    // The audit row rides the SAME transaction as the ledger finalization it
    // describes, so the immutable outcome record and the event announcing it can
    // no longer disagree about whether this privileged cross-tenant purge
    // happened.
    let audit = super::events::admin_purge_audit_outbox_write(
        svc,
        &target,
        &verified_actor,
        &decision_id,
        audit_payload,
    );
    finalize_admin_purge(pool, &relation, &idempotency_key, &outcome_json, audit).await?;

    Ok(Response::new(response_from_outcome_json(
        &target,
        &outcome_json,
        false,
    )))
}

/// Fully-qualified, quoted relation for the admin-purge ledger.
fn admin_purge_ledger_relation() -> String {
    format!(
        "{}.{}",
        qi_runtime(ADMIN_PURGE_LEDGER_SCHEMA),
        qi_runtime(ADMIN_PURGE_LEDGER_TABLE)
    )
}

/// Create the durable idempotency + immutable audit/outcome ledger on first use.
/// Same `CREATE TABLE IF NOT EXISTS` bootstrap the platform system tables use;
/// the UDB-owned `udb_tenant` schema already exists (it holds `tenants`). Rows are
/// append-only: a PENDING claim transitions to COMPLETED exactly once and the
/// COMPLETED outcome is never mutated or deleted.
async fn ensure_admin_purge_ledger(pool: &sqlx::PgPool) -> Result<(), Status> {
    let relation = admin_purge_ledger_relation();
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {relation} (
            idempotency_key   TEXT PRIMARY KEY,
            request_hash      TEXT NOT NULL,
            target_tenant_id  TEXT NOT NULL,
            mode              TEXT NOT NULL,
            delegated_actor   TEXT NOT NULL DEFAULT '',
            verified_actor    TEXT NOT NULL DEFAULT '',
            reason            TEXT NOT NULL DEFAULT '',
            decision_id       TEXT NOT NULL DEFAULT '',
            status            TEXT NOT NULL,
            outcome_json      JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            outcome_id        UUID NOT NULL,
            created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at      TIMESTAMPTZ
        )"
    );
    sqlx::query(&ddl).execute(pool).await.map_err(|err| {
        tenant_internal_status(
            "admin_purge_ledger_ddl",
            format!("failed to ensure admin purge ledger: {err}"),
        )
    })?;
    let index = format!(
        "CREATE INDEX IF NOT EXISTS {} ON {relation} (target_tenant_id, created_at)",
        qi_runtime(&format!("idx_{ADMIN_PURGE_LEDGER_TABLE}_target"))
    );
    sqlx::query(&index).execute(pool).await.map_err(|err| {
        tenant_internal_status(
            "admin_purge_ledger_index",
            format!("failed to ensure admin purge ledger index: {err}"),
        )
    })?;
    Ok(())
}

/// Authoritative-input hash bound to the idempotency claim: a reused key with any
/// different authoritative input (target, mode, reason, expected version, or the
/// bound actor identities) is a CONFLICT, never a bogus replay.
fn admin_purge_request_hash(
    target: &str,
    mode: &str,
    reason: &str,
    expected_version: i64,
    delegated_actor: &str,
    verified_actor: &str,
) -> String {
    let payload = serde_json::json!({
        "v": 1,
        "op": "tenant.admin_purge",
        "target": target,
        "mode": mode,
        "reason": reason,
        "expected_version": expected_version,
        "delegated_actor": delegated_actor,
        "verified_actor": verified_actor,
    });
    crate::runtime::executor_utils::checksum_str(&payload.to_string())
}

/// Look up a prior outcome for `key`. `Ok(None)` = no row (proceed); `Ok(Some)` =
/// a COMPLETED identical request to REPLAY; `Err` = a reused key with different
/// inputs (conflict) or a concurrent PENDING duplicate (retryable in-progress).
async fn admin_purge_lookup(
    pool: &sqlx::PgPool,
    relation: &str,
    key: &str,
    request_hash: &str,
    target: &str,
) -> Result<Option<tenant_pb::AdminPurgeTenantResponse>, Status> {
    let sql = format!(
        "SELECT request_hash, status, outcome_json::text AS outcome_json \
         FROM {relation} WHERE idempotency_key = $1"
    );
    let row = sqlx::query(&sql)
        .bind(key)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_lookup",
                format!("admin purge idempotency lookup failed: {err}"),
            )
        })?;
    let Some(row) = row else {
        return Ok(None);
    };
    let decode = |e: sqlx::Error| {
        tenant_internal_status(
            "admin_purge_lookup",
            format!("decode admin purge ledger row failed: {e}"),
        )
    };
    let stored_hash: String = row.try_get("request_hash").map_err(decode)?;
    if stored_hash != request_hash {
        // Non-disclosing: never echo the prior request's parameters.
        return Err(failed_precondition_fields(
            "idempotency_key was reused with different request parameters",
            [(
                "idempotency_key",
                "already used for a different admin purge request",
            )],
        ));
    }
    let status: String = row.try_get("status").map_err(decode)?;
    if status != "COMPLETED" {
        return Err(retryable_aborted_status(
            "tenant",
            "admin_purge_tenant",
            ADMIN_PURGE_RETRY_BACKOFF_MS,
            "an admin purge for this idempotency key is already in progress",
        ));
    }
    let outcome_text: String = row.try_get("outcome_json").map_err(decode)?;
    let outcome: serde_json::Value = serde_json::from_str(&outcome_text).map_err(|e| {
        tenant_internal_status(
            "admin_purge_lookup",
            format!("decode admin purge outcome json failed: {e}"),
        )
    })?;
    Ok(Some(response_from_outcome_json(target, &outcome, true)))
}

/// The authoritative inputs persisted with an idempotency claim.
struct AdminPurgeLedgerRow<'a> {
    idempotency_key: &'a str,
    request_hash: &'a str,
    target_tenant_id: &'a str,
    mode: &'a str,
    delegated_actor: &'a str,
    verified_actor: &'a str,
    reason: &'a str,
    decision_id: &'a str,
    outcome_id: &'a str,
}

/// Claim the idempotency key by inserting a PENDING row. `Ok(true)` = we own the
/// claim (execute); `Ok(false)` = the key already existed (a concurrent claim).
async fn admin_purge_try_claim(
    pool: &sqlx::PgPool,
    relation: &str,
    row: &AdminPurgeLedgerRow<'_>,
) -> Result<bool, Status> {
    let sql = format!(
        "INSERT INTO {relation} \
         (idempotency_key, request_hash, target_tenant_id, mode, delegated_actor, \
          verified_actor, reason, decision_id, outcome_id, status) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::UUID, 'PENDING') \
         ON CONFLICT (idempotency_key) DO NOTHING \
         RETURNING idempotency_key"
    );
    let claimed = sqlx::query(&sql)
        .bind(row.idempotency_key)
        .bind(row.request_hash)
        .bind(row.target_tenant_id)
        .bind(row.mode)
        .bind(row.delegated_actor)
        .bind(row.verified_actor)
        .bind(row.reason)
        .bind(row.decision_id)
        .bind(row.outcome_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_claim",
                format!("admin purge idempotency claim failed: {err}"),
            )
        })?;
    Ok(claimed.is_some())
}

/// Transition the claimed PENDING row to the COMPLETED immutable outcome exactly
/// once (`WHERE status = 'PENDING'` — the outcome is never overwritten).
async fn finalize_admin_purge(
    pool: &sqlx::PgPool,
    relation: &str,
    key: &str,
    outcome_json: &serde_json::Value,
    // Committed with the ledger row, never after it.
    outbox: Option<crate::runtime::core::native_store::NativeOutboxTransactionWrite>,
) -> Result<(), Status> {
    let sql = format!(
        "UPDATE {relation} SET status = 'COMPLETED', outcome_json = $2::jsonb, \
         completed_at = NOW() WHERE idempotency_key = $1 AND status = 'PENDING'"
    );
    let mut tx = pool.begin().await.map_err(|err| {
        tenant_internal_status(
            "admin_purge_finalize",
            format!("admin purge outcome finalize failed: {err}"),
        )
    })?;
    sqlx::query(&sql)
        .bind(key)
        .bind(outcome_json.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_finalize",
                format!("admin purge outcome finalize failed: {err}"),
            )
        })?;
    if let Some(outbox) = outbox {
        crate::runtime::cdc::insert_outbox_row(
            &mut *tx,
            &outbox.relation,
            outbox.event_id,
            &outbox.topic,
            &outbox.partition_key,
            &outbox.envelope,
        )
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_audit_outbox",
                format!("admin purge audit enqueue failed: {err}"),
            )
        })?;
    }
    tx.commit().await.map_err(|err| {
        tenant_internal_status(
            "admin_purge_finalize",
            format!("admin purge outcome commit failed: {err}"),
        )
    })?;
    Ok(())
}

/// Best-effort release of a PENDING claim after an execution FAILURE, so a
/// corrected retry with the same key is not stranded. Never fails the caller.
async fn release_admin_purge_claim(pool: &sqlx::PgPool, relation: &str, key: &str) {
    let sql = format!("DELETE FROM {relation} WHERE idempotency_key = $1 AND status = 'PENDING'");
    if let Err(err) = sqlx::query(&sql).bind(key).execute(pool).await {
        tracing::warn!(
            idempotency_key = %key,
            error = %err,
            "admin purge failed and the PENDING idempotency claim could not be released \
             (a retry with the same key will report in-progress until it is cleared)"
        );
    }
}

/// Read the target tenant's optimistic-concurrency version (its `updated_at`
/// epoch seconds; 0 when unset). `None` when the ACTIVE control record is absent
/// (already purged / never existed) → the handler maps that to NotFound.
/// `updated_at` is the injected audit column (audit_fields=true), not a proto
/// field, so it is referenced as a raw quoted identifier.
async fn read_target_tenant_version(
    pool: &sqlx::PgPool,
    m: &crate::runtime::native_catalog::NativeModel,
    target: &str,
) -> Result<Option<i64>, Status> {
    let sql = format!(
        "SELECT COALESCE(EXTRACT(EPOCH FROM {updated})::BIGINT, 0) AS version \
         FROM {rel} WHERE {tenant_id} = $1::UUID AND {deleted} IS NULL",
        updated = qi_runtime("updated_at"),
        rel = m.relation,
        tenant_id = m.q("tenant_id"),
        deleted = m.q("deleted_at"),
    );
    // The admin purge names another tenant, after its platform authorization.
    let row = sqlx::query(&sql)
        .bind(target)
        .fetch_optional(crate::runtime::system_scope::system(pool))
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_read_state",
                format!("read target tenant state failed: {err}"),
            )
        })?;
    let Some(row) = row else {
        return Ok(None);
    };
    row.try_get("version").map(Some).map_err(|e| {
        tenant_internal_status(
            "admin_purge_read_state",
            format!("decode target tenant version failed: {e}"),
        )
    })
}

/// Per-execution outcome (JSON-shaped so the ledger row + the replay path share a
/// single construction).
struct AdminPurgeExecOutcome {
    purged: Vec<serde_json::Value>,
    excluded: Vec<serde_json::Value>,
    total_deleted: u64,
    tenant_denylisted: bool,
    principals_denylisted: u32,
    soft_deactivated: bool,
}

/// HARD: run the shared tenant hard-delete ripple. Tenant-columned tables are
/// physically deleted (children→parents in one tx); tenant-less / control-plane
/// tables are RETAINED and reported (never blind-deleted — that would corrupt
/// shared/global state). Best-effort token revocation rides the same foundation
/// as the self-purge.
async fn execute_hard_purge(
    svc: &TenantServiceImpl,
    pool: &sqlx::PgPool,
    manifest: &CatalogManifest,
    target: &str,
    now_unix: u64,
) -> Result<AdminPurgeExecOutcome, Status> {
    // Vectors FIRST: the embedding/search registries that name the tenant's
    // collections are relational rows the ripple below deletes.
    let vectors = purge_tenant_vector_stores(svc, manifest, target).await;
    let graph = purge_tenant_graph_stores(svc, manifest, target).await;
    let report = {
        #[cfg(feature = "redis")]
        {
            crate::runtime::core::purge_tenant(
                pool,
                manifest,
                target,
                &[],
                svc.jti_denylist.as_ref(),
                now_unix,
                // No event from the purge itself on the ADMIN path: this purge is
                // announced by the admin audit row, which co-commits with the
                // ledger finalization in `finalize_admin_purge`. Emitting here as
                // well would double-announce one operation.
                None,
            )
            .await?
        }
        #[cfg(not(feature = "redis"))]
        {
            let _ = svc;
            crate::runtime::core::purge_tenant(pool, manifest, target, &[], now_unix, None).await?
        }
    };
    let purged: Vec<serde_json::Value> = report
        .purged
        .iter()
        .map(|p| {
            serde_json::json!({
                "schema": &p.schema,
                "table": &p.table,
                "tenant_column": &p.tenant_column,
                "deleted": p.deleted,
            })
        })
        .collect();
    let excluded: Vec<serde_json::Value> = report
        .excluded
        .iter()
        .map(|e| {
            serde_json::json!({
                "schema": &e.schema,
                "table": &e.table,
                "reason": format!("retained (control-plane / tenant-less): {}", e.reason),
            })
        })
        .collect();
    let mut purged = purged;
    let mut excluded = excluded;
    purged.extend(vectors.purged);
    excluded.extend(vectors.excluded);
    let graph_deleted = graph.deleted_total();
    purged.extend(graph.purged);
    excluded.extend(graph.excluded);
    Ok(AdminPurgeExecOutcome {
        purged,
        excluded,
        total_deleted: report.total_deleted + graph_deleted,
        tenant_denylisted: report.tenant_denylisted,
        principals_denylisted: report.principals_denylisted as u32,
        soft_deactivated: false,
    })
}

/// Report of a non-relational leg (vector or graph) of a hard tenant purge, in
/// the same JSON shape as the relational `purged` / `excluded` entries.
#[derive(Debug, Default)]
pub(crate) struct TenantVectorPurgeReport {
    pub(crate) purged: Vec<serde_json::Value>,
    pub(crate) excluded: Vec<serde_json::Value>,
}

impl TenantVectorPurgeReport {
    /// Sum of the `deleted` counts of the purged entries.
    pub(crate) fn deleted_total(&self) -> u64 {
        self.purged
            .iter()
            .filter_map(|entry| entry.get("deleted").and_then(serde_json::Value::as_u64))
            .sum()
    }
}

/// Erase the tenant's vectors from every vector collection it may occupy: the
/// manifest's vector stores, the tenant's embedding-model collections and
/// search-index collections (read from their durable registries, so this MUST
/// run before the relational ripple deletes those rows), the `EnsureResource`
/// collections (the durable route table plus the process-local cache), and the
/// asset `EMBED` collection. Registries are read for EVERY registered project,
/// not only projects that happen to hold an ad-hoc route. Points are deleted by the server-stamped
/// `_tenant_id` payload tag, which also removes embedding chunk text stored with
/// them.
///
/// A target that cannot be purged (unreachable engine, unwired backend) is
/// REPORTED under `excluded` with the reason — never silently skipped — so the
/// operator sees exactly which vectors remain. A successful filtered delete is
/// reported under `purged` with `tenant_column: "_tenant_id"`; vector engines do
/// not return a deleted count, so `deleted` is 0 there.
pub(crate) async fn purge_tenant_vector_stores(
    svc: &TenantServiceImpl,
    manifest: &CatalogManifest,
    tenant_id: &str,
) -> TenantVectorPurgeReport {
    let mut report = TenantVectorPurgeReport::default();
    let Some(runtime) = svc.runtime.as_ref() else {
        report.excluded.push(serde_json::json!({
            "schema": "vector",
            "table": "*",
            "reason": "vector purge skipped: no runtime vector dispatch is wired",
        }));
        return report;
    };
    let mut routes = runtime.vector_resource_route_snapshot();
    match runtime
        .persisted_vector_resource_routes_for_tenant(tenant_id)
        .await
    {
        Ok(persisted) => routes.extend(persisted),
        Err(err) => report.excluded.push(vector_enumeration_failure(
            "vector_resource_routes",
            "*",
            &err,
        )),
    }
    let mut targets = tenant_vector_purge_targets(manifest, &routes);
    // Registries are read per project the broker knows of: the default project,
    // every registered project, and every project an ad-hoc route names.
    let mut projects: BTreeSet<String> = routes
        .iter()
        .map(|(project, _, _)| project.clone())
        .collect();
    projects.insert(String::new());
    match runtime.list_projects().await {
        Ok(registered) => projects.extend(
            registered
                .iter()
                .filter_map(|project| project.get("project_id").and_then(|v| v.as_str()))
                .filter(|project| !project.trim().is_empty())
                .map(str::to_string),
        ),
        // No project registry (non-Postgres system store) is not a failure: the
        // default project and the routed projects are still covered.
        Err(err) if err.code() == tonic::Code::FailedPrecondition => {}
        Err(err) => report
            .excluded
            .push(vector_enumeration_failure("projects", "*", &err)),
    }
    // The asset EMBED step writes every tenant's points to one Qdrant collection
    // (per project instance), stamped `_tenant_id`.
    let asset_collection = super::super::asset_service::asset_vector_collection();
    for project in &projects {
        if let Some(target) = TenantVectorTarget::new(project, "qdrant", "", &asset_collection) {
            targets.insert(target);
        }
    }
    for project in &projects {
        match tenant_embedding_vector_targets(runtime, tenant_id, project).await {
            Ok(found) => targets.extend(found),
            Err(err) => report.excluded.push(vector_enumeration_failure(
                "embedding_models",
                project,
                &err,
            )),
        }
        match tenant_search_vector_targets(runtime, tenant_id, project).await {
            Ok(found) => {
                for (backend, collection) in found {
                    if let Some(target) =
                        TenantVectorTarget::new(project, &backend, "", &collection)
                    {
                        targets.insert(target);
                    }
                }
            }
            Err(err) => {
                report
                    .excluded
                    .push(vector_enumeration_failure("search_indexes", project, &err))
            }
        }
    }
    for (target, outcome) in purge_tenant_vectors(runtime, tenant_id, &targets).await {
        let schema = format!("vector:{}", target.backend);
        match outcome {
            Ok(()) => report.purged.push(serde_json::json!({
                "schema": schema,
                "table": target.collection,
                "tenant_column": "_tenant_id",
                "deleted": 0,
            })),
            // A collection that does not exist holds no vectors: nothing remains.
            Err(message) if vector_collection_absent(&message) => {
                report.purged.push(serde_json::json!({
                    "schema": schema,
                    "table": target.collection,
                    "tenant_column": "_tenant_id",
                    "deleted": 0,
                    "note": "collection absent",
                }))
            }
            Err(message) => {
                tracing::warn!(
                    backend = %target.backend,
                    collection = %target.collection,
                    error = %message,
                    "tenant purge: vector delete failed; the tenant's vectors remain"
                );
                report.excluded.push(serde_json::json!({
                    "schema": schema,
                    "table": target.collection,
                    "reason": format!("vector purge failed (tenant vectors remain): {message}"),
                }));
            }
        }
    }
    report
}

/// Whether a vector delete failed only because the collection does not exist
/// (e.g. the asset EMBED collection on a deployment that never ran EMBED). Pure.
fn vector_collection_absent(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("doesn't exist")
        || lower.contains("does not exist")
        || lower.contains("not found: collection")
        || lower.contains("index_not_found")
}

fn vector_enumeration_failure(registry: &str, project: &str, err: &Status) -> serde_json::Value {
    serde_json::json!({
        "schema": "vector",
        "table": registry,
        "reason": format!(
            "vector purge could not enumerate {registry} collections (project '{project}'): {}",
            err.message()
        ),
    })
}

/// The vector collections known without a registry read: the manifest's vector
/// stores and the ad-hoc `EnsureResource` routes. Pure.
fn tenant_vector_purge_targets(
    manifest: &CatalogManifest,
    routes: &[(String, String, ResolvedBackendSelector)],
) -> BTreeSet<TenantVectorTarget> {
    let mut targets = BTreeSet::new();
    let stores = manifest
        .stores
        .iter()
        .filter(|store| store.store_kind == "vector");
    for store in stores {
        if let Some(target) = TenantVectorTarget::new("", &store.backend, "", &store.resource_name)
        {
            targets.insert(target);
        }
    }
    for (project, collection, route) in routes {
        let instance = route.instance.as_deref().unwrap_or_default();
        if let Some(target) = TenantVectorTarget::new(project, &route.backend, instance, collection)
        {
            targets.insert(target);
        }
    }
    targets
}

/// Records deleted per graph-purge statement (one auto-commit transaction each,
/// so a large tenant never builds one huge delete transaction).
const GRAPH_PURGE_BATCH: u64 = 1000;
/// Upper bound on batches per statement and Neo4j target (10M records), so a
/// purge reports a remainder instead of spinning forever.
const GRAPH_PURGE_MAX_BATCHES: u32 = 10_000;
/// Relationships stamped with the tenant (edges between two of its nodes, or a
/// stray scoped edge touching another tenant's node).
const GRAPH_PURGE_RELATIONSHIPS_CYPHER: &str = "MATCH ()-[r]->() WHERE r._tenant_id = $tenant WITH r LIMIT $batch DELETE r RETURN count(*) AS deleted";
/// The tenant's nodes, with any relationship still attached to them.
const GRAPH_PURGE_NODES_CYPHER: &str = "MATCH (n) WHERE n._tenant_id = $tenant WITH n LIMIT $batch DETACH DELETE n RETURN count(*) AS deleted";

/// A Neo4j instance the graph leg purges, routed under a project it serves.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TenantGraphTarget {
    project_id: String,
    /// Empty = the project's default Neo4j route.
    instance: String,
}

/// Erase the tenant's graph records (nodes and relationships carrying its
/// server-stamped `_tenant_id`) from every Neo4j instance the broker can write:
/// every configured writable Neo4j instance (for the default project and every
/// registered project) plus the instances the manifest's graph stores and
/// projections name. Deletes run in batches until none remain. A target that
/// cannot be purged is REPORTED under `excluded`, never silently skipped.
pub(crate) async fn purge_tenant_graph_stores(
    svc: &TenantServiceImpl,
    manifest: &CatalogManifest,
    tenant_id: &str,
) -> TenantVectorPurgeReport {
    let mut report = TenantVectorPurgeReport::default();
    let Some(runtime) = svc.runtime.as_ref() else {
        report.excluded.push(serde_json::json!({
            "schema": "graph",
            "table": "*",
            "reason": "graph purge skipped: no runtime graph dispatch is wired",
        }));
        return report;
    };
    let tenant_id = tenant_id.trim();
    if tenant_id.is_empty() {
        report.excluded.push(serde_json::json!({
            "schema": "graph",
            "table": "*",
            "reason": "graph purge refused: no tenant",
        }));
        return report;
    }
    let mut projects = vec![crate::runtime::catalog::DEFAULT_PROJECT_ID.to_string()];
    match runtime.list_projects().await {
        Ok(registered) => {
            for project in registered
                .iter()
                .filter_map(|project| project.get("project_id").and_then(|v| v.as_str()))
                .map(str::trim)
                .filter(|project| !project.is_empty())
            {
                if !projects.iter().any(|known| known == project) {
                    projects.push(project.to_string());
                }
            }
        }
        // No project registry (non-Postgres system store): the default
        // project's instances are still covered.
        Err(err) if err.code() == tonic::Code::FailedPrecondition => {}
        Err(err) => report.excluded.push(serde_json::json!({
            "schema": "graph",
            "table": "projects",
            "reason": format!(
                "graph purge could not enumerate projects (instances bound only to other projects are not covered): {}",
                err.message()
            ),
        })),
    }
    let mut served = Vec::new();
    for project in &projects {
        for instance in runtime.backend_instances_for_project(project) {
            if instance.backend == "neo4j"
                && instance.enabled
                && instance.configured
                && matches!(instance.role.as_str(), "write" | "read_write" | "admin")
                && instance.write_weight > 0
            {
                served.push((project.clone(), instance.name.clone()));
            }
        }
    }
    for target in tenant_graph_purge_targets(manifest, &served) {
        let table = if target.instance.is_empty() {
            "default".to_string()
        } else {
            target.instance.clone()
        };
        match purge_tenant_graph_target(runtime, &target, tenant_id).await {
            Ok((nodes, relationships)) => report.purged.push(serde_json::json!({
                "schema": "graph:neo4j",
                "table": table,
                "tenant_column": "_tenant_id",
                "deleted": nodes + relationships,
                "nodes_deleted": nodes,
                "relationships_deleted": relationships,
            })),
            Err(message) => {
                tracing::warn!(
                    instance = %table,
                    project = %target.project_id,
                    error = %message,
                    "tenant purge: graph delete failed; the tenant's graph records remain"
                );
                report.excluded.push(serde_json::json!({
                    "schema": "graph:neo4j",
                    "table": table,
                    "reason": format!("graph purge failed (tenant graph records remain): {message}"),
                }));
            }
        }
    }
    report
}

/// The Neo4j targets of the graph leg. `served` lists `(project, instance)`
/// for each writable Neo4j instance, default project first; each instance is
/// purged once (the delete is tenant-wide, not per project). Instances only
/// the manifest names are routed under the default project; when nothing is
/// configured but the manifest declares a graph store, the default route is
/// tried so a missing backend is reported instead of silently skipped. Pure.
fn tenant_graph_purge_targets(
    manifest: &CatalogManifest,
    served: &[(String, String)],
) -> BTreeSet<TenantGraphTarget> {
    let mut by_instance: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    for (project, instance) in served {
        by_instance
            .entry(instance.trim().to_string())
            .or_insert_with(|| project.clone());
    }
    let option = |options: &[crate::generation::ManifestStoreOption], key: &str| {
        options
            .iter()
            .find(|o| o.key.eq_ignore_ascii_case(key))
            .map(|o| o.value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let mut manifest_instances: Vec<String> = Vec::new();
    for projection in &manifest.projections {
        if projection.backend.eq_ignore_ascii_case("neo4j") || projection.projection_kind == "graph"
        {
            manifest_instances.push(projection.instance.trim().to_string());
        }
    }
    for store in &manifest.stores {
        if store.backend.eq_ignore_ascii_case("neo4j") || store.store_kind == "graph" {
            manifest_instances.push(
                option(&store.options, "instance")
                    .or_else(|| option(&store.options, "target_instance"))
                    .unwrap_or_default(),
            );
        }
    }
    let default_project = crate::runtime::catalog::DEFAULT_PROJECT_ID.to_string();
    for instance in manifest_instances.iter().filter(|i| !i.is_empty()) {
        by_instance
            .entry(instance.clone())
            .or_insert_with(|| default_project.clone());
    }
    if by_instance.is_empty() && !manifest_instances.is_empty() {
        by_instance.insert(String::new(), default_project);
    }
    by_instance
        .into_iter()
        .map(|(instance, project_id)| TenantGraphTarget {
            project_id,
            instance,
        })
        .collect()
}

/// Run the batched relationship then node deletes on one Neo4j target until
/// nothing of the tenant remains. Returns `(nodes, relationships)` deleted.
async fn purge_tenant_graph_target(
    runtime: &crate::runtime::DataBrokerRuntime,
    target: &TenantGraphTarget,
    tenant_id: &str,
) -> Result<(u64, u64), String> {
    let instance = (!target.instance.is_empty()).then_some(target.instance.as_str());
    let mut totals = [0u64; 2];
    for (slot, cypher) in [GRAPH_PURGE_RELATIONSHIPS_CYPHER, GRAPH_PURGE_NODES_CYPHER]
        .into_iter()
        .enumerate()
    {
        let spec = graph_purge_spec(cypher, tenant_id);
        let mut batches = 0u32;
        loop {
            let result = runtime
                .mutate_backend_target_for_project("neo4j", instance, &target.project_id, &spec)
                .await
                .map_err(|status| status.message().to_string())?;
            let deleted = graph_purge_batch_deleted(&result)?;
            totals[slot] += deleted;
            if deleted == 0 {
                break;
            }
            batches += 1;
            if batches >= GRAPH_PURGE_MAX_BATCHES {
                return Err(format!(
                    "stopped after {GRAPH_PURGE_MAX_BATCHES} batches of {GRAPH_PURGE_BATCH}; records may remain"
                ));
            }
        }
    }
    Ok((totals[1], totals[0]))
}

/// The Neo4j `cypher` mutation spec for one purge batch. Pure.
fn graph_purge_spec(cypher: &str, tenant_id: &str) -> String {
    serde_json::json!({
        "operation": "cypher",
        "cypher": cypher,
        "parameters": { "tenant": tenant_id, "batch": GRAPH_PURGE_BATCH },
    })
    .to_string()
}

/// The `deleted` count of one purge batch, read from the Neo4j executor's
/// `cypher` mutation result (`{"results":[{"columns":[...],"data":[{"row":[...]}]}]}`).
/// Pure.
fn graph_purge_batch_deleted(result_json: &str) -> Result<u64, String> {
    let value: serde_json::Value = serde_json::from_str(result_json)
        .map_err(|err| format!("graph purge result is not JSON: {err}"))?;
    let first = value.get("results").and_then(|results| results.get(0));
    let column = first
        .and_then(|result| result.get("columns"))
        .and_then(serde_json::Value::as_array)
        .and_then(|columns| {
            columns
                .iter()
                .position(|column| column.as_str() == Some("deleted"))
        })
        .unwrap_or(0);
    first
        .and_then(|result| result.get("data"))
        .and_then(|data| data.get(0))
        .and_then(|row| row.get("row"))
        .and_then(|row| row.get(column))
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| "graph purge result carries no deleted count".to_string())
}

/// SOFT: no physical deletes. Deactivate the tenant control record (soft-delete +
/// INACTIVE), mark the process suspension gate so the tenant's live tokens are
/// rejected immediately, and record a best-effort cluster denylist cutoff. EVERY
/// tenant-owned table is REPORTED as retained (capability honesty — the operator
/// sees exactly what soft mode preserved and did NOT physically remove).
async fn execute_soft_purge(
    svc: &TenantServiceImpl,
    pool: &sqlx::PgPool,
    manifest: &CatalogManifest,
    m: &crate::runtime::native_catalog::NativeModel,
    target: &str,
    actor_uuid: Option<Uuid>,
    now_unix: u64,
) -> Result<AdminPurgeExecOutcome, Status> {
    let sql = format!(
        "UPDATE {rel} SET {deleted} = NOW(), {deleted_by} = $2, {status} = $3 \
         WHERE {tenant_id} = $1::UUID AND {deleted} IS NULL RETURNING {code} AS code",
        rel = m.relation,
        deleted = m.q("deleted_at"),
        deleted_by = m.q("deleted_by"),
        status = m.q("status"),
        tenant_id = m.q("tenant_id"),
        code = m.q("code"),
    );
    let updated = sqlx::query(&sql)
        .bind(target)
        .bind(actor_uuid)
        .bind(TENANT_STATUS_INACTIVE_DB)
        .fetch_optional(crate::runtime::system_scope::tenant(pool, target))
        .await
        .map_err(|err| {
            tenant_internal_status(
                "admin_purge_soft",
                format!("soft admin purge update failed: {err}"),
            )
        })?;
    if updated.is_none() {
        // Raced with a concurrent delete/soft-purge between the pre-read and here.
        return Err(tenant_not_found_status("admin_purge_tenant"));
    }
    // Immediate local revocation: the shared request gate rejects this tenant's
    // live bearer tokens at once instead of at TTL (same H10 mechanism the status
    // update path uses).
    gate::mark_tenant_status(target, TENANT_STATUS_INACTIVE_DB);
    // G5: and on every other replica (the UPDATE above is already committed).
    let purged_code = updated
        .as_ref()
        .and_then(|row| sqlx::Row::try_get::<String, _>(row, "code").ok())
        .unwrap_or_default();
    gate::notify_tenant_status_changed(pool, target, &purged_code).await;
    // Best-effort cluster-wide cutoff (accelerator over the durable state).
    #[cfg(feature = "redis")]
    let tenant_denylisted = if let Some(denylist) = svc.jti_denylist.as_ref() {
        match denylist.deny_tenant_after(target, now_unix).await {
            Ok(()) => true,
            Err(err) => {
                tracing::warn!(
                    tenant_id = %target,
                    error = %err,
                    "soft admin purge committed but tenant denylist cutoff was not recorded"
                );
                false
            }
        }
    } else {
        false
    };
    #[cfg(not(feature = "redis"))]
    let tenant_denylisted = {
        let _ = (svc, now_unix);
        false
    };

    // Report every tenant-owned table as retained (soft mode preserves data), plus
    // the tenant-less / control-plane tables — nothing was physically deleted.
    let plan = crate::runtime::core::plan_tenant_purge(manifest);
    let mut excluded = Vec::with_capacity(plan.targets.len() + plan.excluded.len());
    for target_table in &plan.targets {
        excluded.push(serde_json::json!({
            "schema": &target_table.schema,
            "table": &target_table.table,
            "reason": "retained: SOFT mode preserves tenant-owned data (control record deactivated)",
        }));
    }
    for excluded_table in &plan.excluded {
        excluded.push(serde_json::json!({
            "schema": &excluded_table.schema,
            "table": &excluded_table.table,
            "reason": format!("retained (control-plane / tenant-less): {}", excluded_table.reason),
        }));
    }
    Ok(AdminPurgeExecOutcome {
        purged: Vec::new(),
        excluded,
        total_deleted: 0,
        tenant_denylisted,
        principals_denylisted: 0,
        soft_deactivated: true,
    })
}

fn admin_purge_mode_str(mode: tenant_pb::AdminPurgeMode) -> &'static str {
    match mode {
        tenant_pb::AdminPurgeMode::Hard => "HARD",
        tenant_pb::AdminPurgeMode::Soft => "SOFT",
        tenant_pb::AdminPurgeMode::Unspecified => "UNSPECIFIED",
    }
}

fn admin_purge_mode_from_str(value: &str) -> tenant_pb::AdminPurgeMode {
    match value {
        "HARD" => tenant_pb::AdminPurgeMode::Hard,
        "SOFT" => tenant_pb::AdminPurgeMode::Soft,
        _ => tenant_pb::AdminPurgeMode::Unspecified,
    }
}

fn json_str(value: &serde_json::Value, key: &str) -> String {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn purged_from_json(value: &serde_json::Value) -> Vec<tenant_pb::PurgedTableCount> {
    value
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|p| tenant_pb::PurgedTableCount {
                    schema: json_str(p, "schema"),
                    table: json_str(p, "table"),
                    tenant_column: json_str(p, "tenant_column"),
                    deleted: p
                        .get("deleted")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0),
                })
                .collect()
        })
        .unwrap_or_default()
}

fn excluded_from_json(value: &serde_json::Value) -> Vec<tenant_pb::PurgeExcludedTable> {
    value
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|e| tenant_pb::PurgeExcludedTable {
                    schema: json_str(e, "schema"),
                    table: json_str(e, "table"),
                    reason: json_str(e, "reason"),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Rebuild the response from the stored outcome json, so a fresh completion and an
/// idempotent replay return byte-identical bodies (only `replayed`/`message` differ).
fn response_from_outcome_json(
    target: &str,
    outcome: &serde_json::Value,
    replayed: bool,
) -> tenant_pb::AdminPurgeTenantResponse {
    tenant_pb::AdminPurgeTenantResponse {
        target_tenant_id: target.to_string(),
        mode: admin_purge_mode_from_str(&json_str(outcome, "mode")) as i32,
        purged: purged_from_json(outcome.get("purged").unwrap_or(&serde_json::Value::Null)),
        excluded: excluded_from_json(outcome.get("excluded").unwrap_or(&serde_json::Value::Null)),
        total_deleted: outcome
            .get("total_deleted")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
        tenant_denylisted: outcome
            .get("tenant_denylisted")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        principals_denylisted: outcome
            .get("principals_denylisted")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as u32,
        soft_deactivated: outcome
            .get("soft_deactivated")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        purged_version: outcome
            .get("purged_version")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0),
        replayed,
        outcome_id: json_str(outcome, "outcome_id"),
        message: if replayed {
            "tenant admin purge replayed (idempotent)".to_string()
        } else {
            "tenant admin purged".to_string()
        },
        error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admin_purge_mode_round_trips_through_string() {
        for (mode, token) in [
            (tenant_pb::AdminPurgeMode::Hard, "HARD"),
            (tenant_pb::AdminPurgeMode::Soft, "SOFT"),
        ] {
            assert_eq!(admin_purge_mode_str(mode), token);
            assert_eq!(admin_purge_mode_from_str(token), mode);
        }
        // Unknown / unspecified tokens fail closed to Unspecified (never Hard/Soft).
        assert_eq!(
            admin_purge_mode_from_str("GARBAGE"),
            tenant_pb::AdminPurgeMode::Unspecified
        );
    }

    /// The request hash must change when ANY authoritative input changes, so a
    /// reused idempotency key with different parameters can never masquerade as a
    /// replay. It must ALSO be stable across identical inputs (real replays work).
    #[test]
    fn request_hash_is_input_sensitive_and_stable() {
        let base = admin_purge_request_hash("t1", "HARD", "gdpr", 0, "actor", "verified");
        assert_eq!(
            base,
            admin_purge_request_hash("t1", "HARD", "gdpr", 0, "actor", "verified"),
            "identical inputs must hash identically (replay)"
        );
        assert!(base.starts_with("sha256:"));
        for changed in [
            admin_purge_request_hash("t2", "HARD", "gdpr", 0, "actor", "verified"),
            admin_purge_request_hash("t1", "SOFT", "gdpr", 0, "actor", "verified"),
            admin_purge_request_hash("t1", "HARD", "other", 0, "actor", "verified"),
            admin_purge_request_hash("t1", "HARD", "gdpr", 7, "actor", "verified"),
            admin_purge_request_hash("t1", "HARD", "gdpr", 0, "other", "verified"),
            admin_purge_request_hash("t1", "HARD", "gdpr", 0, "actor", "other"),
        ] {
            assert_ne!(
                base, changed,
                "a changed authoritative input must rotate the hash"
            );
        }
    }

    /// A completed outcome and its idempotent replay reconstruct byte-identical
    /// bodies except the `replayed`/`message` fields.
    #[test]
    fn outcome_json_round_trips_to_response() {
        let outcome = serde_json::json!({
            "mode": "HARD",
            "purged": [{"schema": "app", "table": "invoice", "tenant_column": "tenant_id", "deleted": 3u64}],
            "excluded": [{"schema": "platform_system", "table": "events_outbox", "reason": "retained (control-plane / tenant-less): no resolvable tenant-isolation column"}],
            "total_deleted": 3u64,
            "tenant_denylisted": true,
            "principals_denylisted": 2u64,
            "soft_deactivated": false,
            "purged_version": 42i64,
            "outcome_id": "11111111-1111-1111-1111-111111111111",
        });
        let fresh = response_from_outcome_json("tenant-x", &outcome, false);
        let replay = response_from_outcome_json("tenant-x", &outcome, true);

        assert_eq!(fresh.target_tenant_id, "tenant-x");
        assert_eq!(fresh.mode, tenant_pb::AdminPurgeMode::Hard as i32);
        assert_eq!(fresh.purged.len(), 1);
        assert_eq!(fresh.purged[0].table, "invoice");
        assert_eq!(fresh.purged[0].deleted, 3);
        assert_eq!(fresh.excluded.len(), 1);
        assert_eq!(fresh.excluded[0].table, "events_outbox");
        assert_eq!(fresh.total_deleted, 3);
        assert!(fresh.tenant_denylisted);
        assert_eq!(fresh.principals_denylisted, 2);
        assert!(!fresh.soft_deactivated);
        assert_eq!(fresh.purged_version, 42);
        assert_eq!(fresh.outcome_id, "11111111-1111-1111-1111-111111111111");
        assert!(!fresh.replayed);
        assert!(!replay.message.is_empty());
        assert!(replay.replayed);

        // The load-bearing purge counts/tables are identical across replay.
        assert_eq!(fresh.purged, replay.purged);
        assert_eq!(fresh.excluded, replay.excluded);
        assert_eq!(fresh.total_deleted, replay.total_deleted);
        assert_eq!(fresh.outcome_id, replay.outcome_id);
    }

    #[test]
    fn ledger_relation_is_quoted_and_schema_qualified() {
        assert_eq!(
            admin_purge_ledger_relation(),
            "\"udb_tenant\".\"tenant_admin_purge_outcomes\""
        );
    }

    #[test]
    fn graph_purge_targets_dedupe_instances_and_cover_the_manifest() {
        use crate::generation::manifest::{ManifestProjection, ManifestStore, ManifestStoreOption};
        let manifest = CatalogManifest {
            stores: vec![
                ManifestStore {
                    store_kind: "graph".to_string(),
                    backend: "neo4j".to_string(),
                    resource_name: "Doc".to_string(),
                    options: vec![ManifestStoreOption {
                        key: "instance".to_string(),
                        value: "graph_b".to_string(),
                    }],
                    ..ManifestStore::default()
                },
                // A non-graph store is not a graph purge target.
                ManifestStore {
                    store_kind: "vector".to_string(),
                    backend: "qdrant".to_string(),
                    resource_name: "docs".to_string(),
                    ..ManifestStore::default()
                },
            ],
            projections: vec![ManifestProjection {
                projection_kind: "graph".to_string(),
                backend: "neo4j".to_string(),
                instance: "graph_a".to_string(),
                ..ManifestProjection::default()
            }],
            ..CatalogManifest::default()
        };
        // graph_a is served by the default project AND p1: purged once, under
        // the first (default) project.
        let served = vec![
            ("default".to_string(), "graph_a".to_string()),
            ("p1".to_string(), "graph_a".to_string()),
            ("p1".to_string(), "graph_p1".to_string()),
        ];
        let targets: Vec<_> = tenant_graph_purge_targets(&manifest, &served)
            .into_iter()
            .map(|t| (t.project_id, t.instance))
            .collect();
        assert_eq!(
            targets,
            vec![
                ("default".to_string(), "graph_a".to_string()),
                ("default".to_string(), "graph_b".to_string()),
                ("p1".to_string(), "graph_p1".to_string()),
            ]
        );

        // Nothing configured but a graph store declared: the default route is
        // tried, so a missing backend is reported rather than skipped.
        let unrouted = CatalogManifest {
            stores: vec![ManifestStore {
                store_kind: "graph".to_string(),
                backend: "neo4j".to_string(),
                ..ManifestStore::default()
            }],
            ..CatalogManifest::default()
        };
        let targets = tenant_graph_purge_targets(&unrouted, &[]);
        assert_eq!(targets.len(), 1);
        let only = targets.into_iter().next().unwrap();
        assert_eq!(only.project_id, "default");
        assert_eq!(only.instance, "");
        // No graph anywhere: nothing to purge.
        assert!(tenant_graph_purge_targets(&CatalogManifest::default(), &[]).is_empty());
    }

    #[test]
    fn graph_purge_statements_are_tenant_keyed_and_batched() {
        for cypher in [GRAPH_PURGE_RELATIONSHIPS_CYPHER, GRAPH_PURGE_NODES_CYPHER] {
            assert!(cypher.contains("._tenant_id = $tenant"), "{cypher}");
            assert!(cypher.contains("LIMIT $batch"), "{cypher}");
            assert!(cypher.contains("AS deleted"), "{cypher}");
        }
        assert!(GRAPH_PURGE_NODES_CYPHER.contains("DETACH DELETE n"));
        let spec: serde_json::Value =
            serde_json::from_str(&graph_purge_spec(GRAPH_PURGE_NODES_CYPHER, "t1")).unwrap();
        assert_eq!(spec["operation"], "cypher");
        assert_eq!(spec["parameters"]["tenant"], "t1");
        assert_eq!(spec["parameters"]["batch"], GRAPH_PURGE_BATCH);
    }

    #[test]
    fn graph_purge_batch_deleted_reads_the_cypher_result() {
        let result = serde_json::json!({
            "affected_rows": 3,
            "results": [{"columns": ["deleted"], "data": [{"row": [3]}]}],
        })
        .to_string();
        assert_eq!(graph_purge_batch_deleted(&result), Ok(3));
        let empty = serde_json::json!({
            "results": [{"columns": ["deleted"], "data": [{"row": [0]}]}],
        })
        .to_string();
        assert_eq!(graph_purge_batch_deleted(&empty), Ok(0));
        // A result without the count is an error, never a silent 0 (which
        // would end the loop and claim the tenant was erased).
        assert!(graph_purge_batch_deleted(r#"{"results":[]}"#).is_err());
        assert!(graph_purge_batch_deleted("not json").is_err());
    }

    #[test]
    fn purge_report_sums_deleted_counts() {
        let report = TenantVectorPurgeReport {
            purged: vec![
                serde_json::json!({"deleted": 4}),
                serde_json::json!({"deleted": 0}),
                serde_json::json!({"table": "no count"}),
            ],
            excluded: Vec::new(),
        };
        assert_eq!(report.deleted_total(), 4);
    }

    #[test]
    fn vector_purge_targets_cover_manifest_stores_and_adhoc_routes() {
        use crate::generation::manifest::ManifestStore;
        let manifest = CatalogManifest {
            stores: vec![
                ManifestStore {
                    store_kind: "vector".to_string(),
                    backend: "Qdrant".to_string(),
                    resource_name: "docs".to_string(),
                    ..ManifestStore::default()
                },
                // A non-vector store is not a vector purge target.
                ManifestStore {
                    store_kind: "object".to_string(),
                    backend: "s3".to_string(),
                    resource_name: "blobs".to_string(),
                    ..ManifestStore::default()
                },
            ],
            ..CatalogManifest::default()
        };
        let routes = vec![(
            "p1".to_string(),
            "adhoc".to_string(),
            ResolvedBackendSelector {
                backend: "elasticsearch".to_string(),
                instance: Some("es-a".to_string()),
            },
        )];
        let targets = tenant_vector_purge_targets(&manifest, &routes);
        assert_eq!(targets.len(), 2, "{targets:?}");
        assert!(targets.contains(
            &TenantVectorTarget::new("", "qdrant", "", "docs").expect("manifest target")
        ));
        assert!(targets.contains(
            &TenantVectorTarget::new("p1", "elasticsearch", "es-a", "adhoc").expect("route target")
        ));
    }

    #[test]
    fn vector_collection_absent_matches_only_missing_collections() {
        assert!(vector_collection_absent(
            "Not found: Collection `udb_asset_embeddings` doesn't exist!"
        ));
        assert!(vector_collection_absent(
            "elasticsearch returned 404: index_not_found_exception"
        ));
        assert!(!vector_collection_absent("connection refused"));
        assert!(!vector_collection_absent("HTTP 500 internal error"));
    }

    #[test]
    fn vector_enumeration_failure_is_reported_not_dropped() {
        let entry = vector_enumeration_failure(
            "embedding_models",
            "p1",
            &crate::runtime::executor_utils::internal_status(
                "tenant",
                "vector_enumeration",
                "store down",
            ),
        );
        assert_eq!(entry["schema"], "vector");
        assert_eq!(entry["table"], "embedding_models");
        let reason = entry["reason"].as_str().expect("reason");
        assert!(
            reason.contains("p1") && reason.contains("store down"),
            "{reason}"
        );
    }
}
