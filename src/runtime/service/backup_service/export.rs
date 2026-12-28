//! The tenant backup EXPORT machinery for the native `BackupService`:
//! `start_tenant_backup` (shared movement gate, shared tenant-table enumeration,
//! per-table JSONL read, encrypt-at-rest, checksummed manifest, object IO,
//! journal + outbox) plus the object-target resolver it uses. Extracted verbatim
//! from the former god file — the SQL, crypto, and object-store contracts are
//! byte-for-byte identical; `svc` replaces `&self`. The same routine exports the
//! project's shared tables for a platform admin (`BACKUP_SCOPE_SHARED`).

use chrono::Utc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::udb::core::backup::services::v1 as backup_pb;
use crate::runtime::channels::OperationChannel;
use crate::runtime::executor_utils::qi_runtime;
use crate::runtime::tenant_movement::{
    TenantMovementOperation, TenantMovementRequest, tenant_movement_policy_status,
    validate_tenant_movement_scope,
};

use super::super::native_helpers::{
    admit_on as native_admit_on, parse_uuid, project_scoped_native_service_context,
    validate_request_tenant,
};
use super::BackupServiceImpl;
use super::config::{
    BACKUP_UPLOAD_CHUNK_BYTES, KIND_BACKUP, MANIFEST_SUFFIX, TOPIC_BACKUP_COMPLETED,
};
use super::errors::{backup_internal_status, backup_not_found_status};
use super::events::emit_event;
use super::model::{policy_view_from_json, qualified_relation, sha256_hex};
use super::scope::{
    BackupDataScope, SHARED_OBJECT_SEGMENT, shared_scope_privilege, shared_table_select_sql,
};
use super::store::{journal_run, journal_run_started, policy_read_by_name};

/// Resolve the object-store target for a run: an explicit request override
/// wins, else the service default (which `build_backup_service` seeds from
/// `UDB_STORAGE_OBJECT_BACKEND`/`UDB_STORAGE_BUCKET`).
pub(crate) fn resolve_object_target(
    svc: &BackupServiceImpl,
    backend: &str,
    bucket: &str,
) -> (String, String) {
    let backend = if backend.trim().is_empty() {
        svc.object_backend.clone()
    } else {
        backend.trim().to_string()
    };
    let bucket = if bucket.trim().is_empty() {
        svc.object_bucket.clone()
    } else {
        bucket.trim().to_string()
    };
    (backend, bucket)
}

pub(crate) fn backup_table_select_sql(
    relation: &str,
    tenant_column: &str,
    project_column: Option<&str>,
) -> String {
    match project_column {
        Some(project_column) => format!(
            "SELECT row_to_json(t)::text FROM {relation} t WHERE {tenant_col}::text = $1 AND {project_col}::text = $2",
            tenant_col = qi_runtime(tenant_column),
            project_col = qi_runtime(project_column),
        ),
        None => format!(
            "SELECT row_to_json(t)::text FROM {relation} t WHERE {tenant_col}::text = $1",
            tenant_col = qi_runtime(tenant_column),
        ),
    }
}

fn backup_artifact_stream(bytes: Vec<u8>) -> crate::runtime::executors::ExecutorByteStream {
    let bytes = bytes::Bytes::from(bytes);
    let length = bytes.len();
    let chunks = (0..length)
        .step_by(BACKUP_UPLOAD_CHUNK_BYTES)
        .map(move |offset| {
            Ok(bytes.slice(offset..std::cmp::min(offset + BACKUP_UPLOAD_CHUNK_BYTES, length)))
        });
    Box::pin(tokio_stream::iter(chunks))
}

pub(crate) async fn start_tenant_backup(
    svc: &BackupServiceImpl,
    request: Request<backup_pb::StartTenantBackupRequest>,
) -> Result<Response<backup_pb::StartTenantBackupResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // Cross-tenant guard FIRST: the body tenant_id must match the verified
    // claim/header. After this passes the body value IS the verified tenant.
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    if tenant_id.is_empty() {
        return Err(crate::runtime::executor_utils::invalid_argument_fields(
            "tenant_id is required",
            [("tenant_id", "must be a non-empty tenant id")],
        ));
    }
    // A shared-table backup is platform-admin only; the refusal comes before
    // any policy read or data access.
    let data_scope = BackupDataScope::from_proto(req.scope)?;
    let privileged = if data_scope.is_shared() {
        shared_scope_privilege("start_tenant_backup")?
    } else {
        false
    };
    // The verified-tenant context carries project/correlation from request
    // metadata. A named policy supplies the fallback object destination promised
    // by the public request contract; explicit request fields still win.
    let mut context = project_scoped_native_service_context(&metadata, &tenant_id);
    let binding = svc.resolve_project_snapshot_for(&context.project_id, data_scope)?;
    context.project_id = binding.project_id.clone();
    let mut object_backend = req.object_backend.trim().to_string();
    let mut object_bucket = req.object_bucket.trim().to_string();
    if !req.policy_name.trim().is_empty() {
        let runtime = svc.require_runtime()?;
        let policy_name = req.policy_name.trim();
        let policy = runtime
            .native_entity_read_for_service(
                "backup",
                &context,
                policy_read_by_name(&tenant_id, &binding.project_id, policy_name),
            )
            .await?
            .first()
            .map(policy_view_from_json)
            .ok_or_else(|| {
                backup_not_found_status(
                    "start_tenant_backup",
                    "backup_policy_not_found",
                    "named backup policy not found",
                )
            })?;
        if object_backend.is_empty() {
            object_backend = policy.object_backend;
        }
        if object_bucket.is_empty() {
            object_bucket = policy.object_bucket;
        }
    }
    // The actual export mechanics live in the shared internal routine so a
    // background driver can fire the SAME backup without an inbound request.
    let response = run_backup(
        svc,
        data_scope,
        privileged,
        &tenant_id,
        &object_backend,
        &object_bucket,
        context,
    )
    .await?;
    Ok(Response::new(response))
}

/// The internal tenant-backup routine that BOTH the `StartTenantBackup` RPC and
/// the leader-elected scheduled-backup driver call. It performs every side
/// effect the RPC has — the SHARED movement-scope validation, fair admission,
/// capability guards, per-table encrypted export, checksummed manifest, journal
/// row, and outbox event — but takes an already-verified `tenant_id` and a
/// prepared [`crate::RequestContext`] instead of request metadata, so a
/// background driver with no inbound request can fire a backup through the SAME
/// mechanism without re-entering the gRPC layer.
///
/// The CALLER owns the cross-tenant body/claim guard: the RPC runs
/// `validate_request_tenant` against request metadata first; the scheduled-backup
/// driver only ever passes a policy's OWN tenant id (read cross-tenant in the
/// leader lane), so no request-scoped identity is smuggled here.
pub(crate) async fn run_tenant_backup(
    svc: &BackupServiceImpl,
    tenant_id: &str,
    req_object_backend: &str,
    req_object_bucket: &str,
    context: crate::RequestContext,
) -> Result<backup_pb::StartTenantBackupResponse, Status> {
    run_backup(
        svc,
        BackupDataScope::Tenant,
        false,
        tenant_id,
        req_object_backend,
        req_object_bucket,
        context,
    )
    .await
}

/// [`run_tenant_backup`] for an explicit data scope. With
/// [`BackupDataScope::Shared`] it exports every row of the project's shared
/// tables instead of `tenant_id`'s rows: `tenant_id` is then only the journal
/// owner (the verified request tenant), the manifest and event carry the
/// shared marker, and `privileged` must be the caller's platform authority
/// ([`shared_scope_privilege`]) — the movement validator refuses an unscoped
/// export without it.
pub(crate) async fn run_backup(
    svc: &BackupServiceImpl,
    data_scope: BackupDataScope,
    privileged: bool,
    tenant_id: &str,
    req_object_backend: &str,
    req_object_bucket: &str,
    context: crate::RequestContext,
) -> Result<backup_pb::StartTenantBackupResponse, Status> {
    let tenant_id = tenant_id.trim().to_string();
    if tenant_id.is_empty() {
        return Err(crate::runtime::executor_utils::invalid_argument_fields(
            "tenant_id is required",
            [("tenant_id", "must be a non-empty tenant id")],
        ));
    }
    let shared = data_scope.is_shared();
    // The tenant the exported rows belong to: the verified tenant, or the
    // reserved shared marker for shared rows (as on shared table rows in
    // derived stores).
    let data_tenant_id = if shared {
        crate::broker::SHARED_TENANT_MARKER.to_string()
    } else {
        tenant_id.clone()
    };

    // SHARED fail-closed movement validator — never a bespoke scope check. A
    // tenant backup always filters by the verified tenant (tenant_filter_present),
    // and is single-tenant (no target), so this fails closed on an unscoped
    // export exactly as the broker startup gate does. A shared backup has no
    // tenant filter, so it passes ONLY with platform privilege.
    let movement = TenantMovementRequest {
        operation: TenantMovementOperation::BackupExport,
        tenant_id: &data_tenant_id,
        target_tenant_id: None,
        tenant_filter_present: !shared,
        privileged_cross_tenant: shared && privileged,
    };
    validate_tenant_movement_scope(&movement)
        .map_err(|err| tenant_movement_policy_status(movement.operation, err))?;

    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "backup",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let binding = svc.resolve_project_snapshot_for(&context.project_id, data_scope)?;
    let mut context = context;
    context.project_id = binding.project_id.clone();
    // Canonical tenant id (and a value that matches the `::text` filter).
    let _ = parse_uuid("tenant_id", &tenant_id)?;
    let (object_backend, object_bucket) =
        resolve_object_target(svc, req_object_backend, req_object_bucket);

    // SHARED enumeration: the same planner PurgeTenant uses. Tenant-owned
    // tables are `targets`; tenant-less tables are REPORTED in `excluded`. A
    // shared backup targets the shared tables and reports every other table.
    let plan = data_scope.plan(&binding.manifest);
    let excluded_count = plan.excluded.len() as i64;

    let backup_id = Uuid::new_v4().to_string();
    let started = Utc::now();
    let object_prefix = format!(
        "backups/{}/{}-{}/",
        if shared {
            SHARED_OBJECT_SEGMENT
        } else {
            tenant_id.as_str()
        },
        started.format("%Y%m%dT%H%M%SZ"),
        &backup_id[..8.min(backup_id.len())]
    );
    let manifest_key = format!("{object_prefix}{MANIFEST_SUFFIX}");

    // Establish one explicit, read-only repeatable-read transaction before the
    // first table query. PostgreSQL fixes this transaction's snapshot on the
    // provenance query below; every table read therefore observes the same MVCC
    // world even though object uploads happen between reads.
    let mut snapshot_tx = binding.pool.begin().await.map_err(|err| {
        backup_internal_status(
            "start_backup_snapshot_begin",
            format!("failed to begin backup snapshot transaction: {err}"),
        )
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *snapshot_tx)
        .await
        .map_err(|err| {
            backup_internal_status(
                "start_backup_snapshot_configure",
                format!("failed to configure repeatable-read backup snapshot: {err}"),
            )
        })?;
    let (postgres_snapshot, snapshot_wal_lsn): (String, String) =
        sqlx::query_as("SELECT txid_current_snapshot()::text, pg_current_wal_lsn()::text")
            .fetch_one(&mut *snapshot_tx)
            .await
            .map_err(|err| {
                backup_internal_status(
                    "start_backup_snapshot_provenance",
                    format!("failed to capture backup snapshot provenance: {err}"),
                )
            })?;

    let row_scope = super::scope::open_row_scope(
        &mut *snapshot_tx,
        (!shared).then_some(tenant_id.as_str()),
        &binding.project_id,
    )
    .await
    .map_err(|err| {
        backup_internal_status(
            "start_backup_snapshot_configure",
            format!("failed to scope the backup snapshot: {err}"),
        )
    })?;

    // The journal identity and immutable object location are durable before the
    // first artifact write. A later crash leaves a RUNNING recovery inventory,
    // never an unindexed prefix whose backend/bucket must be guessed.
    let started_metadata = serde_json::json!({
        "object_backend": object_backend,
        "object_bucket": object_bucket,
        "manifest_key": manifest_key,
        "project_id": binding.project_id,
        "catalog_version": binding.catalog_version,
        "catalog_checksum": binding.catalog_checksum,
        "manifest_catalog_checksum": binding.manifest_checksum,
        "postgres_instance": binding.postgres_instance,
        "snapshot_consistency": "single_postgres_repeatable_read",
        "postgres_snapshot": postgres_snapshot,
        "snapshot_wal_lsn": snapshot_wal_lsn,
        "snapshot_started_at": started.to_rfc3339(),
        "scope": data_scope.tag(),
    });
    journal_run_started(
        runtime,
        &context,
        &backup_id,
        &tenant_id,
        &binding.project_id,
        KIND_BACKUP,
        &object_prefix,
        data_scope.journal_source_tenant(),
        "",
        &started_metadata,
    )
    .await?;

    let mut table_entries: Vec<backup_pb::BackupTableEntry> = Vec::new();
    let mut total_rows: i64 = 0;
    for target in &plan.targets {
        let rel = qualified_relation(&target.schema, &target.table);
        let table = binding
            .manifest
            .tables
            .iter()
            .find(|table| table.schema == target.schema && table.table == target.table)
            .ok_or_else(|| {
                backup_internal_status(
                    "start_backup_project_scope",
                    format!(
                        "purge planner target {}.{} is absent from the active project manifest",
                        target.schema, target.table
                    ),
                )
            })?;
        let project_column = crate::generation::sql::resolve_project_column(table);
        // Compare the tenant column as text so a UUID column and a VARCHAR
        // tenant column both match the bound tenant id (no text-cast trap). A
        // project-isolated table also gets the manifest-derived project
        // predicate; tenant-only tables retain their declared tenant-wide scope.
        // A shared table has no tenant column: every row, project-narrowed.
        let select_sql = if shared {
            shared_table_select_sql(&rel, project_column)
        } else {
            backup_table_select_sql(&rel, &target.tenant_column, project_column)
        };
        super::scope::ensure_table_visible(&mut *snapshot_tx, &rel, &row_scope).await?;
        let mut query = sqlx::query_scalar(&select_sql);
        if !shared {
            query = query.bind(&tenant_id);
        }
        if project_column.is_some() {
            query = query.bind(&binding.project_id);
        }
        let rows: Vec<String> = query.fetch_all(&mut *snapshot_tx).await.map_err(|err| {
            backup_internal_status(
                "start_backup_read_table",
                format!(
                    "backup failed reading {}.{}: {err}",
                    target.schema, target.table
                ),
            )
        })?;
        let row_count = rows.len() as i64;
        total_rows += row_count;
        let jsonl = rows.join("\n");
        // D1: a tenant-data backup must NEVER be written in the clear under a
        // manifest that labels it `encrypted: true`. Use the MANDATORY variant so a
        // keyless deployment fails closed instead of producing a plaintext `.enc`
        // artifact (the base helper passes plaintext through when not fail-closed).
        let ciphertext = runtime
            .encrypt_secret_at_rest_required(&jsonl)
            .map_err(|err| {
                backup_internal_status(
                    "start_backup_encrypt_artifact",
                    format!("backup encryption failed: {err}"),
                )
            })?;
        let bytes = ciphertext.into_bytes();
        let checksum = sha256_hex(&bytes);
        let object_key = format!(
            "{object_prefix}{}.{}.jsonl.enc",
            target.schema, target.table
        );
        let put_req = crate::runtime::core::setup_data::object_request_json(
            "put",
            &object_bucket,
            &object_key,
            "application/octet-stream",
        );
        runtime
            .put_object_stream_backend_target_for_project(
                &object_backend,
                None,
                &context.project_id,
                &put_req,
                backup_artifact_stream(bytes),
            )
            .await?;
        table_entries.push(backup_pb::BackupTableEntry {
            schema: target.schema.clone(),
            table: target.table.clone(),
            tenant_column: target.tenant_column.clone(),
            object_key,
            row_count,
            checksum_sha256: checksum,
        });
    }
    snapshot_tx.commit().await.map_err(|err| {
        backup_internal_status(
            "start_backup_snapshot_commit",
            format!("failed to close backup snapshot transaction: {err}"),
        )
    })?;
    let snapshot_read_completed = Utc::now();

    let excluded: Vec<backup_pb::BackupExcludedTable> = plan
        .excluded
        .iter()
        .map(|e| backup_pb::BackupExcludedTable {
            schema: e.schema.clone(),
            table: e.table.clone(),
            reason: e.reason.clone(),
        })
        .collect();

    // Checksummed run manifest (plaintext: schema/table names + ciphertext
    // checksums, no row data). Excluded tables are recorded here so an
    // operator sees exactly what the backup does NOT cover — never a silent
    // skip.
    let manifest_value = serde_json::json!({
        "backup_id": backup_id,
        "tenant_id": data_tenant_id,
        "scope": data_scope.tag(),
        "created_at": started.to_rfc3339(),
        "object_prefix": object_prefix,
        "object_backend": object_backend,
        "object_bucket": object_bucket,
        "manifest_key": manifest_key,
        "project_id": binding.project_id,
        "catalog_version": binding.catalog_version,
        "catalog_checksum": binding.catalog_checksum,
        "manifest_catalog_checksum": binding.manifest_checksum,
        "postgres_instance": binding.postgres_instance,
        "snapshot_consistency": "single_postgres_repeatable_read",
        "postgres_snapshot": postgres_snapshot,
        "snapshot_wal_lsn": snapshot_wal_lsn,
        "snapshot_started_at": started.to_rfc3339(),
        "snapshot_read_completed_at": snapshot_read_completed.to_rfc3339(),
        "encrypted": true,
        "fk_ordered": plan.fk_ordered,
        "tables": table_entries.iter().map(|t| serde_json::json!({
            "schema": t.schema,
            "table": t.table,
            "tenant_column": t.tenant_column,
            "project_column": binding.manifest.tables.iter()
                .find(|table| table.schema == t.schema && table.table == t.table)
                .and_then(crate::generation::sql::resolve_project_column)
                .unwrap_or_default(),
            "object_key": t.object_key,
            "row_count": t.row_count,
            "checksum_sha256": t.checksum_sha256,
        })).collect::<Vec<_>>(),
        "excluded": excluded.iter().map(|e| serde_json::json!({
            "schema": e.schema,
            "table": e.table,
            "reason": e.reason,
        })).collect::<Vec<_>>(),
    });
    let manifest_bytes = serde_json::to_vec(&manifest_value).map_err(|err| {
        backup_internal_status(
            "start_backup_serialize_manifest",
            format!("backup manifest serialize failed: {err}"),
        )
    })?;
    let manifest_checksum = sha256_hex(&manifest_bytes);
    let manifest_put = crate::runtime::core::setup_data::object_request_json(
        "put",
        &object_bucket,
        &manifest_key,
        "application/json",
    );
    runtime
        .put_object_stream_backend_target_for_project(
            &object_backend,
            None,
            &context.project_id,
            &manifest_put,
            backup_artifact_stream(manifest_bytes),
        )
        .await?;

    let table_count = table_entries.len() as i64;
    let completed_metadata = serde_json::json!({
        "object_backend": object_backend,
        "object_bucket": object_bucket,
        "manifest_key": manifest_key,
        "project_id": binding.project_id,
        "catalog_version": binding.catalog_version,
        "catalog_checksum": binding.catalog_checksum,
        "manifest_catalog_checksum": binding.manifest_checksum,
        "postgres_instance": binding.postgres_instance,
        "snapshot_consistency": "single_postgres_repeatable_read",
        "postgres_snapshot": postgres_snapshot,
        "snapshot_wal_lsn": snapshot_wal_lsn,
        "snapshot_started_at": started.to_rfc3339(),
        "snapshot_read_completed_at": snapshot_read_completed.to_rfc3339(),
        "scope": data_scope.tag(),
    });
    journal_run(
        runtime,
        &context,
        &backup_id,
        &tenant_id,
        &binding.project_id,
        KIND_BACKUP,
        &object_prefix,
        &manifest_checksum,
        table_count,
        total_rows,
        excluded_count,
        data_scope.journal_source_tenant(),
        "",
        &completed_metadata,
    )
    .await?;

    // A shared backup's event carries the shared marker as its tenant, like
    // shared table rows; the journal owner is named alongside.
    emit_event(
        svc,
        TOPIC_BACKUP_COMPLETED,
        &data_tenant_id,
        &data_tenant_id,
        &context.project_id,
        &backup_id,
        serde_json::json!({
            "backup_id": backup_id,
            "tenant_id": data_tenant_id,
            "journal_tenant_id": tenant_id,
            "scope": data_scope.tag(),
            "project_id": binding.project_id,
            "object_prefix": object_prefix,
            "manifest_checksum": manifest_checksum,
            "table_count": table_count,
            "total_rows": total_rows,
            "excluded_count": excluded_count,
        }),
    )
    .await;

    Ok(backup_pb::StartTenantBackupResponse {
        backup_id,
        object_prefix,
        manifest_checksum,
        table_count: table_count as i32,
        total_rows,
        excluded_count: excluded_count as i32,
        tables: table_entries,
        excluded,
        message: if shared {
            "shared tables backup completed".to_string()
        } else {
            "tenant backup completed".to_string()
        },
        error: None,
    })
}
