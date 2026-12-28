//! The six `WorkflowService` RPCs as free functions taking `&WorkflowServiceImpl`.
//! `mod.rs`'s `#[tonic::async_trait] impl WorkflowService` delegates one line each
//! into here. Tenant identity always comes from the VERIFIED claim (never the
//! request body); state is durable; every mutation and its outbox event commit in
//! ONE transaction (16.3.3).

use chrono::Utc;
use sqlx::Row;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::udb::core::workflow::services::v1 as workflow_pb;
use crate::runtime::canonical_store::system_store::{CompensationStatus, SagaStatus, SagaStore};
use crate::runtime::channels::OperationChannel;
use crate::runtime::saga::{self, SagaKind};

use super::super::native_helpers::{
    admit_on as native_admit_on, metadata_project_id, native_next_page_token_for_total,
    native_offset_page_window, non_empty_json, parse_uuid, validate_request_scope,
};
use super::WorkflowServiceImpl;
use super::config::{
    MAX_COMPENSATIONS_BYTES, MAX_PAYLOAD_BYTES, SIGNALS_KEY, STATUS_CANCELLED, STATUS_COMPENSATED,
    STATUS_COMPENSATING, TOPIC_CANCELLED, TOPIC_FAILED, TOPIC_SIGNALED, TOPIC_STARTED,
};
use super::errors::{
    workflow_ack_rejected_status, workflow_cancel_terminal_status, workflow_internal_status,
    workflow_not_found_status, workflow_required_field, workflow_signal_compensating_status,
    workflow_signal_terminal_status, workflow_size_field,
};
use super::events::insert_rpc_outbox;
use super::model::{
    clamp_total_steps, is_terminal_status, non_empty_json_array, workflow_from_row, workflow_model,
    workflow_status_filter_to_db,
};
use super::store::{workflow_project_bind, workflow_scope_predicate, workflow_select_projection};
use super::tick::{
    StepAckDecision, advance_event_topic, awaiting_ack_step, set_awaiting_ack_step, signal_resumes,
    step_ack_decision,
};

/// Resolve Workflow project authority claim/header first, falling back to the
/// StartWorkflow body only when metadata carries no project. The shared binder
/// validates the UUID representation before any SQL is constructed.
fn resolved_workflow_project_scope(
    metadata: &MetadataMap,
    request_project_id: &str,
) -> Result<String, Status> {
    let project_id = metadata_project_id(metadata)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| request_project_id.trim().to_string());
    workflow_project_bind(&project_id)
}

/// The recovery worker runs a workflow's compensations with the broker's own
/// credentials. For a caller confined to one tenant every step the broker itself
/// can execute must therefore provably stay in that tenant: only an object under
/// the tenant's own key prefix does. Steps of other names are the application's
/// own and never reach a backend.
pub(super) fn check_compensation_targets(
    compensations: &str,
    tenant_id: &str,
) -> Result<(), Status> {
    if crate::runtime::service::method_security::confined_tenant().is_none() {
        return Ok(());
    }
    let steps = match serde_json::from_str::<serde_json::Value>(compensations) {
        Ok(serde_json::Value::Array(steps)) => steps,
        _ => {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "compensations must be a JSON array",
                [("compensations", "must be a JSON array of steps")],
            ));
        }
    };
    let prefix = format!("__udb_t/{}/", tenant_id.trim());
    for (index, step) in steps.iter().enumerate() {
        let backend = step
            .get("backend")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let Some(kind) =
            crate::backend::BackendKind::from_token(&backend.trim().to_ascii_lowercase())
        else {
            continue;
        };
        let own_object = matches!(
            kind,
            crate::backend::BackendKind::S3 | crate::backend::BackendKind::Minio
        ) && crate::runtime::saga_compensators::object_key_of_step(step)
            .is_some_and(|key| key.starts_with(&prefix));
        if !own_object {
            return Err(crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "start_workflow",
                "compensation_outside_tenant",
                format!(
                    "compensations[{index}] runs on {backend} with the broker's credentials and is \
                     not provably inside the tenant; use an object key under {prefix}, or compensate \
                     in your own worker"
                ),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn start_workflow(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::StartWorkflowRequest>,
) -> Result<Response<workflow_pb::StartWorkflowResponse>, Status> {
    let metadata = request.metadata().clone();
    let mut req = request.into_inner();
    validate_request_scope(&metadata, &req.tenant_id, &req.project_id)?;
    req.project_id = resolved_workflow_project_scope(&metadata, &req.project_id)?;
    if req.workflow_type.trim().is_empty() {
        return Err(workflow_required_field(
            "workflow_type",
            "must be a non-empty workflow type",
            "workflow_type is required",
        ));
    }
    if req.payload.len() > MAX_PAYLOAD_BYTES {
        return Err(workflow_size_field(
            "payload",
            MAX_PAYLOAD_BYTES,
            format!("payload exceeds {MAX_PAYLOAD_BYTES} bytes"),
        ));
    }
    if req.compensations.len() > MAX_COMPENSATIONS_BYTES {
        return Err(workflow_size_field(
            "compensations",
            MAX_COMPENSATIONS_BYTES,
            format!("compensations exceed {MAX_COMPENSATIONS_BYTES} bytes"),
        ));
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Admin,
        &req.tenant_id,
        Some(&req.project_id),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();
    let workflow_id = Uuid::new_v4().to_string();
    let total_steps = clamp_total_steps(req.total_steps);
    let payload = non_empty_json(&req.payload);
    let compensations = non_empty_json_array(&req.compensations);
    check_compensation_targets(&compensations, &tenant_id)?;
    let correlation_id = if req.correlation_id.trim().is_empty() {
        workflow_id.clone()
    } else {
        req.correlation_id.trim().to_string()
    };

    // REUSE the saga engine: record a durable saga (Pending) carrying this
    // workflow's reverse-order compensations so the EXISTING recovery worker can
    // compensate it on cancel. Best-effort — a slim deployment with no canonical
    // store still gets a durable workflow row (empty saga link).
    let saga_id = if let Some(store) = svc.system_stores() {
        let comps: serde_json::Value =
            serde_json::from_str(&compensations).unwrap_or_else(|_| serde_json::json!([]));
        match saga::start_workflow_saga(
            store.as_ref(),
            SagaKind::Workflow,
            &tenant_id,
            &correlation_id,
            req.workflow_type.trim(),
            comps,
        )
        .await
        {
            Ok(id) => id.to_string(),
            Err(err) => {
                tracing::warn!(error = %err, "workflow saga record failed; continuing without compensation linkage");
                String::new()
            }
        }
    } else {
        String::new()
    };

    // 16.3.3 — the instance INSERT and its `started` outbox event commit in ONE
    // transaction: no dual-write window where a durable workflow exists without
    // its event (or vice versa). The saga record above is cross-store and cannot
    // join this PG transaction; on any failure past it, the orphan saga is
    // settled terminal so the recovery queue never carries a saga whose
    // workflow row never became durable.
    let mut tx = crate::runtime::system_scope::tenant(pool, &tenant_id)
        .begin()
        .await
        .map_err(|err| {
            workflow_internal_status(
                "start_workflow_begin",
                format!("start workflow begin failed: {err}"),
            )
        })?;
    if let Err(err) = sqlx::query(&format!(
        "INSERT INTO {rel} \
           ({workflow_id}, {tenant_id}, {project_id}, {workflow_type}, {status}, \
            {current_step}, {total_steps}, {payload}, {compensations}, {correlation_id}, \
            {saga_id}, {next_run_at}, {last_transition_at}) \
         VALUES ($1::UUID, $2::UUID, NULLIF($3, ''), $4, 'RUNNING', \
            0, $5, $6::JSONB, $7::JSONB, NULLIF($8, ''), \
            NULLIF($9, '')::UUID, NOW(), NOW())",
        workflow_id = m.q("workflow_id"),
        tenant_id = m.q("tenant_id"),
        project_id = m.q("project_id"),
        workflow_type = m.q("workflow_type"),
        status = m.q("status"),
        current_step = m.q("current_step"),
        total_steps = m.q("total_steps"),
        payload = m.q("payload"),
        compensations = m.q("compensations"),
        correlation_id = m.q("correlation_id"),
        saga_id = m.q("saga_id"),
        next_run_at = m.q("next_run_at"),
        last_transition_at = m.q("last_transition_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&req.project_id)
    .bind(req.workflow_type.trim())
    .bind(total_steps)
    .bind(&payload)
    .bind(&compensations)
    .bind(&correlation_id)
    .bind(&saga_id)
    .execute(&mut *tx)
    .await
    {
        svc.settle_orphan_saga(&saga_id).await;
        return Err(workflow_internal_status(
            "start_workflow",
            format!("start workflow failed: {err}"),
        ));
    }

    if let Err(status) = insert_rpc_outbox(
        &mut tx,
        svc.outbox_relation.as_deref(),
        TOPIC_STARTED,
        &tenant_id, // partition key = tenant_id (proto method_event_contract)
        &tenant_id,
        &req.project_id,
        &correlation_id,
        "started",
        &workflow_id,
        "start_workflow",
        serde_json::json!({
            "workflow_id": workflow_id.clone(),
            "tenant_id": tenant_id.clone(),
            "project_id": req.project_id.clone(),
            "workflow_type": req.workflow_type.clone(),
            "total_steps": total_steps,
            "saga_id": saga_id.clone(),
        }),
    )
    .await
    {
        svc.settle_orphan_saga(&saga_id).await;
        return Err(status);
    }

    if let Err(err) = tx.commit().await {
        svc.settle_orphan_saga(&saga_id).await;
        return Err(workflow_internal_status(
            "start_workflow_commit",
            format!("start workflow commit failed: {err}"),
        ));
    }

    Ok(Response::new(workflow_pb::StartWorkflowResponse {
        workflow_id,
        message: "workflow started".to_string(),
        error: None,
    }))
}

pub(crate) async fn get_workflow(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::GetWorkflowRequest>,
) -> Result<Response<workflow_pb::GetWorkflowResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // 16.3.1 — GetWorkflowRequest carries no project field (proto verified), so
    // the project scope is resolved from request metadata / the verified claim
    // and bound into both the scope validation and the row predicate.
    validate_request_scope(&metadata, &req.tenant_id, "")?;
    let project_id = resolved_workflow_project_scope(&metadata, "")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Read,
        &req.tenant_id,
        (!project_id.is_empty()).then_some(project_id.as_str()),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let workflow_id = parse_uuid("workflow_id", &req.workflow_id)?.to_string();
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();
    let projection = workflow_select_projection(&m);
    let row = sqlx::query(&format!(
        "SELECT {projection} FROM {rel} \
         WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
        workflow_id = m.q("workflow_id"),
        scope = workflow_scope_predicate(&m, "$2", "$3"),
        deleted = m.q("deleted_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&project_id)
    .fetch_optional(crate::runtime::system_scope::tenant(pool, &tenant_id))
    .await
    .map_err(|err| {
        workflow_internal_status("get_workflow", format!("get workflow failed: {err}"))
    })?;
    let workflow = row
        .as_ref()
        .map(workflow_from_row)
        .transpose()?
        .ok_or_else(|| workflow_not_found_status("get_workflow"))?;
    Ok(Response::new(workflow_pb::GetWorkflowResponse {
        workflow: Some(workflow),
        error: None,
    }))
}

pub(crate) async fn list_workflows(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::ListWorkflowsRequest>,
) -> Result<Response<workflow_pb::ListWorkflowsResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // 16.3.1 — ListWorkflowsRequest carries no project field (proto verified);
    // resolve the project scope from metadata / the verified claim.
    validate_request_scope(&metadata, &req.tenant_id, "")?;
    let project_id = resolved_workflow_project_scope(&metadata, "")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Read,
        &req.tenant_id,
        (!project_id.is_empty()).then_some(project_id.as_str()),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let status_filter = workflow_status_filter_to_db(&req.status)?;
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();
    let projection = workflow_select_projection(&m);
    let page_window = native_offset_page_window(req.page, req.page_size, &req.page_token, 50);
    let where_clause = format!(
        "WHERE {scope} AND {deleted} IS NULL AND ($2 = '' OR {status} = $2)",
        scope = workflow_scope_predicate(&m, "$1", "$3"),
        deleted = m.q("deleted_at"),
        status = m.q("status"),
    );
    let total: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {rel} {where_clause}"))
        .bind(&tenant_id)
        .bind(&status_filter)
        .bind(&project_id)
        .fetch_one(crate::runtime::system_scope::tenant(pool, &tenant_id))
        .await
        .map_err(|err| {
            workflow_internal_status(
                "list_workflows_count",
                format!("count workflows failed: {err}"),
            )
        })?;
    let rows = sqlx::query(&format!(
        "SELECT {projection} FROM {rel} {where_clause} \
         ORDER BY {next_run_at} DESC NULLS LAST, {workflow_id} LIMIT $4 OFFSET $5",
        next_run_at = m.q("next_run_at"),
        workflow_id = m.q("workflow_id"),
    ))
    .bind(&tenant_id)
    .bind(&status_filter)
    .bind(&project_id)
    .bind(page_window.limit_i64())
    .bind(page_window.offset_i64())
    .fetch_all(crate::runtime::system_scope::tenant(pool, &tenant_id))
    .await
    .map_err(|err| {
        workflow_internal_status("list_workflows", format!("list workflows failed: {err}"))
    })?;
    let mut workflows = Vec::with_capacity(rows.len());
    for row in &rows {
        workflows.push(workflow_from_row(row)?);
    }
    Ok(Response::new(workflow_pb::ListWorkflowsResponse {
        workflows,
        total_count: total as i32,
        error: None,
        next_page_token: native_next_page_token_for_total(
            page_window.offset,
            page_window.limit,
            total,
        ),
    }))
}

pub(crate) async fn cancel_workflow(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::CancelWorkflowRequest>,
) -> Result<Response<workflow_pb::CancelWorkflowResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // 16.3.1 — CancelWorkflowRequest carries no project field (proto verified);
    // resolve the project scope from metadata / the verified claim and bind it
    // into both queries so a project-scoped caller cannot cancel across projects.
    validate_request_scope(&metadata, &req.tenant_id, "")?;
    let project_id = resolved_workflow_project_scope(&metadata, "")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Admin,
        &req.tenant_id,
        (!project_id.is_empty()).then_some(project_id.as_str()),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let workflow_id = parse_uuid("workflow_id", &req.workflow_id)?.to_string();
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();

    // Load current status, linked saga, and the durable event project. The
    // latter preserves project lineage for intentional tenant-wide operators.
    let row = sqlx::query(&format!(
        "SELECT {status} AS status, COALESCE({saga_id}::TEXT, '') AS saga_id, \
            COALESCE({project_id_column}::TEXT, '') AS project_id \
         FROM {rel} \
         WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
        status = m.q("status"),
        saga_id = m.q("saga_id"),
        project_id_column = m.q("project_id"),
        workflow_id = m.q("workflow_id"),
        scope = workflow_scope_predicate(&m, "$2", "$3"),
        deleted = m.q("deleted_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&project_id)
    .fetch_optional(crate::runtime::system_scope::tenant(pool, &tenant_id))
    .await
    .map_err(|err| {
        workflow_internal_status(
            "cancel_workflow_load",
            format!("cancel workflow load failed: {err}"),
        )
    })?
    .ok_or_else(|| workflow_not_found_status("cancel_workflow"))?;
    let status: String = row.try_get("status").map_err(|e| {
        workflow_internal_status("cancel_workflow_decode", format!("decode status: {e}"))
    })?;
    let saga_id: String = row.try_get("saga_id").map_err(|e| {
        workflow_internal_status("cancel_workflow_decode", format!("decode saga_id: {e}"))
    })?;
    let event_project_id: String = row.try_get("project_id").map_err(|e| {
        workflow_internal_status("cancel_workflow_decode", format!("decode project_id: {e}"))
    })?;

    // Already compensating: the tick's compensation driver already owns the
    // reverse-order undo. Short-circuit as an idempotent no-op — a second cancel
    // must NOT re-run the saga handoff or emit a duplicate `cancelled` event, and
    // must never revert the in-flight compensation.
    if status == STATUS_COMPENSATING {
        return Ok(Response::new(workflow_pb::CancelWorkflowResponse {
            message: "workflow compensation already in progress".to_string(),
            error: None,
        }));
    }

    // Already terminal: COMPLETED/FAILED cannot be cancelled; an
    // already-cancelled/compensated workflow is an idempotent no-op.
    if is_terminal_status(&status) {
        return match status.as_str() {
            STATUS_CANCELLED | STATUS_COMPENSATED => {
                Ok(Response::new(workflow_pb::CancelWorkflowResponse {
                    message: "workflow already cancelled".to_string(),
                    error: None,
                }))
            }
            _ => Err(workflow_cancel_terminal_status()),
        };
    }

    // Keep marking the linked saga (its ROW lifecycle stays with the saga
    // engine: Indeterminate makes the SagaRecoveryWorker settle the saga
    // record). The INSTANCE moves to COMPENSATING and its terminal state is
    // owned by the workflow tick's compensation driver (16.3.2), which emits
    // the reverse-order `compensate.step` events and settles COMPENSATED.
    // With no linked saga there is nothing recorded to undo, so the instance
    // goes straight to CANCELLED.
    let mut new_status = STATUS_CANCELLED;
    if !saga_id.is_empty()
        && let Some(store) = svc.system_stores()
        && let Ok(saga_uuid) = saga_id.parse::<Uuid>()
    {
        match SagaStore::update_saga_status(
            store.as_ref(),
            saga_uuid,
            SagaStatus::Indeterminate,
            CompensationStatus::None,
        )
        .await
        {
            Ok(()) => new_status = STATUS_COMPENSATING,
            Err(err) => {
                tracing::warn!(error = %err, saga_id, "workflow cancel: saga handoff failed; marking cancelled");
            }
        }
    }

    // 16.3.3 — the status flip and its outbox event commit in ONE transaction
    // (no dual-write window between the durable state and the event stream).
    let mut tx = crate::runtime::system_scope::tenant(pool, &tenant_id)
        .begin()
        .await
        .map_err(|err| {
            workflow_internal_status(
                "cancel_workflow_begin",
                format!("cancel workflow begin failed: {err}"),
            )
        })?;
    sqlx::query(&format!(
        "UPDATE {rel} SET {status} = $4, {next_run_at} = NULL, {last_error} = $5, \
            {last_transition_at} = NOW() \
         WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
        status = m.q("status"),
        next_run_at = m.q("next_run_at"),
        last_error = m.q("last_error"),
        last_transition_at = m.q("last_transition_at"),
        workflow_id = m.q("workflow_id"),
        scope = workflow_scope_predicate(&m, "$2", "$3"),
        deleted = m.q("deleted_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&project_id)
    .bind(new_status)
    .bind(req.reason.trim())
    .execute(&mut *tx)
    .await
    .map_err(|err| {
        workflow_internal_status("cancel_workflow", format!("cancel workflow failed: {err}"))
    })?;

    insert_rpc_outbox(
        &mut tx,
        svc.outbox_relation.as_deref(),
        TOPIC_CANCELLED,
        &workflow_id, // partition key = workflow_id (proto method_event_contract)
        &tenant_id,
        &event_project_id,
        &workflow_id,
        "cancelled",
        &workflow_id,
        "cancel_workflow",
        serde_json::json!({
            "workflow_id": workflow_id.clone(),
            "tenant_id": tenant_id.clone(),
            "project_id": event_project_id.clone(),
            "status": new_status,
            "saga_id": saga_id.clone(),
            "reason": req.reason.clone(),
        }),
    )
    .await?;
    tx.commit().await.map_err(|err| {
        workflow_internal_status(
            "cancel_workflow_commit",
            format!("cancel workflow commit failed: {err}"),
        )
    })?;

    Ok(Response::new(workflow_pb::CancelWorkflowResponse {
        message: "workflow cancellation requested".to_string(),
        error: None,
    }))
}

pub(crate) async fn signal_workflow(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::SignalWorkflowRequest>,
) -> Result<Response<workflow_pb::SignalWorkflowResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // 16.3.1 — SignalWorkflowRequest carries no project field (proto verified);
    // resolve the project scope from metadata / the verified claim and bind it
    // into both queries so a project-scoped caller cannot signal across projects.
    validate_request_scope(&metadata, &req.tenant_id, "")?;
    let project_id = resolved_workflow_project_scope(&metadata, "")?;
    if req.signal_name.trim().is_empty() {
        return Err(workflow_required_field(
            "signal_name",
            "must be a non-empty workflow signal name",
            "signal_name is required",
        ));
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Admin,
        &req.tenant_id,
        (!project_id.is_empty()).then_some(project_id.as_str()),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let workflow_id = parse_uuid("workflow_id", &req.workflow_id)?.to_string();
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();

    // H8 — the load, the append, and the writeback run in ONE transaction with the
    // instance row locked `FOR UPDATE`, so concurrent signals SERIALIZE on the row:
    // a second signal blocks until the first commits, then reads the already-
    // appended payload and appends its own — no lost signal. Reading unlocked from
    // the pool and writing the whole JSON back in a separate tx is last-write-wins
    // and drops one of two concurrent signals.
    let mut tx = crate::runtime::system_scope::tenant(pool, &tenant_id)
        .begin()
        .await
        .map_err(|err| {
            workflow_internal_status(
                "signal_workflow_begin",
                format!("signal workflow begin failed: {err}"),
            )
        })?;
    let row = sqlx::query(&format!(
        "SELECT {status} AS status, COALESCE({payload}::TEXT, '') AS payload, \
            COALESCE({pending_signal}, '') AS pending_signal, \
            COALESCE({project_id_column}::TEXT, '') AS project_id \
         FROM {rel} \
         WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL \
         FOR UPDATE",
        status = m.q("status"),
        payload = m.q("payload"),
        pending_signal = m.q("pending_signal"),
        project_id_column = m.q("project_id"),
        workflow_id = m.q("workflow_id"),
        scope = workflow_scope_predicate(&m, "$2", "$3"),
        deleted = m.q("deleted_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&project_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|err| {
        workflow_internal_status(
            "signal_workflow_load",
            format!("signal workflow load failed: {err}"),
        )
    })?
    .ok_or_else(|| workflow_not_found_status("signal_workflow"))?;
    let status: String = row.try_get("status").map_err(|e| {
        workflow_internal_status("signal_workflow_decode", format!("decode status: {e}"))
    })?;
    let payload_text: String = row.try_get("payload").map_err(|e| {
        workflow_internal_status("signal_workflow_decode", format!("decode payload: {e}"))
    })?;
    let pending_signal: String = row.try_get("pending_signal").map_err(|e| {
        workflow_internal_status(
            "signal_workflow_decode",
            format!("decode pending_signal: {e}"),
        )
    })?;
    let event_project_id: String = row.try_get("project_id").map_err(|e| {
        workflow_internal_status("signal_workflow_decode", format!("decode project_id: {e}"))
    })?;
    // H7 — a COMPENSATING instance is non-signalable: a signal must never revert
    // it to RUNNING and abandon the in-flight compensation.
    if status == STATUS_COMPENSATING {
        return Err(workflow_signal_compensating_status());
    }
    if is_terminal_status(&status) {
        return Err(workflow_signal_terminal_status());
    }

    // Durably record the delivered signal in the payload's `signals` log.
    let mut payload_json: serde_json::Value =
        serde_json::from_str(&payload_text).unwrap_or_else(|_| serde_json::json!({}));
    if !payload_json.is_object() {
        payload_json = serde_json::json!({});
    }
    let signal_payload: serde_json::Value = serde_json::from_str(req.signal_payload.trim())
        .unwrap_or_else(|_| serde_json::Value::String(req.signal_payload.clone()));
    let entry = serde_json::json!({
        "name": req.signal_name.trim(),
        "payload": signal_payload,
        "delivered_at": Utc::now().to_rfc3339(),
    });
    if let Some(obj) = payload_json.as_object_mut() {
        obj.entry(SIGNALS_KEY)
            .or_insert_with(|| serde_json::json!([]));
        if let Some(arr) = obj.get_mut(SIGNALS_KEY).and_then(|v| v.as_array_mut()) {
            arr.push(entry);
        }
    }
    let updated_payload = payload_json.to_string();

    // H9 — a step parked in WAITING_SIGNAL resumes ONLY when the delivered signal
    // matches the exact signal it is waiting for (`pending_signal`); an unrelated
    // signal is recorded but the step keeps waiting. A RUNNING instance is simply
    // nudged forward. Either way the writeback and its outbox event commit in the
    // SAME transaction as the locked read above (16.3.3 — no dual-write window).
    let resume = signal_resumes(&status, &pending_signal, &req.signal_name);
    let update_sql = if resume {
        format!(
            "UPDATE {rel} SET {status} = 'RUNNING', {pending_signal} = NULL, \
                {payload} = $4::JSONB, {next_run_at} = NOW(), {last_transition_at} = NOW() \
             WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
            status = m.q("status"),
            pending_signal = m.q("pending_signal"),
            payload = m.q("payload"),
            next_run_at = m.q("next_run_at"),
            last_transition_at = m.q("last_transition_at"),
            workflow_id = m.q("workflow_id"),
            scope = workflow_scope_predicate(&m, "$2", "$3"),
            deleted = m.q("deleted_at"),
        )
    } else {
        // Still waiting for a different signal: record the delivery only, keep the
        // WAITING_SIGNAL status and its pending_signal, and DO NOT arm next_run_at.
        format!(
            "UPDATE {rel} SET {payload} = $4::JSONB, {last_transition_at} = NOW() \
             WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
            payload = m.q("payload"),
            last_transition_at = m.q("last_transition_at"),
            workflow_id = m.q("workflow_id"),
            scope = workflow_scope_predicate(&m, "$2", "$3"),
            deleted = m.q("deleted_at"),
        )
    };
    sqlx::query(&update_sql)
        .bind(&workflow_id)
        .bind(&tenant_id)
        .bind(&project_id)
        .bind(&updated_payload)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            workflow_internal_status("signal_workflow", format!("signal workflow failed: {err}"))
        })?;

    insert_rpc_outbox(
        &mut tx,
        svc.outbox_relation.as_deref(),
        TOPIC_SIGNALED,
        &workflow_id, // partition key = workflow_id (proto method_event_contract)
        &tenant_id,
        &event_project_id,
        &workflow_id,
        "signaled",
        &workflow_id,
        "signal_workflow",
        serde_json::json!({
            "workflow_id": workflow_id.clone(),
            "tenant_id": tenant_id.clone(),
            "project_id": event_project_id.clone(),
            "signal_name": req.signal_name.clone(),
        }),
    )
    .await?;
    tx.commit().await.map_err(|err| {
        workflow_internal_status(
            "signal_workflow_commit",
            format!("signal workflow commit failed: {err}"),
        )
    })?;

    Ok(Response::new(workflow_pb::SignalWorkflowResponse {
        message: "signal delivered".to_string(),
        error: None,
    }))
}

/// `AckWorkflowStep` — the ONLY way a dispatched step completes. Locks the
/// instance row, verifies the ack is for the step in flight
/// ([`step_ack_decision`]), then — in ONE transaction with its outbox event —
/// either advances (`step.advanced`, re-arming the tick to dispatch the next
/// step), completes (`completed`, terminal), or fails the workflow through the
/// same FAILED/COMPENSATING path as a step timeout (`failed`). Tenant and
/// project scope come from the verified claim, exactly like `SignalWorkflow`.
pub(crate) async fn ack_workflow_step(
    svc: &WorkflowServiceImpl,
    request: Request<workflow_pb::AckWorkflowStepRequest>,
) -> Result<Response<workflow_pb::AckWorkflowStepResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    validate_request_scope(&metadata, &req.tenant_id, "")?;
    let project_id = resolved_workflow_project_scope(&metadata, "")?;
    let succeeded = match workflow_pb::WorkflowStepOutcome::try_from(req.outcome) {
        Ok(workflow_pb::WorkflowStepOutcome::Succeeded) => true,
        Ok(workflow_pb::WorkflowStepOutcome::Failed) => false,
        _ => {
            return Err(workflow_required_field(
                "outcome",
                "must be WORKFLOW_STEP_OUTCOME_SUCCEEDED or WORKFLOW_STEP_OUTCOME_FAILED",
                "outcome is required",
            ));
        }
    };
    if req.step_index < 0 {
        return Err(workflow_required_field(
            "step_index",
            "must be the non-negative index of the dispatched step",
            "step_index must be non-negative",
        ));
    }
    if req.output.len() > MAX_PAYLOAD_BYTES {
        return Err(workflow_size_field(
            "output",
            MAX_PAYLOAD_BYTES,
            format!("output exceeds {MAX_PAYLOAD_BYTES} bytes"),
        ));
    }
    if req.error_message.len() > MAX_PAYLOAD_BYTES {
        return Err(workflow_size_field(
            "error_message",
            MAX_PAYLOAD_BYTES,
            format!("error_message exceeds {MAX_PAYLOAD_BYTES} bytes"),
        ));
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "workflow",
        OperationChannel::Admin,
        &req.tenant_id,
        (!project_id.is_empty()).then_some(project_id.as_str()),
    )
    .await?;
    let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?.to_string();
    let workflow_id = parse_uuid("workflow_id", &req.workflow_id)?.to_string();
    let pool = svc.require_pool()?;
    let m = workflow_model();
    let rel = m.relation.clone();

    // Lock the row so a concurrent ack / signal / cancel / tick serializes on it
    // and two acks for the same step can never both advance.
    let mut tx = crate::runtime::system_scope::tenant(pool, &tenant_id)
        .begin()
        .await
        .map_err(|err| {
            workflow_internal_status(
                "ack_workflow_step_begin",
                format!("ack workflow step begin failed: {err}"),
            )
        })?;
    let row = sqlx::query(&format!(
        "SELECT {status} AS status, COALESCE({payload}::TEXT, '') AS payload, \
            COALESCE({project_id_column}::TEXT, '') AS project_id, \
            {workflow_type} AS workflow_type, COALESCE({saga_id}::TEXT, '') AS saga_id, \
            {current_step} AS current_step, {total_steps} AS total_steps \
         FROM {rel} \
         WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL \
         FOR UPDATE",
        status = m.q("status"),
        payload = m.q("payload"),
        project_id_column = m.q("project_id"),
        workflow_type = m.q("workflow_type"),
        saga_id = m.q("saga_id"),
        current_step = m.q("current_step"),
        total_steps = m.q("total_steps"),
        workflow_id = m.q("workflow_id"),
        scope = workflow_scope_predicate(&m, "$2", "$3"),
        deleted = m.q("deleted_at"),
    ))
    .bind(&workflow_id)
    .bind(&tenant_id)
    .bind(&project_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|err| {
        workflow_internal_status(
            "ack_workflow_step_load",
            format!("ack workflow step load failed: {err}"),
        )
    })?
    .ok_or_else(|| workflow_not_found_status("ack_workflow_step"))?;
    let decode = |col: &str| -> Result<String, Status> {
        row.try_get::<String, _>(col).map_err(|e| {
            workflow_internal_status("ack_workflow_step_decode", format!("decode {col}: {e}"))
        })
    };
    let status = decode("status")?;
    let payload_text = decode("payload")?;
    let event_project_id = decode("project_id")?;
    let workflow_type = decode("workflow_type")?;
    let saga_id = decode("saga_id")?;
    let current_step: i32 = row.try_get("current_step").map_err(|e| {
        workflow_internal_status(
            "ack_workflow_step_decode",
            format!("decode current_step: {e}"),
        )
    })?;
    let total_steps: i32 = row.try_get("total_steps").map_err(|e| {
        workflow_internal_status(
            "ack_workflow_step_decode",
            format!("decode total_steps: {e}"),
        )
    })?;

    let mut payload_json: serde_json::Value =
        serde_json::from_str(&payload_text).unwrap_or_else(|_| serde_json::json!({}));
    if !payload_json.is_object() {
        payload_json = serde_json::json!({});
    }
    let decision = step_ack_decision(
        &status,
        current_step,
        total_steps,
        awaiting_ack_step(&payload_json),
        req.step_index,
        succeeded,
    );
    let output: serde_json::Value = if req.output.trim().is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_str(req.output.trim())
            .unwrap_or_else(|_| serde_json::Value::String(req.output.clone()))
    };
    let now = Utc::now();
    set_awaiting_ack_step(&mut payload_json, None);

    let (new_status, topic, operation, event_payload, settle) = match decision {
        StepAckDecision::AlreadyAcknowledged => {
            return Ok(Response::new(workflow_pb::AckWorkflowStepResponse {
                message: "workflow step already acknowledged".to_string(),
                error: None,
                status,
            }));
        }
        StepAckDecision::Reject(decision_id) => {
            return Err(workflow_ack_rejected_status(decision_id));
        }
        StepAckDecision::Advance {
            new_step,
            completed,
        } => {
            let sql = if completed {
                format!(
                    "UPDATE {rel} SET {status} = 'COMPLETED', {current_step} = $4, \
                        {payload} = $5::JSONB, {next_run_at} = NULL, {last_transition_at} = NOW() \
                     WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
                    status = m.q("status"),
                    current_step = m.q("current_step"),
                    payload = m.q("payload"),
                    next_run_at = m.q("next_run_at"),
                    last_transition_at = m.q("last_transition_at"),
                    workflow_id = m.q("workflow_id"),
                    scope = workflow_scope_predicate(&m, "$2", "$3"),
                    deleted = m.q("deleted_at"),
                )
            } else {
                // Re-arm the tick: it dispatches the next step on its next pass.
                format!(
                    "UPDATE {rel} SET {current_step} = $4, {payload} = $5::JSONB, \
                        {next_run_at} = NOW(), {last_transition_at} = NOW() \
                     WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
                    current_step = m.q("current_step"),
                    payload = m.q("payload"),
                    next_run_at = m.q("next_run_at"),
                    last_transition_at = m.q("last_transition_at"),
                    workflow_id = m.q("workflow_id"),
                    scope = workflow_scope_predicate(&m, "$2", "$3"),
                    deleted = m.q("deleted_at"),
                )
            };
            sqlx::query(&sql)
                .bind(&workflow_id)
                .bind(&tenant_id)
                .bind(&project_id)
                .bind(new_step)
                .bind(payload_json.to_string())
                .execute(&mut *tx)
                .await
                .map_err(|err| {
                    workflow_internal_status(
                        "ack_workflow_step",
                        format!("ack workflow step update failed: {err}"),
                    )
                })?;
            (
                if completed { "COMPLETED" } else { "RUNNING" },
                advance_event_topic(completed),
                if completed { "completed" } else { "advanced" },
                serde_json::json!({
                    "workflow_id": workflow_id.clone(),
                    "tenant_id": tenant_id.clone(),
                    "project_id": event_project_id.clone(),
                    "workflow_type": workflow_type.clone(),
                    "step_index": req.step_index,
                    "current_step": new_step,
                    "total_steps": total_steps,
                    "completed": completed,
                    "output": output,
                    "advanced_at": now.to_rfc3339(),
                }),
                completed.then_some((SagaStatus::Committed, CompensationStatus::None)),
            )
        }
        StepAckDecision::Fail { target_status } => {
            let reason = if req.error_message.trim().is_empty() {
                format!("workflow step {} failed", req.step_index)
            } else {
                format!(
                    "workflow step {} failed: {}",
                    req.step_index,
                    req.error_message.trim()
                )
            };
            sqlx::query(&format!(
                "UPDATE {rel} SET {status} = $4, {payload} = $5::JSONB, {next_run_at} = NULL, \
                    {last_error} = $6, {last_transition_at} = NOW() \
                 WHERE {workflow_id} = $1::UUID AND {scope} AND {deleted} IS NULL",
                status = m.q("status"),
                payload = m.q("payload"),
                next_run_at = m.q("next_run_at"),
                last_error = m.q("last_error"),
                last_transition_at = m.q("last_transition_at"),
                workflow_id = m.q("workflow_id"),
                scope = workflow_scope_predicate(&m, "$2", "$3"),
                deleted = m.q("deleted_at"),
            ))
            .bind(&workflow_id)
            .bind(&tenant_id)
            .bind(&project_id)
            .bind(target_status)
            .bind(payload_json.to_string())
            .bind(&reason)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                workflow_internal_status(
                    "ack_workflow_step",
                    format!("ack workflow step update failed: {err}"),
                )
            })?;
            let compensating = target_status == STATUS_COMPENSATING;
            (
                target_status,
                TOPIC_FAILED,
                "failed",
                serde_json::json!({
                    "workflow_id": workflow_id.clone(),
                    "tenant_id": tenant_id.clone(),
                    "project_id": event_project_id.clone(),
                    "workflow_type": workflow_type.clone(),
                    "current_step": current_step,
                    "total_steps": total_steps,
                    "step_index": req.step_index,
                    "reason": "step_failed",
                    "error": req.error_message.trim(),
                    "output": output,
                    // Completed steps are being rolled back; the tick's
                    // compensation driver settles the instance COMPENSATED.
                    "compensating": compensating,
                    "failed_at": now.to_rfc3339(),
                }),
                // When compensating, the compensation driver settles the saga
                // Compensated once the undo completes — never Failed here.
                (!compensating).then_some((SagaStatus::Failed, CompensationStatus::None)),
            )
        }
    };

    insert_rpc_outbox(
        &mut tx,
        svc.outbox_relation.as_deref(),
        topic,
        &workflow_id, // partition key = workflow_id (proto method_event_contract)
        &tenant_id,
        &event_project_id,
        &workflow_id,
        operation,
        &workflow_id,
        "ack_workflow_step",
        event_payload,
    )
    .await?;
    tx.commit().await.map_err(|err| {
        workflow_internal_status(
            "ack_workflow_step_commit",
            format!("ack workflow step commit failed: {err}"),
        )
    })?;

    // Best-effort, cross-store saga settle (same contract as the tick): a failure
    // never undoes the durable transition committed above.
    if let Some((saga_status, comp_status)) = settle
        && let Some(store) = svc.system_stores()
        && let Ok(saga_uuid) = saga_id.parse::<Uuid>()
        && let Err(err) =
            SagaStore::update_saga_status(store.as_ref(), saga_uuid, saga_status, comp_status).await
    {
        tracing::debug!(error = %err, saga_id = %saga_uuid, "workflow ack: saga settle failed");
    }

    Ok(Response::new(workflow_pb::AckWorkflowStepResponse {
        message: match new_status {
            "COMPLETED" => "workflow completed".to_string(),
            "RUNNING" => "workflow step acknowledged".to_string(),
            _ => "workflow step failed".to_string(),
        },
        error: None,
        status: new_status.to_string(),
    }))
}
