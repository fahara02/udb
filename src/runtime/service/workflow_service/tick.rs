//! The leader-elected workflow tick: three sub-passes (forward advance,
//! compensation driver, timeout sweep) in ONE transaction so every durable state
//! change and its outbox rows commit atomically. FIRES EVENTS ONLY — it never
//! runs a payload in-process, exactly like the scheduler tick.

use std::sync::Arc;

use chrono::Utc;
use sqlx::{PgPool, Row};
use tonic::Status;
use uuid::Uuid;

use crate::runtime::canonical_store::SystemStores;
use crate::runtime::canonical_store::system_store::{CompensationStatus, SagaStatus, SagaStore};
use crate::runtime::native_catalog::NativeModel;

use super::super::native_helpers::MAX_LIST_ROWS;
use super::config::{
    AWAITING_ACK_KEY, COMPENSATE_EMITTED_KEY, SIGNAL_WAITS_KEY, SIGNALS_KEY, STATUS_COMPENSATED,
    STATUS_COMPENSATING, STATUS_FAILED, STATUS_WAITING_SIGNAL, TOPIC_COMPENSATE_STEP,
    TOPIC_COMPENSATED, TOPIC_COMPLETED, TOPIC_FAILED, TOPIC_STEP_ADVANCED, TOPIC_STEP_DISPATCHED,
    workflow_step_timeout_secs,
};
use super::errors::workflow_internal_status;
use super::events::insert_tick_outbox;
use super::model::workflow_model;

/// The outbox topic a forward advance emits: the terminal step fires
/// `completed`, every intermediate step fires `step.advanced`. Pure — the tick
/// uses it so the "right event per transition" contract is unit-testable.
pub(crate) fn advance_event_topic(to_completed: bool) -> &'static str {
    if to_completed {
        TOPIC_COMPLETED
    } else {
        TOPIC_STEP_ADVANCED
    }
}

/// Read the exactly-once emission marker from an instance payload. Absent or
/// malformed ⇒ 0 (nothing emitted yet). Pure.
pub(crate) fn compensate_emitted_from_payload(payload: &serde_json::Value) -> i32 {
    payload
        .get(COMPENSATE_EMITTED_KEY)
        .and_then(serde_json::Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .unwrap_or(0)
        .max(0)
}

/// Best-effort human step name for a `compensate.step` event: the recorded
/// compensation entry's `name`/`step`/`type` string when the compensations array
/// carries one at that index, else the positional `step_<index>`. Names only —
/// the compensation payload CONTENTS (application data, possibly sensitive) are
/// never copied into the event. Pure.
pub(crate) fn compensation_step_name(compensations: &serde_json::Value, index: i32) -> String {
    let named = usize::try_from(index)
        .ok()
        .and_then(|i| compensations.as_array().and_then(|arr| arr.get(i)))
        .and_then(|entry| {
            entry
                .get("name")
                .or_else(|| entry.get("step"))
                .or_else(|| entry.get("type"))
                .and_then(serde_json::Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match named {
        Some(name) => name.to_string(),
        None => format!("step_{index}"),
    }
}

/// The reverse-order `compensate.step` emission plan for a COMPENSATING instance:
/// one `(step_index, step_name)` per completed forward step (indices
/// `0..completed_steps`), LAST completed step first, skipping the
/// `already_emitted` newest entries a previous pass already enqueued — so a
/// re-tick never re-emits. Pure — unit-tested without Postgres.
pub(crate) fn compensation_steps_to_emit(
    compensations: &serde_json::Value,
    completed_steps: i32,
    already_emitted: i32,
) -> Vec<(i32, String)> {
    let completed = completed_steps.max(0);
    let emitted = already_emitted.clamp(0, completed);
    (0..(completed - emitted))
        .map(|offset| {
            let index = completed - emitted - 1 - offset;
            (index, compensation_step_name(compensations, index))
        })
        .collect()
}

/// Whether the instance payload records a delivered signal of the given `name`
/// in its append-only `signals` log. Pure — the signal-gate resume condition.
pub(crate) fn signal_delivered(payload: &serde_json::Value, name: &str) -> bool {
    let want = name.trim();
    payload
        .get(SIGNALS_KEY)
        .and_then(serde_json::Value::as_array)
        .map(|arr| {
            arr.iter().any(|e| {
                e.get("name")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    == Some(want)
            })
        })
        .unwrap_or(false)
}

/// The signal a step must block on before the forward pass may advance INTO it,
/// if any: the caller-declared `signal_waits` map in the instance payload keys
/// `step_index` (decimal string) → required signal name. Returns the pending
/// signal name ONLY while that step is gated — i.e. a wait is declared for
/// `step_index` AND the signal has not yet been delivered (absent from the
/// payload `signals` log). Once `SignalWorkflow` records the matching signal the
/// gate clears and the step advances normally. Pure — unit-tested without
/// Postgres, so the "don't blindly advance" contract is asserted on the helper.
pub(crate) fn pending_signal_for_step(
    payload: &serde_json::Value,
    step_index: i32,
) -> Option<String> {
    let name = payload
        .get(SIGNAL_WAITS_KEY)
        .and_then(serde_json::Value::as_object)
        .and_then(|waits| waits.get(&step_index.to_string()))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    if signal_delivered(payload, name) {
        None
    } else {
        Some(name.to_string())
    }
}

/// Whether a delivered signal resumes the instance: an instance parked in
/// WAITING_SIGNAL resumes ONLY when the delivered signal equals the exact
/// `pending_signal` it is blocked on; any other (RUNNING/PENDING) instance is
/// simply nudged forward. Pure — the H9 "an unrelated signal does not resume a
/// waiting step" contract, asserted without Postgres.
pub(crate) fn signal_resumes(status: &str, pending_signal: &str, signal_name: &str) -> bool {
    if status == STATUS_WAITING_SIGNAL {
        pending_signal.trim() == signal_name.trim()
    } else {
        true
    }
}

/// The status a timed-out RUNNING instance transitions to: COMPENSATING when it
/// had already completed forward steps (`current_step > 0`) so they are undone
/// before it settles, else FAILED (nothing to undo). Pure — the H6 "don't settle
/// FAILED with completed steps still standing" contract, asserted on the helper.
pub(crate) fn timeout_target_status(current_step: i32) -> &'static str {
    if current_step > 0 {
        STATUS_COMPENSATING
    } else {
        STATUS_FAILED
    }
}

/// The step index the tick dispatched and is still waiting to be acknowledged,
/// read from the instance payload's `awaiting_ack_step` marker. Absent,
/// malformed, or negative ⇒ `None` (nothing in flight). Pure.
pub(crate) fn awaiting_ack_step(payload: &serde_json::Value) -> Option<i32> {
    payload
        .get(AWAITING_ACK_KEY)
        .and_then(serde_json::Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .filter(|v| *v >= 0)
}

/// Set (`Some`) or clear (`None`) the in-flight step marker. A non-object
/// payload (absent / scalar) is replaced by an object first so the marker is
/// always durable. Pure.
pub(crate) fn set_awaiting_ack_step(payload: &mut serde_json::Value, step: Option<i32>) {
    if !payload.is_object() {
        *payload = serde_json::json!({});
    }
    if let Some(obj) = payload.as_object_mut() {
        match step {
            Some(index) => {
                obj.insert(AWAITING_ACK_KEY.to_string(), serde_json::json!(index));
            }
            None => {
                obj.remove(AWAITING_ACK_KEY);
            }
        }
    }
}

/// What an `AckWorkflowStep` does to an instance. Computed by the pure
/// [`step_ack_decision`] so the "only the dispatched step can be acknowledged"
/// contract is unit-testable without Postgres.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StepAckDecision {
    /// A repeated SUCCEEDED ack for a step that already advanced — idempotent
    /// no-op (at-least-once step executors may re-deliver their ack).
    AlreadyAcknowledged,
    /// Advance `current_step` to `new_step`; `completed` when it was the last.
    Advance { new_step: i32, completed: bool },
    /// The step failed: move to `target_status` (COMPENSATING when completed
    /// steps stand, else FAILED) — the same path a timeout takes.
    Fail { target_status: &'static str },
    /// Rejected with a policy decision id (instance not RUNNING, or the ack is
    /// for a step that is not the one in flight).
    Reject(&'static str),
}

/// Decide an acknowledgement. `status`/`current_step`/`total_steps`/`awaiting`
/// are the LOCKED row's values; `step_index`/`succeeded` come from the request.
/// Pure.
pub(crate) fn step_ack_decision(
    status: &str,
    current_step: i32,
    total_steps: i32,
    awaiting: Option<i32>,
    step_index: i32,
    succeeded: bool,
) -> StepAckDecision {
    if succeeded
        && step_index >= 0
        && step_index < current_step
        && awaiting != Some(step_index)
        && matches!(status, "RUNNING" | "COMPLETED" | STATUS_WAITING_SIGNAL)
    {
        return StepAckDecision::AlreadyAcknowledged;
    }
    if status != "RUNNING" {
        return StepAckDecision::Reject("workflow_not_running");
    }
    if awaiting != Some(step_index) || step_index != current_step {
        return StepAckDecision::Reject("workflow_step_not_awaiting_ack");
    }
    if succeeded {
        let new_step = current_step.saturating_add(1);
        StepAckDecision::Advance {
            new_step,
            completed: new_step >= total_steps,
        }
    } else {
        StepAckDecision::Fail {
            target_status: timeout_target_status(current_step),
        }
    }
}

/// The `SELECT ... FOR UPDATE SKIP LOCKED` statement the tick uses to claim DUE
/// RUNNING workflow instances. Built from the manifest model so column identifiers
/// stay single-sourced. Exposed (and unit-tested) so the no-double-advance contract
/// is asserted on the rendered SQL.
pub(crate) fn due_workflows_claim_sql(m: &NativeModel) -> String {
    let rel = m.relation.clone();
    format!(
        "SELECT {workflow_id}::text AS workflow_id, {tenant_id}::text AS tenant_id, \
            COALESCE({project_id}::text, '') AS project_id, {workflow_type} AS workflow_type, \
            COALESCE({payload}::text, '') AS payload, COALESCE({saga_id}::text, '') AS saga_id, \
            {current_step} AS current_step, {total_steps} AS total_steps \
         FROM {rel} \
         WHERE {status} = 'RUNNING' AND {deleted} IS NULL \
           AND {next_run_at} IS NOT NULL AND {next_run_at} <= NOW() \
         ORDER BY {next_run_at} \
         LIMIT $1 \
         FOR UPDATE SKIP LOCKED",
        workflow_id = m.q("workflow_id"),
        tenant_id = m.q("tenant_id"),
        project_id = m.q("project_id"),
        workflow_type = m.q("workflow_type"),
        payload = m.q("payload"),
        saga_id = m.q("saga_id"),
        current_step = m.q("current_step"),
        total_steps = m.q("total_steps"),
        status = m.q("status"),
        deleted = m.q("deleted_at"),
        next_run_at = m.q("next_run_at"),
    )
}

/// The claim statement for the tick's compensation driver (16.3.2): COMPENSATING
/// instances, same `FOR UPDATE SKIP LOCKED` discipline as the forward claim so
/// two leaders can never double-emit compensate events. The cancel path clears
/// `next_run_at`, so the claim is keyed on status alone. Exposed for the SQL-shape
/// unit test.
pub(crate) fn compensating_workflows_claim_sql(m: &NativeModel) -> String {
    let rel = m.relation.clone();
    format!(
        "SELECT {workflow_id}::text AS workflow_id, {tenant_id}::text AS tenant_id, \
            COALESCE({project_id}::text, '') AS project_id, {workflow_type} AS workflow_type, \
            COALESCE({payload}::text, '') AS payload, \
            COALESCE({compensations}::text, '') AS compensations, \
            COALESCE({saga_id}::text, '') AS saga_id, \
            {current_step} AS current_step, {total_steps} AS total_steps \
         FROM {rel} \
         WHERE {status} = '{compensating}' AND {deleted} IS NULL \
         ORDER BY {last_transition_at} \
         LIMIT $1 \
         FOR UPDATE SKIP LOCKED",
        workflow_id = m.q("workflow_id"),
        tenant_id = m.q("tenant_id"),
        project_id = m.q("project_id"),
        workflow_type = m.q("workflow_type"),
        payload = m.q("payload"),
        compensations = m.q("compensations"),
        saga_id = m.q("saga_id"),
        current_step = m.q("current_step"),
        total_steps = m.q("total_steps"),
        status = m.q("status"),
        compensating = STATUS_COMPENSATING,
        deleted = m.q("deleted_at"),
        last_transition_at = m.q("last_transition_at"),
    )
}

/// The claim statement for the tick's timeout sweep (16.3.4): RUNNING instances
/// whose last state transition is older than the step timeout (`$2`, seconds —
/// env-resolved once via [`workflow_step_timeout_secs`]). The table's transition
/// stamp is `last_transition_at` (there is no `updated_at` column). Same
/// `FOR UPDATE SKIP LOCKED` shape as the forward claim; rows the SAME tick
/// transaction just advanced carry a fresh `last_transition_at` and are naturally
/// excluded. Exposed for the SQL-shape unit test.
pub(crate) fn timed_out_workflows_claim_sql(m: &NativeModel) -> String {
    let rel = m.relation.clone();
    format!(
        "SELECT {workflow_id}::text AS workflow_id, {tenant_id}::text AS tenant_id, \
            COALESCE({project_id}::text, '') AS project_id, {workflow_type} AS workflow_type, \
            COALESCE({saga_id}::text, '') AS saga_id, \
            {current_step} AS current_step, {total_steps} AS total_steps \
         FROM {rel} \
         WHERE {status} = 'RUNNING' AND {deleted} IS NULL \
           AND {last_transition_at} < NOW() - make_interval(secs => $2::DOUBLE PRECISION) \
         ORDER BY {last_transition_at} \
         LIMIT $1 \
         FOR UPDATE SKIP LOCKED",
        workflow_id = m.q("workflow_id"),
        tenant_id = m.q("tenant_id"),
        project_id = m.q("project_id"),
        workflow_type = m.q("workflow_type"),
        saga_id = m.q("saga_id"),
        current_step = m.q("current_step"),
        total_steps = m.q("total_steps"),
        status = m.q("status"),
        deleted = m.q("deleted_at"),
        last_transition_at = m.q("last_transition_at"),
    )
}

/// Decode one text column of a claimed tick row (shared by the forward,
/// compensation, and timeout passes).
fn tick_row_text(row: &sqlx::postgres::PgRow, column: &str) -> Result<String, Status> {
    row.try_get::<String, _>(column).map_err(|e| {
        workflow_internal_status(
            "workflow_tick_decode",
            format!("workflow tick decode {column} failed: {e}"),
        )
    })
}

/// Decode one i32 column of a claimed tick row.
fn tick_row_i32(row: &sqlx::postgres::PgRow, column: &str) -> Result<i32, Status> {
    row.try_get::<i32, _>(column).map_err(|e| {
        workflow_internal_status(
            "workflow_tick_decode",
            format!("workflow tick decode {column} failed: {e}"),
        )
    })
}

/// One workflow-tick pass (leader-elected by the caller), three sub-passes in ONE
/// transaction so state changes and their outbox rows always commit atomically:
///
/// 1. **Forward dispatch** — claims up to `batch_size` DUE RUNNING instances with
///    `FOR UPDATE SKIP LOCKED` and DISPATCHES the current step, enqueuing
///    `step.dispatched`; the instance stays RUNNING awaiting `AckWorkflowStep`
///    (recorded under the payload's `awaiting_ack_step`). The timer NEVER
///    completes a step: only the ack advances `current_step` / completes the
///    workflow. A step already in flight is never re-dispatched. A step gated
///    on an external signal (`signal_waits` in the payload) is NOT dispatched by
///    the timer — the instance parks in WAITING_SIGNAL until `SignalWorkflow`
///    delivers the matching signal (16.3 signal-driven wait).
/// 2. **Compensation driver (16.3.2)** — for COMPENSATING instances, emits one
///    `udb.workflow.compensate.step.v1` event per completed step in REVERSE order
///    (application-driven undo; the data-plane `CompensatorRegistry` cannot undo
///    application workflow steps, so they are never routed through it), stamps the
///    emission marker into the instance payload, then settles
///    COMPENSATING → COMPENSATED and emits `udb.workflow.compensated.v1`.
///    Exactly-once on re-tick: the terminal transition commits with the events,
///    and the payload marker skips any already-emitted steps.
/// 3. **Timeout sweep (16.3.4)** — RUNNING instances whose `last_transition_at`
///    exceeds the step timeout emit `udb.workflow.failed.v1`; one that had already
///    completed forward steps (`current_step > 0`) moves to COMPENSATING (its
///    completed steps are undone by pass 2 before it settles COMPENSATED), while
///    one that timed out before any step completed settles FAILED directly. A dispatched
///    step that is never acknowledged within the timeout lands here too.
///
/// The tick FIRES EVENTS ONLY; it never runs a payload in-process — it is the
/// workflow counterpart of the scheduler tick and adds no second orchestration
/// loop.
///
/// After commit, the linked saga rows are settled on the saga engine (completed →
/// `Committed`, compensated → `Compensated`, timed-out → `Failed`) — best-effort,
/// cross-store, so it cannot fail the durable transition. Fail closed: a missing
/// outbox relation yields `Ok(0)`.
pub(crate) async fn run_workflow_tick_once(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    stores: Option<Arc<dyn SystemStores>>,
    batch_size: i64,
) -> Result<i64, Status> {
    let Some(outbox_rel) = outbox_relation else {
        tracing::warn!("workflow tick: no outbox relation configured; cannot advance workflows");
        return Ok(0);
    };
    let m = workflow_model();
    let wf_rel = m.relation.clone();
    let claim_sql = due_workflows_claim_sql(&m);
    let batch = batch_size.clamp(1, MAX_LIST_ROWS);

    // The tick claims due rows of every tenant: unscoped, a role that row
    // security filters would claim nothing and report a quiet pass.
    let mut tx = crate::runtime::system_scope::system(pool)
        .begin()
        .await
        .map_err(|err| {
            workflow_internal_status(
                "workflow_tick_begin",
                format!("workflow tick begin failed: {err}"),
            )
        })?;
    let rows = sqlx::query(&claim_sql)
        .bind(batch)
        .fetch_all(&mut *tx)
        .await
        .map_err(|err| {
            workflow_internal_status(
                "workflow_tick_claim",
                format!("workflow tick claim failed: {err}"),
            )
        })?;

    let now = Utc::now();
    let mut acted = 0i64;
    for row in &rows {
        let workflow_id = tick_row_text(row, "workflow_id")?;
        let tenant_id = tick_row_text(row, "tenant_id")?;
        let project_id = tick_row_text(row, "project_id")?;
        let workflow_type = tick_row_text(row, "workflow_type")?;
        let payload = tick_row_text(row, "payload")?;
        let current_step = tick_row_i32(row, "current_step")?;
        let total_steps = tick_row_i32(row, "total_steps")?;

        let new_step = current_step.saturating_add(1);
        let mut payload_json: serde_json::Value =
            serde_json::from_str(&payload).unwrap_or(serde_json::Value::Null);

        // H9 — honor step outcomes: a step gated on an external signal must NOT be
        // dispatched by the timer. If the step this pass would enter declares a
        // required signal that has not yet been delivered, park the instance in
        // WAITING_SIGNAL (durable, timer-immune) with that pending signal name and
        // clear next_run_at, WITHOUT advancing current_step. `SignalWorkflow` with
        // the matching name records the signal and resumes the instance to RUNNING;
        // a later pass then re-evaluates this same step, finds the gate cleared,
        // and dispatches it. No event is emitted for the pause (no proto wait-topic
        // this wave).
        if let Some(pending) = pending_signal_for_step(&payload_json, new_step) {
            sqlx::query(&format!(
                "UPDATE {wf_rel} SET {status} = $2, {pending_signal} = $3, \
                    {next_run_at} = NULL, {last_transition_at} = NOW() \
                 WHERE {workflow_id} = $1::UUID",
                status = m.q("status"),
                pending_signal = m.q("pending_signal"),
                next_run_at = m.q("next_run_at"),
                last_transition_at = m.q("last_transition_at"),
                workflow_id = m.q("workflow_id"),
            ))
            .bind(&workflow_id)
            .bind(STATUS_WAITING_SIGNAL)
            .bind(&pending)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                workflow_internal_status(
                    "workflow_tick_wait_update",
                    format!("workflow tick wait update failed: {e}"),
                )
            })?;
            acted += 1;
            continue;
        }

        // A step is NEVER completed by the timer. The tick only DISPATCHES the
        // current step (one `step.dispatched` event) and parks the instance
        // RUNNING with `next_run_at` cleared, awaiting `AckWorkflowStep`. The
        // ack advances `current_step` (or completes the workflow); no ack within
        // the step timeout fails it through the timeout sweep below. An instance
        // re-armed while its current step is already in flight (e.g. a signal
        // nudged it) is NOT re-dispatched, and `last_transition_at` is left as-is
        // so the ack deadline keeps running.
        if awaiting_ack_step(&payload_json) == Some(current_step) {
            sqlx::query(&format!(
                "UPDATE {wf_rel} SET {next_run_at} = NULL WHERE {workflow_id} = $1::UUID",
                next_run_at = m.q("next_run_at"),
                workflow_id = m.q("workflow_id"),
            ))
            .bind(&workflow_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                workflow_internal_status(
                    "workflow_tick_rearm_update",
                    format!("workflow tick re-arm update failed: {e}"),
                )
            })?;
            continue;
        }

        let event_payload = serde_json::json!({
            "workflow_id": workflow_id.clone(),
            "tenant_id": tenant_id.clone(),
            "project_id": project_id.clone(),
            "workflow_type": workflow_type.clone(),
            "step_index": current_step,
            "current_step": current_step,
            "total_steps": total_steps,
            "is_last_step": new_step >= total_steps,
            "ack_timeout_secs": workflow_step_timeout_secs(),
            "payload": payload_json.clone(),
            "dispatched_at": now.to_rfc3339(),
        });
        insert_tick_outbox(
            &mut tx,
            outbox_rel,
            TOPIC_STEP_DISPATCHED,
            &tenant_id,
            &project_id,
            &workflow_id,
            event_payload,
            "step_dispatched",
        )
        .await?;

        set_awaiting_ack_step(&mut payload_json, Some(current_step));
        sqlx::query(&format!(
            "UPDATE {wf_rel} SET {payload} = $2::JSONB, {next_run_at} = NULL, \
                {last_transition_at} = NOW() WHERE {workflow_id} = $1::UUID",
            payload = m.q("payload"),
            next_run_at = m.q("next_run_at"),
            last_transition_at = m.q("last_transition_at"),
            workflow_id = m.q("workflow_id"),
        ))
        .bind(&workflow_id)
        .bind(payload_json.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            workflow_internal_status(
                "workflow_tick_dispatch_update",
                format!("workflow tick dispatch update failed: {e}"),
            )
        })?;
        acted += 1;
    }

    // ── 16.3.2 — compensation driver: COMPENSATING → COMPENSATED ────────────────
    // Application steps cannot be undone by the data-plane CompensatorRegistry, so
    // undo is application-driven: one `compensate.step` event per completed forward
    // step, in REVERSE order, then the terminal `compensated` transition — all in
    // this same transaction, so the events and the terminal state commit
    // atomically. Event payloads carry ids + step name/index only, never the
    // instance payload or the compensation payload contents (no credentials).
    let mut compensated_sagas: Vec<Uuid> = Vec::new();
    let comp_rows = sqlx::query(&compensating_workflows_claim_sql(&m))
        .bind(batch)
        .fetch_all(&mut *tx)
        .await
        .map_err(|err| {
            workflow_internal_status(
                "workflow_tick_compensate_claim",
                format!("workflow tick compensate claim failed: {err}"),
            )
        })?;
    for row in &comp_rows {
        let workflow_id = tick_row_text(row, "workflow_id")?;
        let tenant_id = tick_row_text(row, "tenant_id")?;
        let project_id = tick_row_text(row, "project_id")?;
        let workflow_type = tick_row_text(row, "workflow_type")?;
        let payload = tick_row_text(row, "payload")?;
        let compensations_text = tick_row_text(row, "compensations")?;
        let saga_id = tick_row_text(row, "saga_id")?;
        let current_step = tick_row_i32(row, "current_step")?;
        let total_steps = tick_row_i32(row, "total_steps")?;

        let mut payload_json: serde_json::Value =
            serde_json::from_str(&payload).unwrap_or_else(|_| serde_json::json!({}));
        if !payload_json.is_object() {
            payload_json = serde_json::json!({});
        }
        let already_emitted = compensate_emitted_from_payload(&payload_json);
        let compensations: serde_json::Value =
            serde_json::from_str(&compensations_text).unwrap_or_else(|_| serde_json::json!([]));
        for (step_index, step_name) in
            compensation_steps_to_emit(&compensations, current_step, already_emitted)
        {
            insert_tick_outbox(
                &mut tx,
                outbox_rel,
                TOPIC_COMPENSATE_STEP,
                &tenant_id,
                &project_id,
                &workflow_id,
                serde_json::json!({
                    "workflow_id": workflow_id.clone(),
                    "tenant_id": tenant_id.clone(),
                    "project_id": project_id.clone(),
                    "workflow_type": workflow_type.clone(),
                    "step_index": step_index,
                    "step_name": step_name,
                    "total_steps": total_steps,
                    "requested_at": now.to_rfc3339(),
                }),
                "compensate_step",
            )
            .await?;
        }
        // Stamp the exactly-once marker and settle the terminal state in the SAME
        // transaction as the events above.
        if let Some(obj) = payload_json.as_object_mut() {
            obj.insert(
                COMPENSATE_EMITTED_KEY.to_string(),
                serde_json::json!(current_step.max(0)),
            );
        }
        sqlx::query(&format!(
            "UPDATE {wf_rel} SET {status} = $2, {payload} = $3::JSONB, {next_run_at} = NULL, \
                {last_transition_at} = NOW() WHERE {workflow_id} = $1::UUID",
            status = m.q("status"),
            payload = m.q("payload"),
            next_run_at = m.q("next_run_at"),
            last_transition_at = m.q("last_transition_at"),
            workflow_id = m.q("workflow_id"),
        ))
        .bind(&workflow_id)
        .bind(STATUS_COMPENSATED)
        .bind(payload_json.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            workflow_internal_status(
                "workflow_tick_compensated_update",
                format!("workflow tick compensated update failed: {e}"),
            )
        })?;
        insert_tick_outbox(
            &mut tx,
            outbox_rel,
            TOPIC_COMPENSATED,
            &tenant_id,
            &project_id,
            &workflow_id,
            serde_json::json!({
                "workflow_id": workflow_id.clone(),
                "tenant_id": tenant_id.clone(),
                "project_id": project_id.clone(),
                "workflow_type": workflow_type.clone(),
                "compensated_steps": current_step.max(0),
                "compensated_at": now.to_rfc3339(),
            }),
            "compensated",
        )
        .await?;
        if let Ok(saga_uuid) = saga_id.parse::<Uuid>() {
            compensated_sagas.push(saga_uuid);
        }
        acted += 1;
    }

    // ── 16.3.4 — step-timeout sweep: RUNNING → FAILED ───────────────────────────
    // Guards against instances that stopped transitioning entirely — chiefly a
    // dispatched step whose `AckWorkflowStep` never arrived (dispatch stamps
    // `last_transition_at`, so the ack deadline is the step timeout).
    let timeout_secs = workflow_step_timeout_secs();
    let mut failed_sagas: Vec<Uuid> = Vec::new();
    let stale_rows = sqlx::query(&timed_out_workflows_claim_sql(&m))
        .bind(batch)
        .bind(timeout_secs)
        .fetch_all(&mut *tx)
        .await
        .map_err(|err| {
            workflow_internal_status(
                "workflow_tick_timeout_claim",
                format!("workflow tick timeout claim failed: {err}"),
            )
        })?;
    for row in &stale_rows {
        let workflow_id = tick_row_text(row, "workflow_id")?;
        let tenant_id = tick_row_text(row, "tenant_id")?;
        let project_id = tick_row_text(row, "project_id")?;
        let workflow_type = tick_row_text(row, "workflow_type")?;
        let saga_id = tick_row_text(row, "saga_id")?;
        let current_step = tick_row_i32(row, "current_step")?;
        let total_steps = tick_row_i32(row, "total_steps")?;

        // H6 — a timed-out instance that already completed forward steps must NOT
        // settle FAILED with those steps still standing (e.g. money left charged):
        // move it RUNNING → COMPENSATING so the compensation driver (16.3.2) undoes
        // each completed step in REVERSE order before it settles terminal, exactly
        // like the cancel path. Only an instance that timed out before ANY step
        // completed (current_step <= 0) has nothing to undo and settles FAILED
        // directly. The `failed` event still fires as the timeout CAUSE — when
        // compensating it is the trigger the reverse-order `compensate.step`
        // events follow (the cancel path uses `cancelled` the same way).
        let new_status = timeout_target_status(current_step);
        let compensating = new_status == STATUS_COMPENSATING;
        sqlx::query(&format!(
            "UPDATE {wf_rel} SET {status} = $2, {next_run_at} = NULL, {last_error} = $3, \
                {last_transition_at} = NOW() WHERE {workflow_id} = $1::UUID",
            status = m.q("status"),
            next_run_at = m.q("next_run_at"),
            last_error = m.q("last_error"),
            last_transition_at = m.q("last_transition_at"),
            workflow_id = m.q("workflow_id"),
        ))
        .bind(&workflow_id)
        .bind(new_status)
        .bind(format!(
            "workflow step timed out after {timeout_secs}s without an acknowledgement"
        ))
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            workflow_internal_status(
                "workflow_tick_timeout_update",
                format!("workflow tick timeout update failed: {e}"),
            )
        })?;
        insert_tick_outbox(
            &mut tx,
            outbox_rel,
            TOPIC_FAILED,
            &tenant_id,
            &project_id,
            &workflow_id,
            serde_json::json!({
                "workflow_id": workflow_id.clone(),
                "tenant_id": tenant_id.clone(),
                "project_id": project_id.clone(),
                "workflow_type": workflow_type.clone(),
                "current_step": current_step,
                "total_steps": total_steps,
                "reason": "step_timeout",
                "timeout_secs": timeout_secs,
                // Completed steps are being rolled back; the terminal state will be
                // COMPENSATED, driven by the compensation pass on a later tick.
                "compensating": compensating,
                "failed_at": now.to_rfc3339(),
            }),
            "failed",
        )
        .await?;
        // Only settle the linked saga Failed when nothing was compensated. When
        // compensating, the compensation driver settles the saga Compensated once
        // the reverse-order undo completes, so it must NOT be marked Failed here.
        if !compensating && let Ok(saga_uuid) = saga_id.parse::<Uuid>() {
            failed_sagas.push(saga_uuid);
        }
        acted += 1;
    }

    tx.commit().await.map_err(|err| {
        workflow_internal_status(
            "workflow_tick_commit",
            format!("workflow tick commit failed: {err}"),
        )
    })?;

    // Best-effort, cross-store: settle the linked saga rows on the EXISTING saga
    // engine so they are not left in the `Pending`/`Indeterminate` queues
    // (compensated → Compensated, timed-out → Failed — completion is settled by
    // the `AckWorkflowStep` that acknowledges the last step;
    // Failed is NOT recoverable, so no spurious data-plane compensation fires for
    // steps that never ran). A failure here never undoes the durable transitions
    // committed above.
    if let Some(store) = stores {
        for (saga_ids, status, comp_status) in [
            (
                compensated_sagas,
                SagaStatus::Compensated,
                CompensationStatus::Completed,
            ),
            (failed_sagas, SagaStatus::Failed, CompensationStatus::None),
        ] {
            for saga_uuid in saga_ids {
                if let Err(err) =
                    SagaStore::update_saga_status(store.as_ref(), saga_uuid, status, comp_status)
                        .await
                {
                    tracing::debug!(error = %err, saga_id = %saga_uuid, "workflow tick: saga settle failed");
                }
            }
        }
    }
    Ok(acted)
}
