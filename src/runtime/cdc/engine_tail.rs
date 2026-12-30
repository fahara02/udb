//! cdc.rs split — engine_tail (Phase I).
use super::*;
use crate::runtime::system::SystemCatalogConfig;

/// Durable-resume bounded-scan ceiling: `journal_replay_for_scope` scans at most
/// `limit * REPLAY_SCAN_PAGES` raw rows off the SHARED journal topic before giving
/// up, so a tenant with little in-scope backlog on a busy topic never walks the
/// whole journal chasing rows that aren't there. Small on purpose.
const REPLAY_SCAN_PAGES: i64 = 20;

/// Whether the durable-resume paginated scan should fetch another page: it still
/// needs in-scope rows (`collected < limit`) and has not burned its total-scan
/// ceiling (`scanned < ceiling`). Pure so the bounded-scan stop contract is
/// unit-tested without a live journal; the short-page (backlog drained) stop is
/// applied by the caller after each page.
fn replay_scan_wants_page(collected: usize, scanned: i64, limit: i64, ceiling: i64) -> bool {
    (collected as i64) < limit && scanned < ceiling
}

pub(super) fn cdc_stream_privileged(scopes: &[String]) -> bool {
    scopes
        .iter()
        .any(|scope| matches!(scope.trim(), "udb:admin" | "udb:cdc:admin" | "udb:*" | "*"))
}

fn topic_pattern_may_match_tenant_scoped(pattern: &str) -> bool {
    let pattern = pattern.trim().to_ascii_lowercase();
    pattern == "*" || pattern.starts_with("udb.") || pattern.starts_with("udb*")
}

fn topic_patterns_may_overlap(request_pattern: &str, policy: &TopicPolicy) -> bool {
    let request_has_wildcard = request_pattern.contains('*') || request_pattern.contains('?');
    let policy_has_wildcard = policy.topic.contains('*') || policy.topic.contains('?');
    match (request_has_wildcard, policy_has_wildcard) {
        (false, _) => policy.matches_topic(request_pattern),
        (_, false) => WildMatch::new(request_pattern).matches(policy.topic.trim()),
        // Proving two wildcard languages disjoint is not supported by WildMatch.
        // Treat them as overlapping so admission remains conservative; per-event
        // matching below still uses the exact canonical policy predicate.
        (true, true) => true,
    }
}

fn scope_text(value: Option<String>) -> String {
    value.unwrap_or_default().trim().to_string()
}

fn cdc_stream_policy_status(
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        "cdc_stream",
        policy_decision_id,
        message,
    )
}

fn cdc_stream_policy_unavailable_status() -> tonic::Status {
    crate::runtime::executor_utils::retryable_status(
        "cdc",
        "topic_policy_snapshot",
        crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
        "CDC topic policy snapshot is temporarily unavailable",
    )
}

fn ensure_cdc_stream_policy_current(
    snapshot: &TopicPolicySnapshot,
    topic_pattern: &str,
    tenant_scope: &str,
    project_scope: &str,
    privileged: bool,
) -> Result<(), tonic::Status> {
    if !snapshot.available {
        return Err(cdc_stream_policy_unavailable_status());
    }
    if !snapshot.configured() {
        return Ok(());
    }
    let matching = snapshot
        .policies
        .iter()
        .filter(|policy| policy.enabled && topic_patterns_may_overlap(topic_pattern, policy))
        .collect::<Vec<_>>();
    if matching.is_empty() {
        return Err(cdc_stream_policy_status(
            "topic_policy_denied",
            "topic pattern is not allowed by the current CDC topic policy",
        ));
    }
    if !privileged && tenant_scope.is_empty() {
        return Err(cdc_stream_policy_status(
            "tenant_scope_required",
            "tenant_id is required to stream policy-owned CDC topics",
        ));
    }
    if !privileged
        && !matching.iter().any(|policy| {
            policy.allows_tenant(tenant_scope) && policy.allows_project(project_scope)
        })
    {
        return Err(cdc_stream_policy_status(
            "topic_policy_scope_denied",
            "topic pattern is not allowed for the current tenant/project scope",
        ));
    }
    Ok(())
}

fn cdc_stream_journal_unavailable(operation: &'static str, err: &sqlx::Error) -> tonic::Status {
    warn!(error = %err, operation, "[cdc] durable subscriber journal unavailable");
    crate::runtime::executor_utils::retryable_status(
        "cdc",
        operation,
        crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
        "CDC durable journal is temporarily unavailable",
    )
}

fn cdc_stream_journal_decode_status(field: &'static str, err: &sqlx::Error) -> tonic::Status {
    warn!(error = %err, field, "[cdc] durable subscriber journal row is invalid");
    crate::runtime::executor_utils::internal_status(
        "cdc",
        "stream_journal_decode",
        format!("CDC durable journal row has an invalid {field} field"),
    )
}

async fn resolve_cdc_stream_cursor(
    pool: &PgPool,
    _journal_relation: &str,
    since_event_id: Option<&str>,
) -> Result<i64, tonic::Status> {
    if let Some(raw_id) = since_event_id {
        return super::journal::resolve_event_position(pool, raw_id).await;
    }
    super::journal::head(pool, &SystemCatalogConfig::current())
        .await
        .map_err(|err| cdc_stream_journal_unavailable("resolve_fresh_cursor", &err))
}

async fn stop_requested(stopping: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stop| *stop).await;
}

/// Per-process CDC leader-lease identity (F-4). `HOSTNAME` alone is not a fencing
/// token: two brokers with `HOSTNAME` unset both resolve to `"unknown"`, so each
/// satisfies the other's heartbeat `WHERE holder_host = $2` and both believe they
/// hold the single-tailer lock — split-brain, i.e. two active publishers emitting
/// duplicate events (and breaking the KafkaTransactional exactly-once assumption).
/// Appending a per-process UUID makes the identity unique regardless of hostname,
/// while the hostname prefix keeps leader attribution human-readable.
fn cdc_lease_identity() -> String {
    static LEASE_ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    LEASE_ID
        .get_or_init(|| {
            let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string());
            format!("{host}-{}", uuid::Uuid::new_v4())
        })
        .clone()
}

/// Process-global rate gate for the CDC "failed to publish to kafka" log. The
/// tailer is leader-elected (one active publisher), so a single shared gate
/// correctly collapses the flood. Cooldown from
/// `UDB_CDC_PUBLISH_FAIL_LOG_COOLDOWN_SECS` (default
/// [`DEFAULT_CDC_PUBLISH_FAIL_LOG_COOLDOWN_SECS`]).
#[cfg(feature = "kafka")]
fn publish_fail_log_gate() -> &'static crate::runtime::executor_utils::LogRateGate {
    use crate::runtime::executor_utils::LogRateGate;
    use std::sync::OnceLock;
    static GATE: OnceLock<LogRateGate> = OnceLock::new();
    GATE.get_or_init(|| {
        let secs = std::env::var("UDB_CDC_PUBLISH_FAIL_LOG_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|s| *s > 0)
            .unwrap_or(DEFAULT_CDC_PUBLISH_FAIL_LOG_COOLDOWN_SECS);
        LogRateGate::new(std::time::Duration::from_secs(secs))
    })
}

fn source_cdc_event_id(label: &str, evt: &super::source::CdcEvent) -> Uuid {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(b"udb.source-cdc-event.v1");
    hasher.update(label.as_bytes());
    hasher.update([0]);
    hasher.update(evt.source.as_bytes());
    hasher.update([0]);
    hasher.update(evt.source_offset.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // UUIDv8-style deterministic application id with RFC 4122 variant bits.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn json_string_field<'a>(value: &'a serde_json::Value, field: &str) -> &'a str {
    value
        .get(field)
        .and_then(|v| v.as_str())
        .unwrap_or_default()
}

fn payload_value_matches_stream_scope(
    topic: &str,
    payload: &serde_json::Value,
    tenant_scope: &str,
    project_scope: &str,
    privileged: bool,
    policy_scoped: bool,
) -> bool {
    let event_tenant = json_string_field(payload, "tenant_id").trim();
    // A change to a shared (global) table is stamped with the reserved shared
    // marker instead of a tenant: it reaches every tenant-scoped subscriber
    // (still subject to the project scope), never an unscoped non-privileged one.
    let shared = crate::broker::is_shared_tenant_marker(event_tenant);
    if !crate::runtime::cdc::tenant_scoped_topic(topic) && !policy_scoped {
        // #8 fail closed: a non-`udb.` topic prefix is NOT a tenant bypass.
        // An event stamped with a tenant_id must only reach a subscriber
        // whose verified tenant scope matches it (or a privileged unscoped
        // admin stream). Only genuinely tenant-less payloads pass freely.
        if event_tenant.is_empty() {
            return true;
        }
        if privileged && tenant_scope.is_empty() && project_scope.is_empty() {
            return true;
        }
        if tenant_scope.is_empty() || (!shared && event_tenant != tenant_scope) {
            return false;
        }
        if !project_scope.is_empty() {
            let event_project = json_string_field(payload, "project_id").trim();
            if !event_project.is_empty() && event_project != project_scope {
                return false;
            }
        }
        return true;
    }
    if privileged && tenant_scope.is_empty() && project_scope.is_empty() {
        return true;
    }

    if event_tenant.is_empty() {
        return false;
    }
    if !tenant_scope.is_empty() && !shared && event_tenant != tenant_scope {
        return false;
    }
    if !privileged && tenant_scope.is_empty() {
        return false;
    }

    if !project_scope.is_empty() {
        let event_project = json_string_field(payload, "project_id").trim();
        if event_project.is_empty() || event_project != project_scope {
            return false;
        }
    }

    true
}

fn payload_string_matches_stream_scope(
    topic: &str,
    payload_json: &str,
    tenant_scope: &str,
    project_scope: &str,
    privileged: bool,
    policy_scoped: bool,
) -> bool {
    match serde_json::from_str::<serde_json::Value>(payload_json) {
        Ok(payload) => payload_value_matches_stream_scope(
            topic,
            &payload,
            tenant_scope,
            project_scope,
            privileged,
            policy_scoped,
        ),
        // Fail closed when the payload cannot be inspected. Non-`udb.`
        // topics are not a tenant-filter bypass: if an event payload is
        // malformed, we cannot prove it belongs to the requesting stream.
        Err(_) => false,
    }
}

/// #1: the error a `tail_source` publish failure aborts the tail with. The
/// abort (instead of falling through to the next stream event) is what keeps
/// the persisted source offset from moving past the failed event — the
/// supervisor restarts the tail from the last persisted offset and the source
/// re-delivers the failed event.
fn tail_source_abort_reason(label: &str, source_offset: &str, err: &str) -> String {
    format!(
        "cdc tail_source[{label}]: kafka publish failed at source offset {source_offset}: {err}; \
         aborting tail so the supervisor restarts from the last persisted offset"
    )
}

/// #1: the per-event control decision `tail_source`'s loop makes from a
/// publish result. `Publish` carries the broker-confirmed coordinates the
/// journal row needs; `Abort` makes the loop return BEFORE the journal
/// insert and the source-offset upsert (both are only reachable through the
/// `Publish` arm), so a failed event can never be skipped by a later
/// offset persist.
#[derive(Debug, PartialEq, Eq)]
enum TailSourceStep {
    /// Broker-confirmed delivery — journal the event, then advance the
    /// persisted source offset.
    Publish { partition: i32, offset: i64 },
    /// Abort the tail with this reason; the supervisor restarts from the
    /// last persisted offset and the source re-delivers the failed event.
    Abort(String),
}

/// #1.4 Kafka mid-message oracle: a broker-confirmed delivery may be
/// finalized; every failed/canceled delivery returns the outbox row to
/// `pending` and drops the pre-publish idempotency claim. There is no
/// "ack anyway" branch here: ack/delete is only reachable from `Finish`.
#[cfg(feature = "kafka")]
#[derive(Debug, PartialEq, Eq)]
enum OutboxDeliveryStep {
    Finish { partition: i32, offset: i64 },
    RetryPending(String),
}

#[cfg(feature = "kafka")]
fn outbox_delivery_decision(delivery_result: Result<(i32, i64), String>) -> OutboxDeliveryStep {
    match delivery_result {
        Ok((partition, offset)) => OutboxDeliveryStep::Finish { partition, offset },
        Err(reason) => OutboxDeliveryStep::RetryPending(reason),
    }
}

/// #1.4 broker-store network-drop oracle: the tailer supervisor must restart
/// the outbox tail on a DB/poll error with bounded exponential backoff. A clean
/// tail exit resets the backoff. This keeps a transient store outage from
/// becoming either a silent permanent stop or a hot retry loop.
#[derive(Debug, PartialEq, Eq)]
enum TailerSupervisorStep {
    Restart {
        sleep_secs: u64,
        next_backoff_secs: u64,
    },
    ResetBackoff {
        next_backoff_secs: u64,
    },
}

fn tailer_supervisor_decision(
    tail_failed: bool,
    current_backoff_secs: u64,
    max_backoff_secs: u64,
) -> TailerSupervisorStep {
    if tail_failed {
        TailerSupervisorStep::Restart {
            sleep_secs: current_backoff_secs,
            next_backoff_secs: current_backoff_secs
                .saturating_mul(2)
                .min(max_backoff_secs.max(1)),
        }
    } else {
        TailerSupervisorStep::ResetBackoff {
            next_backoff_secs: 1,
        }
    }
}

/// #1: map one publish result to the loop's next step. This is the actual
/// decision point `tail_source` executes per event — kept free of `self` so
/// the abort-before-offset-persist contract is unit-testable.
fn tail_source_publish_decision(
    label: &str,
    source_offset: &str,
    publish_result: Result<(i32, i64), String>,
) -> TailSourceStep {
    match publish_result {
        Ok((partition, offset)) => TailSourceStep::Publish { partition, offset },
        Err(err) => TailSourceStep::Abort(tail_source_abort_reason(label, source_offset, &err)),
    }
}

/// #9: which exactly-once modes need the stale-'publishing' sweep. Every
/// mode that tracks `delivery_state` can strand rows in 'publishing' when an
/// in-flight publish is dropped (crash or delivery timeout) — StateMachine
/// exactly like KafkaTransactional. AtLeastOnce rows stay 'pending' until the
/// ack deletes them, so there is nothing to sweep.
fn indoubt_sweep_applies(mode: CdcExactlyOnceMode) -> bool {
    mode != CdcExactlyOnceMode::AtLeastOnce
}

/// Read only positions beyond the last committed prefix. Timestamp/UUID are
/// public metadata and cannot establish a safe publication cursor. `$2` is the
/// committed head read just before the poll: the allocator holds the head row
/// lock until commit, so every position at or below it is final and a poll
/// that returns a short page has read the whole topic range up to it.
/// `$3...` bind the topic pattern's SQL form.
fn replay_sql_from_anchor(
    journal_relation: &str,
    filter: &super::topic_filter::TopicFilter,
    limit: i64,
) -> (String, Vec<String>) {
    let (predicate, binds) = filter.sql("topic", 3);
    (
        format!(
            "SELECT event_id, topic, partition_key, payload, published_at, journal_position \
             FROM {journal_relation} WHERE journal_position > $1 AND journal_position <= $2 \
             AND {predicate} ORDER BY journal_position ASC LIMIT {limit}"
        ),
        binds,
    )
}

/// One subscriber's ordered journal read, compiled once per stream.
pub(super) struct JournalTail {
    pub(super) sql: String,
    pub(super) binds: Vec<String>,
    limit: usize,
    catalog: Arc<SystemCatalogConfig>,
}

impl JournalTail {
    pub(super) fn new(catalog: Arc<SystemCatalogConfig>, topic_pattern: &str, limit: i64) -> Self {
        let filter = super::topic_filter::TopicFilter::compile(topic_pattern);
        let (sql, binds) = replay_sql_from_anchor(&catalog.cdc_journal_relation(), &filter, limit);
        Self {
            sql,
            binds,
            limit: usize::try_from(limit).unwrap_or(usize::MAX),
            catalog,
        }
    }
}

/// The result of one journal poll. `scanned` counts rows the database
/// returned for the topic pattern (matched or filtered later by scope);
/// `reached` is set when the poll read everything up to the committed head,
/// which then becomes the cursor even if no row matched.
pub(super) struct PollOutcome {
    pub(super) envelopes: Vec<CdcEnvelope>,
    pub(super) scanned: usize,
    pub(super) reached: Option<i64>,
}

/// The poll outcome when the committed head is not past the cursor: exactly
/// what the `(cursor, head]` range read would produce (no rows, cursor
/// reached), without issuing it. `None` when there may be rows to read.
fn idle_poll_outcome(head: i64, cursor_position: i64, limit: usize) -> Option<PollOutcome> {
    (head <= cursor_position).then(|| PollOutcome {
        envelopes: Vec::new(),
        scanned: 0,
        reached: (0 < limit).then_some(cursor_position),
    })
}

/// Default per-stream journal poll cadence (StreamCdc / PublishCDC live tail).
pub(crate) const DEFAULT_CDC_STREAM_JOURNAL_POLL_MS: u64 = 500;
/// Env knob for [`stream_journal_poll_interval`].
const CDC_STREAM_JOURNAL_POLL_ENV: &str = "UDB_CDC_STREAM_JOURNAL_POLL_MS";

/// How often each live CDC stream polls the durable journal as its backstop
/// (`UDB_CDC_STREAM_JOURNAL_POLL_MS`, default 500 ms). Resolved once per process.
pub(super) fn stream_journal_poll_interval() -> std::time::Duration {
    static MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    std::time::Duration::from_millis(*MS.get_or_init(|| {
        super::resolve_poll_interval_ms(
            std::env::var(CDC_STREAM_JOURNAL_POLL_ENV).ok().as_deref(),
            DEFAULT_CDC_STREAM_JOURNAL_POLL_MS,
        )
    }))
}

/// Progress markers after replay: at most one per this interval...
const PROGRESS_MARKER_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
/// ...unless the cursor moved at least this many positions since the last one.
const PROGRESS_MARKER_STRIDE: i64 = 1_000;

/// The live-loop progress marker due after a poll, if any. A marker is only
/// worth sending when the cursor passed rows the subscriber never saw; one at
/// the position of the last delivered event would say nothing new.
fn live_progress_marker(
    reached: Option<i64>,
    last_yielded_position: i64,
    last_marker_position: i64,
    last_marker_at: std::time::Instant,
) -> Option<i64> {
    let reached = reached?;
    (reached > last_yielded_position
        && (last_marker_at.elapsed() >= PROGRESS_MARKER_INTERVAL
            || reached - last_marker_position >= PROGRESS_MARKER_STRIDE))
        .then_some(reached)
}

/// Bounded per-stream de-dup window for `stream_cdc`'s hybrid delivery: returns
/// `true` if `id` is newly admitted (first time seen), `false` if it was already
/// delivered (via the other source). Evicts the oldest id past `window`. This is
/// request-scoped loop state for one subscription, NOT a shared store.
fn cdc_dedup_admit(
    seen: &mut std::collections::HashSet<String>,
    order: &mut std::collections::VecDeque<String>,
    id: &str,
    window: usize,
) -> bool {
    if !seen.insert(id.to_string()) {
        return false;
    }
    order.push_back(id.to_string());
    if order.len() > window {
        if let Some(old) = order.pop_front() {
            seen.remove(&old);
        }
    }
    true
}

/// Whether a journal row may be delivered to a subscriber: its topic matches the
/// pattern, a current topic policy allows it, and its payload is inside the
/// subscriber's tenant and project. Shared by streams and consumer groups.
#[allow(clippy::too_many_arguments)]
pub(super) fn journal_row_in_scope(
    matcher: &WildMatch,
    topic: &str,
    payload: &serde_json::Value,
    tenant_scope: &str,
    project_scope: &str,
    privileged: bool,
    policy_snapshot: &TopicPolicySnapshot,
) -> bool {
    matcher.matches(topic)
        && (!policy_snapshot.configured()
            || policy_snapshot
                .active_policy_for(topic, tenant_scope, project_scope, privileged)
                .is_some())
        && payload_value_matches_stream_scope(
            topic,
            payload,
            tenant_scope,
            project_scope,
            privileged,
            policy_snapshot.active_topic_is_policy_owned(topic),
        )
}

/// Poll the durable `cdc_journal` for rows after the cursor position, applying
/// the same topic-pattern + tenant/project scope filters as the live path and the
/// shared de-dup window. Only rows whose topic matches the pattern are read; the
/// cursor advances past every returned row (in scope or not) and, when the page
/// is short, to the committed head the poll was bounded by. This is the
/// cross-replica, race-free backstop behind the in-process broadcast fast-path.
#[allow(clippy::too_many_arguments)]
pub(super) async fn cdc_journal_poll(
    pool: &PgPool,
    tail: &JournalTail,
    cursor_position: &mut i64,
    matcher: &WildMatch,
    tenant_scope: &str,
    project_scope: &str,
    privileged: bool,
    policy_snapshot: &TopicPolicySnapshot,
    seen: &mut std::collections::HashSet<String>,
    order: &mut std::collections::VecDeque<String>,
    window: usize,
) -> Result<PollOutcome, tonic::Status> {
    let head = super::journal::head(pool, &tail.catalog)
        .await
        .map_err(|err| cdc_stream_journal_unavailable("journal_head", &err))?;
    // Nothing committed past the cursor: the range read below is bounded by
    // `(cursor, head]` and would return no rows, so skip it. Same outcome as a
    // zero-row page; an idle stream costs one primary-key read per tick.
    if let Some(idle) = idle_poll_outcome(head, *cursor_position, tail.limit) {
        return Ok(idle);
    }
    let mut out = Vec::new();
    let mut scanned = 0usize;
    let mut query = sqlx::query(&tail.sql).bind(*cursor_position).bind(head);
    for value in &tail.binds {
        query = query.bind(value);
    }
    let mut rows = query.fetch(pool);
    while let Some(row) = tokio_stream::StreamExt::next(&mut rows).await {
        let record = row.map_err(|err| cdc_stream_journal_unavailable("journal_poll", &err))?;
        // Decode the ENTIRE durable row before advancing. A corrupt/shape-drifted
        // row must terminate the stream so reconnect can retry after repair; it
        // must never be skipped while the cursor permanently moves beyond it.
        let event_id: Uuid = record
            .try_get("event_id")
            .map_err(|err| cdc_stream_journal_decode_status("event_id", &err))?;
        let published_at: DateTime<Utc> = record
            .try_get("published_at")
            .map_err(|err| cdc_stream_journal_decode_status("published_at", &err))?;
        let topic: String = record
            .try_get("topic")
            .map_err(|err| cdc_stream_journal_decode_status("topic", &err))?;
        let payload: serde_json::Value = record
            .try_get("payload")
            .map_err(|err| cdc_stream_journal_decode_status("payload", &err))?;
        let partition_key: String = record
            .try_get("partition_key")
            .map_err(|err| cdc_stream_journal_decode_status("partition_key", &err))?;

        let position: i64 = record
            .try_get("journal_position")
            .map_err(|err| cdc_stream_journal_decode_status("journal_position", &err))?;
        if position <= *cursor_position {
            return Err(crate::runtime::executor_utils::internal_status(
                "cdc",
                "stream_journal_cursor",
                "CDC journal position failed to advance",
            ));
        }
        // Decode every field before advancing, including foreign rows.
        *cursor_position = position;
        scanned += 1;
        if !journal_row_in_scope(
            matcher,
            &topic,
            &payload,
            tenant_scope,
            project_scope,
            privileged,
            policy_snapshot,
        ) {
            continue;
        }
        let id = event_id.to_string();
        if !cdc_dedup_admit(seen, order, &id, window) {
            continue;
        }
        out.push(CdcEnvelope {
            event_id: id,
            topic,
            partition_key,
            payload_json: payload.to_string(),
            published_at,
            journal_position: position,
            progress_only: false,
        });
    }
    // A short page read every committed row of the pattern up to the head.
    let reached = (scanned < tail.limit).then(|| {
        *cursor_position = (*cursor_position).max(head);
        *cursor_position
    });
    Ok(PollOutcome {
        envelopes: out,
        scanned,
        reached,
    })
}

/// Rows one retention batch deletes. How many batches one sweep runs per tick
/// follows `UDB_CDC_JOURNAL_SWEEP_MAX_ROWS` (default 100000 rows, 20 batches).
const JOURNAL_RETENTION_BATCH: i64 = 5_000;

/// Batches of [`JOURNAL_RETENTION_BATCH`] rows that delete at most `max_rows`
/// rows (at least one batch).
fn retention_batches_for(max_rows: u64) -> usize {
    (max_rows.div_ceil(JOURNAL_RETENTION_BATCH as u64)).max(1) as usize
}

/// One retention batch over the dead-lettered journal rows. Binds: `$1` age
/// in seconds, `$2` batch size. A `dlq` row goes once it is older than the
/// age, is not the newest row of its topic, and the DLQ table holds no
/// unresolved entry (`OPEN`, `RETRYING`, `QUARANTINED`) for its event, so an
/// event an operator has not dealt with keeps its journal evidence.
fn journal_dlq_retention_sweep_sql(journal_relation: &str, dlq_relation: &str) -> String {
    format!(
        "DELETE FROM {journal_relation} WHERE ctid = ANY(ARRAY( \
           SELECT j.ctid FROM {journal_relation} j \
           WHERE j.published_at < NOW() - make_interval(secs => $1::double precision) \
             AND j.delivery_state = 'dlq' \
             AND EXISTS (SELECT 1 FROM {journal_relation} n \
                         WHERE n.topic = j.topic AND n.journal_position > j.journal_position) \
             AND NOT EXISTS (SELECT 1 FROM {dlq_relation} d \
                             WHERE d.event_id = j.event_id \
                               AND d.status IN ('OPEN', 'RETRYING', 'QUARANTINED')) \
           ORDER BY j.published_at LIMIT $2))"
    )
}

/// One retention batch over the CDC journal. Binds: `$1` age in seconds,
/// `$2` batch size, then (override pass) `$3` the position floor, then the
/// pattern's SQL form. A row is deletable when it is `published` or `acked`
/// (dead-lettered rows are operator evidence), older than the age, and not the
/// newest row of its topic, so a topic's head event always stays resolvable as
/// an anonymous resume point. An override pass also requires the row to be at or
/// below `floor`, the lowest position a live named consumer has acked.
/// Deletes go through `ctid` in `published_at` order so each batch is bounded.
fn journal_retention_sweep_sql(
    journal_relation: &str,
    pattern: Option<&super::topic_filter::TopicFilter>,
    scope: Option<&super::topic_filter::TopicFilter>,
) -> (String, Vec<String>) {
    let mut predicate = String::new();
    let mut binds = Vec::new();
    let mut next_bind = 3;
    if let Some(pattern) = pattern {
        predicate.push_str(" AND j.journal_position <= $3");
        next_bind = 4;
        let (sql, values) = pattern.sql("j.topic", next_bind);
        predicate.push_str(&format!(" AND {sql}"));
        next_bind += values.len();
        binds.extend(values);
    }
    if let Some(scope) = scope {
        let (sql, values) = scope.sql("j.topic", next_bind);
        predicate.push_str(&format!(" AND {sql}"));
        binds.extend(values);
    }
    (
        format!(
            "DELETE FROM {journal_relation} WHERE ctid = ANY(ARRAY( \
               SELECT j.ctid FROM {journal_relation} j \
               WHERE j.published_at < NOW() - make_interval(secs => $1::double precision) \
                 AND j.delivery_state IN ('published', 'acked') \
                 AND EXISTS (SELECT 1 FROM {journal_relation} n \
                             WHERE n.topic = j.topic AND n.journal_position > j.journal_position){predicate} \
               ORDER BY j.published_at LIMIT $2))"
        ),
        binds,
    )
}

/// Per-subscription delivery options for `CdcEngine::stream_cdc_with_cursor`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CdcStreamOptions {
    /// Interleave progress markers (`journal::progress_envelope`): one when
    /// replay catches up, then while live whenever the cursor passed rows this
    /// subscriber did not receive, at most every few seconds or every
    /// thousand positions. Only a caller that recognizes them opts in.
    pub(crate) progress_markers: bool,
}

/// Which journal rows a retention sweep may remove.
#[derive(Debug, Clone, Default)]
pub(crate) struct JournalRetention {
    /// Age for every topic; `None` skips the global pass.
    pub(crate) global_secs: Option<u64>,
    /// Shorter ages for topic patterns, bounded by the named-consumer floor.
    pub(crate) overrides: Vec<(String, u64)>,
    /// Restrict every pass to topics matching this pattern. The leader's
    /// sweep leaves it unset; it lets one caller prune its own topics only.
    pub(crate) only_topics: Option<String>,
}

/// Whether a named consumer subscribed with `cursor_pattern` could read rows of
/// `override_pattern`. Two wildcard languages are not proven disjoint, so they
/// count as overlapping and the consumer keeps protecting the rows.
fn consumer_may_read(cursor_pattern: &str, override_pattern: &str) -> bool {
    let has_wildcard = |pattern: &str| pattern.contains(['*', '?']);
    match (has_wildcard(cursor_pattern), has_wildcard(override_pattern)) {
        (false, _) => WildMatch::new(override_pattern).matches(cursor_pattern),
        (_, false) => WildMatch::new(cursor_pattern).matches(override_pattern),
        (true, true) => true,
    }
}

/// F-7: prune idempotency-dedup rows older than the dedup window. After the TTL a
/// replay is treated as fresh anyway, so keeping the row is pure unbounded growth
/// (the table previously had NO sweeper — the `(tenant_id, project_id, created_at)`
/// index existed as if a purge were planned but was never written).
///
/// One bounded batch: `$1` the TTL in seconds, `$2` the batch size. The rows
/// are found through the `created_at` index, so a large backlog is removed in
/// short transactions over several ticks instead of one huge delete that scans
/// the whole table.
fn idempotency_retention_sweep_sql(idempotency_relation: &str) -> String {
    format!(
        "DELETE FROM {idempotency_relation} WHERE ctid = ANY(ARRAY( \
           SELECT ctid FROM {idempotency_relation} \
           WHERE created_at < NOW() - make_interval(secs => $1::double precision) \
           ORDER BY created_at LIMIT $2))"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use serde_json::json;

    #[test]
    fn idle_journal_poll_skips_the_range_read_with_the_same_outcome() {
        // Head not past the cursor: the (cursor, head] read could return nothing.
        for (head, cursor) in [(10, 10), (7, 10), (0, 0)] {
            let idle = idle_poll_outcome(head, cursor, 1_000).expect("idle poll");
            assert!(idle.envelopes.is_empty());
            assert_eq!(idle.scanned, 0);
            assert_eq!(
                idle.reached,
                Some(cursor),
                "cursor never regresses to the head"
            );
        }
        // New rows committed: the range read must run.
        assert!(idle_poll_outcome(11, 10, 1_000).is_none());
    }

    #[test]
    fn stream_journal_poll_interval_env_keeps_a_positive_default() {
        assert_eq!(super::super::resolve_poll_interval_ms(None, 500), 500);
        assert_eq!(
            super::super::resolve_poll_interval_ms(Some(" 100 "), 500),
            100
        );
        assert_eq!(super::super::resolve_poll_interval_ms(Some("0"), 500), 500);
        assert_eq!(
            super::super::resolve_poll_interval_ms(Some("fast"), 500),
            500
        );
        assert_eq!(DEFAULT_CDC_STREAM_JOURNAL_POLL_MS, 500);
    }

    fn stream_policy(pattern: &str, tenant: &str, project: &str, enabled: bool) -> TopicPolicy {
        TopicPolicy {
            policy_id: 1,
            topic: pattern.to_string(),
            tenant_id: tenant.to_string(),
            owning_project: project.to_string(),
            owning_service: "billing".to_string(),
            schema_uri: String::new(),
            redaction_mode: "mask".to_string(),
            redaction_version: 1,
            retention_class: "standard".to_string(),
            max_retry_attempts: 3,
            retry_delay_secs: vec![],
            dlq_enabled: true,
            enabled,
        }
    }

    #[test]
    fn stream_policy_reload_failure_is_not_an_empty_allowlist() {
        let status = ensure_cdc_stream_policy_current(
            &TopicPolicySnapshot::unavailable(),
            "billing.*",
            "tenant-a",
            "project-a",
            false,
        )
        .expect_err("unavailable snapshot must fail closed");
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn stream_policy_disable_and_scope_change_revoke_admission() {
        let disabled = TopicPolicySnapshot {
            policies: vec![stream_policy("billing.*", "tenant-a", "project-a", false)],
            generation: 2,
            loaded_at_unix: 1,
            available: true,
        };
        let status = ensure_cdc_stream_policy_current(
            &disabled,
            "billing.invoice.v1",
            "tenant-a",
            "project-a",
            false,
        )
        .expect_err("disabled policy must revoke an exact stream");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);

        let moved = TopicPolicySnapshot {
            policies: vec![stream_policy("billing.*", "tenant-b", "project-b", true)],
            generation: 3,
            loaded_at_unix: 2,
            available: true,
        };
        let status = ensure_cdc_stream_policy_current(
            &moved,
            "billing.invoice.v1",
            "tenant-a",
            "project-a",
            false,
        )
        .expect_err("ownership change must revoke the former scope");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    fn decode_detail(status: &tonic::Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present")
            .to_bytes()
            .expect("typed detail trailer decodes to bytes");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_cdc_stream_policy_detail(
        status: &tonic::Status,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "cdc_stream");
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn cdc_stream_scope_denials_carry_policy_detail() {
        let missing_scope =
            cdc_stream_policy_status("cdc_read_scope_required", "Missing udb:cdc:read scope");
        assert_cdc_stream_policy_detail(
            &missing_scope,
            "cdc_read_scope_required",
            "Missing udb:cdc:read scope",
        );

        let missing_tenant = cdc_stream_policy_status(
            "tenant_scope_required",
            "tenant_id is required to stream tenant-scoped CDC topics",
        );
        assert_cdc_stream_policy_detail(
            &missing_tenant,
            "tenant_scope_required",
            "tenant_id is required to stream tenant-scoped CDC topics",
        );
    }

    #[test]
    fn cdc_stream_read_scope_gate_is_shared_by_open_and_revalidation() {
        for scope in ["udb:cdc:subscribe", "udb:cdc:read", "udb:*", "*"] {
            CdcEngine::ensure_stream_read_scope(&[scope.to_string()])
                .expect("canonical CDC scope admits subscription");
        }
        let denied = CdcEngine::ensure_stream_read_scope(&["udb:read".to_string()])
            .expect_err("unrelated scope must not retain a CDC subscription");
        assert_cdc_stream_policy_detail(
            &denied,
            "cdc_read_scope_required",
            "Missing udb:cdc:read scope",
        );
    }

    #[test]
    fn tenant_scoped_stream_filter_rejects_missing_tenant() {
        assert!(!payload_value_matches_stream_scope(
            "udb.storage.file.created.v1",
            &json!({"event_id": "e1"}),
            "tenant-a",
            "",
            false,
            false,
        ));
    }

    #[test]
    fn tenant_scoped_stream_filter_rejects_other_tenant() {
        assert!(!payload_value_matches_stream_scope(
            "udb.storage.file.created.v1",
            &json!({"tenant_id": "tenant-b", "project_id": "project-a"}),
            "tenant-a",
            "project-a",
            false,
            false,
        ));
    }

    #[test]
    fn shared_table_events_reach_every_tenant_within_the_project() {
        let shared = crate::broker::SHARED_TENANT_MARKER;
        for topic in ["udb.terminology.concept.changed.v1", "app.concept.changed"] {
            for tenant in ["tenant-a", "tenant-b"] {
                assert!(
                    payload_value_matches_stream_scope(
                        topic,
                        &json!({"tenant_id": shared, "project_id": "project-a"}),
                        tenant,
                        "project-a",
                        false,
                        false,
                    ),
                    "{topic} {tenant}"
                );
            }
            // Another project's subscriber still does not see it.
            assert!(!payload_value_matches_stream_scope(
                topic,
                &json!({"tenant_id": shared, "project_id": "project-a"}),
                "tenant-a",
                "project-b",
                false,
                false,
            ));
            // An unscoped, unprivileged subscriber does not either.
            assert!(!payload_value_matches_stream_scope(
                topic,
                &json!({"tenant_id": shared, "project_id": "project-a"}),
                "",
                "",
                false,
                false,
            ));
        }
        // A tenant event still never reaches another tenant.
        assert!(!payload_value_matches_stream_scope(
            "app.concept.changed",
            &json!({"tenant_id": "tenant-b"}),
            "tenant-a",
            "",
            false,
            false,
        ));
    }

    #[test]
    fn tenant_scoped_stream_filter_accepts_matching_tenant_project() {
        assert!(payload_value_matches_stream_scope(
            "udb.storage.file.created.v1",
            &json!({"tenant_id": "tenant-a", "project_id": "project-a"}),
            "tenant-a",
            "project-a",
            false,
            false,
        ));
    }

    #[test]
    fn non_tenant_topic_stream_filter_does_not_require_udb_scope_fields() {
        assert!(payload_value_matches_stream_scope(
            "app.customer.changed",
            &json!({}),
            "",
            "",
            false,
            false,
        ));
    }

    /// #8: a tenant-A event on a non-`udb.` topic must never reach a
    /// tenant-B subscriber — the topic prefix is not a tenant bypass.
    #[test]
    fn non_udb_topic_rejects_cross_tenant_event() {
        assert!(!payload_value_matches_stream_scope(
            "app.customer.changed",
            &json!({"tenant_id": "tenant-a"}),
            "tenant-b",
            "",
            false,
            false,
        ));
        // Matching tenant still passes.
        assert!(payload_value_matches_stream_scope(
            "app.customer.changed",
            &json!({"tenant_id": "tenant-a"}),
            "tenant-a",
            "",
            false,
            false,
        ));
        // An unscoped non-privileged subscriber must not see tenant-stamped
        // events either (fail closed).
        assert!(!payload_value_matches_stream_scope(
            "app.customer.changed",
            &json!({"tenant_id": "tenant-a"}),
            "",
            "",
            false,
            false,
        ));
        // A privileged unscoped admin stream still receives everything.
        assert!(payload_value_matches_stream_scope(
            "app.customer.changed",
            &json!({"tenant_id": "tenant-a"}),
            "",
            "",
            true,
            false,
        ));
    }

    /// #8: a topic owned by an active topic policy is tenant-scoped even
    /// without the `udb.` prefix — missing tenant payloads are rejected.
    #[test]
    fn policy_owned_topic_is_tenant_scoped() {
        assert!(!payload_value_matches_stream_scope(
            "app.invoice.created",
            &json!({"event_id": "e1"}),
            "tenant-a",
            "",
            false,
            true,
        ));
        assert!(payload_value_matches_stream_scope(
            "app.invoice.created",
            &json!({"tenant_id": "tenant-a"}),
            "tenant-a",
            "",
            false,
            true,
        ));
        // Unparseable payloads on policy-owned topics fail closed too.
        assert!(!payload_string_matches_stream_scope(
            "app.invoice.created",
            "not-json",
            "tenant-a",
            "",
            false,
            true,
        ));
    }

    /// #8: malformed payloads on non-`udb.` topics fail closed too. The
    /// stream filter cannot prove tenant ownership, so it must not pass the
    /// event through just because the topic lacks the native `udb.` prefix.
    #[test]
    fn non_udb_topic_rejects_malformed_payload() {
        assert!(!payload_string_matches_stream_scope(
            "app.customer.changed",
            "not-json",
            "tenant-a",
            "",
            false,
            false,
        ));
        assert!(!payload_string_matches_stream_scope(
            "app.customer.changed",
            "not-json",
            "",
            "",
            false,
            false,
        ));
        assert!(!payload_string_matches_stream_scope(
            "app.customer.changed",
            "not-json",
            "",
            "",
            true,
            false,
        ));
    }

    /// H5 bounded scan: the durable-resume scan keeps paging while it still needs
    /// in-scope rows AND has not burned its total-scan ceiling. On a busy shared
    /// topic where a tenant's own rows are sparse, the ceiling — not an empty
    /// `limit` window — is what stops the walk, so the tenant's replay is never
    /// silently truncated by co-tenant rows crowding the first page.
    #[test]
    fn replay_scan_pages_until_limit_or_ceiling() {
        let limit = 5i64;
        let ceiling = limit * REPLAY_SCAN_PAGES;
        // Fresh scan: nothing collected, nothing scanned — wants a page.
        assert!(replay_scan_wants_page(0, 0, limit, ceiling));
        // Partway: some in-scope rows collected but under the limit — keep paging
        // to gather this tenant's remaining missed events past the shared window.
        assert!(replay_scan_wants_page(2, 40, limit, ceiling));
        // Enough in-scope rows collected — stop even though the ceiling is untouched.
        assert!(!replay_scan_wants_page(limit as usize, 3, limit, ceiling));
        assert!(!replay_scan_wants_page(
            (limit + 1) as usize,
            3,
            limit,
            ceiling
        ));
        // Ceiling burned before `limit` in-scope rows were found (a low-backlog
        // tenant on a busy topic): stop rather than walk the whole journal.
        assert!(!replay_scan_wants_page(1, ceiling, limit, ceiling));
        assert!(!replay_scan_wants_page(1, ceiling + 10, limit, ceiling));
    }

    /// #1: a publish failure must abort the tail instead of falling through
    /// to the next event — otherwise a later success would persist a LATER
    /// offset and the failed event would be lost forever. This drives
    /// `tail_source_publish_decision`, the function `tail_source`'s loop
    /// actually executes per event: an `Err` yields `Abort`, and in the real
    /// loop the `Abort` arm `return`s before the journal insert and the
    /// source-offset upsert (both are only reachable through `Publish`), so
    /// no offset persistence can ever follow a failed publish.
    #[test]
    fn tail_source_publish_failure_aborts_before_later_offsets_persist() {
        match tail_source_publish_decision("mysql-main", "offset-2", Err("broker down".to_string()))
        {
            TailSourceStep::Abort(reason) => {
                assert!(reason.contains("mysql-main"), "got: {reason}");
                assert!(reason.contains("offset-2"), "got: {reason}");
                assert!(reason.contains("broker down"), "got: {reason}");
                assert!(reason.contains("last persisted offset"), "got: {reason}");
            }
            TailSourceStep::Publish { partition, offset } => {
                panic!("Err publish result must abort, got Publish({partition}, {offset})")
            }
        }

        // A confirmed publish carries the broker coordinates the journal
        // row (and only then the offset upsert) needs.
        assert_eq!(
            tail_source_publish_decision("mysql-main", "offset-1", Ok((3, 42))),
            TailSourceStep::Publish {
                partition: 3,
                offset: 42
            }
        );
    }

    /// #1.4: outbox/Kafka mid-message failures must retry the same event
    /// instead of acking/deleting it. `await_and_ack_delivery` routes the
    /// broker result through this decision point: only `Finish` can call
    /// `finish_published_event`; `RetryPending` calls `fail_pending`, which
    /// marks the row back to `pending` and drops the idempotency claim.
    #[cfg(feature = "kafka")]
    #[test]
    fn outbox_delivery_failure_retries_pending_not_ack() {
        assert_eq!(
            outbox_delivery_decision(Ok((2, 99))),
            OutboxDeliveryStep::Finish {
                partition: 2,
                offset: 99
            }
        );

        match outbox_delivery_decision(Err("broker disconnected mid-message".to_string())) {
            OutboxDeliveryStep::RetryPending(reason) => {
                assert!(reason.contains("broker disconnected"), "got: {reason}");
            }
            OutboxDeliveryStep::Finish { partition, offset } => {
                panic!("failed Kafka delivery must retry, got Finish({partition}, {offset})")
            }
        }

        match outbox_delivery_decision(Err("kafka delivery future canceled".to_string())) {
            OutboxDeliveryStep::RetryPending(reason) => {
                assert!(reason.contains("canceled"), "got: {reason}");
            }
            OutboxDeliveryStep::Finish { partition, offset } => {
                panic!("canceled Kafka delivery must retry, got Finish({partition}, {offset})")
            }
        }
    }

    /// #1.4: a broker-store/network drop that makes `tail_outbox`
    /// return `Err` must restart with bounded backoff. A clean return
    /// resets the backoff for the next transient failure.
    #[cfg(feature = "kafka")]
    #[test]
    fn tailer_supervisor_restarts_failed_tail_with_bounded_backoff() {
        assert_eq!(
            tailer_supervisor_decision(true, 1, 60),
            TailerSupervisorStep::Restart {
                sleep_secs: 1,
                next_backoff_secs: 2,
            }
        );
        assert_eq!(
            tailer_supervisor_decision(true, 32, 60),
            TailerSupervisorStep::Restart {
                sleep_secs: 32,
                next_backoff_secs: 60,
            }
        );
        assert_eq!(
            tailer_supervisor_decision(true, 60, 60),
            TailerSupervisorStep::Restart {
                sleep_secs: 60,
                next_backoff_secs: 60,
            }
        );
        assert_eq!(
            tailer_supervisor_decision(false, 60, 60),
            TailerSupervisorStep::ResetBackoff {
                next_backoff_secs: 1,
            }
        );
    }

    /// #9: the in-doubt sweep applies to every mode that tracks
    /// `delivery_state` — StateMachine rows can get stuck in 'publishing'
    /// exactly like KafkaTransactional ones. Only AtLeastOnce (rows stay
    /// 'pending' until deleted) has nothing to sweep.
    #[test]
    fn indoubt_sweep_applies_to_all_state_tracked_modes() {
        assert!(indoubt_sweep_applies(CdcExactlyOnceMode::StateMachine));
        assert!(indoubt_sweep_applies(
            CdcExactlyOnceMode::KafkaTransactional
        ));
        assert!(!indoubt_sweep_applies(CdcExactlyOnceMode::AtLeastOnce));
    }

    /// #19: replay reads from the durable cdc_journal (outbox rows are
    /// deleted on ack, so the outbox cannot serve a reconnect gap), and an
    /// absent anchor falls back to a time-cursor over the retained window
    /// instead of returning nothing.
    #[test]
    fn replay_sql_reads_cdc_journal() {
        let all = super::super::topic_filter::TopicFilter::compile("*");
        let (anchored, binds) = replay_sql_from_anchor("udb_system.udb_cdc_journal", &all, 10_000);
        assert!(anchored.contains("FROM udb_system.udb_cdc_journal"));
        assert!(anchored.contains("journal_position > $1 AND journal_position <= $2"));
        assert!(anchored.contains("ORDER BY journal_position ASC LIMIT 10000"));
        assert!(!anchored.contains("outbox"));
        assert!(binds.is_empty());
    }

    /// The tail reads only the pattern's topics, so a quiet topic on a busy
    /// journal is not a full scan.
    #[test]
    fn replay_sql_filters_by_topic_pattern() {
        let exact = super::super::topic_filter::TopicFilter::compile("udb.lock.acquired.v1");
        let (sql, binds) = replay_sql_from_anchor("j", &exact, 1_000);
        assert!(sql.contains("AND topic = $3 ORDER BY"), "{sql}");
        assert_eq!(binds, vec!["udb.lock.acquired.v1".to_string()]);
        let prefix = super::super::topic_filter::TopicFilter::compile("virtued.*.recorded.v1");
        let (sql, binds) = replay_sql_from_anchor("j", &prefix, 1_000);
        assert!(
            sql.contains(
                "topic COLLATE \"C\" >= $3 AND topic COLLATE \"C\" < $4 AND topic LIKE $5 ESCAPE"
            ),
            "{sql}"
        );
        assert_eq!(binds.len(), 3);
    }

    #[test]
    fn live_progress_marker_needs_unseen_progress_and_a_due_time_or_stride() {
        let now = std::time::Instant::now();
        let stale = now - PROGRESS_MARKER_INTERVAL;
        // Nothing passed since the last real event or marker: no marker.
        assert_eq!(live_progress_marker(Some(10), 10, 0, stale), None);
        // The poll did not reach the head: no marker.
        assert_eq!(live_progress_marker(None, 10, 0, stale), None);
        // Progress, but neither the interval nor the stride elapsed.
        assert_eq!(live_progress_marker(Some(20), 10, 10, now), None);
        // Interval elapsed.
        assert_eq!(live_progress_marker(Some(20), 10, 10, stale), Some(20));
        // Stride passed.
        assert_eq!(
            live_progress_marker(Some(10 + PROGRESS_MARKER_STRIDE), 10, 10, now),
            Some(10 + PROGRESS_MARKER_STRIDE)
        );
    }

    /// Retention removes published and acked rows past their age, never
    /// dead-lettered rows and never a topic's newest row, in bounded batches.
    /// The behavior runs against Postgres in
    /// `cdc::live_tests::live_journal_retention_keeps_topic_heads_dlq_and_consumer_floor`.
    #[test]
    fn journal_retention_sweep_targets_aged_published_and_acked_rows() {
        let (sql, binds) = journal_retention_sweep_sql("udb_system.udb_cdc_journal", None, None);
        assert!(sql.starts_with("DELETE FROM udb_system.udb_cdc_journal WHERE ctid = ANY(ARRAY("));
        assert!(sql.contains("delivery_state IN ('published', 'acked')"));
        assert!(sql.contains("make_interval(secs => $1::double precision)"));
        assert!(sql.contains("n.topic = j.topic AND n.journal_position > j.journal_position"));
        assert!(sql.contains("ORDER BY j.published_at LIMIT $2"));
        assert!(!sql.contains("'dlq'"));
        assert!(!sql.contains("outbox"));
        assert!(!sql.contains("udb_cdc_journal_heads"));
        assert!(!sql.contains("$3"));
        assert!(binds.is_empty());

        let lock = super::super::topic_filter::TopicFilter::compile("udb.lock.*");
        let scope = super::super::topic_filter::TopicFilter::compile("udb.lock.acquired.v1");
        let (sql, binds) = journal_retention_sweep_sql("j", Some(&lock), Some(&scope));
        assert!(sql.contains("AND j.journal_position <= $3"), "{sql}");
        assert!(
            sql.contains("j.topic COLLATE \"C\" >= $4 AND j.topic COLLATE \"C\" < $5"),
            "{sql}"
        );
        assert!(sql.contains("AND j.topic = $6"), "{sql}");
        assert_eq!(
            binds,
            vec![
                "udb.lock.".to_string(),
                "udb.lock/".to_string(),
                "udb.lock.acquired.v1".to_string()
            ]
        );
    }

    /// Dead-lettered journal rows age out too, but never the topic head and
    /// never while the DLQ still holds an unresolved entry for the event; the
    /// idempotency sweep and the journal sweep are bounded batches.
    #[test]
    fn dlq_journal_rows_and_idempotency_keys_are_swept_in_batches() {
        let sql = journal_dlq_retention_sweep_sql("j_rel", "dlq_rel");
        assert!(sql.starts_with("DELETE FROM j_rel WHERE ctid = ANY(ARRAY("));
        assert!(sql.contains("j.delivery_state = 'dlq'"));
        assert!(sql.contains("n.topic = j.topic AND n.journal_position > j.journal_position"));
        assert!(sql.contains("FROM dlq_rel d"));
        assert!(sql.contains("d.status IN ('OPEN', 'RETRYING', 'QUARANTINED')"));
        assert!(sql.contains("LIMIT $2"));

        let sql = idempotency_retention_sweep_sql("idem");
        assert!(sql.starts_with("DELETE FROM idem WHERE ctid = ANY(ARRAY("));
        assert!(sql.contains("ORDER BY created_at LIMIT $2"));

        assert_eq!(retention_batches_for(100_000), 20);
        assert_eq!(retention_batches_for(1), 1);
        assert_eq!(retention_batches_for(12_000), 3);
    }

    #[test]
    fn override_floor_counts_only_consumers_that_may_read_the_topics() {
        assert!(consumer_may_read("udb.lock.acquired.v1", "udb.lock.*"));
        assert!(!consumer_may_read("udb.orders.created.v1", "udb.lock.*"));
        assert!(consumer_may_read("udb.*", "udb.lock.acquired.v1"));
        assert!(!consumer_may_read("udb.orders.*", "udb.lock.acquired.v1"));
        // Two wildcard patterns are treated as overlapping.
        assert!(consumer_may_read("udb.orders.*", "udb.lock.*"));
    }

    /// #73: DLQ rows for rejected source events use a deterministic event_id
    /// derived from (label, source, source_offset), so re-streaming the same
    /// rejected event hits `ON CONFLICT (event_id) DO NOTHING` instead of
    /// inserting a duplicate DLQ row after every supervisor restart.
    #[test]
    fn source_cdc_event_id_is_deterministic_for_dlq_dedup() {
        let evt = super::super::source::CdcEvent::insert(
            "appdb.customers",
            json!({"id": "c-1"}),
            "binlog.000001:4242",
        );
        let first = source_cdc_event_id("mysql-main", &evt);
        let second = source_cdc_event_id("mysql-main", &evt);
        assert_eq!(first, second);

        let other_offset = super::super::source::CdcEvent::insert(
            "appdb.customers",
            json!({"id": "c-1"}),
            "binlog.000001:4243",
        );
        assert_ne!(first, source_cdc_event_id("mysql-main", &other_offset));
        assert_ne!(first, source_cdc_event_id("mysql-replica", &evt));
    }
}

/// Data carried from `prepare_outbox_event` to the produce step (#81).
struct PreparedOutbox {
    event_id: Uuid,
    topic: String,
    partition_key: String,
    payload_string: String,
    created_at: DateTime<Utc>,
    lsn: i64,
    idempotency_key: String,
}

/// A prepared event whose at-least-once produce is already in flight; awaiting
/// `future` yields the delivery result so the row can be acked or retried (#81).
#[cfg(feature = "kafka")]
struct PendingDelivery {
    prepared: PreparedOutbox,
    future: rdkafka::producer::DeliveryFuture,
}

impl CdcEngine {
    // Journal delivery is available in portable builds. Redis and Kafka remain
    // optional transport dependencies rather than prerequisites for the relay.
    #[cfg(feature = "redis")]
    pub fn new(
        pool: PgPool,
        redis: Option<redis::Client>,
        kafka_brokers: &str,
        dsn: String,
        metrics: std::sync::Arc<dyn MetricsRecorder>,
        config: CdcConfig,
    ) -> Result<Self, String> {
        Self::validate_delivery_config(&config)?;
        #[cfg(feature = "kafka")]
        let kafka_producer = Self::build_kafka_producer(kafka_brokers, &config)?;
        #[cfg(not(feature = "kafka"))]
        let _ = kafka_brokers;
        let (broadcast_tx, _) = broadcast::channel(config.broadcast_capacity);
        Ok(Self {
            pool,
            redis,
            #[cfg(feature = "kafka")]
            kafka_producer,
            broadcast_tx,
            dsn,
            metrics,
            config,
            stopping: tokio::sync::watch::Sender::new(false),
            tailer: tokio::sync::Mutex::new(()),
            topic_policies: std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(
                TopicPolicySnapshot::unavailable(),
            )),
        })
    }

    #[cfg(not(feature = "redis"))]
    pub fn new(
        pool: PgPool,
        kafka_brokers: &str,
        dsn: String,
        metrics: std::sync::Arc<dyn MetricsRecorder>,
        config: CdcConfig,
    ) -> Result<Self, String> {
        Self::validate_delivery_config(&config)?;
        #[cfg(feature = "kafka")]
        let kafka_producer = Self::build_kafka_producer(kafka_brokers, &config)?;
        #[cfg(not(feature = "kafka"))]
        let _ = kafka_brokers;
        let (broadcast_tx, _) = broadcast::channel(config.broadcast_capacity);
        Ok(Self {
            pool,
            #[cfg(feature = "kafka")]
            kafka_producer,
            broadcast_tx,
            dsn,
            metrics,
            config,
            stopping: tokio::sync::watch::Sender::new(false),
            tailer: tokio::sync::Mutex::new(()),
            topic_policies: std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(
                TopicPolicySnapshot::unavailable(),
            )),
        })
    }

    fn validate_delivery_config(config: &CdcConfig) -> Result<(), String> {
        if config.journal_only && config.exactly_once_mode == CdcExactlyOnceMode::KafkaTransactional
        {
            return Err("journal-only CDC cannot use Kafka transactional delivery".into());
        }
        #[cfg(not(feature = "kafka"))]
        if !config.journal_only {
            return Err("this build requires UDB_CDC_JOURNAL_ONLY=true for CDC delivery".into());
        }
        Ok(())
    }

    #[cfg(feature = "kafka")]
    fn build_kafka_producer(
        kafka_brokers: &str,
        config: &CdcConfig,
    ) -> Result<Option<crate::runtime::config::KafkaProducer>, String> {
        if config.journal_only {
            return Ok(None);
        }
        // U21: KafkaTransactional mode is no longer fail-closed. The
        // `kafka_tx` module builds the producer with `transactional.id`
        // set and calls `init_transactions` so the broker can fence the
        // previous producer epoch and abort any in-doubt transactions
        // from the prior process. The per-event publish path wraps each
        // send in begin/commit_transaction (see kafka_tx::run_in_transaction).
        if config.exactly_once_mode == CdcExactlyOnceMode::KafkaTransactional {
            let tx_cfg = super::kafka_tx::KafkaTxConfig::from_cdc_config(kafka_brokers, config);
            return super::kafka_tx::build_transactional_producer(&tx_cfg).map(Some);
        }
        crate::runtime::config::kafka_client_config(kafka_brokers)?
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("compression.type", "lz4")
            .set("message.timeout.ms", "30000")
            .set("retries", "10")
            .set("retry.backoff.ms", "100")
            .set("linger.ms", config.producer_linger_ms.to_string())
            .set(
                "batch.num.messages",
                config.producer_batch_messages.to_string(),
            )
            .create_with_context(crate::runtime::config::QuietKafkaContext)
            .map(Some)
            .map_err(|e| e.to_string())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<CdcEnvelope> {
        self.broadcast_tx.subscribe()
    }

    /// The real fast-path sender for live journal-backstop tests. The fixture
    /// controls unrelated traffic without depending on Kafka delivery latency;
    /// expected events still come from the durable PostgreSQL journal.
    #[cfg(test)]
    pub(crate) fn broadcast_sender_for_live_test(&self) -> broadcast::Sender<CdcEnvelope> {
        self.broadcast_tx.clone()
    }

    /// Canonical fail-closed tenant/project scope check for a single CDC event,
    /// exposed as an associated fn so tenant-scoped subscriber paths OUTSIDE this
    /// module (the native LiveQuery delta forwarder) reuse the ONE tenant-leak
    /// boundary instead of carrying a second, drift-prone copy. It only delegates
    /// to the engine-tail predicate ([`payload_value_matches_stream_scope`])
    /// unchanged — the caller fixes `privileged`/`policy_scoped` for its own
    /// principal (a live-query subscriber is never a privileged unscoped admin nor
    /// a policy-scoped stream, so it passes `false`/`false`).
    pub(crate) fn event_matches_stream_scope(
        topic: &str,
        payload: &serde_json::Value,
        tenant_scope: &str,
        project_scope: &str,
        privileged: bool,
        policy_scoped: bool,
    ) -> bool {
        payload_value_matches_stream_scope(
            topic,
            payload,
            tenant_scope,
            project_scope,
            privileged,
            policy_scoped,
        )
    }

    /// Durable live-query resume: replay journalled change events for `topic` that
    /// a tenant-scoped subscriber missed, strictly AFTER the client's last-delivered
    /// `cursor_event_id`, in the journal's canonical monotonic order
    /// `(published_at, event_id)`. The cursor is resolved to its journal watermark
    /// so the replay reuses the same compound `(published_at, event_id) > (…)`
    /// anchor the cross-replica journal tail uses; a cursor we cannot resolve
    /// anchors at genesis (replay the retained backlog for the topic, bounded by
    /// `limit`). Every row is re-checked against the subscriber's tenant/project
    /// scope with the SAME fail-closed predicate as the live path
    /// ([`event_matches_stream_scope`], non-privileged/non-policy-scoped), so a
    /// foreign-tenant or tenant-less row is never replayed. Read-only over the
    /// engine pool; it does not touch the tailer/broadcast state.
    ///
    /// The journal `topic` is SHARED across tenants, so a single
    /// `LIMIT {limit}` window on a busy topic can be dominated by co-tenant rows —
    /// diluting a tenant's replay to empty and PERMANENTLY losing this tenant's own
    /// missed events that sit past that window. To avoid the lost-send, this is a
    /// BOUNDED PAGINATED scan: it fetches pages of `limit` rows past the current
    /// `(published_at, event_id)` anchor, applies the fail-closed scope filter in
    /// Rust, accumulates up to `limit` IN-SCOPE rows, and advances the anchor to
    /// EVERY scanned row (even filtered-out ones) so each page continues strictly
    /// past it — forward progress with no re-fetch loop. The scan stops when `limit`
    /// in-scope rows are collected, a short page means the backlog is drained, or a
    /// per-resume total-scan ceiling (`limit * REPLAY_SCAN_PAGES`) is hit so a
    /// low-backlog tenant on a busy shared topic never walks the whole journal.
    pub(crate) async fn journal_replay_for_scope(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        cursor_event_id: &str,
        limit: i64,
    ) -> Vec<CdcEnvelope> {
        self.journal_scan_for_scope(topic, tenant_scope, project_scope, cursor_event_id, limit)
            .await
            .0
    }

    /// The newest journalled event id for `topic` (the journal's canonical
    /// `(published_at, event_id)` order); `Ok(None)` when the topic has none.
    /// A live subscriber that tails the journal anchors here so it receives
    /// only changes committed after it subscribed.
    #[cfg(test)]
    pub(crate) async fn journal_head_event_id(
        &self,
        topic: &str,
    ) -> Result<Option<String>, String> {
        let journal_relation = SystemCatalogConfig::current().cdc_journal_relation();
        sqlx::query_scalar::<_, String>(&format!(
            "SELECT event_id::TEXT FROM {journal_relation} WHERE topic = $1 \
             ORDER BY journal_position DESC LIMIT 1"
        ))
        .bind(topic)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| format!("journal head read failed: {err}"))
    }

    /// Head in immutable committed publication order, with zero for an empty
    /// topic. Retention never changes any stored named position.
    pub(crate) async fn journal_head_watermark(&self, topic: &str) -> Result<i64, String> {
        let journal = SystemCatalogConfig::current().cdc_journal_relation();
        sqlx::query_scalar(&format!(
            "SELECT COALESCE(MAX(journal_position),0) FROM {journal} WHERE topic=$1"
        ))
        .bind(topic)
        .fetch_one(&self.pool)
        .await
        .map_err(|err| format!("journal head read failed: {err}"))
    }

    /// [`Self::journal_replay_for_scope`], also returning the id of the LAST
    /// journal row scanned (in scope or not). A caller that polls the journal
    /// repeatedly (the cross-replica LiveQuery tail) advances its cursor to that
    /// id, so foreign-tenant rows already scanned are never re-scanned and a
    /// busy shared topic cannot pin the cursor below the scan ceiling forever.
    pub(crate) async fn journal_scan_for_scope(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        cursor_event_id: &str,
        limit: i64,
    ) -> (Vec<CdcEnvelope>, Option<String>) {
        match self
            .try_journal_scan_for_scope(topic, tenant_scope, project_scope, cursor_event_id, limit)
            .await
        {
            Ok(scan) => scan,
            Err(err) => {
                warn!("[cdc] live-query journal scan failed: {err}");
                (Vec::new(), None)
            }
        }
    }

    /// [`Self::journal_replay_for_scope`] that SURFACES an unreadable journal
    /// instead of degrading to "no events". A caller that must not present
    /// "nothing changed" when it cannot actually read the journal (the
    /// LiveQuery resume replay and cross-replica tail) uses this.
    pub(crate) async fn try_journal_replay_for_scope(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        cursor_event_id: &str,
        limit: i64,
    ) -> Result<Vec<CdcEnvelope>, String> {
        self.try_journal_scan_for_scope(topic, tenant_scope, project_scope, cursor_event_id, limit)
            .await
            .map(|(events, _)| events)
    }

    /// [`Self::journal_scan_for_scope`] that returns `Err` when the journal
    /// cannot be read at all (the first page fetch fails, nothing scanned). A
    /// failure after some rows were scanned returns those rows with the
    /// cursor advanced past them; the next call re-reads from there and
    /// reports the failure if it persists.
    pub(crate) async fn try_journal_scan_for_scope(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        cursor_event_id: &str,
        limit: i64,
    ) -> Result<(Vec<CdcEnvelope>, Option<String>), String> {
        if topic.trim().is_empty() || limit <= 0 {
            return Ok((Vec::new(), None));
        }
        let journal_relation = SystemCatalogConfig::current().cdc_journal_relation();
        // Existing internal compatibility wrapper: fresh/unknown UUIDs replay
        // retained history, but a database error is never treated as genesis.
        let anchor: i64 = match Uuid::parse_str(cursor_event_id.trim()) {
            Ok(id) => sqlx::query_scalar(&format!(
                "SELECT journal_position FROM {journal_relation} WHERE event_id=$1"
            ))
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|err| format!("journal anchor read failed: {err}"))?
            .unwrap_or(0),
            Err(_) => 0,
        };
        let (entries, last) = self
            .try_journal_scan_after(topic, tenant_scope, project_scope, anchor, limit)
            .await?;
        let last_id = if let Some(position) = last {
            sqlx::query_scalar(&format!(
                "SELECT event_id::TEXT FROM {journal_relation} WHERE journal_position=$1"
            ))
            .bind(position)
            .fetch_optional(&self.pool)
            .await
            .map_err(|err| format!("journal last row read failed: {err}"))?
        } else {
            None
        };
        Ok((
            entries.into_iter().map(|entry| entry.envelope).collect(),
            last_id,
        ))
    }

    /// Strict public LiveQuery resume: retain the same typed malformed/missing
    /// UUID refusals as PublishCDC, and carry the actual position with each row.
    pub(crate) async fn try_positioned_replay_for_scope(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        event_id: &str,
        limit: i64,
    ) -> Result<(Vec<super::journal::JournalEntry>, i64), tonic::Status> {
        let anchor = super::journal::resolve_event_position(&self.pool, event_id).await?;
        self.try_journal_scan_after(topic, tenant_scope, project_scope, anchor, limit)
            .await
            .map(|(events, last)| (events, last.unwrap_or(anchor)))
            .map_err(|err| {
                warn!(error=%err, "[cdc] positioned journal replay failed");
                crate::runtime::executor_utils::retryable_status(
                    "cdc",
                    "journal_replay",
                    crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                    "CDC durable journal is temporarily unavailable",
                )
            })
    }

    /// Bounded scan in database commit-prefix order. Decode the complete row
    /// before advancing, so corrupt durable evidence cannot be silently skipped.
    pub(crate) async fn try_journal_scan_after(
        &self,
        topic: &str,
        tenant_scope: &str,
        project_scope: &str,
        anchor: i64,
        limit: i64,
    ) -> Result<(Vec<super::journal::JournalEntry>, Option<i64>), String> {
        if topic.trim().is_empty() || limit <= 0 {
            return Ok((Vec::new(), None));
        }
        let journal = SystemCatalogConfig::current().cdc_journal_relation();
        let sql = format!(
            "SELECT event_id,topic,partition_key,payload,published_at,journal_position FROM {journal} WHERE topic=$2 AND journal_position>$1 ORDER BY journal_position LIMIT $3"
        );
        let mut out = Vec::new();
        let mut scanned = 0i64;
        let mut position = anchor;
        let ceiling = limit.saturating_mul(REPLAY_SCAN_PAGES);
        while replay_scan_wants_page(out.len(), scanned, limit, ceiling) {
            let rows = sqlx::query(&sql)
                .bind(position)
                .bind(topic)
                .bind(limit)
                .fetch_all(&self.pool)
                .await
                .map_err(|err| format!("journal page fetch failed: {err}"))?;
            let drained = (rows.len() as i64) < limit;
            for row in rows {
                let entry = super::journal::JournalEntry::from_row(&row)
                    .map_err(|err| format!("journal row decode failed: {err}"))?;
                if entry.position <= position {
                    return Err("journal position failed to advance".into());
                }
                position = entry.position;
                scanned += 1;
                if !payload_string_matches_stream_scope(
                    &entry.envelope.topic,
                    &entry.envelope.payload_json,
                    tenant_scope,
                    project_scope,
                    false,
                    false,
                ) {
                    continue;
                }
                out.push(entry);
                if out.len() as i64 >= limit {
                    break;
                }
            }
            if drained {
                break;
            }
        }
        Ok((out, (scanned > 0).then_some(position)))
    }

    /// U21 step 2: sweep in-doubt `publishing` rows from prior epochs.
    ///
    /// The supervisor MUST call this once after `new()` returns and
    /// before starting the publish loop. The construction path's
    /// `build_kafka_producer` already called `init_transactions`, so by
    /// the time we get here the broker has aborted any in-flight
    /// transactions from the previous epoch. Resetting `publishing`
    /// rows to `pending` lets the publish loop re-run them inside a
    /// fresh transaction.
    ///
    /// No-op when the mode is `AtLeastOnce` (no state-machine tracking).
    /// #9: `StateMachine` mode is swept too — its rows transition through
    /// the same `publishing` state and get stuck the same way when an
    /// in-flight publish is dropped, just without a Kafka transaction to
    /// fence.
    pub async fn run_indoubt_recovery_on_startup(&self) -> Result<u64, String> {
        self.run_indoubt_sweep().await
    }

    /// #9: the in-doubt sweep itself — reset rows stuck in `publishing`
    /// past the grace window (or from a prior producer epoch) back to
    /// `pending`. Called once at startup via
    /// [`run_indoubt_recovery_on_startup`] and periodically from
    /// `run_tailer`'s maintenance tick, so a stranded row recovers within
    /// one sweep interval without a process restart.
    pub(crate) async fn run_indoubt_sweep(&self) -> Result<u64, String> {
        if !self.config.journal_only && !indoubt_sweep_applies(self.config.exactly_once_mode) {
            return Ok(0);
        }
        let outbox_relation = self.config.outbox_relation();
        // 5-minute grace by default — well past Kafka's 60s default
        // transaction.timeout.ms, configurable via env.
        let grace_secs = std::env::var("UDB_CDC_INDOUBT_GRACE_SECS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(300);
        // 6.5: fence by the shard-folded epoch and scope the sweep to THIS
        // shard's epoch band so two shards never reset each other's in-flight
        // publishes. `shard_epoch_band()` is `None` when unsharded, keeping the
        // recovery SQL bit-identical to the pre-shard path.
        let reset = super::indoubt_recovery::reset_indoubt_publishing_rows(
            &self.pool,
            &outbox_relation,
            self.config.fenced_producer_epoch(),
            grace_secs,
            self.config.shard_epoch_band(),
        )
        .await?;
        if reset > 0 {
            info!(
                "[cdc] in-doubt recovery: reset {} 'publishing' rows from prior epoch back to 'pending' \
                 (current producer_epoch={}, grace_secs={})",
                reset,
                self.config.fenced_producer_epoch(),
                grace_secs
            );
        }
        Ok(reset)
    }

    /// FIX-9C: an in-flight publish/ack future for `event_id` timed out and
    /// was dropped, so nothing will ever finalize the row it moved to
    /// `publishing` — without this it stays stuck until the 300s in-doubt
    /// grace sweep. Reset it immediately with the same semantics as
    /// [`run_indoubt_sweep`]: a recorded `kafka_offset` is commit proof
    /// (finalize `acked`); otherwise the publish is unproven and the row
    /// returns to `pending` for the next poll. Scoped to rows still in
    /// `publishing` for THIS producer epoch. Best-effort: on a DB error the
    /// periodic in-doubt sweep remains the backstop.
    async fn reset_timed_out_publishing_row(&self, event_id: Uuid) {
        if !self.config.journal_only && !indoubt_sweep_applies(self.config.exactly_once_mode) {
            // AtLeastOnce rows never leave 'pending'; nothing to reset.
            return;
        }
        match super::indoubt_recovery::reset_indoubt_publishing_row(
            &self.pool,
            &self.config.outbox_relation(),
            event_id,
            self.config.fenced_producer_epoch(),
        )
        .await
        {
            Ok(outcome) => {
                info!(
                    "[cdc] delivery-timeout recovery for event {}: {:?}",
                    event_id, outcome
                );
            }
            Err(err) => {
                warn!(
                    "[cdc] delivery-timeout recovery failed for event {} \
                     (periodic in-doubt sweep will retry): {err}",
                    event_id
                );
            }
        }
    }

    /// Prune published and acknowledged journal rows past retention
    /// (`journal_retention_secs`, `UDB_CDC_JOURNAL_RETENTION`) and past each
    /// topic override (`UDB_CDC_JOURNAL_RETENTION_OVERRIDES`) once named
    /// consumers have acked beyond them. Best-effort: failures are logged and
    /// retried on the next maintenance tick.
    pub(crate) async fn run_journal_retention_sweep(&self) {
        let retention = JournalRetention {
            global_secs: Some(self.config.journal_retention_secs.max(1)),
            overrides: self.config.journal_retention_overrides.clone(),
            only_topics: None,
        };
        match self.run_journal_retention_sweep_with(&retention).await {
            Ok(removed) if removed > 0 => {
                info!(
                    "[cdc] journal retention sweep removed {removed} rows (retention {}s, {} topic overrides)",
                    self.config.journal_retention_secs,
                    retention.overrides.len()
                );
            }
            Ok(_) => {}
            Err(err) => {
                warn!("[cdc] journal retention sweep failed: {err}");
            }
        }
        // Dead-lettered rows follow their own, longer retention
        // (`UDB_CDC_JOURNAL_DLQ_RETENTION`, default 30 days, `keep` keeps them).
        if let Some(secs) = crate::runtime::config::cdc_journal_dlq_retention_secs() {
            let catalog = SystemCatalogConfig::current();
            let sql = journal_dlq_retention_sweep_sql(
                &catalog.cdc_journal_relation(),
                &catalog.dlq_relation(),
            );
            match retention_batches(&self.pool, &sql, &[], secs, None, false, None).await {
                Ok(removed) if removed > 0 => {
                    info!(
                        "[cdc] journal retention sweep removed {removed} dead-lettered rows (retention {secs}s)"
                    );
                }
                Ok(_) => {}
                Err(err) => {
                    warn!("[cdc] dead-lettered journal retention sweep failed: {err}");
                }
            }
        }
    }

    /// One retention sweep under explicit rules; returns the rows removed.
    /// The durable head row is never touched, so positions never restart.
    pub(crate) async fn run_journal_retention_sweep_with(
        &self,
        retention: &JournalRetention,
    ) -> Result<u64, String> {
        journal_retention_sweep(&self.pool, retention, false, None).await
    }
}

/// Run the journal retention sweep now, as the leader's maintenance tick does
/// (`UDB_CDC_JOURNAL_RETENTION`, its topic overrides and the dead-letter
/// retention), until nothing past retention is left. `udb cleanup run` uses
/// it, so the journal can be trimmed without a running broker. Only published
/// and acknowledged rows are removed, and a named consumer that is still
/// acknowledging holds back the override pruning.
pub(crate) async fn sweep_journal_now(
    pool: &sqlx::PgPool,
    config: &super::CdcConfig,
    statement_timeout: &str,
) -> Result<u64, String> {
    let retention = JournalRetention {
        global_secs: Some(config.journal_retention_secs.max(1)),
        overrides: config.journal_retention_overrides.clone(),
        only_topics: None,
    };
    let mut removed =
        journal_retention_sweep(pool, &retention, true, Some(statement_timeout)).await?;
    if let Some(secs) = crate::runtime::config::cdc_journal_dlq_retention_secs() {
        let catalog = SystemCatalogConfig::current();
        let sql = journal_dlq_retention_sweep_sql(
            &catalog.cdc_journal_relation(),
            &catalog.dlq_relation(),
        );
        removed +=
            retention_batches(pool, &sql, &[], secs, None, true, Some(statement_timeout)).await?;
    }
    Ok(removed)
}

/// One retention sweep under explicit rules; returns the rows removed. The
/// durable head row is never touched, so positions never restart. `drain`
/// lifts the per-tick limit (`UDB_CDC_JOURNAL_SWEEP_MAX_ROWS`).
pub(crate) async fn journal_retention_sweep(
    pool: &sqlx::PgPool,
    retention: &JournalRetention,
    drain: bool,
    statement_timeout: Option<&str>,
) -> Result<u64, String> {
    {
        let journal_relation = SystemCatalogConfig::current().cdc_journal_relation();
        let scope = retention
            .only_topics
            .as_deref()
            .map(super::topic_filter::TopicFilter::compile);
        let mut removed = 0u64;
        if let Some(secs) = retention.global_secs {
            let (sql, binds) = journal_retention_sweep_sql(&journal_relation, None, scope.as_ref());
            removed +=
                retention_batches(pool, &sql, &binds, secs, None, drain, statement_timeout).await?;
        }
        if retention.overrides.is_empty() {
            return Ok(removed);
        }
        let catalog = SystemCatalogConfig::current();
        let head = super::journal::head(pool, &catalog)
            .await
            .map_err(|err| format!("journal head read failed: {err}"))?;
        // Named consumers still acking within retention hold back override
        // pruning; one that went quiet for longer than retention does not.
        let active_secs = retention.global_secs.map_or(-1.0, |secs| secs as f64);
        let cursors: Vec<(String, i64)> = sqlx::query_as(&format!(
            "SELECT topic_pattern, last_journal_position FROM {} \
             WHERE owner_identity <> '' \
               AND ($1 < 0 OR acked_at > NOW() - make_interval(secs => $1::double precision))",
            catalog.cdc_consumer_cursors_relation()
        ))
        .bind(active_secs)
        .fetch_all(pool)
        .await
        .map_err(|err| format!("consumer cursor read failed: {err}"))?;
        for (pattern, secs) in &retention.overrides {
            let floor = cursors
                .iter()
                .filter(|(cursor_pattern, _)| consumer_may_read(cursor_pattern, pattern))
                .map(|(_, position)| *position)
                .min()
                .unwrap_or(head)
                .min(head);
            let filter = super::topic_filter::TopicFilter::compile(pattern);
            let (sql, binds) =
                journal_retention_sweep_sql(&journal_relation, Some(&filter), scope.as_ref());
            removed += retention_batches(
                pool,
                &sql,
                &binds,
                *secs,
                Some(floor),
                drain,
                statement_timeout,
            )
            .await?;
        }
        Ok(removed)
    }
}

/// Run one retention statement in bounded batches until a short batch, or
/// the per-tick limit (`UDB_CDC_JOURNAL_SWEEP_MAX_ROWS`) unless `drain`.
async fn retention_batches(
    pool: &sqlx::PgPool,
    sql: &str,
    binds: &[String],
    age_secs: u64,
    floor: Option<i64>,
    drain: bool,
    statement_timeout: Option<&str>,
) -> Result<u64, String> {
    let mut removed = 0u64;
    let batches = if drain {
        usize::MAX
    } else {
        retention_batches_for(crate::runtime::config::cdc_journal_sweep_max_rows())
    };
    for _ in 0..batches {
        let mut query = sqlx::query(sql)
            .bind(age_secs.max(1) as f64)
            .bind(JOURNAL_RETENTION_BATCH);
        if let Some(floor) = floor {
            query = query.bind(floor);
        }
        for value in binds {
            query = query.bind(value);
        }
        // A maintenance run (`udb cleanup run`) sets its own statement
        // timeout so a database or role default cannot cancel a large batch.
        let deleted = match statement_timeout {
            Some(timeout) => {
                let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
                sqlx::query("SELECT set_config('statement_timeout', $1, true)")
                    .bind(timeout)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| err.to_string())?;
                let deleted = query
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| format!("journal retention batch failed: {err}"))?
                    .rows_affected();
                tx.commit().await.map_err(|err| err.to_string())?;
                deleted
            }
            None => query
                .execute(pool)
                .await
                .map_err(|err| format!("journal retention batch failed: {err}"))?
                .rows_affected(),
        };
        removed += deleted;
        if deleted < JOURNAL_RETENTION_BATCH as u64 {
            break;
        }
    }
    Ok(removed)
}

impl CdcEngine {
    /// F-7: prune expired idempotency-dedup rows. Runs on the leader-elected
    /// tailer's maintenance tick (single cluster-wide sweeper, no coordination
    /// needed) at the same TTL as the dedup window, in batches of
    /// [`JOURNAL_RETENTION_BATCH`] rows up to `UDB_IDEMPOTENCY_SWEEP_MAX_ROWS`
    /// per tick (default 100000); a larger backlog goes over the next ticks.
    /// Best-effort: a failure is logged and retried on the next tick.
    pub(crate) async fn run_idempotency_retention_sweep(&self) {
        let relation = SystemCatalogConfig::current().idempotency_keys_relation();
        let sweep_sql = idempotency_retention_sweep_sql(&relation);
        let ttl_secs = self.config.idempotency_ttl_secs.max(1) as f64;
        let batches = retention_batches_for(crate::runtime::config::idempotency_sweep_max_rows());
        let mut removed = 0u64;
        for _ in 0..batches {
            match sqlx::query(&sweep_sql)
                .bind(ttl_secs)
                .bind(JOURNAL_RETENTION_BATCH)
                .execute(&self.pool)
                .await
            {
                Ok(res) => {
                    removed += res.rows_affected();
                    if res.rows_affected() < JOURNAL_RETENTION_BATCH as u64 {
                        break;
                    }
                }
                Err(err) => {
                    warn!("[cdc] idempotency retention sweep failed: {err}");
                    break;
                }
            }
        }
        if removed > 0 {
            info!(
                "[cdc] idempotency retention sweep removed {removed} rows older than {ttl_secs}s"
            );
        }
    }

    /// Canonical baseline scope gate shared by initial CDC admission and the
    /// periodic served-stream revalidator. Keeping this beside `stream_cdc`
    /// prevents a narrowed credential from retaining a subscription merely
    /// because the current Casbin allow rule has no `required_scopes` clause.
    pub(crate) fn ensure_stream_read_scope(scopes: &[String]) -> Result<(), tonic::Status> {
        let allowed = scopes.iter().any(|scope| {
            scope == "udb:cdc:subscribe"
                || scope == "udb:cdc:read"
                || scope == "udb:*"
                || scope == "*"
        });
        if allowed {
            Ok(())
        } else {
            Err(cdc_stream_policy_status(
                "cdc_read_scope_required",
                "Missing udb:cdc:read scope",
            ))
        }
    }

    pub(crate) fn validate_consumer_subscription(
        &self,
        scopes: &[String],
        topic_pattern: &str,
        tenant_scope: &str,
        project_scope: &str,
    ) -> Result<(), tonic::Status> {
        Self::ensure_stream_read_scope(scopes)?;
        let privileged = cdc_stream_privileged(scopes);
        let snapshot = self.topic_policies.load_full();
        ensure_cdc_stream_policy_current(
            &snapshot,
            topic_pattern,
            tenant_scope,
            project_scope,
            privileged,
        )?;
        if !privileged
            && tenant_scope.is_empty()
            && topic_pattern_may_match_tenant_scoped(topic_pattern)
        {
            return Err(cdc_stream_policy_status(
                "tenant_scope_required",
                "tenant_id is required to stream tenant-scoped CDC topics",
            ));
        }
        Ok(())
    }

    /// Validate a retained event against the same current authorization world
    /// used for delivery; settlement must never authorize a broader event set.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn validate_consumer_event(
        &self,
        scopes: &[String],
        topic_pattern: &str,
        topic: &str,
        payload: &serde_json::Value,
        tenant_scope: &str,
        project_scope: &str,
    ) -> Result<(), tonic::Status> {
        Self::ensure_stream_read_scope(scopes)?;
        let privileged = cdc_stream_privileged(scopes);
        let snapshot = self.topic_policies.load_full();
        ensure_cdc_stream_policy_current(
            &snapshot,
            topic_pattern,
            tenant_scope,
            project_scope,
            privileged,
        )?;
        if !WildMatch::new(topic_pattern).matches(topic)
            || (snapshot.configured()
                && snapshot
                    .active_policy_for(topic, tenant_scope, project_scope, privileged)
                    .is_none())
            || !payload_value_matches_stream_scope(
                topic,
                payload,
                tenant_scope,
                project_scope,
                privileged,
                snapshot.active_topic_is_policy_owned(topic),
            )
        {
            return Err(cdc_stream_policy_status(
                "cdc_ack_event_scope_mismatch",
                "acknowledged event is not authorized for this consumer's topic, tenant and project",
            ));
        }
        Ok(())
    }

    /// Preserve the anonymous hybrid delivery contract.
    pub async fn stream_cdc(
        &self,
        scopes: Vec<String>,
        topic_pattern: String,
        since_event_id: Option<String>,
        tenant_id: Option<String>,
        project_id: Option<String>,
    ) -> Result<
        Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<CdcEnvelope, tonic::Status>>
                    + Send
                    + 'static,
            >,
        >,
        tonic::Status,
    > {
        self.stream_cdc_with_cursor(
            scopes,
            topic_pattern,
            since_event_id,
            tenant_id,
            project_id,
            None,
            CdcStreamOptions::default(),
        )
        .await
    }

    /// Every consumer drains durable journal order; broadcast only wakes that
    /// drain. A stored watermark remains usable after its anchor row is pruned.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stream_cdc_with_cursor(
        &self,
        scopes: Vec<String>,
        topic_pattern: String,
        since_event_id: Option<String>,
        tenant_id: Option<String>,
        project_id: Option<String>,
        watermark: Option<i64>,
        options: CdcStreamOptions,
    ) -> Result<
        Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<CdcEnvelope, tonic::Status>>
                    + Send
                    + 'static,
            >,
        >,
        tonic::Status,
    > {
        let tenant_scope = scope_text(tenant_id);
        let project_scope = scope_text(project_id);
        self.validate_consumer_subscription(
            &scopes,
            &topic_pattern,
            &tenant_scope,
            &project_scope,
        )?;
        let privileged = cdc_stream_privileged(&scopes);
        let matcher = WildMatch::new(&topic_pattern);

        use async_stream::try_stream;

        let rx = self.broadcast_tx.subscribe();
        let pool = self.pool.clone();
        let topic_policies = self.topic_policies.clone();
        // #19: replay reads the durable cdc_journal — outbox rows are
        // deleted on ack, so the outbox cannot serve a reconnect gap.
        let catalog = SystemCatalogConfig::current_arc();
        let journal_relation = catalog.cdc_journal_relation();
        // Resolve and validate before returning the lazy stream. A malformed,
        // unknown, pruned, or temporarily unreadable cursor must fail this RPC;
        // none of those states may silently become a full-history epoch replay.
        let initial_cursor = match watermark {
            Some(cursor) if since_event_id.is_none() => cursor,
            _ => {
                resolve_cdc_stream_cursor(&pool, &journal_relation, since_event_id.as_deref())
                    .await?
            }
        };

        Ok(Box::pin(try_stream! {
            // Hybrid delivery (bug_report.md §R "kafka is not used"): an in-process
            // broadcast FAST-PATH for low latency, plus a durable cdc_journal
            // BACKSTOP that is cross-replica (shared Postgres) and race-free
            // (subscribe-time cursor), de-duplicated by event_id. The journal row is
            // written only AFTER Kafka acks the produce, so it is the durable record
            // of exactly what reached Kafka — and it backfills anything the bounded
            // broadcast dropped (lag) or never saw (events from another replica).
            const TAIL_BATCH: i64 = 1_000;
            let tail_poll = stream_journal_poll_interval();
            const DEDUP_WINDOW: usize = 16_384;
            let tail = JournalTail::new(catalog, &topic_pattern, TAIL_BATCH);
            let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
            let mut order: std::collections::VecDeque<String> = std::collections::VecDeque::new();

            let mut cursor_position = initial_cursor;
            // Position of the last envelope or marker sent, and of the last
            // real event: a marker is never sent at a real event's position.
            let mut last_yielded_position = initial_cursor;
            let mut last_event_position: Option<i64> = None;
            let mut last_marker_position = initial_cursor;
            let mut last_marker_at = std::time::Instant::now();

            // 1. Replay: drain the journal from the cursor (bounded per batch).
            let replay_reached = loop {
                let policy_snapshot = topic_policies.load_full();
                ensure_cdc_stream_policy_current(
                    &policy_snapshot,
                    &topic_pattern,
                    &tenant_scope,
                    &project_scope,
                    privileged,
                )?;
                let outcome = cdc_journal_poll(
                    &pool, &tail, &mut cursor_position, &matcher,
                    &tenant_scope, &project_scope, privileged, &policy_snapshot,
                    &mut seen, &mut order, DEDUP_WINDOW,
                )
                .await?;
                // Count rows the pattern selected, not rows delivered: a page
                // full of other tenants' events is not the end of the backlog.
                let caught_up = outcome.scanned < TAIL_BATCH as usize;
                for envelope in outcome.envelopes {
                    last_yielded_position = envelope.journal_position;
                    last_event_position = Some(envelope.journal_position);
                    yield envelope;
                }
                if caught_up {
                    break outcome.reached.unwrap_or(cursor_position);
                }
            };
            if options.progress_markers && last_event_position != Some(replay_reached) {
                last_yielded_position = replay_reached;
                last_marker_position = replay_reached;
                last_marker_at = std::time::Instant::now();
                yield super::journal::progress_envelope(replay_reached, true);
            }

            // 2. Live: broadcast wake + ordered journal polling, de-duped by event_id.
            enum StreamWake {
                Fast(Result<CdcEnvelope, broadcast::error::RecvError>),
                Journal(Result<PollOutcome, tonic::Status>),
            }
            let mut rx = Some(rx);
            // Keep the journal deadline across broadcast wakes. Recreating a
            // sleep here let unrelated traffic postpone lag/cross-replica
            // recovery indefinitely. Replay just ran, so first poll is one
            // cadence away; missed polls do not accumulate after starvation.
            let mut journal_tick = tokio::time::interval_at(
                tokio::time::Instant::now() + tail_poll,
                tail_poll,
            );
            journal_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                let policy_snapshot = topic_policies.load_full();
                ensure_cdc_stream_policy_current(
                    &policy_snapshot,
                    &topic_pattern,
                    &tenant_scope,
                    &project_scope,
                    privileged,
                )?;
                let fast_path = async {
                    match rx.as_mut() {
                        Some(receiver) => receiver.recv().await,
                        // Fast-path closed: park forever so the journal poll is the
                        // sole live source (never busy-loop on a closed channel).
                        None => std::future::pending::<
                            Result<CdcEnvelope, broadcast::error::RecvError>,
                        >()
                        .await,
                    }
                };
                let wake = tokio::select! {
                    received = fast_path => StreamWake::Fast(received),
                    _ = journal_tick.tick() => StreamWake::Journal(
                        cdc_journal_poll(
                            &pool, &tail, &mut cursor_position, &matcher,
                            &tenant_scope, &project_scope, privileged, &policy_snapshot,
                            &mut seen, &mut order, DEDUP_WINDOW,
                        )
                        .await
                    ),
                };
                let polled = match wake {
                    StreamWake::Fast(received) => match received {
                        Ok(envelope) => {
                            // Unrelated traffic must not cause per-event database
                            // polls. Matching traffic wakes a durable ordered drain.
                            if matcher.matches(&envelope.topic)
                                && (!policy_snapshot.configured() || policy_snapshot.active_policy_for(
                                    &envelope.topic, &tenant_scope, &project_scope, privileged,
                                ).is_some())
                                && payload_string_matches_stream_scope(
                                    &envelope.topic, &envelope.payload_json, &tenant_scope, &project_scope,
                                    privileged, policy_snapshot.active_topic_is_policy_owned(&envelope.topic),
                                )
                            {
                                Some(cdc_journal_poll(
                                    &pool, &tail, &mut cursor_position, &matcher,
                                    &tenant_scope, &project_scope, privileged, &policy_snapshot,
                                    &mut seen, &mut order, DEDUP_WINDOW,
                                ).await?)
                            } else {
                                None
                            }
                        }
                        // Dropped on lag — the journal backstop backfills them, so
                        // do NOT break the stream.
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!("[cdc] PublishCDC fast-path lagged; {n} events dropped (journal backstop backfills)");
                            None
                        }
                        // Fast-path gone — continue with the journal as the sole source.
                        Err(broadcast::error::RecvError::Closed) => {
                            rx = None;
                            None
                        }
                    },
                    StreamWake::Journal(outcome) => Some(outcome?),
                };
                let Some(outcome) = polled else {
                    continue;
                };
                for envelope in outcome.envelopes {
                    last_yielded_position = envelope.journal_position;
                    yield envelope;
                }
                let marker = if options.progress_markers {
                    live_progress_marker(
                        outcome.reached,
                        last_yielded_position,
                        last_marker_position,
                        last_marker_at,
                    )
                } else {
                    None
                };
                if let Some(position) = marker {
                    last_yielded_position = position;
                    last_marker_position = position;
                    last_marker_at = std::time::Instant::now();
                    yield super::journal::progress_envelope(position, true);
                }
            }
        }))
    }

    /// GAP 9: Replace crash-unsafe pg_try_advisory_lock with a row-level upsert lock.
    ///
    /// Advisory locks are silently released when the database connection drops (e.g.
    /// on process crash + immediate restart), allowing two CDC consumers to race.
    /// A row in `udb_cdc_lock_log` has an `acquired_at` timestamp that is heartbeated
    /// every 10 s; any row older than 30 s is considered stale and can be stolen.
    ///
    /// The upsert returns 1 affected row only when the lock was acquired (either
    /// freshly inserted or stolen from a stale holder); 0 rows means the lock is
    /// held by a live peer.
    pub async fn run_advisory_lock_loop(&self) {
        let mut check_interval =
            crate::runtime::singleton::periodic_worker_interval(Duration::from_secs(30));
        let lock_rel = self.config.lock_log_relation();
        let hostname = cdc_lease_identity();
        let _running = self.tailer.lock().await;
        let mut stopping = self.stopping.subscribe();

        loop {
            tokio::select! {
                _ = check_interval.tick() => {}
                _ = stop_requested(&mut stopping) => return,
            }

            match PgConnection::connect(&self.dsn).await {
                Ok(mut conn) => {
                    // GAP 9a: Upsert-based row-level lock.
                    // The WHERE clause steals the row only when the current holder has
                    // not heartbeated in the last 30 s (i.e. it crashed or was killed).
                    let upsert_sql = format!(
                        "INSERT INTO {lock_rel} (lock_key, holder_host, acquired_at)
                         VALUES ($1, $2, NOW())
                         ON CONFLICT (lock_key) DO UPDATE
                             SET holder_host = EXCLUDED.holder_host,
                                 acquired_at  = NOW()
                             WHERE {lock_rel}.acquired_at < NOW() - INTERVAL '30 seconds'"
                    );
                    let result = sqlx::query(&upsert_sql)
                        .bind(self.config.advisory_lock_key)
                        .bind(&hostname)
                        .execute(&mut conn)
                        .await;

                    match result {
                        Ok(r) if r.rows_affected() == 1 => {
                            info!("[cdc] row-level lock acquired — CDC tailer starting");
                            self.metrics.set_cdc_is_leader(&hostname, true);
                            self.run_tailer(conn).await;
                            self.metrics.set_cdc_is_leader(&hostname, false);
                        }
                        Ok(_) => {
                            warn!("[cdc] row-level lock held by live peer — CDC tailer inactive");
                        }
                        Err(e) => {
                            error!("[cdc] failed to acquire row-level lock: {}", e);
                        }
                    }
                }
                Err(e) => {
                    error!("[cdc] failed to connect for lock loop: {}", e);
                }
            }
        }
    }

    /// End the tailer and let go of its lock, so that the broker which starts next
    /// delivers at once instead of waiting for the lock to go stale. Events that are
    /// not delivered yet stay in the outbox.
    pub(crate) async fn stop_tailer(&self) {
        self.stopping.send_replace(true);
        if tokio::time::timeout(Duration::from_secs(5), self.tailer.lock())
            .await
            .is_err()
        {
            warn!("[cdc] the tailer did not stop in time; its lock goes stale in 30 s");
        }
    }

    pub(crate) async fn run_tailer(&self, mut lock_conn: PgConnection) {
        info!(
            journal_only = self.config.journal_only,
            "[cdc] outbox relay started"
        );

        let mut heartbeat =
            crate::runtime::singleton::periodic_worker_interval(Duration::from_secs(10));
        let mut metrics_poll =
            crate::runtime::singleton::periodic_worker_interval(Duration::from_secs(5));
        let mut tail_loop = Box::pin(self.tail_outbox());
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let lock_rel = self.config.lock_log_relation();
        let hostname = cdc_lease_identity();
        // GAP 9c: Exponential backoff for replication tailer restarts.
        let mut backoff_secs: u64 = 1;
        const MAX_BACKOFF_SECS: u64 = 60;
        // #9/#26: maintenance sweeps ride the metrics tick, throttled to
        // every 12th tick (~60s at the 5s metrics interval) — well inside
        // the 300s in-doubt grace window without hammering the DB each tick.
        const MAINTENANCE_EVERY_TICKS: u32 = 12;
        let mut maintenance_tick: u32 = 0;
        // A pause is a SAFETY CONTROL - compliance hold, incident response,
        // maintenance - so "we could not read the control row" must not resolve to
        // "not paused". It previously did, which meant publication continued
        // precisely when UDB could not verify it had been told to stop.
        //
        // A single transient blip should not step down a healthy leader, so a
        // bounded number of consecutive read failures is tolerated; past that the
        // tailer steps down and publication stops until control state is
        // legible again. If a pause was already known to be in force, the very
        // first unreadable heartbeat steps down - an unknown state can never
        // RESUME a pause.
        const CONTROL_READ_FAILURE_LIMIT: u32 = 3;
        let mut control_read_failures: u32 = 0;
        let mut last_known_paused = false;
        let mut stopping = self.stopping.subscribe();

        loop {
            tokio::select! {
                _ = stop_requested(&mut stopping) => {
                    info!("[cdc] the broker is stopping; tailer lets go of its lock");
                    break;
                }
                _ = heartbeat.tick() => {
                    // GAP 9b: Heartbeat the row-level lock instead of SELECT 1.
                    // If 0 rows are updated, another instance stole the lock → step down.
                    let update_sql = format!(
                        "UPDATE {lock_rel}
                         SET acquired_at = NOW()
                         WHERE lock_key = $1 AND holder_host = $2"
                    );
                    let hb = sqlx::query(&update_sql)
                        .bind(self.config.advisory_lock_key)
                        .bind(&hostname)
                        .execute(&mut lock_conn)
                        .await;
                    match hb {
                        Ok(r) if r.rows_affected() == 0 => {
                            error!("[cdc] row-level lock stolen by another instance; stepping down");
                            break;
                        }
                        Err(e) => {
                            error!("[cdc] lost connection during lock heartbeat: {}", e);
                            break;
                        }
                        _ => {}
                    }

                    // Paused-state check: query udb_cdc_control for this slot
                    {
                        use crate::runtime::system::SystemCatalogConfig;
                        let control_rel = SystemCatalogConfig::current().cdc_control_relation();
                        let paused: Option<(bool,)> = match sqlx::query_as(&format!(
                            "SELECT paused FROM {control_rel} WHERE slot_name = $1 LIMIT 1"
                        ))
                        .bind(&self.config.slot_name)
                        .fetch_optional(&pool)
                        .await
                        {
                            Ok(row) => {
                                control_read_failures = 0;
                                last_known_paused = matches!(row, Some((true,)));
                                row
                            }
                            Err(err) => {
                                control_read_failures += 1;
                                if last_known_paused {
                                    error!(
                                        "[cdc] slot '{}' is paused and the control read failed ({}); stepping down rather than resuming on an unknown control state",
                                        self.config.slot_name, err
                                    );
                                    break;
                                }
                                if control_read_failures >= CONTROL_READ_FAILURE_LIMIT {
                                    error!(
                                        "[cdc] control state for slot '{}' unreadable for {} consecutive heartbeats ({}); stepping down fail-closed",
                                        self.config.slot_name, control_read_failures, err
                                    );
                                    break;
                                }
                                warn!(
                                    "[cdc] paused-state check failed ({}/{} before fail-closed step-down): {}",
                                    control_read_failures, CONTROL_READ_FAILURE_LIMIT, err
                                );
                                None
                            }
                        };

                        if matches!(paused, Some((true,))) {
                            info!(
                                "[cdc] slot '{}' is paused via cdc_control; tailer stepping down",
                                self.config.slot_name
                            );
                            break;
                        }
                    }
                }
                _ = metrics_poll.tick() => {
                    // Poll outbox depth and lag
                    let metrics_sql = format!(
                        "SELECT COUNT(*) as depth, EXTRACT(EPOCH FROM (NOW() - MIN(created_at))) as lag_sec FROM {}",
                        self.config.outbox_relation()
                    );
                    let row: Result<(Option<i64>, Option<f64>), _> =
                        sqlx::query_as(&metrics_sql).fetch_one(&pool).await;

                    if let Ok((depth_opt, lag_opt)) = row {
                        if let Some(depth) = depth_opt {
                            metrics.set_cdc_outbox_depth(depth);
                        }
                        if let Some(lag) = lag_opt {
                            metrics.set_cdc_lag_seconds(lag);
                        } else {
                            metrics.set_cdc_lag_seconds(0.0);
                        }
                    }

                    maintenance_tick += 1;
                    if maintenance_tick >= MAINTENANCE_EVERY_TICKS {
                        maintenance_tick = 0;
                        // #9: recover rows stuck in 'publishing' (dropped
                        // in-flight publish, no ack) without a restart — the
                        // sweep returns them to 'pending' for the next poll.
                        if let Err(err) = self.run_indoubt_sweep().await {
                            warn!("[cdc] periodic in-doubt sweep failed: {err}");
                        }
                        // #26: prune terminal journal rows past the
                        // idempotency TTL so the journal doesn't grow forever.
                        self.run_journal_retention_sweep().await;
                        // F-7: prune expired idempotency-dedup rows on the same
                        // leader-only tick so the dedup table doesn't grow forever.
                        self.run_idempotency_retention_sweep().await;
                    }
                }
                res = &mut tail_loop => {
                    if let Err(e) = res {
                        // GAP 9c / 1.4: DB/store failures restart with bounded
                        // backoff; the decision is unit-pinned by
                        // `tailer_supervisor_restarts_failed_tail_with_bounded_backoff`.
                        let TailerSupervisorStep::Restart { sleep_secs, next_backoff_secs } =
                            tailer_supervisor_decision(true, backoff_secs, MAX_BACKOFF_SECS)
                        else {
                            unreachable!("failed tail must restart")
                        };
                        error!(
                            "[cdc] replication tailer error: {}; restarting in {}s",
                            e, sleep_secs
                        );
                        tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
                        backoff_secs = next_backoff_secs;
                        tail_loop = Box::pin(self.tail_outbox());
                    } else {
                        // Clean exit — reset backoff.
                        let TailerSupervisorStep::ResetBackoff { next_backoff_secs } =
                            tailer_supervisor_decision(false, backoff_secs, MAX_BACKOFF_SECS)
                        else {
                            unreachable!("clean tail must reset backoff")
                        };
                        backoff_secs = next_backoff_secs;
                    }
                }
            }
        }

        // Row-level lock expires naturally via the 30-second staleness window.
        // Explicitly clear acquired_at so the next instance can acquire immediately.
        if let Err(err) = sqlx::query(&format!(
            "UPDATE {} SET acquired_at = '1970-01-01' WHERE lock_key = $1 AND holder_host = $2",
            self.config.lock_log_relation()
        ))
        .bind(self.config.advisory_lock_key)
        .bind(&hostname)
        .execute(&mut lock_conn)
        .await
        {
            warn!("[cdc] failed to clear tailer lock for {hostname}: {err}");
        }
    }

    /// PostgreSQL logical replication tailing.
    ///
    /// The published `tokio-postgres` crate does not expose the copy-both logical
    /// replication APIs required for this path. Until those APIs are available
    /// from crates.io, use the generic `CdcSource` path or an external sidecar to
    /// feed Kafka CDC events.
    /// Reserved for a future WAL logical-replication tailer (needs copy-both
    /// APIs the published `tokio-postgres` does not expose). The production relay
    /// is [`tail_outbox`] (polling); this is kept as the documented WAL seam.
    #[cfg(feature = "kafka")]
    #[allow(dead_code)]
    pub(crate) async fn tail_replication_slot(
        &self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err("Postgres logical replication tailing requires copy-both APIs that are not exposed by the published tokio-postgres crate; use tail_source with a CDC sidecar/source adapter instead".into())
    }

    /// Polling outbox relay (the production tailer).
    ///
    /// Rather than depend on WAL logical replication (which needs a publication +
    /// slot + copy-both APIs the published `tokio-postgres` does not expose), this
    /// polls the transactional outbox directly: oldest-first batches of rows are
    /// handed to [`process_outbox_event`], which publishes to Kafka and — on a
    /// successful publish — acks (deletes) the row in `finish_published_event`, so
    /// the next poll skips it. A failed publish leaves the row in place for retry
    /// (at-least-once). Runs under the advisory leader lock (single poller), so a
    /// plain `ORDER BY event_seq` scan is safe. Returns `Err` only on a DB error,
    /// which the supervising `run_tailer` loop restarts with backoff.
    pub(crate) async fn tail_outbox(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.config.journal_only {
            return self.tail_outbox_journal().await;
        }
        #[cfg(feature = "kafka")]
        return self.tail_outbox_kafka().await;
        #[cfg(not(feature = "kafka"))]
        Err("Kafka delivery is unavailable in this build".into())
    }

    async fn tail_outbox_journal(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let outbox = self.config.outbox_relation();
        let select_sql = format!(
            "SELECT event_id, topic, partition_key, payload, created_at, event_seq \
             FROM {outbox} WHERE delivery_state IN ('pending', 'published', 'acked') \
             ORDER BY event_seq ASC LIMIT {}",
            self.config.poll_batch
        );
        let mut tick = interval(Duration::from_millis(self.config.poll_interval_ms));
        let timeout = Duration::from_secs(self.config.kafka_tx_timeout_secs.max(30));
        loop {
            tick.tick().await;
            let rows: Vec<(Uuid, String, String, serde_json::Value, DateTime<Utc>, i64)> =
                tokio::time::timeout(timeout, sqlx::query_as(&select_sql).fetch_all(&self.pool))
                    .await??;
            for (event_id, topic, partition_key, payload, created_at, event_seq) in rows {
                if !self.config.owns_partition(&partition_key) {
                    continue;
                }
                if tokio::time::timeout(
                    timeout,
                    self.process_journal_outbox_event(
                        event_id,
                        topic,
                        partition_key,
                        payload,
                        created_at,
                        event_seq,
                    ),
                )
                .await
                .is_err()
                {
                    self.metrics.inc_cdc_errors_total("transient");
                    self.reset_timed_out_publishing_row(event_id).await;
                }
            }
        }
    }

    /// Portable relay entry point, shared with the live durability proof.
    pub(crate) async fn process_journal_outbox_event(
        &self,
        event_id: Uuid,
        topic: String,
        partition_key: String,
        payload: serde_json::Value,
        created_at: DateTime<Utc>,
        event_seq: i64,
    ) {
        if self.was_durably_published(event_id).await {
            self.metrics.inc_cdc_duplicate_skipped_total();
            self.ack_event(event_id, event_seq).await;
            return;
        }
        if let Some(prepared) = self
            .prepare_outbox_event(
                event_id,
                topic,
                partition_key,
                payload,
                created_at,
                event_seq,
            )
            .await
        {
            self.finish_published_event(
                prepared.event_id,
                &prepared.topic,
                &prepared.partition_key,
                &prepared.payload_string,
                prepared.created_at,
                prepared.lsn,
                -1,
                -1,
            )
            .await;
        }
    }

    #[cfg(feature = "kafka")]
    async fn tail_outbox_kafka(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let outbox = self.config.outbox_relation();
        let poll_batch = self.config.poll_batch;
        // Only pick up rows that have not yet been published. Without this
        // filter, exactly-once rows that transitioned to publishing/published/
        // acked/dlq (but whose DELETE was lost or which are state-tracked, not
        // deleted) would be re-selected and re-published as duplicates. In
        // at-least-once mode rows stay 'pending' until ack deletes them, so the
        // filter is a no-op there.
        let select_sql = format!(
            "SELECT event_id, topic, partition_key, payload, created_at, event_seq \
             FROM {outbox} WHERE delivery_state = 'pending' \
             ORDER BY event_seq ASC LIMIT {poll_batch}"
        );
        // Pending durable rows remain eligible on the next pass; replaying
        // elapsed poll ticks after a slow batch only adds catch-up DB traffic.
        let mut tick = crate::runtime::singleton::periodic_worker_interval(Duration::from_millis(
            self.config.poll_interval_ms,
        ));
        let poll_timeout = Duration::from_secs(self.config.kafka_tx_timeout_secs.max(30));
        // #215: hold one reconnecting Redis manager across polls instead of
        // re-acquiring a raw connection every `poll_interval_ms`. A failed guard
        // command is not replayed; the manager reconnects for later polls.
        let mut redis_conn: Option<redis::aio::ConnectionManager> = None;
        let mut redis_reconnect_skip: u32 = 0;
        let mut redis_fail_streak: u32 = 0;
        if self.redis.is_none() {
            warn!("[cdc] redis idempotency guard disabled; relying on Kafka idempotence");
        }
        loop {
            tick.tick().await;
            let rows: Vec<(Uuid, String, String, serde_json::Value, DateTime<Utc>, i64)> =
                match tokio::time::timeout(
                    poll_timeout,
                    sqlx::query_as(&select_sql).fetch_all(&self.pool),
                )
                .await
                {
                    Ok(rows) => rows?,
                    Err(_) => {
                        warn!(
                            "[cdc] outbox poll timed out after {}s",
                            poll_timeout.as_secs()
                        );
                        self.metrics.inc_cdc_errors_total("transient");
                        continue;
                    }
                };
            if let Some(redis) = &self.redis
                && redis_conn.is_none()
            {
                if redis_reconnect_skip > 0 {
                    redis_reconnect_skip -= 1;
                } else {
                    match redis::aio::ConnectionManager::new(redis.clone()).await {
                        Ok(conn) => {
                            redis_conn = Some(conn);
                            redis_fail_streak = 0;
                        }
                        Err(e) => {
                            redis_fail_streak = redis_fail_streak.saturating_add(1);
                            redis_reconnect_skip = (1u32 << redis_fail_streak.min(6)).min(64);
                            warn!(
                                "[cdc] failed to connect to redis for idempotency, continuing without guard (retry in {} polls): {}",
                                redis_reconnect_skip, e
                            );
                        }
                    }
                }
            }
            // Phase 1: prepare each row in event_seq order. Exactly-once mode
            // publishes inline (one Kafka transaction per event); at-least-once
            // enqueues the produce (kept in flight by librdkafka) and collects the
            // delivery future, so a batch of produces pipelines instead of waiting
            // one delivery at a time. The idempotent producer preserves
            // per-partition order since `send()` is issued in event_seq order (#81).
            let mut pending = Vec::new();
            for (event_id, topic, partition_key, payload, created_at, event_seq) in rows {
                // 6.5 CDC scale-out: in a multi-shard deployment each tailer
                // claims ONLY the partition slice it owns; a row it does not own
                // is left 'pending' for the owning shard to publish (disjoint
                // ownership). No-op when unsharded — `owns_partition` is always
                // true with `shard_count == 1`, so the single tailer still claims
                // every row in exactly the same order as before.
                if !self.config.owns_partition(&partition_key) {
                    continue;
                }
                if let Some(prepared) = match tokio::time::timeout(
                    poll_timeout,
                    self.prepare_kafka_outbox_event(
                        event_id,
                        topic,
                        partition_key,
                        payload,
                        created_at,
                        event_seq,
                        redis_conn.as_mut(),
                    ),
                )
                .await
                {
                    Ok(prepared) => prepared,
                    Err(_) => {
                        warn!(
                            "[cdc] outbox event {} preparation timed out after {}s",
                            event_id,
                            poll_timeout.as_secs()
                        );
                        self.metrics.inc_cdc_errors_total("transient");
                        None
                    }
                } {
                    if self.config.journal_only
                        || self.config.exactly_once_mode == CdcExactlyOnceMode::KafkaTransactional
                    {
                        if tokio::time::timeout(
                            poll_timeout,
                            self.produce_and_ack(prepared, redis_conn.as_mut()),
                        )
                        .await
                        .is_err()
                        {
                            warn!(
                                "[cdc] outbox publish/ack timed out after {}s",
                                poll_timeout.as_secs()
                            );
                            self.metrics.inc_cdc_errors_total("transient");
                            // FIX-9C: the dropped future already marked this
                            // row 'publishing' and nothing will finalize it —
                            // reset it now instead of waiting for the 300s
                            // in-doubt grace sweep.
                            self.reset_timed_out_publishing_row(event_id).await;
                        }
                    } else {
                        match self.enqueue_outbox_produce(prepared) {
                            Ok(delivery) => pending.push(delivery),
                            Err((prepared, reason)) => {
                                self.fail_pending(&prepared, &reason, redis_conn.as_mut())
                                    .await;
                            }
                        }
                    }
                }
            }
            // Phase 2: await the in-flight at-least-once deliveries and ack each.
            for delivery in pending {
                let event_id = delivery.prepared.event_id;
                if tokio::time::timeout(
                    poll_timeout,
                    self.await_and_ack_delivery(delivery, redis_conn.as_mut()),
                )
                .await
                .is_err()
                {
                    warn!(
                        "[cdc] outbox delivery ack timed out after {}s",
                        poll_timeout.as_secs()
                    );
                    self.metrics.inc_cdc_errors_total("transient");
                    // FIX-9C: same recovery as the transactional arm — the
                    // dropped delivery future leaves the row 'publishing'
                    // (StateMachine mode) with no finalizer; reset it now.
                    self.reset_timed_out_publishing_row(event_id).await;
                }
            }
        }
    }

    pub(crate) async fn mark_cdc_delivery_state(
        &self,
        event_id: Uuid,
        state: &str,
        kafka_partition: Option<i32>,
        kafka_offset: Option<i64>,
        error_message: Option<&str>,
    ) {
        if let Err(err) = self
            .try_mark_cdc_delivery_state(
                event_id,
                state,
                kafka_partition,
                kafka_offset,
                error_message,
            )
            .await
        {
            warn!(
                "[cdc] failed to mark event {} as {} in delivery ledgers: {}",
                event_id, state, err
            );
        }
    }

    async fn try_mark_cdc_delivery_state(
        &self,
        event_id: Uuid,
        state: &str,
        kafka_partition: Option<i32>,
        kafka_offset: Option<i64>,
        error_message: Option<&str>,
    ) -> Result<(), sqlx::Error> {
        if !self.config.journal_only
            && self.config.exactly_once_mode == CdcExactlyOnceMode::AtLeastOnce
        {
            return Ok(());
        }
        let state_column = match state {
            "publishing" => "publishing_started_at",
            "published" => "published_at",
            "acked" => "acked_at",
            "dlq" => "dlq_at",
            _ => "publishing_started_at",
        };
        let outbox_sql = format!(
            "UPDATE {} SET delivery_state = $2, {state_column} = NOW(), \
             producer_epoch = $3, transactional_id = $4, \
             kafka_partition = COALESCE($5, kafka_partition), \
             kafka_offset = COALESCE($6, kafka_offset), \
             last_error = COALESCE($7, last_error) \
             WHERE event_id = $1",
            self.config.outbox_relation()
        );
        sqlx::query(&outbox_sql)
            .bind(event_id)
            .bind(state)
            .bind(self.config.fenced_producer_epoch())
            .bind(self.config.transactional_id())
            .bind(kafka_partition)
            .bind(kafka_offset)
            .bind(error_message)
            .execute(&self.pool)
            .await?;

        if matches!(state, "published" | "acked" | "dlq") {
            use crate::runtime::system::SystemCatalogConfig;
            let sys = SystemCatalogConfig::current();
            let journal_sql = format!(
                "UPDATE {} SET delivery_state = $2, \
                 producer_epoch = $3, transactional_id = $4, \
                 acked_at = CASE WHEN $2 = 'acked' THEN NOW() ELSE acked_at END, \
                 kafka_partition = COALESCE($5, kafka_partition), \
                 kafka_offset = COALESCE($6, kafka_offset), \
                 last_error = COALESCE($7, last_error) \
                 WHERE event_id = $1",
                sys.cdc_journal_relation()
            );
            if let Err(err) = sqlx::query(&journal_sql)
                .bind(event_id)
                .bind(state)
                .bind(self.config.fenced_producer_epoch())
                .bind(self.config.transactional_id())
                .bind(kafka_partition)
                .bind(kafka_offset)
                .bind(error_message)
                .execute(&self.pool)
                .await
            {
                self.metrics.inc_cdc_journal_failures_total();
                return Err(err);
            }
        }
        Ok(())
    }

    /// Process a single outbox row end-to-end (idempotency → validate → produce →
    /// ack), synchronously. The auth/event tests drive this directly; the polling
    /// `tail_outbox` loop instead pipelines via `prepare_outbox_event` +
    /// `enqueue_outbox_produce` + `await_and_ack_delivery` so multiple deliveries
    /// are in flight at once (the idempotent producer keeps them per-partition
    /// ordered) — #81.
    #[cfg(feature = "kafka")]
    pub async fn process_outbox_event(
        &self,
        event_id: Uuid,
        topic: String,
        partition_key: String,
        payload_json: serde_json::Value,
        created_at: DateTime<Utc>,
        lsn: i64,
        mut redis_conn: Option<&mut redis::aio::MultiplexedConnection>,
    ) {
        if let Some(prepared) = self
            .prepare_kafka_outbox_event(
                event_id,
                topic,
                partition_key,
                payload_json,
                created_at,
                lsn,
                redis_conn.as_deref_mut(),
            )
            .await
        {
            self.produce_and_ack(prepared, redis_conn).await;
        }
    }

    /// Idempotency check, envelope/topic/schema validation, DLQ routing, and the
    /// `'publishing'` state transition. Returns the data needed to publish, or
    /// `None` when the event was a duplicate / invalid / DLQ-routed (all fully
    /// handled here). Pulled out so `tail_outbox` can run this in `event_seq`
    /// order and then pipeline the produces (#81).
    #[cfg(feature = "kafka")]
    async fn prepare_kafka_outbox_event<C>(
        &self,
        event_id: Uuid,
        topic: String,
        partition_key: String,
        payload_json: serde_json::Value,
        created_at: DateTime<Utc>,
        lsn: i64,
        mut redis_conn: Option<&mut C>,
    ) -> Option<PreparedOutbox>
    where
        C: redis::aio::ConnectionLike + Send,
    {
        let topic_policy_snapshot = self.topic_policies.load_full();
        if !topic_policy_snapshot.available {
            warn!(
                event_id = %event_id,
                generation = topic_policy_snapshot.generation,
                "[cdc] topic policy snapshot unavailable; retaining outbox row for retry"
            );
            self.metrics
                .inc_cdc_errors_total("topic_policy_unavailable");
            return None;
        }

        // 1. Idempotency Check
        let idempotency_key = format!("{}:{}", self.config.idempotency_key_prefix, event_id);

        if let Some(conn) = redis_conn.as_deref_mut() {
            let set_nx: Result<bool, redis::RedisError> = redis::cmd("SET")
                .arg(&idempotency_key)
                .arg("1")
                .arg("NX")
                .arg("EX")
                .arg(self.config.idempotency_ttl_secs)
                .query_async(conn)
                .await;

            if let Ok(false) = set_nx {
                // #114: the redis key is only a *claim* written BEFORE the Kafka
                // publish — it is NOT proof the event was durably published. A
                // crash between this `SET NX` and the publish leaves the key set
                // with the row still unpublished; acking on the key alone would
                // silently delete an unpublished outbox row (data loss). Redis is
                // a fast-path dedup hint, never the ack/delete authority: consult
                // the durable publish evidence (the CDC journal) first.
                if self.was_durably_published(event_id).await {
                    info!(
                        "[cdc] skipping duplicate event {} (durably published)",
                        event_id
                    );
                    self.metrics.inc_cdc_duplicate_skipped_total();
                    if self.ack_event(event_id, lsn).await {
                        self.mark_cdc_delivery_state(event_id, "acked", None, None, None)
                            .await;
                    } else {
                        warn!(
                            "[cdc] duplicate event {} was not acked; retaining idempotency key for retry",
                            event_id
                        );
                    }
                } else {
                    // Stale claim from a crashed pre-publish attempt: there is no
                    // durable evidence the event was published. Drop the key so the
                    // next poll re-selects and re-publishes this still-pending row
                    // (at-least-once; downstream consumers dedupe on event_id). Do
                    // NOT ack — the event was never published.
                    warn!(
                        "[cdc] idempotency key for {} present but no durable publish evidence; \
                         dropping stale claim and re-publishing on next poll",
                        event_id
                    );
                    if let Some(conn) = redis_conn.as_deref_mut() {
                        let _: () = conn.del(&idempotency_key).await.unwrap_or_default();
                    }
                }
                return None;
            }
        }

        let prepared = self
            .prepare_outbox_event(
                event_id,
                topic,
                partition_key,
                payload_json,
                created_at,
                lsn,
            )
            .await;
        if prepared.is_none() && !self.was_durably_published(event_id).await {
            if let Some(conn) = redis_conn.as_deref_mut() {
                let _: () = conn.del(&idempotency_key).await.unwrap_or_default();
            }
        }
        prepared
    }

    async fn prepare_outbox_event(
        &self,
        event_id: Uuid,
        topic: String,
        partition_key: String,
        payload_json: serde_json::Value,
        created_at: DateTime<Utc>,
        lsn: i64,
    ) -> Option<PreparedOutbox> {
        let topic_policy_snapshot = self.topic_policies.load_full();
        if !topic_policy_snapshot.available {
            warn!(
                event_id = %event_id,
                generation = topic_policy_snapshot.generation,
                "[cdc] topic policy snapshot unavailable; retaining outbox row for retry"
            );
            self.metrics
                .inc_cdc_errors_total("topic_policy_unavailable");
            return None;
        }

        let idempotency_key = format!("{}:{}", self.config.idempotency_key_prefix, event_id);

        // 2. Validate Event
        let envelope: Result<EventEnvelope, _> = serde_json::from_value(payload_json.clone());
        match envelope {
            Ok(mut env) => {
                if env.event_id != event_id.to_string() {
                    let error_message = format!(
                        "payload event_id {} does not match outbox event_id {}",
                        env.event_id, event_id
                    );
                    error!(
                        "[cdc] validation failed for event {}: {}",
                        event_id, error_message
                    );
                    self.metrics.inc_cdc_errors_total("validation");
                    self.metrics.inc_cdc_errors_total("dlq_routed");
                    if self
                        .route_to_dlq(
                            event_id,
                            payload_json,
                            "EnvelopeEventIdMismatch",
                            &error_message,
                        )
                        .await
                    {
                        self.ack_event(event_id, lsn).await;
                    }
                    return None;
                }
                if env.schema_uri.is_none() {
                    env.schema_uri = self.config.schema_uri_for(&env.event_type);
                }
                if let Err(error_message) =
                    crate::runtime::cdc::validate_topic_tenant_scope(&topic, &env)
                {
                    error!(
                        "[cdc] tenant-scope validation rejected event {}: {}",
                        event_id, error_message
                    );
                    self.metrics.inc_cdc_errors_total("tenant_scope_missing");
                    self.metrics.inc_cdc_errors_total("dlq_routed");
                    if self
                        .route_to_dlq(event_id, payload_json, "TenantScopeMissing", &error_message)
                        .await
                    {
                        self.ack_event(event_id, lsn).await;
                    }
                    return None;
                }

                // 2a. Phase 7: Topic policy enforcement — reject topics not in the allowlist.
                if topic_policy_snapshot.configured() {
                    // Resolve the policy once. Missing → reject (allowlist).
                    // Matched → apply its policy-specific behavior: the policy's
                    // declared `schema_uri` is authoritative over the event's own,
                    // so schema validation below enforces the policy contract (#131).
                    let policy_schema = match topic_policy_snapshot.active_policy_for(
                        &topic,
                        &env.tenant_id,
                        &env.project_id,
                        false,
                    ) {
                        Some(policy) => policy.schema_uri.trim().to_string(),
                        None => {
                            let error_message = format!(
                                "topic '{}' is not in the active topic policy allowlist",
                                topic
                            );
                            error!(
                                "[cdc] topic policy rejected event {}: {}",
                                event_id, error_message
                            );
                            self.metrics.inc_cdc_errors_total("topic_policy_rejected");
                            self.metrics.inc_cdc_errors_total("dlq_routed");
                            if self
                                .route_to_dlq(
                                    event_id,
                                    payload_json,
                                    "TopicPolicyRejected",
                                    &error_message,
                                )
                                .await
                            {
                                self.ack_event(event_id, lsn).await;
                            }
                            return None;
                        }
                    };
                    if !policy_schema.is_empty() {
                        env.schema_uri = Some(policy_schema);
                    }
                }

                // 2b. Phase 7: Schema registry validation (soft-fail — network errors allowed).
                let schema_uri_ref = env.schema_uri.as_deref().unwrap_or("");
                if let Err(reason) = self.validate_event_schema(schema_uri_ref).await {
                    let error_message =
                        format!("schema registry rejected '{}': {}", schema_uri_ref, reason);
                    error!(
                        "[cdc] schema validation rejected event {}: {}",
                        event_id, error_message
                    );
                    self.metrics
                        .inc_cdc_errors_total("schema_registry_rejected");
                    self.metrics.inc_cdc_errors_total("dlq_routed");
                    if self
                        .route_to_dlq(
                            event_id,
                            payload_json,
                            "SchemaRegistryRejected",
                            &error_message,
                        )
                        .await
                    {
                        self.ack_event(event_id, lsn).await;
                    }
                    return None;
                }

                // 2c. The envelope must state the shape it was written in. Every
                // broker writer stamps it; an unversioned or unknown-version row
                // is refused rather than read as the current shape.
                if env.envelope_version != crate::runtime::cdc::EVENT_ENVELOPE_VERSION {
                    let error_message = format!(
                        "envelope_version {} is not supported; this broker reads version {}",
                        env.envelope_version,
                        crate::runtime::cdc::EVENT_ENVELOPE_VERSION
                    );
                    error!(
                        "[cdc] envelope version rejected event {}: {}",
                        event_id, error_message
                    );
                    self.metrics
                        .inc_cdc_errors_total("envelope_version_unsupported");
                    self.metrics.inc_cdc_errors_total("dlq_routed");
                    if self
                        .route_to_dlq(
                            event_id,
                            payload_json,
                            "EnvelopeVersionUnsupported",
                            &error_message,
                        )
                        .await
                    {
                        self.ack_event(event_id, lsn).await;
                    }
                    return None;
                }

                // 3. Prepared — hand the data back so the caller publishes it
                // (synchronously via `produce_and_ack`, or pipelined by
                // `tail_outbox`). (#81)
                let payload_string = serde_json::to_string(&env).unwrap_or_default();
                // Journal-only delivery needs no in-flight mark: the journal row
                // is the only side effect and its insert is idempotent, so a
                // crash leaves the row 'pending' and the next poll finishes it.
                if !self.config.journal_only {
                    self.mark_cdc_delivery_state(event_id, "publishing", None, None, None)
                        .await;
                }
                Some(PreparedOutbox {
                    event_id,
                    topic,
                    partition_key,
                    payload_string,
                    created_at,
                    lsn,
                    idempotency_key,
                })
            }
            Err(e) => {
                error!("[cdc] validation failed for event {}: {}", event_id, e);
                self.metrics.inc_cdc_errors_total("validation");
                self.metrics.inc_cdc_errors_total("dlq_routed");
                // DLQ Routing
                if self
                    .route_to_dlq(
                        event_id,
                        payload_json,
                        "SchemaValidationError",
                        &e.to_string(),
                    )
                    .await
                {
                    self.ack_event(event_id, lsn).await;
                }
                None
            }
        }
    }

    /// Publish a prepared event and ack it — the synchronous single-event path
    /// (exactly-once Kafka transaction, or at-least-once produce + await). The
    /// pipelined `tail_outbox` loop instead uses `enqueue_outbox_produce` +
    /// `await_and_ack_delivery` so a batch of produces overlaps in flight (#81).
    #[cfg(feature = "kafka")]
    async fn produce_and_ack<C>(&self, prepared: PreparedOutbox, mut redis_conn: Option<&mut C>)
    where
        C: redis::aio::ConnectionLike + Send,
    {
        let Some(producer) = self.kafka_producer.as_ref() else {
            self.finish_published_event(
                prepared.event_id,
                &prepared.topic,
                &prepared.partition_key,
                &prepared.payload_string,
                prepared.created_at,
                prepared.lsn,
                -1,
                -1,
            )
            .await;
            return;
        };
        if self.config.exactly_once_mode == CdcExactlyOnceMode::KafkaTransactional {
            let timeout = Duration::from_secs(self.config.kafka_tx_timeout_secs.max(1));
            match super::kafka_tx::run_in_transaction(
                producer,
                timeout,
                &prepared.topic,
                &prepared.partition_key,
                &prepared.payload_string,
            )
            .await
            {
                Ok(super::kafka_tx::KafkaTxPublishOutcome::Committed { partition, offset }) => {
                    self.finish_published_event(
                        prepared.event_id,
                        &prepared.topic,
                        &prepared.partition_key,
                        &prepared.payload_string,
                        prepared.created_at,
                        prepared.lsn,
                        partition,
                        offset,
                    )
                    .await;
                }
                Ok(super::kafka_tx::KafkaTxPublishOutcome::Aborted { reason }) => {
                    error!("[cdc] transactional kafka publish aborted: {}", reason);
                    self.metrics.inc_cdc_errors_total("transient");
                    self.mark_cdc_delivery_state(
                        prepared.event_id,
                        "pending",
                        None,
                        None,
                        Some(&reason),
                    )
                    .await;
                    if let Some(conn) = redis_conn.as_deref_mut() {
                        let _: () = conn
                            .del(&prepared.idempotency_key)
                            .await
                            .unwrap_or_default();
                    }
                }
                Err(e) => {
                    error!("[cdc] transactional kafka publish failed: {:?}", e);
                    self.metrics.inc_cdc_errors_total("transient");
                    self.mark_cdc_delivery_state(
                        prepared.event_id,
                        "pending",
                        None,
                        None,
                        Some(&e.to_string()),
                    )
                    .await;
                    if let Some(conn) = redis_conn.as_deref_mut() {
                        let _: () = conn
                            .del(&prepared.idempotency_key)
                            .await
                            .unwrap_or_default();
                    }
                }
            }
        } else {
            match self.enqueue_outbox_produce(prepared) {
                Ok(pending) => self.await_and_ack_delivery(pending, redis_conn).await,
                Err((prepared, reason)) => self.fail_pending(&prepared, &reason, redis_conn).await,
            }
        }
    }

    /// Enqueue a prepared event to the at-least-once Kafka producer WITHOUT
    /// awaiting delivery. `send_result` copies the payload into librdkafka and
    /// returns a `'static` `DeliveryFuture` that no longer borrows `prepared`, so
    /// issuing many in `event_seq` order keeps them in flight and pipelines the
    /// batch (the idempotent producer preserves per-partition order). On a
    /// full-queue error the produce never happened — `prepared` is handed back so
    /// the caller can leave the row `pending` for the next poll (#81).
    #[cfg(feature = "kafka")]
    fn enqueue_outbox_produce(
        &self,
        prepared: PreparedOutbox,
    ) -> Result<PendingDelivery, (PreparedOutbox, String)> {
        let Some(producer) = self.kafka_producer.as_ref() else {
            return Err((
                prepared,
                "journal-only CDC does not enqueue Kafka deliveries".into(),
            ));
        };
        // Phase 10: continue the distributed trace by attaching the current
        // `traceparent` as a Kafka header. Additive — absent any active trace the
        // header is omitted and the record is byte-for-byte as before.
        let traceparent = super::current_egress_traceparent();
        let _span = tracing::info_span!(
            "cdc.publish",
            topic = %prepared.topic,
            traceparent = traceparent.as_deref().unwrap_or("")
        )
        .entered();
        let mut record = FutureRecord::to(&prepared.topic)
            .key(&prepared.partition_key)
            .payload(&prepared.payload_string);
        if let Some(tp) = traceparent.as_deref() {
            record = record.headers(rdkafka::message::OwnedHeaders::new().insert(
                rdkafka::message::Header {
                    key: "traceparent",
                    value: Some(tp),
                },
            ));
        }
        match producer.send_result(record) {
            Ok(future) => Ok(PendingDelivery { prepared, future }),
            Err((e, _)) => Err((prepared, e.to_string())),
        }
    }

    /// Await a pipelined delivery and finalize it: ack (delete + advance offset)
    /// on success, or return the row to `pending` so the next poll retries it.
    /// `DeliveryFuture` resolves to `Result<delivery, Canceled>`; a cancel is
    /// treated as a transient failure (#81).
    #[cfg(feature = "kafka")]
    async fn await_and_ack_delivery<C>(&self, pending: PendingDelivery, redis_conn: Option<&mut C>)
    where
        C: redis::aio::ConnectionLike + Send,
    {
        let PendingDelivery { prepared, future } = pending;
        let decision = outbox_delivery_decision(match future.await {
            Ok(Ok((partition, offset))) => Ok((partition, offset)),
            Ok(Err((e, _))) => Err(e.to_string()),
            Err(_canceled) => Err("kafka delivery future canceled".to_string()),
        });
        match decision {
            OutboxDeliveryStep::Finish { partition, offset } => {
                self.finish_published_event(
                    prepared.event_id,
                    &prepared.topic,
                    &prepared.partition_key,
                    &prepared.payload_string,
                    prepared.created_at,
                    prepared.lsn,
                    partition,
                    offset,
                )
                .await;
            }
            OutboxDeliveryStep::RetryPending(reason) => {
                self.fail_pending(&prepared, &reason, redis_conn).await
            }
        }
    }

    /// Return a prepared event to `pending` (so the next poll retries it) and drop
    /// its redis idempotency key. Shared by the at-least-once enqueue-failure and
    /// delivery-failure paths (#81).
    #[cfg(feature = "kafka")]
    async fn fail_pending<C>(
        &self,
        prepared: &PreparedOutbox,
        reason: &str,
        mut redis_conn: Option<&mut C>,
    ) where
        C: redis::aio::ConnectionLike + Send,
    {
        // Rate-limit the log (NOT the metric or the per-event pending mark): an
        // unreachable broker would otherwise emit this for every event of every
        // 250ms poll. Collapse to one line per cooldown with the suppressed count
        // and an actionable hint, so the real error (e.g. Bug 1's upsert failure)
        // is no longer buried.
        if let Some(suppressed) = publish_fail_log_gate().check() {
            if suppressed > 0 {
                error!(
                    suppressed = suppressed,
                    "[cdc] failed to publish to kafka: {reason} ({suppressed} more suppressed \
                     since last log; is the broker reachable? set UDB_CDC_ENABLED=false on \
                     deployments with no Kafka)"
                );
            } else {
                error!(
                    "[cdc] failed to publish to kafka: {reason} (set UDB_CDC_ENABLED=false on \
                     deployments with no Kafka)"
                );
            }
        }
        self.metrics.inc_cdc_errors_total("transient");
        self.mark_cdc_delivery_state(prepared.event_id, "pending", None, None, Some(reason))
            .await;
        if let Some(conn) = redis_conn.as_deref_mut() {
            let _: () = conn
                .del(&prepared.idempotency_key)
                .await
                .unwrap_or_default();
        }
    }

    /// Durable evidence that an event was actually published to Kafka, used to
    /// gate ack/delete on redis duplicate-detection (#114). The CDC journal row
    /// is written by [`finish_published_event`] only AFTER the broker
    /// acknowledged the produce, so a `published`/`acked` journal state is proof
    /// the event left the outbox. On any query error this returns `false`
    /// (fail-safe: prefer re-publishing over silently dropping the event).
    async fn was_durably_published(&self, event_id: Uuid) -> bool {
        use crate::runtime::system::SystemCatalogConfig;
        let journal = SystemCatalogConfig::current().cdc_journal_relation();
        let state: Result<Option<(String,)>, _> = sqlx::query_as(&format!(
            "SELECT delivery_state FROM {journal} WHERE event_id = $1"
        ))
        .bind(event_id)
        .fetch_optional(&self.pool)
        .await;
        matches!(state, Ok(Some((s,))) if s == "published" || s == "acked")
    }

    pub(crate) async fn finish_published_event(
        &self,
        event_id: Uuid,
        topic: &str,
        partition_key: &str,
        payload_string: &str,
        created_at: DateTime<Utc>,
        lsn: i64,
        partition: i32,
        offset: i64,
    ) {
        // One line per event: at info it was 196k lines while a backlog drained, and one per
        // write after. Delivery volume is in the metrics; this stays for debugging.
        tracing::debug!(
            "[cdc] published {} to partition {} offset {}",
            event_id,
            partition,
            offset
        );

        // F-6: write the JOURNAL (the only replay source) BEFORE broadcasting to
        // live subscribers. The journal insert is durable; the broadcast is
        // best-effort. If we broadcast first and the journal insert then fails, a
        // reconnecting subscriber that anchors on the journal never sees the
        // event, while live subscribers already did — a silent per-subscriber
        // loss. Ordering journal→broadcast means a journal failure returns before
        // anyone is told the event happened. (F-9: resolve the system-catalog
        // config the same way the writer does — `current()`, not `default()` —
        // so a schema override does not point writer and tailer at different
        // relations.)
        let partition = (!self.config.journal_only).then_some(partition);
        let offset = (!self.config.journal_only).then_some(offset);
        if let Err(err) = self
            .publish_to_journal(
                event_id,
                topic,
                partition_key,
                payload_string,
                partition,
                offset,
            )
            .await
        {
            self.metrics.inc_cdc_journal_failures_total();
            error!(
                "[cdc] journal insert failed for event {}: {}",
                event_id, err
            );
            if self.config.journal_only {
                self.mark_cdc_delivery_state(event_id, "pending", None, None, Some(&err))
                    .await;
            }
            return;
        }

        let publish_duration = (Utc::now() - created_at).num_milliseconds() as f64 / 1000.0;
        self.metrics
            .observe_cdc_publish_duration_seconds(publish_duration);
        self.metrics.inc_cdc_events_published_total(topic);

        // 'published' (with its Kafka offset) keeps a confirmed Kafka delivery from
        // being sent again when the ack below fails. Journal-only delivery has
        // that proof in the journal row (`was_durably_published`). There is no
        // separate 'acked' update: every reader treats it as 'published', and
        // `ack_event` deletes the row and acks the journal in one transaction.
        if !self.config.journal_only
            && let Err(err) = self
                .try_mark_cdc_delivery_state(event_id, "published", partition, offset, None)
                .await
        {
            error!(
                "[cdc] publish state update failed for event {} after durable delivery: {}",
                event_id, err
            );
            return;
        }

        self.ack_event(event_id, lsn).await;
    }

    /// Persist the replay source before fan-out, shared by delivery and DLQ replay.
    pub(crate) async fn publish_to_journal(
        &self,
        event_id: Uuid,
        topic: &str,
        partition_key: &str,
        payload_string: &str,
        partition: Option<i32>,
        offset: Option<i64>,
    ) -> Result<(), String> {
        let config = SystemCatalogConfig::current();
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|err| format!("CDC journal transaction failed: {err}"))?;
        let entry = super::journal::insert(
            &mut tx,
            &config,
            event_id,
            topic,
            partition_key,
            payload_string,
            partition,
            offset,
            self.config.fenced_producer_epoch(),
            &self.config.transactional_id(),
        )
        .await
        .map_err(|err| format!("CDC journal insert failed: {err}"))?;
        tx.commit()
            .await
            .map_err(|err| format!("CDC journal commit failed: {err}"))?;
        if self.broadcast_tx.send(entry.envelope).is_err() {
            tracing::debug!(event_id = %event_id, topic = %topic,
                "[cdc] live broadcast dropped (no active subscribers / buffer full)");
        }

        Ok(())
    }

    // ── D (2026-05-30): generic CdcSource tail ────────────────────────────
    //
    // The PG-specific `tail_replication_slot` keeps the WAL/pgoutput
    // machinery (replication mode connection, RELATION cache,
    // KeepAlive replies). For Mongo / MySQL / future sources, we
    // consume the abstract `CdcSource` trait — `source.open()`
    // returns a stream of `CdcEvent`s, the engine publishes each to
    // Kafka, and the resume offset is persisted in the existing
    // `udb_cdc_offsets` table keyed by the source's stable label.
    //
    // Resume: `source.open(last_offset)` lets each source's adapter
    // restart exactly where it left off (Mongo resume token; MySQL
    // binlog file:position). When `last_offset` is empty the source
    // chooses its own "tail from now" default.
    //
    // This does NOT replace `tail_replication_slot` — PG-specific
    // logical replication has its own dedicated path for backwards
    // compatibility + the schema-registry projection wiring. The
    // generic path is what Mongo / MySQL CDC use.

    /// D: generic CDC source tail. Consumes events from the given
    /// `CdcSource`, publishes them to Kafka using the configured
    /// topic mapping, and persists `source_offset` after each
    /// successful publish so a restart resumes from the last
    /// successfully-acked event.
    ///
    /// Returns `Ok(())` on graceful stream end (`open()` future
    /// completes); errors from the underlying source surface as
    /// `Err`. The caller is expected to run this in a supervisor
    /// that retries on transient failure.
    #[cfg(feature = "kafka")]
    pub async fn tail_source(
        &self,
        source: std::sync::Arc<dyn super::source::CdcSource>,
    ) -> Result<(), String> {
        self.tail_source_fenced(source, None).await
    }

    /// Bind a prepared source before any publisher starts. Destination catalog
    /// authority commits before source claim I/O; neither lock spans Kafka work.
    #[cfg(feature = "kafka")]
    pub(crate) async fn bind_source_destination(
        &self,
        source: &dyn super::source::CdcSource,
    ) -> Result<(), String> {
        let Some((binding, generation)) = source.enrollment_binding() else {
            return Ok(());
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let offsets = self.config.offsets_relation();
            let options = self.pool.connect_options();
            let endpoint = format!("{}:{}:{}",options.get_host(),options.get_port(),options.get_socket().map(|p|p.to_string_lossy().into_owned()).unwrap_or_default());
            let logical = std::env::var("UDB_CDC_POSTGRES_DESTINATION_ID").ok().filter(|v|!v.trim().is_empty()).unwrap_or(endpoint);
            let mut tx=self.pool.begin().await.map_err(|e|format!("cdc source destination registration I/O: {e}"))?;
            let installation_key="cdc_destination_identity:v1";
            let candidate=uuid::Uuid::new_v4().to_string();
            sqlx::query(&format!("INSERT INTO {offsets}(slot_name,last_offset,updated_at) VALUES ($1,$2,NOW()) ON CONFLICT(slot_name) DO NOTHING"))
                .bind(installation_key).bind(&candidate).execute(&mut *tx).await.map_err(|e|format!("cdc source destination registration I/O: {e}"))?;
            let installation:String=sqlx::query_scalar(&format!("SELECT last_offset FROM {offsets} WHERE slot_name=$1 FOR UPDATE"))
                .bind(installation_key).fetch_one(&mut *tx).await.map_err(|e|format!("cdc source destination registration I/O: {e}"))?;
            uuid::Uuid::parse_str(&installation).map_err(|_|"CDC_SOURCE_BINDING_REFUSED: destination installation identity is invalid".to_string())?;
            let (database,schema,table):(String,String,String)=sqlx::query_as("SELECT current_database()::TEXT,n.nspname::TEXT,c.relname::TEXT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=pg_catalog.to_regclass($1)")
                .bind(&offsets).fetch_one(&mut *tx).await.map_err(|e|format!("cdc source destination relation authority I/O: {e}"))?;
            let registration_key=format!("cdc_source_binding:{binding}");
            sqlx::query(&format!("INSERT INTO {offsets}(slot_name,last_offset,updated_at) VALUES ($1,$2,NOW()) ON CONFLICT(slot_name) DO NOTHING"))
                .bind(&registration_key).bind(generation).execute(&mut *tx).await.map_err(|e|format!("cdc source generation registration I/O: {e}"))?;
            let expected:String=sqlx::query_scalar(&format!("SELECT last_offset FROM {offsets} WHERE slot_name=$1 FOR UPDATE"))
                .bind(&registration_key).fetch_one(&mut *tx).await.map_err(|e|format!("cdc source generation authority I/O: {e}"))?;
            if expected!=generation {
                return Err("CDC_SOURCE_BINDING_REFUSED: cdc source generation differs from durable destination binding".into());
            }
            let destination=super::postgres_source::identity_digest(&["udb.destination-binding.v1",&logical,&database,&schema,&table,&installation]);
            tx.commit().await.map_err(|e|format!("cdc source destination registration commit I/O: {e}"))?;
            source.bind_destination(&destination).await
        }).await.map_err(|_|"cdc source destination registration deadline exceeded".to_string())?
    }

    /// H5: [`Self::tail_source`] under a singleton lease. Before every publish
    /// the lease's fencing token is re-verified; a superseded leader returns
    /// `Err` WITHOUT publishing or advancing the persisted source offset, so a
    /// paused-then-resumed old leader cannot double-publish behind the new one.
    #[cfg(feature = "kafka")]
    pub async fn tail_source_fenced(
        &self,
        source: std::sync::Arc<dyn super::source::CdcSource>,
        fence: Option<&crate::runtime::singleton::LeaseFence>,
    ) -> Result<(), String> {
        use futures::StreamExt;
        let producer = self.kafka_producer.as_ref().ok_or_else(|| {
            "external CDC sources require the Kafka transport; embedded CDC tails the outbox"
                .to_string()
        })?;

        if let Some(fence) = fence {
            fence
                .check()
                .await
                .map_err(|e| format!("cdc source lease before enrollment: {e}"))?;
        }
        let source = match source.prepare().await? {
            Some(prepared) => prepared,
            None => source,
        };
        let label = source.backend_label().to_string();
        let namespace = source.offset_namespace().to_string();
        let slot_key = format!("cdc_source:{namespace}");
        let offsets_relation = self.config.offsets_relation();
        self.bind_source_destination(source.as_ref()).await?;

        // 1. Load last persisted offset (empty if first run).
        let offset_sql = format!("SELECT last_offset FROM {offsets_relation} WHERE slot_name = $1");
        let from_offset: String = sqlx::query_scalar(&offset_sql)
            .bind(&slot_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| format!("cdc tail_source: offset load failed: {e}"))?
            .unwrap_or_default();

        // 2. Open the stream.
        let mut stream = source.open(&from_offset).await?;

        info!(
            "[cdc] generic source tail started: label={} from_offset={}",
            label,
            if from_offset.is_empty() {
                "<begin>"
            } else {
                &from_offset
            }
        );

        // 3. Drain. Publish each event to Kafka with the source's
        //    label as the topic; advance the persisted offset on
        //    successful ack. Kafka publish errors are fatal to this
        //    tail invocation: aborting prevents a later event from
        //    persisting a later source offset past the failed event.
        while let Some(evt_res) = stream.next().await {
            let mut evt = match evt_res {
                Ok(e) => e,
                Err(err) => {
                    error!("[cdc] tail_source stream error from {label}: {err}");
                    self.metrics.inc_cdc_errors_total("source_stream_error");
                    return Err(err);
                }
            };
            let original_event = evt.clone();
            if let Some(fence) = fence {
                fence
                    .check()
                    .await
                    .map_err(|e| format!("cdc source lease before processing: {e}"))?;
            }
            if let Err(err) = evt.validate_identity() {
                error!("[cdc] tail_source rejected invalid event from {label}: {err}");
                self.metrics.inc_cdc_errors_total("source_identity_missing");
                // CDC pipeline parity (final_task.md §9): route the malformed
                // source event to the DLQ — the same as the Postgres outbox path —
                // Continue only after actual durable quarantine and its source
                // receipt. A failed quarantine stops before any later event.
                self.metrics.inc_cdc_errors_total("dlq_routed");
                let payload = serde_json::to_value(&evt).unwrap_or(serde_json::Value::Null);
                let source_event_id = source_cdc_event_id(&namespace, &evt);
                let quarantined = self
                    .route_to_dlq(
                        source_event_id,
                        payload,
                        "SourceIdentityMissing",
                        &err.to_string(),
                    )
                    .await;
                if !quarantined {
                    return Err("cdc source identity quarantine was not durably completed".into());
                }
                if let Some(fence) = fence {
                    fence
                        .check()
                        .await
                        .map_err(|e| format!("cdc source lease before quarantine receipt: {e}"))?;
                }
                source.acknowledge(&original_event).await?;
                continue;
            }
            let topic = format!("udb.cdc.{}.{}", label, evt.source);
            // CDC pipeline parity (final_task.md §9): gate the source topic on
            // topic policy before publish — the same check the Postgres outbox
            // path applies. A denied topic is DLQ-routed, never published.
            if !self.config.topic_allowed(&topic) {
                warn!("[cdc] tail_source topic '{topic}' denied by policy; routing to DLQ");
                self.metrics
                    .inc_cdc_errors_total("source_topic_policy_denied");
                self.metrics.inc_cdc_errors_total("dlq_routed");
                let payload = serde_json::to_value(&evt).unwrap_or(serde_json::Value::Null);
                let source_event_id = source_cdc_event_id(&namespace, &evt);
                let quarantined = self
                    .route_to_dlq(
                        source_event_id,
                        payload,
                        "TopicPolicyDenied",
                        &format!("topic {topic} not permitted by policy"),
                    )
                    .await;
                if !quarantined {
                    return Err("cdc source topic quarantine was not durably completed".into());
                }
                if let Some(fence) = fence {
                    fence
                        .check()
                        .await
                        .map_err(|e| format!("cdc source lease before quarantine receipt: {e}"))?;
                }
                source.acknowledge(&original_event).await?;
                continue;
            }
            let partition_key = evt
                .after
                .as_ref()
                .or(evt.before.as_ref())
                .and_then(|v| v.get("id").or_else(|| v.get("_id")))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| format!("{}:{}", evt.tenant_id, evt.source_offset));
            // CDC pipeline parity (final_task.md §9): redact operator-declared
            // sensitive fields from external-source row data before publish. The
            // outbox path derives these from the UDB manifest; external sources
            // have none, so the field list is config-driven
            // (`UDB_CDC_SOURCE_SENSITIVE_FIELDS`). No-op when unset.
            if !self.config.source_sensitive_fields.is_empty() {
                let fields = &self.config.source_sensitive_fields;
                let mode = self.config.redaction_mode;
                if let Some(after) = evt.after.take() {
                    evt.after = Some(super::redact_cdc_payload_fields(after, fields, mode));
                }
                if let Some(before) = evt.before.take() {
                    evt.before = Some(super::redact_cdc_payload_fields(before, fields, mode));
                }
            }
            let payload_string = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
            let source_event_id = source_cdc_event_id(&namespace, &evt);

            if let Some(fence) = fence
                && let Err(err) = fence.check().await
            {
                warn!("[cdc] tail_source {label} stopping before publish: {err}");
                return Err(err);
            }

            let publish_result = if self.config.exactly_once_mode
                == CdcExactlyOnceMode::KafkaTransactional
            {
                let timeout = Duration::from_secs(self.config.kafka_tx_timeout_secs.max(1));
                match super::kafka_tx::run_in_transaction(
                    producer,
                    timeout,
                    &topic,
                    &partition_key,
                    &payload_string,
                )
                .await
                {
                    Ok(super::kafka_tx::KafkaTxPublishOutcome::Committed { partition, offset }) => {
                        Ok((partition, offset))
                    }
                    Ok(super::kafka_tx::KafkaTxPublishOutcome::Aborted { reason }) => {
                        Err(format!("transaction aborted: {reason}"))
                    }
                    Err(err) => Err(format!("transactional publish failed: {err:?}")),
                }
            } else {
                // Phase 10: propagate the current trace onto the direct-tail publish.
                let traceparent = super::current_egress_traceparent();
                let mut record = FutureRecord::to(&topic)
                    .key(&partition_key)
                    .payload(&payload_string);
                if let Some(tp) = traceparent.as_deref() {
                    record = record.headers(rdkafka::message::OwnedHeaders::new().insert(
                        rdkafka::message::Header {
                            key: "traceparent",
                            value: Some(tp),
                        },
                    ));
                }
                producer
                    .send(record, Duration::from_secs(30))
                    .await
                    .map_err(|(err, _)| format!("{err:?}"))
            };

            // #1: the per-event decision — an `Abort` returns BEFORE the
            // journal insert / offset upsert below, so the persisted source
            // offset can never move past a failed event. Continuing instead
            // could publish a later event and persist its later
            // source_offset, which would skip this failed event forever on
            // restart.
            let (partition, kafka_offset) =
                match tail_source_publish_decision(&label, &evt.source_offset, publish_result) {
                    TailSourceStep::Publish { partition, offset } => (partition, offset),
                    TailSourceStep::Abort(reason) => {
                        error!("[cdc] tail_source kafka publish failed: {reason}");
                        self.metrics.inc_cdc_errors_total("transient");
                        return Err(reason);
                    }
                };
            info!(
                "[cdc] tail_source published {} → topic={} partition={} offset={}",
                label, topic, partition, kafka_offset
            );
            self.metrics.inc_cdc_wal_messages_received_total();
            // The journal and source offset have one PG authority (self.pool),
            // and therefore one commit. Abort this attempt on either failure;
            // continuing would let a later source offset skip this event.
            let config = SystemCatalogConfig::current();
            let retained = async {
                let mut tx = self.pool.begin().await?;
                let entry = super::journal::insert(&mut tx, &config, source_event_id, &topic,
                    &partition_key, &payload_string, Some(partition), Some(kafka_offset),
                    self.config.fenced_producer_epoch(), &self.config.transactional_id()).await?;
                sqlx::query(&format!("INSERT INTO {offsets_relation} (slot_name,last_offset,updated_at) VALUES ($1,$2,NOW()) ON CONFLICT (slot_name) DO UPDATE SET last_offset=EXCLUDED.last_offset,updated_at=NOW()"))
                    .bind(&slot_key).bind(&evt.source_offset).execute(&mut *tx).await?;
                tx.commit().await?;
                Ok::<_, sqlx::Error>(entry)
            }.await;
            match retained {
                Ok(entry) => {
                    let _ = self.broadcast_tx.send(entry.envelope);
                }
                Err(err) => {
                    self.metrics.inc_cdc_journal_failures_total();
                    return Err(format!(
                        "[cdc] source durable journal/offset commit failed for {label}: {err}"
                    ));
                }
            }
            if let Some(fence) = fence {
                fence
                    .check()
                    .await
                    .map_err(|e| format!("cdc source lease before publication receipt: {e}"))?;
            }
            source.acknowledge(&original_event).await?;
        }

        info!("[cdc] generic source tail ended: label={label}");
        Ok(())
    }
}
