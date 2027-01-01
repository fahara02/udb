//! The leader-elected webhook delivery worker for the native `WebhookService`,
//! extracted verbatim. The delivery targets/candidates are always compiled; the
//! durable-journal loaders, the SSRF-re-validating HTTP dispatch, and the
//! leader-tick entry points are `#[cfg(feature = "http-client")]` — no
//! `http-client` feature means no external HTTP worker.

#[cfg(feature = "http-client")]
use std::sync::Arc;

#[cfg(feature = "http-client")]
use sqlx::{PgPool, Row};
#[cfg(feature = "http-client")]
use uuid::Uuid;

#[cfg(feature = "http-client")]
use super::super::native_helpers::NativeEventContext;
#[cfg(feature = "http-client")]
use futures::StreamExt as _;

#[cfg(feature = "http-client")]
use super::config::{
    SIGNATURE_HEADER, STATUS_DEAD, STATUS_DELIVERED, STATUS_FAILED, STATUS_PENDING,
    TIMESTAMP_HEADER, TOPIC_DELIVERY_DEAD, TOPIC_DELIVERY_SUCCEEDED, TOPIC_WEBHOOK_DELIVERY_CDC,
    clamp_max_attempts, delivery_backoff, webhook_delivery_concurrency, webhook_delivery_timeout,
};
#[cfg(feature = "http-client")]
use super::model::delivery_model;
#[cfg(feature = "http-client")]
use super::security::{
    resolve_and_pin_target, sign_webhook_body_with_timestamp, webhook_event_matches_endpoint_scope,
};
#[cfg(feature = "http-client")]
use crate::metrics::MetricsRecorder;

// ── leader-elected delivery worker (design; leader spawn = follow-up) ──────────

/// One active webhook endpoint the delivery worker may deliver to. Tenant is the
/// VERIFIED endpoint tenant the subscription is BOUND to (never a request body).
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct WebhookDeliveryTarget {
    pub endpoint_id: String,
    pub tenant_id: String,
    pub url: String,
    pub topic_pattern: String,
    pub signing_secret: String,
    pub max_attempts: i32,
}

/// One CDC/outbox event the worker considers for delivery. The tenant is read
/// ONLY from the payload and matched against each endpoint's bound tenant.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct WebhookEventCandidate {
    pub topic: String,
    pub event_id: String,
    pub payload: serde_json::Value,
}

#[cfg(feature = "http-client")]
struct WebhookDeliveryJob {
    target: WebhookDeliveryTarget,
    event: WebhookEventCandidate,
    /// The event's journal position; the dispatcher's reader cursor follows it.
    position: i64,
    /// Set for a delivery resumed from its own row: a retry that was still
    /// owed (also across a broker restart) or a requested redelivery.
    prior: Option<PriorAttempts>,
}

/// What an unfinished delivery row already records.
#[cfg(feature = "http-client")]
#[derive(Debug, Clone)]
pub(crate) struct PriorAttempts {
    delivery_id: String,
    attempt_count: i32,
    response_status: i32,
    last_error: String,
}

/// The dispatcher's row in the journal reader cursors.
#[cfg(feature = "http-client")]
pub(crate) const WEBHOOK_JOURNAL_READER: &str = "webhook.dispatch";
/// Journal positions one dispatcher tick scans at most.
#[cfg(feature = "http-client")]
const WEBHOOK_JOURNAL_WINDOW: i64 = 5_000;

#[cfg(feature = "http-client")]
async fn terminal_delivery_exists(
    pool: &PgPool,
    endpoint_id: &str,
    event_id: &str,
) -> Result<bool, String> {
    let m = delivery_model();
    let rel = m.relation.clone();
    let count: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {rel} \
         WHERE {endpoint_id} = $1::UUID \
           AND {event_id} = $2 \
           AND {status} IN ($3, $4)",
        endpoint_id = m.q("endpoint_id"),
        event_id = m.q("event_id"),
        status = m.q("status"),
    ))
    .bind(endpoint_id)
    .bind(event_id)
    .bind(STATUS_DELIVERED)
    .bind(STATUS_DEAD)
    // The delivery worker spans tenants: unscoped, row security hides every row.
    .fetch_one(crate::runtime::system_scope::system(pool))
    .await
    .map_err(|err| format!("check webhook terminal delivery failed: {err}"))?;
    Ok(count > 0)
}

/// The delivery-job loader query. Bind order: `$1..$3` the webhook service's own
/// topics (never re-delivered), `$4`/`$5` the terminal statuses, `$6` the batch,
/// `$7`/`$8` the journal position window `(from, to]` the dispatcher's reader
/// cursor allows, so a tick never joins the whole retained journal.
///
/// Shared events: a change to a shared (global) table carries the reserved
/// shared tenant marker and is delivered to every tenant's matching endpoint,
/// as the CDC stream delivers it to every tenant. Any other event still joins
/// only its own tenant's endpoints.
///
/// Delivery window: an endpoint receives only journal events published at or
/// after its own `created_at`. Without that bound a newly created endpoint was
/// joined against the tenant's ENTIRE retained journal and received its whole
/// history — every past change, including ones from before the subscriber
/// existed or consented to receive them.
#[cfg(any(feature = "http-client", test))]
pub(super) fn webhook_delivery_jobs_sql(journal_relation: &str) -> String {
    let endpoint = super::model::endpoint_model();
    let delivery = super::model::delivery_model();
    let endpoint_rel = endpoint.relation.clone();
    let delivery_rel = delivery.relation.clone();
    format!(
        "SELECT \
            e.{endpoint_id}::TEXT AS endpoint_id, \
            e.{tenant_id}::TEXT AS tenant_id, \
            e.{url} AS url, \
            e.{topic_pattern} AS topic_pattern, \
            e.{signing_secret} AS signing_secret, \
            e.{max_attempts} AS max_attempts, \
            j.event_id::TEXT AS event_id, \
            j.topic AS topic, \
            j.payload::TEXT AS payload_json, \
            j.journal_position AS journal_position \
         FROM {journal_relation} j \
         JOIN {endpoint_rel} e \
           ON (e.{tenant_id}::TEXT = COALESCE(j.payload->>'tenant_id', '') \
               OR COALESCE(j.payload->>'tenant_id', '') = '{shared}') \
          AND e.{active} = true \
          AND e.{deleted_at} IS NULL \
          AND j.published_at >= e.{created_at} \
          AND ( \
              e.{topic_pattern} = '*' \
              OR (right(e.{topic_pattern}, 1) = '*' \
                  AND left(j.topic, GREATEST(length(e.{topic_pattern}) - 1, 0)) = \
                      left(e.{topic_pattern}, GREATEST(length(e.{topic_pattern}) - 1, 0))) \
              OR e.{topic_pattern} = j.topic \
          ) \
         WHERE j.delivery_state IN ('published', 'acked') \
           AND j.journal_position > $7 \
           AND j.journal_position <= $8 \
           AND j.topic <> $1 \
           AND j.topic <> $2 \
           AND j.topic <> $3 \
           AND NOT EXISTS ( \
               SELECT 1 FROM {delivery_rel} d \
               WHERE d.{delivery_endpoint_id} = e.{endpoint_id} \
                 AND d.{delivery_event_id} = j.event_id::TEXT \
                 AND d.{delivery_status} IN ($4, $5, '{pending}', '{failed}') \
           ) \
         ORDER BY j.journal_position ASC, e.{endpoint_id} ASC \
         LIMIT $6",
        endpoint_id = endpoint.q("endpoint_id"),
        tenant_id = endpoint.q("tenant_id"),
        url = endpoint.q("url"),
        topic_pattern = endpoint.q("topic_pattern"),
        signing_secret = endpoint.q("signing_secret"),
        max_attempts = endpoint.q("max_attempts"),
        active = endpoint.q("active"),
        deleted_at = endpoint.q("deleted_at"),
        created_at = endpoint.q("created_at"),
        delivery_endpoint_id = delivery.q("endpoint_id"),
        delivery_event_id = delivery.q("event_id"),
        delivery_status = delivery.q("status"),
        shared = crate::broker::SHARED_TENANT_MARKER,
        // An unfinished row belongs to the retry loader, which resumes it.
        pending = super::config::STATUS_PENDING,
        failed = super::config::STATUS_FAILED,
    )
}

/// Unfinished deliveries that are due: `$1`/`$2` the unfinished statuses, `$3`
/// the batch. Read from the delivery rows themselves, so a retry survives a
/// restart and a redelivery does not need the event to still be in the journal.
/// Rows of an inactive or deleted endpoint wait until it is active again.
#[cfg(any(feature = "http-client", test))]
pub(super) fn webhook_due_retries_sql() -> String {
    let endpoint = super::model::endpoint_model();
    let delivery = super::model::delivery_model();
    format!(
        "SELECT \
            d.{delivery_id}::TEXT AS delivery_id, \
            d.{event_id} AS event_id, \
            d.{topic} AS topic, \
            d.{payload_json}::TEXT AS payload_json, \
            d.{attempt_count} AS attempt_count, \
            d.{response_status} AS response_status, \
            COALESCE(d.{last_error}, '') AS last_error, \
            e.{e_endpoint_id}::TEXT AS endpoint_id, \
            e.{e_tenant_id}::TEXT AS tenant_id, \
            e.{url} AS url, \
            e.{topic_pattern} AS topic_pattern, \
            e.{signing_secret} AS signing_secret, \
            e.{max_attempts} AS max_attempts \
         FROM {delivery_rel} d \
         JOIN {endpoint_rel} e \
           ON e.{e_endpoint_id} = d.{d_endpoint_id} \
          AND e.{e_tenant_id} = d.{d_tenant_id} \
          AND e.{active} = true \
          AND e.{deleted_at} IS NULL \
         WHERE d.{status} IN ($1, $2) \
           AND (d.{next_attempt_at} IS NULL OR d.{next_attempt_at} <= now()) \
         ORDER BY d.{next_attempt_at} ASC NULLS FIRST, d.{delivery_id} \
         LIMIT $3",
        delivery_rel = delivery.relation,
        endpoint_rel = endpoint.relation,
        delivery_id = delivery.q("delivery_id"),
        event_id = delivery.q("event_id"),
        topic = delivery.q("topic"),
        payload_json = delivery.q("payload_json"),
        attempt_count = delivery.q("attempt_count"),
        response_status = delivery.q("response_status"),
        last_error = delivery.q("last_error"),
        status = delivery.q("status"),
        next_attempt_at = delivery.q("next_attempt_at"),
        d_endpoint_id = delivery.q("endpoint_id"),
        d_tenant_id = delivery.q("tenant_id"),
        e_endpoint_id = endpoint.q("endpoint_id"),
        e_tenant_id = endpoint.q("tenant_id"),
        url = endpoint.q("url"),
        topic_pattern = endpoint.q("topic_pattern"),
        signing_secret = endpoint.q("signing_secret"),
        max_attempts = endpoint.q("max_attempts"),
        active = endpoint.q("active"),
        deleted_at = endpoint.q("deleted_at"),
    )
}

#[cfg(feature = "http-client")]
async fn load_due_retry_jobs(pool: &PgPool, batch: i64) -> Result<Vec<WebhookDeliveryJob>, String> {
    let rows = sqlx::query(&webhook_due_retries_sql())
        .bind(STATUS_PENDING)
        .bind(STATUS_FAILED)
        .bind(batch.max(1))
        .fetch_all(crate::runtime::system_scope::system(pool))
        .await
        .map_err(|err| format!("load due webhook retries failed: {err}"))?;
    let mut jobs = Vec::with_capacity(rows.len());
    for row in rows {
        let text = |column: &str| -> Result<String, String> {
            row.try_get(column)
                .map_err(|err| format!("decode webhook retry {column} failed: {err}"))
        };
        let number = |column: &str| -> Result<i32, String> {
            row.try_get(column)
                .map_err(|err| format!("decode webhook retry {column} failed: {err}"))
        };
        let payload = serde_json::from_str(&text("payload_json")?)
            .map_err(|err| format!("decode webhook retry payload JSON failed: {err}"))?;
        jobs.push(WebhookDeliveryJob {
            target: WebhookDeliveryTarget {
                endpoint_id: text("endpoint_id")?,
                tenant_id: text("tenant_id")?,
                url: text("url")?,
                topic_pattern: text("topic_pattern")?,
                signing_secret: text("signing_secret")?,
                max_attempts: number("max_attempts")?,
            },
            event: WebhookEventCandidate {
                topic: text("topic")?,
                event_id: text("event_id")?,
                payload,
            },
            position: 0,
            prior: Some(PriorAttempts {
                delivery_id: text("delivery_id")?,
                attempt_count: number("attempt_count")?,
                response_status: number("response_status")?,
                last_error: text("last_error")?,
            }),
        });
    }
    Ok(jobs)
}

#[cfg(feature = "http-client")]
async fn load_webhook_delivery_jobs(
    pool: &PgPool,
    journal_relation: &str,
    batch: i64,
    window: (i64, i64),
) -> Result<Vec<WebhookDeliveryJob>, String> {
    let limit = batch.max(1);
    let rows = sqlx::query(&webhook_delivery_jobs_sql(journal_relation))
        .bind(TOPIC_DELIVERY_SUCCEEDED)
        .bind(TOPIC_DELIVERY_DEAD)
        .bind(TOPIC_WEBHOOK_DELIVERY_CDC)
        .bind(STATUS_DELIVERED)
        .bind(STATUS_DEAD)
        .bind(limit)
        .bind(window.0)
        .bind(window.1)
        .fetch_all(crate::runtime::system_scope::system(pool))
        .await
        .map_err(|err| format!("load webhook delivery jobs failed: {err}"))?;

    let mut jobs = Vec::with_capacity(rows.len());
    for row in rows {
        let payload_json: String = row
            .try_get("payload_json")
            .map_err(|err| format!("decode webhook event payload failed: {err}"))?;
        let payload = serde_json::from_str(&payload_json)
            .map_err(|err| format!("decode webhook event payload JSON failed: {err}"))?;
        jobs.push(WebhookDeliveryJob {
            target: WebhookDeliveryTarget {
                endpoint_id: row
                    .try_get("endpoint_id")
                    .map_err(|err| format!("decode webhook endpoint id failed: {err}"))?,
                tenant_id: row
                    .try_get("tenant_id")
                    .map_err(|err| format!("decode webhook tenant id failed: {err}"))?,
                url: row
                    .try_get("url")
                    .map_err(|err| format!("decode webhook url failed: {err}"))?,
                topic_pattern: row
                    .try_get("topic_pattern")
                    .map_err(|err| format!("decode webhook topic pattern failed: {err}"))?,
                signing_secret: row
                    .try_get("signing_secret")
                    .map_err(|err| format!("decode webhook signing secret failed: {err}"))?,
                max_attempts: row
                    .try_get("max_attempts")
                    .map_err(|err| format!("decode webhook max attempts failed: {err}"))?,
            },
            event: WebhookEventCandidate {
                topic: row
                    .try_get("topic")
                    .map_err(|err| format!("decode webhook event topic failed: {err}"))?,
                event_id: row
                    .try_get("event_id")
                    .map_err(|err| format!("decode webhook event id failed: {err}"))?,
                payload,
            },
            position: row
                .try_get("journal_position")
                .map_err(|err| format!("decode webhook event position failed: {err}"))?,
            prior: None,
        });
    }
    Ok(jobs)
}

/// Bounded retries for the delivery-journal write. Small and quick: the goal
/// is to survive a transient blip, not to hold the worker while a database is
/// down.
#[cfg(feature = "http-client")]
const JOURNAL_INSERT_MAX_ATTEMPTS: u32 = 3;

/// One attempt at recording a completed delivery: the journal row and, when the
/// caller supplied one, the delivery event — in a single transaction.
///
/// Split out so the first attempt and every retry run the identical statement
/// pair, and so the two records can never diverge.
#[cfg(feature = "http-client")]
async fn write_delivery_record(
    pool: &PgPool,
    sql: &str,
    row: &DeliveryJournalRow<'_>,
    outbox: Option<&(
        String,
        crate::runtime::core::native_store::NativeOutboxTransactionWrite,
    )>,
) -> Result<(), sqlx::Error> {
    let mut tx = crate::runtime::system_scope::tenant(pool, row.tenant_id)
        .begin()
        .await?;
    sqlx::query(sql)
        .bind(row.delivery_id)
        .bind(row.tenant_id)
        .bind(row.endpoint_id)
        .bind(row.event_id)
        .bind(row.topic)
        .bind(row.status)
        .bind(row.attempt_count)
        .bind(row.response_status)
        .bind(row.signature)
        .bind(row.last_error)
        .bind(row.payload_text)
        .bind(row.status == STATUS_DELIVERED || row.status == STATUS_DEAD)
        .bind(row.retry_in_secs)
        .execute(&mut *tx)
        .await?;
    if let Some((relation, event)) = outbox {
        crate::runtime::cdc::insert_outbox_row(
            &mut *tx,
            relation,
            event.event_id,
            &event.topic,
            &event.partition_key,
            &event.envelope,
        )
        .await?;
    }
    tx.commit().await
}

/// The bound values of one delivery-journal row.
#[cfg(feature = "http-client")]
struct DeliveryJournalRow<'a> {
    delivery_id: &'a str,
    tenant_id: &'a str,
    endpoint_id: &'a str,
    event_id: &'a str,
    topic: &'a str,
    status: &'a str,
    attempt_count: i32,
    response_status: i32,
    signature: &'a str,
    last_error: &'a str,
    payload_text: &'a str,
    /// Seconds until the next attempt; 0 for a finished delivery.
    retry_in_secs: i64,
}

/// Write one delivery row (inserted, or updated in place while it is being
/// retried) plus, for a finished delivery, its delivery event, in one
/// transaction (best-effort; logged on failure).
#[cfg(feature = "http-client")]
#[allow(clippy::too_many_arguments)]
async fn insert_delivery_journal(
    pool: &PgPool,
    delivery_id: &str,
    retry_in_secs: i64,
    tenant_id: &str,
    endpoint_id: &str,
    event_id: &str,
    topic: &str,
    status: &str,
    attempt_count: i32,
    response_status: i32,
    signature: &str,
    last_error: &str,
    payload: &serde_json::Value,
    // The delivery event, committed WITH the journal row. Both describe the same
    // completed POST, so writing them separately allowed the journal to land while
    // the event was lost — consumers then never hear about a delivery this broker
    // has recorded, and nothing re-derives it.
    outbox: Option<(
        String,
        crate::runtime::core::native_store::NativeOutboxTransactionWrite,
    )>,
) {
    let m = delivery_model();
    let rel = m.relation.clone();
    let delivery_row_id = delivery_id;
    let payload_text = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string());
    // Hoisted so the retry below reuses the EXACT same statement.
    let sql = format!(
        "INSERT INTO {rel} \
         ({delivery_id}, {tenant_id}, {endpoint_id}, {event_id}, {topic}, {status}, {attempt_count}, {response_status}, {signature}, {last_error}, {payload_json}, {delivered_at}, {next_attempt_at}) \
         VALUES ($1::UUID, $2::UUID, $3::UUID, $4, $5, $6, $7, $8, NULLIF($9, ''), NULLIF($10, ''), $11::JSONB, \
                 CASE WHEN $12::BOOLEAN THEN now() END, \
                 CASE WHEN $13::BIGINT > 0 THEN now() + ($13::BIGINT * INTERVAL '1 second') END) \
         ON CONFLICT ({delivery_id}) DO UPDATE SET \
           {status} = EXCLUDED.{status}, {attempt_count} = EXCLUDED.{attempt_count}, \
           {response_status} = EXCLUDED.{response_status}, {signature} = EXCLUDED.{signature}, \
           {last_error} = EXCLUDED.{last_error}, {delivered_at} = EXCLUDED.{delivered_at}, \
           {next_attempt_at} = EXCLUDED.{next_attempt_at}",
        delivery_id = m.q("delivery_id"),
        tenant_id = m.q("tenant_id"),
        endpoint_id = m.q("endpoint_id"),
        event_id = m.q("event_id"),
        topic = m.q("topic"),
        status = m.q("status"),
        attempt_count = m.q("attempt_count"),
        response_status = m.q("response_status"),
        signature = m.q("signature"),
        last_error = m.q("last_error"),
        payload_json = m.q("payload_json"),
        delivered_at = m.q("delivered_at"),
        next_attempt_at = m.q("next_attempt_at"),
    );
    let row = DeliveryJournalRow {
        delivery_id: delivery_row_id,
        tenant_id,
        endpoint_id,
        event_id,
        topic,
        status,
        attempt_count,
        response_status,
        signature,
        last_error,
        payload_text: &payload_text,
        retry_in_secs,
    };
    let result = write_delivery_record(pool, &sql, &row, outbox.as_ref()).await;
    if let Err(err) = result {
        // This is NOT a cosmetic logging failure. The loader selects outbox events
        // that have no DELIVERED/DEAD delivery row, so an unwritten journal entry
        // means the very same webhook is POSTed again on the next pass, and the
        // next — an unbounded redelivery loop against a receiver that already got
        // the event, caused by our own bookkeeping.
        //
        // The POST has already happened and cannot be un-sent, so the only correct
        // response is to try harder to record it, then say plainly what will
        // happen if we still cannot.
        for attempt in 1..=JOURNAL_INSERT_MAX_ATTEMPTS {
            tokio::time::sleep(std::time::Duration::from_millis(100 * attempt as u64)).await;
            if write_delivery_record(pool, &sql, &row, outbox.as_ref())
                .await
                .is_ok()
            {
                tracing::warn!(
                    endpoint_id,
                    event_id,
                    attempt,
                    "webhook delivery journal insert succeeded on retry"
                );
                return;
            }
        }
        tracing::error!(
            endpoint_id,
            event_id,
            error = %err,
            "webhook delivery journal insert failed after retries; this event has ALREADY been delivered but is not recorded, so the worker will redeliver it on every subsequent pass until the row can be written"
        );
    }
}

/// TEST-ONLY: lets the delivery worker POST to a cleartext `http://` LOOPBACK
/// socket (`http://127.0.0.1:<port>/...`) so a live seam test can run a local
/// receiver. Compiled only into test builds; production keeps the full https +
/// SSRF guard ([`resolve_and_pin_target`]) for every target.
#[cfg(all(feature = "http-client", test))]
pub(crate) static ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The delivery-time target: the SSRF-validated, address-pinned target. In
/// test builds only, a loopback `http://ip:port` URL is pinned directly when
/// [`ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST`] is set.
#[cfg(feature = "http-client")]
async fn delivery_target(url: &str) -> Result<super::security::ValidatedTarget, tonic::Status> {
    #[cfg(test)]
    if ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST.load(std::sync::atomic::Ordering::SeqCst)
        && let Some(addr) = url
            .strip_prefix("http://")
            .and_then(|rest| rest.split('/').next())
            .and_then(|hostport| hostport.parse::<std::net::SocketAddr>().ok())
        && addr.ip().is_loopback()
    {
        return Ok(super::security::ValidatedTarget {
            host: addr.ip().to_string(),
            port: addr.port(),
            addrs: vec![addr],
        });
    }
    resolve_and_pin_target(url).await
}

/// Current unix time in whole seconds (saturating), the timestamp bound into the
/// delivery signature and emitted in the `X-Udb-Timestamp` header.
#[cfg(feature = "http-client")]
fn current_unix_timestamp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Run ONE delivery pass over supplied candidates. For each
/// candidate event and each endpoint whose BOUND tenant + subscription matches
/// ([`webhook_event_matches_endpoint_scope`]): re-validate AND PIN the target
/// against the SSRF guard at delivery time (defeats DNS rebinding at the connect
/// layer — [`resolve_and_pin_target`]), sign the timestamped body
/// ([`sign_webhook_body_with_timestamp`]), POST it (redirects DISABLED so a 3xx to
/// an internal host can never be followed past the guard; a bounded per-delivery
/// timeout so one black-holed endpoint cannot pin the worker) with retries/backoff,
/// journal the terminal outcome, and on attempt exhaustion emit the dead-letter
/// event (`udb.webhook.delivery.dead.v1`). Returns the count of events delivered
/// successfully. Best-effort per (event, endpoint): one failing target never
/// aborts the pass.
///
#[cfg(feature = "http-client")]
#[cfg_attr(test, allow(dead_code))]
#[allow(dead_code)]
pub(crate) async fn run_webhook_delivery_once(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    endpoints: &[WebhookDeliveryTarget],
    events: &[WebhookEventCandidate],
    metrics: Option<&Arc<dyn MetricsRecorder>>,
) -> Result<u64, String> {
    deliver_events(pool, outbox_relation, endpoints, events, None, metrics).await
}

/// [`run_webhook_delivery_once`], optionally resuming the unfinished delivery
/// row `prior` of the one (endpoint, event) pair it is then given.
#[cfg(feature = "http-client")]
async fn deliver_events(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    endpoints: &[WebhookDeliveryTarget],
    events: &[WebhookEventCandidate],
    prior: Option<&PriorAttempts>,
    metrics: Option<&Arc<dyn MetricsRecorder>>,
) -> Result<u64, String> {
    let mut delivered: u64 = 0;
    for event in events {
        let body = serde_json::to_vec(&event.payload).unwrap_or_default();
        for endpoint in endpoints {
            // Fail-closed tenant-bound scope: a tenant-less / cross-tenant event,
            // or a non-subscribed topic, is never delivered.
            if !webhook_event_matches_endpoint_scope(
                &endpoint.tenant_id,
                &endpoint.topic_pattern,
                &event.topic,
                &event.payload,
            ) {
                // A queued row whose endpoint no longer subscribes to it would
                // otherwise stay due for ever.
                if let Some(prior) = prior {
                    insert_delivery_journal(
                        pool,
                        &prior.delivery_id,
                        0,
                        &endpoint.tenant_id,
                        &endpoint.endpoint_id,
                        &event.event_id,
                        &event.topic,
                        STATUS_DEAD,
                        prior.attempt_count,
                        prior.response_status,
                        "",
                        "the endpoint no longer subscribes to this event",
                        &event.payload,
                        None,
                    )
                    .await;
                }
                continue;
            }
            if terminal_delivery_exists(pool, &endpoint.endpoint_id, &event.event_id).await? {
                continue;
            }
            // One timestamp per delivery, bound into the signed material and sent
            // in the header so receivers can reject stale/replayed deliveries.
            let timestamp = current_unix_timestamp();
            let timestamp_header = timestamp.to_string();
            let signature =
                sign_webhook_body_with_timestamp(&endpoint.signing_secret, timestamp, &body);
            let max_attempts = clamp_max_attempts(endpoint.max_attempts).max(1) as u32;
            let delivery_id = prior.map_or_else(
                || Uuid::new_v4().to_string(),
                |prior| prior.delivery_id.clone(),
            );
            let mut last_status: i32 = prior.map_or(0, |prior| prior.response_status);
            let mut last_error = prior.map_or_else(String::new, |prior| prior.last_error.clone());
            let mut ok = false;
            let mut attempts_observed: i32 = prior.map_or(0, |prior| prior.attempt_count.max(0));
            // Attempts already made before a restart count against the budget.
            for attempt in (attempts_observed as u32 + 1)..=max_attempts {
                attempts_observed = attempt as i32;
                if !crate::runtime::security::outbound_delivery_enabled() {
                    last_error = crate::runtime::security::OUTBOUND_DELIVERY_OFF.to_string();
                    break;
                }
                // SSRF re-check AND address PIN at DELIVERY time: resolve+validate
                // once here, then connect to exactly those addresses so reqwest
                // never re-resolves the hostname (closing the DNS-rebinding TOCTOU).
                let target = match delivery_target(&endpoint.url).await {
                    Ok(target) => target,
                    Err(err) => {
                        last_error = err.message().to_string();
                        break; // a blocked target never becomes deliverable on retry
                    }
                };
                // Per-request client pinned to the validated address(es), with
                // redirects DISABLED (a 302 to 169.254.169.254 / any internal host
                // is returned as a non-success status, never followed) and a
                // bounded timeout so a black-holed endpoint cannot pin the worker.
                //
                // TODO(leader-wire): the SHARED delivery client built in
                // `src/runtime/service/mod.rs` (`reqwest::Client::new()`) must also
                // be constructed as
                //   `reqwest::Client::builder()
                //        .redirect(reqwest::redirect::Policy::none())
                //        .timeout(webhook_service::webhook_delivery_timeout())
                //        .build()`
                // as defense-in-depth for any caller that still uses it; this
                // worker no longer relies on it (it pins per request below).
                let client = match reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(webhook_delivery_timeout())
                    .resolve_to_addrs(&target.host, &target.addrs)
                    .build()
                {
                    Ok(client) => client,
                    Err(err) => {
                        last_error = format!("webhook delivery client build failed: {err}");
                        break;
                    }
                };
                match client
                    .post(endpoint.url.as_str())
                    .header(SIGNATURE_HEADER, signature.as_str())
                    .header(TIMESTAMP_HEADER, timestamp_header.as_str())
                    .header("content-type", "application/json")
                    .body(body.clone())
                    .send()
                    .await
                {
                    Ok(resp) => {
                        last_status = i32::from(resp.status().as_u16());
                        if resp.status().is_success() {
                            ok = true;
                            last_error.clear();
                            break;
                        }
                        last_error = format!("non-success status {last_status}");
                    }
                    Err(err) => {
                        last_error = err.to_string();
                    }
                }
                if attempt < max_attempts {
                    let backoff = delivery_backoff(attempt);
                    // Recorded BEFORE the wait: the failure and the next try are
                    // readable now, and a restart resumes from here.
                    insert_delivery_journal(
                        pool,
                        &delivery_id,
                        backoff.as_secs().max(1) as i64,
                        &endpoint.tenant_id,
                        &endpoint.endpoint_id,
                        &event.event_id,
                        &event.topic,
                        STATUS_FAILED,
                        attempts_observed,
                        last_status,
                        &signature,
                        &last_error,
                        &event.payload,
                        None,
                    )
                    .await;
                    tokio::time::sleep(backoff).await;
                }
            }

            let status = if ok { STATUS_DELIVERED } else { STATUS_DEAD };
            let attempts = attempts_observed.max(1);
            // Build the delivery event BEFORE the journal write so both records of
            // this completed POST commit in one transaction. Dead-lettering after
            // max attempts stays fail-closed and durably recorded.
            let (event_topic, event_payload, event_context) = if ok {
                delivered = delivered.saturating_add(1);
                (
                    TOPIC_DELIVERY_SUCCEEDED,
                    serde_json::json!({
                        "tenant_id": endpoint.tenant_id,
                        "endpoint_id": endpoint.endpoint_id,
                        "event_id": event.event_id,
                        "topic": event.topic,
                        "response_status": last_status,
                    }),
                    NativeEventContext {
                        operation: "webhook.deliver".to_string(),
                        target_resource: endpoint.endpoint_id.clone(),
                        ..NativeEventContext::default()
                    },
                )
            } else {
                (
                    TOPIC_DELIVERY_DEAD,
                    serde_json::json!({
                        "tenant_id": endpoint.tenant_id,
                        "endpoint_id": endpoint.endpoint_id,
                        "event_id": event.event_id,
                        "topic": event.topic,
                        "attempts": attempts,
                        "last_error": last_error,
                    }),
                    NativeEventContext {
                        operation: "webhook.dead_letter".to_string(),
                        outcome: "failure".to_string(),
                        target_resource: endpoint.endpoint_id.clone(),
                        ..NativeEventContext::default()
                    },
                )
            };
            let delivery_event = outbox_relation.and_then(|relation| {
                match crate::runtime::service::native_helpers::native_transaction_outbox_op(
                    Some(relation),
                    event_topic,
                    &endpoint.endpoint_id,
                    &endpoint.tenant_id,
                    "",
                    event_payload,
                    event_context,
                ) {
                    Ok(Some(
                        crate::runtime::core::native_store::NativeEntityTransactionOp::Outbox(
                            write,
                        ),
                    )) => Some((relation.to_string(), write)),
                    Ok(_) => None,
                    Err(reject) => {
                        tracing::warn!(
                            topic = event_topic,
                            error = %reject,
                            "refusing to enqueue non-compliant webhook delivery event; the journal row still stands"
                        );
                        if let Some(metrics) = metrics {
                            metrics.inc_outbox_enqueue_failures_total("native_compliance");
                        }
                        None
                    }
                }
            });
            insert_delivery_journal(
                pool,
                &delivery_id,
                0,
                &endpoint.tenant_id,
                &endpoint.endpoint_id,
                &event.event_id,
                &event.topic,
                status,
                attempts,
                last_status,
                &signature,
                &last_error,
                &event.payload,
                delivery_event,
            )
            .await;
        }
    }
    Ok(delivered)
}

/// The HMAC key a delivery signs with, from the result of decrypting the stored
/// secret. Refused when decryption failed, or when the "decrypted" value is
/// still an AEAD envelope (a sealed secret on a broker with no key configured
/// passes through `decrypt_secret_at_rest` unchanged) — signing with ciphertext
/// would ship an unverifiable signature keyed by the sealed envelope.
#[cfg(any(feature = "http-client", test))]
pub(super) fn resolve_signing_secret(decrypted: Result<String, String>) -> Result<String, String> {
    let plain =
        decrypted.map_err(|err| format!("webhook signing secret could not be decrypted: {err}"))?;
    if crate::runtime::executor_utils::is_ciphertext(&plain) {
        return Err(
            "webhook signing secret is sealed at rest but no decryption key is configured"
                .to_string(),
        );
    }
    if plain.is_empty() {
        return Err("webhook signing secret is empty".to_string());
    }
    Ok(plain)
}

/// Dead-letter one (endpoint, event) delivery that cannot be signed: journal a
/// DEAD row with the reason (so the loader stops selecting it and the operator
/// sees why) and emit the dead-letter event, without any POST.
#[cfg(feature = "http-client")]
async fn dead_letter_unsignable(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    job: &WebhookDeliveryJob,
    reason: &str,
    metrics: Option<&Arc<dyn MetricsRecorder>>,
) {
    let endpoint = &job.target;
    let event = &job.event;
    let delivery_event = outbox_relation.and_then(|relation| {
        match crate::runtime::service::native_helpers::native_transaction_outbox_op(
            Some(relation),
            TOPIC_DELIVERY_DEAD,
            &endpoint.endpoint_id,
            &endpoint.tenant_id,
            "",
            serde_json::json!({
                "tenant_id": endpoint.tenant_id,
                "endpoint_id": endpoint.endpoint_id,
                "event_id": event.event_id,
                "topic": event.topic,
                "attempts": 0,
                "last_error": reason,
            }),
            NativeEventContext {
                operation: "webhook.dead_letter".to_string(),
                outcome: "failure".to_string(),
                target_resource: endpoint.endpoint_id.clone(),
                ..NativeEventContext::default()
            },
        ) {
            Ok(Some(crate::runtime::core::native_store::NativeEntityTransactionOp::Outbox(
                write,
            ))) => Some((relation.to_string(), write)),
            Ok(_) => None,
            Err(reject) => {
                tracing::warn!(
                    topic = TOPIC_DELIVERY_DEAD,
                    error = %reject,
                    "refusing to enqueue non-compliant webhook delivery event; the journal row still stands"
                );
                if let Some(metrics) = metrics {
                    metrics.inc_outbox_enqueue_failures_total("native_compliance");
                }
                None
            }
        }
    });
    let delivery_id = job.prior.as_ref().map_or_else(
        || Uuid::new_v4().to_string(),
        |prior| prior.delivery_id.clone(),
    );
    insert_delivery_journal(
        pool,
        &delivery_id,
        0,
        &endpoint.tenant_id,
        &endpoint.endpoint_id,
        &event.event_id,
        &event.topic,
        STATUS_DEAD,
        job.prior.as_ref().map_or(0, |prior| prior.attempt_count),
        job.prior.as_ref().map_or(0, |prior| prior.response_status),
        "",
        reason,
        &event.payload,
        delivery_event,
    )
    .await;
}

/// Run one leader-owned worker tick from the durable CDC journal. The loader
/// returns endpoint/event pairs that still lack a terminal delivery journal row,
/// so repeated ticks are idempotent and bounded.
///
/// `_http` is the process-shared client built in `serve()`; the worker no longer
/// uses it (each delivery builds a per-request client pinned to the SSRF-validated
/// address — see [`run_webhook_delivery_once`]). It is kept in the signature only
/// to avoid touching the shared `serve()` call site.
#[cfg(feature = "http-client")]
pub(crate) async fn run_webhook_delivery_worker_once(
    _http: &reqwest::Client,
    pool: &PgPool,
    outbox_relation: Option<&str>,
    journal_relation: &str,
    batch: i64,
    metrics: Option<&Arc<dyn MetricsRecorder>>,
    runtime: &crate::runtime::DataBrokerRuntime,
) -> Result<i64, String> {
    use crate::runtime::cdc::journal;
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    // Read the head before looking for endpoints, so an endpoint created after
    // this check only ever sees positions beyond the cursor set below.
    let head = journal::head(pool, &catalog)
        .await
        .map_err(|err| format!("read CDC journal head failed: {err}"))?;
    let endpoint = super::model::endpoint_model();
    let any_endpoint: bool = sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM {rel} WHERE {active} = true AND {deleted_at} IS NULL)",
        rel = endpoint.relation,
        active = endpoint.q("active"),
        deleted_at = endpoint.q("deleted_at"),
    ))
    .fetch_one(crate::runtime::system_scope::system(pool))
    .await
    .map_err(|err| format!("check active webhook endpoints failed: {err}"))?;
    if !any_endpoint {
        // Nothing can be delivered; skip the journal entirely.
        journal::advance_reader(pool, &catalog, WEBHOOK_JOURNAL_READER, head)
            .await
            .map_err(|err| format!("advance webhook journal reader failed: {err}"))?;
        return Ok(0);
    }
    let window = journal::reader_window(
        pool,
        &catalog,
        WEBHOOK_JOURNAL_READER,
        head,
        WEBHOOK_JOURNAL_WINDOW,
    )
    .await
    .map_err(|err| format!("read webhook journal reader failed: {err}"))?;
    let loaded = load_webhook_delivery_jobs(pool, journal_relation, batch, window).await?;
    // A full page may stop inside one event's endpoint fan-out, so the next
    // tick re-reads that event; delivered pairs are excluded by the loader.
    let next_position = if (loaded.len() as i64) < batch.max(1) {
        window.1
    } else {
        loaded
            .last()
            .map_or(window.1, |job| job.position - 1)
            .max(window.0)
    };
    // Owed retries and requested redeliveries, after the journal positions were
    // taken from the new events alone.
    let mut loaded = loaded;
    loaded.extend(load_due_retry_jobs(pool, batch).await?);
    // NTF1: the loaded signing_secret is sealed at rest (see create_endpoint);
    // decrypt it to the plaintext HMAC key before signing. `decrypt_secret_at_rest`
    // returns a plaintext value unchanged, so a mixed plaintext/ciphertext rollout
    // (pre-fix rows + newly-sealed rows) both sign correctly. A secret that
    // cannot be decrypted FAILS the delivery (dead-lettered, never POSTed): the
    // old code kept the ciphertext and signed with it, sending the receiver a
    // signature it can never verify and the sealed secret's envelope as the key.
    let mut jobs = Vec::with_capacity(loaded.len());
    for mut job in loaded {
        match resolve_signing_secret(runtime.decrypt_secret_at_rest(&job.target.signing_secret)) {
            Ok(plain) => {
                job.target.signing_secret = plain;
                jobs.push(job);
            }
            Err(reason) => {
                tracing::error!(
                    endpoint_id = %job.target.endpoint_id,
                    event_id = %job.event.event_id,
                    error = %reason,
                    "webhook delivery refused: signing secret unavailable; dead-lettered without sending"
                );
                dead_letter_unsignable(pool, outbox_relation, &job, &reason, metrics).await;
            }
        }
    }
    // Bounded-concurrency fan-out: each job is an independent (endpoint, event)
    // delivery, so one slow/black-holed endpoint (capped by the per-delivery
    // timeout) never head-of-line-blocks other tenants' deliveries in this tick.
    let concurrency = webhook_delivery_concurrency();
    // Materialize the per-job delivery futures eagerly so the bounded-concurrency
    // stream owns concrete futures. A lazy `Map` closure returning a future that
    // borrows its `&job` argument can't satisfy the `for<'a>` bound the
    // leader-spawned task requires ("FnOnce is not general enough").
    let deliveries: Vec<_> = jobs
        .iter()
        .map(|job| {
            deliver_events(
                pool,
                outbox_relation,
                std::slice::from_ref(&job.target),
                std::slice::from_ref(&job.event),
                job.prior.as_ref(),
                metrics,
            )
        })
        .collect();
    let results = futures::stream::iter(deliveries)
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;
    let mut delivered = 0u64;
    for result in results {
        delivered = delivered.saturating_add(result?);
    }
    // Every loaded pair reached a terminal record, so the window is done.
    journal::advance_reader(pool, &catalog, WEBHOOK_JOURNAL_READER, next_position)
        .await
        .map_err(|err| format!("advance webhook journal reader failed: {err}"))?;
    Ok(i64::try_from(delivered).unwrap_or(i64::MAX))
}
