//! Retain an event a consumer could not handle in the ordinary dead-letter
//! queue. Named consumers (`NackCdcEvents`) and consumer groups
//! (`ClaimCdcEvents` / `SettleCdcEvents`) share this record.
use sqlx::PgConnection;
use uuid::Uuid;

use crate::runtime::system::SystemCatalogConfig;

/// One consumer's failure on one retained journal event.
pub(crate) struct ConsumerFailure<'a> {
    pub(crate) event_id: Uuid,
    pub(crate) topic: &'a str,
    pub(crate) payload: &'a serde_json::Value,
    pub(crate) tenant_id: &'a str,
    pub(crate) project_id: &'a str,
    pub(crate) owner: &'a str,
    pub(crate) consumer: &'a str,
    pub(crate) topic_pattern: &'a str,
    pub(crate) attempts: u32,
    pub(crate) reason: &'a str,
}

/// Write the failure inside the caller's settlement transaction. Repeating the
/// same consumer's failure changes nothing. `false` means the event is already
/// dead-lettered under another tenant or project and nothing was written.
pub(crate) async fn retain(
    conn: &mut PgConnection,
    config: &SystemCatalogConfig,
    failure: &ConsumerFailure<'_>,
) -> Result<bool, sqlx::Error> {
    use sha2::{Digest, Sha256};
    // An event can fail for several independent named consumers.
    // The existing DLQ's unique(event_id) is kept; record each
    // failure under an unambiguous, bounded identity key.
    let mut hasher = Sha256::new();
    for part in [failure.owner, failure.consumer, failure.topic_pattern] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let failure_key = format!("{:x}", hasher.finalize());
    let now = chrono::Utc::now();
    let mut dlq_payload = serde_json::json!({
        "failed_event": failure.payload,
        "failure_metadata": {
            "service": "udb-cdc-consumer", "error_type": "CONSUMER_HANDLER_FAILED",
            "error_message": failure.reason, "failed_at": now, "retry_count": 0,
        },
        "consumer_failures": {},
    });
    dlq_payload["consumer_failures"][&failure_key] = serde_json::json!({
        "owner_identity": failure.owner, "consumer_name": failure.consumer,
        "topic_pattern": failure.topic_pattern, "attempts": failure.attempts,
        "failure_reason": failure.reason, "failed_at": now,
    });
    let dlq = config.dlq_relation();
    let dlq_id: Option<Uuid> = sqlx::query_scalar(&format!(
        "INSERT INTO {dlq} AS current_dlq (event_id, topic, tenant_id, project_id, payload, error_type, error_message, status, next_retry_at) \
         VALUES ($1, $2, $3, $4, $5, 'CONSUMER_HANDLER_FAILED', $6, 'QUARANTINED', NULL) \
         ON CONFLICT (event_id) DO UPDATE SET \
           payload = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.payload ELSE (CASE WHEN current_dlq.payload ? 'failed_event' THEN current_dlq.payload ELSE jsonb_build_object('failed_event', current_dlq.payload, 'failure_metadata', EXCLUDED.payload->'failure_metadata') END) || jsonb_build_object('consumer_failures', COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) || (EXCLUDED.payload->'consumer_failures')) END, \
           status = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.status ELSE 'QUARANTINED' END, \
           next_retry_at = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.next_retry_at ELSE NULL END, \
           updated_at = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.updated_at ELSE NOW() END \
         WHERE current_dlq.tenant_id = EXCLUDED.tenant_id AND current_dlq.project_id = EXCLUDED.project_id AND current_dlq.topic = EXCLUDED.topic \
         RETURNING dlq_id"
    ))
    .bind(failure.event_id)
    .bind(failure.topic)
    .bind(failure.tenant_id)
    .bind(failure.project_id)
    .bind(dlq_payload)
    .bind(failure.reason)
    .bind(&failure_key)
    .fetch_optional(conn)
    .await?;
    Ok(dlq_id.is_some())
}
