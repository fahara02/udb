#![allow(clippy::result_large_err)]

//! Pure utility helpers shared across executor modules and the core runtime.
//! Nothing in this module depends on `DataBrokerRuntime` directly.

#[cfg(feature = "s3")]
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    env,
    future::Future,
    sync::Mutex,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use prost_types::{ListValue, Struct, Value as ProstValue, value::Kind};
use serde_json::Value as JsonValue;
use sha2::{Digest, Sha256};

use crate::broker::RequestContext;
use crate::generation::{
    CatalogManifest, ManifestColumn, ManifestMaterializedView, ManifestStore, ManifestTable,
};
use crate::proto::{RecordSet, RequestContext as ProtoRequestContext, Row as ProtoRow};

// ── Object-store limits ──────────────────────────────────────────────────────

/// Generic inline object writes are capped; larger uploads should use
/// presigned/resumable upload flows rather than the generic RPC body.
pub(crate) const INLINE_OBJECT_LIMIT_BYTES: usize = 1_048_576;

/// Suggested client backoff (ms) advertised on transient backend failures
/// (HTTP 5xx / server errors) via [`retryable_status`]. SDKs read it from the
/// typed `ErrorDetail.retry_after_ms` to pace automatic retries.
pub(crate) const HTTP_RETRYABLE_BACKOFF_MS: i64 = 250;

pub(crate) fn executor_timeout_duration() -> Duration {
    let millis = env::var("UDB_EXECUTOR_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(30_000)
        .max(1);
    Duration::from_millis(millis)
}

// ── Log rate-limiting ─────────────────────────────────────────────────────────

/// Collapses a repeating log line so a persistent failure — e.g. an unreachable
/// Kafka broker hit on every CDC poll (200 events × ~4 polls/sec) — logs once,
/// then at most once per `cooldown` carrying the count of occurrences suppressed
/// in between, instead of flooding the log many times per second and burying
/// real errors. Cheap and `&self`: the lock/atomic are touched only on the
/// (cold) error path, so it can live behind a shared/`static` reference.
pub(crate) struct LogRateGate {
    cooldown: Duration,
    last_logged: Mutex<Option<Instant>>,
    suppressed: AtomicU64,
}

impl LogRateGate {
    /// `const` so a gate can be stored in a `static` without a lazy init.
    pub(crate) const fn new(cooldown: Duration) -> Self {
        Self {
            cooldown,
            last_logged: Mutex::new(None),
            suppressed: AtomicU64::new(0),
        }
    }

    /// Decide whether the caller should emit its log line now. Returns
    /// `Some(suppressed)` when it should — where `suppressed` is how many
    /// occurrences were collapsed since the last emit (0 on the first). Returns
    /// `None` while inside the cooldown; the caller stays silent and the
    /// occurrence is counted toward the next emit's suppressed total.
    pub(crate) fn check(&self) -> Option<u64> {
        let now = Instant::now();
        let mut last = self.last_logged.lock().unwrap_or_else(|e| e.into_inner());
        match *last {
            Some(prev) if now.duration_since(prev) < self.cooldown => {
                self.suppressed.fetch_add(1, Ordering::Relaxed);
                None
            }
            _ => {
                *last = Some(now);
                Some(self.suppressed.swap(0, Ordering::Relaxed))
            }
        }
    }
}

pub(crate) async fn with_executor_timeout<T, F>(
    backend: &str,
    operation: &str,
    future: F,
) -> Result<T, tonic::Status>
where
    F: Future<Output = Result<T, tonic::Status>>,
{
    tokio::time::timeout(executor_timeout_duration(), future)
        .await
        .map_err(|_| {
            deadline_exceeded_status(
                backend,
                format!("generic_{operation}"),
                HTTP_RETRYABLE_BACKOFF_MS,
                format!("{backend} generic {operation} exceeded UDB_EXECUTOR_TIMEOUT_MS"),
            )
        })?
}

pub(crate) fn reject_oversized_object(len: usize) -> Result<(), tonic::Status> {
    if len > INLINE_OBJECT_LIMIT_BYTES {
        Err(quota_refusal_status(
            "object",
            "inline_object_size",
            "generic object writes are limited to 1MB; use presigned upload for larger files",
        ))
    } else {
        Ok(())
    }
}

// ── Typed error details (A.3) ────────────────────────────────────────────────
//
// SDKs should branch on a machine-readable `ErrorDetail` instead of parsing the
// human-readable status message. We prost-encode an `ErrorDetail` and attach it
// to the `tonic::Status` as a binary trailer metadata value under
// `udb-error-detail-bin` (the `-bin` suffix tells gRPC the value is raw bytes,
// base64-transcoded on the wire). The status message stays the same human text,
// so existing string-based behavior is unaffected — the typed detail is purely
// additive.

/// Binary trailer metadata key carrying the prost-encoded `ErrorDetail`.
/// The `-bin` suffix is required by gRPC for binary metadata values.
pub(crate) const ERROR_DETAIL_METADATA_KEY: &str = "udb-error-detail-bin";
const MAX_ERROR_DETAIL_STRING_BYTES: usize = 8 * 1024;

/// Build a `tonic::Status` with the given code + human message and attach a
/// prost-encoded [`ErrorDetail`] under [`ERROR_DETAIL_METADATA_KEY`]. Clean
/// messages are preserved, while malformed public text is bounded and stripped
/// of control characters before SDKs or REST gateways can expose it.
fn status_with_error_detail(
    code: tonic::Code,
    message: impl Into<String>,
    detail: crate::proto::ErrorDetail,
) -> tonic::Status {
    use prost::Message as _;
    let message = bounded_error_detail_string(message.into(), "error");
    let detail = sanitized_error_detail(detail);
    let detail = crate::runtime::error_reasons::ensure_registered_reason(code, detail);
    let mut metadata = tonic::metadata::MetadataMap::new();
    let encoded = detail.encode_to_vec();
    let value = tonic::metadata::MetadataValue::from_bytes(&encoded);
    metadata.insert_bin(ERROR_DETAIL_METADATA_KEY, value);
    tonic::Status::with_metadata(code, message, metadata)
}

/// [`status_with_error_detail`] for callers outside this module that build a
/// complete [`crate::proto::ErrorDetail`] themselves (the reason registry).
pub(crate) fn status_with_typed_detail(
    code: tonic::Code,
    message: impl Into<String>,
    detail: crate::proto::ErrorDetail,
) -> tonic::Status {
    status_with_error_detail(code, message, detail)
}

#[cfg(test)]
pub(crate) trait ErrorDetailRawBytes {
    fn raw_error_detail_bytes(&self) -> bytes::Bytes;
}

#[cfg(test)]
impl ErrorDetailRawBytes for tonic::metadata::MetadataValue<tonic::metadata::Binary> {
    fn raw_error_detail_bytes(&self) -> bytes::Bytes {
        self.to_bytes()
            .expect("typed detail metadata decodes to bytes")
    }
}

#[cfg(test)]
impl ErrorDetailRawBytes for bytes::Bytes {
    fn raw_error_detail_bytes(&self) -> bytes::Bytes {
        self.clone()
    }
}

#[cfg(test)]
impl<T> ErrorDetailRawBytes for &T
where
    T: ErrorDetailRawBytes + ?Sized,
{
    fn raw_error_detail_bytes(&self) -> bytes::Bytes {
        (*self).raw_error_detail_bytes()
    }
}

#[cfg(test)]
pub(crate) fn decode_error_detail_from_raw<T>(raw: &T) -> crate::proto::ErrorDetail
where
    T: ErrorDetailRawBytes + ?Sized,
{
    use prost::Message as _;
    let bytes = raw.raw_error_detail_bytes();
    crate::proto::ErrorDetail::decode(bytes.as_ref()).expect("typed detail decodes")
}

fn non_negative_retry_after_ms(retry_after_ms: i64) -> i64 {
    retry_after_ms.max(0)
}

fn bounded_error_detail_string(value: String, fallback: &str) -> String {
    let trimmed = value.trim();
    let mut sanitized = String::with_capacity(trimmed.len().min(MAX_ERROR_DETAIL_STRING_BYTES));
    for ch in trimmed.chars().filter(|ch| !ch.is_control()) {
        if sanitized.len() + ch.len_utf8() > MAX_ERROR_DETAIL_STRING_BYTES {
            break;
        }
        sanitized.push(ch);
    }
    if sanitized.is_empty() && !fallback.is_empty() {
        fallback.to_string()
    } else {
        sanitized
    }
}

fn bounded_error_detail_field_path(value: String) -> String {
    let field = bounded_error_detail_string(value, "field");
    if field.chars().any(char::is_whitespace) {
        "field".to_string()
    } else {
        field
    }
}

/// An optional identifier (constraint, column, `missing` key): bounded, and
/// empty when absent or not a single token.
fn bounded_error_detail_ident(value: String) -> String {
    let ident = bounded_error_detail_string(value, "");
    if ident.chars().any(char::is_whitespace) {
        String::new()
    } else {
        ident
    }
}

fn bounded_error_detail_token(value: String, fallback: &str) -> String {
    let value = bounded_error_detail_string(value, fallback);
    let token = value.split_whitespace().collect::<Vec<_>>().join("_");
    if token.is_empty() {
        fallback.to_string()
    } else {
        token
    }
}

fn sanitized_error_detail(mut detail: crate::proto::ErrorDetail) -> crate::proto::ErrorDetail {
    detail.backend = bounded_error_detail_string(detail.backend, "");
    detail.operation = bounded_error_detail_string(detail.operation, "");
    detail.capability_required = bounded_error_detail_string(detail.capability_required, "");
    detail.policy_decision_id = bounded_error_detail_string(detail.policy_decision_id, "");
    detail.correlation_id = bounded_error_detail_string(detail.correlation_id, "");
    detail.retry_after_ms = non_negative_retry_after_ms(detail.retry_after_ms);
    if !detail.retryable {
        detail.retry_after_ms = 0;
    }
    if detail.kind == crate::proto::ErrorKind::Validation as i32 {
        detail.backend.clear();
        detail.operation.clear();
        detail.capability_required.clear();
        detail.retryable = false;
        detail.retry_after_ms = 0;
        if detail.field_violations.is_empty() {
            detail
                .field_violations
                .push(crate::proto::ErrorFieldViolation {
                    field: "field".to_string(),
                    description: "invalid field".to_string(),
                });
        }
    }
    if detail.kind != crate::proto::ErrorKind::Validation as i32
        && detail.kind != crate::proto::ErrorKind::Quota as i32
        && detail.kind != crate::proto::ErrorKind::Retryable as i32
        && detail.kind != crate::proto::ErrorKind::RateLimited as i32
    {
        detail.retryable = false;
        detail.retry_after_ms = 0;
    }
    // Field violations explain validation refusals and name the fields a
    // compare-and-swap or NOT NULL refusal is about.
    if detail.kind != crate::proto::ErrorKind::Validation as i32
        && detail.kind != crate::proto::ErrorKind::Conflict as i32
        && detail.kind != crate::proto::ErrorKind::NotNull as i32
    {
        detail.field_violations.clear();
    }
    // Reason codes are `UDB_` + upper snake case; anything else is dropped
    // rather than shipped as an unstable machine value.
    let reason_ok = detail.reason.len() <= 64
        && detail.reason.starts_with("UDB_")
        && detail
            .reason
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    if !reason_ok {
        detail.reason.clear();
    }
    detail.constraint = bounded_error_detail_ident(std::mem::take(&mut detail.constraint));
    detail.column = bounded_error_detail_ident(std::mem::take(&mut detail.column));
    detail.fix_hint = bounded_error_detail_string(std::mem::take(&mut detail.fix_hint), "");
    if detail.missing.len() > 8 {
        let keep: Vec<String> = detail.missing.keys().take(8).cloned().collect();
        detail.missing.retain(|key, _| keep.contains(key));
    }
    detail.missing = std::mem::take(&mut detail.missing)
        .into_iter()
        .map(|(key, value)| {
            (
                bounded_error_detail_ident(key),
                bounded_error_detail_string(value, ""),
            )
        })
        .filter(|(key, _)| !key.is_empty())
        .collect();
    if detail.kind != crate::proto::ErrorKind::Policy as i32
        && detail.kind != crate::proto::ErrorKind::Permission as i32
    {
        detail.policy_decision_id.clear();
    }
    if detail.kind != crate::proto::ErrorKind::Capability as i32
        && detail.kind != crate::proto::ErrorKind::Schema as i32
    {
        detail.capability_required.clear();
    }
    if detail.kind == crate::proto::ErrorKind::Quota as i32
        || detail.kind == crate::proto::ErrorKind::Retryable as i32
    {
        detail.backend = bounded_error_detail_token(std::mem::take(&mut detail.backend), "backend");
        detail.operation =
            bounded_error_detail_token(std::mem::take(&mut detail.operation), "operation");
    }
    for violation in &mut detail.field_violations {
        violation.field = bounded_error_detail_field_path(std::mem::take(&mut violation.field));
        violation.description = bounded_error_detail_string(
            std::mem::take(&mut violation.description),
            "invalid field",
        );
    }
    detail
}

/// Backend-capability refusal: the target backend does not support the
/// requested operation. `FailedPrecondition`, `kind = CAPABILITY`, not
/// retryable. The caller supplies the same human text it would otherwise pass
/// to `Status::failed_precondition` so messages are unchanged.
pub(crate) fn capability_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    capability_required: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: capability_required.into(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Capability as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::FailedPrecondition, message, detail)
}

/// Authentication failure carrying a typed `ErrorDetail` (kind = POLICY) with a
/// stable machine reason in `policy_decision_id`, so a consumer can branch on
/// WHY auth failed — rotate a key vs re-login vs supply a missing claim — instead
/// of pattern-matching a prose message. `Unauthenticated`, never retryable.
///
/// This is the first error most integrations hit, and it previously shipped bare
/// (no `ErrorDetail` at all), contradicting the SDK guidance to read typed fields
/// rather than message strings (T-4).
pub(crate) fn unauthenticated_status(
    reason: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: String::new(),
        operation: String::new(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: reason.into(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Policy as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::Unauthenticated, message, detail)
}

/// Like [`capability_status`] but preserves a caller-chosen gRPC code. Some
/// dispatch paths select a context-specific code (Unimplemented vs Internal vs
/// NotFound) yet still need a typed capability `ErrorDetail` on the wire so SDKs
/// see `kind`/`capability_required` instead of a bare status (R-7).
pub(crate) fn capability_status_with_code(
    code: tonic::Code,
    backend: impl Into<String>,
    operation: impl Into<String>,
    capability_required: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: capability_required.into(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Capability as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(code, message, detail)
}

/// Policy-decision refusal: the request was syntactically valid, but a local or
/// external policy rejected it. `FailedPrecondition`, `kind = POLICY`, not
/// retryable. `policy_decision_id` is the stable machine-readable reason SDKs
/// can branch on; callers supply the same human message they would otherwise
/// pass to `Status::failed_precondition`.
pub(crate) fn policy_status(
    operation: impl Into<String>,
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    policy_status_with_code(
        tonic::Code::FailedPrecondition,
        operation,
        policy_decision_id,
        message,
    )
}

pub(crate) fn policy_status_with_code(
    code: tonic::Code,
    operation: impl Into<String>,
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: String::new(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: policy_decision_id.into(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Policy as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(code, message, detail)
}

/// Transient-failure refusal the caller may retry. `Unavailable`,
/// `kind = RETRYABLE`, `retryable = true`, with an optional suggested backoff.
pub(crate) fn retryable_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    retry_after_ms: i64,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: true,
        retry_after_ms: non_negative_retry_after_ms(retry_after_ms),
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Retryable as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::Unavailable, message, detail)
}

/// Deadline/timeout refusal the caller may retry. Preserves
/// `DeadlineExceeded` while carrying the same typed retryable detail shape as
/// transient unavailable transport failures.
pub(crate) fn deadline_exceeded_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    retry_after_ms: i64,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: true,
        retry_after_ms: non_negative_retry_after_ms(retry_after_ms),
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Retryable as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::DeadlineExceeded, message, detail)
}

/// Transient backend transport failure. Keeps the old public
/// "{backend} {operation} failed: ..." message shape while adding the typed
/// retryable detail SDKs use for bounded automatic retry decisions.
pub(crate) fn backend_transport_status(
    backend: impl std::fmt::Display,
    operation: impl std::fmt::Display,
    error: impl std::fmt::Display,
) -> tonic::Status {
    // Accept owned/borrowed runtime backend names (e.g. the dispatch target's
    // backend string), not just static literals: callers in the dispatch and
    // cache paths pass values that live only for the request.
    let backend = backend.to_string();
    let operation = operation.to_string();
    let message = format!("{backend} {operation} failed: {error}");
    retryable_status(backend, operation, HTTP_RETRYABLE_BACKOFF_MS, message)
}

/// Optimistic-concurrency or conflict retry. `Aborted`, `kind = RETRYABLE`,
/// `retryable = true`, with an optional suggested backoff.
pub(crate) fn retryable_aborted_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    retry_after_ms: i64,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: true,
        retry_after_ms: non_negative_retry_after_ms(retry_after_ms),
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Retryable as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::Aborted, message, detail)
}

/// Quota/backpressure refusal the caller may retry after the server-advised
/// delay. `ResourceExhausted`, `kind = QUOTA`, `retryable = true`.
pub(crate) fn quota_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    retry_after_ms: i64,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: true,
        retry_after_ms: non_negative_retry_after_ms(retry_after_ms),
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Quota as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::ResourceExhausted, message, detail)
}

/// Hard quota/capacity refusal. `ResourceExhausted`, `kind = QUOTA`, not
/// retryable by itself because the caller must free capacity or change quota
/// before retrying.
pub(crate) fn quota_refusal_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Quota as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::ResourceExhausted, message, detail)
}

/// Validation refusal: one or more request fields are malformed or semantically
/// invalid. `InvalidArgument`, `kind = VALIDATION`, not retryable. The message
/// stays human-readable; SDKs read the structured field list from the typed
/// detail.
pub(crate) fn invalid_argument_fields<I, F, D>(
    message: impl Into<String>,
    fields: I,
) -> tonic::Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    let detail = crate::proto::ErrorDetail {
        backend: String::new(),
        operation: String::new(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Validation as i32,
        field_violations: fields
            .into_iter()
            .map(|(field, description)| crate::proto::ErrorFieldViolation {
                field: field.into(),
                description: description.into(),
            })
            .collect(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::InvalidArgument, message, detail)
}

/// Field-validation refusal for state-dependent checks that already use
/// `FailedPrecondition` on the public wire contract. This keeps the status code
/// stable while still giving SDKs structured `field_violations`.
pub(crate) fn failed_precondition_fields<I, F, D>(
    message: impl Into<String>,
    fields: I,
) -> tonic::Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    let detail = crate::proto::ErrorDetail {
        backend: String::new(),
        operation: String::new(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Validation as i32,
        field_violations: fields
            .into_iter()
            .map(|(field, description)| crate::proto::ErrorFieldViolation {
                field: field.into(),
                description: description.into(),
            })
            .collect(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::FailedPrecondition, message, detail)
}

fn executor_utils_invalid_field(
    field: impl Into<String>,
    description: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    invalid_argument_fields(message, [(field.into(), description.into())])
}

fn referential_constraint_status() -> tonic::Status {
    schema_status(
        tonic::Code::FailedPrecondition,
        "database",
        "referential_constraint",
        "foreign_key_violation",
        "operation violates a referential constraint",
    )
}

/// The client message for a value its column type refused. It names the type from
/// PostgreSQL's text and drops the rest, because that text quotes the value, which
/// may be PII.
fn invalid_input_message(database_message: &str) -> String {
    let type_name = database_message
        .strip_prefix("invalid input syntax for type ")
        .map(|rest| rest.split(':').next().unwrap_or(rest).trim())
        .filter(|name| {
            !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == ' ' || c == '_')
        });
    match type_name {
        Some("json" | "jsonb") => "value is not valid JSON for a JSON column (send a JSON \
             document, or null to clear the column; an empty string is not JSON)"
            .to_string(),
        Some(name) => format!("value is not valid for a column of type {name}"),
        None => "a value is not valid for the target column type".to_string(),
    }
}

#[cfg(test)]
mod invalid_input_message_tests {
    use super::invalid_input_message;

    #[test]
    fn names_the_type_and_never_the_value() {
        let json = invalid_input_message("invalid input syntax for type json");
        assert!(json.contains("not valid JSON"), "{json}");
        assert!(!json.contains("identifier"), "{json}");

        let uuid = invalid_input_message("invalid input syntax for type uuid: \"secret-value\"");
        assert_eq!(uuid, "value is not valid for a column of type uuid");

        let time = invalid_input_message(
            "invalid input syntax for type timestamp with time zone: \"secret-value\"",
        );
        assert_eq!(
            time,
            "value is not valid for a column of type timestamp with time zone"
        );
    }

    #[test]
    fn an_unrecognised_message_is_not_echoed() {
        let other = invalid_input_message("invalid input value for enum kind: \"secret-value\"");
        assert_eq!(other, "a value is not valid for the target column type");
    }
}

/// Central classifier for `sqlx::Error` -> typed `tonic::Status` (bug_report.md
/// B1/B2/B3). When the failure is a database error carrying a SQLSTATE we
/// recognise, map it to the correct gRPC code with a clean, leak-free message;
/// otherwise fall back to `Internal` with the supplied `context` (the raw DB
/// string is intentionally NOT echoed for the recognised classes).
///
/// SQLSTATE mappings (PostgreSQL codes; the same standard codes are emitted by
/// the other SQL backends UDB drives):
///   - `23505` unique_violation        -> `AlreadyExists` ("resource already exists")
///   - `23502` not_null_violation       -> `InvalidArgument` ("required field <col> is missing")
///   - `22P02` invalid_text_representation / `22007` invalid_datetime_format
///                                      -> `InvalidArgument` (names the refused type, never the value)
///   - `23503` foreign_key_violation    -> `FailedPrecondition`
///   - everything else                  -> `Internal` ("{context}") — raw DB text suppressed
/// Why a statement failed, for the broker's own log. A database message or a conversion error can
/// quote row values, so this names the SQLSTATE and constraint rather than repeating them.
pub(crate) fn sqlx_error_log_summary(err: &sqlx::Error) -> String {
    match err {
        sqlx::Error::Database(db) => format!(
            "sqlstate={} constraint={}",
            db.code().as_deref().unwrap_or("-"),
            db.constraint().unwrap_or("-")
        ),
        sqlx::Error::Encode(_) | sqlx::Error::Decode(_) | sqlx::Error::ColumnDecode { .. } => {
            "a value could not be converted".to_string()
        }
        other => other.to_string(),
    }
}

pub(crate) fn sqlx_error_to_status(context: &str, err: &sqlx::Error) -> tonic::Status {
    if let Some(db) = err.as_database_error() {
        if let Some(code) = db.code() {
            match code.as_ref() {
                "23505" => {
                    // Unique violation. Map to AlreadyExists. We optionally name
                    // the constraint (schema metadata, not row data) but never the
                    // raw DB text/values.
                    let msg = match db.constraint() {
                        Some(name) => {
                            format!("resource already exists (conflicting constraint: {name})")
                        }
                        None => "resource already exists".to_string(),
                    };
                    let column = database_error_column(db);
                    return crate::runtime::error_reasons::annotate(
                        schema_status(
                            tonic::Code::AlreadyExists,
                            "database",
                            "unique_constraint",
                            "unique_violation",
                            msg,
                        ),
                        crate::runtime::error_reasons::UNIQUE_VIOLATION,
                        column.as_deref(),
                        db.constraint(),
                    );
                }
                "23502" => {
                    // NOT NULL violation. Name the column when the driver exposes
                    // it so the client knows which required field is missing.
                    let column =
                        database_error_column(db).or_else(|| not_null_column(db.message()));
                    let msg = match &column {
                        Some(c) => format!("required field '{c}' is missing"),
                        None => "a required field is missing".to_string(),
                    };
                    let field = column.clone().unwrap_or_else(|| "database".to_string());
                    // An Upsert inserts a whole row: a NOT NULL column it left out
                    // is the "send the full row or use Update" mistake, not a
                    // missing value in a complete write.
                    let (reason, msg) = if context.to_ascii_lowercase().contains("upsert") {
                        (
                            crate::runtime::error_reasons::UPSERT_INCOMPLETE_ROW,
                            format!(
                                "{msg}: an Upsert inserts a full row; send every NOT NULL column, or use Update to change only some columns of an existing row"
                            ),
                        )
                    } else {
                        (crate::runtime::error_reasons::NOT_NULL_VIOLATION, msg)
                    };
                    return crate::runtime::error_reasons::annotate(
                        executor_utils_invalid_field(
                            field,
                            "required database field is missing",
                            msg,
                        ),
                        reason,
                        column.as_deref(),
                        None,
                    );
                }
                "23514" | "23P01" => {
                    let message = match db.constraint() {
                        Some(name) => format!("the value breaks constraint {name}"),
                        None => "the value breaks a table constraint".to_string(),
                    };
                    return schema_status(
                        tonic::Code::FailedPrecondition,
                        "database",
                        "check_constraint",
                        "check_violation",
                        message,
                    );
                }
                "22001" | "22003" | "22008" | "428C9" | "42883" => {
                    let message = match code.as_ref() {
                        "22001" => "the value is too long for the column",
                        "22003" => "the number is out of range for the column",
                        "22008" => "the date or time is out of range",
                        "428C9" => "a generated column cannot be written",
                        _ => "the value's type cannot be compared with the column's",
                    };
                    return crate::runtime::error_reasons::annotate(
                        executor_utils_invalid_field(
                            "parameter",
                            "must be a valid value for the target column",
                            message,
                        ),
                        crate::runtime::error_reasons::TYPE_MISMATCH,
                        None,
                        None,
                    );
                }
                "40001" | "40P01" => {
                    return retryable_aborted_status(
                        "database",
                        context,
                        HTTP_RETRYABLE_BACKOFF_MS,
                        format!("{context}: the transaction conflicted with another; retry it"),
                    );
                }
                "55P03" => {
                    // lock_not_available: the statement gave up waiting for a lock
                    // and its transaction rolled back, so nothing was stored.
                    return retryable_aborted_status(
                        "database",
                        context,
                        HTTP_RETRYABLE_BACKOFF_MS,
                        format!("{context}: another transaction holds the lock; retry it"),
                    );
                }
                "57014" => {
                    return deadline_exceeded_status(
                        "database",
                        context,
                        HTTP_RETRYABLE_BACKOFF_MS,
                        format!("{context}: the statement ran past its time limit"),
                    );
                }
                "42501" => {
                    return policy_status_with_code(
                        tonic::Code::PermissionDenied,
                        context,
                        "database_privilege",
                        "the database role lacks a privilege this statement needs",
                    );
                }
                "22P02" | "22007" => {
                    let message = invalid_input_message(db.message());
                    return crate::runtime::error_reasons::annotate(
                        executor_utils_invalid_field(
                            "parameter",
                            "must be a valid value for the target column type",
                            message,
                        ),
                        crate::runtime::error_reasons::TYPE_MISMATCH,
                        None,
                        None,
                    );
                }
                "42804" => {
                    // datatype_mismatch — a bound value's type does not match the
                    // target column (e.g. a text param meeting a typed column with
                    // no cast). Surface a clear client-facing InvalidArgument naming
                    // the column when the driver message exposes it, instead of an
                    // opaque Internal. (bug_report 2026-07-16 minor-obs #5)
                    let column = not_null_column(db.message());
                    let msg = match &column {
                        Some(c) => format!("value type does not match column '{c}'"),
                        None => "a value's type does not match the target column type".to_string(),
                    };
                    return crate::runtime::error_reasons::annotate(
                        executor_utils_invalid_field(
                            column.clone().unwrap_or_else(|| "parameter".to_string()),
                            "value type must match the target column type",
                            msg,
                        ),
                        crate::runtime::error_reasons::TYPE_MISMATCH,
                        column.as_deref(),
                        None,
                    );
                }
                "42846" => {
                    // cannot_coerce — a value cannot be cast/coerced to the target
                    // column's type (e.g. a CAST the backend rejects, reached on a
                    // non-bind path where 42804's datatype_mismatch doesn't fire).
                    // Like 42804 this is a client-side type error, not an internal
                    // fault, so surface a typed InvalidArgument naming the column
                    // when the driver message exposes it, instead of an opaque
                    // Internal.
                    let column = not_null_column(db.message());
                    let msg = match &column {
                        Some(c) => format!("value cannot be coerced to column '{c}' type"),
                        None => "a value cannot be coerced to the target column type".to_string(),
                    };
                    return crate::runtime::error_reasons::annotate(
                        executor_utils_invalid_field(
                            column.clone().unwrap_or_else(|| "parameter".to_string()),
                            "value must be coercible to the target column type",
                            msg,
                        ),
                        crate::runtime::error_reasons::TYPE_MISMATCH,
                        column.as_deref(),
                        None,
                    );
                }
                "42703" | "42P01" if !names_udb_owned_relation(db.message(), db.table()) => {
                    // undefined_column / undefined_table: the SQL the broker built
                    // from the ACTIVE catalog names a column or table the live
                    // database does not have. That is a catalog/schema mismatch
                    // the caller can fix, not a broker fault. A missing table in a
                    // UDB-owned `udb_*` schema is the broker's own store failing,
                    // which no catalog change fixes, so it stays a server error.
                    return catalog_schema_mismatch_status(
                        code.as_ref(),
                        context,
                        db.message(),
                        db.table(),
                    );
                }
                "23503" => {
                    let column = database_error_column(db);
                    return crate::runtime::error_reasons::annotate(
                        referential_constraint_status(),
                        crate::runtime::error_reasons::FOREIGN_KEY_VIOLATION,
                        column.as_deref(),
                        db.constraint(),
                    );
                }
                // Connection loss surfaced AS a database error (Postgres class 08
                // "connection exception" and the 57P0x shutdown/cannot-connect
                // states). These are infrastructure outages, not logic errors, so
                // they must be a retryable UNAVAILABLE — otherwise a mid-request PG
                // restart reaches the client as an opaque Internal (or, on the auth
                // path, as a bogus Unauthenticated). See UDB-DB-READINESS-001.
                "08000" | "08003" | "08006" | "08001" | "08004" | "08007" | "08P01" | "57P01"
                | "57P02" | "57P03" => {
                    tracing::warn!(
                        context = %context,
                        sqlstate = %code.as_ref(),
                        "database connection lost; returning retryable Unavailable"
                    );
                    return retryable_status(
                        "database",
                        context,
                        HTTP_RETRYABLE_BACKOFF_MS,
                        format!("{context}: database temporarily unavailable"),
                    );
                }
                _ => {}
            }
        }
        // Unrecognised (or code-less) DATABASE error. Unlike the classes above —
        // which are normal application outcomes (already-exists / bad-arg) and
        // are deliberately quiet — this is a genuinely UNEXPECTED DB failure the
        // operator must be able to diagnose. The broker's own log is an
        // operator-only channel, so emit the FULL detail (SQLSTATE + driver
        // message + constraint + relation) at ERROR; without this an opaque
        // `INTERNAL` reaches the client with nothing in the logs to explain it.
        let sqlstate = db.code().map(|c| c.into_owned()).unwrap_or_default();
        let constraint = db.constraint().unwrap_or_default().to_string();
        let relation = db.table().unwrap_or_default().to_string();
        tracing::error!(
            context = %context,
            sqlstate = %sqlstate,
            constraint = %constraint,
            relation = %relation,
            db_message = %db.message(),
            "database operation failed with an unhandled error"
        );
        // Surface the schema-level metadata (SQLSTATE / constraint / relation —
        // never raw row VALUES) to the client so the error is no longer a dead
        // end. Opt in to ALSO echo the driver message with
        // UDB_VERBOSE_DB_ERRORS=true (off by default to preserve the no-leak
        // posture, since a few PG messages can quote row values).
        let mut detail = String::new();
        if !sqlstate.is_empty() {
            detail.push_str(&format!(" [SQLSTATE {sqlstate}]"));
        }
        if !constraint.is_empty() {
            detail.push_str(&format!(" (constraint: {constraint})"));
        } else if !relation.is_empty() {
            detail.push_str(&format!(" (relation: {relation})"));
        }
        if verbose_db_errors() {
            detail.push_str(&format!(": {}", db.message()));
        }
        return internal_status("database", context, format!("{context}{detail}"));
    }
    // Not a database error at all (pool acquire / IO / protocol). A transient
    // TRANSPORT failure (pool exhausted/closed, socket IO) is an outage the caller
    // may retry — surface it as a retryable UNAVAILABLE so a dropped pool never
    // masquerades as a server bug or a bad credential (UDB-DB-READINESS-001).
    if is_transient_transport_error(err) {
        tracing::warn!(
            context = %context,
            error = %err,
            "database transport unavailable (pool/IO); returning retryable Unavailable"
        );
        return retryable_status(
            "database",
            context,
            HTTP_RETRYABLE_BACKOFF_MS,
            format!("{context}: database temporarily unavailable"),
        );
    }
    // Decode sources can contain stored values. Report the operation and column
    // without forwarding that source to either callers or server logs.
    let decoded_column = match err {
        // SQLx formats a named ColumnDecode index with Debug, including quotes.
        // Decode that string representation; positional indices remain unchanged.
        sqlx::Error::ColumnDecode { index, .. } => {
            Some(serde_json::from_str::<String>(index).map_or_else(
                |_| std::borrow::Cow::Borrowed(index.as_str()),
                std::borrow::Cow::Owned,
            ))
        }
        sqlx::Error::ColumnNotFound(index) => Some(std::borrow::Cow::Borrowed(index.as_str())),
        _ => None,
    };
    let decode_column = decoded_column.as_deref();
    if decode_column.is_some()
        || matches!(
            err,
            sqlx::Error::Decode(_) | sqlx::Error::ColumnIndexOutOfBounds { .. }
        )
    {
        tracing::error!(context = %context, column = ?decode_column, "database row decode failed");
        return crate::runtime::error_reasons::annotate(
            internal_status("database", context, context.to_string()),
            crate::runtime::error_reasons::DECODE_FAILED,
            decode_column,
            None,
        );
    }
    tracing::error!(context = %context, error = %err, "database call failed (non-database error)");
    internal_status("database", context, context.to_string())
}

/// Whether a `sqlx::Error` is a transient TRANSPORT failure — a connection-pool
/// or socket-level outage the caller may retry — as opposed to a logic/schema
/// error. Used by [`sqlx_error_to_status`] to route outages to a retryable
/// `UNAVAILABLE` instead of an opaque `Internal` (UDB-DB-READINESS-001). Kept
/// conservative: only pool exhaustion/closure and IO are classified transient;
/// ambiguous protocol/decode errors stay `Internal`.
fn is_transient_transport_error(err: &sqlx::Error) -> bool {
    matches!(
        err,
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_)
    )
}

/// Whether to ALSO echo the raw driver message in client-facing `Internal` DB
/// errors (the server-side ERROR log in [`sqlx_error_to_status`] always carries
/// it). Off by default so row values a driver message might quote never leave
/// the server; set `UDB_VERBOSE_DB_ERRORS=true` to opt in. Resolved once.
fn verbose_db_errors() -> bool {
    static VERBOSE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *VERBOSE.get_or_init(|| {
        env::var("UDB_VERBOSE_DB_ERRORS")
            .ok()
            .map(|value| {
                let value = value.trim();
                value == "1"
                    || value.eq_ignore_ascii_case("true")
                    || value.eq_ignore_ascii_case("yes")
            })
            .unwrap_or(false)
    })
}

/// Re-contextualise a downstream `tonic::Status` by prefixing its message with
/// `context`, WITHOUT changing its code (bug_report.md B4). Use this at handler
/// wrap sites where the downstream value is already a typed `Status` — wrapping
/// it in `Status::internal(format!(...))` would clobber the correct code (e.g.
/// turn an `InvalidArgument`/`AlreadyExists` into `Internal`).
pub(crate) fn prefix_status(context: &str, status: tonic::Status) -> tonic::Status {
    tonic::Status::with_details_and_metadata(
        status.code(),
        format!("{context}: {}", status.message()),
        bytes::Bytes::copy_from_slice(status.details()),
        status.metadata().clone(),
    )
}

/// Prefix used to smuggle a typed gRPC code through the `Result<_, String>`
/// boundaries in the runtime `authn` store layer (whose trait methods return
/// `String`, not `Status`). The leaf sqlx write classifies its error via
/// [`sqlx_error_to_status`] then tags the resulting message so the RPC boundary
/// can reconstruct the correct code instead of forcing every store String into
/// `Status::internal`. Format: `"<TAG><code-number>:<message>"`. bug_report.md B2/B3.
const STATUS_TAG_PREFIX: &str = "\u{1}udb-status:";
const STATUS_DETAIL_TAG_PREFIX: &str = "\u{1}udb-error-detail-v1:";
const MAX_STORED_ERROR_DETAIL_BYTES: usize = 512 * 1024;

/// Preserve the original typed wire detail across a `Result<_, String>` leaf.
/// The control-character prefix is internal; the public message stays readable
/// and legacy code-only tags remain accepted by the decoder.
fn typed_status_store_string(status: &tonic::Status, message: &str) -> String {
    use base64::Engine as _;
    let detail = status
        .metadata()
        .get_bin(ERROR_DETAIL_METADATA_KEY)
        .and_then(|value| value.to_bytes().ok());
    match detail {
        Some(raw) if raw.len() <= MAX_STORED_ERROR_DETAIL_BYTES => format!(
            "{STATUS_TAG_PREFIX}{}:{STATUS_DETAIL_TAG_PREFIX}{}:{message}",
            status.code() as i32,
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
        ),
        Some(_) => typed_status_store_string(
            &internal_status(
                "store",
                "status_envelope",
                "stored error detail exceeds its limit",
            ),
            "stored error detail exceeds its limit",
        ),
        None => format!("{STATUS_TAG_PREFIX}{}:{message}", status.code() as i32),
    }
}

/// Render a typed gRPC code + message as a tagged String (see
/// [`STATUS_TAG_PREFIX`]) so a `Result<_, String>` leaf can carry the code
/// across a String boundary, to be reconstructed by [`status_from_store_string`].
#[cfg(feature = "mongodb-native")]
pub(crate) fn tagged_status_string(code: tonic::Code, message: &str) -> String {
    format!("{STATUS_TAG_PREFIX}{}:{}", code as i32, message)
}

/// Classify a leaf `sqlx::Error` and render it as a tagged String carrying the
/// typed gRPC code and complete detail, for the `String`-returning authn store
/// layer. Constraint/column diagnostics and specific reasons survive this leaf.
pub(crate) fn sqlx_error_to_tagged_string(context: &str, err: &sqlx::Error) -> String {
    let status = sqlx_error_to_status(context, err);
    typed_status_store_string(&status, status.message())
}

/// Render a downstream `tonic::Status` as a String for the `Result<_, String>`
/// authn resolver boundary, PRESERVING a retryable `Unavailable` code via the
/// [`STATUS_TAG_PREFIX`] tag so [`status_from_store_string`] can reconstruct it.
/// A durable-store OUTAGE (classified `Unavailable` by [`sqlx_error_to_status`])
/// must not be flattened into an opaque string the enforcement layer then treats
/// as a bad credential — the tag keeps the outage a retryable `Unavailable`
/// (UDB-DB-READINESS-001). Non-retryable statuses render as the plain
/// `{context}: {message}` (untagged → the enforcement layer fails closed as an
/// authentication denial exactly as before).
pub(crate) fn store_string_from_status(context: &str, status: &tonic::Status) -> String {
    if status.code() == tonic::Code::Unavailable {
        typed_status_store_string(status, &format!("{context}: {}", status.message()))
    } else {
        format!("{context}: {}", status.message())
    }
}

/// Decode a String produced by [`sqlx_error_to_tagged_string`] (or any other
/// store String) into a typed `Status`. Tagged strings restore their original
/// gRPC code + clean message and, for new envelopes, the original typed detail.
/// Untagged strings become typed internal store failures. Malformed envelopes
/// fail closed without exposing their encoded contents.
pub(crate) fn status_from_store_string(s: String) -> tonic::Status {
    use base64::Engine as _;
    use prost::Message as _;
    if let Some(rest) = s.strip_prefix(STATUS_TAG_PREFIX) {
        if let Some((code_str, msg)) = rest.split_once(':') {
            if let Ok(code_num) = code_str.parse::<i32>() {
                let code = tonic::Code::from(code_num);
                if code == tonic::Code::Ok || code as i32 != code_num {
                    return internal_status(
                        "store",
                        "status_envelope",
                        "invalid stored status code",
                    );
                }
                if let Some(envelope) = msg.strip_prefix(STATUS_DETAIL_TAG_PREFIX) {
                    let detail = envelope.split_once(':').and_then(|(encoded, message)| {
                        if encoded.len() > MAX_STORED_ERROR_DETAIL_BYTES.div_ceil(3) * 4 {
                            return None;
                        }
                        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
                            .decode(encoded)
                            .ok()?;
                        if raw.is_empty() || raw.len() > MAX_STORED_ERROR_DETAIL_BYTES {
                            return None;
                        }
                        let detail = crate::proto::ErrorDetail::decode(raw.as_slice()).ok()?;
                        Some(status_with_typed_detail(code, message, detail))
                    });
                    return detail.unwrap_or_else(|| {
                        internal_status("store", "status_envelope", "invalid stored error detail")
                    });
                }
                return tagged_status_to_typed_status(code, msg);
            }
        }
        return internal_status("store", "status_envelope", "invalid stored status envelope");
    }
    internal_status("store", "string_status", s)
}

fn tagged_status_to_typed_status(code: tonic::Code, message: &str) -> tonic::Status {
    match code {
        tonic::Code::InvalidArgument => invalid_argument_fields(
            message,
            [("database", "database store rejected the request")],
        ),
        tonic::Code::FailedPrecondition
            if message == "operation violates a referential constraint" =>
        {
            referential_constraint_status()
        }
        tonic::Code::AlreadyExists => schema_status(
            tonic::Code::AlreadyExists,
            "database",
            "unique_constraint",
            "unique_violation",
            message,
        ),
        tonic::Code::Unavailable => {
            retryable_status("store", "tagged_status", HTTP_RETRYABLE_BACKOFF_MS, message)
        }
        _ => status_with_typed_detail(code, message, crate::proto::ErrorDetail::default()),
    }
}

/// Prefer the driver's structured column, with a value-free constraint-detail
/// fallback for PostgreSQL's unique and foreign-key diagnostics.
fn database_error_column(db: &(dyn sqlx::error::DatabaseError + 'static)) -> Option<String> {
    let postgres = db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>()?;
    postgres
        .column()
        .map(str::to_string)
        .or_else(|| postgres.detail().and_then(constraint_detail_column))
}

/// PostgreSQL omits its structured column field for unique/FK violations, but
/// reports `Key (column)=(value)` in DETAIL. Copy only a single identifier from
/// before the value boundary; never copy values or guess a composite column.
fn constraint_detail_column(detail: &str) -> Option<String> {
    let (column, _) = detail.strip_prefix("Key (")?.split_once(")=(")?;
    let column = column
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(column);
    if column.is_empty()
        || column.len() > MAX_ERROR_DETAIL_STRING_BYTES
        || !column
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some(column.to_string())
}

/// Extract the column from a PostgreSQL-style NOT NULL diagnostic when the
/// driver does not expose a structured column field.
fn not_null_column(message: &str) -> Option<String> {
    let after = message.split("column \"").nth(1)?;
    let name = after.split('"').next()?;
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// True when an undefined-object error names a relation in a UDB-owned schema
/// (`udb_system`, `udb_authn`, ...): PostgreSQL reports a schema-qualified
/// statement's relation as `relation "schema.table" does not exist`.
fn names_udb_owned_relation(db_message: &str, db_table: Option<&str>) -> bool {
    db_table
        .filter(|table| !table.is_empty())
        .map(str::to_string)
        .or_else(|| quoted_after(db_message, "relation "))
        .is_some_and(|relation| {
            relation
                .split_once('.')
                .is_some_and(|(schema, _)| schema.trim_matches('"').starts_with("udb_"))
        })
}

/// The first double-quoted identifier after `prefix` in a driver message.
fn quoted_after(message: &str, prefix: &str) -> Option<String> {
    let after = message.split(prefix).nth(1)?;
    let name = after.strip_prefix('"')?.split('"').next()?;
    (!name.is_empty()).then(|| name.to_string())
}

/// A statement built from the ACTIVE catalog named a column (`42703`) or table
/// (`42P01`) the live database does not have. The message names the object and
/// the commands that line the catalog and the database up; the driver text is
/// not echoed (only identifiers are parsed out of it).
pub(crate) fn catalog_schema_mismatch_status(
    sqlstate: &str,
    context: &str,
    db_message: &str,
    db_table: Option<&str>,
) -> tonic::Status {
    let relation = db_table
        .filter(|table| !table.is_empty())
        .map(str::to_string)
        .or_else(|| quoted_after(db_message, "relation "));
    let fix = "the active catalog and the live database schema are out of step. Run \
               `udb catalog status --project <id>` to see the ACTIVE catalog, then either apply \
               its migration (`udb catalog transition status --project <id>` prints the next step; \
               `udb plan` prints the DDL) or activate a catalog that matches the live schema";
    let (missing_key, object, message) = if sqlstate == "42703" {
        let column = quoted_after(db_message, "column ").or_else(|| {
            // `column t.x does not exist`
            db_message
                .strip_prefix("column ")
                .and_then(|rest| rest.split_whitespace().next())
                .map(|name| name.rsplit('.').next().unwrap_or(name).to_string())
        });
        let column_text = column.clone().unwrap_or_else(|| "<unknown>".to_string());
        let table_text = relation
            .as_deref()
            .map(|table| format!(" of table '{table}'"))
            .unwrap_or_default();
        (
            "column",
            column,
            format!(
                "{context}: column '{column_text}'{table_text} is in the active catalog but not in \
                 the live database: {fix}"
            ),
        )
    } else {
        let table_text = relation.clone().unwrap_or_else(|| "<unknown>".to_string());
        (
            "table",
            relation.clone(),
            format!(
                "{context}: table '{table_text}' is in the active catalog but not in the live \
                 database: {fix}"
            ),
        )
    };
    let column = if missing_key == "column" {
        object.clone()
    } else {
        None
    };
    let object = object.unwrap_or_default();
    let table = relation.unwrap_or_default();
    crate::runtime::error_reasons::annotate_with(
        schema_status(
            tonic::Code::FailedPrecondition,
            "database",
            context,
            "catalog_schema_mismatch",
            message,
        ),
        crate::runtime::error_reasons::CATALOG_SCHEMA_MISMATCH,
        column.as_deref(),
        None,
        &[(missing_key, object.as_str()), ("table", table.as_str())],
    )
}

/// Schema/catalog compatibility refusal. The caller selects the public gRPC code
/// already used by that boundary; the detail carries `kind = SCHEMA` and stores a
/// stable schema code in `capability_required` for SDK branching.
pub(crate) fn schema_status(
    code: tonic::Code,
    backend: impl Into<String>,
    operation: impl Into<String>,
    schema_code: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: schema_code.into(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Schema as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(code, message, detail)
}

/// Unexpected internal failure with typed detail. Keeps the public gRPC code as
/// `Internal` while adding stable backend/operation identity for SDK and REST
/// diagnostics.
pub(crate) fn internal_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: String::new(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Internal as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::Internal, message, detail)
}

/// Compiler refusal: map a `CompileError::code()` token onto a typed
/// `ErrorDetail` (`kind = SCHEMA`, code carried in `capability_required`).
/// `InvalidArgument` matches the existing compile-error mapping. Additive — the
/// human message is preserved.
///
/// Currently exercised only by unit tests: the IR compiler's `CompileError` is
/// not yet surfaced through a request handler (the data plane compiles IR deeper
/// in the stack, where its error is propagated directly), so there is no
/// production call site to wire into. Scoped to `#[cfg(test)]` so it is honestly
/// not-dead in the shipped binary; un-gate it when an IR-compile step lands in a
/// handler that must map `CompileError` -> `tonic::Status` (mirror of the
/// already-wired `retryable_status`).
#[cfg(test)]
pub(crate) fn compile_error_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    compile_code: &str,
    message: impl Into<String>,
) -> tonic::Status {
    let detail = crate::proto::ErrorDetail {
        backend: backend.into(),
        operation: operation.into(),
        capability_required: compile_code.to_string(),
        retryable: false,
        retry_after_ms: 0,
        policy_decision_id: String::new(),
        correlation_id: String::new(),
        kind: crate::proto::ErrorKind::Schema as i32,
        field_violations: Vec::new(),
        ..Default::default()
    };
    status_with_error_detail(tonic::Code::InvalidArgument, message, detail)
}

// ── Struct / prost ────────────────────────────────────────────────────────────

pub(crate) fn struct_to_json(value: &Struct) -> JsonValue {
    JsonValue::Object(
        value
            .fields
            .iter()
            .map(|(key, value)| (key.clone(), prost_value_to_json(value)))
            .collect(),
    )
}

pub(crate) fn prost_value_to_json(value: &ProstValue) -> JsonValue {
    match &value.kind {
        Some(Kind::NullValue(_)) | None => JsonValue::Null,
        // google.protobuf.Value has only one numeric wire kind (f64). Recover
        // integer semantics when the value is exactly representable in JSON's
        // interoperable safe-integer range. Without this boundary repair an
        // SDK Update of an INTEGER column sends `0`, prost carries `0.0`, and
        // the relational binder correctly rejects it as a floating-point
        // value. Values outside the safe range remain floats and therefore
        // fail closed for integer columns; callers can use the documented
        // decimal-string form when they need the full i64 range.
        Some(Kind::NumberValue(value))
            if value.is_finite()
                && value.fract() == 0.0
                && value.abs() <= 9_007_199_254_740_991.0 =>
        {
            JsonValue::from(*value as i64)
        }
        Some(Kind::NumberValue(value)) => JsonValue::from(*value),
        Some(Kind::StringValue(value)) => JsonValue::String(value.clone()),
        Some(Kind::BoolValue(value)) => JsonValue::Bool(*value),
        Some(Kind::StructValue(value)) => struct_to_json(value),
        Some(Kind::ListValue(value)) => JsonValue::Array(
            value
                .values
                .iter()
                .map(prost_value_to_json)
                .collect::<Vec<_>>(),
        ),
    }
}

pub(crate) fn json_to_struct(value: &JsonValue) -> Option<Struct> {
    let JsonValue::Object(map) = value else {
        return None;
    };
    Some(Struct {
        fields: map
            .iter()
            .filter_map(|(key, value)| json_to_prost_value(value).map(|v| (key.clone(), v)))
            .collect(),
    })
}

pub(crate) fn json_to_prost_value(value: &JsonValue) -> Option<ProstValue> {
    Some(ProstValue {
        kind: Some(match value {
            JsonValue::Null => Kind::NullValue(0),
            JsonValue::Bool(value) => Kind::BoolValue(*value),
            JsonValue::Number(value) => Kind::NumberValue(value.as_f64()?),
            JsonValue::String(value) => Kind::StringValue(value.clone()),
            JsonValue::Array(items) => Kind::ListValue(ListValue {
                values: items.iter().filter_map(json_to_prost_value).collect(),
            }),
            JsonValue::Object(_) => Kind::StructValue(json_to_struct(value)?),
        }),
    })
}

// D.3: consuming (`_into_`) variants for callers that OWN the `JsonValue` and
// drop it afterwards. They MOVE keys/strings/arrays into the proto value instead
// of cloning every field — byte-for-byte equivalent output (proven by
// `conversion_tests`), fewer allocations (quantified by `hotpath_bench`'s
// move-vs-clone case).
//
// Wired into the qdrant response/upsert paths, which own each point JSON and
// discard it after building the proto point — so the payload Struct is MOVED out
// (`Value::take` + `json_into_struct`) instead of cloned. Keep the borrowing
// variants for inspect-only / reused sub-value paths (filters, the dual
// JSON+proto row build in `core::mod`).
pub(crate) fn json_into_struct(value: JsonValue) -> Option<Struct> {
    let JsonValue::Object(map) = value else {
        return None;
    };
    Some(Struct {
        fields: map
            .into_iter()
            .filter_map(|(key, value)| json_into_prost_value(value).map(|v| (key, v)))
            .collect(),
    })
}

pub(crate) fn json_into_prost_value(value: JsonValue) -> Option<ProstValue> {
    let kind = match value {
        JsonValue::Null => Kind::NullValue(0),
        JsonValue::Bool(value) => Kind::BoolValue(value),
        JsonValue::Number(value) => Kind::NumberValue(value.as_f64()?),
        JsonValue::String(value) => Kind::StringValue(value), // moved, not cloned
        JsonValue::Array(items) => Kind::ListValue(ListValue {
            values: items
                .into_iter()
                .filter_map(json_into_prost_value)
                .collect(),
        }),
        JsonValue::Object(map) => Kind::StructValue(Struct {
            fields: map
                .into_iter()
                .filter_map(|(key, value)| json_into_prost_value(value).map(|v| (key, v)))
                .collect(),
        }),
    };
    Some(ProstValue { kind: Some(kind) })
}

// ── RequestContext merging ────────────────────────────────────────────────────

pub(crate) fn merge_context(
    proto_context: Option<&ProtoRequestContext>,
    metadata_context: RequestContext,
) -> RequestContext {
    let Some(proto) = proto_context else {
        return metadata_context;
    };
    let proto_typed_consistency =
        crate::runtime::consistency::ConsistencyMode::from_proto_i32(proto.consistency_mode)
            .map(|mode| mode.as_str().to_string())
            .unwrap_or_default();
    let proto_consistency = first_non_empty(&proto.consistency, &proto_typed_consistency);
    let proto_typed_read_fence_json = proto
        .read_fence
        .as_ref()
        .map(crate::runtime::consistency::ReadFence::from_proto)
        .and_then(|fence| serde_json::to_string(&fence).ok())
        .unwrap_or_default();
    let proto_read_fence_json =
        first_non_empty(&proto.read_fence_json, &proto_typed_read_fence_json);
    // The user and purpose the request was authorized with come from the verified
    // metadata side (headers / token claims). Authorization decided on THOSE
    // values, so they are the ones that reach `app.current_purpose`, the audit
    // row and the cache key. A body value is used only when the verified side
    // carries none; a body value that differs from a verified one is dropped and
    // logged, never allowed to replace what was authorized.
    let user_id = authorized_context_value("user_id", &metadata_context.user_id, &proto.user_id);
    let purpose = authorized_context_value("purpose", &metadata_context.purpose, &proto.purpose);
    RequestContext {
        // SECURITY: tenant_id is the authenticated isolation boundary — take it
        // from the request metadata context, NOT a caller-supplied per-op proto
        // context (which could target a foreign tenant). Mirrors project_id below.
        tenant_id: metadata_context.tenant_id,
        user_id,
        correlation_id: first_non_empty(&proto.correlation_id, &metadata_context.correlation_id),
        purpose,
        project_id: metadata_context.project_id,
        consistency: first_non_empty(&metadata_context.consistency, &proto_consistency),
        client_catalog_version: metadata_context.client_catalog_version,
        target_backend: first_non_empty(&proto.target_backend, &metadata_context.target_backend),
        target_instance: first_non_empty(&proto.target_instance, &metadata_context.target_instance),
        routing_policy: first_non_empty(&proto.routing_policy, &metadata_context.routing_policy),
        primary_read: proto.primary_read || metadata_context.primary_read,
        max_replica_lag_ms: if proto.max_replica_lag_ms > 0 {
            proto.max_replica_lag_ms
        } else {
            metadata_context.max_replica_lag_ms
        },
        eventual_consistency_allowed: proto.eventual_consistency_allowed
            || metadata_context.eventual_consistency_allowed,
        // R3.2: the read fence is a freshness/consistency control sourced from the
        // verified `x-udb-read-fence` metadata header. Make it metadata-wins (only
        // falling back to the per-op proto context when the header is absent) so it
        // matches the metadata-wins precedence of every other authority field above
        // (tenant_id / project_id / scopes / service_identity / decision_id). A
        // caller-supplied per-op proto fence can no longer override a fence the
        // transport already pinned; it is honored only when the header sets none.
        read_fence_json: first_non_empty(&metadata_context.read_fence_json, &proto_read_fence_json),
        // SECURITY (01.1.1.1): scopes are an authenticated capability — they drive
        // PII unmasking, the materialized-view admin gate, and seed the cache key.
        // Take them ONLY from the verified metadata/claim side; a caller-supplied
        // per-op proto context must never assert authoritative scopes (it could
        // self-grant `udb:pii:read`/`udb:admin`). Mirrors the tenant_id/project_id
        // metadata-wins rule above.
        scopes: metadata_context.scopes,
        // The broker stamps these from the verified SecurityContext / decision;
        // the wire `RequestContext` cannot assert them, so the metadata side wins.
        service_identity: metadata_context.service_identity,
        decision_id: metadata_context.decision_id,
    }
}

/// OBJ1/2/3 (tenant object isolation): physically namespace every object key by
/// the VERIFIED tenant so two tenants that PUT/GET/DELETE the same `bucket`+`key`
/// can never read, overwrite, or delete each other's objects. `context.tenant_id`
/// is the claim-derived isolation boundary — [`merge_context`] refuses a
/// body-supplied tenant — so the prefix is unforgeable. Applied identically on
/// every object entrypoint (PUT/GET/presign/multipart) so a tenant always maps to
/// the same physical key. A blank tenant (single-tenant / no-isolation build)
/// keeps the unscoped key: with no tenant boundary there is nothing to isolate,
/// and pre-existing unscoped objects stay reachable.
pub(crate) fn tenant_scoped_object_key(context: &RequestContext, object_key: &str) -> String {
    let tenant = context.tenant_id.trim();
    if tenant.is_empty() {
        object_key.to_string()
    } else {
        format!("__udb_t/{tenant}/{}", object_key.trim_start_matches('/'))
    }
}

pub(crate) fn first_non_empty(left: &str, right: &str) -> String {
    if left.trim().is_empty() {
        right.to_string()
    } else {
        left.to_string()
    }
}

/// Picks the value of an identity field (`user_id`, `purpose`) for the merged
/// context: the verified value wins; the body value fills in only when the
/// verified side is blank. A body value that disagrees with the verified one is
/// not used, and the disagreement is logged so the caller can be found.
fn authorized_context_value(field: &str, verified: &str, body: &str) -> String {
    let verified_trimmed = verified.trim();
    let body_trimmed = body.trim();
    if verified_trimmed.is_empty() {
        return body.to_string();
    }
    if !body_trimmed.is_empty() && body_trimmed != verified_trimmed {
        tracing::warn!(
            field,
            "request body context names a different {field} than the authorized one; the authorized value is used"
        );
    }
    verified.to_string()
}

// ── RecordSet helpers ─────────────────────────────────────────────────────────

pub(crate) fn reject_plan(errors: &[String]) -> Result<(), tonic::Status> {
    if errors.is_empty() {
        return Ok(());
    }
    // A write to a shared (global) table by a caller who may not write it is
    // an authorization refusal, not a malformed request: batch items and
    // transaction mutations reach it through the planner, so it surfaces
    // here with the same code and reason the single-message verbs return.
    if errors
        .iter()
        .any(|error| is_shared_table_write_refusal(error))
    {
        return Err(policy_status_with_code(
            tonic::Code::PermissionDenied,
            "plan",
            SHARED_TABLE_WRITE_DENIED,
            errors.join("; "),
        ));
    }
    let status = executor_utils_invalid_field(
        "plan",
        "planner validation errors must be resolved",
        errors.join("; "),
    );
    // The first error that has a stable reason names it; the message keeps
    // every planner error for the human reading it.
    let reason = errors.iter().find_map(|error| plan_error_reason(error));
    Err(match reason {
        Some(reason) => crate::runtime::error_reasons::annotate(status, reason, None, None),
        None => status,
    })
}

/// Policy reason a shared-table write refusal carries (the same one the
/// data-plane authorize gate returns for single-message writes).
const SHARED_TABLE_WRITE_DENIED: &str = "shared_table_write_denied";

/// Whether a planner error is the refusal `broker::global_table_write_error`
/// produces: a write to a shared table without platform authority or the
/// global-write scope, or any write made under the reserved shared tenant.
fn is_shared_table_write_refusal(error: &str) -> bool {
    error.starts_with("permission denied: ")
        && (error.contains("is a shared table") || error.contains("is reserved for shared data"))
}

/// The stable reason for a planner validation error, when it has one.
fn plan_error_reason(error: &str) -> Option<crate::runtime::error_reasons::ErrorReason> {
    use crate::runtime::error_reasons as reasons;
    if error.starts_with("unknown message_type") {
        Some(reasons::UNKNOWN_MESSAGE_TYPE)
    } else if error.starts_with("unsupported filter operator") {
        Some(reasons::UNSUPPORTED_FILTER_OPERATOR)
    } else if error.starts_with("comparison with NULL") {
        Some(reasons::NULL_COMPARISON)
    } else {
        None
    }
}

/// A column a cache hit masks for a caller without `udb:pii:read`: the rule
/// `core::is_client_masked_column` applies to a fresh read.
fn is_cache_masked_column(column: &ManifestColumn) -> bool {
    column.security.is_pii || column.security.mask_in_logs || is_encrypted_column(column)
}

pub(crate) fn cached_record_set(
    records_json: Vec<Vec<u8>>,
    table: &ManifestTable,
    context: &RequestContext,
) -> RecordSet {
    // Emit the SAME shape as the uncached relational path (`rows_to_record_set`):
    // records in `records_json`, one EMPTY compatibility row each.
    //
    // This path used to rebuild populated `ProtoRow.fields` from the cached
    // blobs, which made a cached read observationally DIFFERENT from an uncached
    // one — the same query returned a usable `rows` map on a cache hit and an
    // empty one otherwise. A client written against a warm cache (or a fake that
    // mimicked it) then read empty records in production, with no error to
    // explain it, and the behaviour flipped on cache eviction.
    //
    // Restoring the fields on BOTH paths was the other option, and it is not
    // available: rebuilding them goes through `json_to_prost_value`, whose only
    // numeric kind is `NumberValue(f64)`. Any integer past 2^53 — a BIGINT id, a
    // counter, money in minor units — is silently rounded on the way in, and a
    // value that fails to convert is dropped from the map entirely by the
    // `filter_map`. That representation cannot carry a relational row faithfully,
    // so the honest fix is to stop pretending it can and let `records_json` be
    // the single canonical answer.
    //
    // Consumers read `records_json` (every SDK does; the Rust client's
    // `Records::decode` is the reference reader). `rows` stays in the message,
    // emitted empty, for wire compatibility.
    let can_read_pii = context
        .scopes
        .iter()
        .any(|scope| matches!(scope.as_str(), "udb:pii:read" | "udb:*" | "*"));
    // The same column set the fresh read masks (`core::is_client_masked_column`):
    // PII, mask-in-logs, and every encrypted column, legacy `encrypted` flag
    // included. An encrypted column is decrypted before it is cached, so
    // leaving it out here would hand plaintext to a caller a fresh read masks.
    let masked_columns: std::collections::BTreeSet<&str> = table
        .columns
        .iter()
        .filter(|column| !can_read_pii && is_cache_masked_column(column))
        .map(|column| column.column_name.as_str())
        .collect();
    let mut redacted_fields = std::collections::BTreeSet::new();
    let mut records_json = records_json;
    if !masked_columns.is_empty() {
        // Mask again on the way out rather than trusting what the cache holds:
        // an entry written for a caller holding `udb:pii:read`, or before a
        // column was marked PII/encrypted, may carry the stored value. A cache
        // hit must never be less masked than a fresh read. Like the fresh read,
        // every masked column present becomes the placeholder and is listed in
        // `redacted_fields`; a literal sentinel in an ordinary column is not a
        // redacted value. Bytes are rewritten only when a value changed, so an
        // already-masked entry passes through untouched.
        for bytes in &mut records_json {
            let Ok(JsonValue::Object(mut record)) = serde_json::from_slice(bytes) else {
                continue;
            };
            let mut changed = false;
            for (name, value) in record.iter_mut() {
                if !masked_columns.contains(name.as_str()) {
                    continue;
                }
                if value.as_str() != Some(REDACTION_PLACEHOLDER) {
                    *value = JsonValue::String(REDACTION_PLACEHOLDER.to_string());
                    changed = true;
                }
                redacted_fields.insert(name.clone());
            }
            if changed {
                // Serialising a JSON object cannot fail in practice; if it
                // ever did, return an empty record rather than the unmasked one.
                *bytes = serde_json::to_vec(&JsonValue::Object(record))
                    .unwrap_or_else(|_| b"{}".to_vec());
            }
        }
    }
    let rows = vec![ProtoRow::default(); records_json.len()];
    RecordSet {
        rows,
        records_json,
        redacted_fields: redacted_fields.into_iter().collect(),
        ..RecordSet::default()
    }
}

// ── RecordBatchV2 (A.4) ────────────────────────────────────────────────────────

fn proto_row_to_json(row: &ProtoRow) -> JsonValue {
    JsonValue::Object(
        row.fields
            .iter()
            .map(|(key, value)| (key.clone(), prost_value_to_json(value)))
            .collect(),
    )
}

fn decode_base64_cell(value: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    let raw = value.strip_prefix("base64:")?;
    base64::engine::general_purpose::STANDARD.decode(raw).ok()
}

/// Infer a column's [`ColumnType`] and pack the per-row values into the matching
/// typed array, recording NULLs in the bitmap. Bytes columns are recognised via
/// the `base64:` cell prefix SQL executors emit (see [`base64_cell`]); columns
/// whose values mix scalar kinds — or contain arrays/objects — fall back to a
/// JSON-encoded string column so nothing is lost.
fn build_column_batch(name: &str, rows: &[JsonValue]) -> crate::proto::ColumnBatch {
    use crate::proto::{ColumnBatch, ColumnType};

    let cells: Vec<Option<&JsonValue>> = rows
        .iter()
        .map(|row| row.as_object().and_then(|obj| obj.get(name)))
        .collect();

    let (mut saw_bool, mut saw_int, mut saw_float) = (false, false, false);
    let (mut saw_str_plain, mut saw_str_b64, mut saw_nested, mut any_value) =
        (false, false, false, false);
    for cell in &cells {
        match cell {
            None | Some(JsonValue::Null) => {}
            Some(JsonValue::Bool(_)) => {
                saw_bool = true;
                any_value = true;
            }
            Some(JsonValue::Number(n)) => {
                any_value = true;
                if n.is_i64() || n.is_u64() {
                    saw_int = true;
                } else {
                    saw_float = true;
                }
            }
            Some(JsonValue::String(s)) => {
                any_value = true;
                if s.starts_with("base64:") {
                    saw_str_b64 = true;
                } else {
                    saw_str_plain = true;
                }
            }
            Some(JsonValue::Array(_)) | Some(JsonValue::Object(_)) => {
                saw_nested = true;
                any_value = true;
            }
        }
    }

    let categories = [
        saw_bool,
        saw_int || saw_float,
        saw_str_plain || saw_str_b64,
        saw_nested,
    ]
    .iter()
    .filter(|present| **present)
    .count();

    let col_type = if !any_value {
        ColumnType::Null
    } else if categories > 1 {
        ColumnType::Json
    } else if saw_bool {
        ColumnType::Bool
    } else if saw_int && !saw_float {
        ColumnType::Int64
    } else if saw_int || saw_float {
        ColumnType::Double
    } else if saw_str_b64 && !saw_str_plain {
        ColumnType::Bytes
    } else if saw_str_plain || saw_str_b64 {
        ColumnType::String
    } else {
        ColumnType::Json
    };

    let mut column = ColumnBatch {
        name: name.to_string(),
        r#type: col_type as i32,
        nulls: Vec::with_capacity(cells.len()),
        ..ColumnBatch::default()
    };
    for cell in &cells {
        let is_null = matches!(cell, None | Some(JsonValue::Null));
        column.nulls.push(is_null);
        match col_type {
            ColumnType::Bool => column
                .bool_values
                .push(cell.and_then(|v| v.as_bool()).unwrap_or(false)),
            ColumnType::Int64 => column
                .int64_values
                .push(cell.and_then(|v| v.as_i64()).unwrap_or(0)),
            ColumnType::Double => column
                .double_values
                .push(cell.and_then(|v| v.as_f64()).unwrap_or(0.0)),
            ColumnType::String => column.string_values.push(match cell {
                Some(JsonValue::String(s)) => s.clone(),
                Some(other) if !other.is_null() => other.to_string(),
                _ => String::new(),
            }),
            ColumnType::Bytes => column.bytes_values.push(
                cell.and_then(|v| v.as_str())
                    .and_then(decode_base64_cell)
                    .unwrap_or_default(),
            ),
            ColumnType::Json => column.json_values.push(match cell {
                Some(v) if !v.is_null() => v.to_string(),
                _ => String::new(),
            }),
            ColumnType::Null | ColumnType::Unspecified => {}
        }
    }
    column
}

/// Build a columnar [`crate::proto::RecordBatchV2`] from JSON row objects. The
/// rows are the same masked/encrypted JSON the V1 `RecordSet` carries, so the
/// V2 encoding inherits the V1 serializer's PII masking by construction. Column
/// order is the first-seen key order across rows.
pub(crate) fn record_batch_v2_from_json_rows(
    rows: &[JsonValue],
    schema_version: &str,
    next_page_token: String,
    total_count: i32,
) -> crate::proto::RecordBatchV2 {
    let mut field_order: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for row in rows {
        if let Some(obj) = row.as_object() {
            for key in obj.keys() {
                if seen.insert(key.clone()) {
                    field_order.push(key.clone());
                }
            }
        }
    }
    let columns = field_order
        .iter()
        .map(|name| build_column_batch(name, rows))
        .collect::<Vec<_>>();
    crate::proto::RecordBatchV2 {
        columns,
        row_count: rows.len() as i32,
        schema_version: schema_version.to_string(),
        field_order,
        next_page_token,
        total_count,
    }
}

/// Convert a V1 [`RecordSet`] into the additive [`crate::proto::RecordBatchV2`]
/// columnar encoding, reading the canonical `records_json` blobs (the masked
/// form every SDK decodes) and falling back to the compatibility `rows` only
/// when there are none.
///
/// Fails rather than skipping a record it cannot parse. This used to
/// `filter_map(...ok())`, which silently dropped an unparseable blob: the batch
/// came back SHORT while the batch's count still reported the full number, so a
/// caller saw fewer records than the query matched with nothing anywhere saying
/// so. Same failure mode as reading the empty compatibility rows — a wrong
/// answer that looks like a right one.
pub(crate) fn record_batch_v2_from_record_set(
    set: &RecordSet,
    schema_version: &str,
) -> Result<crate::proto::RecordBatchV2, tonic::Status> {
    let rows: Vec<JsonValue> = if !set.records_json.is_empty() {
        set.records_json
            .iter()
            .enumerate()
            .map(|(index, blob)| {
                serde_json::from_slice(blob).map_err(|err| {
                    internal_status(
                        "postgres",
                        "record_batch_v2",
                        format!("record {index} is not valid JSON: {err}"),
                    )
                })
            })
            .collect::<Result<_, _>>()?
    } else {
        set.rows.iter().map(proto_row_to_json).collect()
    };
    // The batch's page length is the number of records it carries; RecordSet
    // no longer has a count field to copy it from.
    let page_len = rows.len() as i32;
    // A counted read's total is every match, not this page.
    let total = if set.exact_total > 0 {
        i32::try_from(set.exact_total).unwrap_or(i32::MAX)
    } else {
        page_len
    };
    Ok(record_batch_v2_from_json_rows(
        &rows,
        schema_version,
        set.next_page_token.clone(),
        total,
    ))
}

// ── JSON helpers ──────────────────────────────────────────────────────────────

pub(crate) fn cache_key(
    kind: &str,
    message_type: &str,
    context: &RequestContext,
    manifest_checksum: &str,
    filter: &JsonValue,
    fields: &[String],
    limit: i32,
    sort_repr: &str,
) -> String {
    let mut scopes = context.scopes.clone();
    scopes.sort();
    let mut fields = fields.to_vec();
    fields.sort();
    // `limit` and `sort` are part of a read's identity: `LIMIT 10` and
    // `LIMIT 1000` (and ASC vs DESC) are different result sets and must not share
    // a cache entry (X-1 — the planner memo key `select_plan_cache_key` already
    // folds these in; the two caches previously disagreed on query identity).
    // Appended at the END so `cache_invalidation_pattern`'s trailing `:*` still
    // globs the whole tail. The project is part of a read's identity too: two
    // projects of one tenant read different rows for the same filter, so they
    // must never share an entry (appended last for the same glob reason).
    // Who reads, from where and how fresh are part of a read's identity too: an entry
    // filled by an eventual read must not answer a strong one, nor one instance's or
    // user's rows another's.
    let reader = format!(
        "{}|{}|{}|{}",
        context.target_instance.trim(),
        context.user_id.trim(),
        crate::runtime::consistency::ConsistencyMode::parse_or_default(&context.consistency)
            .as_str(),
        context.eventual_consistency_allowed,
    );
    format!(
        "udb:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        kind,
        sanitize_cache_part(&context.tenant_id),
        sanitize_cache_part(&context.purpose),
        checksum_str(&scopes.join(",")),
        message_type,
        sanitize_cache_part(manifest_checksum),
        checksum_json(filter),
        checksum_str(&fields.join(",")),
        limit,
        checksum_str(sort_repr),
        checksum_str(&context.project_id),
        checksum_str(&reader),
    )
}

/// The one spelling of a message in cache keys, so a write under `Note` invalidates a
/// read cached under `pkg.Note`.
pub(crate) fn cache_message_identity(
    manifest: &crate::generation::CatalogManifest,
    message_type: &str,
) -> String {
    crate::planning::broker::resolve_table_for_message(manifest, message_type)
        .map(|table| table.message_fqn())
        .unwrap_or_else(|_| message_type.to_string())
}

/// Escape the Redis glob metacharacters (`\ * ? [ ]`) in a key segment so it
/// matches LITERALLY inside a SCAN `MATCH` pattern. Every pattern built from a
/// tenant or project id must go through this: the reserved shared-tenant marker
/// `*shared*` is itself a glob, and unescaped it would match every tenant whose
/// id contains `shared`.
pub(crate) fn redis_glob_literal(segment: &str) -> String {
    let mut escaped = String::with_capacity(segment.len());
    for ch in segment.chars() {
        if matches!(ch, '\\' | '*' | '?' | '[' | ']') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

pub(crate) fn cache_invalidation_pattern(kind: &str, message_type: &str) -> String {
    format!("udb:{}:*:*:*:{}:*", kind, message_type)
}

pub(crate) fn checksum_json(value: &JsonValue) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.to_string().as_bytes());
    format!("sha256:{:x}", hasher.finalize())
}

pub(crate) fn checksum_str(value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    format!("sha256:{:x}", hasher.finalize())
}

fn sanitize_cache_part(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

pub(crate) fn json_scalar_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null => String::new(),
        _ => value.to_string(),
    }
}

#[cfg(test)]
pub(crate) fn json_i64(value: &JsonValue) -> Result<i64, tonic::Status> {
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .ok_or_else(|| {
            executor_utils_invalid_field(
                "value",
                "must be an integer or integer string",
                format!("expected integer, got {value}"),
            )
        })
}

#[cfg(test)]
pub(crate) fn json_f64(value: &JsonValue) -> Result<f64, tonic::Status> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .ok_or_else(|| {
            executor_utils_invalid_field(
                "value",
                "must be a number or numeric string",
                format!("expected number, got {value}"),
            )
        })
}

pub(crate) fn json_is_ciphertext(value: &JsonValue) -> bool {
    value.as_str().is_some_and(is_ciphertext)
}

pub(crate) fn is_ciphertext(value: &str) -> bool {
    value.starts_with("udb-aead:v")
}

/// Refuse client-supplied write values that would bypass field encryption.
///
/// `record` must be keyed by PHYSICAL column name (after
/// `normalize_record_keys`). Two shapes are refused:
/// - a ciphertext-shaped string (`udb-aead:v…`) for an encrypted column: the
///   encryptor skips values that already look encrypted, so a caller could plant
///   an arbitrary (e.g. another row's) ciphertext that later decrypts as if the
///   broker had written it;
/// - any value for a blind-index column (`is_blind_index`, the `<col>_idx`
///   sibling): the broker derives it from the plaintext with the tenant-scoped
///   HMAC key, and a caller-chosen token would make equality lookups match rows
///   whose plaintext differs.
///
/// Internal re-encryption of rows read back from the database (projection
/// payloads) must NOT go through this check — those rows legitimately carry
/// broker-written ciphertext and blind-index tokens.
pub(crate) fn validate_client_encrypted_write(
    columns: &[ManifestColumn],
    record: &JsonValue,
) -> Result<(), tonic::Status> {
    let Some(object) = record.as_object() else {
        return Ok(());
    };
    let mut violations: Vec<(String, String)> = Vec::new();
    for column in columns {
        let Some(value) = object.get(&column.column_name) else {
            continue;
        };
        if column.security.is_blind_index && !value.is_null() {
            violations.push((
                column.column_name.clone(),
                "blind-index columns are derived by the broker from the plaintext; \
                 omit this field"
                    .to_string(),
            ));
        } else if is_encrypted_column(column) && json_is_ciphertext(value) {
            violations.push((
                column.column_name.clone(),
                "encrypted columns must be written as plaintext; ciphertext-shaped \
                 input is refused"
                    .to_string(),
            ));
        }
    }
    if !violations.is_empty() {
        return Err(invalid_argument_fields(
            "write refused: a field would bypass field-level encryption",
            violations,
        ));
    }
    // A record read without the PII scope carries the redaction placeholder in
    // every protected column. Writing that record back would replace the real
    // value with the placeholder, silently and for good.
    if let Some(column) = columns.iter().find(|column| {
        (column.security.is_pii || column.security.mask_in_logs)
            && object.get(&column.column_name).and_then(JsonValue::as_str)
                == Some(REDACTION_PLACEHOLDER)
    }) {
        return Err(crate::runtime::error_reasons::Refusal::new(
            crate::runtime::error_reasons::REDACTED_VALUE_WRITE,
            format!(
                "write refused: {} holds the redaction placeholder, which would erase the stored value",
                column.column_name
            ),
        )
        .column(&column.column_name)
        .into_status());
    }
    Ok(())
}

/// What a protected column reads as for a caller without the PII read scope.
pub(crate) const REDACTION_PLACEHOLDER: &str = "***MASKED***";

// ── Time helpers ──────────────────────────────────────────────────────────────

#[cfg(feature = "s3")]
pub(crate) fn bounded_ttl(ttl_seconds: i32) -> u64 {
    if ttl_seconds <= 0 {
        900
    } else {
        (ttl_seconds as u64).min(3600)
    }
}

#[cfg(feature = "s3")]
pub(crate) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

// ── Manifest helpers ──────────────────────────────────────────────────────────

/// One rule for a string written to a JSON or JSONB column, on every write verb: the
/// string is JSON text. A document comes back parsed. Text that is not JSON is
/// refused, and so is the text `null`, which would otherwise store a JSON null
/// document that `IS NULL` does not see. To store a JSON string, JSON-encode it.
///
/// Refusals name the column and never quote the value, which may be PII. An encrypted
/// column is skipped: its plaintext is opaque here and its stored form is ciphertext.
pub(crate) fn json_column_strings_parsed(
    table: &crate::generation::ManifestTable,
    record: &JsonValue,
) -> Result<JsonValue, tonic::Status> {
    canonical_record(table, record, JsonText::Parsed)
}

/// What a canonical record does with a string written to a JSON column.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonText {
    /// Keep the text, so PostgreSQL parses the caller's exact digits (a `$n::JSONB` bind).
    AsSent,
    /// Replace it with the document, for a binder that encodes the value as JSON itself.
    Parsed,
}

/// The write contract, applied before any binder sees a value: a value is stored exactly
/// or refused. Nothing is coerced, rounded or turned into NULL, so every verb agrees.
pub(crate) fn canonical_record(
    table: &crate::generation::ManifestTable,
    record: &JsonValue,
    json_text: JsonText,
) -> Result<JsonValue, tonic::Status> {
    let Some(object) = record.as_object() else {
        return Ok(record.clone());
    };
    let resolver = crate::planning::broker::column_resolver(table);
    let mut canonical = object.clone();
    for (key, value) in object {
        let lower = key.to_ascii_lowercase();
        let name = resolver.get(&lower).unwrap_or(&lower);
        let Some(column) = table
            .columns
            .iter()
            .find(|column| column.column_name == *name)
        else {
            continue;
        };
        // A caller who read this column masked must not store the mask over the real value.
        // In a column nothing masks, the same text is an ordinary value.
        if value.as_str() == Some(REDACTION_PLACEHOLDER)
            && (column.security.is_pii
                || column.security.mask_in_logs
                || is_encrypted_column(column))
        {
            return Err(value_refused(
                name,
                "this is the redaction placeholder, not a value",
                format!("column '{name}' cannot store the redaction placeholder"),
            ));
        }
        if is_encrypted_column(column) {
            continue;
        }
        canonical.insert(
            key.clone(),
            canonical_column_value(column, name, value, json_text)?,
        );
    }
    Ok(JsonValue::Object(canonical))
}

/// A filter's values under the write contract: `{"active": "true"}` must not read as
/// false, and a rounded integer must not match its neighbour.
pub(crate) fn canonical_filter(
    table: &crate::generation::ManifestTable,
    filter: &JsonValue,
) -> Result<JsonValue, tonic::Status> {
    let resolver = crate::planning::broker::column_resolver(table);
    canonical_filter_node(table, &resolver, filter)
}

fn canonical_filter_node(
    table: &crate::generation::ManifestTable,
    resolver: &std::collections::HashMap<String, String>,
    node: &JsonValue,
) -> Result<JsonValue, tonic::Status> {
    match node {
        JsonValue::Array(items) => items
            .iter()
            .map(|item| canonical_filter_node(table, resolver, item))
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        JsonValue::Object(map) => {
            let mut out = map.clone();
            for (key, value) in map {
                let lower = key.to_ascii_lowercase();
                if matches!(lower.as_str(), "$and" | "and" | "$or" | "or") {
                    out.insert(key.clone(), canonical_filter_node(table, resolver, value)?);
                    continue;
                }
                let name = resolver.get(&lower).unwrap_or(&lower);
                let Some(column) = table
                    .columns
                    .iter()
                    .find(|column| column.column_name == *name)
                else {
                    continue;
                };
                let declared = column.sql_type.to_ascii_uppercase();
                if is_encrypted_column(column)
                    || column.is_json
                    || column.is_jsonb
                    || declared.contains("JSON")
                    || declared.trim_end().ends_with("[]")
                {
                    continue;
                }
                out.insert(key.clone(), canonical_filter_value(column, name, value)?);
            }
            Ok(JsonValue::Object(out))
        }
        other => Ok(other.clone()),
    }
}

fn canonical_filter_value(
    column: &crate::generation::ManifestColumn,
    name: &str,
    value: &JsonValue,
) -> Result<JsonValue, tonic::Status> {
    let scalar = |item: &JsonValue| canonical_column_value(column, name, item, JsonText::AsSent);
    match value {
        JsonValue::Null => Ok(JsonValue::Null),
        JsonValue::Array(items) => items
            .iter()
            .map(scalar)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        JsonValue::Object(operators) => {
            let mut out = operators.clone();
            for (operator, operand) in operators {
                // One spelling downstream: the row and count paths read only the `$` form.
                let spelled = match operator.to_ascii_lowercase().as_str() {
                    "is_null" => Some("$is_null"),
                    "not_null" | "is_not_null" | "$is_not_null" => Some("$not_null"),
                    _ => None,
                };
                if let Some(spelled) = spelled {
                    out.remove(operator);
                    out.insert(spelled.to_string(), operand.clone());
                    continue;
                }
                match operator.to_ascii_lowercase().trim_start_matches('$') {
                    "eq" | "ne" | "gt" | "gte" | "lt" | "lte" | "in" | "nin" | "between" => {
                        out.insert(
                            operator.clone(),
                            canonical_filter_value(column, name, operand)?,
                        );
                    }
                    "not" => {
                        out.insert(
                            operator.clone(),
                            canonical_filter_value(column, name, operand)?,
                        );
                    }
                    _ => {}
                }
            }
            Ok(JsonValue::Object(out))
        }
        other => scalar(other),
    }
}

fn value_refused(column: &str, expected: &str, message: String) -> tonic::Status {
    crate::runtime::error_reasons::annotate(
        executor_utils_invalid_field(column, expected, message),
        crate::runtime::error_reasons::TYPE_MISMATCH,
        None,
        None,
    )
}

/// From 2^53 up a whole double may be a rounded value (2^53 + 1 rounds to 2^53), so only an
/// integer literal or a decimal string is accepted there.
const MAX_EXACT_DOUBLE_INTEGER: f64 = 9_007_199_254_740_992.0;

fn canonical_integer(column: &str, value: &JsonValue) -> Result<JsonValue, tonic::Status> {
    let refuse = |detail: String| {
        value_refused(
            column,
            "must be an integer, or a decimal string for a value above 2^53",
            format!("integer column '{column}' cannot store {detail}"),
        )
    };
    match value {
        JsonValue::Number(number) => {
            if let Some(exact) = number.as_i64() {
                return Ok(JsonValue::from(exact));
            }
            let Some(float) = number.as_f64() else {
                return Err(refuse(format!("{number}")));
            };
            if number.is_u64() || float.fract() != 0.0 || float.abs() >= MAX_EXACT_DOUBLE_INTEGER {
                return Err(refuse(format!("{number}")));
            }
            Ok(JsonValue::from(float as i64))
        }
        JsonValue::String(text) => text
            .trim()
            .parse::<i64>()
            .map(JsonValue::from)
            .map_err(|_| refuse("this text".to_string())),
        _ => Err(refuse(format!("a {}", json_kind(value)))),
    }
}

fn json_kind(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn canonical_column_value(
    column: &crate::generation::ManifestColumn,
    name: &str,
    value: &JsonValue,
    json_text: JsonText,
) -> Result<JsonValue, tonic::Status> {
    if value.is_null() {
        return Ok(JsonValue::Null);
    }
    let declared = column.sql_type.trim().to_ascii_uppercase();
    if declared.contains("JSON") || column.is_json || column.is_jsonb {
        let JsonValue::String(text) = value else {
            return Ok(value.clone());
        };
        return match serde_json::from_str::<JsonValue>(text) {
            Ok(JsonValue::Null) => Err(value_refused(
                name,
                "a string written to a JSON column must be JSON text",
                format!(
                    "the text null is not accepted for JSON column '{name}': send a real null to clear it"
                ),
            )),
            Ok(document) => Ok(match json_text {
                JsonText::AsSent => value.clone(),
                JsonText::Parsed => document,
            }),
            Err(_) => Err(value_refused(
                name,
                "a string written to a JSON column must be JSON text",
                format!(
                    "value for JSON column '{name}' is not valid JSON: send a JSON document, or null to clear it"
                ),
            )),
        };
    }
    if declared.ends_with("[]") {
        let JsonValue::Array(items) = value else {
            return Err(value_refused(
                name,
                "an array column takes a JSON array",
                format!("array column '{name}' cannot store a {}", json_kind(value)),
            ));
        };
        let mut element = column.clone();
        element.sql_type = column.sql_type.trim().trim_end_matches("[]").to_string();
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            // A PostgreSQL array holds NULL elements, and the binders store them as NULL.
            out.push(if item.is_null() {
                JsonValue::Null
            } else {
                canonical_column_value(&element, name, item, json_text)?
            });
        }
        return Ok(JsonValue::Array(out));
    }
    let base = declared
        .split(['(', ' '])
        .next()
        .unwrap_or_default()
        .to_string();
    match base.as_str() {
        "SMALLINT" | "INT2" | "INTEGER" | "INT" | "INT4" | "BIGINT" | "INT8" | "SERIAL"
        | "SERIAL4" | "BIGSERIAL" | "SERIAL8" | "SMALLSERIAL" | "SERIAL2" => {
            canonical_integer(name, value)
        }
        "BOOLEAN" | "BOOL" => match value {
            JsonValue::Bool(_) => Ok(value.clone()),
            _ => Err(value_refused(
                name,
                "a boolean column takes true or false",
                format!(
                    "boolean column '{name}' cannot store a {}",
                    json_kind(value)
                ),
            )),
        },
        "UUID" | "DATE" | "TIME" | "TIMETZ" | "TIMESTAMP" | "TIMESTAMPTZ" | "INTERVAL" | "INET"
        | "CIDR" | "MACADDR" | "MACADDR8" | "GEOGRAPHY" | "GEOMETRY" | "NUMERIC" | "DECIMAL"
        | "MONEY" => match value {
            JsonValue::String(text) if text.trim().is_empty() => Err(value_refused(
                name,
                "send a value, or null to clear the column",
                format!("column '{name}' cannot store an empty string: send null to clear it"),
            )),
            _ => Ok(value.clone()),
        },
        // A number's digits are its text, and every binder then agrees on the type.
        "TEXT" | "VARCHAR" | "CHARACTER" | "CHAR" | "BPCHAR" | "CITEXT" | "NAME" => match value {
            JsonValue::Number(number) => Ok(JsonValue::String(number.to_string())),
            _ => Ok(value.clone()),
        },
        _ => Ok(value.clone()),
    }
}

#[cfg(test)]
mod json_column_string_tests {
    use super::json_column_strings_parsed;
    use crate::generation::{ManifestColumn, ManifestTable};
    use serde_json::json;

    fn table() -> ManifestTable {
        let column = |name: &str, sql_type: &str| ManifestColumn {
            column_name: name.to_string(),
            field_name: name.to_string(),
            sql_type: sql_type.to_string(),
            ..ManifestColumn::default()
        };
        let mut sealed = column("sealed", "JSONB");
        sealed.encrypted = true;
        ManifestTable {
            columns: vec![column("doc", "JSONB"), column("note", "TEXT"), sealed],
            ..ManifestTable::default()
        }
    }

    #[test]
    fn json_text_becomes_the_document_it_encodes() {
        for (text, document) in [
            ("{\"a\":1}", json!({"a": 1})),
            ("[1,2]", json!([1, 2])),
            ("7", json!(7)),
            ("true", json!(true)),
            ("\"x\"", json!("x")),
            ("\"\"", json!("")),
            (" {} ", json!({})),
        ] {
            let parsed = json_column_strings_parsed(&table(), &json!({"doc": text})).unwrap();
            assert_eq!(parsed, json!({"doc": document}), "{text}");
        }
    }

    #[test]
    fn text_that_is_not_a_document_is_refused_by_column() {
        for text in ["", "x", "secret-value", "{", "null", " null "] {
            let status = json_column_strings_parsed(&table(), &json!({"doc": text})).unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{text:?}");
            assert!(status.message().contains("'doc'"), "{}", status.message());
            assert!(!status.message().contains("secret-value"));
        }
    }

    #[test]
    fn other_values_and_other_columns_are_untouched() {
        let record = json!({
            "doc": {"a": null},
            "note": "null",
            "sealed": "plain text",
            "unknown": "x",
        });
        assert_eq!(
            json_column_strings_parsed(&table(), &record).unwrap(),
            record
        );
        let cleared = json!({"doc": null});
        assert_eq!(
            json_column_strings_parsed(&table(), &cleared).unwrap(),
            cleared
        );
    }
}

pub(crate) fn is_encrypted_column(column: &ManifestColumn) -> bool {
    column.encrypted || column.security.is_encrypted
}

pub(crate) fn declared_materialized_view<'a>(
    manifest: &'a CatalogManifest,
    schema: &str,
    name: &str,
) -> Option<&'a ManifestMaterializedView> {
    manifest
        .tables
        .iter()
        .flat_map(|table| table.materialized_views.iter())
        .find(|view| view.schema == schema && view.name == name)
}

pub(crate) fn store_option(store: &ManifestStore, key: &str) -> String {
    store
        .options
        .iter()
        .find(|option| option.key == key)
        .map(|option| option.value.clone())
        .unwrap_or_default()
}

pub(crate) fn store_option_i32(store: &ManifestStore, key: &str) -> i32 {
    store_option(store, key).parse().unwrap_or_default()
}

// ── SQL / identifier helpers ──────────────────────────────────────────────────

pub(crate) fn normalize_sql(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Quote an identifier for use in SQL as a double-quoted identifier.
/// Delegates to the canonical implementation in `generation::sql::qi`.
pub(crate) fn qi_runtime(value: &str) -> String {
    crate::generation::sql::qi(value)
}

// ── Generic-dispatch JSON request helpers ───────────────────────────────────────
// Shared by the runtime God-impl and per-backend executors (e.g. Qdrant).

pub(crate) fn json_required_str<'a>(
    value: &'a JsonValue,
    key: &str,
) -> Result<&'a str, tonic::Status> {
    value
        .get(key)
        .and_then(JsonValue::as_str)
        .filter(|raw| !raw.trim().is_empty())
        .ok_or_else(|| {
            executor_utils_invalid_field(
                key,
                "must be a non-empty string",
                format!("{key} is required"),
            )
        })
}

pub(crate) fn json_required_f32_vec(
    value: &JsonValue,
    key: &str,
) -> Result<Vec<f32>, tonic::Status> {
    let values = value
        .get(key)
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            executor_utils_invalid_field(key, "must be an array", format!("{key} must be an array"))
        })?;
    if values.is_empty() {
        return Err(executor_utils_invalid_field(
            key,
            "must not be empty",
            format!("{key} must not be empty"),
        ));
    }
    values
        .iter()
        .map(|value| {
            value.as_f64().map(|number| number as f32).ok_or_else(|| {
                executor_utils_invalid_field(
                    key,
                    "must contain only numbers",
                    format!("{key} must contain only numbers"),
                )
            })
        })
        .collect()
}

pub(crate) fn json_i32(value: &JsonValue, key: &str) -> Option<i32> {
    value
        .get(key)
        .and_then(JsonValue::as_i64)
        .and_then(|number| i32::try_from(number).ok())
}

pub(crate) fn json_bool(value: &JsonValue, key: &str) -> Option<bool> {
    value.get(key).and_then(JsonValue::as_bool)
}

/// Decode inline object bytes from a generic-dispatch request body
/// (`data_base64`/`content_base64` or `data_text`/`content_text`).
pub(crate) fn object_bytes_from_json(value: &JsonValue) -> Result<Vec<u8>, tonic::Status> {
    if let Some(base64_value) = value
        .get("data_base64")
        .or_else(|| value.get("content_base64"))
        .and_then(JsonValue::as_str)
    {
        // D.5: through the accel layer (scalar today; SIMD swap-in point for D.6).
        return crate::runtime::accel::base64_decode(base64_value).map_err(|err| {
            executor_utils_invalid_field(
                "data_base64",
                "must be valid base64 object bytes",
                format!("invalid object base64: {err}"),
            )
        });
    }
    if let Some(text) = value
        .get("data_text")
        .or_else(|| value.get("content_text"))
        .and_then(JsonValue::as_str)
    {
        return Ok(text.as_bytes().to_vec());
    }
    Err(executor_utils_invalid_field(
        "object_bytes",
        "data_base64, content_base64, data_text, or content_text is required",
        "object bytes are required as data_base64, content_base64, data_text, or content_text",
    ))
}

#[cfg(test)]
pub(crate) fn validate_identifier(value: &str, label: &str) -> Result<(), tonic::Status> {
    if value.is_empty()
        || !value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || value.starts_with(|ch: char| ch.is_ascii_digit())
    {
        return Err(executor_utils_invalid_field(
            label,
            "must be a valid SQL identifier",
            format!("{label} '{value}' is not a valid SQL identifier"),
        ));
    }
    Ok(())
}

// ── Environment helpers ───────────────────────────────────────────────────────

pub(crate) fn env_first(keys: &[&str]) -> Option<String> {
    // Trim the returned value (not just the emptiness check): a trailing CRLF `\r`
    // from a CRLF-encoded `.env` survives `env::var` and, e.g., poisons an HTTP
    // header value (Qdrant `api-key`) as an opaque reqwest "builder error". Trim
    // once here so every backend DSN/key/token consumer is clean.
    keys.iter().find_map(|key| {
        env::var(key)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })
}

/// Fill a fresh 32-byte key/secret from the OS CSPRNG. Cleaner than the
/// concatenated-`Uuid::new_v4()` idiom (which fixes the version/variant nibbles);
/// used for vault DEKs, nonces, and dynamic passwords. Panics only if the OS RNG
/// is unavailable — the same failure mode `uuid`'s getrandom-backed v4 has.
pub(crate) fn random_32_bytes() -> [u8; 32] {
    let mut buf = [0u8; 32];
    getrandom::getrandom(&mut buf).expect("OS CSPRNG unavailable");
    buf
}

/// Fill `n` bytes from the OS CSPRNG (e.g. a 12-byte AEAD nonce).
pub(crate) fn random_bytes(n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    getrandom::getrandom(&mut buf).expect("OS CSPRNG unavailable");
    buf
}

/// Constant-time byte-slice equality (no early-exit timing leak). A length
/// mismatch returns false. Shared so MAC/secret comparisons don't each hand-roll
/// their own (the `security.rs`/`authn` string variants exist for `&str`).
pub(crate) fn constant_time_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn env_identifier(key: &str, fallback: &str) -> String {
    env::var(key)
        .ok()
        .filter(|value| is_identifier(value))
        .unwrap_or_else(|| fallback.to_string())
}

pub(crate) fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

/// Parse a duration: a bare number of seconds or a number with an
/// `s`/`m`/`h`/`d` suffix (`30d`, `12h`). Zero, negative or malformed values
/// are rejected.
pub(crate) fn parse_ttl_secs(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let (digits, unit) = match raw.char_indices().last() {
        Some((index, c)) if c.is_ascii_alphabetic() => (&raw[..index], c.to_ascii_lowercase()),
        _ => (raw, 's'),
    };
    let value: u64 = digits.trim().parse().ok().filter(|v| *v > 0)?;
    let scale = match unit {
        's' => 1,
        'm' => 60,
        'h' => 60 * 60,
        'd' => 24 * 60 * 60,
        _ => return None,
    };
    value.checked_mul(scale)
}

pub(crate) fn env_u32(key: &str) -> Option<u32> {
    env::var(key).ok()?.parse().ok()
}

pub(crate) fn env_i32(key: &str) -> Option<i32> {
    env::var(key).ok()?.parse().ok()
}

// ── Generic-dispatch SQL request helpers ────────────────────────────────────────
// Shared by the SQL/CQL generic-dispatch executors (mysql, sqlite, mssql,
// cassandra). The dispatch JSON shape is `{"sql":"…","params":[…]}` (the
// `parameters` key is accepted as an alias). Pulled out of the per-backend
// modules so the byte-identical parser lives in exactly one place.

/// Parse `{"sql":"…","params":[…]}` (or `"parameters"`) out of a generic
/// dispatch request. Returns the SQL string plus the positional parameter
/// array (defaulting to empty when absent).
pub(crate) fn parse_sql_dispatch(
    request_json: &str,
) -> Result<(String, Vec<JsonValue>), tonic::Status> {
    let value: JsonValue = serde_json::from_str(request_json).map_err(|e| {
        executor_utils_invalid_field(
            "request_json",
            "must be valid dispatch JSON",
            format!("invalid dispatch JSON: {e}"),
        )
    })?;
    let sql = value
        .get("sql")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            executor_utils_invalid_field(
                "sql",
                "dispatch request must include sql",
                "missing `sql` in dispatch request",
            )
        })?
        .to_string();
    let params = value
        .get("params")
        .or_else(|| value.get("parameters"))
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    Ok((sql, params))
}

/// Encode a binary cell as the `base64:<STANDARD>` JSON string the SQL
/// executors (mysql / sqlite / mssql) emit for `BLOB`/`VARBINARY` columns.
#[cfg(any(feature = "mysql", feature = "sqlite", feature = "mssql"))]
pub(crate) fn base64_cell(bytes: &[u8]) -> JsonValue {
    // D.5: through the accel layer (scalar today; SIMD swap-in point for D.6).
    JsonValue::String(format!(
        "base64:{}",
        crate::runtime::accel::base64_encode(bytes)
    ))
}

/// Render a generic `sqlx::Row` into a JSON object. Each column becomes a
/// key; values are coerced by probing `i64 → f64 → bool → String → Vec<u8>`
/// (bytes → `base64:` string) and falling back to JSON null. Shared by the
/// mysql + sqlite executors, whose row converters were byte-identical save
/// for the concrete `Row` type.
#[cfg(any(feature = "mysql", feature = "sqlite"))]
pub(crate) fn sqlx_row_to_json<R>(row: &R) -> JsonValue
where
    R: sqlx::Row,
    usize: sqlx::ColumnIndex<R>,
    for<'a> i64: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> f64: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> bool: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> String: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> Vec<u8>: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    // W3: temporal probes for MySQL DATETIME/TIMESTAMP/DATE (the concrete mysql +
    // sqlite callers both satisfy these via sqlx's `chrono` feature).
    for<'a> chrono::DateTime<chrono::Utc>: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> chrono::NaiveDateTime: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> chrono::NaiveDate: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
{
    // `Column` is needed for `col.name()`; `Row`'s methods (`columns`,
    // `try_get`) are callable directly on the `R: sqlx::Row`-bounded param
    // without importing the trait into scope.
    use sqlx::Column as _;
    let mut obj = serde_json::Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        let name = col.name().to_string();
        // Try common types in order; fall back to NULL.
        let value: JsonValue = if let Ok(v) = row.try_get::<Option<i64>, _>(i) {
            v.map(JsonValue::from).unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<f64>, _>(i) {
            v.map(JsonValue::from).unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<bool>, _>(i) {
            v.map(JsonValue::from).unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<chrono::NaiveDateTime>, _>(i) {
            // W3: MySQL native TIMESTAMP/DATETIME/DATE decode as chrono types, NOT
            // String — without these branches every temporal column read back NULL
            // (silent data loss). Probe temporals before String (a real VARCHAR
            // fails the chrono decode and falls through).
            //
            // NaiveDateTime is probed BEFORE DateTime<Utc>: MySQL DATETIME is
            // zone-LESS, but sqlx will happily decode it as DateTime<Utc>, which
            // stamped a `+00:00` offset onto a value that never carried one —
            // inventing a timezone the column does not have. Naive first keeps
            // DATETIME exact to the microsecond; a genuinely zone-aware value
            // still renders as an RFC3339 datetime string via the branch below.
            v.map(|dt| JsonValue::String(dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()))
                .unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(i) {
            v.map(|dt| JsonValue::String(crate::runtime::core::canonical_timestamp_text(&dt)))
                .unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<chrono::NaiveDate>, _>(i) {
            v.map(|d| JsonValue::String(d.format("%Y-%m-%d").to_string()))
                .unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<String>, _>(i) {
            v.map(JsonValue::from).unwrap_or(JsonValue::Null)
        } else if let Ok(v) = row.try_get::<Option<Vec<u8>>, _>(i) {
            v.map(|bytes| base64_cell(&bytes))
                .unwrap_or(JsonValue::Null)
        } else {
            JsonValue::Null
        };
        obj.insert(name, value);
    }
    JsonValue::Object(obj)
}

/// Bind a slice of JSON values as positional parameters onto an `sqlx`
/// query. Numbers go to i64/f64, strings/bool/null map directly, and
/// objects/arrays serialise to JSON-text so the driver stores them in a
/// JSON column. Shared by the mysql + sqlite executors.
#[cfg(any(feature = "mysql", feature = "sqlite"))]
pub(crate) fn bind_json_params<'q, DB>(
    mut q: sqlx::query::Query<'q, DB, <DB as sqlx::Database>::Arguments<'q>>,
    params: &'q [JsonValue],
) -> sqlx::query::Query<'q, DB, <DB as sqlx::Database>::Arguments<'q>>
where
    DB: sqlx::Database,
    for<'a> Option<i64>: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    for<'a> i64: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    for<'a> f64: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    for<'a> bool: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    for<'a> String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    for p in params {
        q = match p {
            JsonValue::Null => q.bind(Option::<i64>::None),
            JsonValue::Bool(b) => q.bind(*b),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    q.bind(i)
                } else if let Some(f) = n.as_f64() {
                    q.bind(f)
                } else {
                    q.bind(n.to_string())
                }
            }
            JsonValue::String(s) => q.bind(s.clone()),
            other => q.bind(other.to_string()),
        };
    }
    q
}

/// Apply a batch of context SET / INSERT statements (rendered by
/// `render_sql_session_settings`) on an open `sqlx` transaction. Shared by
/// the mysql + sqlite session-context application paths, which differed only
/// in the connection type and the error-message prefix.
#[cfg(any(feature = "mysql", feature = "sqlite"))]
pub(crate) async fn apply_context_statements<'c, DB>(
    tx: &mut sqlx::Transaction<'c, DB>,
    statements: &[String],
    error_prefix: &str,
) -> Result<(), tonic::Status>
where
    DB: sqlx::Database,
    for<'e> &'e mut <DB as sqlx::Database>::Connection: sqlx::Executor<'e, Database = DB>,
    for<'q> <DB as sqlx::Database>::Arguments<'q>: sqlx::IntoArguments<'q, DB>,
{
    for stmt in statements {
        sqlx::query(stmt).execute(&mut **tx).await.map_err(|err| {
            internal_status("database", error_prefix, format!("{error_prefix}: {err}"))
        })?;
    }
    Ok(())
}

// ── Object-store dispatch helper ─────────────────────────────────────────────
// Shared by the GCS + Azure-Blob executors, whose `parse_dispatch` differed
// only in which field name is primary and the missing-field error label.

/// Parse an object-store dispatch request of the shape
/// `{"op":"…","<bucket>":"…","<key>":"…","content_type":"…"}`. The
/// `bucket_keys` / `object_keys` slices list the accepted field aliases in
/// priority order (e.g. `["bucket","container"]`). `bucket_label` names the
/// bucket field in the missing-field error. Returns
/// `(op, bucket, object, content_type)`.
#[cfg(any(feature = "gcs", feature = "azureblob"))]
pub(crate) fn parse_object_dispatch(
    req: &str,
    bucket_keys: &[&str],
    object_keys: &[&str],
    bucket_label: &str,
) -> Result<(String, String, String, Option<String>), tonic::Status> {
    let v: JsonValue = serde_json::from_str(req).map_err(|e| {
        executor_utils_invalid_field(
            "request_json",
            "must be valid dispatch JSON",
            format!("invalid dispatch JSON: {e}"),
        )
    })?;
    let op = v
        .get("op")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| executor_utils_invalid_field("op", "operation is required", "missing `op`"))?
        .to_string();
    let bucket = bucket_keys
        .iter()
        .find_map(|key| v.get(*key).and_then(JsonValue::as_str))
        .ok_or_else(|| {
            executor_utils_invalid_field(
                bucket_label,
                "bucket/container field is required",
                format!("missing `{bucket_label}`"),
            )
        })?
        .to_string();
    let object = object_keys
        .iter()
        .find_map(|key| v.get(*key).and_then(JsonValue::as_str))
        .unwrap_or("")
        .to_string();
    let content_type = v
        .get("content_type")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    Ok((op, bucket, object, content_type))
}

// ── REST dispatch + HTTP-status helpers ──────────────────────────────────────
// Shared by the REST-backed executors (pinecone, weaviate, elasticsearch).

/// Parse a REST dispatch request of the shape
/// `{"path":"…","method":"…","body":{…}}`. `method` defaults to `POST` and
/// `body` defaults to JSON null. Byte-identical across pinecone + weaviate +
/// elasticsearch.
#[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
pub(crate) fn parse_rest_dispatch(
    req: &str,
) -> Result<(reqwest::Method, String, JsonValue), tonic::Status> {
    let mut v: JsonValue = serde_json::from_str(req).map_err(|e| {
        executor_utils_invalid_field(
            "request_json",
            "must be valid dispatch JSON",
            format!("invalid dispatch JSON: {e}"),
        )
    })?;
    let path = v
        .get("path")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| executor_utils_invalid_field("path", "path is required", "missing `path`"))?
        .to_string();
    let method = v
        .get("method")
        .and_then(JsonValue::as_str)
        .unwrap_or("POST")
        .parse::<reqwest::Method>()
        .map_err(|e| {
            executor_utils_invalid_field(
                "method",
                "must be a valid HTTP method",
                format!("bad method: {e}"),
            )
        })?;
    // D.3: move the (possibly large, nested) body out via `Value::take` instead of
    // deep-cloning it. `path`/`method` are already extracted, so replacing `body`
    // with Null is harmless; the returned body is byte-for-byte the same value.
    let body = v
        .get_mut("body")
        .map(JsonValue::take)
        .unwrap_or(JsonValue::Null);
    Ok((method, path, body))
}

/// Map an unsuccessful HTTP status + (already-extracted) detail message to a
/// typed `tonic::Status`, tagging the message with `backend`. This is the
/// shared mapping for the REST backends (pinecone, weaviate, elasticsearch).
/// The caller supplies the human-readable `detail` (truncated body, or a parsed
/// `error.reason`) so each backend keeps control of how it summarises bodies.
#[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
pub(crate) fn http_status_to_tonic(
    status: reqwest::StatusCode,
    detail: &str,
    backend: &str,
) -> tonic::Status {
    let code = status.as_u16();
    match code {
        400 | 422 => executor_utils_invalid_field(
            "request",
            "backend rejected the request as invalid",
            format!("{backend} {code}: {detail}"),
        ),
        401 | 403 => policy_status_with_code(
            tonic::Code::PermissionDenied,
            "backend_http_authz",
            format!("{}_http_{code}", backend),
            format!("{backend} {code}: {detail}"),
        ),
        404 => schema_status(
            tonic::Code::NotFound,
            backend,
            "request",
            "backend_http_not_found",
            format!("{backend} 404: {detail}"),
        ),
        409 => schema_status(
            tonic::Code::AlreadyExists,
            backend,
            "request",
            "backend_http_conflict",
            format!("{backend} 409: {detail}"),
        ),
        429 => quota_status(
            backend,
            "request",
            HTTP_RETRYABLE_BACKOFF_MS,
            format!("{backend} 429: {detail}"),
        ),
        // 5xx is a transient server-side failure: emit the typed retryable detail
        // (Unavailable, retryable=true, suggested backoff) so SDK clients retry.
        500..=599 => retryable_status(
            backend,
            "request",
            HTTP_RETRYABLE_BACKOFF_MS,
            format!("{backend} {code}: {detail}"),
        ),
        _ => internal_status(
            backend,
            format!("http_{code}"),
            format!("{backend} {code}: {detail}"),
        ),
    }
}

// ── Probe builder ─────────────────────────────────────────────────────────────

/// Build a `BackendProbe` from a backend name and a health-check result.
/// Every backend (except S3, which is special-cased to always report ok)
/// constructed its probe with this exact `match` — pulled into one place.
pub(crate) fn build_probe(
    name: &str,
    health: Result<(), String>,
) -> crate::runtime::executors::BackendProbe {
    let (ok, error) = match health {
        Ok(()) => (true, None),
        Err(err) => (false, Some(err)),
    };
    crate::runtime::executors::BackendProbe {
        backend: name.to_string(),
        instance: None,
        ok,
        error,
    }
}

// ── HTTP / Qdrant helpers ─────────────────────────────────────────────────────

#[cfg(feature = "qdrant")]
pub(crate) fn qdrant_status(status: reqwest::StatusCode) -> Result<(), tonic::Status> {
    if status.is_success() {
        Ok(())
    } else if status.is_server_error() {
        // 5xx from Qdrant is transient: typed retryable detail + backoff.
        Err(retryable_status(
            "qdrant",
            "request",
            HTTP_RETRYABLE_BACKOFF_MS,
            format!("Qdrant returned HTTP {status}"),
        ))
    } else {
        Err(schema_status(
            tonic::Code::FailedPrecondition,
            "qdrant",
            "request",
            "qdrant_http_rejected",
            format!("Qdrant returned HTTP {status}"),
        ))
    }
}

// ── Typed error detail tests (A.3) ────────────────────────────────────────────

#[cfg(test)]
mod conversion_tests {
    use super::{json_into_prost_value, json_into_struct, json_to_prost_value, json_to_struct};
    use serde_json::json;

    fn sample() -> serde_json::Value {
        json!({
            "id": "abc", "n": 42, "f": 3.5, "b": true, "nil": null,
            "tags": ["x", "y", 1, false, null],
            "nested": {"k": "v", "deep": {"arr": [1, 2.5, "z"], "flag": true}}
        })
    }

    #[test]
    fn json_into_struct_matches_borrowing_variant() {
        let v = sample();
        let borrowed = json_to_struct(&v).expect("object");
        let moved = json_into_struct(v).expect("object");
        assert_eq!(
            borrowed, moved,
            "consuming variant must yield an identical Struct"
        );
    }

    #[test]
    fn json_into_prost_value_matches_borrowing_variant() {
        let v = sample();
        let borrowed = json_to_prost_value(&v).expect("value");
        let moved = json_into_prost_value(v).expect("value");
        assert_eq!(borrowed, moved);
    }

    #[test]
    fn json_into_struct_rejects_non_object() {
        assert!(json_into_struct(json!([1, 2, 3])).is_none());
        assert!(json_into_struct(json!("scalar")).is_none());
    }
}

#[cfg(test)]
mod error_detail_tests {
    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    use super::http_status_to_tonic;
    #[cfg(feature = "qdrant")]
    use super::qdrant_status;
    use super::{
        ERROR_DETAIL_METADATA_KEY, HTTP_RETRYABLE_BACKOFF_MS, INLINE_OBJECT_LIMIT_BYTES,
        STATUS_TAG_PREFIX, backend_transport_status, capability_status, compile_error_status,
        deadline_exceeded_status, failed_precondition_fields, internal_status,
        invalid_argument_fields, json_f64, json_i64, json_required_f32_vec, json_required_str,
        object_bytes_from_json, parse_sql_dispatch, policy_status, policy_status_with_code,
        prefix_status, prost_value_to_json, quota_refusal_status, quota_status,
        referential_constraint_status, reject_oversized_object, reject_plan,
        retryable_aborted_status, retryable_status, schema_status, sqlx_error_to_status,
        status_from_store_string, status_with_error_detail, validate_identifier,
    };
    use crate::proto::{ErrorDetail, ErrorKind};
    use prost_types::Value as ProstValue;
    use serde_json::json;

    #[test]
    fn constraint_column_diagnostics_do_not_include_row_values() {
        assert_eq!(
            super::constraint_detail_column("Key (email)=(PRIVATE_VALUE) already exists."),
            Some("email".into())
        );
        assert_eq!(
            super::constraint_detail_column(
                "Key (\"parent_id\")=(PRIVATE_VALUE) is not present in table."
            ),
            Some("parent_id".into())
        );
        for detail in [
            "Key (tenant_id, email)=(PRIVATE_VALUE) already exists.",
            "Key ()=(PRIVATE_VALUE)",
            "PRIVATE_VALUE",
            "Key (bad column)=(PRIVATE_VALUE)",
        ] {
            assert_eq!(super::constraint_detail_column(detail), None);
        }
    }

    /// Decode the prost `ErrorDetail` from the binary trailer the way an SDK
    /// would, so the test proves the typed detail is recoverable end-to-end.
    fn decode_detail(status: &tonic::Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("error-detail trailer present")
            .to_bytes()
            .expect("trailer decodes to bytes");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    #[test]
    fn missing_udb_owned_table_is_not_a_catalog_schema_mismatch() {
        assert!(super::names_udb_owned_relation(
            r#"relation "udb_authn.otps" does not exist"#,
            None
        ));
        assert!(super::names_udb_owned_relation(
            r#"relation "udb_system.missing_notification_outbox" does not exist"#,
            None
        ));
        // Application tables, qualified or not, stay catalog mismatches.
        assert!(!super::names_udb_owned_relation(
            r#"relation "public.orders" does not exist"#,
            None
        ));
        assert!(!super::names_udb_owned_relation(
            r#"relation "orders" does not exist"#,
            None
        ));
        assert!(!super::names_udb_owned_relation(
            r#"column "total" of relation "orders" does not exist"#,
            Some("orders")
        ));
    }

    #[test]
    fn undefined_column_is_a_catalog_schema_mismatch_naming_the_column_and_the_fix() {
        let status = super::catalog_schema_mismatch_status(
            "42703",
            "transaction mutation failed",
            "column \"grade_band\" of relation \"lessons\" does not exist",
            None,
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let message = status.message();
        assert!(
            message.contains("column 'grade_band' of table 'lessons'"),
            "{message}"
        );
        assert!(
            message.contains("udb catalog status --project"),
            "{message}"
        );
        assert!(
            message.contains("udb catalog transition status"),
            "{message}"
        );
        assert!(message.contains("udb plan"), "{message}");
        let detail = decode_detail(&status);
        assert_eq!(detail.reason, "UDB_CATALOG_SCHEMA_MISMATCH");
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.column, "grade_band");
        assert_eq!(
            detail.missing.get("column").map(String::as_str),
            Some("grade_band")
        );
        assert_eq!(
            detail.missing.get("table").map(String::as_str),
            Some("lessons")
        );

        // `column t.x does not exist` (qualified reference) and a missing table.
        let qualified = super::catalog_schema_mismatch_status(
            "42703",
            "select",
            "column l.grade_band does not exist",
            Some("lessons"),
        );
        assert!(qualified.message().contains("column 'grade_band'"));
        let table = super::catalog_schema_mismatch_status(
            "42P01",
            "select",
            "relation \"edu.lessons\" does not exist",
            None,
        );
        assert_eq!(table.code(), tonic::Code::FailedPrecondition);
        assert!(
            table.message().contains("table 'edu.lessons'"),
            "{}",
            table.message()
        );
    }

    #[test]
    fn helper_refusals_encode_registered_reasons_and_preserve_codes_and_kinds() {
        let cases = [
            (
                capability_status("postgres", "read", "capability", "unsupported"),
                tonic::Code::FailedPrecondition,
                ErrorKind::Capability,
                "UDB_CAPABILITY_UNSUPPORTED",
            ),
            (
                super::capability_status_with_code(
                    tonic::Code::NotFound,
                    "storage",
                    "read",
                    "object",
                    "unsupported object",
                ),
                tonic::Code::NotFound,
                ErrorKind::Capability,
                "UDB_CAPABILITY_UNSUPPORTED",
            ),
            (
                super::unauthenticated_status("missing_bearer", "authenticate"),
                tonic::Code::Unauthenticated,
                ErrorKind::Policy,
                "UDB_AUTHENTICATION_FAILED",
            ),
            (
                policy_status_with_code(
                    tonic::Code::PermissionDenied,
                    "read",
                    "policy_denied",
                    "refused",
                ),
                tonic::Code::PermissionDenied,
                ErrorKind::Policy,
                "UDB_POLICY_REFUSED",
            ),
            (
                quota_status("channel", "read_fair_admission", 1_000, "wait"),
                tonic::Code::ResourceExhausted,
                ErrorKind::Quota,
                "UDB_QUOTA_EXCEEDED",
            ),
            (
                quota_refusal_status("channel", "stream_capacity", "free capacity"),
                tonic::Code::ResourceExhausted,
                ErrorKind::Quota,
                "UDB_QUOTA_EXCEEDED",
            ),
            (
                retryable_status("postgres", "read", 100, "unavailable"),
                tonic::Code::Unavailable,
                ErrorKind::Retryable,
                "UDB_BACKEND_UNAVAILABLE",
            ),
            (
                deadline_exceeded_status("postgres", "write", 100, "timed out"),
                tonic::Code::DeadlineExceeded,
                ErrorKind::Retryable,
                "UDB_DEADLINE_EXCEEDED",
            ),
            (
                retryable_aborted_status("postgres", "write", 100, "aborted"),
                tonic::Code::Aborted,
                ErrorKind::Retryable,
                "UDB_RETRY_ABORTED",
            ),
            (
                schema_status(
                    tonic::Code::NotFound,
                    "catalog",
                    "read",
                    "missing_resource",
                    "resource absent",
                ),
                tonic::Code::NotFound,
                ErrorKind::Schema,
                "UDB_SCHEMA_REFUSED",
            ),
            (
                invalid_argument_fields("invalid", [("filter", "required")]),
                tonic::Code::InvalidArgument,
                ErrorKind::Validation,
                "UDB_VALIDATION_FAILED",
            ),
            (
                failed_precondition_fields("invalid precondition", [("key", "required")]),
                tonic::Code::FailedPrecondition,
                ErrorKind::Validation,
                "UDB_VALIDATION_FAILED",
            ),
            (
                internal_status("postgres", "read", "unexpected error"),
                tonic::Code::Internal,
                ErrorKind::Internal,
                "UDB_INTERNAL_ERROR",
            ),
        ];
        for (status, code, kind, reason) in cases {
            assert_eq!(status.code(), code);
            let detail = decode_detail(&status);
            assert_eq!(detail.kind, kind as i32);
            assert_eq!(detail.reason, reason);
            assert!(!detail.fix_hint.is_empty());
            assert!(
                crate::runtime::error_reasons::ALL
                    .iter()
                    .any(|registered| registered.code == detail.reason)
            );
        }
    }

    #[test]
    fn serializer_replaces_unregistered_reasons_and_preserves_domain_diagnostics() {
        for reason in ["", "not stable", "UDB_UNREGISTERED", "udb_lowercase"] {
            let status = super::status_with_typed_detail(
                tonic::Code::ResourceExhausted,
                "budget exhausted",
                ErrorDetail {
                    kind: ErrorKind::Quota as i32,
                    backend: "channel".into(),
                    operation: "read_fair_admission".into(),
                    reason: reason.into(),
                    retryable: true,
                    retry_after_ms: 1_000,
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert_eq!(detail.reason, "UDB_QUOTA_EXCEEDED");
            assert_eq!(detail.backend, "channel");
            assert_eq!(detail.operation, "read_fair_admission");
            assert_eq!(detail.retry_after_ms, 1_000);
            assert!(detail.retryable);
        }
        let status = super::status_with_typed_detail(
            tonic::Code::FailedPrecondition,
            "row changed",
            ErrorDetail {
                kind: ErrorKind::Conflict as i32,
                reason: "UDB_CAS_CONFLICT".into(),
                constraint: "patients_pkey".into(),
                column: "revision".into(),
                correlation_id: "request-42".into(),
                missing: [("revision".into(), "42".into())].into(),
                ..Default::default()
            },
        );
        let detail = decode_detail(&status);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "row changed");
        assert_eq!(detail.kind, ErrorKind::Conflict as i32);
        assert_eq!(detail.reason, "UDB_CAS_CONFLICT");
        assert_eq!(detail.constraint, "patients_pkey");
        assert_eq!(detail.column, "revision");
        assert_eq!(detail.correlation_id, "request-42");
        assert_eq!(
            detail.missing.get("revision").map(String::as_str),
            Some("42")
        );
        assert_eq!(
            detail.fix_hint,
            crate::runtime::error_reasons::CAS_CONFLICT.fix_hint
        );
    }

    #[test]
    fn capability_status_carries_typed_detail_and_preserves_message() {
        let status = capability_status(
            "cassandra",
            "ensure_resource",
            "supports_resource_lifecycle",
            "backend 'cassandra' does not support operation 'ensure_resource'",
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        // Human-readable message is preserved verbatim (additive detail only).
        assert!(status.message().contains("does not support operation"));
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "cassandra");
        assert_eq!(detail.operation, "ensure_resource");
        assert_eq!(detail.capability_required, "supports_resource_lifecycle");
        assert!(!detail.retryable);
        assert_eq!(detail.kind, ErrorKind::Capability as i32);
    }

    #[test]
    fn policy_status_carries_typed_detail_and_preserves_message() {
        let status = policy_status(
            "webauthn_registration_policy",
            "resident_key_required",
            "WebAuthn policy denied registration",
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "WebAuthn policy denied registration");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "webauthn_registration_policy");
        assert_eq!(detail.policy_decision_id, "resident_key_required");
        assert!(detail.backend.is_empty());
        assert!(detail.capability_required.is_empty());
        assert!(detail.field_violations.is_empty());
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    #[test]
    fn policy_status_with_code_preserves_permission_denied_code() {
        let status = policy_status_with_code(
            tonic::Code::PermissionDenied,
            "backend_http_authz",
            "pinecone_http_403",
            "pinecone 403: forbidden",
        );
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), "pinecone 403: forbidden");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "backend_http_authz");
        assert_eq!(detail.policy_decision_id, "pinecone_http_403");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    #[test]
    fn http_status_to_tonic_authz_rejection_carries_policy_detail() {
        let status = http_status_to_tonic(reqwest::StatusCode::FORBIDDEN, "forbidden", "pinecone");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), "pinecone 403: forbidden");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "backend_http_authz");
        assert_eq!(detail.policy_decision_id, "pinecone_http_403");
        assert!(detail.field_violations.is_empty());
    }

    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    #[test]
    fn http_status_to_tonic_429_carries_quota_retry_after_detail() {
        let status = http_status_to_tonic(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            "rate limited",
            "pinecone",
        );
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "pinecone 429: rate limited");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Quota as i32);
        assert_eq!(detail.backend, "pinecone");
        assert_eq!(detail.operation, "request");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, HTTP_RETRYABLE_BACKOFF_MS);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn retryable_status_is_unavailable_with_backoff() {
        let status = retryable_status("postgres", "query", 250, "temporarily unavailable");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        let detail = decode_detail(&status);
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, 250);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
    }

    #[test]
    fn deadline_exceeded_status_preserves_deadline_code_with_retry_detail() {
        let status =
            deadline_exceeded_status("channel", "read channel", 500, "read channel timeout");
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(status.message(), "read channel timeout");
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "channel");
        assert_eq!(detail.operation, "read_channel");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, 500);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn a_statement_failure_summary_never_repeats_a_converted_value() {
        let decode = sqlx::Error::Decode("secret-value is not a number".into());
        assert!(!super::sqlx_error_log_summary(&decode).contains("secret-value"));
        assert_eq!(
            super::sqlx_error_log_summary(&sqlx::Error::PoolTimedOut),
            sqlx::Error::PoolTimedOut.to_string()
        );
    }

    #[test]
    fn backend_transport_status_is_typed_retryable() {
        let status = backend_transport_status("Qdrant", "collection check", "connection reset");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            status.message(),
            "Qdrant collection check failed: connection reset"
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "Qdrant");
        assert_eq!(detail.operation, "collection_check");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, HTTP_RETRYABLE_BACKOFF_MS);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
    }

    #[cfg(feature = "qdrant")]
    #[test]
    fn qdrant_client_http_rejections_carry_schema_detail() {
        let status = qdrant_status(reqwest::StatusCode::BAD_REQUEST)
            .expect_err("4xx Qdrant response should be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "Qdrant returned HTTP 400 Bad Request");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "qdrant");
        assert_eq!(detail.operation, "request");
        assert_eq!(detail.capability_required, "qdrant_http_rejected");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    #[test]
    fn retryable_aborted_status_preserves_aborted_code() {
        let status = retryable_aborted_status(
            "authz",
            "optimistic concurrency",
            0,
            "policy changed concurrently",
        );
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert_eq!(status.message(), "policy changed concurrently");
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "authz");
        assert_eq!(detail.operation, "optimistic_concurrency");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
    }

    #[test]
    fn error_detail_builder_clears_retryable_field_violations() {
        let status = status_with_error_detail(
            tonic::Code::Unavailable,
            "temporarily unavailable",
            ErrorDetail {
                backend: "postgres".to_string(),
                operation: "query".to_string(),
                capability_required: String::new(),
                retryable: true,
                retry_after_ms: 250,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Retryable as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "tenant_id".to_string(),
                    description: "required".to_string(),
                }],
                ..Default::default()
            },
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
        assert!(detail.field_violations.is_empty());
        assert_eq!(detail.backend, "postgres");
        assert_eq!(detail.operation, "query");
    }

    #[test]
    fn quota_status_is_resource_exhausted_with_backoff() {
        let status = quota_status(
            "channel",
            "admin fair admission",
            1_000,
            "admin fair queue budget exhausted; retry after 1s",
        );
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "channel");
        assert_eq!(detail.operation, "admin_fair_admission");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, 1_000);
        assert_eq!(detail.kind, ErrorKind::Quota as i32);
    }

    #[test]
    fn error_detail_builder_clears_quota_field_violations() {
        let status = status_with_error_detail(
            tonic::Code::ResourceExhausted,
            "quota exhausted",
            ErrorDetail {
                backend: "channel".to_string(),
                operation: "fair_admission".to_string(),
                capability_required: String::new(),
                retryable: true,
                retry_after_ms: 250,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Quota as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "tenant_id".to_string(),
                    description: "required".to_string(),
                }],
                ..Default::default()
            },
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Quota as i32);
        assert!(detail.field_violations.is_empty());
        assert_eq!(detail.backend, "channel");
        assert_eq!(detail.operation, "fair_admission");
    }

    #[test]
    fn error_detail_builder_clears_non_validation_field_violations() {
        let capability_status = status_with_error_detail(
            tonic::Code::FailedPrecondition,
            "unsupported operation",
            ErrorDetail {
                backend: "cassandra".to_string(),
                operation: "ensure_resource".to_string(),
                capability_required: "supports_resource_lifecycle".to_string(),
                retryable: false,
                retry_after_ms: 0,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Capability as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "sql".to_string(),
                    description: "unsupported".to_string(),
                }],
                ..Default::default()
            },
        );
        let capability_detail = decode_detail(&capability_status);
        assert_eq!(capability_detail.kind, ErrorKind::Capability as i32);
        assert!(capability_detail.field_violations.is_empty());
        assert_eq!(capability_detail.backend, "cassandra");
        assert_eq!(
            capability_detail.capability_required,
            "supports_resource_lifecycle"
        );

        let policy_status = status_with_error_detail(
            tonic::Code::PermissionDenied,
            "policy denied request",
            ErrorDetail {
                backend: String::new(),
                operation: "authorize".to_string(),
                capability_required: String::new(),
                retryable: false,
                retry_after_ms: 0,
                policy_decision_id: "decision-123".to_string(),
                correlation_id: String::new(),
                kind: ErrorKind::Policy as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "principal".to_string(),
                    description: "denied".to_string(),
                }],
                ..Default::default()
            },
        );
        let policy_detail = decode_detail(&policy_status);
        assert_eq!(policy_detail.kind, ErrorKind::Policy as i32);
        assert!(policy_detail.field_violations.is_empty());
        assert_eq!(policy_detail.operation, "authorize");
        assert_eq!(policy_detail.policy_decision_id, "decision-123");

        let schema_status = status_with_error_detail(
            tonic::Code::InvalidArgument,
            "schema compile failed",
            ErrorDetail {
                backend: "postgres".to_string(),
                operation: "compile".to_string(),
                capability_required: "operation_not_supported".to_string(),
                retryable: false,
                retry_after_ms: 0,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Schema as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "table_name".to_string(),
                    description: "bad schema".to_string(),
                }],
                ..Default::default()
            },
        );
        let schema_detail = decode_detail(&schema_status);
        assert_eq!(schema_detail.kind, ErrorKind::Schema as i32);
        assert!(schema_detail.field_violations.is_empty());
        assert_eq!(schema_detail.backend, "postgres");
        assert_eq!(schema_detail.capability_required, "operation_not_supported");

        for kind in [
            ErrorKind::Internal as i32,
            ErrorKind::Unspecified as i32,
            99,
        ] {
            let status = status_with_error_detail(
                tonic::Code::Internal,
                "internal failure",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: String::new(),
                    retryable: false,
                    retry_after_ms: 0,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: vec![crate::proto::ErrorFieldViolation {
                        field: "request".to_string(),
                        description: "not validation".to_string(),
                    }],
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert_eq!(detail.kind, kind);
            assert!(detail.field_violations.is_empty());
            assert_eq!(detail.backend, "broker");
            assert_eq!(detail.operation, "dispatch");
        }
    }

    #[test]
    fn error_detail_builder_canonicalizes_non_retryable_error_kinds() {
        for kind in [
            ErrorKind::Capability as i32,
            ErrorKind::Policy as i32,
            ErrorKind::Schema as i32,
            ErrorKind::Internal as i32,
            ErrorKind::Unspecified as i32,
            99,
        ] {
            let status = status_with_error_detail(
                tonic::Code::FailedPrecondition,
                "not retryable",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: "not_retryable".to_string(),
                    retryable: true,
                    retry_after_ms: 250,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert_eq!(detail.kind, kind);
            assert!(!detail.retryable);
            assert_eq!(detail.retry_after_ms, 0);
        }
    }

    #[test]
    fn retryable_details_never_expose_negative_backoff() {
        let unavailable = retryable_status("postgres", "query", -250, "retry now");
        let unavailable_detail = decode_detail(&unavailable);
        assert_eq!(unavailable_detail.retry_after_ms, 0);

        let aborted = retryable_aborted_status("authz", "policy update", -1, "retry now");
        let aborted_detail = decode_detail(&aborted);
        assert_eq!(aborted_detail.retry_after_ms, 0);

        let deadline = deadline_exceeded_status("channel", "read", -500, "retry now");
        let deadline_detail = decode_detail(&deadline);
        assert_eq!(deadline_detail.retry_after_ms, 0);

        let quota = quota_status("channel", "fair_admission", -1_000, "retry now");
        let quota_detail = decode_detail(&quota);
        assert_eq!(quota_detail.retry_after_ms, 0);
    }

    #[test]
    fn error_detail_builder_never_exposes_negative_backoff() {
        let status = status_with_error_detail(
            tonic::Code::Unavailable,
            "retry later",
            ErrorDetail {
                backend: "custom".to_string(),
                operation: "custom retry".to_string(),
                capability_required: String::new(),
                retryable: true,
                retry_after_ms: -750,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Retryable as i32,
                field_violations: Vec::new(),
                ..Default::default()
            },
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.retry_after_ms, 0);
    }

    #[test]
    fn error_detail_builder_canonicalizes_retryable_identity_tokens() {
        for kind in [ErrorKind::Retryable as i32, ErrorKind::Quota as i32] {
            let status = status_with_error_detail(
                tonic::Code::ResourceExhausted,
                "retry later",
                ErrorDetail {
                    backend: " fair admission ".to_string(),
                    operation: "worker queue".to_string(),
                    capability_required: String::new(),
                    retryable: true,
                    retry_after_ms: 250,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert_eq!(detail.backend, "fair_admission");
            assert_eq!(detail.operation, "worker_queue");
        }

        let status = status_with_error_detail(
            tonic::Code::ResourceExhausted,
            "retry later",
            ErrorDetail {
                backend: String::new(),
                operation: String::new(),
                capability_required: String::new(),
                retryable: true,
                retry_after_ms: 250,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Quota as i32,
                field_violations: Vec::new(),
                ..Default::default()
            },
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "backend");
        assert_eq!(detail.operation, "operation");
    }

    #[test]
    fn error_detail_builder_clears_non_retryable_backoff() {
        for kind in [
            ErrorKind::Retryable as i32,
            ErrorKind::Quota as i32,
            ErrorKind::Capability as i32,
            ErrorKind::Policy as i32,
            ErrorKind::Schema as i32,
        ] {
            let status = status_with_error_detail(
                tonic::Code::ResourceExhausted,
                "not retryable",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: String::new(),
                    retryable: false,
                    retry_after_ms: 2_500,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert!(!detail.retryable);
            assert_eq!(detail.retry_after_ms, 0);
        }
    }

    #[test]
    fn error_detail_builder_clears_non_policy_decision_ids() {
        let policy_status = status_with_error_detail(
            tonic::Code::PermissionDenied,
            "policy denied request",
            ErrorDetail {
                backend: String::new(),
                operation: "authorize".to_string(),
                capability_required: String::new(),
                retryable: false,
                retry_after_ms: 0,
                policy_decision_id: "decision-123".to_string(),
                correlation_id: String::new(),
                kind: ErrorKind::Policy as i32,
                field_violations: Vec::new(),
                ..Default::default()
            },
        );
        let policy_detail = decode_detail(&policy_status);
        assert_eq!(policy_detail.policy_decision_id, "decision-123");

        for kind in [
            ErrorKind::Validation as i32,
            ErrorKind::Retryable as i32,
            ErrorKind::Quota as i32,
            ErrorKind::Capability as i32,
            ErrorKind::Schema as i32,
            ErrorKind::Internal as i32,
            ErrorKind::Unspecified as i32,
            99,
        ] {
            let status = status_with_error_detail(
                tonic::Code::ResourceExhausted,
                "not policy",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: String::new(),
                    retryable: false,
                    retry_after_ms: 0,
                    policy_decision_id: "decision-123".to_string(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert!(detail.policy_decision_id.is_empty());
        }
    }

    #[test]
    fn error_detail_builder_clears_non_capability_required_fields() {
        for (kind, expected) in [
            (ErrorKind::Capability as i32, "native_resource_lifecycle"),
            (ErrorKind::Schema as i32, "operation_not_supported"),
        ] {
            let status = status_with_error_detail(
                tonic::Code::FailedPrecondition,
                "capability or schema",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: expected.to_string(),
                    retryable: false,
                    retry_after_ms: 0,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert_eq!(detail.capability_required, expected);
        }

        for kind in [
            ErrorKind::Validation as i32,
            ErrorKind::Retryable as i32,
            ErrorKind::Quota as i32,
            ErrorKind::Policy as i32,
            ErrorKind::Internal as i32,
            ErrorKind::Unspecified as i32,
            99,
        ] {
            let status = status_with_error_detail(
                tonic::Code::ResourceExhausted,
                "not capability",
                ErrorDetail {
                    backend: "broker".to_string(),
                    operation: "dispatch".to_string(),
                    capability_required: "native_resource_lifecycle".to_string(),
                    retryable: false,
                    retry_after_ms: 0,
                    policy_decision_id: String::new(),
                    correlation_id: String::new(),
                    kind,
                    field_violations: Vec::new(),
                    ..Default::default()
                },
            );
            let detail = decode_detail(&status);
            assert!(detail.capability_required.is_empty());
        }
    }

    #[test]
    fn error_detail_builder_canonicalizes_validation_retry_shape() {
        let status_with_field = status_with_error_detail(
            tonic::Code::InvalidArgument,
            "tenant_id is required",
            ErrorDetail {
                backend: "admission".to_string(),
                operation: "fair_queue".to_string(),
                capability_required: "quota".to_string(),
                retryable: true,
                retry_after_ms: 250,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Validation as i32,
                field_violations: vec![crate::proto::ErrorFieldViolation {
                    field: "tenant_id".to_string(),
                    description: "required".to_string(),
                }],
                ..Default::default()
            },
        );
        let detail = decode_detail(&status_with_field);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(detail.backend.is_empty());
        assert!(detail.operation.is_empty());
        assert!(detail.capability_required.is_empty());
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert_eq!(detail.field_violations[0].field, "tenant_id");

        let status_without_fields = status_with_error_detail(
            tonic::Code::InvalidArgument,
            "invalid request",
            ErrorDetail {
                backend: String::new(),
                operation: String::new(),
                capability_required: String::new(),
                retryable: false,
                retry_after_ms: 0,
                policy_decision_id: String::new(),
                correlation_id: String::new(),
                kind: ErrorKind::Validation as i32,
                field_violations: Vec::new(),
                ..Default::default()
            },
        );
        let fallback_detail = decode_detail(&status_without_fields);
        assert_eq!(fallback_detail.field_violations.len(), 1);
        assert_eq!(fallback_detail.field_violations[0].field, "field");
        assert_eq!(
            fallback_detail.field_violations[0].description,
            "invalid field"
        );
    }

    #[test]
    fn error_detail_public_strings_are_bounded_and_control_free() {
        let long_backend = "b".repeat(super::MAX_ERROR_DETAIL_STRING_BYTES + 8);
        let long_message = "m".repeat(super::MAX_ERROR_DETAIL_STRING_BYTES + 8);
        let long_description = "d".repeat(super::MAX_ERROR_DETAIL_STRING_BYTES + 8);
        let status = retryable_status(
            format!("{long_backend}\n"),
            "query\tpath",
            1,
            format!(" {long_message}\n"),
        );
        assert_eq!(status.message().len(), super::MAX_ERROR_DETAIL_STRING_BYTES);
        assert!(status.message().chars().all(|ch| !ch.is_control()));
        let detail = decode_detail(&status);
        assert_eq!(detail.backend.len(), super::MAX_ERROR_DETAIL_STRING_BYTES);
        assert!(detail.backend.chars().all(|ch| !ch.is_control()));
        assert_eq!(detail.operation, "querypath");

        let fallback_status = retryable_status("postgres", "query", 1, "\n\t");
        assert_eq!(fallback_status.message(), "error");

        let field_status = invalid_argument_fields(
            "bad request",
            [
                ("\n", "bad\rfield"),
                ("field\nname", "\t"),
                (" tenant_id ", " required "),
                ("tenant id", "not canonical"),
                ("description", long_description.as_str()),
            ],
        );
        let field_detail = decode_detail(&field_status);
        assert_eq!(field_detail.field_violations[0].field, "field");
        assert_eq!(field_detail.field_violations[0].description, "badfield");
        assert_eq!(field_detail.field_violations[1].field, "fieldname");
        assert_eq!(
            field_detail.field_violations[1].description,
            "invalid field"
        );
        assert_eq!(field_detail.field_violations[2].field, "tenant_id");
        assert_eq!(field_detail.field_violations[2].description, "required");
        assert_eq!(field_detail.field_violations[3].field, "field");
        assert_eq!(
            field_detail.field_violations[3].description,
            "not canonical"
        );
        assert_eq!(
            field_detail.field_violations[4].description.len(),
            super::MAX_ERROR_DETAIL_STRING_BYTES
        );
        assert!(
            field_detail.field_violations[4]
                .description
                .chars()
                .all(|ch| !ch.is_control())
        );
    }

    #[test]
    fn quota_refusal_status_is_resource_exhausted_without_retry() {
        let status = quota_refusal_status(
            "storage",
            "tenant_storage_quota",
            "tenant storage quota exceeded",
        );
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let detail = decode_detail(&status);
        assert_eq!(detail.backend, "storage");
        assert_eq!(detail.operation, "tenant_storage_quota");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert_eq!(detail.kind, ErrorKind::Quota as i32);
    }

    #[test]
    fn reject_oversized_object_carries_typed_quota_detail() {
        let status =
            reject_oversized_object(INLINE_OBJECT_LIMIT_BYTES + 1).expect_err("oversized object");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Quota as i32);
        assert_eq!(detail.backend, "object");
        assert_eq!(detail.operation, "inline_object_size");
        assert!(!detail.retryable);
    }

    #[test]
    fn invalid_argument_fields_carries_structured_field_violations() {
        let status = invalid_argument_fields(
            "tenant_id is required",
            [("tenant_id", "must be a non-empty tenant id")],
        );
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "tenant_id is required");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, "tenant_id");
        assert_eq!(
            detail.field_violations[0].description,
            "must be a non-empty tenant id"
        );
    }

    #[test]
    fn failed_precondition_fields_carries_validation_detail_without_changing_code() {
        let status = failed_precondition_fields(
            "uploaded object etag does not match",
            [("etag", "must match the uploaded object's store ETag")],
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "uploaded object etag does not match");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, "etag");
        assert_eq!(
            detail.field_violations[0].description,
            "must match the uploaded object's store ETag"
        );
    }

    #[test]
    fn prefix_status_preserves_typed_error_detail_metadata() {
        let status = invalid_argument_fields(
            "tenant_id is required",
            [("tenant_id", "must be a non-empty tenant id")],
        );
        let prefixed = prefix_status("create user failed", status);
        assert_eq!(prefixed.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            prefixed.message(),
            "create user failed: tenant_id is required"
        );
        let detail = decode_detail(&prefixed);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, "tenant_id");
        assert_eq!(
            detail.field_violations[0].description,
            "must be a non-empty tenant id"
        );
    }

    fn assert_single_field_violation(status: &tonic::Status, field: &str, description: &str) {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, field);
        assert_eq!(detail.field_violations[0].description, description);
    }

    #[test]
    fn shared_json_validation_helpers_carry_field_violations() {
        assert_single_field_violation(
            &json_i64(&json!("abc")).expect_err("invalid integer"),
            "value",
            "must be an integer or integer string",
        );
        assert_single_field_violation(
            &json_f64(&json!("abc")).expect_err("invalid number"),
            "value",
            "must be a number or numeric string",
        );
        assert_single_field_violation(
            &json_required_str(&json!({}), "collection").expect_err("missing string"),
            "collection",
            "must be a non-empty string",
        );
        assert_single_field_violation(
            &json_required_f32_vec(&json!({"vector": []}), "vector").expect_err("empty vector"),
            "vector",
            "must not be empty",
        );
        assert_single_field_violation(
            &json_required_f32_vec(&json!({"vector": ["nan"]}), "vector")
                .expect_err("non-numeric vector"),
            "vector",
            "must contain only numbers",
        );
    }

    #[test]
    fn protobuf_numbers_recover_only_safe_integer_semantics() {
        use prost_types::value::Kind;

        let value = |number| ProstValue {
            kind: Some(Kind::NumberValue(number)),
        };

        assert_eq!(prost_value_to_json(&value(0.0)), json!(0));
        assert_eq!(
            prost_value_to_json(&value(9_007_199_254_740_991.0)),
            json!(9_007_199_254_740_991_i64)
        );
        assert_eq!(prost_value_to_json(&value(1.5)), json!(1.5));
        assert!(
            prost_value_to_json(&value(9_007_199_254_740_992.0))
                .as_i64()
                .is_none(),
            "an unsafe f64 must not be reinterpreted as an exact integer"
        );
    }

    #[test]
    fn shared_dispatch_validation_helpers_carry_field_violations() {
        assert_single_field_violation(
            &object_bytes_from_json(&json!({"data_base64": "!"}))
                .expect_err("invalid object base64"),
            "data_base64",
            "must be valid base64 object bytes",
        );
        assert_single_field_violation(
            &object_bytes_from_json(&json!({})).expect_err("missing object bytes"),
            "object_bytes",
            "data_base64, content_base64, data_text, or content_text is required",
        );
        assert_single_field_violation(
            &validate_identifier("1bad", "schema").expect_err("invalid identifier"),
            "schema",
            "must be a valid SQL identifier",
        );
        assert_single_field_violation(
            &parse_sql_dispatch("{").expect_err("invalid dispatch json"),
            "request_json",
            "must be valid dispatch JSON",
        );
        assert_single_field_violation(
            &parse_sql_dispatch(r#"{"params":[]}"#).expect_err("missing sql"),
            "sql",
            "dispatch request must include sql",
        );
        assert_single_field_violation(
            &reject_plan(&["missing field".to_string()]).expect_err("plan errors"),
            "plan",
            "planner validation errors must be resolved",
        );
    }

    /// A shared-table write refusal from the planner (batch items, transaction
    /// mutations) is PermissionDenied with the `shared_table_write_denied`
    /// reason, matching the single-message verbs; other plan errors stay
    /// InvalidArgument.
    #[test]
    fn reject_plan_maps_shared_table_write_refusal_to_permission_denied() {
        let mut table = crate::generation::ManifestTable {
            schema: "ref".to_string(),
            table: "countries".to_string(),
            ..Default::default()
        };
        table.table_security.tenant_isolation_mode = "global".to_string();
        let tenant = crate::broker::RequestContext {
            tenant_id: "acme".to_string(),
            ..crate::broker::RequestContext::default()
        };
        let marker = crate::broker::RequestContext {
            tenant_id: crate::broker::SHARED_TENANT_MARKER.to_string(),
            ..crate::broker::RequestContext::default()
        };
        for refusal in [
            crate::broker::global_table_write_error(&tenant, &table)
                .expect("a tenant may not write a shared table"),
            crate::broker::global_table_write_error(
                &marker,
                &crate::generation::ManifestTable::default(),
            )
            .expect("the shared marker never writes"),
        ] {
            let status =
                reject_plan(&["missing field".to_string(), refusal.clone()]).expect_err("refusal");
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{refusal}");
            let detail = decode_detail(&status);
            assert_eq!(detail.kind, ErrorKind::Policy as i32);
            assert_eq!(detail.policy_decision_id, "shared_table_write_denied");
            assert!(status.message().contains(&refusal));
        }
        let other = reject_plan(&["permission denied: something else".to_string()])
            .expect_err("plan errors");
        assert_eq!(other.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn compile_error_status_carries_code_as_schema_kind() {
        let status = compile_error_status(
            "mssql",
            "mutate",
            "operation_not_supported",
            "compile failed",
        );
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let detail = decode_detail(&status);
        assert_eq!(detail.capability_required, "operation_not_supported");
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert!(!detail.retryable);
    }

    #[test]
    fn schema_status_carries_schema_kind_without_changing_code() {
        let status = schema_status(
            tonic::Code::FailedPrecondition,
            "catalog",
            "LookupMessageSchema",
            "catalog_version_incompatible",
            "client catalog version is incompatible",
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "client catalog version is incompatible");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "catalog");
        assert_eq!(detail.operation, "LookupMessageSchema");
        assert_eq!(detail.capability_required, "catalog_version_incompatible");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn internal_status_carries_internal_kind_with_identity() {
        let status = internal_status("pinecone", "http_418", "pinecone 418: teapot");
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "pinecone 418: teapot");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "pinecone");
        assert_eq!(detail.operation, "http_418");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
        assert!(detail.policy_decision_id.is_empty());
        assert!(detail.capability_required.is_empty());
    }

    #[test]
    fn sqlx_transient_transport_error_maps_to_retryable_unavailable() {
        // Pool/connection loss is an infrastructure outage, not a logic error, so
        // it must be a retryable UNAVAILABLE — an outage can never masquerade as a
        // bad credential or a server bug (UDB-DB-READINESS-001).
        // Callers pass a snake_case operation token, matching every real call site.
        for err in [sqlx::Error::PoolClosed, sqlx::Error::PoolTimedOut] {
            let status = sqlx_error_to_status("pool_acquire", &err);
            assert_eq!(status.code(), tonic::Code::Unavailable, "{err:?}");
            let detail = decode_detail(&status);
            assert_eq!(detail.kind, ErrorKind::Retryable as i32, "{err:?}");
            assert_eq!(detail.backend, "database");
            assert_eq!(detail.operation, "pool_acquire");
            assert!(detail.retryable, "{err:?}");
            assert!(detail.retry_after_ms > 0, "{err:?}");
            assert!(detail.field_violations.is_empty());
        }
    }

    // `operation` is a STABLE MACHINE TOKEN, not prose: the sanitizer collapses
    // whitespace into `_` so a consumer can switch on it. Pinned here because the
    // transient-transport path forwards its caller-supplied context straight into
    // that field, and prose there would silently become an unstable token.
    #[test]
    fn error_detail_operation_is_normalized_to_a_token() {
        let status = sqlx_error_to_status("pool acquire failed", &sqlx::Error::PoolClosed);
        assert_eq!(decode_detail(&status).operation, "pool_acquire_failed");
    }

    #[test]
    fn sqlx_non_transient_non_database_error_preserves_internal_code_with_detail() {
        // A code/schema-level non-database error (NOT a transport outage) stays a
        // non-retryable Internal so real bugs are not silently marked retryable.
        let err = sqlx::Error::ColumnNotFound("missing_col".to_string());
        let status = sqlx_error_to_status("decode row", &err);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "decode row");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "database");
        assert_eq!(detail.operation, "decode row");
        assert_eq!(
            detail.reason,
            crate::runtime::error_reasons::DECODE_FAILED.code
        );
        assert_eq!(detail.column, "missing_col");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn sqlx_decode_failure_names_column_without_stored_values() {
        for (err, column) in [
            (
                sqlx::Error::ColumnDecode {
                    index: "revision".to_string(),
                    source: "stored-private-value".into(),
                },
                "revision",
            ),
            (
                sqlx::Error::ColumnDecode {
                    index: r#""revision""#.to_string(),
                    source: "stored-private-value".into(),
                },
                "revision",
            ),
            (
                sqlx::Error::ColumnDecode {
                    index: r#""exposed\"field""#.to_string(),
                    source: "stored-private-value".into(),
                },
                "exposed\"field",
            ),
            (
                sqlx::Error::ColumnDecode {
                    index: "1".to_string(),
                    source: "stored-private-value".into(),
                },
                "1",
            ),
            (
                sqlx::Error::ColumnNotFound("literal\"field".to_string()),
                "literal\"field",
            ),
            (sqlx::Error::Decode("stored-private-value".into()), ""),
            (sqlx::Error::ColumnIndexOutOfBounds { index: 9, len: 2 }, ""),
        ] {
            let status = sqlx_error_to_status("decode_stored_row", &err);
            assert_eq!(
                status.code(),
                crate::runtime::error_reasons::DECODE_FAILED.status
            );
            assert!(!status.message().contains("stored-private-value"));
            let detail = decode_detail(&status);
            assert_eq!(
                detail.reason,
                crate::runtime::error_reasons::DECODE_FAILED.code
            );
            assert_eq!(detail.column, column);
            assert!(!detail.retryable);
            assert_eq!(detail.retry_after_ms, 0);
            assert!(!detail.fix_hint.is_empty());
        }
    }

    #[test]
    fn untagged_store_string_preserves_internal_code_with_detail() {
        let status = status_from_store_string("native store decode failed".to_string());
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "native store decode failed");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "store");
        assert_eq!(detail.operation, "string_status");
        assert!(!detail.retryable);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn unique_constraint_status_preserves_already_exists_with_schema_detail() {
        let status = schema_status(
            tonic::Code::AlreadyExists,
            "database",
            "unique_constraint",
            "unique_violation",
            "resource already exists",
        );
        assert_eq!(status.code(), tonic::Code::AlreadyExists);
        assert_eq!(status.message(), "resource already exists");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "database");
        assert_eq!(detail.operation, "unique_constraint");
        assert_eq!(detail.capability_required, "unique_violation");
        assert!(!detail.retryable);
    }

    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    #[test]
    fn http_status_to_tonic_conflict_carries_schema_detail() {
        let status = http_status_to_tonic(reqwest::StatusCode::CONFLICT, "exists", "pinecone");
        assert_eq!(status.code(), tonic::Code::AlreadyExists);
        assert_eq!(status.message(), "pinecone 409: exists");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "pinecone");
        assert_eq!(detail.operation, "request");
        assert_eq!(detail.capability_required, "backend_http_conflict");
    }

    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    #[test]
    fn http_status_to_tonic_not_found_carries_schema_detail() {
        let status = http_status_to_tonic(reqwest::StatusCode::NOT_FOUND, "missing", "pinecone");
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert_eq!(status.message(), "pinecone 404: missing");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "pinecone");
        assert_eq!(detail.operation, "request");
        assert_eq!(detail.capability_required, "backend_http_not_found");
    }

    #[cfg(any(feature = "pinecone", feature = "weaviate", feature = "elasticsearch"))]
    #[test]
    fn http_status_to_tonic_unexpected_status_carries_internal_detail() {
        let status = http_status_to_tonic(reqwest::StatusCode::IM_A_TEAPOT, "teapot", "pinecone");
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "pinecone 418: teapot");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "pinecone");
        assert_eq!(detail.operation, "http_418");
        assert!(!detail.retryable);
    }

    #[test]
    fn referential_constraint_status_carries_schema_detail() {
        let status = referential_constraint_status();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "operation violates a referential constraint"
        );
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "database");
        assert_eq!(detail.operation, "referential_constraint");
        assert_eq!(detail.capability_required, "foreign_key_violation");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn typed_store_envelope_preserves_complete_detail_and_rejects_corruption() {
        for reason in [
            crate::runtime::error_reasons::UNIQUE_VIOLATION,
            crate::runtime::error_reasons::NOT_NULL_VIOLATION,
            crate::runtime::error_reasons::FOREIGN_KEY_VIOLATION,
        ] {
            let original = crate::runtime::error_reasons::Refusal::new(reason, "store refused")
                .constraint("widgets_constraint")
                .column("parent_id")
                .missing("field", "parent_id")
                .into_status();
            let encoded = super::typed_status_store_string(&original, original.message());
            let restored = status_from_store_string(encoded);
            assert_eq!(restored.code(), original.code());
            assert_eq!(restored.message(), original.message());
            assert_eq!(decode_detail(&restored), decode_detail(&original));
        }
        let unavailable = retryable_status("postgres", "authn_lookup", 2_000, "reconnect");
        let restored =
            status_from_store_string(super::store_string_from_status("authn", &unavailable));
        assert_eq!(restored.code(), tonic::Code::Unavailable);
        assert_eq!(restored.message(), "authn: reconnect");
        assert_eq!(decode_detail(&restored), decode_detail(&unavailable));

        for malformed in [
            "broken",
            "@@@@:private-marker",
            "AA:private-marker",
            ":private-marker",
        ] {
            let restored = status_from_store_string(format!(
                "{STATUS_TAG_PREFIX}6:{}{malformed}",
                super::STATUS_DETAIL_TAG_PREFIX
            ));
            assert_eq!(restored.code(), tonic::Code::Internal);
            assert_eq!(restored.message(), "invalid stored error detail");
            assert_eq!(decode_detail(&restored).reason, "UDB_INTERNAL_ERROR");
            assert!(!restored.message().contains("private-marker"));
        }
        for code in [
            tonic::Code::PermissionDenied,
            tonic::Code::Aborted,
            tonic::Code::NotFound,
        ] {
            let restored = status_from_store_string(format!(
                "{STATUS_TAG_PREFIX}{}:legacy refusal",
                code as i32
            ));
            assert_eq!(restored.code(), code);
            assert_eq!(decode_detail(&restored).reason, "UDB_FAILURE");
        }
        for code in [0, -1, 99] {
            let restored =
                status_from_store_string(format!("{STATUS_TAG_PREFIX}{code}:private-marker"));
            assert_eq!(restored.code(), tonic::Code::Internal);
            assert_eq!(restored.message(), "invalid stored status code");
        }
    }

    #[test]
    fn tagged_store_invalid_argument_preserves_validation_detail() {
        let status = status_from_store_string(format!(
            "{STATUS_TAG_PREFIX}{}:required field 'email' is missing",
            tonic::Code::InvalidArgument as i32
        ));
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "required field 'email' is missing");
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, "database");
        assert!(!detail.retryable);
    }

    #[test]
    fn tagged_store_referential_constraint_preserves_schema_detail() {
        let status = status_from_store_string(format!(
            "{STATUS_TAG_PREFIX}{}:operation violates a referential constraint",
            tonic::Code::FailedPrecondition as i32
        ));
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "database");
        assert_eq!(detail.operation, "referential_constraint");
        assert_eq!(detail.capability_required, "foreign_key_violation");
    }

    #[test]
    fn tagged_store_already_exists_preserves_schema_detail() {
        let status = status_from_store_string(format!(
            "{STATUS_TAG_PREFIX}{}:resource already exists",
            tonic::Code::AlreadyExists as i32
        ));
        assert_eq!(status.code(), tonic::Code::AlreadyExists);
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "database");
        assert_eq!(detail.operation, "unique_constraint");
        assert_eq!(detail.capability_required, "unique_violation");
    }

    #[test]
    fn tagged_store_unavailable_preserves_retryable_detail() {
        let status = status_from_store_string(format!(
            "{STATUS_TAG_PREFIX}{}:backend temporarily unavailable (not primary)",
            tonic::Code::Unavailable as i32
        ));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
        assert_eq!(detail.backend, "store");
        assert_eq!(detail.operation, "tagged_status");
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, HTTP_RETRYABLE_BACKOFF_MS);
    }
}

// ── RecordBatchV2 conversion tests (A.4) ──────────────────────────────────────

#[cfg(test)]
mod record_batch_tests {
    use super::{record_batch_v2_from_json_rows, record_batch_v2_from_record_set};
    use crate::proto::{ColumnType, RecordBatchV2, RecordSet};
    use serde_json::json;

    fn col<'a>(batch: &'a RecordBatchV2, name: &str) -> &'a crate::proto::ColumnBatch {
        batch
            .columns
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("column {name} present"))
    }

    #[test]
    fn infers_typed_columns_with_nulls_bytes_and_json_fallback() {
        let rows = vec![
            json!({"id": 1, "name": "alice", "active": true, "score": 9.5,
                   "blob": "base64:aGk=", "tags": ["a","b"], "maybe": null}),
            json!({"id": 2, "name": "bob", "active": false, "score": 3.0,
                   "blob": "base64:Ynll", "tags": ["c"], "maybe": 7}),
        ];
        let batch = record_batch_v2_from_json_rows(&rows, "v3", "tok".into(), 2);

        assert_eq!(batch.row_count, 2);
        assert_eq!(batch.schema_version, "v3");
        assert_eq!(batch.next_page_token, "tok");
        assert_eq!(batch.total_count, 2);
        // field_order carries every key (order-independent: serde_json Map is sorted).
        let mut got = batch.field_order.clone();
        got.sort();
        assert_eq!(
            got,
            vec!["active", "blob", "id", "maybe", "name", "score", "tags"]
        );

        let id = col(&batch, "id");
        assert_eq!(id.r#type, ColumnType::Int64 as i32);
        assert_eq!(id.int64_values, vec![1, 2]);
        assert_eq!(id.nulls, vec![false, false]);

        assert_eq!(col(&batch, "name").r#type, ColumnType::String as i32);
        assert_eq!(col(&batch, "name").string_values, vec!["alice", "bob"]);

        assert_eq!(col(&batch, "active").r#type, ColumnType::Bool as i32);
        assert_eq!(col(&batch, "active").bool_values, vec![true, false]);

        assert_eq!(col(&batch, "score").r#type, ColumnType::Double as i32);
        assert_eq!(col(&batch, "score").double_values, vec![9.5, 3.0]);

        // bytes detected via the `base64:` cell prefix and decoded.
        let blob = col(&batch, "blob");
        assert_eq!(blob.r#type, ColumnType::Bytes as i32);
        assert_eq!(blob.bytes_values, vec![b"hi".to_vec(), b"bye".to_vec()]);

        // nested arrays fall back to a JSON-encoded string column.
        let tags = col(&batch, "tags");
        assert_eq!(tags.r#type, ColumnType::Json as i32);
        assert_eq!(tags.json_values[0], "[\"a\",\"b\"]");

        // a single scalar category (int) with a NULL → Int64 + null bitmap.
        let maybe = col(&batch, "maybe");
        assert_eq!(maybe.r#type, ColumnType::Int64 as i32);
        assert_eq!(maybe.nulls, vec![true, false]);
        assert_eq!(maybe.int64_values, vec![0, 7]);
    }

    #[test]
    fn all_null_column_is_null_typed() {
        let rows = vec![json!({"x": null}), json!({"x": null})];
        let batch = record_batch_v2_from_json_rows(&rows, "", String::new(), 0);
        let x = col(&batch, "x");
        assert_eq!(x.r#type, ColumnType::Null as i32);
        assert_eq!(x.nulls, vec![true, true]);
        assert!(x.int64_values.is_empty());
    }

    #[test]
    fn mixed_scalar_kinds_fall_back_to_json() {
        let rows = vec![json!({"v": true}), json!({"v": "hello"})];
        let batch = record_batch_v2_from_json_rows(&rows, "", String::new(), 0);
        let v = col(&batch, "v");
        assert_eq!(v.r#type, ColumnType::Json as i32);
        assert_eq!(v.json_values, vec!["true", "\"hello\""]);
    }

    #[test]
    fn from_record_set_uses_records_json() {
        let blob = serde_json::to_vec(&json!({"a": 1})).unwrap();
        let set = RecordSet {
            records_json: vec![blob],
            next_page_token: "n".into(),
            ..RecordSet::default()
        };
        let batch = record_batch_v2_from_record_set(&set, "v1").expect("valid record set");
        assert_eq!(batch.row_count, 1);
        assert_eq!(
            batch.total_count, 1,
            "the batch's page length is the record count"
        );
        assert_eq!(batch.next_page_token, "n");
        assert_eq!(col(&batch, "a").int64_values, vec![1]);
    }

    /// A.5 — compile-time proof that the selected bytes fields are generated as
    /// `bytes::Bytes` (not `Vec<u8>`). Fails to compile if the build.rs
    /// `.bytes([...])` config regresses.
    #[test]
    fn selected_proto_bytes_fields_are_bytes_type() {
        let chunk = crate::proto::Chunk::default();
        let _: bytes::Bytes = chunk.data;
        let row = crate::proto::ProjectionDriftDivergentRow::default();
        let _: bytes::Bytes = row.row_key_json;
    }

    /// A.7 — the V2 columnar frames must carry exactly the same logical values
    /// as the V1 `RecordSet`, and must NOT resurrect any field the V1 serializer
    /// masked out. Because the converter reads the already-masked `records_json`,
    /// a field masked away (absent from the blob) can never appear in V2.
    #[test]
    fn v2_batch_matches_v1_rows_and_inherits_masking() {
        // The V1 serializer masked "ssn" out, so it is absent from the blob.
        let blob = serde_json::to_vec(&json!({"id": 1, "email": "a@b.com"})).unwrap();
        let set = RecordSet {
            records_json: vec![blob],
            ..RecordSet::default()
        };
        let batch = record_batch_v2_from_record_set(&set, "v9").expect("valid record set");

        let mut names: Vec<String> = batch.columns.iter().map(|c| c.name.clone()).collect();
        names.sort();
        assert_eq!(names, vec!["email", "id"], "V2 columns mirror the V1 row");
        assert!(
            !batch.field_order.contains(&"ssn".to_string()),
            "a field masked out of records_json must not leak into the V2 batch"
        );
        assert_eq!(col(&batch, "id").int64_values, vec![1]);
        assert_eq!(col(&batch, "email").string_values, vec!["a@b.com"]);
        assert_eq!(batch.schema_version, "v9");
    }

    /// A record the columnar encoder cannot parse must fail the call, not shrink
    /// the batch. Dropping it produced a SHORT batch beside a full count,
    /// which reads to a caller as a complete answer.
    #[test]
    fn v2_batch_fails_closed_on_an_unparseable_record() {
        let set = RecordSet {
            records_json: vec![
                serde_json::to_vec(&json!({"id": 1})).unwrap(),
                b"{not json".to_vec(),
            ],
            ..RecordSet::default()
        };
        let err = record_batch_v2_from_record_set(&set, "v1")
            .expect_err("an unparseable record must not be skipped");
        assert_eq!(err.code(), tonic::Code::Internal);
        assert!(
            err.message().contains("record 1"),
            "the error names the offending record: {}",
            err.message()
        );
    }
}

/// `cached_record_set` must be indistinguishable from the uncached relational
/// path (`rows_to_record_set`).
///
/// It used to rebuild populated `ProtoRow.fields` from the cached blobs, so the
/// SAME query returned a usable `rows` map on a cache hit and an empty one
/// otherwise — a client (or a test fake mimicking one) could pass consistently
/// and then read empty records in production the moment the cache missed.
#[cfg(test)]
mod cached_record_set_shape_tests {
    use super::cached_record_set;
    use prost_types::value::Kind;
    use serde_json::json;

    #[test]
    fn cached_reads_emit_the_same_shape_as_uncached_ones() {
        let blobs = vec![
            serde_json::to_vec(&json!({"id": 1, "big": 9007199254740993i64})).unwrap(),
            serde_json::to_vec(&json!({"id": 2})).unwrap(),
        ];
        let set = cached_record_set(
            blobs.clone(),
            &crate::generation::ManifestTable::default(),
            &crate::RequestContext::default(),
        );

        assert_eq!(
            set.records_json, blobs,
            "the canonical records pass through"
        );
        // One EMPTY compatibility row per record — exactly what
        // `rows_to_record_set` emits.
        assert_eq!(set.rows.len(), blobs.len());
        assert!(
            set.rows.iter().all(|row| row.fields.is_empty()),
            "a cached read must not populate `rows` when an uncached one does not"
        );
    }

    fn protected_table() -> crate::generation::ManifestTable {
        let column = |name: &str| crate::generation::ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            ..crate::generation::ManifestColumn::default()
        };
        let mut legacy = column("legacy_secret");
        legacy.encrypted = true;
        let mut encrypted = column("national_id");
        encrypted.security.is_encrypted = true;
        let mut pii = column("email");
        pii.security.is_pii = true;
        crate::generation::ManifestTable {
            columns: vec![column("id"), legacy, encrypted, pii],
            ..crate::generation::ManifestTable::default()
        }
    }

    /// A cache entry holding stored values (written for a caller with
    /// `udb:pii:read`) is masked on the way out for a caller without it, the
    /// same columns a fresh read masks: PII and both encrypted flags.
    #[test]
    fn cache_hits_mask_encrypted_and_pii_columns_like_a_fresh_read() {
        let blob = serde_json::to_vec(&json!({
            "id": 1,
            "legacy_secret": "plain-legacy",
            "national_id": "plain-national",
            "email": "a@example.test",
        }))
        .unwrap();
        let set = cached_record_set(
            vec![blob.clone()],
            &protected_table(),
            &crate::RequestContext::default(),
        );
        let record: serde_json::Value = serde_json::from_slice(&set.records_json[0]).unwrap();
        for name in ["legacy_secret", "national_id", "email"] {
            assert_eq!(
                record[name],
                json!(super::REDACTION_PLACEHOLDER),
                "{name} must be masked on a cache hit"
            );
        }
        assert_eq!(record["id"], json!(1));
        assert_eq!(
            set.redacted_fields,
            vec!["email", "legacy_secret", "national_id"]
        );

        // A caller holding `udb:pii:read` gets the stored values verbatim.
        let reader = crate::RequestContext {
            scopes: vec!["udb:pii:read".to_string()],
            ..crate::RequestContext::default()
        };
        let set = cached_record_set(vec![blob.clone()], &protected_table(), &reader);
        assert_eq!(set.records_json, vec![blob]);
        assert!(set.redacted_fields.is_empty());
    }

    /// Populating `rows` is not merely inconsistent, it is lossy: the conversion
    /// to `google.protobuf.Value` is double-only. This pins the reason the parity
    /// fix removes the population rather than adding it to the other path.
    #[test]
    fn the_compatibility_representation_cannot_hold_a_big_integer() {
        let exact = 9007199254740993i64;
        let converted = super::json_to_prost_value(&json!(exact)).expect("value");
        let Kind::NumberValue(as_double) = converted.kind.expect("kind") else {
            panic!("google.protobuf.Value has no integer kind");
        };
        assert_ne!(
            as_double as i64, exact,
            "a double cannot represent 2^53+1 — which is why records travel as JSON"
        );
    }
}

// ── merge_context scope-authority guards (01.1.1.1 / 01.1.2.1 / 01.1.3.1) ─────
//
// `merge_context` is the single authority boundary for `RequestContext.scopes`.
// Both downstream gates that 01.1.2.1 (PII unmask in `rows_to_record_set`) and
// 01.1.3.1 (the materialized-view `udb:admin` gate) protect read `context.scopes`
// AFTER this merge — so proving body scopes never survive the merge proves neither
// sink can be satisfied by caller-supplied body scopes. These tests fail if
// 01.1.1.1 is reverted (i.e. body scopes once again override metadata scopes).
#[cfg(test)]
mod merge_context_scope_authority_tests {
    use super::{
        ProtoRequestContext, RequestContext, cache_invalidation_pattern, cache_key, merge_context,
    };
    use serde_json::json;

    fn metadata_ctx(scopes: &[&str]) -> RequestContext {
        RequestContext {
            tenant_id: "tenant-a".into(),
            project_id: "proj-a".into(),
            scopes: scopes.iter().map(|s| s.to_string()).collect(),
            ..RequestContext::default()
        }
    }

    fn proto_ctx(scopes: &[&str]) -> ProtoRequestContext {
        ProtoRequestContext {
            scopes: scopes.iter().map(|s| s.to_string()).collect(),
            ..ProtoRequestContext::default()
        }
    }

    fn can_unmask_pii(context: &RequestContext) -> bool {
        context
            .scopes
            .iter()
            .any(|scope| scope == "udb:pii:read" || scope == "udb:*" || scope == "*")
    }

    #[test]
    fn body_scopes_never_override_metadata_scopes() {
        // Caller smuggles privileged scopes in the per-op proto body; the verified
        // metadata side carries none of them.
        let proto = proto_ctx(&["udb:pii:read", "udb:admin", "*"]);
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(
            merged.scopes,
            vec!["udb:read".to_string()],
            "body scopes must not reach the merged RequestContext"
        );
        // The PII-unmask predicate (rows_to_record_set) and the MV admin gate both
        // read exactly this vector, so neither can be satisfied by the body.
        assert!(!can_unmask_pii(&merged));
        assert!(!merged.scopes.iter().any(|s| s == "udb:admin" || s == "*"));
    }

    #[test]
    fn body_scopes_cannot_elevate_or_unmask_when_metadata_has_no_scopes() {
        let proto = proto_ctx(&["udb:pii:read", "udb:admin", "*"]);
        let merged = merge_context(Some(&proto), metadata_ctx(&[]));

        assert!(
            merged.scopes.is_empty(),
            "metadata scopes are authoritative even when empty"
        );
        assert!(!can_unmask_pii(&merged));
        assert!(!merged.scopes.iter().any(|scope| scope == "udb:admin"));
    }

    #[test]
    fn empty_body_scopes_inherit_metadata_scopes() {
        let proto = proto_ctx(&[]);
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read", "udb:admin"]));
        assert_eq!(
            merged.scopes,
            vec!["udb:read".to_string(), "udb:admin".to_string()]
        );
    }

    #[test]
    fn metadata_read_fence_wins_over_body_read_fence() {
        // R3.2: the read fence follows the same metadata-wins precedence as the
        // other authority/freshness fields. When the verified metadata header
        // pins a fence, a per-op proto body fence must NOT override it.
        let mut meta = metadata_ctx(&["udb:read"]);
        meta.read_fence_json = r#"{"seq":42}"#.into();
        let proto = ProtoRequestContext {
            read_fence_json: r#"{"seq":1}"#.into(),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), meta);
        assert_eq!(
            merged.read_fence_json, r#"{"seq":42}"#,
            "metadata read fence must win over a body-supplied read fence"
        );
    }

    #[test]
    fn body_read_fence_used_only_when_metadata_absent() {
        // When the transport pinned no fence, the per-op proto body fence is the
        // honored fallback (so a body-only fence is not silently dropped).
        let proto = ProtoRequestContext {
            read_fence_json: r#"{"seq":7}"#.into(),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(merged.read_fence_json, r#"{"seq":7}"#);
    }

    #[test]
    fn typed_body_read_fence_used_only_when_metadata_absent() {
        let proto = ProtoRequestContext {
            read_fence: Some(crate::proto::ReadFence {
                min_outbox_lsn: "0/9".into(),
                projection_task_ids: Vec::new(),
                max_wait_ms: 500,
            }),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(
            merged.read_fence_json,
            r#"{"min_outbox_lsn":"0/9","max_wait_ms":500}"#
        );
    }

    #[test]
    fn metadata_read_fence_wins_over_typed_body_read_fence() {
        let mut meta = metadata_ctx(&["udb:read"]);
        meta.read_fence_json = r#"{"min_outbox_lsn":"0/metadata"}"#.into();
        let proto = ProtoRequestContext {
            read_fence: Some(crate::proto::ReadFence {
                min_outbox_lsn: "0/body".into(),
                projection_task_ids: Vec::new(),
                max_wait_ms: 500,
            }),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), meta);
        assert_eq!(merged.read_fence_json, r#"{"min_outbox_lsn":"0/metadata"}"#);
    }

    #[test]
    fn legacy_body_read_fence_json_wins_over_typed_body_read_fence() {
        let proto = ProtoRequestContext {
            read_fence_json: r#"{"min_outbox_lsn":"0/legacy"}"#.into(),
            read_fence: Some(crate::proto::ReadFence {
                min_outbox_lsn: "0/typed".into(),
                projection_task_ids: Vec::new(),
                max_wait_ms: 500,
            }),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(merged.read_fence_json, r#"{"min_outbox_lsn":"0/legacy"}"#);
    }

    #[test]
    fn authorized_purpose_and_user_win_over_body_values() {
        // Authorization decided on the verified purpose/user; the body must not
        // replace them on the way to `app.current_purpose` and the audit row.
        let mut meta = metadata_ctx(&["udb:read"]);
        meta.purpose = "billing".into();
        meta.user_id = "alice".into();
        let proto = ProtoRequestContext {
            purpose: "marketing".into(),
            user_id: "mallory".into(),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), meta);
        assert_eq!(merged.purpose, "billing");
        assert_eq!(merged.user_id, "alice");
    }

    #[test]
    fn body_purpose_and_user_fill_in_only_when_verified_side_is_blank() {
        let proto = ProtoRequestContext {
            purpose: "billing".into(),
            user_id: "alice".into(),
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(merged.purpose, "billing");
        assert_eq!(merged.user_id, "alice");
    }

    #[test]
    fn typed_body_consistency_used_only_when_metadata_absent() {
        let proto = ProtoRequestContext {
            consistency_mode: 2,
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(merged.consistency, "read_your_writes");
    }

    #[test]
    fn legacy_body_consistency_string_wins_over_typed_body_consistency() {
        let proto = ProtoRequestContext {
            consistency: "eventual".into(),
            consistency_mode: 2,
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), metadata_ctx(&["udb:read"]));
        assert_eq!(merged.consistency, "eventual");
    }

    #[test]
    fn metadata_consistency_wins_over_body_consistency_fields() {
        let mut meta = metadata_ctx(&["udb:read"]);
        meta.consistency = "strong".into();
        let proto = ProtoRequestContext {
            consistency: "eventual".into(),
            consistency_mode: 2,
            ..ProtoRequestContext::default()
        };
        let merged = merge_context(Some(&proto), meta);
        assert_eq!(merged.consistency, "strong");
    }

    #[test]
    fn a_cache_entry_belongs_to_one_reader_instance_and_freshness() {
        let key = |context: &RequestContext| {
            cache_key(
                "select",
                "udb.Person",
                context,
                "chk",
                &json!({}),
                &[],
                10,
                "",
            )
        };
        let base = RequestContext {
            tenant_id: "t".to_string(),
            ..RequestContext::default()
        };
        let mut other_instance = base.clone();
        other_instance.target_instance = "replica-2".to_string();
        assert_ne!(key(&base), key(&other_instance));
        let mut other_user = base.clone();
        other_user.user_id = "u2".to_string();
        assert_ne!(key(&base), key(&other_user));
        let mut eventual = base.clone();
        eventual.consistency = "eventual".to_string();
        assert_ne!(key(&base), key(&eventual));
        let mut strong = base.clone();
        strong.consistency = "strong".to_string();
        assert_eq!(key(&base), key(&strong), "blank means strong");
    }

    #[test]
    fn cache_key_is_independent_of_body_scopes() {
        // Same request, once with hostile body scopes and once without: the cache
        // key (which folds in context.scopes) must be identical, proving body
        // scopes can neither widen access nor poison/segment the cache.
        let with_body = merge_context(
            Some(&proto_ctx(&["udb:pii:read"])),
            metadata_ctx(&["udb:read"]),
        );
        let without_body = merge_context(Some(&proto_ctx(&[])), metadata_ctx(&["udb:read"]));
        let filter = json!({"eq": {"id": 1}});
        let fields = vec!["id".to_string(), "email".to_string()];
        let key_with = cache_key(
            "select",
            "udb.Person",
            &with_body,
            "chk",
            &filter,
            &fields,
            100,
            "id:false",
        );
        let key_without = cache_key(
            "select",
            "udb.Person",
            &without_body,
            "chk",
            &filter,
            &fields,
            100,
            "id:false",
        );
        assert_eq!(
            key_with, key_without,
            "cache_key must not depend on caller-supplied body scopes"
        );
        // X-1: limit and sort ARE part of the key — differing values must not collide.
        let key_limit_1000 = cache_key(
            "select",
            "udb.Person",
            &with_body,
            "chk",
            &filter,
            &fields,
            1000,
            "id:false",
        );
        let key_sort_desc = cache_key(
            "select",
            "udb.Person",
            &with_body,
            "chk",
            &filter,
            &fields,
            100,
            "id:true",
        );
        assert_ne!(
            key_with, key_limit_1000,
            "different LIMIT must not share a cache entry"
        );
        assert_ne!(
            key_with, key_sort_desc,
            "different sort direction must not share a cache entry"
        );
        // The project is part of the key: two projects of one tenant read
        // different rows, so they must not share a cache entry.
        let mut other_project = with_body.clone();
        other_project.project_id = "project-b".to_string();
        let key_other_project = cache_key(
            "select",
            "udb.Person",
            &other_project,
            "chk",
            &filter,
            &fields,
            100,
            "id:false",
        );
        assert_ne!(
            key_with, key_other_project,
            "different projects must not share a cache entry"
        );
        // The invalidation glob (Redis `*` matches any run, `:` included) still
        // covers every project's entries.
        fn glob_matches(pattern: &str, key: &str) -> bool {
            let parts: Vec<&str> = pattern.split('*').collect();
            let mut rest = key;
            for (idx, part) in parts.iter().enumerate() {
                if idx == 0 {
                    let Some(stripped) = rest.strip_prefix(part) else {
                        return false;
                    };
                    rest = stripped;
                } else if let Some(pos) = rest.find(part) {
                    rest = &rest[pos + part.len()..];
                } else {
                    return false;
                }
            }
            parts.last().is_some_and(|last| last.is_empty()) || rest.is_empty()
        }
        let pattern = cache_invalidation_pattern("select", "udb.Person");
        assert!(glob_matches(&pattern, &key_with), "{pattern} vs {key_with}");
        assert!(
            glob_matches(&pattern, &key_other_project),
            "{pattern} vs {key_other_project}"
        );
    }
}

#[cfg(test)]
mod client_encrypted_write_tests {
    use super::validate_client_encrypted_write;
    use crate::generation::{ManifestColumn, ManifestColumnSecurity};
    use serde_json::json;

    fn columns() -> Vec<ManifestColumn> {
        vec![
            ManifestColumn {
                column_name: "ssn".to_string(),
                security: ManifestColumnSecurity {
                    is_encrypted: true,
                    ..ManifestColumnSecurity::default()
                },
                ..ManifestColumn::default()
            },
            ManifestColumn {
                column_name: "ssn_idx".to_string(),
                security: ManifestColumnSecurity {
                    is_blind_index: true,
                    ..ManifestColumnSecurity::default()
                },
                ..ManifestColumn::default()
            },
            ManifestColumn {
                column_name: "name".to_string(),
                ..ManifestColumn::default()
            },
        ]
    }

    #[test]
    fn plaintext_writes_are_admitted() {
        assert!(
            validate_client_encrypted_write(&columns(), &json!({"ssn": "123", "name": "a"}))
                .is_ok()
        );
        assert!(validate_client_encrypted_write(&columns(), &json!({"ssn_idx": null})).is_ok());
    }

    #[test]
    fn ciphertext_shaped_input_for_an_encrypted_column_is_refused() {
        let status =
            validate_client_encrypted_write(&columns(), &json!({"ssn": "udb-aead:v1:planted"}))
                .expect_err("planted ciphertext");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn caller_supplied_blind_index_is_refused() {
        let status = validate_client_encrypted_write(
            &columns(),
            &json!({"ssn": "123", "ssn_idx": "hmac-of-someone-else"}),
        )
        .expect_err("caller-chosen blind index");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn ciphertext_shaped_text_in_a_plain_column_is_not_this_checks_concern() {
        assert!(
            validate_client_encrypted_write(&columns(), &json!({"name": "udb-aead:v1:x"})).is_ok()
        );
    }

    #[test]
    fn writing_back_a_redacted_pii_value_is_refused_by_reason() {
        let mut columns = columns();
        columns.push(ManifestColumn {
            column_name: "phone".to_string(),
            security: ManifestColumnSecurity {
                is_pii: true,
                ..ManifestColumnSecurity::default()
            },
            ..ManifestColumn::default()
        });
        let status = validate_client_encrypted_write(
            &columns,
            &json!({"name": "a", "phone": super::REDACTION_PLACEHOLDER}),
        )
        .expect_err("the placeholder would erase the stored phone number");
        assert_eq!(
            crate::runtime::error_reasons::reason_of(&status).as_deref(),
            Some("UDB_REDACTED_VALUE_WRITE")
        );
        // The same text in a column that is never redacted is just text.
        assert!(
            validate_client_encrypted_write(
                &columns,
                &json!({"name": super::REDACTION_PLACEHOLDER, "phone": "+8801"})
            )
            .is_ok()
        );
    }
}
