//! The stable machine reasons a refusal carries in `ErrorDetail.reason`.
//!
//! Every reason the broker sends is declared here once, with its kind and the
//! fix hint a caller sees. `docs/error-reasons.md` is rendered from this table
//! (a test fails when the two drift), so SDKs and users branch on a documented,
//! never-renamed code instead of the message text.

use crate::proto::{ErrorDetail, ErrorFieldViolation, ErrorKind};

/// One stable refusal reason.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ErrorReason {
    /// `UDB_` + upper snake case. Never renamed once shipped.
    pub(crate) code: &'static str,
    pub(crate) kind: ErrorKind,
    /// The gRPC status code the reason travels with.
    pub(crate) status: tonic::Code,
    /// When the broker sends it.
    pub(crate) summary: &'static str,
    /// What the caller should do.
    pub(crate) fix_hint: &'static str,
}

macro_rules! reasons {
    ($($name:ident = $code:literal, $kind:ident, $status:ident, $summary:literal, $hint:literal;)*) => {
        $(
            pub(crate) const $name: ErrorReason = ErrorReason {
                code: $code,
                kind: ErrorKind::$kind,
                status: tonic::Code::$status,
                summary: $summary,
                fix_hint: $hint,
            };
        )*
        /// Every declared reason, in documentation order.
        pub(crate) const ALL: &[ErrorReason] = &[$($name),*];
    };
}

reasons! {
    CAS_CONFLICT = "UDB_CAS_CONFLICT", Conflict, FailedPrecondition,
        "A compare-and-swap precondition did not hold: the row changed since it was read.",
        "Read the row again, reapply your change to the fresh value, and retry.";
    CAS_ROW_MISSING = "UDB_CAS_ROW_MISSING", Conflict, FailedPrecondition,
        "A compare-and-swap named a row that does not exist (or is not visible to the caller).",
        "Create the row with a plain write, or check the key.";
    CAS_KEY_NOT_PK = "UDB_CAS_KEY_NOT_PK", Validation, FailedPrecondition,
        "A conditional write's filter is not an equality on every primary-key column or on every column of a declared unique key.",
        "Address the row by its full primary key or by one complete unique key; the generated clients do this from the entity's Key type.";
    REVISION_CONFLICT = "UDB_REVISION_CONFLICT", Conflict, FailedPrecondition,
        "An expected_revision did not match the row's current revision.",
        "Read the row again to get its current revision and retry.";
    IDEMPOTENCY_REUSE = "UDB_IDEMPOTENCY_REUSE", Conflict, FailedPrecondition,
        "An idempotency key was already used with different authoritative inputs; the new write was refused.",
        "Reuse a key only to retry identical inputs; use a new key for a different write.";
    NO_ROWS_AFFECTED = "UDB_NO_ROWS_AFFECTED", NotFound, NotFound,
        "require_affected was set and the write matched a different number of rows; nothing was changed.",
        "Check the filter or key; read the row first if it may have been deleted.";
    UNIQUE_VIOLATION = "UDB_UNIQUE_VIOLATION", Unique, AlreadyExists,
        "The write would duplicate a value a unique constraint covers; ErrorDetail.constraint names it.",
        "Use the existing row (read it by that unique key) or change the conflicting value.";
    NOT_NULL_VIOLATION = "UDB_NOT_NULL_VIOLATION", NotNull, InvalidArgument,
        "A NOT NULL column received no value; ErrorDetail.column names it.",
        "Send a value for the column.";
    UPSERT_INCOMPLETE_ROW = "UDB_UPSERT_INCOMPLETE_ROW", NotNull, InvalidArgument,
        "An Upsert inserts a full row, and the record left out a NOT NULL column that has no default.",
        "Send the whole row to Upsert, or use Update (the generated clients' Patch) to change only some columns of an existing row.";
    BULK_BATCH_TOO_LARGE = "UDB_BULK_BATCH_TOO_LARGE", Validation, InvalidArgument,
        "A BulkUpsert batch carried more rows than the broker's per-batch maximum (UDB_BULK_UPSERT_MAX_ROWS); nothing was written.",
        "Send smaller batches; the SDK bulk-load helpers split an iterable of rows into batches for you.";
    BULK_ROW_SHAPE_MISMATCH = "UDB_BULK_ROW_SHAPE_MISMATCH", Validation, InvalidArgument,
        "A BulkUpsert row carried a different set of fields than the batch's first row; field_violations names the row. Nothing was written.",
        "Send every row of a batch with the same fields (null for an empty value), or put rows with different fields in separate batches.";
    BULK_DUPLICATE_KEY = "UDB_BULK_DUPLICATE_KEY", Validation, InvalidArgument,
        "Two rows of one BulkUpsert batch carry the same conflict key, so the batch would write one row twice; nothing was written.",
        "Keep one row per key in a batch (the one you want stored) and send the batch again.";
    FOREIGN_KEY_VIOLATION = "UDB_FOREIGN_KEY_VIOLATION", ForeignKey, FailedPrecondition,
        "The write references a row that does not exist, or deletes a row others still reference.",
        "Create the referenced row first, or remove the references before deleting.";
    TYPE_MISMATCH = "UDB_TYPE_MISMATCH", Validation, InvalidArgument,
        "A value does not fit its column's type; ErrorDetail.column names it.",
        "Send the value in the column's wire form (see docs/wire-types.md).";
    DECODE_FAILED = "UDB_DECODE_FAILED", Internal, Internal,
        "A stored value could not be decoded into its wire form; ErrorDetail.column names it.",
        "Report this with the column's SQL type; it is a broker defect, not a request error.";
    UNSUPPORTED_FILTER_OPERATOR = "UDB_UNSUPPORTED_FILTER_OPERATOR", Validation, InvalidArgument,
        "A filter used an operator the broker does not support.",
        "Use one of $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $between, $like, $ilike, $is_null, $not_null, $not, $and, $or.";
    NULL_COMPARISON = "UDB_NULL_COMPARISON", Validation, InvalidArgument,
        "A filter compared a column with NULL using equality, which matches no row.",
        "Use {\"$is_null\": true} (or $not_null) to match missing values.";
    TENANT_MISMATCH = "UDB_TENANT_MISMATCH", Permission, PermissionDenied,
        "The request named a tenant other than the caller's verified tenant.",
        "Leave the tenant out (the broker uses the caller's tenant) or authenticate as the right tenant.";
    TABLE_NOT_TENANT_SCOPED = "UDB_TABLE_NOT_TENANT_SCOPED", Validation, InvalidArgument,
        "A filter named a tenant column on a table that has none.",
        "Drop the tenant filter for this entity; it is not tenant-scoped.";
    SCOPE_MISSING = "UDB_SCOPE_MISSING", Permission, PermissionDenied,
        "The caller lacks a scope the operation needs; ErrorDetail.missing names it.",
        "Add the scope to the service account's grant and request it when connecting.";
    DELETED_READ_SCOPE_MISSING = "UDB_DELETED_READ_SCOPE_MISSING", Permission, PermissionDenied,
        "A Select set include_deleted, and the caller lacks the deleted-row read scope; missing names it (udb:deleted:read, or udb:deleted:read:<package.Message> for one entity).",
        "Grant udb:deleted:read (or udb:deleted:read:<package.Message>, for one entity) to the service account or user that needs deleted rows, or leave include_deleted unset to read live rows only.";
    POLICY_DENIED = "UDB_POLICY_DENIED", Permission, PermissionDenied,
        "No policy rule allows this action for the caller; ErrorDetail.missing names the rule that would.",
        "Add the rule (`udb authz explain` shows the closest candidate and the attribute that failed).";
    CREDENTIAL_TYPE_NOT_ADMITTED = "UDB_CREDENTIAL_TYPE_NOT_ADMITTED", Permission, PermissionDenied,
        "The RPC's endpoint_security.allowed_credential_types does not admit the caller's credential type; missing names credential_type, allowed_credential_types and rpc.",
        "Call the RPC with an admitted credential type (a staff user's bearer for staff-only RPCs, a service bearer from Authenticate{api_key} for workload RPCs); a policy grant does not change admission.";
    REDACTED_VALUE_WRITE = "UDB_REDACTED_VALUE_WRITE", Redacted, InvalidArgument,
        "A write tried to store the redaction placeholder in a protected column, which would erase the real value.",
        "Read the row with the PII read scope before writing it back, or leave the column out of the write.";
    RATE_LIMITED = "UDB_RATE_LIMITED", RateLimited, ResourceExhausted,
        "A rate limit bucket is exhausted; ErrorDetail.missing describes the bucket and retry_after_ms when to retry.",
        "Retry after retry_after_ms, batch lookups with $in, or raise the bucket's limit.";
    UNKNOWN_MESSAGE_TYPE = "UDB_UNKNOWN_MESSAGE_TYPE", Schema, InvalidArgument,
        "The message type is not in the project's active catalog.",
        "Stage and activate a catalog that contains the entity (`udb catalog stage` / `udb catalog activate`).";
    CATALOG_SCHEMA_MISMATCH = "UDB_CATALOG_SCHEMA_MISMATCH", Schema, FailedPrecondition,
        "A statement built from the active catalog named a column or table the live database does not have; column and missing.table name it.",
        "Line the catalog and the database up: `udb catalog status --project <id>` shows the ACTIVE catalog; apply its migration (`udb catalog transition status`, `udb plan`) or activate a catalog that matches the live schema.";
    GRANT_OWNED_BY_OTHER = "UDB_GRANT_OWNED_BY_OTHER", Conflict, FailedPrecondition,
        "The service identity is already granted to another service account; a grant is never moved implicitly.",
        "Use a distinct service identity, or move the grant on purpose with `udb auth grant transfer` (or `udb identity apply --allow-transfer`).";
    ENVELOPE_VERSION_UNSUPPORTED = "UDB_ENVELOPE_VERSION_UNSUPPORTED", Schema, FailedPrecondition,
        "An event's envelope_version is missing (refused since 0.6.0), older than the current shape, or newer than the reader understands.",
        "Stamp \"envelope_version\": 2 on every envelope you build, and keep the SDK on the broker's release.";
    PASSWORD_SETUP_REQUIRED = "UDB_PASSWORD_SETUP_REQUIRED", Validation, FailedPrecondition,
        "The invited account has no user-selected password yet and cannot start a login session.",
        "Complete ResetPassword using the invitation code delivered to the account email, then log in.";
    PASSWORD_CHANGE_REQUIRED = "UDB_PASSWORD_CHANGE_REQUIRED", Validation, FailedPrecondition,
        "The account holds a temporary password an admin set; no sign-in issues a token until the user replaces it.",
        "Call CompleteRequiredPasswordChange with the temporary password and a new password of your own, then log in with the new password.";
    CAPABILITY_UNSUPPORTED = "UDB_CAPABILITY_UNSUPPORTED", Capability, FailedPrecondition,
        "The backend or service cannot perform the requested capability; capability_required names it.",
        "Use a backend or enabled service that supports the named capability.";
    AUTHENTICATION_FAILED = "UDB_AUTHENTICATION_FAILED", Policy, Unauthenticated,
        "The request could not be authenticated; policy_decision_id identifies the refusal.",
        "Authenticate again and send a valid credential for this listener.";
    TOKEN_EXPIRED = "UDB_TOKEN_EXPIRED", Policy, Unauthenticated,
        "The access token's expiry (exp) has passed, beyond the allowed clock skew.",
        "Refresh the token (or sign in again) and repeat the request; a delegated job token cannot be refreshed, so ask the service to mint a new one from a fresh user token.";
    SUBSCRIPTION_RENEW = "UDB_SUBSCRIPTION_RENEW", Policy, Unauthenticated,
        "A change subscription ended as planned: its credential expired, or it reached its maximum age. No event is lost.",
        "Authenticate again and reconnect; the subscription continues after the last acknowledged event. The SDK consumers do this by themselves.";
    TOKEN_REVOKED = "UDB_TOKEN_REVOKED", Policy, Unauthenticated,
        "The access token is no longer backed by live state: its jti, session or refresh family was revoked, its user or tenant was revoked or deactivated, or (for a delegated token) the acting service lost its grant or udb:token:delegate.",
        "Sign in again; do not retry with the same token. For a delegated job token, mint a new one only if the user and the service are still allowed to act.";
    POLICY_REFUSED = "UDB_POLICY_REFUSED", Policy, FailedPrecondition,
        "A policy precondition refused the request; policy_decision_id identifies the decision.",
        "Satisfy the named policy decision before repeating the request.";
    QUOTA_EXCEEDED = "UDB_QUOTA_EXCEEDED", Quota, ResourceExhausted,
        "The operation exceeded a capacity or admission budget.",
        "Honor retry_after_ms when retryable, or free capacity before retrying.";
    SCHEMA_REFUSED = "UDB_SCHEMA_REFUSED", Schema, FailedPrecondition,
        "The schema or catalog cannot satisfy the request; capability_required identifies the mismatch.",
        "Correct the request or activate a compatible catalog before retrying.";
    BACKEND_UNAVAILABLE = "UDB_BACKEND_UNAVAILABLE", Retryable, Unavailable,
        "A transient backend or transport failure prevented the operation.",
        "Retry after retry_after_ms using the same idempotency key for a mutation.";
    DEADLINE_EXCEEDED = "UDB_DEADLINE_EXCEEDED", Retryable, DeadlineExceeded,
        "The operation exceeded its deadline; a mutation may have completed.",
        "Retry after retry_after_ms using the same idempotency key for a mutation.";
    RETRY_ABORTED = "UDB_RETRY_ABORTED", Retryable, Aborted,
        "A transient concurrency failure aborted the operation.",
        "Retry after retry_after_ms using the same idempotency key for a mutation.";
    INTERNAL_ERROR = "UDB_INTERNAL_ERROR", Internal, Internal,
        "An unexpected broker or storage failure prevented the operation.",
        "Report the correlation ID and operation to the operator before repeating a mutation.";
    VALIDATION_FAILED = "UDB_VALIDATION_FAILED", Validation, InvalidArgument,
        "The request failed field validation; field_violations identifies the invalid input.",
        "Correct the named fields before repeating the request.";
    PRECONDITION_CONFLICT = "UDB_PRECONDITION_CONFLICT", Conflict, FailedPrecondition,
        "A concurrency precondition refused the operation without a more specific reason.",
        "Read current state and satisfy the precondition before retrying.";
    RESOURCE_NOT_FOUND = "UDB_RESOURCE_NOT_FOUND", NotFound, NotFound,
        "The requested resource does not exist or is not visible to the caller.",
        "Check the resource identifier and the caller's tenant and permissions.";
    PERMISSION_DENIED = "UDB_PERMISSION_DENIED", Permission, PermissionDenied,
        "The caller is not permitted to perform the operation.",
        "Check the caller's scopes, grants and policy; missing contains available diagnostics.";
    VALUE_REDACTED = "UDB_VALUE_REDACTED", Redacted, FailedPrecondition,
        "A protected value is redacted for the caller.",
        "Request the required PII read scope, or omit the protected value.";
    VAULT_SEALED = "UDB_VAULT_SEALED", Capability, FailedPrecondition,
        "The vault is sealed: the broker has no usable master key, so it serves no secret or key.",
        "The operator configures the master key (UDB_ENCRYPTION_KEY or the Vault KEK); retrying before that does not help.";
    VAULT_VERSION_CONFLICT = "UDB_VAULT_VERSION_CONFLICT", Retryable, Aborted,
        "PutSecret's expected_version is not the secret's latest version, or another writer stored that version first.",
        "Read the latest version, decide again what to write, and send it with that expected_version.";
    VAULT_SECRET_NOT_FOUND = "UDB_VAULT_SECRET_NOT_FOUND", Schema, NotFound,
        "No readable secret (or secret version) is at that path for the caller's tenant and project.",
        "Check the path, version, tenant and project; a deleted secret must be undeleted before it can be read.";
    VAULT_DB_LEASE_NOT_FOUND = "UDB_VAULT_DB_LEASE_NOT_FOUND", Schema, NotFound,
        "No database credential lease with that id exists for the caller's tenant and project.",
        "Check the lease id; issue new database credentials if the old ones are gone.";
    LOCK_HELD = "UDB_LOCK_HELD", Schema, AlreadyExists,
        "AcquireLock found the lock held by another owner.",
        "Wait and acquire again; the lock frees when its owner releases it or its lease expires.";
    LOCK_OWNER_MISMATCH = "UDB_LOCK_OWNER_MISMATCH", Policy, PermissionDenied,
        "RenewLock or ReleaseLock named an owner that does not hold the lock.",
        "Stop the protected work; acquire the lock again with your own owner id.";
    LOCK_NOT_HELD = "UDB_LOCK_NOT_HELD", Schema, NotFound,
        "No such lock is held: it was never acquired, was released, or its lease expired.",
        "Stop the protected work and acquire the lock again.";
    LOCK_LEASE_LOST = "UDB_LOCK_LEASE_LOST", Policy, FailedPrecondition,
        "The caller's lease ran out and another owner now holds the lock.",
        "Stop the protected work at once; acquire again before writing anything more.";
    LOCK_FENCED = "UDB_LOCK_FENCED", Policy, FailedPrecondition,
        "The fencing token is older than the lock's current one: a later holder superseded the caller.",
        "Stop the protected work; acquire the lock again and use the new token.";
    FAILURE = "UDB_FAILURE", Unspecified, Unknown,
        "A refusal has no recognized error kind; the original gRPC code is retained.",
        "Report the original code, correlation ID and operation to the operator.";
}

/// Fill the shared legacy helpers' missing reason from the same registry as
/// domain refusals. This runs after sanitization and before wire encoding.
/// Specific registered reasons retain their kind, code and diagnostics.
pub(crate) fn ensure_registered_reason(code: tonic::Code, mut detail: ErrorDetail) -> ErrorDetail {
    if let Some(reason) = ALL.iter().find(|reason| reason.code == detail.reason) {
        if detail.fix_hint.is_empty() {
            detail.fix_hint = reason.fix_hint.to_string();
        }
        return detail;
    }
    let reason = match ErrorKind::try_from(detail.kind).unwrap_or(ErrorKind::Unspecified) {
        ErrorKind::Capability => CAPABILITY_UNSUPPORTED,
        ErrorKind::Policy if code == tonic::Code::Unauthenticated => AUTHENTICATION_FAILED,
        ErrorKind::Policy => POLICY_REFUSED,
        ErrorKind::Quota => QUOTA_EXCEEDED,
        ErrorKind::Schema => SCHEMA_REFUSED,
        ErrorKind::Retryable if code == tonic::Code::DeadlineExceeded => DEADLINE_EXCEEDED,
        ErrorKind::Retryable if code == tonic::Code::Aborted => RETRY_ABORTED,
        ErrorKind::Retryable => BACKEND_UNAVAILABLE,
        ErrorKind::Internal => INTERNAL_ERROR,
        ErrorKind::Validation => VALIDATION_FAILED,
        ErrorKind::Conflict => PRECONDITION_CONFLICT,
        ErrorKind::NotFound => RESOURCE_NOT_FOUND,
        ErrorKind::Unique => UNIQUE_VIOLATION,
        ErrorKind::NotNull => NOT_NULL_VIOLATION,
        ErrorKind::ForeignKey => FOREIGN_KEY_VIOLATION,
        ErrorKind::Permission => PERMISSION_DENIED,
        ErrorKind::Redacted => VALUE_REDACTED,
        ErrorKind::RateLimited => RATE_LIMITED,
        ErrorKind::Unspecified => FAILURE,
    };
    detail.reason = reason.code.to_string();
    detail.fix_hint = reason.fix_hint.to_string();
    detail
}

/// Builds a refusal status carrying a typed [`ErrorDetail`] with `reason`.
#[derive(Debug, Clone)]
pub(crate) struct Refusal {
    reason: ErrorReason,
    message: String,
    detail: ErrorDetail,
}

impl Refusal {
    pub(crate) fn new(reason: ErrorReason, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
            detail: ErrorDetail {
                kind: reason.kind as i32,
                reason: reason.code.to_string(),
                fix_hint: reason.fix_hint.to_string(),
                ..ErrorDetail::default()
            },
        }
    }

    pub(crate) fn column(mut self, column: impl Into<String>) -> Self {
        self.detail.column = column.into();
        self
    }

    pub(crate) fn constraint(mut self, constraint: impl Into<String>) -> Self {
        self.detail.constraint = constraint.into();
        self
    }

    pub(crate) fn missing(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.detail.missing.insert(key.into(), value.into());
        self
    }

    pub(crate) fn field(
        mut self,
        field: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        self.detail.field_violations.push(ErrorFieldViolation {
            field: field.into(),
            description: description.into(),
        });
        self
    }

    pub(crate) fn retry_after_ms(mut self, retry_after_ms: i64) -> Self {
        self.detail.retryable = true;
        self.detail.retry_after_ms = retry_after_ms;
        self
    }

    pub(crate) fn into_status(self) -> tonic::Status {
        crate::runtime::executor_utils::status_with_typed_detail(
            self.reason.status,
            self.message,
            self.detail,
        )
    }
}

impl From<Refusal> for tonic::Status {
    fn from(refusal: Refusal) -> Self {
        refusal.into_status()
    }
}

/// Adds `reason` (with its fix hint, and the column / constraint when known) to
/// an existing refusal. The registry supplies the canonical kind; code, message
/// and detail fields valid for that kind are retained. A status without a typed
/// detail gets one built from the reason.
pub(crate) fn annotate(
    status: tonic::Status,
    reason: ErrorReason,
    column: Option<&str>,
    constraint: Option<&str>,
) -> tonic::Status {
    annotate_with(status, reason, column, constraint, &[])
}

/// [`annotate`] that also records what the caller is missing
/// (`ErrorDetail.missing`), for example `[("scope", "udb:pii:read")]`.
pub(crate) fn annotate_with(
    status: tonic::Status,
    reason: ErrorReason,
    column: Option<&str>,
    constraint: Option<&str>,
    missing: &[(&str, &str)],
) -> tonic::Status {
    use prost::Message as _;
    let mut detail = status
        .metadata()
        .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
        .and_then(|value| value.to_bytes().ok())
        .and_then(|raw| ErrorDetail::decode(raw.as_ref()).ok())
        .unwrap_or_else(|| ErrorDetail {
            kind: reason.kind as i32,
            ..ErrorDetail::default()
        });
    // The registry owns the refusal kind, including annotations on legacy
    // statuses whose old detail used a broader category such as QUOTA.
    detail.kind = reason.kind as i32;
    detail.reason = reason.code.to_string();
    detail.fix_hint = reason.fix_hint.to_string();
    if let Some(column) = column {
        detail.column = column.to_string();
    }
    if let Some(constraint) = constraint {
        detail.constraint = constraint.to_string();
    }
    for (key, value) in missing {
        detail
            .missing
            .insert((*key).to_string(), (*value).to_string());
    }
    crate::runtime::executor_utils::status_with_typed_detail(
        status.code(),
        status.message().to_string(),
        detail,
    )
}

/// The reason code a status carries, if any.
pub(crate) fn reason_of(status: &tonic::Status) -> Option<String> {
    use prost::Message as _;
    let raw = status
        .metadata()
        .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)?
        .to_bytes()
        .ok()?;
    let detail = ErrorDetail::decode(raw.as_ref()).ok()?;
    (!detail.reason.is_empty()).then_some(detail.reason)
}

/// `docs/error-reasons.md`, rendered from [`ALL`].
pub(crate) fn render_reasons_markdown() -> String {
    let mut out = String::from(
        "# Error reasons\n\n\
         <!-- Generated from src/runtime/error_reasons.rs; edit the table there. -->\n\n\
         Every refusal the broker sends carries a typed `ErrorDetail` (the \
         `udb-error-detail-bin` trailer). Its `reason` is one of the codes below. \
         A code is never renamed once shipped: branch on it, never on the message \
         text. The SDKs expose it as `Reason()` / `reason`.\n\n\
         Shared helper reasons retain the original gRPC code and kind. The \
         table lists each reason's default code; a specific domain reason takes \
         precedence over a shared helper reason.\n\n\
         | Reason | Default gRPC code | Kind | When | Fix |\n\
         |---|---|---|---|---|\n",
    );
    for reason in ALL {
        out.push_str(&format!(
            "| `{}` | {:?} | {} | {} | {} |\n",
            reason.code,
            reason.status,
            reason.kind.as_str_name(),
            reason.summary,
            reason.fix_hint
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reason_codes_are_unique_and_well_formed() {
        let mut seen = std::collections::BTreeSet::new();
        for reason in ALL {
            assert!(seen.insert(reason.code), "{} declared twice", reason.code);
            assert!(reason.code.starts_with("UDB_"), "{}", reason.code);
            assert!(
                reason
                    .code
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                "{}",
                reason.code
            );
            assert!(reason.code.len() <= 64, "{}", reason.code);
            assert!(!reason.summary.is_empty() && !reason.fix_hint.is_empty());
        }
    }

    #[test]
    fn error_reasons_doc_is_current() {
        let committed = include_str!("../../docs/error-reasons.md").replace("\r\n", "\n");
        assert_eq!(
            committed,
            render_reasons_markdown(),
            "docs/error-reasons.md is stale; regenerate it from src/runtime/error_reasons.rs \
             (cargo test prints the expected content above)"
        );
        assert_eq!(
            include_str!("../../docs/reference/error-reasons.md").replace("\r\n", "\n"),
            committed,
            "the planned reference artifact must match the same registry output"
        );
    }

    #[test]
    fn a_refusal_carries_its_reason_kind_and_hint_through_the_sanitizer() {
        let status = Refusal::new(UNIQUE_VIOLATION, "resource already exists")
            .constraint("uq_active_patient_trip")
            .into_status();
        assert_eq!(status.code(), tonic::Code::AlreadyExists);
        let raw = status
            .metadata()
            .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
            .unwrap()
            .to_bytes()
            .unwrap();
        let detail = crate::runtime::executor_utils::decode_error_detail_from_raw(&raw);
        assert_eq!(detail.reason, "UDB_UNIQUE_VIOLATION");
        assert_eq!(detail.kind, ErrorKind::Unique as i32);
        assert_eq!(detail.constraint, "uq_active_patient_trip");
        assert!(!detail.fix_hint.is_empty());
        assert_eq!(reason_of(&status).as_deref(), Some("UDB_UNIQUE_VIOLATION"));

        let scope = Refusal::new(SCOPE_MISSING, "missing scope")
            .missing("scope", "udb:pii:read")
            .into_status();
        let raw = scope
            .metadata()
            .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
            .unwrap()
            .to_bytes()
            .unwrap();
        let detail = crate::runtime::executor_utils::decode_error_detail_from_raw(&raw);
        assert_eq!(
            detail.missing.get("scope").map(String::as_str),
            Some("udb:pii:read")
        );
    }
}
