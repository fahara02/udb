//! Device sign-in: the OAuth 2.0 device authorization grant (RFC 8628) for a
//! client without a browser or keyboard.
//!
//! - `StartDeviceAuthorization` (public) writes a PENDING
//!   `udb_authn.device_authorizations` row and returns a secret `device_code`
//!   and a short `user_code`. Only keyed hashes of both are stored, both stop
//!   working after 10 minutes, and neither is ever logged or put in an event.
//!   Refused unless the tenant's policy sets `device_sign_in_enabled`.
//! - `GetDeviceAuthorization` / `ApproveDeviceAuthorization` /
//!   `DenyDeviceAuthorization` (bearer) are for a person signed in to the SAME
//!   tenant. The tenant comes from the verified token, so an unknown, expired
//!   or foreign code is one NOT_FOUND. The decision and its audit event commit
//!   in one transaction.
//! - `PollDeviceAuthorization` (public) answers pending / slow_down / denied /
//!   expired in `status`. An approved row turns CONSUMED under a row lock and
//!   only then is one session opened, through the same `complete_sign_in` path
//!   as every other login, after the account and tenant checks ran again.
//!
//! The session is the approver's: its token states how and when the APPROVER
//! signed in (`auth_method`, `amr`, `acr`, `auth_time`). When the approver's
//! token does not say (a refreshed token), the method is `device_code` and the
//! token carries no `amr` or `auth_time`.

use super::login::SignIn;
use super::*;
use crate::runtime::native_catalog::native_model;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, claim_context_present, current_claim_context,
};
use sqlx::Row;

/// Manifest key `native_model` resolves the table from.
const DEVICE_AUTHORIZATION_MSG: &str = "udb.core.authn.entity.v1.DeviceAuthorization";

const TOPIC_DEVICE_SIGN_IN_APPROVED: &str = "udb.authn.device.signin.approved.v1";
const TOPIC_DEVICE_SIGN_IN_DENIED: &str = "udb.authn.device.signin.denied.v1";

/// The step-up action an approval may need; tenants can name it in
/// `step_up_rules_json`.
const APPROVE_ACTION: &str = "authn.device_sign_in.approve";

/// The `auth_method` of a session whose approver's method is not known, and
/// the compliance record's `auth_method` of every device sign-in.
const DEVICE_CODE_AUTH_METHOD: &str = "device_code";

/// How long both codes work.
const DEVICE_CODE_TTL_SECS: i64 = 600;
/// RFC 8628 3.2 default poll interval; each early poll adds the same again
/// (3.5), up to the maximum.
const POLL_INTERVAL_SECS: i32 = 5;
const POLL_INTERVAL_STEP_SECS: i32 = 5;
const MAX_POLL_INTERVAL_SECS: i32 = 60;

/// RFC 8628 6.1: consonants only, so no code spells a word and no character is
/// mistaken for another. 20^8 codes.
const USER_CODE_ALPHABET: &[u8; 20] = b"BCDFGHJKLMNPQRSTVWXZ";
const USER_CODE_CHARS: usize = 8;
/// Attempts to find a user code no live row holds.
const USER_CODE_ATTEMPTS: usize = 5;

const STATUS_PENDING: &str = "PENDING";
const STATUS_APPROVED: &str = "APPROVED";
const STATUS_DENIED: &str = "DENIED";
const STATUS_CONSUMED: &str = "CONSUMED";

const MAX_TENANT_HINT_CHARS: usize = 120;
const MAX_CLIENT_NAME_CHARS: usize = 120;
const MAX_DEVICE_NAME_CHARS: usize = 150;
const MAX_DEVICE_ID_CHARS: usize = 255;
const MAX_IP_CHARS: usize = 64;
const MAX_USER_AGENT_CHARS: usize = 1024;
/// A device code is 43 characters; anything much longer is not one.
const MAX_DEVICE_CODE_CHARS: usize = 128;

// ── Statuses ─────────────────────────────────────────────────────────────────

fn device_invalid_field(field: &'static str, message: impl Into<String>) -> Status {
    let message = message.into();
    crate::runtime::executor_utils::invalid_argument_fields(
        format!("{field} {message}"),
        [(field, message)],
    )
}

fn device_store_status(context: &'static str, err: sqlx::Error) -> Status {
    crate::runtime::executor_utils::sqlx_error_to_status(context, &err)
}

fn device_sign_in_disabled_status() -> Status {
    authn_policy_status(
        "device_sign_in",
        "device_sign_in_disabled",
        "the tenant does not allow device sign-in; an administrator can set device_sign_in_enabled with PutTenantAuthPolicy",
    )
}

/// The ONE answer for a user code the caller cannot act on: unknown, expired
/// or started for another tenant.
fn device_sign_in_not_found_status(operation: &'static str) -> Status {
    authn_schema_not_found_status(
        operation,
        "device_authorization_not_found",
        "no device sign-in is waiting for this code; check it, or start again on the device",
    )
}

fn already_decided_status() -> Status {
    authn_policy_status(
        "device_sign_in",
        "device_sign_in_already_decided",
        "this device sign-in was already approved or denied",
    )
}

fn project_mismatch_status() -> Status {
    authn_permission_policy_status(
        "device_sign_in",
        "device_sign_in_project_mismatch",
        "the device asked to sign in to another project than the one you are signed in to",
    )
}

fn not_a_signed_in_person_status() -> Status {
    authn_permission_policy_status(
        "device_sign_in",
        "device_sign_in_person_required",
        "only a person with a live sign-in session can look up, approve or deny a device sign-in",
    )
}

fn user_not_active_status() -> Status {
    authn_permission_policy_status("device_sign_in", "user_not_active", "user is not active")
}

fn step_up_required_status(reason: &str) -> Status {
    authn_policy_status(
        "device_sign_in",
        "device_sign_in_step_up_required",
        format!(
            "approving this device sign-in needs a recent second factor ({reason}); send the \
             step_up_token of an MFA challenge for the action {APPROVE_ACTION}"
        ),
    )
}

/// The ONE refusal for a device code that names no sign-in to answer for:
/// unknown, malformed or already used.
fn invalid_device_code_status() -> Status {
    crate::runtime::executor_utils::unauthenticated_status(
        "invalid_device_code",
        "invalid or already used device code",
    )
}

// ── Pure helpers ─────────────────────────────────────────────────────────────

/// Trimmed caller text, refused (never cut) when too long or when it holds
/// control characters.
fn device_text(raw: &str, field: &'static str, max_chars: usize) -> Result<String, Status> {
    let text = raw.trim();
    if text.chars().count() > max_chars || text.chars().any(char::is_control) {
        return Err(device_invalid_field(
            field,
            format!("must be at most {max_chars} characters with no control characters"),
        ));
    }
    Ok(text.to_string())
}

fn required_device_text(
    raw: &str,
    field: &'static str,
    max_chars: usize,
) -> Result<String, Status> {
    let text = device_text(raw, field, max_chars)?;
    if text.is_empty() {
        return Err(device_invalid_field(field, "is required"));
    }
    Ok(text)
}

/// Eight CSPRNG characters of [`USER_CODE_ALPHABET`]. Bytes of 240 and up are
/// dropped so every character is equally likely.
fn new_user_code() -> String {
    let mut code = String::with_capacity(USER_CODE_CHARS);
    while code.len() < USER_CODE_CHARS {
        for byte in crate::runtime::executor_utils::random_bytes(16) {
            if byte < 240 && code.len() < USER_CODE_CHARS {
                code.push(char::from(USER_CODE_ALPHABET[usize::from(byte % 20)]));
            }
        }
    }
    code
}

/// `WDJBMJHT` as shown to people: `WDJB-MJHT`.
fn display_user_code(code: &str) -> String {
    let (left, right) = code.split_at(USER_CODE_CHARS / 2);
    format!("{left}-{right}")
}

/// The code a person typed, without the case, dashes and spaces that do not
/// matter. The message never repeats the value.
fn normalize_user_code(raw: &str) -> Result<String, Status> {
    let code: String = raw
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    let valid = code.chars().count() == USER_CODE_CHARS
        && code
            .chars()
            .all(|c| u8::try_from(c).is_ok_and(|byte| USER_CODE_ALPHABET.contains(&byte)));
    if valid {
        Ok(code)
    } else {
        Err(device_invalid_field(
            "user_code",
            "must be the 8 letters shown on the device",
        ))
    }
}

fn device_code_hash(device_code: &str, key: &[u8]) -> String {
    authn::hash_secret(&format!("device_code:{device_code}"), key)
}

fn user_code_hash(normalized: &str, key: &[u8]) -> String {
    authn::hash_secret(&format!("device_user_code:{normalized}"), key)
}

/// `<base>/device` and the same with the code filled in; both empty when the
/// tenant set no base URL.
fn verification_uris(base_url: &str, shown_user_code: &str) -> (String, String) {
    let base = base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return (String::new(), String::new());
    }
    let uri = format!("{base}/device");
    let complete = format!("{uri}?user_code={}", urlencoding::encode(shown_user_code));
    (uri, complete)
}

fn status_to_proto(status: &str) -> authn_entity_pb::DeviceAuthorizationStatus {
    use authn_entity_pb::DeviceAuthorizationStatus as S;
    match status {
        STATUS_PENDING => S::Pending,
        STATUS_APPROVED => S::Approved,
        STATUS_DENIED => S::Denied,
        STATUS_CONSUMED => S::Consumed,
        _ => S::Unspecified,
    }
}

/// What one poll gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollDecision {
    /// Already used, or a state no poll may act on.
    Invalid,
    Expired,
    Denied,
    SlowDown,
    Pending,
    Approved,
}

fn poll_decision(status: &str, expired: bool, too_fast: bool) -> PollDecision {
    match status {
        STATUS_PENDING | STATUS_APPROVED | STATUS_DENIED if expired => PollDecision::Expired,
        STATUS_DENIED => PollDecision::Denied,
        STATUS_PENDING | STATUS_APPROVED if too_fast => PollDecision::SlowDown,
        STATUS_PENDING => PollDecision::Pending,
        STATUS_APPROVED => PollDecision::Approved,
        _ => PollDecision::Invalid,
    }
}

fn slower_interval(current: i32) -> i32 {
    current
        .saturating_add(POLL_INTERVAL_STEP_SECS)
        .clamp(POLL_INTERVAL_SECS, MAX_POLL_INTERVAL_SECS)
}

/// The approver's sign-in method when the token that approved states one a
/// person signs in with, else [`DEVICE_CODE_AUTH_METHOD`] (which claims no
/// `amr` and `aal1`): nothing about the approver's sign-in is guessed.
fn session_auth_method(approver_method: &str) -> &'static str {
    const SIGN_IN_METHODS: &[&str] = &[
        "pwd",
        "password",
        "pwd_otp",
        "pwd_totp",
        "pwd_recovery",
        "pwd_webauthn",
        "mfa",
        "otp",
        "magic_link",
        "totp",
        "webauthn",
        "passkey",
        "oidc",
        "invitation",
    ];
    SIGN_IN_METHODS
        .iter()
        .copied()
        .find(|method| *method == approver_method)
        .unwrap_or(DEVICE_CODE_AUTH_METHOD)
}

fn is_two_factor_method(auth_method: &str) -> bool {
    crate::runtime::security::acr_for_auth_method(auth_method) == "aal2"
}

/// The account states every other sign-in accepts: a person, ACTIVE or
/// PENDING_VERIFICATION, not deleted and not locked.
fn account_may_sign_in(user: &UserRecord, now: u64) -> bool {
    user.account_kind == authn::AccountKind::Person
        && matches!(
            user.status,
            authn::AccountStatus::Active | authn::AccountStatus::PendingVerification
        )
        && user.deleted_at_unix == 0
        && user.locked_until_unix <= now
}

/// The signed-in person deciding. Service, API-key, delegated and membership
/// credentials are not sign-in sessions and cannot hand one to a device.
fn signed_in_person() -> Result<VerifiedClaimContext, Status> {
    if !claim_context_present() {
        return Err(not_a_signed_in_person_status());
    }
    let ctx = current_claim_context();
    let session_credential =
        // Only whether it names a session matters here, so any key will do.
        ctx.credential_id.starts_with("rtf_")
            || authn::session_hash_from_jti(&ctx.credential_id, b"").is_some();
    if !ctx.authenticated
        || !ctx.service_identity.trim().is_empty()
        || ctx.tenant_id.trim().is_empty()
        || Uuid::parse_str(ctx.subject.trim()).is_err()
        || !session_credential
    {
        return Err(not_a_signed_in_person_status());
    }
    Ok(ctx)
}

/// What the store keeps of the approver's session: the keyed hash of a session
/// id (itself a credential), or the refresh-family id as is.
fn session_reference(credential_id: &str, key: &[u8]) -> String {
    if credential_id.starts_with("rtf_") {
        credential_id.to_string()
    } else {
        authn::session_hash_from_jti(credential_id, key)
            .unwrap_or_else(|| authn::hash_secret(credential_id, key))
    }
}

// ── Store ────────────────────────────────────────────────────────────────────

/// One `device_authorizations` row, without its code hashes.
#[derive(Debug, Clone, Default)]
struct DeviceRecord {
    id: String,
    tenant_id: String,
    project_id: String,
    client_name: String,
    device_name: String,
    device_id: String,
    ip_address: String,
    user_agent: String,
    status: String,
    interval_seconds: i32,
    decided_by_user_id: String,
    approver_auth_method: String,
    approver_auth_time: i64,
    approver_mfa_satisfied: bool,
    approver_session_ref: String,
    created_at_unix: i64,
    expires_at_unix: i64,
    expired: bool,
    too_fast: bool,
}

/// Who decided, and how they were signed in.
struct Decision<'a> {
    status: &'static str,
    user_id: &'a str,
    project_id: &'a str,
    auth_method: &'a str,
    auth_time: i64,
    mfa_satisfied: bool,
    session_ref: &'a str,
}

fn device_columns() -> Vec<&'static str> {
    vec![
        "device_authorization_id",
        "device_code_hash",
        "user_code_hash",
        "tenant_id",
        "project_id",
        "client_name",
        "device_name",
        "device_id",
        "ip_address",
        "user_agent",
        "status",
        "interval_seconds",
        "last_polled_at",
        "decided_by_user_id",
        "decided_at",
        "approver_auth_method",
        "approver_auth_time",
        "approver_mfa_satisfied",
        "approver_session_ref",
        "expires_at",
        "consumed_at",
        "created_at",
    ]
}

fn device_model() -> crate::runtime::native_catalog::NativeModel {
    native_model(DEVICE_AUTHORIZATION_MSG, &device_columns())
}

/// The database clock decides expiry and poll pacing, so every broker replica
/// agrees. Half a second of slack absorbs network jitter of a client that
/// keeps the interval exactly.
fn device_select_clause() -> String {
    let m = device_model();
    [
        m.text_or_empty_as("device_authorization_id", "id"),
        m.text_or_empty_as("tenant_id", "tenant_id"),
        m.text_or_empty_as("project_id", "project_id"),
        m.text_or_empty_as("client_name", "client_name"),
        m.text_or_empty_as("device_name", "device_name"),
        m.text_or_empty_as("device_id", "device_id"),
        m.text_or_empty_as("ip_address", "ip_address"),
        m.text_or_empty_as("user_agent", "user_agent"),
        m.text_or_empty_as("status", "status"),
        m.select_as("interval_seconds", "interval_seconds"),
        m.text_or_empty_as("decided_by_user_id", "decided_by_user_id"),
        m.text_or_empty_as("approver_auth_method", "approver_auth_method"),
        m.select_as("approver_auth_time", "approver_auth_time"),
        m.select_as("approver_mfa_satisfied", "approver_mfa_satisfied"),
        m.text_or_empty_as("approver_session_ref", "approver_session_ref"),
        m.timestamp_unix_as("created_at", "created_at_unix"),
        m.timestamp_unix_as("expires_at", "expires_at_unix"),
        format!("({} <= clock_timestamp()) AS expired", m.q("expires_at")),
        format!(
            "COALESCE(clock_timestamp() < {polled} + make_interval(secs => \
             {interval}::DOUBLE PRECISION - 0.5), FALSE) AS too_fast",
            polled = m.q("last_polled_at"),
            interval = m.q("interval_seconds"),
        ),
    ]
    .join(", ")
}

/// A column that fails to decode refuses the call: a guessed state or decision
/// could open a session nobody approved.
fn device_from_row(row: &sqlx::postgres::PgRow) -> Result<DeviceRecord, Status> {
    let decode = |err: sqlx::Error| device_store_status("device sign-in row decode failed", err);
    Ok(DeviceRecord {
        id: row.try_get("id").map_err(decode)?,
        tenant_id: row.try_get("tenant_id").map_err(decode)?,
        project_id: row.try_get("project_id").map_err(decode)?,
        client_name: row.try_get("client_name").map_err(decode)?,
        device_name: row.try_get("device_name").map_err(decode)?,
        device_id: row.try_get("device_id").map_err(decode)?,
        ip_address: row.try_get("ip_address").map_err(decode)?,
        user_agent: row.try_get("user_agent").map_err(decode)?,
        status: row.try_get("status").map_err(decode)?,
        interval_seconds: row.try_get("interval_seconds").map_err(decode)?,
        decided_by_user_id: row.try_get("decided_by_user_id").map_err(decode)?,
        approver_auth_method: row.try_get("approver_auth_method").map_err(decode)?,
        approver_auth_time: row.try_get("approver_auth_time").map_err(decode)?,
        approver_mfa_satisfied: row.try_get("approver_mfa_satisfied").map_err(decode)?,
        approver_session_ref: row.try_get("approver_session_ref").map_err(decode)?,
        created_at_unix: row.try_get("created_at_unix").map_err(decode)?,
        expires_at_unix: row.try_get("expires_at_unix").map_err(decode)?,
        expired: row.try_get("expired").map_err(decode)?,
        too_fast: row.try_get("too_fast").map_err(decode)?,
    })
}

/// Write a PENDING row and return its id and expiry. `None` when one of the
/// hashes is already taken (nothing written).
async fn insert_device_authorization(
    pool: &PgPool,
    device_hash: &str,
    user_hash: &str,
    record: &DeviceRecord,
) -> Result<Option<(String, i64)>, Status> {
    let m = device_model();
    let sql = format!(
        "INSERT INTO {rel} ({device_hash}, {user_hash}, {tenant}, {project}, {client}, \
            {device_name}, {device_id}, {ip}, {agent}, {status}, {interval}, {expires}) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, \
            clock_timestamp() + make_interval(secs => $12::DOUBLE PRECISION)) \
         ON CONFLICT DO NOTHING \
         RETURNING {id}, {expires_unix}",
        rel = m.relation,
        device_hash = m.q("device_code_hash"),
        user_hash = m.q("user_code_hash"),
        tenant = m.q("tenant_id"),
        project = m.q("project_id"),
        client = m.q("client_name"),
        device_name = m.q("device_name"),
        device_id = m.q("device_id"),
        ip = m.q("ip_address"),
        agent = m.q("user_agent"),
        status = m.q("status"),
        interval = m.q("interval_seconds"),
        expires = m.q("expires_at"),
        id = m.text_or_empty_as("device_authorization_id", "id"),
        expires_unix = m.timestamp_unix_as("expires_at", "expires_at_unix"),
    );
    let row = sqlx::query(&sql)
        .bind(device_hash)
        .bind(user_hash)
        .bind(&record.tenant_id)
        .bind(&record.project_id)
        .bind(&record.client_name)
        .bind(&record.device_name)
        .bind(&record.device_id)
        .bind(&record.ip_address)
        .bind(&record.user_agent)
        .bind(STATUS_PENDING)
        .bind(record.interval_seconds)
        .bind(DEVICE_CODE_TTL_SECS as f64)
        .fetch_optional(pool)
        .await
        .map_err(|err| device_store_status("device sign-in insert failed", err))?;
    let decode = |err: sqlx::Error| device_store_status("device sign-in insert decode failed", err);
    row.map(|row| -> Result<(String, i64), Status> {
        Ok((
            row.try_get("id").map_err(decode)?,
            row.try_get("expires_at_unix").map_err(decode)?,
        ))
    })
    .transpose()
}

/// Best-effort removal of rows a day past their end. Until then a device that
/// kept polling still hears "expired" instead of "unknown".
async fn purge_ended_device_authorizations(pool: &PgPool) {
    let m = device_model();
    let sql = format!(
        "DELETE FROM {rel} WHERE {expires} < now() - interval '1 day'",
        rel = m.relation,
        expires = m.q("expires_at"),
    );
    if let Err(err) = sqlx::query(&sql).execute(pool).await {
        tracing::warn!(error = %err, "purging ended device sign-ins failed");
    }
}

/// The unexpired row of `tenant_id` a user code names.
async fn find_by_user_code(
    pool: &PgPool,
    user_hash: &str,
    tenant_id: &str,
) -> Result<Option<DeviceRecord>, Status> {
    let m = device_model();
    let sql = format!(
        "SELECT {cols} FROM {rel} \
         WHERE {hash} = $1 AND {tenant} = $2 AND {expires} > clock_timestamp()",
        cols = device_select_clause(),
        rel = m.relation,
        hash = m.q("user_code_hash"),
        tenant = m.q("tenant_id"),
        expires = m.q("expires_at"),
    );
    sqlx::query(&sql)
        .bind(user_hash)
        .bind(tenant_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| device_store_status("device sign-in lookup failed", err))?
        .map(|row| device_from_row(&row))
        .transpose()
}

/// Record a decision on a row that is still PENDING and unexpired. Returns when
/// it was decided, or `None` when another decision or the expiry came first.
async fn decide_device_authorization(
    conn: &mut sqlx::PgConnection,
    id: &str,
    tenant_id: &str,
    decision: &Decision<'_>,
) -> Result<Option<i64>, Status> {
    let m = device_model();
    let sql = format!(
        "UPDATE {rel} SET {status} = $3, {decided_by} = $4::UUID, \
            {decided_at} = clock_timestamp(), {project} = $5, {method} = $6, \
            {auth_time} = $7, {mfa} = $8, {session} = $9 \
         WHERE {id} = $1::UUID AND {tenant} = $2 AND {status} = $10 \
            AND {expires} > clock_timestamp() \
         RETURNING {decided_unix}",
        rel = m.relation,
        status = m.q("status"),
        decided_by = m.q("decided_by_user_id"),
        decided_at = m.q("decided_at"),
        project = m.q("project_id"),
        method = m.q("approver_auth_method"),
        auth_time = m.q("approver_auth_time"),
        mfa = m.q("approver_mfa_satisfied"),
        session = m.q("approver_session_ref"),
        id = m.q("device_authorization_id"),
        tenant = m.q("tenant_id"),
        expires = m.q("expires_at"),
        decided_unix = m.timestamp_unix_as("decided_at", "decided_at_unix"),
    );
    sqlx::query(&sql)
        .bind(id)
        .bind(tenant_id)
        .bind(decision.status)
        .bind(decision.user_id)
        .bind(decision.project_id)
        .bind(decision.auth_method)
        .bind(decision.auth_time)
        .bind(decision.mfa_satisfied)
        .bind(decision.session_ref)
        .bind(STATUS_PENDING)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|err| device_store_status("device sign-in decision failed", err))?
        .map(|row| {
            row.try_get("decided_at_unix")
                .map_err(|err| device_store_status("device sign-in decision decode failed", err))
        })
        .transpose()
}

/// Answer one poll under a row lock, so of several polls that arrive together
/// at most one is told APPROVED. The row is returned with the interval the
/// device must keep from now on.
async fn poll_device_row(
    pool: &PgPool,
    device_hash: &str,
) -> Result<Option<(PollDecision, DeviceRecord)>, Status> {
    let m = device_model();
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| device_store_status("device sign-in poll begin failed", err))?;
    let sql = format!(
        "SELECT {cols} FROM {rel} WHERE {hash} = $1 FOR UPDATE",
        cols = device_select_clause(),
        rel = m.relation,
        hash = m.q("device_code_hash"),
    );
    let Some(row) = sqlx::query(&sql)
        .bind(device_hash)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| device_store_status("device sign-in poll failed", err))?
    else {
        return Ok(None);
    };
    let mut record = device_from_row(&row)?;
    let decision = poll_decision(&record.status, record.expired, record.too_fast);
    let update = match decision {
        PollDecision::Invalid | PollDecision::Expired | PollDecision::Denied => None,
        PollDecision::Pending => Some(format!("{} = clock_timestamp()", m.q("last_polled_at"))),
        PollDecision::SlowDown => {
            record.interval_seconds = slower_interval(record.interval_seconds);
            Some(format!(
                "{} = clock_timestamp(), {} = {}",
                m.q("last_polled_at"),
                m.q("interval_seconds"),
                record.interval_seconds
            ))
        }
        PollDecision::Approved => Some(format!(
            "{} = clock_timestamp(), {} = clock_timestamp(), {} = '{STATUS_CONSUMED}'",
            m.q("last_polled_at"),
            m.q("consumed_at"),
            m.q("status"),
        )),
    };
    if let Some(assignments) = update {
        let sql = format!(
            "UPDATE {rel} SET {assignments} WHERE {id} = $1::UUID",
            rel = m.relation,
            id = m.q("device_authorization_id"),
        );
        sqlx::query(&sql)
            .bind(&record.id)
            .execute(&mut *tx)
            .await
            .map_err(|err| device_store_status("device sign-in poll update failed", err))?;
    }
    tx.commit()
        .await
        .map_err(|err| device_store_status("device sign-in poll commit failed", err))?;
    Ok(Some((decision, record)))
}

// ── Events ───────────────────────────────────────────────────────────────────

/// The approve/deny event. It names the sign-in by its id, never by a code.
fn build_decision_event(
    topic: &'static str,
    record: &DeviceRecord,
    user_id: &str,
    project_id: &str,
    operation: &str,
    reason_code: &str,
) -> AuthEvent {
    AuthEvent::new(
        topic,
        record.id.clone(),
        record.tenant_id.clone(),
        serde_json::json!({
            "device_authorization_id": record.id,
            "tenant_id": record.tenant_id,
            "project_id": project_id,
            "user_id": user_id,
            "client_name": record.client_name,
            "device_name": record.device_name,
            "requested_from_ip": record.ip_address,
        }),
    )
    .with_correlation(format!("device_sign_in:{}", record.id))
    .with_compliance(ComplianceEnvelope {
        actor: user_id.to_string(),
        actor_project: project_id.to_string(),
        target_resource: format!("device_authorization:{}", record.id),
        target_tenant: record.tenant_id.clone(),
        target_project: project_id.to_string(),
        operation: operation.to_string(),
        outcome: "success".to_string(),
        reason_code: reason_code.to_string(),
        auth_method: super::super::grants::event_auth_method(),
        ..ComplianceEnvelope::default()
    })
}

// ── Handlers ─────────────────────────────────────────────────────────────────

/// Why an approved device sign-in still opens no session.
struct Refusal {
    reason_code: &'static str,
    status: Status,
}

impl AuthnServiceImpl {
    pub(super) async fn start_device_authorization_impl(
        &self,
        request: Request<authn_pb::StartDeviceAuthorizationRequest>,
    ) -> Result<Response<authn_pb::StartDeviceAuthorizationResponse>, Status> {
        let req = request.into_inner();
        let tenant_hint =
            required_device_text(&req.tenant_hint, "tenant_hint", MAX_TENANT_HINT_CHARS)?;
        let mut record = DeviceRecord {
            project_id: device_text(&req.project_hint, "project_hint", MAX_TENANT_HINT_CHARS)?,
            client_name: required_device_text(
                &req.client_name,
                "client_name",
                MAX_CLIENT_NAME_CHARS,
            )?,
            device_name: device_text(&req.device_name, "device_name", MAX_DEVICE_NAME_CHARS)?,
            device_id: device_text(&req.device_id, "device_id", MAX_DEVICE_ID_CHARS)?,
            ip_address: device_text(&req.ip_address, "ip_address", MAX_IP_CHARS)?,
            user_agent: device_text(&req.user_agent, "user_agent", MAX_USER_AGENT_CHARS)?,
            interval_seconds: POLL_INTERVAL_SECS,
            ..DeviceRecord::default()
        };
        if !self.config.sessions_usable() {
            return Err(authn_capability_status(
                "start_device_authorization",
                "sessions",
                "device sign-in needs server-side sessions: set UDB_SESSION_ENABLED and UDB_SESSION_HASH_SECRET",
            ));
        }
        let pool = self.require_pool()?;
        record.tenant_id = self.resolve_sign_in_tenant(&tenant_hint).await;
        // An unknown tenant has the default policy, so it answers the same.
        let policy = self.tenant_auth_policy(&record.tenant_id).await?;
        if !policy.device_sign_in_enabled {
            return Err(device_sign_in_disabled_status());
        }
        purge_ended_device_authorizations(pool).await;
        let key = self.hash_key();
        for _ in 0..USER_CODE_ATTEMPTS {
            let device_code = super::oidc_login::random_url_token();
            let user_code = new_user_code();
            let Some((id, expires_at_unix)) = insert_device_authorization(
                pool,
                &device_code_hash(&device_code, &key),
                &user_code_hash(&user_code, &key),
                &record,
            )
            .await?
            else {
                continue;
            };
            tracing::info!(
                device_authorization_id = %id,
                tenant_id = %record.tenant_id,
                "device sign-in started"
            );
            let user_code = display_user_code(&user_code);
            let (verification_uri, verification_uri_complete) =
                verification_uris(&policy.magic_link_base_url, &user_code);
            return Ok(Response::new(authn_pb::StartDeviceAuthorizationResponse {
                device_code,
                user_code,
                verification_uri,
                verification_uri_complete,
                expires_in: DEVICE_CODE_TTL_SECS as i32,
                expires_at_unix,
                interval_seconds: record.interval_seconds,
            }));
        }
        Err(crate::runtime::executor_utils::retryable_status(
            "authn",
            "start_device_authorization",
            0,
            "no free user code was found; try again",
        ))
    }

    /// The undecided-or-decided, unexpired sign-in `raw_user_code` names in the
    /// caller's own tenant, plus the caller.
    async fn device_sign_in_for_caller(
        &self,
        raw_user_code: &str,
        operation: &'static str,
    ) -> Result<(VerifiedClaimContext, DeviceRecord), Status> {
        let user_code = normalize_user_code(raw_user_code)?;
        let ctx = signed_in_person()?;
        let record = find_by_user_code(
            self.require_pool()?,
            &user_code_hash(&user_code, &self.hash_key()),
            ctx.tenant_id.trim(),
        )
        .await?
        .ok_or_else(|| device_sign_in_not_found_status(operation))?;
        if !record.project_id.is_empty()
            && record.status == STATUS_PENDING
            && record.project_id != ctx.project_id.trim()
        {
            return Err(project_mismatch_status());
        }
        Ok((ctx, record))
    }

    /// The caller's account, refused unless it could sign in itself.
    async fn approver_account(
        &self,
        ctx: &VerifiedClaimContext,
        now: u64,
    ) -> Result<UserRecord, Status> {
        let user = self
            .users
            .get_user_by_id_in_tenant(ctx.subject.trim(), ctx.tenant_id.trim())
            .await
            .map_err(|err| authn_internal_status("device_sign_in_user_load", err))?
            .filter(|user| account_may_sign_in(user, now))
            .ok_or_else(user_not_active_status)?;
        if user.password_change_required_at_unix > 0 {
            return Err(super::login::password_change_required_status());
        }
        // The device's session is scoped by the account; the approver must be
        // acting in that same project.
        if user.project_id.trim() != ctx.project_id.trim() {
            return Err(project_mismatch_status());
        }
        Ok(user)
    }

    async fn second_factor_required(&self, user: &UserRecord) -> Result<bool, Status> {
        if user.mfa_enabled {
            return Ok(true);
        }
        self.users
            .tenant_requires_mfa(&user.tenant_id)
            .await
            .map_err(|err| authn_internal_status("device_sign_in_tenant_mfa_policy", err))
    }

    /// Whether the caller must prove a second factor for this approval: the
    /// tenant has a step-up rule for it, or two factors are required and the
    /// caller's token does not state a two-factor sign-in.
    async fn approval_needs_step_up(
        &self,
        user: &UserRecord,
        auth_method: &str,
    ) -> Result<bool, Status> {
        if self
            .tenant_step_up_rule(&user.tenant_id, APPROVE_ACTION)
            .await?
            .is_some()
        {
            return Ok(true);
        }
        Ok(!is_two_factor_method(auth_method) && self.second_factor_required(user).await?)
    }

    /// Whether the session behind a stored [`session_reference`] is still live
    /// and belongs to `user`.
    async fn approver_session_live(
        &self,
        session_ref: &str,
        user: &UserRecord,
        now: u64,
    ) -> Result<bool, Status> {
        if let Some(family_id) = session_ref.strip_prefix("rtf_") {
            return self
                .access_family_active(family_id, &user.user_id, &user.tenant_id, &user.project_id)
                .await;
        }
        let session = self
            .sessions
            .get(session_ref)
            .await
            .map_err(|err| authn_internal_status("device_sign_in_session_load", err))?;
        Ok(session.is_some_and(|session| {
            session.user_id == user.user_id
                && session.tenant_id == user.tenant_id
                && session.is_active_with_idle(now, self.config.session_idle_ttl_secs)
        }))
    }

    /// When the caller signed in, from the caller's own bearer token; 0 when
    /// the token does not say (a refreshed token) or is not the one the
    /// verified context came from.
    fn caller_auth_time(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        ctx: &VerifiedClaimContext,
    ) -> i64 {
        let Some(token) = metadata
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|header| header.trim().strip_prefix("Bearer "))
        else {
            return 0;
        };
        match crate::runtime::security::validate_bearer_token_with_assurance(
            &self.security,
            token.trim(),
        ) {
            Ok((claims, assurance))
                if claims.sub.as_deref() == Some(ctx.subject.as_str())
                    && claims.jti.as_deref() == Some(ctx.credential_id.as_str()) =>
            {
                assurance.auth_time.max(0)
            }
            _ => 0,
        }
    }

    pub(super) async fn get_device_authorization_impl(
        &self,
        request: Request<authn_pb::GetDeviceAuthorizationRequest>,
    ) -> Result<Response<authn_pb::GetDeviceAuthorizationResponse>, Status> {
        let req = request.into_inner();
        let (ctx, record) = self
            .device_sign_in_for_caller(&req.user_code, "get_device_authorization")
            .await?;
        let user = self.approver_account(&ctx, now_unix()).await?;
        let step_up_required = record.status == STATUS_PENDING
            && self.approval_needs_step_up(&user, &ctx.auth_method).await?;
        Ok(Response::new(authn_pb::GetDeviceAuthorizationResponse {
            status: status_to_proto(&record.status) as i32,
            created_at: timestamp_from_unix(record.created_at_unix.max(0) as u64),
            expires_at: timestamp_from_unix(record.expires_at_unix.max(0) as u64),
            step_up_required,
            step_up_action: if step_up_required {
                APPROVE_ACTION.to_string()
            } else {
                String::new()
            },
            device_authorization_id: record.id,
            client_name: record.client_name,
            device_name: record.device_name,
            ip_address: record.ip_address,
            user_agent: record.user_agent,
            project_id: record.project_id,
        }))
    }

    pub(super) async fn approve_device_authorization_impl(
        &self,
        request: Request<authn_pb::ApproveDeviceAuthorizationRequest>,
    ) -> Result<Response<authn_pb::ApproveDeviceAuthorizationResponse>, Status> {
        let (metadata, _, req) = request.into_parts();
        let (ctx, record) = self
            .device_sign_in_for_caller(&req.user_code, "approve_device_authorization")
            .await?;
        if record.status != STATUS_PENDING {
            return Err(already_decided_status());
        }
        let now = now_unix();
        let user = self.approver_account(&ctx, now).await?;
        if !self
            .tenant_auth_policy(&user.tenant_id)
            .await?
            .device_sign_in_enabled
        {
            return Err(device_sign_in_disabled_status());
        }
        let session_ref = session_reference(&ctx.credential_id, &self.hash_key());
        if !self.approver_session_live(&session_ref, &user, now).await? {
            return Err(not_a_signed_in_person_status());
        }
        let step_up_token = req.step_up_token.trim();
        let mut mfa_satisfied = is_two_factor_method(&ctx.auth_method);
        // A token that is sent is always checked: a bad one is never ignored.
        if !step_up_token.is_empty() {
            let checked = self
                .check_step_up_impl(Request::new(authn_pb::CheckStepUpRequest {
                    action: APPROVE_ACTION.to_string(),
                    step_up_token: step_up_token.to_string(),
                    ..Default::default()
                }))
                .await?
                .into_inner();
            if !checked.satisfied {
                return Err(step_up_required_status(&checked.reason));
            }
            mfa_satisfied = true;
        } else if self.approval_needs_step_up(&user, &ctx.auth_method).await? {
            return Err(step_up_required_status("no step_up_token was sent"));
        }
        let decided_at = self
            .commit_decision(
                &record,
                &Decision {
                    status: STATUS_APPROVED,
                    user_id: &user.user_id,
                    project_id: &user.project_id,
                    auth_method: session_auth_method(&ctx.auth_method),
                    auth_time: self.caller_auth_time(&metadata, &ctx),
                    mfa_satisfied,
                    session_ref: &session_ref,
                },
            )
            .await?;
        Ok(Response::new(
            authn_pb::ApproveDeviceAuthorizationResponse {
                device_authorization_id: record.id,
                status: authn_entity_pb::DeviceAuthorizationStatus::Approved as i32,
                decided_at: timestamp_from_unix(decided_at.max(0) as u64),
            },
        ))
    }

    pub(super) async fn deny_device_authorization_impl(
        &self,
        request: Request<authn_pb::DenyDeviceAuthorizationRequest>,
    ) -> Result<Response<authn_pb::DenyDeviceAuthorizationResponse>, Status> {
        let req = request.into_inner();
        let (ctx, record) = self
            .device_sign_in_for_caller(&req.user_code, "deny_device_authorization")
            .await?;
        if record.status != STATUS_PENDING {
            return Err(already_decided_status());
        }
        let user = self.approver_account(&ctx, now_unix()).await?;
        let decided_at = self
            .commit_decision(
                &record,
                &Decision {
                    status: STATUS_DENIED,
                    user_id: &user.user_id,
                    project_id: &user.project_id,
                    auth_method: "",
                    auth_time: 0,
                    mfa_satisfied: false,
                    session_ref: "",
                },
            )
            .await?;
        Ok(Response::new(authn_pb::DenyDeviceAuthorizationResponse {
            device_authorization_id: record.id,
            status: authn_entity_pb::DeviceAuthorizationStatus::Denied as i32,
            decided_at: timestamp_from_unix(decided_at.max(0) as u64),
        }))
    }

    /// Write a decision and its audit event in one transaction.
    async fn commit_decision(
        &self,
        record: &DeviceRecord,
        decision: &Decision<'_>,
    ) -> Result<i64, Status> {
        let (topic, operation, reason_code) = if decision.status == STATUS_APPROVED {
            (
                TOPIC_DEVICE_SIGN_IN_APPROVED,
                "approve_device_sign_in",
                "device_sign_in_approved",
            )
        } else {
            (
                TOPIC_DEVICE_SIGN_IN_DENIED,
                "deny_device_sign_in",
                "device_sign_in_denied",
            )
        };
        let mut tx = self
            .require_pool()?
            .begin()
            .await
            .map_err(|err| device_store_status("device sign-in decision begin failed", err))?;
        let decided_at =
            decide_device_authorization(&mut *tx, &record.id, &record.tenant_id, decision)
                .await?
                .ok_or_else(already_decided_status)?;
        self.emit_event_in_tx(
            &mut *tx,
            build_decision_event(
                topic,
                record,
                decision.user_id,
                decision.project_id,
                operation,
                reason_code,
            ),
        )
        .await?;
        tx.commit()
            .await
            .map_err(|err| device_store_status("device sign-in decision commit failed", err))?;
        Ok(decided_at)
    }

    pub(super) async fn poll_device_authorization_impl(
        &self,
        request: Request<authn_pb::PollDeviceAuthorizationRequest>,
    ) -> Result<Response<authn_pb::PollDeviceAuthorizationResponse>, Status> {
        use authn_entity_pb::DevicePollStatus;
        let req = request.into_inner();
        let device_code = req.device_code.trim();
        if device_code.is_empty() {
            return Err(device_invalid_field("device_code", "is required"));
        }
        let ip_address = device_text(&req.ip_address, "ip_address", MAX_IP_CHARS)?;
        let user_agent = device_text(&req.user_agent, "user_agent", MAX_USER_AGENT_CHARS)?;
        if device_code.chars().count() > MAX_DEVICE_CODE_CHARS {
            self.metrics.record_auth_login(false);
            return Err(invalid_device_code_status());
        }
        let polled = poll_device_row(
            self.require_pool()?,
            &device_code_hash(device_code, &self.hash_key()),
        )
        .await?;
        let Some((decision, mut record)) = polled else {
            self.metrics.record_auth_login(false);
            return Err(invalid_device_code_status());
        };
        let answer = |status: DevicePollStatus, interval_seconds: i32| {
            Ok(Response::new(authn_pb::PollDeviceAuthorizationResponse {
                status: status as i32,
                interval_seconds,
                ..Default::default()
            }))
        };
        match decision {
            PollDecision::Invalid => {
                self.metrics.record_auth_login(false);
                return Err(invalid_device_code_status());
            }
            PollDecision::Expired => return answer(DevicePollStatus::Expired, 0),
            PollDecision::Denied => return answer(DevicePollStatus::AccessDenied, 0),
            PollDecision::SlowDown => {
                return answer(DevicePollStatus::SlowDown, record.interval_seconds);
            }
            PollDecision::Pending => {
                return answer(
                    DevicePollStatus::AuthorizationPending,
                    record.interval_seconds,
                );
            }
            PollDecision::Approved => {}
        }
        if !ip_address.is_empty() {
            record.ip_address = ip_address;
        }
        if !user_agent.is_empty() {
            record.user_agent = user_agent;
        }
        let signed_in = self.open_device_session(&record).await?;
        Ok(Response::new(poll_approved_response(signed_in)))
    }

    /// Open the session of an approved sign-in whose row was just CONSUMED.
    /// Anything may have changed since the approval, so every check runs again;
    /// a refusal is final and the device starts over.
    async fn open_device_session(
        &self,
        record: &DeviceRecord,
    ) -> Result<authn_pb::LoginResponse, Status> {
        let now = now_unix();
        let prior = match self.approved_account(record, now).await? {
            Ok(user) => user,
            Err(refusal) => {
                self.metrics.record_auth_login(false);
                self.audit_refused_device_session(record, refusal.reason_code)
                    .await;
                return Err(refusal.status);
            }
        };
        let mut user = prior.clone();
        user.last_login_at_unix = now;
        user.updated_at_unix = now;
        self.users
            .put_user(user.clone())
            .await
            .map_err(|err| authn_internal_status("device_sign_in_success_update", err))?;
        self.complete_sign_in_proven_at(
            user,
            SignIn {
                device_name: if record.device_name.is_empty() {
                    &record.client_name
                } else {
                    &record.device_name
                },
                ip_address: &record.ip_address,
                user_agent: &record.user_agent,
                device_id: &record.device_id,
                // Person accounts take their scopes from their role grants.
                requested_scopes: &[],
                token_auth_method: session_auth_method(&record.approver_auth_method),
                audit_auth_method: DEVICE_CODE_AUTH_METHOD,
                audit_reason_code: "device_sign_in_approved",
                restore_on_failure: Some(prior),
            },
            Some(record.approver_auth_time),
            now,
        )
        .await
    }

    /// The approver's account if it may still open the session.
    async fn approved_account(
        &self,
        record: &DeviceRecord,
        now: u64,
    ) -> Result<Result<UserRecord, Refusal>, Status> {
        let refuse = |reason_code: &'static str, status: Status| {
            Ok(Err(Refusal {
                reason_code,
                status,
            }))
        };
        let user = self
            .users
            .get_user_by_id_in_tenant(&record.decided_by_user_id, &record.tenant_id)
            .await
            .map_err(|err| authn_internal_status("device_sign_in_user_load", err))?
            .filter(|user| account_may_sign_in(user, now));
        let Some(user) = user else {
            return refuse("user_not_active", user_not_active_status());
        };
        if user.password_change_required_at_unix > 0 {
            return refuse(
                "password_change_required",
                super::login::password_change_required_status(),
            );
        }
        if user.project_id != record.project_id {
            return refuse("project_changed", project_mismatch_status());
        }
        if !self
            .tenant_auth_policy(&record.tenant_id)
            .await?
            .device_sign_in_enabled
        {
            return refuse("device_sign_in_disabled", device_sign_in_disabled_status());
        }
        if !record.approver_mfa_satisfied && self.second_factor_required(&user).await? {
            return refuse(
                "second_factor_required",
                step_up_required_status("two factors became required after the approval"),
            );
        }
        if !self
            .approver_session_live(&record.approver_session_ref, &user, now)
            .await?
        {
            return refuse(
                "approver_session_ended",
                authn_permission_policy_status(
                    "device_sign_in",
                    "approver_session_ended",
                    "the person who approved signed out before the device collected its session; start again",
                ),
            );
        }
        Ok(Ok(user))
    }

    async fn audit_refused_device_session(&self, record: &DeviceRecord, reason_code: &str) {
        self.emit_event(
            AuthEvent::new(
                topics::LOGIN_FAILED,
                record.decided_by_user_id.clone(),
                record.tenant_id.clone(),
                serde_json::json!({
                    "user_id": record.decided_by_user_id,
                    "device_authorization_id": record.id,
                    "ip_address": record.ip_address,
                    "stage": "device_sign_in",
                }),
            )
            .with_correlation(format!("device_sign_in:{}", record.id))
            .with_compliance(ComplianceEnvelope {
                actor: record.decided_by_user_id.clone(),
                target_resource: record.decided_by_user_id.clone(),
                operation: "login".to_string(),
                outcome: "failure".to_string(),
                reason_code: reason_code.to_string(),
                auth_method: DEVICE_CODE_AUTH_METHOD.to_string(),
                source_ip: record.ip_address.clone(),
                user_agent: record.user_agent.clone(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
    }
}

/// PollDeviceAuthorizationResponse carries LoginResponse's fields under the
/// same names and numbers.
fn poll_approved_response(
    signed_in: authn_pb::LoginResponse,
) -> authn_pb::PollDeviceAuthorizationResponse {
    authn_pb::PollDeviceAuthorizationResponse {
        user_id: signed_in.user_id,
        session_id: signed_in.session_id,
        access_token: signed_in.access_token,
        refresh_token: signed_in.refresh_token,
        access_token_expires_in: signed_in.access_token_expires_in,
        session_token: signed_in.session_token,
        csrf_token: signed_in.csrf_token,
        mfa_required: signed_in.mfa_required,
        mfa_otp_id: signed_in.mfa_otp_id,
        refresh_token_expires_in: signed_in.refresh_token_expires_in,
        session_public_id: signed_in.session_public_id,
        status: authn_entity_pb::DevicePollStatus::Approved as i32,
        interval_seconds: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::service::method_security::{
        scope_claim_context_for_test, test_claim_context,
    };
    use tonic::Code;

    fn svc() -> AuthnServiceImpl {
        AuthnServiceImpl::new(AuthnConfig::default(), SecurityConfig::default())
    }

    fn person() -> UserRecord {
        UserRecord {
            user_id: Uuid::new_v4().to_string(),
            account_kind: authn::AccountKind::Person,
            status: authn::AccountStatus::Active,
            tenant_id: "tenant-a".to_string(),
            ..UserRecord::default()
        }
    }

    #[test]
    fn user_codes_use_the_alphabet_and_survive_how_people_type_them() {
        for _ in 0..200 {
            let code = new_user_code();
            assert_eq!(code.len(), USER_CODE_CHARS);
            assert!(code.bytes().all(|b| USER_CODE_ALPHABET.contains(&b)));
            let shown = display_user_code(&code);
            assert_eq!(shown.len(), USER_CODE_CHARS + 1);
            let typed = format!(" {} ", shown.to_lowercase().replace('-', " - "));
            assert_eq!(normalize_user_code(&typed).expect("typed code"), code);
        }
    }

    #[test]
    fn a_malformed_user_code_is_refused_without_repeating_it() {
        // Too short, too long, a vowel, a digit, a non-ASCII letter, empty.
        for bad in [
            "BCDF",
            "BCDFGHJKL",
            "ABCD-FGHJ",
            "BCD1-FGHJ",
            "BCDÉ-FGHJ",
            "",
        ] {
            let err = normalize_user_code(bad).expect_err("malformed code");
            assert_eq!(err.code(), Code::InvalidArgument);
            assert!(bad.is_empty() || !err.message().contains(bad));
        }
    }

    #[test]
    fn stored_hashes_are_keyed_and_differ_per_code_kind() {
        let key = b"k1";
        assert_ne!(
            device_code_hash("BCDFGHJK", key),
            user_code_hash("BCDFGHJK", key)
        );
        assert_ne!(
            user_code_hash("BCDFGHJK", key),
            user_code_hash("BCDFGHJK", b"k2")
        );
        assert!(!user_code_hash("BCDFGHJK", key).contains("BCDFGHJK"));
    }

    #[test]
    fn poll_decisions_follow_the_row() {
        use PollDecision::*;
        for (status, expired, too_fast, expected) in [
            (STATUS_PENDING, false, false, Pending),
            (STATUS_PENDING, false, true, SlowDown),
            (STATUS_PENDING, true, false, Expired),
            (STATUS_APPROVED, false, false, Approved),
            (STATUS_APPROVED, false, true, SlowDown),
            // An approval nobody collected in time opens nothing.
            (STATUS_APPROVED, true, false, Expired),
            (STATUS_DENIED, false, true, Denied),
            // Used up: never "expired", never a second session.
            (STATUS_CONSUMED, false, false, Invalid),
            (STATUS_CONSUMED, true, true, Invalid),
            ("", false, false, Invalid),
        ] {
            assert_eq!(
                poll_decision(status, expired, too_fast),
                expected,
                "{status} expired={expired} too_fast={too_fast}"
            );
        }
    }

    #[test]
    fn slow_down_adds_five_seconds_up_to_the_maximum() {
        assert_eq!(slower_interval(5), 10);
        assert_eq!(slower_interval(58), MAX_POLL_INTERVAL_SECS);
        assert_eq!(slower_interval(i32::MAX), MAX_POLL_INTERVAL_SECS);
    }

    #[test]
    fn the_session_states_the_approvers_method_and_invents_none() {
        use crate::runtime::security::{acr_for_auth_method, amr_for_auth_method};
        for method in ["pwd", "pwd_totp", "webauthn", "oidc", "magic_link"] {
            assert_eq!(session_auth_method(method), method);
            assert!(amr_for_auth_method(method).is_some());
        }
        for unknown in ["refresh", "membership_exchange", "delegated_job", "", "x"] {
            assert_eq!(session_auth_method(unknown), DEVICE_CODE_AUTH_METHOD);
        }
        assert!(amr_for_auth_method(DEVICE_CODE_AUTH_METHOD).is_none());
        assert_eq!(acr_for_auth_method(DEVICE_CODE_AUTH_METHOD), "aal1");
    }

    #[test]
    fn only_accounts_that_could_sign_in_themselves_may_approve() {
        assert!(account_may_sign_in(&person(), 100));
        let cases = [
            UserRecord {
                account_kind: authn::AccountKind::ServiceAccount,
                ..person()
            },
            UserRecord {
                status: authn::AccountStatus::Suspended,
                ..person()
            },
            UserRecord {
                deleted_at_unix: 5,
                ..person()
            },
            UserRecord {
                locked_until_unix: 101,
                ..person()
            },
        ];
        for user in cases {
            assert!(!account_may_sign_in(&user, 100), "{user:?}");
        }
    }

    #[test]
    fn verification_uris_need_a_base_url() {
        assert_eq!(
            verification_uris("", "BCDF-GHJK"),
            (String::new(), String::new())
        );
        assert_eq!(
            verification_uris("https://app.example.com/auth/", "BCDF-GHJK"),
            (
                "https://app.example.com/auth/device".to_string(),
                "https://app.example.com/auth/device?user_code=BCDF-GHJK".to_string()
            )
        );
    }

    #[test]
    fn the_approvers_session_id_is_never_stored_raw() {
        let stored = session_reference("sess_secret", b"key");
        assert!(!stored.contains("sess_secret"));
        assert_eq!(stored, authn::hash_secret("sess_secret", b"key"));
        assert_eq!(
            session_reference(&authn::session_jti(&stored), b"key"),
            stored
        );
        assert_eq!(session_reference("rtf_family", b"key"), "rtf_family");
    }

    #[test]
    fn decision_events_name_the_sign_in_and_carry_no_code() {
        let record = DeviceRecord {
            id: Uuid::new_v4().to_string(),
            tenant_id: "tenant-a".to_string(),
            client_name: "Example CLI".to_string(),
            ..DeviceRecord::default()
        };
        let event = build_decision_event(
            TOPIC_DEVICE_SIGN_IN_APPROVED,
            &record,
            "user-1",
            "billing",
            "approve_device_sign_in",
            "device_sign_in_approved",
        );
        assert_eq!(event.document_id, record.id);
        let body = event.body.as_object().expect("object payload");
        assert!(!body.contains_key("user_code") && !body.contains_key("device_code"));
    }

    #[tokio::test]
    async fn start_refuses_bad_text_and_a_broker_without_sessions() {
        let start = |tenant: &str, client: String| authn_pb::StartDeviceAuthorizationRequest {
            tenant_hint: tenant.to_string(),
            client_name: client,
            ..Default::default()
        };
        for request in [
            start("", "Example CLI".to_string()),
            start("tenant-a", String::new()),
            start("tenant-a", "x".repeat(MAX_CLIENT_NAME_CHARS + 1)),
            start("tenant-a", "line\nbreak".to_string()),
        ] {
            let err = svc()
                .start_device_authorization_impl(Request::new(request))
                .await
                .expect_err("bad request");
            assert_eq!(err.code(), Code::InvalidArgument);
        }
        svc()
            .start_device_authorization_impl(Request::new(start(
                "tenant-a",
                "Example CLI".to_string(),
            )))
            .await
            .expect_err("sessions are off in the default config");
    }

    #[tokio::test]
    async fn only_a_persons_session_may_decide() {
        let approve = || async {
            svc()
                .approve_device_authorization_impl(Request::new(
                    authn_pb::ApproveDeviceAuthorizationRequest {
                        user_code: "BCDF-GHJK".to_string(),
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("not a person's session")
                .code()
        };
        // No verified caller at all.
        assert_eq!(approve().await, Code::PermissionDenied);
        let subject = Uuid::new_v4().to_string();
        let session = VerifiedClaimContext {
            credential_id: "sess_x".to_string(),
            ..test_claim_context(&subject, "tenant-a", "", &[], &[])
        };
        for ctx in [
            VerifiedClaimContext {
                service_identity: "svc".to_string(),
                ..session.clone()
            },
            VerifiedClaimContext {
                credential_id: "dlg_x".to_string(),
                ..session.clone()
            },
            VerifiedClaimContext {
                tenant_id: String::new(),
                ..session.clone()
            },
            VerifiedClaimContext {
                subject: "not-a-user-id".to_string(),
                ..session.clone()
            },
        ] {
            assert_eq!(
                scope_claim_context_for_test(ctx, approve()).await,
                Code::PermissionDenied
            );
        }
    }

    #[tokio::test]
    async fn poll_needs_a_device_code() {
        let err = svc()
            .poll_device_authorization_impl(Request::new(
                authn_pb::PollDeviceAuthorizationRequest::default(),
            ))
            .await
            .expect_err("device_code is required");
        assert_eq!(err.code(), Code::InvalidArgument);
        let err = svc()
            .poll_device_authorization_impl(Request::new(
                authn_pb::PollDeviceAuthorizationRequest {
                    device_code: "x".repeat(MAX_DEVICE_CODE_CHARS + 1),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("not a device code");
        assert_eq!(err.code(), Code::Unauthenticated);
    }
}
