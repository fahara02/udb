//! Guest passes: people without an account join ONE room.
//!
//! A pass is `udbgp_<pass id>.<secret>`. It is returned once by
//! `CreateGuestPass`; only its keyed hash is stored. `JoinRoomAsGuest` takes it
//! as the only credential, so a guest never holds a UDB bearer: the answer is a
//! short-lived LiveKit token for that room and that guest. Without a LiveKit SFU
//! a guest could not send or receive media (signaling needs a bearer), so the
//! join is refused before anything is written.

use super::*;
use crate::runtime::authn::{constant_time_eq, hash_secret};
use crate::runtime::service::native_helpers::{NativeEventContext, enqueue_outbox_event_in_tx};
use crate::runtime::system_scope;

const GUEST_PASS_MSG: &str = "udb.core.webrtc.entity.v1.GuestPass";
const GUEST_PASS_PREFIX: &str = "udbgp_";
const GUEST_PASS_TTL_SECS_DEFAULT: i64 = 24 * 3_600;
const GUEST_PASS_TTL_SECS_MAX: i64 = 30 * 24 * 3_600;
/// How long a guest may take to connect after joining. Short: a revoked pass
/// cannot recall a LiveKit token already handed out.
const GUEST_SFU_TOKEN_TTL_SECS: i64 = 300;
/// How long after a revocation the sweep still removes its guests from the SFU.
#[cfg(feature = "webrtc")]
const REVOKED_GUEST_SWEEP_SECS: f64 = 24.0 * 3_600.0;

const GUEST_PASS_CREATED_TOPIC: &str = "udb.webrtc.guest_pass.created.v1";
const GUEST_PASS_REVOKED_TOPIC: &str = "udb.webrtc.guest_pass.revoked.v1";

const GUEST_PASS_INVALID: &str = "GUEST_PASS_INVALID";
const GUEST_PASS_EXPIRED: &str = "GUEST_PASS_EXPIRED";
const GUEST_PASS_REVOKED: &str = "GUEST_PASS_REVOKED";
const GUEST_PASS_USED_UP: &str = "GUEST_PASS_USED_UP";

/// The key guest passes are hashed with: the session hash secret, as for every
/// other bearer secret UDB stores a hash of.
pub(super) fn guest_pass_key_from_env() -> Vec<u8> {
    crate::runtime::authn::AuthnConfig::from_env()
        .session_hash_secret
        .trim()
        .as_bytes()
        .to_vec()
}

fn guest_pass_model() -> NativeModel {
    native_model(
        GUEST_PASS_MSG,
        &[
            "guest_pass_id",
            "tenant_id",
            "room_id",
            "label",
            "token_hash",
            "max_uses",
            "use_count",
            "expires_at",
            "created_by",
            "revoked_by",
            "revoked_at",
            "last_used_at",
            "wait_for_member",
            "needs_admission",
            "created_at",
            "updated_at",
        ],
    )
}

/// The one refusal for a pass that is malformed, unknown or has a wrong secret:
/// it does not say which.
fn guest_pass_invalid_status() -> Status {
    webrtc_policy_status_with_code_and_reason(
        tonic::Code::PermissionDenied,
        "join_room_as_guest",
        "guest_pass_invalid",
        "the guest pass is not valid",
        GUEST_PASS_INVALID,
    )
}

/// Why a genuine pass admits nobody now. Only told to a holder of the pass.
fn guest_pass_closed_status(state: GuestPassState) -> Status {
    let (decision, message, reason) = match state {
        GuestPassState::Revoked => (
            "guest_pass_revoked",
            "the guest pass was revoked",
            GUEST_PASS_REVOKED,
        ),
        GuestPassState::Expired => (
            "guest_pass_expired",
            "the guest pass has expired",
            GUEST_PASS_EXPIRED,
        ),
        GuestPassState::UsedUp | GuestPassState::Active => (
            "guest_pass_used_up",
            "the guest pass has been used as often as it allows",
            GUEST_PASS_USED_UP,
        ),
    };
    webrtc_policy_status_with_reason("join_room_as_guest", decision, message, reason)
}

fn guest_pass_not_found_status() -> Status {
    webrtc_schema_not_found_status(
        "revoke_guest_pass",
        "webrtc_guest_pass_not_found",
        "guest pass not found",
    )
}

fn guest_media_unavailable_status() -> Status {
    webrtc_capability_status_with_reason(
        "join_room_as_guest",
        "webrtc_sfu",
        "guests need a LiveKit SFU: set UDB_LIVEKIT_URL, UDB_LIVEKIT_API_KEY and \
         UDB_LIVEKIT_API_SECRET on a broker built with the `webrtc` feature",
        SFU_NOT_AVAILABLE,
    )
}

fn new_guest_token(pass_id: Uuid) -> String {
    format!(
        "{GUEST_PASS_PREFIX}{}.{}{}",
        pass_id.simple(),
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

/// The pass id inside a presented token; `None` when it is not a guest pass.
fn guest_token_pass_id(token: &str) -> Option<Uuid> {
    let (id, secret) = token.strip_prefix(GUEST_PASS_PREFIX)?.split_once('.')?;
    if secret.len() != 64 || !secret.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Uuid::parse_str(id).ok()
}

fn guest_pass_ttl_secs(raw: i64) -> Result<i64, Status> {
    match raw {
        0 => Ok(GUEST_PASS_TTL_SECS_DEFAULT),
        1..=GUEST_PASS_TTL_SECS_MAX => Ok(raw),
        _ => Err(webrtc_validation_fields(
            format!("ttl_seconds must be between 0 and {GUEST_PASS_TTL_SECS_MAX}"),
            [("ttl_seconds", "must be 0 (24 hours) or at most 30 days")],
        )),
    }
}

/// Trimmed text of at most 255 characters without control characters.
fn guest_text(raw: &str, field: &'static str, required: bool) -> Result<String, Status> {
    let value = raw.trim();
    if required && value.is_empty() {
        return Err(webrtc_validation_fields(
            format!("{field} is required"),
            [(field, "must not be empty")],
        ));
    }
    if value.chars().count() > 255 || value.chars().any(char::is_control) {
        return Err(webrtc_validation_fields(
            format!("{field} is not acceptable"),
            [(
                field,
                "must be at most 255 characters without control characters",
            )],
        ));
    }
    Ok(value.to_string())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GuestPassState {
    Active,
    Expired,
    Revoked,
    UsedUp,
}

impl GuestPassState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Expired => "EXPIRED",
            Self::Revoked => "REVOKED",
            Self::UsedUp => "USED_UP",
        }
    }
}

struct GuestPassRecord {
    guest_pass_id: String,
    tenant_id: String,
    room_id: String,
    label: String,
    token_hash: String,
    max_uses: i32,
    use_count: i32,
    expires_at: i64,
    created_at: i64,
    created_by: String,
    revoked_at: i64,
    revoked_by: String,
    last_used_at: i64,
    wait_for_member: bool,
    needs_admission: bool,
}

fn optional_timestamp(seconds: i64) -> Option<prost_types::Timestamp> {
    (seconds > 0).then_some(prost_types::Timestamp { seconds, nanos: 0 })
}

impl GuestPassRecord {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, Status> {
        let map = |err: sqlx::Error| {
            webrtc_internal_status(
                "decode_guest_pass",
                format!("decode guest pass failed: {err}"),
            )
        };
        Ok(Self {
            guest_pass_id: row.try_get("guest_pass_id").map_err(map)?,
            tenant_id: row.try_get("tenant_id").map_err(map)?,
            room_id: row.try_get("room_id").map_err(map)?,
            label: row.try_get("label").map_err(map)?,
            token_hash: row.try_get("token_hash").map_err(map)?,
            max_uses: row.try_get("max_uses").map_err(map)?,
            use_count: row.try_get("use_count").map_err(map)?,
            expires_at: row.try_get("expires_at_unix").map_err(map)?,
            created_at: row.try_get("created_at_unix").map_err(map)?,
            created_by: row.try_get("created_by").map_err(map)?,
            revoked_at: row.try_get("revoked_at_unix").map_err(map)?,
            revoked_by: row.try_get("revoked_by").map_err(map)?,
            last_used_at: row.try_get("last_used_at_unix").map_err(map)?,
            wait_for_member: row.try_get("wait_for_member").map_err(map)?,
            needs_admission: row.try_get("needs_admission").map_err(map)?,
        })
    }

    fn state(&self, now: i64) -> GuestPassState {
        if self.revoked_at > 0 {
            GuestPassState::Revoked
        } else if self.expires_at <= now {
            GuestPassState::Expired
        } else if self.max_uses > 0 && self.use_count >= self.max_uses {
            GuestPassState::UsedUp
        } else {
            GuestPassState::Active
        }
    }

    fn to_info(&self, now: i64) -> webrtc_pb::GuestPassInfo {
        webrtc_pb::GuestPassInfo {
            guest_pass_id: self.guest_pass_id.clone(),
            tenant_id: self.tenant_id.clone(),
            room_id: self.room_id.clone(),
            label: self.label.clone(),
            max_uses: self.max_uses,
            use_count: self.use_count,
            expires_at: optional_timestamp(self.expires_at),
            created_at: optional_timestamp(self.created_at),
            created_by: self.created_by.clone(),
            revoked_at: optional_timestamp(self.revoked_at),
            revoked_by: self.revoked_by.clone(),
            last_used_at: optional_timestamp(self.last_used_at),
            status: self.state(now).as_str().to_string(),
            wait_for_member: self.wait_for_member,
            needs_admission: self.needs_admission,
        }
    }
}

fn guest_pass_projection(m: &NativeModel) -> String {
    [
        m.text("guest_pass_id"),
        m.text("tenant_id"),
        m.text("room_id"),
        m.text_or_empty("label"),
        m.text_or_empty("token_hash"),
        m.q("max_uses"),
        m.q("use_count"),
        m.timestamp_unix_as("expires_at", "expires_at_unix"),
        m.timestamp_unix_as("created_at", "created_at_unix"),
        m.text_or_empty("created_by"),
        m.timestamp_unix_as("revoked_at", "revoked_at_unix"),
        m.text_or_empty("revoked_by"),
        m.timestamp_unix_as("last_used_at", "last_used_at_unix"),
        m.q("wait_for_member"),
        m.q("needs_admission"),
    ]
    .join(", ")
}

/// Take one use of a pass, in the transaction that inserts the guest. The row
/// lock orders a join against a concurrent revocation. `false`: the pass admits
/// nobody any more.
pub(super) async fn claim_guest_pass_use(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    guest_pass_id: Uuid,
) -> Result<bool, Status> {
    let m = guest_pass_model();
    let claimed = sqlx::query(&format!(
        "UPDATE {rel} SET {uses} = {uses} + 1, {last_used} = now(), {updated} = now() \
         WHERE {id} = $1::UUID AND {tenant} = $2::UUID AND {revoked} IS NULL \
           AND {expires} > now() AND ({max} = 0 OR {uses} < {max})",
        rel = m.relation,
        uses = m.q("use_count"),
        last_used = m.q("last_used_at"),
        updated = m.q("updated_at"),
        id = m.q("guest_pass_id"),
        tenant = m.q("tenant_id"),
        revoked = m.q("revoked_at"),
        expires = m.q("expires_at"),
        max = m.q("max_uses"),
    ))
    .bind(guest_pass_id)
    .bind(tenant_id)
    .execute(conn)
    .await
    .map_err(|err| {
        webrtc_internal_status(
            "join_room_as_guest",
            format!("claim guest pass use failed: {err}"),
        )
    })?;
    Ok(claimed.rows_affected() == 1)
}

/// Lock the pass of a guest who comes back, so a revocation in flight is either
/// seen here or finds the guest. Expiry and the number of uses count joins, not
/// returns. Answers whether the pass waits for a member.
pub(super) async fn lock_returning_pass(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    guest_pass_id: Uuid,
) -> Result<bool, Status> {
    let m = guest_pass_model();
    let wait: Option<bool> = sqlx::query_scalar(&format!(
        "SELECT {wait} FROM {rel} WHERE {id} = $1::UUID AND {tenant} = $2::UUID \
           AND {revoked} IS NULL FOR SHARE",
        wait = m.q("wait_for_member"),
        rel = m.relation,
        id = m.q("guest_pass_id"),
        tenant = m.q("tenant_id"),
        revoked = m.q("revoked_at"),
    ))
    .bind(guest_pass_id)
    .bind(tenant_id)
    .fetch_optional(conn)
    .await
    .map_err(|err| {
        webrtc_internal_status(
            "join_room_as_guest",
            format!("guest pass lookup failed: {err}"),
        )
    })?;
    wait.ok_or_else(|| guest_pass_closed_status(GuestPassState::Revoked))
}

/// The passes of a room whose guests wait for a member.
pub(super) fn waiting_pass_ids_sql(room: &str, tenant: &str) -> String {
    let m = guest_pass_model();
    format!(
        "SELECT {id} FROM {rel} WHERE {room_id} = {room} AND {tenant_id} = {tenant} AND {wait}",
        id = m.q("guest_pass_id"),
        rel = m.relation,
        room_id = m.q("room_id"),
        tenant_id = m.q("tenant_id"),
        wait = m.q("wait_for_member"),
    )
}

pub(super) fn guest_pass_exhausted_status() -> Status {
    guest_pass_closed_status(GuestPassState::UsedUp)
}

impl WebrtcServiceImpl {
    fn require_guest_pass_key(&self) -> Result<&[u8], Status> {
        if self.guest_pass_key.is_empty() {
            return Err(webrtc_capability_status(
                "guest_pass",
                "session_hash_secret",
                "guest passes need UDB_SESSION_HASH_SECRET to be set",
            ));
        }
        Ok(&self.guest_pass_key)
    }

    async fn emit_guest_pass_event(
        &self,
        conn: &mut sqlx::PgConnection,
        topic: &str,
        record: &GuestPassRecord,
        extra: serde_json::Value,
    ) -> Result<(), Status> {
        let mut payload = serde_json::json!({
            "guest_pass_id": record.guest_pass_id,
            "room_id": record.room_id,
            "tenant_id": record.tenant_id,
            "expires_at_unix": record.expires_at,
            "max_uses": record.max_uses,
        });
        if let (Some(target), Some(source)) = (payload.as_object_mut(), extra.as_object()) {
            target.extend(source.clone());
        }
        enqueue_outbox_event_in_tx(
            conn,
            self.outbox_relation.as_deref(),
            topic,
            &record.room_id,
            &record.tenant_id,
            "",
            payload,
            NativeEventContext {
                target_resource: format!("webrtc.guest_pass/{}", record.guest_pass_id),
                ..NativeEventContext::default()
            },
        )
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "guest_pass_event",
                format!("guest pass event enqueue failed: {err}"),
            )
        })
    }

    pub(super) async fn create_guest_pass_impl(
        &self,
        request: Request<webrtc_pb::CreateGuestPassRequest>,
    ) -> Result<Response<webrtc_pb::CreateGuestPassResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
        let room_id = parse_uuid("room_id", &req.room_id)?;
        let label = guest_text(&req.label, "label", false)?;
        let ttl = guest_pass_ttl_secs(req.ttl_seconds)?;
        if req.max_uses < 0 {
            return Err(webrtc_validation_fields(
                "max_uses must not be negative",
                [("max_uses", "must be 0 (any number) or more")],
            ));
        }
        let key = self.require_guest_pass_key()?;
        let _admit = self.admit(&req.tenant_id).await?;
        let pool = self.require_pool()?;
        let guest_pass_id = Uuid::new_v4();
        let token = new_guest_token(guest_pass_id);
        let created_by = crate::runtime::service::method_security::current_claim_context().subject;
        let fail = |step: &str, err: sqlx::Error| {
            webrtc_internal_status(
                "create_guest_pass",
                format!("create guest pass {step} failed: {err}"),
            )
        };
        let m = guest_pass_model();
        let rm = room_model();
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        // The pass exists only for an open room of this tenant.
        let row = sqlx::query(&format!(
            "INSERT INTO {rel} ({id}, {tenant}, {room}, {label}, {hash}, {max}, {expires}, {by}, {wait}, {admission}) \
             SELECT $1::UUID, r.{rtenant}, r.{rroom}, $4, $5, $6, \
                    now() + make_interval(secs => $7::DOUBLE PRECISION), $8, $9, $10 \
             FROM {rooms} r WHERE r.{rroom} = $3::UUID AND r.{rtenant} = $2::UUID \
               AND r.{rdeleted} IS NULL AND r.{rstate} <> 'CLOSED' \
             RETURNING {projection}",
            rel = m.relation,
            id = m.q("guest_pass_id"),
            tenant = m.q("tenant_id"),
            room = m.q("room_id"),
            label = m.q("label"),
            hash = m.q("token_hash"),
            max = m.q("max_uses"),
            expires = m.q("expires_at"),
            by = m.q("created_by"),
            wait = m.q("wait_for_member"),
            admission = m.q("needs_admission"),
            rooms = rm.relation,
            rroom = rm.q("room_id"),
            rtenant = rm.q("tenant_id"),
            rdeleted = rm.q("deleted_at"),
            rstate = rm.q("state"),
            projection = guest_pass_projection(&m),
        ))
        .bind(guest_pass_id)
        .bind(tenant_id)
        .bind(room_id)
        .bind(&label)
        .bind(hash_secret(&token, key))
        .bind(req.max_uses)
        .bind(ttl as f64)
        .bind(created_by.trim())
        .bind(req.wait_for_member)
        .bind(req.needs_admission)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| fail("insert", err))?
        .ok_or_else(|| {
            webrtc_schema_not_found_status(
                "create_guest_pass",
                "webrtc_room_not_found",
                "room not found or closed",
            )
        })?;
        let record = GuestPassRecord::from_row(&row)?;
        self.emit_guest_pass_event(
            &mut tx,
            GUEST_PASS_CREATED_TOPIC,
            &record,
            serde_json::json!({ "created_by": record.created_by }),
        )
        .await?;
        tx.commit().await.map_err(|err| fail("commit", err))?;
        Ok(Response::new(webrtc_pb::CreateGuestPassResponse {
            guest_pass: Some(record.to_info(chrono::Utc::now().timestamp())),
            guest_token: token,
            error: None,
        }))
    }

    pub(super) async fn list_guest_passes_impl(
        &self,
        request: Request<webrtc_pb::ListGuestPassesRequest>,
    ) -> Result<Response<webrtc_pb::ListGuestPassesResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
        let room_id = parse_uuid("room_id", &req.room_id)?;
        let _admit = self.admit_read(&req.tenant_id).await?;
        let pool = self.require_pool()?;
        let window = native_offset_page_window(1, req.page_size, &req.page_token, 50);
        let m = guest_pass_model();
        let rows = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {tenant} = $1::UUID AND {room} = $2::UUID \
             ORDER BY {created} DESC, {id} LIMIT $3 OFFSET $4",
            projection = guest_pass_projection(&m),
            rel = m.relation,
            tenant = m.q("tenant_id"),
            room = m.q("room_id"),
            created = m.q("created_at"),
            id = m.q("guest_pass_id"),
        ))
        .bind(tenant_id)
        .bind(room_id)
        .bind(window.limit_i64())
        .bind(window.offset_i64())
        .fetch_all(system_scope::tenant(pool, &tenant_id.to_string()))
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "list_guest_passes",
                format!("list guest passes failed: {err}"),
            )
        })?;
        let now = chrono::Utc::now().timestamp();
        let guest_passes = rows
            .iter()
            .map(|row| GuestPassRecord::from_row(row).map(|record| record.to_info(now)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(webrtc_pb::ListGuestPassesResponse {
            next_page_token: native_next_page_token(
                window.offset,
                window.limit,
                guest_passes.len(),
            ),
            guest_passes,
            error: None,
        }))
    }

    pub(super) async fn revoke_guest_pass_impl(
        &self,
        request: Request<webrtc_pb::RevokeGuestPassRequest>,
    ) -> Result<Response<webrtc_pb::RevokeGuestPassResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
        let guest_pass_id = parse_uuid("guest_pass_id", &req.guest_pass_id)?;
        let _admit = self.admit(&req.tenant_id).await?;
        let pool = self.require_pool()?;
        let revoked_by = crate::runtime::service::method_security::current_claim_context().subject;
        let fail = |step: &str, err: sqlx::Error| {
            webrtc_internal_status(
                "revoke_guest_pass",
                format!("revoke guest pass {step} failed: {err}"),
            )
        };
        let m = guest_pass_model();
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        // Lock the pass first, as a join does: a join in flight is either seen
        // below or finds the pass revoked.
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} \
             WHERE {id} = $1::UUID AND {tenant} = $2::UUID FOR UPDATE",
            projection = guest_pass_projection(&m),
            rel = m.relation,
            id = m.q("guest_pass_id"),
            tenant = m.q("tenant_id"),
        ))
        .bind(guest_pass_id)
        .bind(tenant_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| fail("lookup", err))?
        .ok_or_else(guest_pass_not_found_status)?;
        let mut record = GuestPassRecord::from_row(&row)?;
        let newly_revoked = record.revoked_at == 0;
        if newly_revoked {
            let row = sqlx::query(&format!(
                "UPDATE {rel} SET {revoked} = now(), {by} = $3, {updated} = now() \
                 WHERE {id} = $1::UUID AND {tenant} = $2::UUID RETURNING {projection}",
                rel = m.relation,
                revoked = m.q("revoked_at"),
                by = m.q("revoked_by"),
                updated = m.q("updated_at"),
                id = m.q("guest_pass_id"),
                tenant = m.q("tenant_id"),
                projection = guest_pass_projection(&m),
            ))
            .bind(guest_pass_id)
            .bind(tenant_id)
            .bind(revoked_by.trim())
            .fetch_one(&mut *tx)
            .await
            .map_err(|err| fail("update", err))?;
            record = GuestPassRecord::from_row(&row)?;
        }

        // Every guest of the pass who has not left, also one the sweep already
        // counted out: that guest may still hold a LiveKit token. A place in the
        // room is given back only for those still counted in.
        let mut closed: Vec<(String, bool)> = Vec::new();
        if !req.keep_connected {
            let pm = peer_model();
            let rows = sqlx::query(&format!(
                "WITH guests AS (SELECT {peer} AS guest_peer_id, {state} AS old_state FROM {rel} \
                    WHERE {pass} = $1::UUID AND {tenant} = $2::UUID AND {deleted} IS NULL \
                      AND {state} <> 'CLOSED' ORDER BY {peer} FOR UPDATE) \
                 UPDATE {rel} p SET {state} = 'CLOSED', \
                    {left} = COALESCE(p.{left}, CURRENT_TIMESTAMP), {deleted} = CURRENT_TIMESTAMP \
                 FROM guests g WHERE p.{peer} = g.guest_peer_id \
                 RETURNING p.{peer}::TEXT AS peer_id, g.old_state = 'CONNECTED' AS was_connected",
                rel = pm.relation,
                peer = pm.q("peer_id"),
                state = pm.q("state"),
                pass = pm.q("guest_pass_id"),
                tenant = pm.q("tenant_id"),
                deleted = pm.q("deleted_at"),
                left = pm.q("left_at"),
            ))
            .bind(guest_pass_id)
            .bind(tenant_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(|err| fail("guest removal", err))?;
            for row in &rows {
                closed.push((
                    row.try_get("peer_id").map_err(|err| fail("decode", err))?,
                    row.try_get("was_connected")
                        .map_err(|err| fail("decode", err))?,
                ));
            }
            let connected = closed.iter().filter(|(_, connected)| *connected).count() as i32;
            if connected > 0 {
                let rm = room_model();
                sqlx::query(&format!(
                    "UPDATE {rel} SET {count} = GREATEST({count} - $3, 0) \
                     WHERE {room} = $1::UUID AND {tenant} = $2::UUID AND {deleted} IS NULL",
                    rel = rm.relation,
                    count = rm.q("participant_count"),
                    room = rm.q("room_id"),
                    tenant = rm.q("tenant_id"),
                    deleted = rm.q("deleted_at"),
                ))
                .bind(parse_uuid("room_id", &record.room_id)?)
                .bind(tenant_id)
                .bind(connected)
                .execute(&mut *tx)
                .await
                .map_err(|err| fail("place release", err))?;
            }
        }
        if newly_revoked {
            self.emit_guest_pass_event(
                &mut tx,
                GUEST_PASS_REVOKED_TOPIC,
                &record,
                serde_json::json!({
                    "revoked_by": record.revoked_by,
                    "removed_peer_count": closed.len(),
                }),
            )
            .await?;
        }
        tx.commit().await.map_err(|err| fail("commit", err))?;

        for (peer_id, was_connected) in &closed {
            if *was_connected {
                self.announce_peer_left(
                    pool,
                    &record.tenant_id,
                    &record.room_id,
                    peer_id,
                    Some(GUEST_PASS_REVOKED),
                )
                .await;
                continue;
            }
            #[cfg(feature = "webrtc")]
            self.sfu_kick_peer(&record.tenant_id, &record.room_id, peer_id)
                .await;
        }
        Ok(Response::new(webrtc_pb::RevokeGuestPassResponse {
            guest_pass: Some(record.to_info(chrono::Utc::now().timestamp())),
            removed_peer_count: closed.iter().filter(|(_, connected)| *connected).count() as i32,
            error: None,
        }))
    }

    pub(super) async fn join_room_as_guest_impl(
        &self,
        request: Request<webrtc_pb::JoinRoomAsGuestRequest>,
    ) -> Result<Response<webrtc_pb::JoinRoomAsGuestResponse>, Status> {
        let req = request.into_inner();
        let resuming = !req.resume_token.trim().is_empty();
        let display_name = guest_text(&req.display_name, "display_name", !resuming)?;
        let user_agent = guest_text(&req.user_agent, "user_agent", false)?;
        let key = self.require_guest_pass_key()?;
        let token = req.guest_token.trim();
        let guest_pass_id = guest_token_pass_id(token).ok_or_else(guest_pass_invalid_status)?;
        let pool = self.require_pool()?;
        let m = guest_pass_model();
        // The tenant is not known before the pass is: look it up by id alone.
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {id} = $1::UUID",
            projection = guest_pass_projection(&m),
            rel = m.relation,
            id = m.q("guest_pass_id"),
        ))
        .bind(guest_pass_id)
        .fetch_optional(system_scope::system(pool))
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "join_room_as_guest",
                format!("guest pass lookup failed: {err}"),
            )
        })?
        .ok_or_else(guest_pass_invalid_status)?;
        let record = GuestPassRecord::from_row(&row)?;
        if record.token_hash.is_empty()
            || !constant_time_eq(&hash_secret(token, key), &record.token_hash)
        {
            return Err(guest_pass_invalid_status());
        }
        if resuming {
            return self
                .return_guest(record, guest_pass_id, &req.resume_token)
                .await;
        }
        let now = chrono::Utc::now().timestamp();
        let state = record.state(now);
        if state != GuestPassState::Active {
            return Err(guest_pass_closed_status(state));
        }
        let _admit = self.admit(&record.tenant_id).await?;

        // Mint first: a guest who cannot get media must not take a place or a use.
        let peer_id = Uuid::new_v4().to_string();
        let media = self
            .guest_media(
                &record,
                &peer_id,
                &display_name,
                webrtc_entity_pb::PeerRole::Guest,
                now,
            )
            .await?;
        self.join_room_inner(JoinInput {
            tenant_id: &record.tenant_id,
            room_id: &record.room_id,
            peer_id: &peer_id,
            display_name: &display_name,
            metadata: "",
            user_agent: &user_agent,
            guest_pass_id: Some(guest_pass_id),
            wait_for_member: record.wait_for_member,
            role: webrtc_entity_pb::PeerRole::Guest,
            person_id: "",
            take_over: false,
            needs_admission: record.needs_admission,
        })
        .await?;
        let waiting = record.needs_admission;
        Ok(Self::guest_answer(record, peer_id, media, waiting))
    }

    /// The same guest again, after a reload or a lost network.
    async fn return_guest(
        &self,
        record: GuestPassRecord,
        guest_pass_id: Uuid,
        resume_token: &str,
    ) -> Result<Response<webrtc_pb::JoinRoomAsGuestResponse>, Status> {
        let peer_id = self.verified_resume_peer(resume_token, "join_room_as_guest")?;
        let _admit = self.admit(&record.tenant_id).await?;
        let peer = self
            .return_peer(
                parse_uuid("tenant_id", &record.tenant_id)?,
                peer_id,
                Some(guest_pass_id),
            )
            .await?;
        let waiting = peer.state == webrtc_entity_pb::PeerState::Waiting as i32;
        let media = self
            .guest_media(
                &record,
                &peer.peer_id,
                &peer.display_name,
                webrtc_entity_pb::PeerRole::try_from(peer.role).unwrap_or_default(),
                chrono::Utc::now().timestamp(),
            )
            .await?;
        Ok(Self::guest_answer(record, peer.peer_id, media, waiting))
    }

    fn guest_answer(
        record: GuestPassRecord,
        peer_id: String,
        media: sessions::SessionMedia,
        waiting: bool,
    ) -> Response<webrtc_pb::JoinRoomAsGuestResponse> {
        Response::new(webrtc_pb::JoinRoomAsGuestResponse {
            room_id: record.room_id,
            peer_id,
            guest_pass_id: record.guest_pass_id,
            sfu_url: if waiting {
                String::new()
            } else {
                media.sfu_url
            },
            sfu_join_token: if waiting {
                String::new()
            } else {
                media.sfu_join_token
            },
            sfu_token_expires_at: media.sfu_token_expires_at.filter(|_| !waiting),
            error: None,
            waiting,
            ice_servers: if waiting {
                Vec::new()
            } else {
                media.ice_servers
            },
            resume_token: media.resume_token,
        })
    }

    /// What the guest connects with, or the refusal naming what is missing.
    async fn guest_media(
        &self,
        record: &GuestPassRecord,
        peer_id: &str,
        display_name: &str,
        role: webrtc_entity_pb::PeerRole,
        now: i64,
    ) -> Result<sessions::SessionMedia, Status> {
        let media = self
            .session_media(
                sessions::SessionPeer {
                    tenant_id: &record.tenant_id,
                    room_id: &record.room_id,
                    peer_id,
                    display_name,
                    guest: true,
                    role,
                    // Minted also for a guest who waits, so that a server that
                    // cannot carry the call refuses at once.
                    waiting: false,
                },
                self.session_ttl(0),
                GUEST_SFU_TOKEN_TTL_SECS,
                now,
            )
            .await?;
        if media.sfu_join_token.is_empty() {
            return Err(guest_media_unavailable_status());
        }
        Ok(media)
    }

    /// Remove whoever was put out of a call and came back into the SFU room with a
    /// LiveKit token from before: guests of a revoked pass, people a host removed,
    /// a device another one replaced.
    #[cfg(feature = "webrtc")]
    pub(super) async fn evict_put_out_peers(&self) -> Result<(), Status> {
        let Some(bridge) = self.sfu_bridge.as_ref() else {
            return Ok(());
        };
        let pool = self.require_pool()?;
        let m = guest_pass_model();
        let pm = peer_model();
        let rows = sqlx::query(&format!(
            "SELECT p.{peer}::TEXT AS peer_id, p.{room}::TEXT AS room_id, \
                    p.{tenant}::TEXT AS tenant_id \
             FROM {peers} p \
             WHERE p.{state} = 'CLOSED' AND ( \
               p.{pass} IN (SELECT g.{gid} FROM {passes} g \
                 WHERE g.{revoked} > now() - make_interval(secs => $1::DOUBLE PRECISION)) \
               OR (p.{reason} IN ('REMOVED', 'REPLACED') \
                 AND p.{left} > now() - make_interval(secs => $1::DOUBLE PRECISION))) \
             ORDER BY p.{left} DESC LIMIT $2",
            peer = pm.q("peer_id"),
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            passes = m.relation,
            peers = pm.relation,
            pass = pm.q("guest_pass_id"),
            gid = m.q("guest_pass_id"),
            reason = pm.q("left_reason"),
            revoked = m.q("revoked_at"),
            state = pm.q("state"),
            left = pm.q("left_at"),
        ))
        .bind(REVOKED_GUEST_SWEEP_SECS)
        .bind(STALE_PEER_REAP_BATCH_SIZE)
        .fetch_all(system_scope::system(pool))
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "evict_put_out_peers",
                format!("list revoked guests failed: {err}"),
            )
        })?;
        for ((tenant_id, room_id), peers) in peers_by_room(&rows) {
            match bridge.connected_peers(&tenant_id, &room_id).await {
                Ok(Some(present)) => {
                    for peer_id in peers.iter().filter(|peer| present.contains(*peer)) {
                        self.sfu_kick_peer(&tenant_id, &room_id, peer_id).await;
                    }
                }
                Ok(None) => return Ok(()),
                Err(err) => {
                    tracing::warn!(room_id, error = %err, "could not check a room for revoked guests");
                }
            }
        }
        Ok(())
    }
}

/// `(tenant, room) -> peers` of rows with those three text columns.
#[cfg(feature = "webrtc")]
pub(super) fn peers_by_room(
    rows: &[sqlx::postgres::PgRow],
) -> std::collections::BTreeMap<(String, String), Vec<String>> {
    let mut rooms = std::collections::BTreeMap::<_, Vec<String>>::new();
    for row in rows {
        let text = |name: &str| row.try_get::<String, _>(name).unwrap_or_default();
        rooms
            .entry((text("tenant_id"), text("room_id")))
            .or_default()
            .push(text("peer_id"));
    }
    rooms
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> GuestPassRecord {
        GuestPassRecord {
            guest_pass_id: String::new(),
            tenant_id: String::new(),
            room_id: String::new(),
            label: String::new(),
            token_hash: String::new(),
            max_uses: 0,
            use_count: 9,
            expires_at: 100,
            created_at: 1,
            created_by: String::new(),
            revoked_at: 0,
            revoked_by: String::new(),
            last_used_at: 0,
            wait_for_member: false,
            needs_admission: false,
        }
    }

    #[test]
    fn a_token_names_its_pass_and_anything_else_is_no_pass() {
        let id = Uuid::new_v4();
        let token = new_guest_token(id);
        assert_eq!(guest_token_pass_id(&token), Some(id));
        assert_ne!(token, new_guest_token(id));
        for wrong in [
            "",
            "udbgp_",
            &token[1..],
            &token[..token.len() - 1],
            &token.replace('.', ""),
            &format!("{token}0"),
        ] {
            assert_eq!(guest_token_pass_id(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn a_pass_admits_until_it_is_revoked_expired_or_used_up() {
        let mut pass = record();
        assert_eq!(pass.state(99), GuestPassState::Active);
        assert_eq!(pass.state(100), GuestPassState::Expired);
        pass.max_uses = 10;
        assert_eq!(pass.state(99), GuestPassState::Active);
        pass.use_count = 10;
        assert_eq!(pass.state(99), GuestPassState::UsedUp);
        pass.revoked_at = 5;
        assert_eq!(pass.state(100), GuestPassState::Revoked);
    }

    #[test]
    fn limits_are_refused_not_clamped() {
        assert_eq!(guest_pass_ttl_secs(0).unwrap(), GUEST_PASS_TTL_SECS_DEFAULT);
        assert_eq!(guest_pass_ttl_secs(60).unwrap(), 60);
        assert!(guest_pass_ttl_secs(-1).is_err());
        assert!(guest_pass_ttl_secs(GUEST_PASS_TTL_SECS_MAX + 1).is_err());
        assert_eq!(guest_text("  Rina ", "display_name", true).unwrap(), "Rina");
        assert!(guest_text(" ", "display_name", true).is_err());
        assert!(guest_text("a\nb", "display_name", true).is_err());
        assert!(guest_text(&"x".repeat(256), "label", false).is_err());
    }
}
