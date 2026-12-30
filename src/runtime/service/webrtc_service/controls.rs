//! Who may do what in a call: roles, the waiting room, one place per person, and
//! the host's controls.
//!
//! Every decision is taken here, on the peer's row, and then applied to the media
//! server. A page only shows buttons: hiding one protects nothing.

use super::*;
use crate::runtime::service::native_helpers::{NativeEventContext, enqueue_outbox_event_in_tx};
use crate::runtime::system_scope;
use webrtc_entity_pb::PeerRole;
use webrtc_pb::CallAction;

/// People waiting outside one room at the same time. A guest link is public to
/// whoever has it; this bounds what they can put in the table.
const WAITING_PEERS_MAX: i64 = 100;
/// A waiting page asks every few seconds; one that stopped is closed.
const WAITING_PEER_GONE_SECS: f64 = 120.0;
/// How long after a role change the sweep still applies it: a media token handed
/// out before the change carries the old rights.
#[cfg(feature = "webrtc")]
const CHANGED_ROLE_SWEEP_SECS: f64 = 24.0 * 3_600.0;
const CONTROL_PEERS_MAX: i64 = 500;

const PEER_CHANGED_TOPIC: &str = "udb.webrtc.peer.changed.v1";

pub(super) const REPLACED: &str = "REPLACED";
pub(super) const REMOVED: &str = "REMOVED";
pub(super) const ADMISSION_DENIED: &str = "ADMISSION_DENIED";
const ADMISSION_TIMEOUT: &str = "ADMISSION_TIMEOUT";
const ALREADY_IN_CALL: &str = "ALREADY_IN_CALL";
const WAITING_ROOM_FULL: &str = "WAITING_ROOM_FULL";
const NOT_A_HOST: &str = "NOT_A_HOST";
const LAST_HOST: &str = "LAST_HOST";
const NOT_WAITING: &str = "NOT_WAITING";

/// The lower-case name pages see.
pub(super) fn role_name(role: PeerRole) -> &'static str {
    match role {
        PeerRole::Host => "host",
        PeerRole::Guest => "guest",
        PeerRole::Viewer => "viewer",
        PeerRole::Listener => "listener",
        PeerRole::Member | PeerRole::Unspecified => "member",
    }
}

pub(super) fn role_to_db(role: PeerRole) -> &'static str {
    match role {
        PeerRole::Host => "HOST",
        PeerRole::Guest => "GUEST",
        PeerRole::Viewer => "VIEWER",
        PeerRole::Listener => "LISTENER",
        PeerRole::Member | PeerRole::Unspecified => "MEMBER",
    }
}

/// Rows from before roles carry none: the pass says who was a guest.
pub(super) fn role_from_db(value: &str, guest: bool) -> PeerRole {
    match value.trim_start_matches("PEER_ROLE_") {
        "HOST" => PeerRole::Host,
        "MEMBER" => PeerRole::Member,
        "GUEST" => PeerRole::Guest,
        "VIEWER" => PeerRole::Viewer,
        "LISTENER" => PeerRole::Listener,
        _ if guest => PeerRole::Guest,
        _ => PeerRole::Member,
    }
}

/// The role a server asks for someone who joins without a pass.
pub(super) fn requested_role(value: i32) -> Result<PeerRole, Status> {
    match PeerRole::try_from(value) {
        Ok(PeerRole::Unspecified) => Ok(PeerRole::Member),
        Ok(PeerRole::Guest) | Err(_) => Err(webrtc_validation_fields(
            "role is not acceptable",
            [("role", "must be HOST, MEMBER, VIEWER or LISTENER")],
        )),
        Ok(role) => Ok(role),
    }
}

pub(super) fn person_id(raw: &str) -> Result<String, Status> {
    let value = raw.trim();
    if value.chars().count() > 255 || value.chars().any(char::is_control) {
        return Err(webrtc_validation_fields(
            "person_id is not acceptable",
            [(
                "person_id",
                "must be at most 255 characters without control characters",
            )],
        ));
    }
    Ok(value.to_string())
}

/// How long someone waits before they are told nobody let them in.
fn admission_timeout_secs() -> f64 {
    std::env::var("UDB_WEBRTC_ADMISSION_TIMEOUT_SECS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u32>().ok())
        .filter(|secs| *secs > 0)
        .map_or(3_600.0, f64::from)
}

fn refusal(
    operation: &'static str,
    decision: &'static str,
    message: &'static str,
    reason: &'static str,
) -> Status {
    webrtc_policy_status_with_reason(operation, decision, message, reason)
}

/// What someone who was put out is told when they come back.
pub(super) fn put_out_status(reason: &str) -> Option<Status> {
    Some(match reason {
        REPLACED => refusal(
            "resume_session",
            "replaced",
            "the call goes on on this person's other device",
            REPLACED,
        ),
        REMOVED => refusal(
            "resume_session",
            "removed",
            "a host removed this participant from the call",
            REMOVED,
        ),
        ADMISSION_DENIED => refusal(
            "resume_session",
            "admission_denied",
            "a host did not let this person in",
            ADMISSION_DENIED,
        ),
        ADMISSION_TIMEOUT => refusal(
            "resume_session",
            "admission_timeout",
            "nobody let this person in",
            ADMISSION_TIMEOUT,
        ),
        _ => return None,
    })
}

fn internal(operation: &'static str) -> impl Fn(&str, sqlx::Error) -> Status {
    move |step, err| webrtc_internal_status(operation, format!("{step} failed: {err}"))
}

/// Lock an open room of this tenant. `false`: there is none.
async fn lock_open_room(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    room_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let rm = room_model();
    let row: Option<i32> = sqlx::query_scalar(&format!(
        "SELECT 1 FROM {rel} WHERE {room} = $1::UUID AND {tenant} = $2::UUID \
           AND {deleted} IS NULL AND {state} <> 'CLOSED' FOR UPDATE",
        rel = rm.relation,
        room = rm.q("room_id"),
        tenant = rm.q("tenant_id"),
        deleted = rm.q("deleted_at"),
        state = rm.q("state"),
    ))
    .bind(room_id)
    .bind(tenant_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.is_some())
}

/// Close a peer's row for a reason the peer is told when it comes back, and give
/// back the place it held.
async fn put_out(
    conn: &mut sqlx::PgConnection,
    peer_id: Uuid,
    room_id: Uuid,
    held_place: bool,
    reason: &str,
) -> Result<(), sqlx::Error> {
    let pm = peer_model();
    sqlx::query(&format!(
        "UPDATE {rel} SET {state} = 'CLOSED', {reason} = $2, \
           {left} = COALESCE({left}, CURRENT_TIMESTAMP), {deleted} = CURRENT_TIMESTAMP \
         WHERE {peer} = $1::UUID",
        rel = pm.relation,
        state = pm.q("state"),
        reason = pm.q("left_reason"),
        left = pm.q("left_at"),
        deleted = pm.q("deleted_at"),
        peer = pm.q("peer_id"),
    ))
    .bind(peer_id)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    if held_place {
        sqlx::query(&decrement_participant_count_sql(&room_model()))
            .bind(room_id)
            .execute(conn)
            .await?;
    }
    Ok(())
}

/// One person is in a room once. Answers the peers a takeover put out; the
/// caller tells them after the commit. The room's row lock orders two devices
/// that join at the same moment.
pub(super) async fn one_place_per_person(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    room_id: Uuid,
    person_id: &str,
    take_over: bool,
) -> Result<Vec<String>, Status> {
    if person_id.is_empty() {
        return Ok(Vec::new());
    }
    let fail = internal("join_session");
    if !lock_open_room(conn, tenant_id, room_id)
        .await
        .map_err(|err| fail("room lock", err))?
    {
        return Err(room_not_joinable_status());
    }
    let pm = peer_model();
    let rows: Vec<(Uuid, String)> = sqlx::query_as(&format!(
        "SELECT {peer}, {state} FROM {rel} \
         WHERE {room} = $1::UUID AND {tenant} = $2::UUID AND {person} = $3 \
           AND {deleted} IS NULL AND {state} <> 'CLOSED' ORDER BY {peer} FOR UPDATE",
        peer = pm.q("peer_id"),
        state = pm.q("state"),
        rel = pm.relation,
        room = pm.q("room_id"),
        tenant = pm.q("tenant_id"),
        person = pm.q("person_id"),
        deleted = pm.q("deleted_at"),
    ))
    .bind(room_id)
    .bind(tenant_id)
    .bind(person_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| fail("person lookup", err))?;
    // A device the sweep counted out is not in the call: no question to ask.
    if !take_over && rows.iter().any(|(_, state)| state != "DISCONNECTED") {
        return Err(refusal(
            "join_session",
            "already_in_call",
            "this person is in the call on another device; take over to move the call here",
            ALREADY_IN_CALL,
        ));
    }
    let mut replaced = Vec::with_capacity(rows.len());
    for (peer_id, state) in rows {
        put_out(conn, peer_id, room_id, state == "CONNECTED", REPLACED)
            .await
            .map_err(|err| fail("takeover", err))?;
        replaced.push(peer_id.to_string());
    }
    Ok(replaced)
}

/// Someone may wait outside an open room, as long as not too many do.
pub(super) async fn claim_waiting_place(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    room_id: Uuid,
) -> Result<(), Status> {
    let fail = internal("join_session");
    if !lock_open_room(conn, tenant_id, room_id)
        .await
        .map_err(|err| fail("room lock", err))?
    {
        return Err(room_not_joinable_status());
    }
    let pm = peer_model();
    let waiting: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {rel} WHERE {room} = $1::UUID AND {tenant} = $2::UUID \
           AND {state} = 'WAITING' AND {deleted} IS NULL",
        rel = pm.relation,
        room = pm.q("room_id"),
        tenant = pm.q("tenant_id"),
        state = pm.q("state"),
        deleted = pm.q("deleted_at"),
    ))
    .bind(room_id)
    .bind(tenant_id)
    .fetch_one(conn)
    .await
    .map_err(|err| fail("waiting count", err))?;
    if waiting >= WAITING_PEERS_MAX {
        return Err(refusal(
            "join_session",
            "waiting_room_full",
            "too many people wait for this call already",
            WAITING_ROOM_FULL,
        ));
    }
    Ok(())
}

impl WebrtcServiceImpl {
    /// The audit trail of who let whom in and who changed what, in the
    /// transaction that does it.
    pub(super) async fn record_peer_change(
        &self,
        conn: &mut sqlx::PgConnection,
        tenant_id: &str,
        room_id: &str,
        peer_id: &str,
        actor_peer_id: Option<Uuid>,
        change: serde_json::Value,
    ) -> Result<(), Status> {
        let mut payload = serde_json::json!({
            "room_id": room_id,
            "peer_id": peer_id,
            "tenant_id": tenant_id,
        });
        if let Some(actor) = actor_peer_id {
            payload["actor_peer_id"] = actor.to_string().into();
        }
        if let (Some(target), Some(source)) = (payload.as_object_mut(), change.as_object()) {
            target.extend(source.clone());
        }
        enqueue_outbox_event_in_tx(
            conn,
            self.outbox_relation.as_deref(),
            PEER_CHANGED_TOPIC,
            room_id,
            tenant_id,
            "",
            payload,
            NativeEventContext {
                target_resource: format!("webrtc.peer/{peer_id}"),
                ..NativeEventContext::default()
            },
        )
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "control_call",
                format!("peer change event enqueue failed: {err}"),
            )
        })
    }

    /// Tell the pages in the call to look again. They also look by themselves, so
    /// a lost note only costs seconds.
    pub(super) async fn notify_call(&self, room_id: &str) {
        #[cfg(feature = "webrtc")]
        if let Some(bridge) = self.sfu_bridge.as_ref()
            && let Err(err) = bridge.notify_room(room_id).await
        {
            tracing::debug!(room_id, error = %err, "the call was not told of a change");
        }
        #[cfg(not(feature = "webrtc"))]
        let _ = room_id;
    }

    /// Why a peer that is not in the call any more is out.
    pub(super) async fn put_out_reason(
        &self,
        tenant_id: Uuid,
        peer_id: Uuid,
    ) -> Result<Option<Status>, Status> {
        let pm = peer_model();
        let reason: Option<Option<String>> = sqlx::query_scalar(&format!(
            "SELECT {reason} FROM {rel} WHERE {peer} = $1::UUID AND {tenant} = $2::UUID",
            reason = pm.q("left_reason"),
            rel = pm.relation,
            peer = pm.q("peer_id"),
            tenant = pm.q("tenant_id"),
        ))
        .bind(peer_id)
        .bind(tenant_id)
        .fetch_optional(system_scope::tenant(
            self.require_pool()?,
            &tenant_id.to_string(),
        ))
        .await
        .map_err(|err| internal("resume_session")("left reason lookup", err))?;
        Ok(reason.flatten().and_then(|reason| put_out_status(&reason)))
    }

    /// The host whose resume token this is, in the call right now.
    async fn require_host(
        &self,
        conn: &mut sqlx::PgConnection,
        token: &str,
        tenant_id: Uuid,
        room_id: Uuid,
    ) -> Result<Uuid, Status> {
        let peer_id = self.verified_resume_peer(token, "control_call")?;
        let pm = peer_model();
        let host: Option<i32> = sqlx::query_scalar(&format!(
            "SELECT 1 FROM {rel} WHERE {peer} = $1::UUID AND {room} = $2::UUID \
               AND {tenant} = $3::UUID AND {role} = 'HOST' AND {state} = 'CONNECTED' \
               AND {deleted} IS NULL FOR SHARE",
            rel = pm.relation,
            peer = pm.q("peer_id"),
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            role = pm.q("role"),
            state = pm.q("state"),
            deleted = pm.q("deleted_at"),
        ))
        .bind(peer_id)
        .bind(room_id)
        .bind(tenant_id)
        .fetch_optional(conn)
        .await
        .map_err(|err| internal("control_call")("host check", err))?;
        host.map(|_| peer_id).ok_or_else(|| {
            webrtc_policy_status_with_code_and_reason(
                tonic::Code::PermissionDenied,
                "control_call",
                "not_a_host",
                "only a host who is in the call can do this",
                NOT_A_HOST,
            )
        })
    }

    pub(super) async fn control_call_impl(
        &self,
        request: Request<webrtc_pb::ControlCallRequest>,
    ) -> Result<Response<webrtc_pb::ControlCallResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
        let room_id = parse_uuid("room_id", &req.room_id)?;
        let action = match CallAction::try_from(req.action) {
            Ok(CallAction::Unspecified) | Err(_) => {
                return Err(webrtc_validation_fields(
                    "action is required",
                    [("action", "must be one of the CALL_ACTION values")],
                ));
            }
            Ok(action) => action,
        };
        let about_everyone = matches!(action, CallAction::List | CallAction::End)
            || (action == CallAction::Mute && req.peer_id.trim().is_empty());
        let target = if about_everyone {
            None
        } else {
            Some(parse_uuid("peer_id", &req.peer_id)?)
        };
        let new_role = if action == CallAction::SetRole {
            match PeerRole::try_from(req.role) {
                Ok(
                    role @ (PeerRole::Host | PeerRole::Member | PeerRole::Guest | PeerRole::Viewer),
                ) => Some(role),
                _ => {
                    return Err(webrtc_validation_fields(
                        "role is not acceptable",
                        [("role", "must be HOST, MEMBER, GUEST or VIEWER")],
                    ));
                }
            }
        } else {
            None
        };
        let admit = self.admit(&req.tenant_id).await?;
        let pool = self.require_pool()?;
        let fail = internal("control_call");
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        // One change at a time per room: two hosts who demote each other, or two
        // who admit one person, are ordered here.
        if !lock_open_room(&mut tx, tenant_id, room_id)
            .await
            .map_err(|err| fail("room lock", err))?
        {
            return Err(webrtc_schema_not_found_status(
                "control_call",
                "webrtc_room_not_found",
                "room not found or closed",
            ));
        }
        let actor = if req.actor_resume_token.trim().is_empty() {
            None
        } else {
            Some(
                self.require_host(&mut tx, &req.actor_resume_token, tenant_id, room_id)
                    .await?,
            )
        };
        if action == CallAction::End {
            tx.commit().await.map_err(|err| fail("commit", err))?;
            drop(admit); // close_room takes its own
            let mut close = Request::new(webrtc_pb::CloseRoomRequest {
                tenant_id: req.tenant_id,
                room_id: req.room_id,
            });
            *close.metadata_mut() = metadata;
            RoomService::close_room(self, close).await?;
            return Ok(Response::new(webrtc_pb::ControlCallResponse::default()));
        }

        let peer = match target {
            Some(peer_id) => Some(self.lock_peer(&mut tx, tenant_id, room_id, peer_id).await?),
            None => None,
        };
        let (tenant, room) = (tenant_id.to_string(), room_id.to_string());
        let mut put_out_peer = None;
        if let (Some(peer), Some(peer_id)) = (peer.as_ref(), target) {
            let state = webrtc_entity_pb::PeerState::try_from(peer.state).unwrap_or_default();
            let waiting = state == webrtc_entity_pb::PeerState::Waiting;
            let role = PeerRole::try_from(peer.role).unwrap_or_default();
            let change = match action {
                CallAction::Admit if waiting => {
                    self.set_peer_column(&mut tx, peer_id, "state", "CONNECTING")
                        .await?;
                    Some(serde_json::json!({ "change": "admitted" }))
                }
                CallAction::Deny if waiting => {
                    put_out(&mut tx, peer_id, room_id, false, ADMISSION_DENIED)
                        .await
                        .map_err(|err| fail("denial", err))?;
                    Some(serde_json::json!({ "change": "denied" }))
                }
                CallAction::Deny => {
                    return Err(refusal(
                        "control_call",
                        "not_waiting",
                        "this person was let in already; remove them instead",
                        NOT_WAITING,
                    ));
                }
                CallAction::SetRole => {
                    let new_role = new_role.unwrap_or(role);
                    if role == PeerRole::Listener
                        || (new_role == PeerRole::Host && !peer.guest_pass_id.is_empty())
                    {
                        return Err(webrtc_validation_fields(
                            "this participant cannot have that role",
                            [(
                                "role",
                                "a listener stays one, and a guest cannot be made a host",
                            )],
                        ));
                    }
                    if role == PeerRole::Host
                        && new_role != PeerRole::Host
                        && !self
                            .host_present(&mut tx, tenant_id, room_id, Some(peer_id))
                            .await?
                    {
                        return Err(refusal(
                            "control_call",
                            "last_host",
                            "this is the only host in the call; make someone else a host first",
                            LAST_HOST,
                        ));
                    }
                    if new_role == role {
                        None
                    } else {
                        self.set_peer_column(&mut tx, peer_id, "role", role_to_db(new_role))
                            .await?;
                        Some(serde_json::json!({
                            "change": "role",
                            "role": role_name(new_role),
                            "previous_role": role_name(role),
                        }))
                    }
                }
                CallAction::Remove => {
                    let held = state == webrtc_entity_pb::PeerState::Connected;
                    put_out(&mut tx, peer_id, room_id, held, REMOVED)
                        .await
                        .map_err(|err| fail("removal", err))?;
                    put_out_peer = Some(peer_id.to_string());
                    Some(serde_json::json!({ "change": "removed" }))
                }
                CallAction::Mute => Some(serde_json::json!({ "change": "muted" })),
                // Admitted already, or in the call: once is enough.
                _ => None,
            };
            if let Some(change) = change {
                self.record_peer_change(&mut tx, &tenant, &room, &peer.peer_id, actor, change)
                    .await?;
            }
        }
        let host_present = self
            .host_present(&mut tx, tenant_id, room_id, None)
            .await?;
        let peers = self.call_peers(&mut tx, tenant_id, room_id).await?;
        tx.commit().await.map_err(|err| fail("commit", err))?;

        match action {
            CallAction::SetRole => {
                if let (Some(peer), Some(role)) = (peer.as_ref(), new_role) {
                    self.apply_peer_role(peer, role).await?;
                }
            }
            CallAction::Remove => {
                if let Some(peer_id) = put_out_peer.as_deref() {
                    forget_peer_touch(parse_uuid("peer_id", peer_id)?);
                    self.announce_peer_left(pool, &tenant, &room, peer_id, Some(REMOVED))
                        .await;
                    if let Err(err) = self.release_waiting_guests(tenant_id, room_id).await {
                        tracing::warn!(room, error = %err, "guests that wait for a member stay until the next sweep");
                    }
                }
            }
            CallAction::Mute => {
                self.mute_peers(&tenant, &room, &peers, target, actor)
                    .await?;
            }
            _ => {}
        }
        if action != CallAction::List {
            self.notify_call(&room).await;
        }
        Ok(Response::new(webrtc_pb::ControlCallResponse {
            peers,
            host_present,
            error: None,
        }))
    }

    async fn lock_peer(
        &self,
        conn: &mut sqlx::PgConnection,
        tenant_id: Uuid,
        room_id: Uuid,
        peer_id: Uuid,
    ) -> Result<webrtc_entity_pb::Peer, Status> {
        let pm = peer_model();
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {peer} = $1::UUID AND {room} = $2::UUID \
               AND {tenant} = $3::UUID AND {deleted} IS NULL AND {state} <> 'CLOSED' FOR UPDATE",
            projection = peer_select_projection(&pm),
            rel = pm.relation,
            peer = pm.q("peer_id"),
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            deleted = pm.q("deleted_at"),
            state = pm.q("state"),
        ))
        .bind(peer_id)
        .bind(room_id)
        .bind(tenant_id)
        .fetch_optional(conn)
        .await
        .map_err(|err| internal("control_call")("peer lookup", err))?
        .ok_or_else(|| {
            webrtc_schema_not_found_status(
                "control_call",
                "webrtc_peer_not_found",
                "this participant is not in the call any more",
            )
        })?;
        peer_from_row(&row)
    }

    async fn set_peer_column(
        &self,
        conn: &mut sqlx::PgConnection,
        peer_id: Uuid,
        column: &'static str,
        value: &str,
    ) -> Result<(), Status> {
        let pm = peer_model();
        let changed_at = if column == "role" {
            format!(", {} = CURRENT_TIMESTAMP", pm.q("role_changed_at"))
        } else {
            String::new()
        };
        sqlx::query(&format!(
            "UPDATE {rel} SET {column} = $2, {updated} = CURRENT_TIMESTAMP{changed_at} \
             WHERE {peer} = $1::UUID",
            rel = pm.relation,
            column = pm.q(column),
            updated = pm.q("updated_at"),
            peer = pm.q("peer_id"),
        ))
        .bind(peer_id)
        .bind(value)
        .execute(conn)
        .await
        .map_err(|err| internal("control_call")("peer update", err))?;
        Ok(())
    }

    /// A host, other than `except`, is in the call.
    async fn host_present(
        &self,
        conn: &mut sqlx::PgConnection,
        tenant_id: Uuid,
        room_id: Uuid,
        except: Option<Uuid>,
    ) -> Result<bool, Status> {
        let pm = peer_model();
        sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {rel} WHERE {room} = $1::UUID AND {tenant} = $2::UUID \
               AND {role} = 'HOST' AND {state} = 'CONNECTED' AND {deleted} IS NULL \
               AND {peer} IS DISTINCT FROM $3::UUID)",
            rel = pm.relation,
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            role = pm.q("role"),
            state = pm.q("state"),
            deleted = pm.q("deleted_at"),
            peer = pm.q("peer_id"),
        ))
        .bind(room_id)
        .bind(tenant_id)
        .bind(except)
        .fetch_one(conn)
        .await
        .map_err(|err| internal("control_call")("host lookup", err))
    }

    /// Who is in the call or waits, those who wait first, in the order they came.
    async fn call_peers(
        &self,
        conn: &mut sqlx::PgConnection,
        tenant_id: Uuid,
        room_id: Uuid,
    ) -> Result<Vec<webrtc_entity_pb::Peer>, Status> {
        let pm = peer_model();
        sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {room} = $1::UUID AND {tenant} = $2::UUID \
               AND {deleted} IS NULL AND {state} IN ('WAITING', 'CONNECTING', 'CONNECTED') \
             ORDER BY {state} = 'WAITING' DESC, {joined}, {peer} LIMIT $3",
            projection = peer_select_projection(&pm),
            rel = pm.relation,
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            deleted = pm.q("deleted_at"),
            state = pm.q("state"),
            joined = pm.q("joined_at"),
            peer = pm.q("peer_id"),
        ))
        .bind(room_id)
        .bind(tenant_id)
        .bind(CONTROL_PEERS_MAX)
        .fetch_all(conn)
        .await
        .map_err(|err| internal("control_call")("peer list", err))?
        .iter()
        .map(peer_from_row)
        .collect()
    }

    /// The role is stored; make the media server follow it now.
    async fn apply_peer_role(
        &self,
        peer: &webrtc_entity_pb::Peer,
        role: PeerRole,
    ) -> Result<(), Status> {
        #[cfg(feature = "webrtc")]
        if let Some(bridge) = self.sfu_bridge.as_ref() {
            bridge
                .apply_role(
                    &peer.tenant_id,
                    &peer.room_id,
                    SfuParticipant {
                        peer_id: &peer.peer_id,
                        display_name: &peer.display_name,
                        guest: !peer.guest_pass_id.is_empty(),
                        role,
                    },
                )
                .await
                .map_err(sfu_backend_unavailable_status)?;
        }
        #[cfg(not(feature = "webrtc"))]
        let _ = (peer, role);
        Ok(())
    }

    async fn mute_peers(
        &self,
        tenant_id: &str,
        room_id: &str,
        peers: &[webrtc_entity_pb::Peer],
        target: Option<Uuid>,
        actor: Option<Uuid>,
    ) -> Result<(), Status> {
        #[cfg(feature = "webrtc")]
        {
            let Some(bridge) = self.sfu_bridge.as_ref() else {
                return Err(sfu_backend_unavailable_status(
                    "muting needs a LiveKit media server",
                ));
            };
            let (target, actor) = (
                target.map(|id| id.to_string()),
                actor.map(|id| id.to_string()),
            );
            let connected = webrtc_entity_pb::PeerState::Connected as i32;
            for peer in peers.iter().filter(|peer| {
                peer.state == connected
                    && match &target {
                        Some(target) => *target == peer.peer_id,
                        None => actor.as_deref() != Some(peer.peer_id.as_str()),
                    }
            }) {
                bridge
                    .mute_microphone(tenant_id, room_id, &peer.peer_id)
                    .await
                    .map_err(sfu_backend_unavailable_status)?;
            }
            Ok(())
        }
        #[cfg(not(feature = "webrtc"))]
        {
            let _ = (tenant_id, room_id, peers, target, actor);
            require_sfu_available("control_call")
        }
    }

    /// Close those who stopped waiting, and those nobody let in for too long.
    pub(super) async fn forget_waiting_peers(&self) -> Result<(), Status> {
        let pool = self.require_pool()?;
        let pm = peer_model();
        let fail = internal("reap_stale_peers");
        let rooms: Vec<String> = sqlx::query_scalar(&format!(
            "UPDATE {rel} SET {state} = 'CLOSED', {left} = CURRENT_TIMESTAMP, \
               {deleted} = CURRENT_TIMESTAMP, \
               {reason} = CASE WHEN {updated} >= now() - make_interval(secs => $1::DOUBLE PRECISION) \
                 THEN '{ADMISSION_TIMEOUT}' END \
             WHERE {state} = 'WAITING' AND {deleted} IS NULL \
               AND ({updated} < now() - make_interval(secs => $1::DOUBLE PRECISION) \
                 OR {joined} < now() - make_interval(secs => $2::DOUBLE PRECISION)) \
             RETURNING {room}::TEXT",
            rel = pm.relation,
            state = pm.q("state"),
            left = pm.q("left_at"),
            deleted = pm.q("deleted_at"),
            reason = pm.q("left_reason"),
            updated = pm.q("updated_at"),
            joined = pm.q("joined_at"),
            room = pm.q("room_id"),
        ))
        .bind(WAITING_PEER_GONE_SECS)
        .bind(admission_timeout_secs())
        .fetch_all(system_scope::system(pool))
        .await
        .map_err(|err| fail("waiting peer sweep", err))?;
        for room_id in rooms.iter().collect::<std::collections::BTreeSet<_>>() {
            self.notify_call(room_id).await;
        }
        // Let in, but the page never came for its place.
        sqlx::query(&format!(
            "UPDATE {rel} SET {state} = 'CLOSED', {left} = CURRENT_TIMESTAMP, \
               {deleted} = CURRENT_TIMESTAMP \
             WHERE {state} = 'CONNECTING' AND {deleted} IS NULL \
               AND {updated} < now() - make_interval(secs => $1::DOUBLE PRECISION)",
            rel = pm.relation,
            state = pm.q("state"),
            left = pm.q("left_at"),
            deleted = pm.q("deleted_at"),
            updated = pm.q("updated_at"),
        ))
        .bind(WAITING_PEER_GONE_SECS)
        .execute(system_scope::system(pool))
        .await
        .map_err(|err| fail("admitted peer sweep", err))?;
        Ok(())
    }

    /// A media token from before a role change carries the old rights, and whoever
    /// holds it can connect with it again. Take the right to publish from recent
    /// viewers once more.
    #[cfg(feature = "webrtc")]
    pub(super) async fn keep_changed_roles(&self) -> Result<(), Status> {
        let Some(bridge) = self.sfu_bridge.as_ref() else {
            return Ok(());
        };
        let pm = peer_model();
        let rows = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {role} = 'VIEWER' AND {state} = 'CONNECTED' \
               AND {deleted} IS NULL \
               AND {changed} > now() - make_interval(secs => $1::DOUBLE PRECISION) \
             ORDER BY {changed} DESC LIMIT $2",
            projection = peer_select_projection(&pm),
            rel = pm.relation,
            role = pm.q("role"),
            state = pm.q("state"),
            deleted = pm.q("deleted_at"),
            changed = pm.q("role_changed_at"),
        ))
        .bind(CHANGED_ROLE_SWEEP_SECS)
        .bind(STALE_PEER_REAP_BATCH_SIZE)
        .fetch_all(system_scope::system(self.require_pool()?))
        .await
        .map_err(|err| internal("reap_stale_peers")("changed role list", err))?;
        for row in &rows {
            let peer = peer_from_row(row)?;
            let applied = bridge
                .apply_role(
                    &peer.tenant_id,
                    &peer.room_id,
                    SfuParticipant {
                        peer_id: &peer.peer_id,
                        display_name: &peer.display_name,
                        guest: !peer.guest_pass_id.is_empty(),
                        role: PeerRole::Viewer,
                    },
                )
                .await;
            if let Err(err) = applied {
                tracing::warn!(peer_id = peer.peer_id, error = %err, "a changed role was not applied again");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_survive_the_table_and_old_rows_have_one() {
        for role in [
            PeerRole::Host,
            PeerRole::Member,
            PeerRole::Guest,
            PeerRole::Viewer,
            PeerRole::Listener,
        ] {
            assert_eq!(role_from_db(role_to_db(role), false), role);
            assert_eq!(role_from_db(role.as_str_name(), true), role);
        }
        assert_eq!(role_from_db("", true), PeerRole::Guest);
        assert_eq!(role_from_db("", false), PeerRole::Member);
    }

    #[test]
    fn a_server_cannot_make_a_guest_without_a_pass() {
        assert_eq!(requested_role(0).unwrap(), PeerRole::Member);
        assert_eq!(
            requested_role(PeerRole::Host as i32).unwrap(),
            PeerRole::Host
        );
        assert!(requested_role(PeerRole::Guest as i32).is_err());
        assert!(requested_role(99).is_err());
        assert_eq!(person_id(" u1 ").unwrap(), "u1");
        assert!(person_id(&"x".repeat(256)).is_err());
        assert!(person_id("a\nb").is_err());
    }

    #[test]
    fn whoever_was_put_out_is_told_why() {
        for reason in [REPLACED, REMOVED, ADMISSION_DENIED, ADMISSION_TIMEOUT] {
            let status = put_out_status(reason).expect(reason);
            assert_eq!(
                status.metadata().get("error-reason").unwrap(),
                reason,
                "{reason}"
            );
        }
        assert!(put_out_status("").is_none());
    }
}
