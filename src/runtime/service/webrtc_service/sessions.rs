//! A call as its client lives it: what a join hands out, coming back as the same
//! peer, and hanging up.
//!
//! Every join returns a resume token, `udbrs_<peer id>.<keyed digest>`. It is
//! derived, not stored: whoever holds it is that peer, for as long as the peer
//! has not left and the room is open. A page reload, a lost network or a media
//! token that ran out therefore ends in the same participant, not in a second one.

use super::*;
use crate::runtime::authn::{constant_time_eq, hash_secret};
use crate::runtime::system_scope;

const RESUME_TOKEN_PREFIX: &str = "udbrs_";
/// How long after a peer was counted out the sweep still lets it back in when it
/// is found in the media room (its LiveKit client reconnected by itself).
#[cfg(feature = "webrtc")]
const RETURNING_PEER_SECS: f64 = 600.0;

const RESUME_TOKEN_INVALID: &str = "RESUME_TOKEN_INVALID";
const CALL_ENDED: &str = "CALL_ENDED";
const NO_MEMBER_PRESENT: &str = "NO_MEMBER_PRESENT";

const PEER_JOINED_TOPIC: &str = "udb.webrtc.peer.joined.v1";
const PEER_LEFT_TOPIC: &str = "udb.webrtc.peer.left.v1";

/// What a client needs to carry the call, for the peer it was made for.
#[derive(Default)]
pub(super) struct SessionMedia {
    pub(super) ice_servers: Vec<webrtc_pb::IceServer>,
    pub(super) sfu_url: String,
    pub(super) sfu_join_token: String,
    pub(super) sfu_token_expires_at: Option<prost_types::Timestamp>,
    pub(super) resume_token: String,
}

/// Whose media a [`SessionMedia`] carries.
pub(super) struct SessionPeer<'a> {
    pub(super) tenant_id: &'a str,
    pub(super) room_id: &'a str,
    pub(super) peer_id: &'a str,
    pub(super) display_name: &'a str,
    pub(super) guest: bool,
    pub(super) role: webrtc_entity_pb::PeerRole,
    /// Outside until a host lets them in: they get their resume token, no media.
    pub(super) waiting: bool,
}

fn resume_digest(peer_id: Uuid, key: &[u8]) -> String {
    let digest = hash_secret(&format!("udb.webrtc.resume.v1:{peer_id}"), key);
    digest.rsplit(':').next().unwrap_or_default().to_string()
}

/// Empty without a key: the call works, it just cannot be resumed.
pub(super) fn resume_token(peer_id: Uuid, key: &[u8]) -> String {
    if key.is_empty() {
        return String::new();
    }
    format!(
        "{RESUME_TOKEN_PREFIX}{}.{}",
        peer_id.simple(),
        resume_digest(peer_id, key)
    )
}

fn resume_token_peer(token: &str, key: &[u8]) -> Option<Uuid> {
    let (peer_id, digest) = token
        .trim()
        .strip_prefix(RESUME_TOKEN_PREFIX)?
        .split_once('.')?;
    let peer_id = Uuid::parse_str(peer_id).ok()?;
    (!key.is_empty() && constant_time_eq(digest, &resume_digest(peer_id, key))).then_some(peer_id)
}

fn resume_token_invalid_status(operation: &'static str) -> Status {
    webrtc_policy_status_with_code_and_reason(
        tonic::Code::PermissionDenied,
        operation,
        "resume_token_invalid",
        "the resume token is not valid",
        RESUME_TOKEN_INVALID,
    )
}

fn call_ended_status() -> Status {
    webrtc_policy_status_with_reason(
        "resume_session",
        "call_ended",
        "this participant has left or the room is closed; join again",
        CALL_ENDED,
    )
}

pub(super) fn no_member_present_status() -> Status {
    webrtc_policy_status_with_reason(
        "join_room_as_guest",
        "no_member_present",
        "guests wait until a member is in the call",
        NO_MEMBER_PRESENT,
    )
}

/// Take a place in an open room with room for one more. `false`: the room is
/// missing, closed or full.
pub(super) async fn claim_room_place(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    room_id: Uuid,
) -> Result<bool, sqlx::Error> {
    // One compare-and-increment, so two joins cannot both take the last place.
    let rm = room_model();
    let claimed = sqlx::query(&format!(
        "UPDATE {room_rel} SET {count} = {count} + 1 \
         WHERE {rid} = $1::UUID AND {rtid} = $2::UUID AND {deleted} IS NULL \
           AND {state} <> 'CLOSED' AND ({max} = 0 OR {count} < {max})",
        room_rel = rm.relation,
        count = rm.q("participant_count"),
        rid = rm.q("room_id"),
        rtid = rm.q("tenant_id"),
        deleted = rm.q("deleted_at"),
        state = rm.q("state"),
        max = rm.q("max_participants"),
    ))
    .bind(room_id)
    .bind(tenant_id)
    .execute(conn)
    .await?;
    Ok(claimed.rows_affected() == 1)
}

/// Someone who joined without a guest pass is in the room.
fn member_present_sql(pm: &NativeModel, room: &str, tenant: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM {rel} member WHERE member.{room_id} = {room} \
           AND member.{tenant_id} = {tenant} AND member.{pass} IS NULL \
           AND member.{role} IS DISTINCT FROM 'LISTENER' \
           AND member.{state} = 'CONNECTED' AND member.{deleted} IS NULL)",
        rel = pm.relation,
        room_id = pm.q("room_id"),
        tenant_id = pm.q("tenant_id"),
        pass = pm.q("guest_pass_id"),
        role = pm.q("role"),
        state = pm.q("state"),
        deleted = pm.q("deleted_at"),
    )
}

pub(super) async fn member_present(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    room_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(&format!(
        "SELECT {}",
        member_present_sql(&peer_model(), "$1::UUID", "$2::UUID")
    ))
    .bind(room_id)
    .bind(tenant_id)
    .fetch_one(conn)
    .await
}

impl WebrtcServiceImpl {
    fn turn_credentials(
        &self,
        peer: &SessionPeer<'_>,
        ttl: i64,
        now: i64,
    ) -> Vec<webrtc_pb::IceServer> {
        let Some(secret) = self.turn.secret.as_ref() else {
            return Vec::new();
        };
        // username = "<expiry>:<principal>" per the coturn REST scheme; the
        // principal is the verified tenant/room/peer and the one action this
        // credential authorizes.
        let principal = format!(
            "{}:{}:{}:{TURN_RELAY_ACTION}",
            peer.tenant_id.trim(),
            peer.room_id.trim(),
            peer.peer_id.trim(),
        );
        let (username, credential) =
            crate::runtime::security::turn_rest_credential(secret, &principal, now + ttl);
        vec![webrtc_pb::IceServer {
            urls: self.turn.urls.clone(),
            username,
            credential,
        }]
    }

    pub(super) fn session_ttl(&self, requested: i32) -> i64 {
        if requested > 0 {
            i64::from(requested).min(self.turn.default_ttl)
        } else {
            self.turn.default_ttl
        }
    }

    /// Refuse a session nothing could carry, before anything is written: this
    /// binary has no SFU, or there is neither a media server nor TURN.
    pub(super) fn require_session_media(&self, operation: &'static str) -> Result<(), Status> {
        require_sfu_available(operation)?;
        #[cfg(feature = "webrtc")]
        if self.sfu_bridge.is_some() {
            return Ok(());
        }
        if self.turn.secret.is_none() {
            return Err(turn_secret_not_configured_status(operation));
        }
        Ok(())
    }

    /// Everything the client of `peer` connects with. Mints only; writes nothing.
    pub(super) async fn session_media(
        &self,
        peer: SessionPeer<'_>,
        ttl: i64,
        sfu_ttl: i64,
        now: i64,
    ) -> Result<SessionMedia, Status> {
        if peer.waiting {
            return Ok(SessionMedia {
                resume_token: resume_token(
                    parse_uuid("peer_id", peer.peer_id)?,
                    &self.guest_pass_key,
                ),
                ..Default::default()
            });
        }
        #[allow(unused_mut)]
        let mut media = SessionMedia {
            ice_servers: self.turn_credentials(&peer, ttl, now),
            resume_token: resume_token(parse_uuid("peer_id", peer.peer_id)?, &self.guest_pass_key),
            ..Default::default()
        };
        #[cfg(feature = "webrtc")]
        if let Some(token) = self
            .sfu_join_token(
                peer.tenant_id,
                peer.room_id,
                SfuParticipant {
                    peer_id: peer.peer_id.trim(),
                    display_name: peer.display_name.trim(),
                    guest: peer.guest,
                    role: peer.role,
                },
                sfu_ttl,
                now,
            )
            .await?
        {
            media.sfu_url = token.url;
            media.sfu_join_token = token.token;
            media.sfu_token_expires_at = Some(prost_types::Timestamp {
                seconds: token.expires_at,
                nanos: 0,
            });
        }
        #[cfg(not(feature = "webrtc"))]
        let _ = (sfu_ttl, peer.display_name, peer.guest, peer.role);
        Ok(media)
    }

    /// The peer a resume token belongs to; the token alone decides.
    pub(super) fn verified_resume_peer(
        &self,
        token: &str,
        operation: &'static str,
    ) -> Result<Uuid, Status> {
        resume_token_peer(token, &self.guest_pass_key)
            .ok_or_else(|| resume_token_invalid_status(operation))
    }

    /// Put a peer that has not left back into its open room. A peer still counted
    /// in keeps its place; one the sweep counted out takes one again.
    /// `guest_pass`: the pass the peer must have joined with, `None` for a member.
    pub(super) async fn return_peer(
        &self,
        tenant_id: Uuid,
        peer_id: Uuid,
        guest_pass: Option<Uuid>,
    ) -> Result<webrtc_entity_pb::Peer, Status> {
        let pool = self.require_pool()?;
        let fail = |step: &str, err: sqlx::Error| {
            webrtc_internal_status("resume_session", format!("resume {step} failed: {err}"))
        };
        let pm = peer_model();
        let rm = room_model();
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        let wait_for_member = match guest_pass {
            Some(pass) => guest_passes::lock_returning_pass(&mut tx, tenant_id, pass).await?,
            None => false,
        };
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {rel} WHERE {peer} = $1::UUID AND {tenant} = $2::UUID \
               AND {deleted} IS NULL AND {state} <> 'CLOSED' \
               AND {pass} IS NOT DISTINCT FROM $3::UUID \
               AND EXISTS (SELECT 1 FROM {rooms} r WHERE r.{rid} = {rel}.{room} \
                     AND r.{rtenant} = $2::UUID AND r.{rdeleted} IS NULL \
                     AND r.{rstate} <> 'CLOSED') \
             FOR UPDATE",
            projection = peer_select_projection(&pm),
            rel = pm.relation,
            peer = pm.q("peer_id"),
            tenant = pm.q("tenant_id"),
            deleted = pm.q("deleted_at"),
            state = pm.q("state"),
            pass = pm.q("guest_pass_id"),
            room = pm.q("room_id"),
            rooms = rm.relation,
            rid = rm.q("room_id"),
            rtenant = rm.q("tenant_id"),
            rdeleted = rm.q("deleted_at"),
            rstate = rm.q("state"),
        ))
        .bind(peer_id)
        .bind(tenant_id)
        .bind(guest_pass)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| fail("lookup", err))?;
        let Some(row) = row else {
            drop(tx);
            return Err(self
                .put_out_reason(tenant_id, peer_id)
                .await?
                .unwrap_or_else(call_ended_status));
        };
        let mut peer = peer_from_row(&row)?;
        let room_id = parse_uuid("room_id", &peer.room_id)?;
        if peer.state == webrtc_entity_pb::PeerState::Waiting as i32 {
            // Still outside. Asking is what keeps the person in the queue.
            sqlx::query(&format!(
                "UPDATE {} SET {} = CURRENT_TIMESTAMP WHERE {} = $1::UUID",
                pm.relation,
                pm.q("updated_at"),
                pm.q("peer_id"),
            ))
            .bind(peer_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| fail("waiting heartbeat", err))?;
            tx.commit().await.map_err(|err| fail("commit", err))?;
            return Ok(peer);
        }
        if wait_for_member
            && !member_present(&mut tx, tenant_id, room_id)
                .await
                .map_err(|err| fail("member check", err))?
        {
            return Err(no_member_present_status());
        }
        let connected = webrtc_entity_pb::PeerState::Connected as i32;
        let returned = peer.state != connected;
        if returned
            && !claim_room_place(&mut tx, tenant_id, room_id)
                .await
                .map_err(|err| fail("place claim", err))?
        {
            return Err(room_not_joinable_status());
        }
        sqlx::query(&format!(
            "UPDATE {rel} SET {state} = 'CONNECTED', {left} = NULL, \
               {updated} = CURRENT_TIMESTAMP WHERE {peer} = $1::UUID",
            rel = pm.relation,
            state = pm.q("state"),
            left = pm.q("left_at"),
            updated = pm.q("updated_at"),
            peer = pm.q("peer_id"),
        ))
        .bind(peer_id)
        .execute(&mut *tx)
        .await
        .map_err(|err| fail("update", err))?;
        tx.commit().await.map_err(|err| fail("commit", err))?;
        peer.state = connected;

        if returned {
            let hub = self.signaling.channel(&peer.room_id).await;
            hub.send_signal(webrtc_pb::SignalResponse {
                payload: Some(webrtc_pb::signal_response::Payload::PeerJoined(
                    peer.peer_id.clone(),
                )),
            });
            let mut joined = serde_json::json!({
                "room_id": peer.room_id,
                "peer_id": peer.peer_id,
                "tenant_id": peer.tenant_id,
                "resumed": true,
            });
            if let Some(pass) = guest_pass {
                joined["guest_pass_id"] = pass.to_string().into();
            }
            emit_payload_event(
                pool,
                self.outbox_relation.as_deref(),
                PEER_JOINED_TOPIC,
                &peer.room_id,
                joined,
                Some(&self.metrics),
            )
            .await;
        }
        Ok(peer)
    }

    pub(super) async fn resume_session_impl(
        &self,
        request: Request<webrtc_pb::ResumeSessionRequest>,
    ) -> Result<Response<webrtc_pb::ResumeSessionResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
        let peer_id = self.verified_resume_peer(&req.resume_token, "resume_session")?;
        self.require_session_media("resume_session")?;
        let _admit = self.admit(&req.tenant_id).await?;
        // A guest comes back through JoinRoomAsGuest, with the pass.
        let peer = self.return_peer(tenant_id, peer_id, None).await?;
        let waiting = peer.state == webrtc_entity_pb::PeerState::Waiting as i32;
        let existing_peers = if waiting {
            Vec::new()
        } else {
            self.other_peers(tenant_id, parse_uuid("room_id", &peer.room_id)?, peer_id)
                .await?
        };
        let now = chrono::Utc::now().timestamp();
        let ttl = self.session_ttl(req.ttl_seconds);
        let media = self
            .session_media(
                SessionPeer {
                    tenant_id: &peer.tenant_id,
                    room_id: &peer.room_id,
                    peer_id: &peer.peer_id,
                    display_name: &peer.display_name,
                    guest: false,
                    role: webrtc_entity_pb::PeerRole::try_from(peer.role).unwrap_or_default(),
                    waiting,
                },
                ttl,
                ttl,
                now,
            )
            .await?;
        Ok(Response::new(webrtc_pb::ResumeSessionResponse {
            peer: Some(peer),
            existing_peers,
            ice_servers: media.ice_servers,
            expires_at: Some(prost_types::Timestamp {
                seconds: now + ttl,
                nanos: 0,
            }),
            error: None,
            sfu_url: media.sfu_url,
            sfu_join_token: media.sfu_join_token,
            sfu_token_expires_at: media.sfu_token_expires_at,
            resume_token: media.resume_token,
            waiting,
        }))
    }

    pub(super) async fn leave_session_impl(
        &self,
        request: Request<webrtc_pb::LeaveSessionRequest>,
    ) -> Result<Response<webrtc_pb::LeaveSessionResponse>, Status> {
        let peer_id =
            self.verified_resume_peer(&request.into_inner().resume_token, "leave_session")?;
        let pool = self.require_pool()?;
        let pm = peer_model();
        // The token names the peer; its tenant is not known before the row is.
        let row = sqlx::query(&format!(
            "SELECT {}, {} FROM {} WHERE {} = $1::UUID AND {} IS NULL",
            pm.text("tenant_id"),
            pm.text("room_id"),
            pm.relation,
            pm.q("peer_id"),
            pm.q("deleted_at"),
        ))
        .bind(peer_id)
        .fetch_optional(system_scope::system(pool))
        .await
        .map_err(|err| {
            webrtc_internal_status("leave_session", format!("leave lookup failed: {err}"))
        })?;
        let success = match row {
            Some(row) => {
                let text = |name: &str| {
                    row.try_get::<String, _>(name).map_err(|err| {
                        webrtc_internal_status(
                            "leave_session",
                            format!("leave lookup decode failed: {err}"),
                        )
                    })
                };
                let tenant_id = text("tenant_id")?;
                let _admit = self.admit(&tenant_id).await?;
                self.close_peer(
                    parse_uuid("tenant_id", &tenant_id)?,
                    parse_uuid("room_id", &text("room_id")?)?,
                    peer_id,
                    None,
                )
                .await?
            }
            None => false,
        };
        Ok(Response::new(webrtc_pb::LeaveSessionResponse {
            success,
            error: None,
        }))
    }

    /// Put guests whose pass waits for a member back outside when no member is in
    /// the room any more. They stay the same peers: they come back with their
    /// resume token once a member is there.
    pub(super) async fn release_waiting_guests(
        &self,
        tenant_id: Uuid,
        room_id: Uuid,
    ) -> Result<usize, Status> {
        let pool = self.require_pool()?;
        let fail = |step: &str, err: sqlx::Error| {
            webrtc_internal_status(
                "release_waiting_guests",
                format!("waiting guest {step} failed: {err}"),
            )
        };
        let pm = peer_model();
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        let released: Vec<String> = sqlx::query_scalar(&format!(
            "UPDATE {rel} p SET {state} = 'DISCONNECTED', {left} = CURRENT_TIMESTAMP, \
               {updated} = CURRENT_TIMESTAMP \
             WHERE p.{room} = $1::UUID AND p.{tenant} = $2::UUID AND p.{state} = 'CONNECTED' \
               AND p.{deleted} IS NULL AND p.{pass} IN ({waiting}) AND NOT {present} \
             RETURNING p.{peer}::TEXT",
            rel = pm.relation,
            state = pm.q("state"),
            left = pm.q("left_at"),
            updated = pm.q("updated_at"),
            room = pm.q("room_id"),
            tenant = pm.q("tenant_id"),
            deleted = pm.q("deleted_at"),
            pass = pm.q("guest_pass_id"),
            peer = pm.q("peer_id"),
            waiting = guest_passes::waiting_pass_ids_sql("$1::UUID", "$2::UUID"),
            present = member_present_sql(&pm, "$1::UUID", "$2::UUID"),
        ))
        .bind(room_id)
        .bind(tenant_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|err| fail("update", err))?;
        for _ in &released {
            sqlx::query(&decrement_participant_count_sql(&room_model()))
                .bind(room_id)
                .execute(&mut *tx)
                .await
                .map_err(|err| fail("place release", err))?;
        }
        tx.commit().await.map_err(|err| fail("commit", err))?;
        let (tenant_id, room_id) = (tenant_id.to_string(), room_id.to_string());
        for peer_id in &released {
            self.announce_peer_left(pool, &tenant_id, &room_id, peer_id, Some(NO_MEMBER_PRESENT))
                .await;
        }
        Ok(released.len())
    }

    /// Tell everyone that a peer is out: signaling, the outbox and the SFU.
    pub(super) async fn announce_peer_left(
        &self,
        pool: &PgPool,
        tenant_id: &str,
        room_id: &str,
        peer_id: &str,
        reason: Option<&str>,
    ) {
        let mut left = serde_json::json!({
            "room_id": room_id,
            "peer_id": peer_id,
            "tenant_id": tenant_id,
        });
        if let Some(reason) = reason {
            left["reason"] = reason.to_ascii_lowercase().into();
        }
        emit_payload_event(
            pool,
            self.outbox_relation.as_deref(),
            PEER_LEFT_TOPIC,
            room_id,
            left,
            Some(&self.metrics),
        )
        .await;
        let hub = self.signaling.channel(room_id).await;
        hub.send_signal(webrtc_pb::SignalResponse {
            payload: Some(webrtc_pb::signal_response::Payload::PeerLeft(
                peer_id.to_string(),
            )),
        });
        drop(hub);
        // Only this peer's stream ends; the hub stays up for the others.
        self.signaling.close_peer(room_id, peer_id).await;
        self.signaling.prune_if_idle(room_id).await;
        #[cfg(feature = "webrtc")]
        self.sfu_kick_peer(tenant_id, room_id, peer_id).await;
    }

    /// End a peer for good and give its place back. `false`: it had left already.
    pub(super) async fn close_peer(
        &self,
        tenant_id: Uuid,
        room_id: Uuid,
        peer_id: Uuid,
        reason: Option<&str>,
    ) -> Result<bool, Status> {
        forget_peer_touch(peer_id);
        let pool = self.require_pool()?;
        let fail = |step: &str, err: sqlx::Error| {
            webrtc_internal_status("leave_room", format!("leave room {step} failed: {err}"))
        };
        let m = peer_model();
        let mut tx = system_scope::tenant(pool, &tenant_id.to_string())
            .begin()
            .await
            .map_err(|err| fail("begin", err))?;
        let held_place: Option<bool> = sqlx::query_scalar(&format!(
            "WITH leaving AS (SELECT {peer} AS leaving_peer_id, {state} AS old_state FROM {rel} \
                WHERE {peer} = $1::UUID AND {room} = $2::UUID AND {tenant} = $3::UUID \
                  AND {deleted} IS NULL FOR UPDATE) \
             UPDATE {rel} p SET {state} = 'CLOSED', \
               {left} = COALESCE(p.{left}, CURRENT_TIMESTAMP), {deleted} = CURRENT_TIMESTAMP, \
               {reason} = $4 \
             FROM leaving l WHERE p.{peer} = l.leaving_peer_id \
             RETURNING l.old_state = 'CONNECTED'",
            rel = m.relation,
            state = m.q("state"),
            left = m.q("left_at"),
            reason = m.q("left_reason"),
            deleted = m.q("deleted_at"),
            peer = m.q("peer_id"),
            room = m.q("room_id"),
            tenant = m.q("tenant_id"),
        ))
        .bind(peer_id)
        .bind(room_id)
        .bind(tenant_id)
        .bind(reason)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| fail("update", err))?;
        let Some(held_place) = held_place else {
            return Ok(false);
        };
        // A peer the sweep already counted out holds no place to give back.
        if held_place {
            sqlx::query(&decrement_participant_count_sql(&room_model()))
                .bind(room_id)
                .execute(&mut *tx)
                .await
                .map_err(|err| fail("place release", err))?;
        }
        tx.commit().await.map_err(|err| fail("commit", err))?;
        self.announce_peer_left(
            pool,
            &tenant_id.to_string(),
            &room_id.to_string(),
            &peer_id.to_string(),
            reason,
        )
        .await;
        // The peer has left whatever happens to the guests; the sweep retries.
        if let Err(err) = self.release_waiting_guests(tenant_id, room_id).await {
            tracing::warn!(%room_id, error = %err, "guests that wait for a member stay until the next sweep");
        }
        Ok(true)
    }

    /// A LiveKit client reconnects by itself, also after the sweep counted its
    /// peer out. Whoever is found in the media room is let back in, or removed
    /// from it when the call has no place for them any more.
    #[cfg(feature = "webrtc")]
    pub(super) async fn return_peers_seen_in_sfu(&self, batch_size: i64) -> Result<(), Status> {
        let Some(bridge) = self.sfu_bridge.as_ref() else {
            return Ok(());
        };
        let pool = self.require_pool()?;
        let pm = peer_model();
        let rows = sqlx::query(&format!(
            "SELECT {peer}, {room}, {tenant}, {pass} FROM {rel} \
             WHERE {state} = 'DISCONNECTED' AND {deleted} IS NULL \
               AND {updated} > now() - make_interval(secs => $1::DOUBLE PRECISION) \
             ORDER BY {updated} DESC LIMIT $2",
            peer = pm.text("peer_id"),
            room = pm.text("room_id"),
            tenant = pm.text("tenant_id"),
            pass = pm.text_or_empty("guest_pass_id"),
            rel = pm.relation,
            state = pm.q("state"),
            deleted = pm.q("deleted_at"),
            updated = pm.q("updated_at"),
        ))
        .bind(RETURNING_PEER_SECS)
        .bind(batch_size)
        .fetch_all(system_scope::system(pool))
        .await
        .map_err(|err| {
            webrtc_internal_status(
                "return_peers_seen_in_sfu",
                format!("list disconnected peers failed: {err}"),
            )
        })?;
        let passes: HashMap<String, Option<Uuid>> = rows
            .iter()
            .map(|row| {
                let text = |name: &str| row.try_get::<String, _>(name).unwrap_or_default();
                (
                    text("peer_id"),
                    Uuid::parse_str(&text("guest_pass_id")).ok(),
                )
            })
            .collect();
        for ((tenant_id, room_id), peers) in guest_passes::peers_by_room(&rows) {
            let in_room = match bridge.connected_peers(&tenant_id, &room_id).await {
                Ok(Some(in_room)) => in_room,
                Ok(None) => return Ok(()),
                Err(err) => {
                    tracing::warn!(room_id, error = %err, "could not check a room for returning peers");
                    continue;
                }
            };
            for peer_id in peers.iter().filter(|peer| in_room.contains(*peer)) {
                let back = self
                    .return_peer(
                        parse_uuid("tenant_id", &tenant_id)?,
                        parse_uuid("peer_id", peer_id)?,
                        passes.get(peer_id).copied().flatten(),
                    )
                    .await;
                match back {
                    Ok(_) => {}
                    // Refused by the call's own rules: not in it, so not in its media.
                    Err(err)
                        if matches!(
                            err.code(),
                            tonic::Code::FailedPrecondition | tonic::Code::PermissionDenied
                        ) =>
                    {
                        self.sfu_kick_peer(&tenant_id, &room_id, peer_id).await;
                    }
                    Err(err) => {
                        tracing::warn!(room_id, peer_id, error = %err, "a returning peer could not be counted in");
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_resume_token_is_its_peers_and_nobody_elses() {
        let (peer, other) = (Uuid::new_v4(), Uuid::new_v4());
        let token = resume_token(peer, b"key");
        assert_eq!(resume_token_peer(&token, b"key"), Some(peer));
        assert_eq!(resume_token_peer(&token, b"other key"), None);
        let digest = token.split_once('.').unwrap().1;
        let forged = format!("{RESUME_TOKEN_PREFIX}{}.{digest}", other.simple());
        assert_eq!(resume_token_peer(&forged, b"key"), None);
        for wrong in ["", "udbrs_", &token[1..], &token[..token.len() - 1]] {
            assert_eq!(resume_token_peer(wrong, b"key"), None, "{wrong}");
        }
        assert_eq!(resume_token(peer, b""), "");
        assert_eq!(resume_token_peer(&token, b""), None);
    }
}
