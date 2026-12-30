//! Whole calls against a real Postgres, with a media server that is only asked
//! who is in the room.

use super::*;
use std::collections::HashSet;
use tonic::Code;

const TENANTS: usize = 2;

#[derive(Default)]
struct FakeSfu {
    /// Peers connected to the media room.
    present: Mutex<HashSet<String>>,
    kicked: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl SfuBridge for FakeSfu {
    async fn accept_offer(&self, _: &str, _: &str, _: &str) -> Result<String, String> {
        Err("no SDP here".to_string())
    }
    async fn mint_join_token(
        &self,
        _tenant_id: &str,
        _room_id: &str,
        participant: SfuParticipant<'_>,
        ttl_seconds: i64,
        now_unix: i64,
    ) -> Result<Option<SfuJoinToken>, String> {
        Ok(Some(SfuJoinToken {
            url: "wss://calls.example".to_string(),
            token: format!("media-{}", participant.peer_id),
            expires_at: now_unix + ttl_seconds,
        }))
    }
    fn reports_presence(&self) -> bool {
        true
    }
    async fn connected_peers(
        &self,
        _tenant_id: &str,
        _room_id: &str,
    ) -> Result<Option<HashSet<String>>, String> {
        Ok(Some(self.present.lock().await.clone()))
    }
    async fn register_published_track(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn unregister_track(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn kick_peer(&self, _: &str, _: &str, peer_id: &str) -> Result<(), String> {
        self.present.lock().await.remove(peer_id);
        self.kicked.lock().await.push(peer_id.to_string());
        Ok(())
    }
    async fn close_room_hook(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

struct Call {
    pool: PgPool,
    svc: WebrtcServiceImpl,
    sfu: Arc<FakeSfu>,
    tenants: [String; TENANTS],
    room_id: String,
}

fn reason(err: &Status) -> String {
    err.metadata()
        .get("error-reason")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

impl Call {
    async fn open(max_participants: i32) -> Self {
        let (pool, svc) = tests::live_postgres_webrtc_fixture().await;
        let sfu = Arc::new(FakeSfu::default());
        let bridge: Arc<dyn SfuBridge> = sfu.clone();
        let mut svc = svc.with_sfu_bridge(Some(bridge));
        svc.guest_pass_key = b"live-test-guest-pass-key".to_vec();
        // LiveKit brings its own TURN: no UDB secret must be needed.
        svc.turn.secret = None;
        let tenants = [Uuid::new_v4().to_string(), Uuid::new_v4().to_string()];
        let room_id = svc
            .create_room(Request::new(webrtc_pb::CreateRoomRequest {
                tenant_id: tenants[0].clone(),
                name: "a call".to_string(),
                max_participants,
                ..Default::default()
            }))
            .await
            .expect("create_room")
            .into_inner()
            .room_id;
        Self {
            pool,
            svc,
            sfu,
            tenants,
            room_id,
        }
    }

    async fn join(&self, name: &str) -> Result<webrtc_pb::JoinSessionResponse, Status> {
        let joined = self
            .svc
            .join_session(Request::new(webrtc_pb::JoinSessionRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
                display_name: name.to_string(),
                ..Default::default()
            }))
            .await?;
        assert_eq!(
            joined.metadata().get("x-udb-sfu-url").unwrap(),
            "wss://calls.example",
            "older clients still read the headers"
        );
        let joined = joined.into_inner();
        self.enter(&joined.peer.as_ref().unwrap().peer_id).await;
        Ok(joined)
    }

    async fn resume(&self, token: &str) -> Result<webrtc_pb::ResumeSessionResponse, Status> {
        self.svc
            .resume_session(Request::new(webrtc_pb::ResumeSessionRequest {
                tenant_id: self.tenants[0].clone(),
                resume_token: token.to_string(),
                ttl_seconds: 0,
            }))
            .await
            .map(Response::into_inner)
    }

    async fn leave(&self, token: &str) -> Result<bool, Status> {
        self.svc
            .leave_session(Request::new(webrtc_pb::LeaveSessionRequest {
                resume_token: token.to_string(),
            }))
            .await
            .map(|answer| answer.into_inner().success)
    }

    async fn pass(
        &self,
        max_uses: i32,
        wait_for_member: bool,
    ) -> webrtc_pb::CreateGuestPassResponse {
        self.svc
            .create_guest_pass(Request::new(webrtc_pb::CreateGuestPassRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
                label: "interview".to_string(),
                max_uses,
                wait_for_member,
                ..Default::default()
            }))
            .await
            .expect("create_guest_pass")
            .into_inner()
    }

    async fn guest(
        &self,
        guest_token: &str,
        resume_token: &str,
    ) -> Result<webrtc_pb::JoinRoomAsGuestResponse, Status> {
        let joined = self
            .svc
            .join_room_as_guest(Request::new(webrtc_pb::JoinRoomAsGuestRequest {
                guest_token: guest_token.to_string(),
                display_name: if resume_token.is_empty() { "Guest" } else { "" }.to_string(),
                resume_token: resume_token.to_string(),
                ..Default::default()
            }))
            .await?
            .into_inner();
        self.enter(&joined.peer_id).await;
        Ok(joined)
    }

    async fn enter(&self, peer_id: &str) {
        self.sfu.present.lock().await.insert(peer_id.to_string());
    }

    /// The peer's media connection is gone and stays silent.
    async fn vanish(&self, peer_id: &str) {
        self.sfu.present.lock().await.remove(peer_id);
        self.silent(peer_id).await;
    }

    async fn silent(&self, peer_id: &str) {
        let pm = peer_model();
        sqlx::query(&format!(
            "UPDATE {} SET {} = now() - interval '60 seconds' WHERE {} = $1::UUID",
            pm.relation,
            pm.q("updated_at"),
            pm.q("peer_id"),
        ))
        .bind(peer_id)
        .execute(&self.pool)
        .await
        .expect("age a peer");
    }

    async fn sweep(&self) {
        self.svc.reap_stale_peers(30, 500).await.expect("sweep");
    }

    async fn count(&self) -> i32 {
        self.svc
            .get_room(Request::new(webrtc_pb::GetRoomRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
            }))
            .await
            .expect("get_room")
            .into_inner()
            .room
            .expect("room")
            .participant_count
    }

    async fn uses(&self, guest_pass_id: &str) -> webrtc_pb::GuestPassInfo {
        self.svc
            .list_guest_passes(Request::new(webrtc_pb::ListGuestPassesRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
                ..Default::default()
            }))
            .await
            .expect("list_guest_passes")
            .into_inner()
            .guest_passes
            .into_iter()
            .find(|pass| pass.guest_pass_id == guest_pass_id)
            .expect("the pass is listed")
    }
}

/// Reload, lost network, restarted media server, hang-up: always the same peer
/// and never a place too many or too few.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_a_person_stays_the_same_peer_until_they_leave() {
    let call = Call::open(2).await;
    let first = call.join("Rina").await.expect("join");
    let peer_id = first.peer.as_ref().unwrap().peer_id.clone();
    assert_eq!(first.sfu_url, "wss://calls.example");
    assert_eq!(first.sfu_join_token, format!("media-{peer_id}"));
    assert!(first.ice_servers.is_empty());
    assert!(first.sfu_token_expires_at.is_some());

    // A reload while still counted in.
    let back = call.resume(&first.resume_token).await.expect("resume");
    assert_eq!(back.peer.as_ref().unwrap().peer_id, peer_id);
    assert_eq!(back.resume_token, first.resume_token);
    assert_eq!(call.count().await, 1);

    // Silent to UDB but in the media room: stays.
    call.silent(&peer_id).await;
    call.sweep().await;
    assert_eq!(call.count().await, 1);

    // Gone from the media room: the place is free, the way back stays open.
    call.vanish(&peer_id).await;
    call.sweep().await;
    assert_eq!(call.count().await, 0);
    let back = call.resume(&first.resume_token).await.expect("resume");
    assert_eq!(
        back.peer.unwrap().state,
        webrtc_entity_pb::PeerState::Connected as i32
    );
    assert_eq!(call.count().await, 1);

    // The LiveKit client came back by itself after the sweep.
    call.vanish(&peer_id).await;
    call.sweep().await;
    call.enter(&peer_id).await;
    call.sweep().await;
    assert_eq!(call.count().await, 1);
    assert!(call.sfu.present.lock().await.contains(&peer_id));

    // While away the last place was taken: refused, and out of the media room.
    let second = call.join("Omar").await.expect("join");
    call.vanish(&peer_id).await;
    call.sweep().await;
    let third = call.join("Lila").await.expect("join");
    let full = call.resume(&first.resume_token).await.unwrap_err();
    assert_eq!(reason(&full), ROOM_FULL);
    call.enter(&peer_id).await;
    call.sweep().await;
    assert!(!call.sfu.present.lock().await.contains(&peer_id));
    assert_eq!(call.count().await, 2);

    // Leaving ends this peer only, once, and for good.
    assert!(call.leave(&second.resume_token).await.unwrap());
    assert!(!call.leave(&second.resume_token).await.unwrap());
    assert_eq!(call.count().await, 1);
    let ended = call.resume(&second.resume_token).await.unwrap_err();
    assert_eq!(reason(&ended), "CALL_ENDED");
    let forged = call.leave("udbrs_nobody.0").await.unwrap_err();
    assert_eq!(forged.code(), Code::PermissionDenied);

    // Another tenant cannot use the token, a closed room ends it.
    let foreign = call
        .svc
        .resume_session(Request::new(webrtc_pb::ResumeSessionRequest {
            tenant_id: call.tenants[1].clone(),
            resume_token: third.resume_token.clone(),
            ttl_seconds: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(reason(&foreign), "CALL_ENDED");
    call.svc
        .close_room(Request::new(webrtc_pb::CloseRoomRequest {
            tenant_id: call.tenants[0].clone(),
            room_id: call.room_id.clone(),
        }))
        .await
        .expect("close_room");
    let closed = call.resume(&third.resume_token).await.unwrap_err();
    assert_eq!(reason(&closed), "CALL_ENDED");
}

#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_guests_come_and_go_with_their_pass() {
    let call = Call::open(2).await;
    let pass = call.pass(1, false).await;
    let pass_id = pass.guest_pass.unwrap().guest_pass_id;

    let guest = call.guest(&pass.guest_token, "").await.expect("guest join");
    assert_eq!(guest.sfu_join_token, format!("media-{}", guest.peer_id));
    let used_up = call.guest(&pass.guest_token, "").await.unwrap_err();
    assert_eq!(reason(&used_up), "GUEST_PASS_USED_UP");
    // Coming back is not another use, also after the sweep.
    call.vanish(&guest.peer_id).await;
    call.sweep().await;
    let back = call
        .guest(&pass.guest_token, &guest.resume_token)
        .await
        .expect("guest resume");
    assert_eq!(back.peer_id, guest.peer_id);
    assert_eq!(call.uses(&pass_id).await.use_count, 1);
    // A guest does not come back as a member, nor with another pass.
    let as_member = call.resume(&guest.resume_token).await.unwrap_err();
    assert_eq!(reason(&as_member), "CALL_ENDED");
    let other = call.pass(0, false).await;
    let swapped = call
        .guest(&other.guest_token, &guest.resume_token)
        .await
        .unwrap_err();
    assert_eq!(reason(&swapped), "CALL_ENDED");
    // A wrong secret and a full room: no use is counted.
    let wrong = format!("{}0", &other.guest_token[..other.guest_token.len() - 1]);
    if wrong != other.guest_token {
        let err = call.guest(&wrong, "").await.unwrap_err();
        assert_eq!(reason(&err), "GUEST_PASS_INVALID");
    }
    call.join("Rina").await.expect("join");
    let full = call.guest(&other.guest_token, "").await.unwrap_err();
    assert_eq!(reason(&full), ROOM_FULL);
    let other_id = other.guest_pass.unwrap().guest_pass_id;
    assert_eq!(call.uses(&other_id).await.use_count, 0);

    // Another tenant cannot end the pass; its own can, and the guest is out.
    let revoke = |tenant: String| {
        call.svc
            .revoke_guest_pass(Request::new(webrtc_pb::RevokeGuestPassRequest {
                tenant_id: tenant,
                guest_pass_id: pass_id.clone(),
                keep_connected: false,
            }))
    };
    assert_eq!(
        revoke(call.tenants[1].clone()).await.unwrap_err().code(),
        Code::NotFound
    );
    let revoked = revoke(call.tenants[0].clone()).await.unwrap().into_inner();
    assert_eq!(revoked.removed_peer_count, 1);
    assert_eq!(call.count().await, 1);
    assert!(!call.sfu.present.lock().await.contains(&guest.peer_id));
    let out = call
        .guest(&pass.guest_token, &guest.resume_token)
        .await
        .unwrap_err();
    assert_eq!(reason(&out), "GUEST_PASS_REVOKED");
    // Back in with a media token from before the revocation: the sweep removes them.
    call.enter(&guest.peer_id).await;
    call.sweep().await;
    assert!(!call.sfu.present.lock().await.contains(&guest.peer_id));

    // An expired pass admits nobody new.
    let m = crate::runtime::native_catalog::native_model(
        "udb.core.webrtc.entity.v1.GuestPass",
        &["guest_pass_id", "expires_at"],
    );
    sqlx::query(&format!(
        "UPDATE {} SET {} = now() - interval '1 second' WHERE {} = $1::UUID",
        m.relation,
        m.q("expires_at"),
        m.q("guest_pass_id"),
    ))
    .bind(&other_id)
    .execute(&call.pool)
    .await
    .expect("expire the pass");
    let expired = call.guest(&other.guest_token, "").await.unwrap_err();
    assert_eq!(reason(&expired), "GUEST_PASS_EXPIRED");
}

#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_guests_wait_until_a_member_is_there() {
    let call = Call::open(0).await;
    let pass = call.pass(1, true).await;
    let pass_id = pass.guest_pass.unwrap().guest_pass_id;
    let waiting = call.guest(&pass.guest_token, "").await.unwrap_err();
    assert_eq!(reason(&waiting), "NO_MEMBER_PRESENT");
    assert_eq!(call.uses(&pass_id).await.use_count, 0, "waiting is no use");
    assert_eq!(call.count().await, 0);

    let member = call.join("Rina").await.expect("join");
    let guest = call.guest(&pass.guest_token, "").await.expect("let in");
    assert_eq!(call.count().await, 2);

    // The last member hangs up: the guest is outside again, with the way back.
    assert!(call.leave(&member.resume_token).await.unwrap());
    assert_eq!(call.count().await, 0);
    assert!(call.sfu.kicked.lock().await.contains(&guest.peer_id));
    let waiting = call
        .guest(&pass.guest_token, &guest.resume_token)
        .await
        .unwrap_err();
    assert_eq!(reason(&waiting), "NO_MEMBER_PRESENT");

    let member = call.join("Omar").await.expect("join");
    let back = call
        .guest(&pass.guest_token, &guest.resume_token)
        .await
        .expect("let in again");
    assert_eq!(back.peer_id, guest.peer_id);

    // The same when the member only vanishes.
    call.vanish(&member.peer.unwrap().peer_id).await;
    call.sweep().await;
    assert_eq!(call.count().await, 0);
    assert!(!call.sfu.present.lock().await.contains(&guest.peer_id));
}
