//! Whole calls against a real Postgres, with a media server that is only asked
//! who is in the room.

use super::*;
use crate::proto::udb::core::webrtc::entity::v1::{PeerRole, PeerState};
use std::collections::HashSet;
use tonic::Code;
use webrtc_pb::CallAction;

const TENANTS: usize = 2;

#[derive(Default)]
struct FakeSfu {
    /// Peers connected to the media room.
    present: Mutex<HashSet<String>>,
    kicked: Mutex<Vec<String>>,
    /// `role <peer> <role>` and `mute <peer>`, as they were asked for.
    told: Mutex<Vec<String>>,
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
    async fn apply_role(
        &self,
        _: &str,
        _: &str,
        participant: SfuParticipant<'_>,
    ) -> Result<(), String> {
        self.told.lock().await.push(format!(
            "role {} {}",
            participant.peer_id,
            controls::role_name(participant.role)
        ));
        Ok(())
    }
    async fn mute_microphone(&self, _: &str, _: &str, peer_id: &str) -> Result<(), String> {
        self.told.lock().await.push(format!("mute {peer_id}"));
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
        let (pool, svc) = tenant_scope_tests::live_postgres_webrtc_fixture().await;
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
        if !joined.waiting {
            self.enter(&joined.peer_id).await;
        }
        Ok(joined)
    }

    async fn join_as(
        &self,
        request: webrtc_pb::JoinSessionRequest,
    ) -> Result<webrtc_pb::JoinSessionResponse, Status> {
        let joined = self
            .svc
            .join_session(Request::new(webrtc_pb::JoinSessionRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
                display_name: "Someone".to_string(),
                ..request
            }))
            .await?
            .into_inner();
        if !joined.waiting {
            self.enter(&joined.peer.as_ref().unwrap().peer_id).await;
        }
        Ok(joined)
    }

    async fn role(&self, role: PeerRole) -> (String, String) {
        let joined = self
            .join_as(webrtc_pb::JoinSessionRequest {
                role: role as i32,
                ..Default::default()
            })
            .await
            .expect("join with a role");
        (joined.peer.unwrap().peer_id, joined.resume_token)
    }

    async fn control(
        &self,
        actor: &str,
        action: CallAction,
        peer_id: &str,
        role: PeerRole,
    ) -> Result<webrtc_pb::ControlCallResponse, Status> {
        self.svc
            .control_call(Request::new(webrtc_pb::ControlCallRequest {
                tenant_id: self.tenants[0].clone(),
                room_id: self.room_id.clone(),
                action: action as i32,
                peer_id: peer_id.to_string(),
                role: role as i32,
                actor_resume_token: actor.to_string(),
            }))
            .await
            .map(Response::into_inner)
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

const NONE: PeerRole = PeerRole::Unspecified;

/// A guest link with admission: outside without media and without a place, until
/// a host decides; the decision is the host's alone, and it is final.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_nobody_gets_in_before_a_host_lets_them() {
    let call = Call::open(3).await;
    let pass = call
        .svc
        .create_guest_pass(Request::new(webrtc_pb::CreateGuestPassRequest {
            tenant_id: call.tenants[0].clone(),
            room_id: call.room_id.clone(),
            needs_admission: true,
            ..Default::default()
        }))
        .await
        .expect("create_guest_pass")
        .into_inner();
    assert!(pass.guest_pass.as_ref().unwrap().needs_admission);
    let token = pass.guest_token.as_str();

    let guest = call.guest(token, "").await.expect("a guest may ask");
    assert!(guest.waiting && guest.sfu_url.is_empty() && guest.sfu_join_token.is_empty());
    assert!(!guest.resume_token.is_empty());
    assert_eq!(call.count().await, 0, "who waits takes no place");
    // No host is there: asking again changes nothing, also not after a sweep.
    call.sweep().await;
    let again = call.guest(token, &guest.resume_token).await.expect("ask");
    assert!(again.waiting && again.peer_id == guest.peer_id && again.sfu_join_token.is_empty());

    let (host, host_token) = call.role(PeerRole::Host).await;
    let (_, member_token) = call.role(PeerRole::Member).await;
    let seen = call
        .control(&host_token, CallAction::List, "", NONE)
        .await
        .expect("list");
    assert!(seen.host_present);
    assert_eq!(seen.peers.len(), 3);
    assert_eq!(
        seen.peers[0].peer_id, guest.peer_id,
        "who waits comes first"
    );
    assert_eq!(seen.peers[0].state, PeerState::Waiting as i32);
    assert_eq!(seen.peers[0].role, PeerRole::Guest as i32);

    // A member, the guest, and a forged token let nobody in.
    for (token, wanted) in [
        (member_token.as_str(), "NOT_A_HOST"),
        (guest.resume_token.as_str(), "NOT_A_HOST"),
        ("udbrs_x.y", "RESUME_TOKEN_INVALID"),
    ] {
        let refused = call
            .control(token, CallAction::Admit, &guest.peer_id, NONE)
            .await
            .expect_err("only a host lets people in");
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(reason(&refused), wanted);
    }

    // Two hosts at once are one admission.
    let admit = || call.control(&host_token, CallAction::Admit, &guest.peer_id, NONE);
    let (one, two) = tokio::join!(admit(), admit());
    one.expect("admit");
    two.expect("admitting twice is admitting once");
    let inside = call.guest(token, &guest.resume_token).await.expect("in");
    assert!(!inside.waiting && !inside.sfu_join_token.is_empty());
    assert_eq!(inside.peer_id, guest.peer_id);
    assert_eq!(call.count().await, 3);
    let late = call
        .control(&host_token, CallAction::Deny, &guest.peer_id, NONE)
        .await
        .expect_err("in already");
    assert_eq!(reason(&late), "NOT_WAITING");

    // The next guest is turned away and hears it, every time they ask.
    let denied = call.guest(token, "").await.expect("ask");
    call.control(&host_token, CallAction::Deny, &denied.peer_id, NONE)
        .await
        .expect("deny");
    for _ in 0..2 {
        let refused = call
            .guest(token, &denied.resume_token)
            .await
            .expect_err("turned away");
        assert_eq!(reason(&refused), "ADMISSION_DENIED");
    }
    // The call is full: a guest let in now still does not get in.
    let fourth = call.guest(token, "").await.expect("ask");
    call.control(&host_token, CallAction::Admit, &fourth.peer_id, NONE)
        .await
        .expect("admit");
    let full = call
        .guest(token, &fourth.resume_token)
        .await
        .expect_err("no place");
    assert_eq!(reason(&full), "ROOM_FULL");
    call.leave(&member_token).await.expect("someone leaves");
    call.guest(token, &fourth.resume_token)
        .await
        .expect("then there is one");
    // Whoever stops asking is forgotten.
    let gone = call.guest(token, "").await.expect("ask");
    let pm = peer_model();
    sqlx::query(&format!(
        "UPDATE {} SET {} = now() - interval '10 minutes' WHERE {} = $1::UUID",
        pm.relation,
        pm.q("updated_at"),
        pm.q("peer_id"),
    ))
    .bind(&gone.peer_id)
    .execute(&call.pool)
    .await
    .expect("age");
    call.sweep().await;
    let left = call
        .control(&host_token, CallAction::List, "", NONE)
        .await
        .expect("list");
    assert!(left.peers.iter().all(|peer| peer.peer_id != gone.peer_id));
    assert!(left.peers.iter().any(|peer| peer.peer_id == host));
}

/// One person, two devices: the second is refused, unless it takes the call over;
/// then the first is out and hears why.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_one_person_is_in_a_call_once() {
    let call = Call::open(1).await;
    let device = |take_over: bool| {
        call.join_as(webrtc_pb::JoinSessionRequest {
            person_id: "person-1".to_string(),
            role: PeerRole::Host as i32,
            take_over,
            ..Default::default()
        })
    };
    let first = device(false).await.expect("first device");
    let refused = device(false).await.expect_err("second device");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(reason(&refused), "ALREADY_IN_CALL");
    let first_peer = first.peer.as_ref().unwrap().peer_id.clone();
    call.resume(&first.resume_token)
        .await
        .expect("the refusal did not touch the first");

    // The room holds one: taking over needs no second place.
    let second = device(true).await.expect("takeover");
    assert_eq!(call.count().await, 1);
    assert!(call.sfu.kicked.lock().await.contains(&first_peer));
    let out = call
        .resume(&first.resume_token)
        .await
        .expect_err("the first device is out");
    assert_eq!(reason(&out), "REPLACED");
    // It comes back in with its old media token: the sweep puts it out again.
    call.enter(&first_peer).await;
    call.sweep().await;
    assert!(!call.sfu.present.lock().await.contains(&first_peer));

    // A device that is gone does not stand in the way.
    call.vanish(&second.peer.as_ref().unwrap().peer_id).await;
    call.sweep().await;
    device(false).await.expect("no takeover needed");
    assert_eq!(call.count().await, 1);

    // Two devices of one person at the same moment: one is in.
    let other = Call::open(0).await;
    let join = || {
        other.join_as(webrtc_pb::JoinSessionRequest {
            person_id: "person-2".to_string(),
            ..Default::default()
        })
    };
    let (one, two) = tokio::join!(join(), join());
    assert_eq!(
        usize::from(one.is_ok()) + usize::from(two.is_ok()),
        1,
        "exactly one"
    );
    assert_eq!(other.count().await, 1);
}

/// What a host may do, what stays impossible, and that the media server is told.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_webrtc_a_host_controls_the_call() {
    let call = Call::open(0).await;
    let (host, host_token) = call.role(PeerRole::Host).await;
    let (member, member_token) = call.role(PeerRole::Member).await;
    let (listener, _) = call.role(PeerRole::Listener).await;
    let act = |action, peer: &str, role| {
        let peer = peer.to_string();
        let (call, token) = (&call, host_token.as_str());
        async move { call.control(token, action, &peer, role).await }
    };

    // Rights follow the role at once.
    act(CallAction::SetRole, &member, PeerRole::Viewer)
        .await
        .expect("viewer");
    let role_note = format!("role {member} viewer");
    assert!(call.sfu.told.lock().await.contains(&role_note));
    let back = call.resume(&member_token).await.expect("resume");
    assert_eq!(back.peer.unwrap().role, PeerRole::Viewer as i32);
    // …and an old media token does not bring them back.
    call.sfu.told.lock().await.clear();
    call.sweep().await;
    assert!(call.sfu.told.lock().await.contains(&role_note));

    // There is always a host while one is in the call.
    let last = act(CallAction::SetRole, &host, PeerRole::Member)
        .await
        .expect_err("the only host");
    assert_eq!(reason(&last), "LAST_HOST");
    act(CallAction::SetRole, &member, PeerRole::Host)
        .await
        .expect("a second host");
    act(CallAction::SetRole, &host, PeerRole::Member)
        .await
        .expect("now the first may step down");
    let powerless = act(CallAction::List, "", NONE)
        .await
        .expect_err("a former host");
    assert_eq!(reason(&powerless), "NOT_A_HOST");
    call.control(&member_token, CallAction::SetRole, &host, PeerRole::Host)
        .await
        .expect("and back");

    // A guest cannot be a host, a listener stays one.
    let pass = call.pass(0, false).await;
    let guest = call.guest(&pass.guest_token, "").await.expect("guest");
    for (peer, role) in [
        (guest.peer_id.as_str(), PeerRole::Host),
        (listener.as_str(), PeerRole::Member),
        (member.as_str(), PeerRole::Listener),
    ] {
        let refused = act(CallAction::SetRole, peer, role)
            .await
            .expect_err("not a role to give");
        assert_eq!(refused.code(), Code::InvalidArgument);
    }

    // Mute one, mute all but the host who asks.
    call.sfu.told.lock().await.clear();
    act(CallAction::Mute, &guest.peer_id, NONE)
        .await
        .expect("mute");
    assert_eq!(
        *call.sfu.told.lock().await,
        [format!("mute {}", guest.peer_id)]
    );
    act(CallAction::Mute, "", NONE).await.expect("mute all");
    let told = call.sfu.told.lock().await.clone();
    assert!(told.contains(&format!("mute {member}")) && !told.contains(&format!("mute {host}")));

    // Removed is out, and says so.
    act(CallAction::Remove, &guest.peer_id, NONE)
        .await
        .expect("remove");
    let removed = call
        .guest(&pass.guest_token, &guest.resume_token)
        .await
        .expect_err("removed");
    assert_eq!(reason(&removed), "REMOVED");
    assert_eq!(call.count().await, 3);

    // The media server does not list a listener; the sweep must not count it out.
    call.vanish(&listener).await;
    call.sweep().await;
    assert_eq!(call.count().await, 3);

    // Another tenant's server cannot touch the call.
    let foreign = call
        .svc
        .control_call(Request::new(webrtc_pb::ControlCallRequest {
            tenant_id: call.tenants[1].clone(),
            room_id: call.room_id.clone(),
            action: CallAction::List as i32,
            ..Default::default()
        }))
        .await
        .expect_err("another tenant");
    assert_eq!(foreign.code(), Code::NotFound);

    // End it for everyone; the server's own call needs no host.
    call.control("", CallAction::List, "", NONE)
        .await
        .expect("a server lists");
    act(CallAction::End, "", NONE).await.expect("end");
    let ended = call.resume(&member_token).await.expect_err("over");
    assert_eq!(reason(&ended), "CALL_ENDED");
    assert_eq!(call.count().await, 0);

    // Every decision is on the event stream.
    let relation = call.svc.outbox_relation.clone().expect("outbox");
    let changes: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT payload::TEXT FROM {relation} WHERE topic = $1 AND payload::TEXT LIKE $2"
    ))
    .bind("udb.webrtc.peer.changed.v1")
    .bind(format!("%{}%", call.room_id))
    .fetch_all(&call.pool)
    .await
    .expect("outbox");
    for change in ["role", "muted", "removed"] {
        assert!(
            changes.iter().any(|row| row.contains(change)),
            "{change}: {changes:?}"
        );
    }
}
