//! Device sign-in (RFC 8628) against live Postgres: approve, deny, expiry,
//! replay, a caller of another tenant, polling too fast, the second-factor
//! rule, and an approver who signed out before the device came back.

use super::super::AuthnServiceImpl;
use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::entity::v1::{DeviceAuthorizationStatus, DevicePollStatus};
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::security::{
    SecurityConfig, TokenAssurance, validate_bearer_token_with_assurance,
};
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};
use tonic::{Code, Request, Status};

const PASSWORD: &str = "CorrectHorse1!";
const APPROVE_ACTION: &str = "authn.device_sign_in.approve";

fn token_assurance(token: &str) -> (String, TokenAssurance) {
    let security = SecurityConfig {
        jwt_private_key: Some(include_str!("../../../testdata/jwt_rs256_private.pem").to_string()),
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..SecurityConfig::default()
    };
    let (claims, assurance) =
        validate_bearer_token_with_assurance(&security, token).expect("issued access token");
    (claims.jti.expect("jti"), assurance)
}

/// A person signed in with a password: the bearer and the claim context the
/// method-security layer would install for it.
struct Approver {
    user_id: String,
    access_token: String,
    session_id: String,
    ctx: VerifiedClaimContext,
}

impl Approver {
    async fn sign_in(svc: &AuthnServiceImpl, tenant: &str, project: &str) -> Self {
        let user = create_verified_user_in(svc, "approver", PASSWORD, tenant, project).await;
        let login = svc
            .login(Request::new(authn_pb::LoginRequest {
                username: user.email.clone(),
                password: PASSWORD.to_string(),
                device_name: "browser".to_string(),
                ..Default::default()
            }))
            .await
            .expect("approver login")
            .into_inner();
        let (jti, _) = token_assurance(&login.access_token);
        Self {
            ctx: VerifiedClaimContext {
                credential_id: jti,
                auth_method: "pwd".to_string(),
                ..test_claim_context(&user.user_id, tenant, project, &[], &[])
            },
            user_id: user.user_id,
            access_token: login.access_token,
            session_id: login.session_id,
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.access_token)
                .parse()
                .expect("bearer metadata"),
        );
        request
    }

    async fn lookup(
        &self,
        svc: &AuthnServiceImpl,
        user_code: &str,
    ) -> Result<authn_pb::GetDeviceAuthorizationResponse, Status> {
        scope_claim_context_for_test(
            self.ctx.clone(),
            svc.get_device_authorization(self.request(authn_pb::GetDeviceAuthorizationRequest {
                user_code: user_code.to_string(),
                ..Default::default()
            })),
        )
        .await
        .map(tonic::Response::into_inner)
    }

    async fn approve(
        &self,
        svc: &AuthnServiceImpl,
        user_code: &str,
        step_up_token: &str,
    ) -> Result<authn_pb::ApproveDeviceAuthorizationResponse, Status> {
        scope_claim_context_for_test(
            self.ctx.clone(),
            svc.approve_device_authorization(self.request(
                authn_pb::ApproveDeviceAuthorizationRequest {
                    user_code: user_code.to_string(),
                    step_up_token: step_up_token.to_string(),
                    ..Default::default()
                },
            )),
        )
        .await
        .map(tonic::Response::into_inner)
    }

    async fn deny(
        &self,
        svc: &AuthnServiceImpl,
        user_code: &str,
    ) -> Result<authn_pb::DenyDeviceAuthorizationResponse, Status> {
        scope_claim_context_for_test(
            self.ctx.clone(),
            svc.deny_device_authorization(self.request(authn_pb::DenyDeviceAuthorizationRequest {
                user_code: user_code.to_string(),
                ..Default::default()
            })),
        )
        .await
        .map(tonic::Response::into_inner)
    }

    /// A step-up token for `action`, proven with an emailed code.
    async fn step_up(&self, svc: &AuthnServiceImpl, pool: &sqlx::PgPool, action: &str) -> String {
        let issued = scope_claim_context_for_test(
            self.ctx.clone(),
            svc.issue_mfa_challenge(self.request(authn_pb::IssueMfaChallengeRequest {
                user_id: self.user_id.clone(),
                factor_kind: authn_entity_pb::AuthFactorKind::EmailOtp as i32,
                action: action.to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect("issue step-up challenge")
        .into_inner();
        let otp_id: String = sqlx::query_scalar(
            "SELECT otp_id::TEXT FROM udb_authn.mfa_challenges WHERE challenge_id = $1::UUID",
        )
        .bind(&issued.challenge_id)
        .fetch_one(pool)
        .await
        .expect("stored challenge");
        scope_claim_context_for_test(
            self.ctx.clone(),
            svc.verify_mfa_challenge(self.request(authn_pb::VerifyMfaChallengeRequest {
                challenge_id: issued.challenge_id,
                code: issued_test_otp_code(&otp_id),
                ..Default::default()
            })),
        )
        .await
        .expect("verify step-up challenge")
        .into_inner()
        .step_up_token
    }
}

async fn allow_device_sign_in(svc: &AuthnServiceImpl, tenant: &str) {
    let policy = svc
        .put_tenant_auth_policy(Request::new(authn_pb::PutTenantAuthPolicyRequest {
            tenant_id: tenant.to_string(),
            magic_link_base_url: "https://app.example.com/auth".to_string(),
            device_sign_in_enabled: Some(true),
            ..Default::default()
        }))
        .await
        .expect("allow device sign-in")
        .into_inner()
        .policy
        .expect("stored policy");
    assert!(policy.device_sign_in_enabled);
}

async fn start(
    svc: &AuthnServiceImpl,
    tenant: &str,
) -> Result<authn_pb::StartDeviceAuthorizationResponse, Status> {
    svc.start_device_authorization(Request::new(authn_pb::StartDeviceAuthorizationRequest {
        tenant_hint: tenant.to_string(),
        client_name: "Example CLI".to_string(),
        device_name: "build-host".to_string(),
        ip_address: "203.0.113.9".to_string(),
        // Longer than the session row's label column on purpose.
        user_agent: "example-cli/1 ".repeat(20),
        ..Default::default()
    }))
    .await
    .map(tonic::Response::into_inner)
}

async fn poll(
    svc: &AuthnServiceImpl,
    device_code: &str,
) -> Result<authn_pb::PollDeviceAuthorizationResponse, Status> {
    svc.poll_device_authorization(Request::new(authn_pb::PollDeviceAuthorizationRequest {
        device_code: device_code.to_string(),
        ..Default::default()
    }))
    .await
    .map(tonic::Response::into_inner)
}

/// Let the poll interval pass without sleeping.
async fn wait_out_interval(pool: &sqlx::PgPool) {
    sqlx::query(
        "UPDATE udb_authn.device_authorizations \
         SET last_polled_at = last_polled_at - interval '2 minutes'",
    )
    .execute(pool)
    .await
    .expect("age the last poll");
}

#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_postgres_device_sign_in_approve_poll_pacing_and_replay() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service_with_jwt(pool.clone());

    // Off until the tenant allows it.
    let refused = start(&svc, "acme").await.expect_err("off by default");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    allow_device_sign_in(&svc, "acme").await;
    let approver = Approver::sign_in(&svc, "acme", "billing").await;

    let started = start(&svc, "acme").await.expect("start");
    assert_eq!(started.interval_seconds, 5);
    assert_eq!(started.expires_in, 600);
    assert_eq!(
        started.verification_uri,
        "https://app.example.com/auth/device"
    );
    assert!(
        started
            .verification_uri_complete
            .ends_with(&started.user_code)
    );
    // Neither code is stored as given.
    let raw_codes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM udb_authn.device_authorizations d \
         WHERE d::TEXT LIKE '%' || $1 || '%' OR d::TEXT LIKE '%' || $2 || '%' \
            OR d::TEXT LIKE '%' || $3 || '%'",
    )
    .bind(&started.device_code)
    .bind(&started.user_code)
    .bind(started.user_code.replace('-', ""))
    .fetch_one(&pool)
    .await
    .expect("scan rows");
    assert_eq!(raw_codes, 0);

    // The first poll is pending; an immediate second one is too fast, and the
    // interval grows for good.
    let pending = poll(&svc, &started.device_code).await.expect("first poll");
    assert_eq!(
        pending.status,
        DevicePollStatus::AuthorizationPending as i32
    );
    assert_eq!(pending.interval_seconds, 5);
    assert!(pending.access_token.is_empty() && pending.session_id.is_empty());
    let hurried = poll(&svc, &started.device_code).await.expect("second poll");
    assert_eq!(hurried.status, DevicePollStatus::SlowDown as i32);
    assert_eq!(hurried.interval_seconds, 10);

    // The person sees who asks, typing the code their own way.
    let typed = started.user_code.to_lowercase().replace('-', " ");
    let shown = approver.lookup(&svc, &typed).await.expect("lookup");
    assert_eq!(shown.status, DeviceAuthorizationStatus::Pending as i32);
    assert_eq!(shown.client_name, "Example CLI");
    assert_eq!(shown.device_name, "build-host");
    assert_eq!(shown.ip_address, "203.0.113.9");
    assert!(!shown.step_up_required);

    let approved = approver.approve(&svc, &typed, "").await.expect("approve");
    assert_eq!(approved.status, DeviceAuthorizationStatus::Approved as i32);
    let twice = approver
        .approve(&svc, &typed, "")
        .await
        .expect_err("decided once");
    assert_eq!(twice.code(), Code::FailedPrecondition);
    assert_eq!(
        approver
            .deny(&svc, &typed)
            .await
            .expect_err("decided once")
            .code(),
        Code::FailedPrecondition
    );

    // Several polls at once: exactly one gets the session.
    wait_out_interval(&pool).await;
    let (a, b, c) = tokio::join!(
        poll(&svc, &started.device_code),
        poll(&svc, &started.device_code),
        poll(&svc, &started.device_code),
    );
    let mut sessions: Vec<_> = [a, b, c].into_iter().filter_map(Result::ok).collect();
    assert_eq!(sessions.len(), 1, "one session per approval");
    let session = sessions.remove(0);
    assert_eq!(session.status, DevicePollStatus::Approved as i32);
    assert_eq!(session.user_id, approver.user_id);
    assert!(!session.session_id.is_empty() && !session.refresh_token.is_empty());

    // The device's token states the approver's method and time, nothing more.
    let (_, browser) = token_assurance(&approver.access_token);
    let (_, device) = token_assurance(&session.access_token);
    assert_eq!(device.amr, ["pwd"]);
    assert_eq!(device.amr, browser.amr);
    assert_eq!(device.acr, "aal1");
    assert_eq!(device.auth_time, browser.auth_time);
    let validated = svc
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: session.access_token,
            token_type: authn_entity_pb::TokenType::JwtAccess as i32,
        }))
        .await
        .expect("validate device token")
        .into_inner();
    assert!(validated.valid);

    // Replay: the used code is refused like an unknown one.
    wait_out_interval(&pool).await;
    let replay = poll(&svc, &started.device_code).await.expect_err("used up");
    let unknown = poll(&svc, "no-such-code").await.expect_err("unknown");
    assert_eq!(replay.code(), Code::Unauthenticated);
    assert_eq!(replay.code(), unknown.code());
    assert_eq!(replay.message(), unknown.message());

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_postgres_device_sign_in_deny_expiry_and_other_tenant() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service_with_jwt(pool.clone());
    allow_device_sign_in(&svc, "acme").await;
    allow_device_sign_in(&svc, "globex").await;
    let approver = Approver::sign_in(&svc, "acme", "billing").await;
    let stranger = Approver::sign_in(&svc, "globex", "billing").await;

    // A person of another tenant can do nothing with the code, and hears what
    // an unknown code hears.
    let started = start(&svc, "acme").await.expect("start");
    let unknown = stranger
        .lookup(&svc, "BBBB-BBBB")
        .await
        .expect_err("unknown code");
    for refused in [
        stranger.lookup(&svc, &started.user_code).await.err(),
        stranger.approve(&svc, &started.user_code, "").await.err(),
        stranger.deny(&svc, &started.user_code).await.err(),
    ] {
        let refused = refused.expect("another tenant's code");
        assert_eq!(refused.code(), Code::NotFound);
        assert_eq!(refused.message(), unknown.message());
    }
    let still_pending = poll(&svc, &started.device_code).await.expect("poll");
    assert_eq!(
        still_pending.status,
        DevicePollStatus::AuthorizationPending as i32
    );

    // Denied: the device is told, and an approval no longer counts.
    let denied = approver.deny(&svc, &started.user_code).await.expect("deny");
    assert_eq!(denied.status, DeviceAuthorizationStatus::Denied as i32);
    approver
        .approve(&svc, &started.user_code, "")
        .await
        .expect_err("already denied");
    let answer = poll(&svc, &started.device_code).await.expect("poll");
    assert_eq!(answer.status, DevicePollStatus::AccessDenied as i32);
    assert!(answer.access_token.is_empty() && answer.session_id.is_empty());

    // Expired: neither an open nor an approved sign-in works any more.
    let open = start(&svc, "acme").await.expect("start");
    let granted = start(&svc, "acme").await.expect("start");
    approver
        .approve(&svc, &granted.user_code, "")
        .await
        .expect("approve in time");
    sqlx::query(
        "UPDATE udb_authn.device_authorizations SET expires_at = now() - interval '1 minute'",
    )
    .execute(&pool)
    .await
    .expect("expire sign-ins");
    for device_code in [&open.device_code, &granted.device_code] {
        let answer = poll(&svc, device_code).await.expect("poll");
        assert_eq!(answer.status, DevicePollStatus::Expired as i32);
        assert!(answer.access_token.is_empty() && answer.session_id.is_empty());
    }
    let late = approver
        .approve(&svc, &open.user_code, "")
        .await
        .expect_err("too late");
    assert_eq!(late.code(), Code::NotFound);

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_postgres_device_sign_in_needs_the_second_factor_and_a_live_approver() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service_with_jwt(pool.clone());
    allow_device_sign_in(&svc, "acme").await;
    let approver = Approver::sign_in(&svc, "acme", "billing").await;

    // Approved with one factor, then the tenant starts to require two before
    // the device comes back: refused, and the code is used up.
    let early = start(&svc, "acme").await.expect("start");
    approver
        .approve(&svc, &early.user_code, "")
        .await
        .expect("one factor is enough so far");
    svc.put_mfa_policy(Request::new(authn_pb::PutMfaPolicyRequest {
        tenant_id: "acme".to_string(),
        require_mfa: true,
        ..Default::default()
    }))
    .await
    .expect("require two factors");
    let refused = poll(&svc, &early.device_code)
        .await
        .expect_err("two factors are required now");
    assert_eq!(refused.code(), Code::FailedPrecondition);

    // A password sign-in alone no longer approves, nor does a step-up token
    // for another action; one for this action does.
    let started = start(&svc, "acme").await.expect("start");
    let shown = approver
        .lookup(&svc, &started.user_code)
        .await
        .expect("lookup");
    assert!(shown.step_up_required);
    assert_eq!(shown.step_up_action, APPROVE_ACTION);
    let other_action = approver.step_up(&svc, &pool, "payments.approve").await;
    for token in ["", other_action.as_str()] {
        let refused = approver
            .approve(&svc, &started.user_code, token)
            .await
            .expect_err("no second factor for this approval");
        assert_eq!(refused.code(), Code::FailedPrecondition);
    }
    let step_up_token = approver.step_up(&svc, &pool, APPROVE_ACTION).await;
    approver
        .approve(&svc, &started.user_code, &step_up_token)
        .await
        .expect("approve with a step-up token");
    let session = poll(&svc, &started.device_code).await.expect("poll");
    assert_eq!(session.status, DevicePollStatus::Approved as i32);
    // The step-up allowed the approval; the session still states only how the
    // approver signed in.
    let (_, device) = token_assurance(&session.access_token);
    assert_eq!(device.amr, ["pwd"]);
    assert_eq!(device.acr, "aal1");

    // The approver's session ends before the device collects its own.
    let abandoned = start(&svc, "acme").await.expect("start");
    approver
        .approve(&svc, &abandoned.user_code, &step_up_token)
        .await
        .expect("approve");
    svc.revoke_session(Request::new(authn_pb::RevokeSessionRequest {
        session_id: approver.session_id.clone(),
        revoke_reason: "live_test".to_string(),
        ..Default::default()
    }))
    .await
    .map(|ended| assert_eq!(ended.into_inner().revoked_count, 1))
    .expect("end the approver's session");
    let refused = poll(&svc, &abandoned.device_code)
        .await
        .expect_err("the approver signed out");
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        poll(&svc, &abandoned.device_code)
            .await
            .expect_err("used up")
            .code(),
        Code::Unauthenticated
    );

    cleanup_native_auth_db(&pool).await;
}
