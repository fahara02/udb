//! SMS as a second factor, end to end against a real Postgres and a real HTTP
//! gateway described only by configuration: enrol the verified phone, sign in,
//! step up, and every way it must be refused. The gateway is a loopback
//! listener, so the test-build-only loopback switch is on; nothing else about
//! the send differs from production.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::DataBrokerRuntime;
use crate::runtime::config::{DbConfig, UdbConfig};
use crate::runtime::service::DataBrokerService;
use crate::runtime::service::auth_service::AuthnServiceImpl;
use crate::runtime::service::live_tests::notification_http_live::{LoopbackSwitch, spawn_provider};
use crate::runtime::service::live_tests::ops_seams_live::EnvRestore;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};
use authn_entity_pb::AuthFactorKind;
use std::sync::Arc;
use tonic::{Code, Request, Status};

const PASSWORD: &str = "CorrectHorse1!";
const PHONE: &str = "+8801712345678";

/// A broker runtime with a fixed at-rest key and the given delivery providers,
/// as a start or a config reload builds it.
async fn runtime_with_providers(providers: Vec<serde_json::Value>) -> DataBrokerRuntime {
    use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
    let mut config = UdbConfig {
        primary: DbConfig {
            direct_dsn: live_pg_dsn(),
            ..DbConfig::default()
        },
        notification_delivery_providers: providers,
        ..UdbConfig::default()
    };
    config.encryption.keys.insert(1, B64.encode([0x5au8; 32]));
    DataBrokerRuntime::from_config(config).await
}

/// A form-encoded gateway that takes its credential in the body.
fn sms_gateway(addr: std::net::SocketAddr, sealed: &str) -> serde_json::Value {
    serde_json::json!({
        "channel": "SMS",
        "provider": "example-gateway",
        "endpoint_url": format!("http://{addr}/v1/messages"),
        "method": "PUT",
        "headers": {"X-Account": "42"},
        "wrapped_credential": sealed,
        "auth": "body",
        "body_format": "form",
        "body_template": "{\"key\":\"{{credential}}\",\"to\":\"{{to}}\",\"text\":\"{{body}}\"}",
        "success": {"statuses": [200]}
    })
}

async fn allow_sms(svc: &AuthnServiceImpl, tenant: &str, allow: Option<bool>) -> Option<bool> {
    svc.put_mfa_policy(Request::new(authn_pb::PutMfaPolicyRequest {
        tenant_id: tenant.to_string(),
        require_mfa: false,
        allow_sms: allow,
        ..Default::default()
    }))
    .await
    .expect("put MFA policy")
    .into_inner()
    .allow_sms
}

async fn login(
    svc: &AuthnServiceImpl,
    username: &str,
    mfa_otp_id: &str,
    code: &str,
) -> Result<authn_pb::LoginResponse, Status> {
    svc.login(Request::new(authn_pb::LoginRequest {
        username: username.to_string(),
        password: PASSWORD.to_string(),
        mfa_otp_id: mfa_otp_id.to_string(),
        totp_code: code.to_string(),
        device_name: "sms-mfa".to_string(),
        ..Default::default()
    }))
    .await
    .map(tonic::Response::into_inner)
}

async fn verify_phone(svc: &AuthnServiceImpl, user_id: &str, phone: &str) {
    let sent = svc
        .send_phone_verification(Request::new(authn_pb::SendPhoneVerificationRequest {
            user_id: user_id.to_string(),
            phone: phone.to_string(),
            ..Default::default()
        }))
        .await
        .expect("send phone verification")
        .into_inner();
    assert!(verify_issued_otp(svc, &sent.otp_id).await.verified);
}

async fn enroll(
    svc: &AuthnServiceImpl,
    user_id: &str,
) -> Result<authn_pb::EnrollMfaResponse, Status> {
    svc.enroll_mfa(Request::new(authn_pb::EnrollMfaRequest {
        user_id: user_id.to_string(),
        mfa_type: AuthFactorKind::SmsOtp as i32,
        ..Default::default()
    }))
    .await
    .map(tonic::Response::into_inner)
}

async fn confirm(svc: &AuthnServiceImpl, user_id: &str, otp_id: &str, code: &str) -> bool {
    svc.confirm_mfa_enrollment(Request::new(authn_pb::ConfirmMfaEnrollmentRequest {
        user_id: user_id.to_string(),
        otp_id: otp_id.to_string(),
        code: code.to_string(),
        ..Default::default()
    }))
    .await
    .expect("confirm answers")
    .into_inner()
    .enrolled
}

/// A six-digit code that is not `code`.
fn wrong(code: &str) -> &'static str {
    if code == "000000" { "111111" } else { "000000" }
}

#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn sms_second_factor_end_to_end_live() {
    let _guard = live_auth_db_lock().lock().await;
    // A configured webhook would take the codes instead of the provider.
    let _no_webhook = EnvRestore::set("UDB_OTP_DELIVERY_WEBHOOK_URL", "");
    let _loopback = LoopbackSwitch::enable();
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;

    let broker = DataBrokerService::with_runtime(
        crate::runtime::native_catalog::native_manifest().clone(),
        runtime_with_providers(Vec::new()).await,
    );
    let svc = authn_service_with_jwt(pool.clone())
        .with_system_notifier(Arc::new(broker.build_notification_service()));
    let tenant = uuid::Uuid::new_v4().to_string();
    let user = create_verified_user_in(&svc, "smsmfa", PASSWORD, &tenant, "default").await;
    let (user_id, username) = (user.user_id.as_str(), user.email.as_str());

    // The policy is the tenant's own: another tenant's caller cannot touch it.
    let foreign = scope_claim_context_for_test(
        test_claim_context(
            user_id,
            &uuid::Uuid::new_v4().to_string(),
            "default",
            &[],
            &[],
        ),
        svc.put_mfa_policy(Request::new(authn_pb::PutMfaPolicyRequest {
            tenant_id: tenant.clone(),
            allow_sms: Some(true),
            ..Default::default()
        })),
    )
    .await
    .expect_err("another tenant's caller");
    assert_eq!(foreign.code(), Code::PermissionDenied);

    // No tenant decision: enrolment is refused before anything is sent.
    let undecided = enroll(&svc, user_id).await.expect_err("default is off");
    assert_eq!(undecided.code(), Code::FailedPrecondition);
    assert!(undecided.message().contains("allow_sms"));
    assert_eq!(allow_sms(&svc, &tenant, Some(true)).await, Some(true));
    assert_eq!(
        allow_sms(&svc, &tenant, None).await,
        Some(true),
        "a put without allow_sms keeps the stored choice"
    );
    let unverified = enroll(&svc, user_id).await.expect_err("no verified phone");
    assert_eq!(unverified.code(), Code::FailedPrecondition);
    assert!(unverified.message().contains("verified phone"));

    // Configure a gateway the way a config reload does: the services stay up
    // and the next message uses it.
    let sealed = broker
        .runtime
        .load_full()
        .encrypt_secret_at_rest("gateway-secret")
        .expect("seal the gateway credential");
    let (addr, received) = spawn_provider("200 OK").await;
    if !crate::runtime::service::auth_service::authn::otp_dev_echo_enabled() {
        let refused = svc
            .send_phone_verification(Request::new(authn_pb::SendPhoneVerificationRequest {
                user_id: user_id.to_string(),
                phone: PHONE.to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("no gateway configured");
        assert_eq!(refused.code(), Code::FailedPrecondition);
        assert!(refused.message().contains("no SMS was sent"));
        let stored = svc
            .get_user(Request::new(authn_pb::GetUserRequest {
                user_id: user_id.to_string(),
                ..Default::default()
            }))
            .await
            .expect("read user")
            .into_inner()
            .user
            .expect("user");
        assert!(stored.phone.is_empty(), "a refused call changes no number");
    }
    broker.runtime.store(Arc::new(
        runtime_with_providers(vec![sms_gateway(addr, &sealed)]).await,
    ));
    // Only a code that went to the phone proves the phone: SendOTP refuses an
    // account without a number, and sends to the number, never to the email.
    let send_phone_otp = || {
        svc.send_otp(Request::new(authn_pb::SendOtpRequest {
            user_id: user_id.to_string(),
            otp_type: authn_entity_pb::OtpType::PhoneVerification as i32,
            ..Default::default()
        }))
    };
    let no_number = send_phone_otp().await.expect_err("no number to verify");
    assert_eq!(no_number.code(), Code::FailedPrecondition);
    assert!(no_number.message().contains("no phone number"));
    svc.send_phone_verification(Request::new(authn_pb::SendPhoneVerificationRequest {
        user_id: user_id.to_string(),
        phone: PHONE.to_string(),
        ..Default::default()
    }))
    .await
    .expect("store the number, unverified");
    let sent_before = received.lock().await.len();
    let sent = send_phone_otp()
        .await
        .expect("SendOTP(PHONE_VERIFICATION)")
        .into_inner();
    let otps = crate::runtime::native_catalog::native_model(
        "udb.core.authn.entity.v1.OTP",
        &["otp_id", "delivery_channel", "delivery_address"],
    );
    let route: (String, String) = sqlx::query_as(&format!(
        "SELECT {channel}::TEXT, {address}::TEXT FROM {rel} WHERE {id} = $1::UUID",
        channel = otps.q("delivery_channel"),
        address = otps.q("delivery_address"),
        rel = otps.relation,
        id = otps.q("otp_id"),
    ))
    .bind(&sent.otp_id)
    .fetch_one(&pool)
    .await
    .expect("read the code's route");
    assert_eq!(route, ("sms".to_string(), PHONE.to_string()));
    if !crate::runtime::service::auth_service::authn::otp_dev_echo_enabled() {
        assert_eq!(received.lock().await.len(), sent_before + 1);
    }
    assert!(verify_issued_otp(&svc, &sent.otp_id).await.verified);
    verify_phone(&svc, user_id, PHONE).await;
    let before = received.lock().await.len();

    // Enrol: the code reaches the gateway exactly as configured.
    let started = enroll(&svc, user_id).await.expect("enrol SMS");
    assert!(started.totp_secret.is_empty() && started.totp_qr_uri.is_empty());
    let code = issued_test_otp_code(&started.verify_otp_id);
    {
        let requests = received.lock().await;
        assert_eq!(requests.len(), before + 1, "sent before the call answered");
        let request = requests.last().expect("gateway request");
        assert_eq!(request.method, "PUT");
        assert_eq!(request.path, "/v1/messages");
        assert_eq!(request.headers["x-account"], "42");
        assert_eq!(
            request.headers["content-type"],
            "application/x-www-form-urlencoded"
        );
        assert!(!request.headers.contains_key("authorization"));
        let body = String::from_utf8(request.body.clone()).expect("form body");
        assert!(body.contains("key=gateway-secret"));
        assert!(body.contains("to=%2B8801712345678"));
        assert!(body.contains(&code));
    }
    // What the database keeps of the message is redacted.
    let logs = crate::runtime::native_catalog::native_model(
        "udb.core.notification.entity.v1.NotificationLog",
        &["recipient_id", "rendered_body", "status"],
    );
    let leaked: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {rel} WHERE {recipient}::TEXT = $1 AND {body} LIKE $2",
        rel = logs.relation,
        recipient = logs.q("recipient_id"),
        body = logs.q("rendered_body"),
    ))
    .bind(user_id)
    .bind(format!("%{code}%"))
    .fetch_one(&pool)
    .await
    .expect("scan notification logs");
    assert_eq!(leaked, 0, "the stored body never holds the code");

    assert!(!confirm(&svc, user_id, &started.verify_otp_id, wrong(&code)).await);
    assert!(confirm(&svc, user_id, &started.verify_otp_id, &code).await);
    assert!(
        !confirm(&svc, user_id, &started.verify_otp_id, &code).await,
        "a code is single use"
    );

    // Sign in: the first call sends the code, the second finishes with it.
    let prompt = login(&svc, username, "", "").await.expect("first step");
    assert!(prompt.mfa_required && prompt.access_token.is_empty());
    assert_eq!(prompt.mfa_factors, [AuthFactorKind::SmsOtp as i32]);
    assert!(!prompt.mfa_otp_id.is_empty());
    assert!(!prompt.mfa_otp_destination_masked.contains("12345"));
    assert!(prompt.mfa_otp_expires_in_seconds > 0);
    let code = issued_test_otp_code(&prompt.mfa_otp_id);
    login(&svc, username, &prompt.mfa_otp_id, wrong(&code))
        .await
        .expect_err("a wrong code signs nobody in");
    let signed_in = login(&svc, username, &prompt.mfa_otp_id, &code)
        .await
        .expect("second step");
    let security = crate::runtime::security::SecurityConfig {
        jwt_private_key: Some(include_str!("../../../testdata/jwt_rs256_private.pem").to_string()),
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..crate::runtime::security::SecurityConfig::default()
    };
    let (claims, assurance) = crate::runtime::security::validate_bearer_token_with_assurance(
        &security,
        &signed_in.access_token,
    )
    .expect("access token");
    assert_eq!(assurance.acr, "aal2");
    assert_eq!(assurance.amr, ["pwd", "sms"]);
    login(&svc, username, &prompt.mfa_otp_id, &code)
        .await
        .expect_err("the code is single use");

    // Step up with an SMS code.
    let session_jti = claims.jti.clone().expect("session-bound jti");
    let as_user = || VerifiedClaimContext {
        credential_id: session_jti.clone(),
        ..test_claim_context(user_id, &tenant, "default", &[], &[])
    };
    let challenge = || authn_pb::IssueMfaChallengeRequest {
        user_id: user_id.to_string(),
        factor_kind: AuthFactorKind::SmsOtp as i32,
        action: "payments.approve".to_string(),
        ..Default::default()
    };
    let issued = scope_claim_context_for_test(
        as_user(),
        svc.issue_mfa_challenge(Request::new(challenge())),
    )
    .await
    .expect("issue SMS step-up challenge")
    .into_inner();
    let challenges = crate::runtime::native_catalog::native_model(
        "udb.core.authn.entity.v1.MfaChallenge",
        &["challenge_id", "otp_id"],
    );
    let otp_id: String = sqlx::query_scalar(&format!(
        "SELECT {otp}::TEXT FROM {rel} WHERE {id} = $1::UUID",
        otp = challenges.q("otp_id"),
        rel = challenges.relation,
        id = challenges.q("challenge_id"),
    ))
    .bind(&issued.challenge_id)
    .fetch_one(&pool)
    .await
    .expect("stored challenge");
    let verified = scope_claim_context_for_test(
        as_user(),
        svc.verify_mfa_challenge(Request::new(authn_pb::VerifyMfaChallengeRequest {
            challenge_id: issued.challenge_id.clone(),
            code: issued_test_otp_code(&otp_id),
            ..Default::default()
        })),
    )
    .await
    .expect("verify step-up challenge")
    .into_inner();
    assert!(verified.verified && !verified.step_up_token.is_empty());
    assert_eq!(verified.amr, ["sms"]);

    // The tenant forbids SMS: no sign-in, no step-up, and nothing is sent.
    assert_eq!(allow_sms(&svc, &tenant, Some(false)).await, Some(false));
    let before = received.lock().await.len();
    let forbidden = login(&svc, username, "", "")
        .await
        .expect_err("an SMS-only account is refused, never let in by password alone");
    assert_eq!(forbidden.code(), Code::FailedPrecondition);
    let forbidden = scope_claim_context_for_test(
        as_user(),
        svc.issue_mfa_challenge(Request::new(challenge())),
    )
    .await
    .expect_err("step-up by SMS is refused");
    assert_eq!(forbidden.code(), Code::FailedPrecondition);
    assert_eq!(received.lock().await.len(), before);
    assert_eq!(allow_sms(&svc, &tenant, Some(true)).await, Some(true));

    // The gateway changes at runtime and refuses the message: the call says so.
    let (down_addr, down_received) = spawn_provider("503 Service Unavailable").await;
    broker.runtime.store(Arc::new(
        runtime_with_providers(vec![sms_gateway(down_addr, &sealed)]).await,
    ));
    let failed = login(&svc, username, "", "")
        .await
        .expect_err("a code that was not sent is not announced");
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(down_received.lock().await.len(), 1);
    assert_eq!(
        received.lock().await.len(),
        before,
        "the old gateway is out"
    );

    // Five wrong guesses use a code up, even for the right one.
    broker.runtime.store(Arc::new(
        runtime_with_providers(vec![sms_gateway(addr, &sealed)]).await,
    ));
    let new_phone = "+8801812345679";
    let replaced = svc
        .send_phone_verification(Request::new(authn_pb::SendPhoneVerificationRequest {
            user_id: user_id.to_string(),
            phone: new_phone.to_string(),
            ..Default::default()
        }))
        .await
        .expect("replace the phone")
        .into_inner();
    let code = issued_test_otp_code(&replaced.otp_id);
    for guess in [wrong(&code); 5].into_iter().chain([code.as_str()]) {
        let answer = svc
            .verify_otp(Request::new(authn_pb::VerifyOtpRequest {
                otp_id: replaced.otp_id.clone(),
                code: guess.to_string(),
            }))
            .await
            .expect("verify answers")
            .into_inner();
        assert!(!answer.verified);
    }

    // Replacing the phone removed the factor; verifying the new number does not
    // bring it back.
    let without_factor = login(&svc, username, "", "").await.expect("password login");
    assert!(!without_factor.mfa_required && !without_factor.access_token.is_empty());
    verify_phone(&svc, user_id, new_phone).await;
    let still_without = login(&svc, username, "", "").await.expect("password login");
    assert!(!still_without.mfa_required);

    // Enrol the new number, then disable the factor by name.
    let started = enroll(&svc, user_id).await.expect("enrol the new number");
    let code = issued_test_otp_code(&started.verify_otp_id);
    assert!(confirm(&svc, user_id, &started.verify_otp_id, &code).await);
    assert!(
        login(&svc, username, "", "")
            .await
            .expect("prompt")
            .mfa_required
    );
    svc.disable_mfa_factor(Request::new(authn_pb::DisableMfaFactorRequest {
        user_id: user_id.to_string(),
        factor_kind: AuthFactorKind::SmsOtp as i32,
        ..Default::default()
    }))
    .await
    .expect("disable SMS");
    assert!(
        !login(&svc, username, "", "")
            .await
            .expect("login")
            .mfa_required
    );

    cleanup_native_auth_db(&pool).await;
}
