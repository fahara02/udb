//! Who may act on whose account, through the real handlers. Each test lists
//! every call that got through instead of stopping at the first.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::common::v1::CredentialType;
use crate::runtime::authz::{AuthzSnapshot, RoleBinding};
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};
use std::future::Future;
use tonic::{Request, Status};

const PASSWORD: &str = "CorrectHorse1!";
const NEW_PASSWORD: &str = "N3w!Passw0rd9";
const SOFT_AUTHENTICATOR: &str = "__UDB_WEBAUTHN_TEST__";
const TENANT: &str = "acme";
const OTHER_TENANT: &str = "globex";
const PROJECT: &str = "billing";

fn enable_soft_authenticator() {
    // SAFETY: the live auth tests run one at a time under `live_auth_db_lock`.
    unsafe {
        std::env::set_var("UDB_WEBAUTHN_RP_ID", "localhost");
        std::env::set_var("UDB_WEBAUTHN_ORIGIN", "http://localhost");
        std::env::set_var("UDB_WEBAUTHN_TEST_MODE", "1");
    }
}

/// The token of a tenant's owner: every admin scope, bound to one tenant.
fn owner(user_id: &str, tenant: &str) -> VerifiedClaimContext {
    test_claim_context(
        user_id,
        tenant,
        PROJECT,
        &["udb:admin", "udb:*"],
        &["organization_owner"],
    )
}

/// An ordinary person whose role carries the methods' own scopes.
fn person(user_id: &str) -> VerifiedClaimContext {
    test_claim_context(
        user_id,
        TENANT,
        PROJECT,
        &["udb:authn:enroll-mfa", "udb:authn:create-session"],
        &[],
    )
}

fn service(user_id: &str) -> VerifiedClaimContext {
    VerifiedClaimContext {
        service_identity: "spiffe://test.udb/portal".to_string(),
        credential_type: CredentialType::ServiceAccount as i32,
        ..test_claim_context(user_id, TENANT, PROJECT, &["udb:authn:create-session"], &[])
    }
}

/// Collects the calls that were not refused with PERMISSION_DENIED.
#[derive(Default)]
struct GotThrough(Vec<String>);

impl GotThrough {
    async fn try_as<T>(
        &mut self,
        caller: &VerifiedClaimContext,
        name: &str,
        call: impl Future<Output = Result<T, Status>>,
    ) {
        match scope_claim_context_for_test(caller.clone(), call).await {
            Ok(_) => self.0.push(name.to_string()),
            Err(status) if status.code() == tonic::Code::PermissionDenied => {}
            Err(status) => self
                .0
                .push(format!("{name}: {:?} {}", status.code(), status.message())),
        }
    }

    fn assert_none(self, who: &str) {
        assert!(self.0.is_empty(), "{who} got through: {:#?}", self.0);
    }
}

fn session_for(user: &authn_entity_pb::User) -> authn_pb::CreateSessionRequest {
    authn_pb::CreateSessionRequest {
        principal: Some(authn_pb::Principal {
            principal_id: user.user_id.clone(),
            user_id: user.user_id.clone(),
            tenant_id: user.tenant_id.clone(),
            project_id: user.project_id.clone(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn passkey_for(user: &authn_entity_pb::User) -> authn_pb::StartWebAuthnRegistrationRequest {
    authn_pb::StartWebAuthnRegistrationRequest {
        user_id: user.user_id.clone(),
        label: "added by somebody".to_string(),
        ..Default::default()
    }
}

async fn sign_in(
    svc: &super::super::AuthnServiceImpl,
    user: &authn_entity_pb::User,
) -> authn_pb::LoginResponse {
    svc.login(Request::new(authn_pb::LoginRequest {
        username: user.email.clone(),
        password: PASSWORD.to_string(),
        ..Default::default()
    }))
    .await
    .expect("sign in")
    .into_inner()
}

async fn active_sessions(svc: &super::super::AuthnServiceImpl, user_id: &str) -> usize {
    svc.list_sessions(Request::new(authn_pb::ListSessionsRequest {
        user_id: user_id.to_string(),
        active_only: true,
        ..Default::default()
    }))
    .await
    .expect("list sessions")
    .into_inner()
    .sessions
    .len()
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_tenant_owner_reaches_no_account_of_another_tenant_live() {
    let _guard = live_auth_db_lock().lock().await;
    enable_soft_authenticator();
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service(pool.clone());
    let attacker = create_verified_user(&svc, "owner", PASSWORD).await;
    let victim = create_verified_user_in(&svc, "victim", PASSWORD, OTHER_TENANT, PROJECT).await;
    let signed_in = sign_in(&svc, &victim).await;
    let otp = svc
        .send_otp(Request::new(authn_pb::SendOtpRequest {
            user_id: victim.user_id.clone(),
            otp_type: authn_entity_pb::OtpType::EmailVerification as i32,
            ..Default::default()
        }))
        .await
        .expect("send a code")
        .into_inner();
    // The victim's own open ceremony, finished by somebody else.
    let ceremony = svc
        .start_web_authn_registration(Request::new(passkey_for(&victim)))
        .await
        .expect("start registration in process")
        .into_inner();

    let caller = owner(&attacker.user_id, TENANT);
    let id = || victim.user_id.clone();
    let mut through = GotThrough::default();
    through
        .try_as(
            &caller,
            "StartWebAuthnRegistration",
            svc.start_web_authn_registration(Request::new(passkey_for(&victim))),
        )
        .await;
    through
        .try_as(
            &caller,
            "FinishWebAuthnRegistration",
            svc.finish_web_authn_registration(Request::new(
                authn_pb::FinishWebAuthnRegistrationRequest {
                    challenge_id: ceremony.challenge_id,
                    public_key_credential_json: SOFT_AUTHENTICATOR.to_string(),
                    ..Default::default()
                },
            )),
        )
        .await;
    through
        .try_as(
            &caller,
            "CreateSession",
            svc.create_session(Request::new(session_for(&victim))),
        )
        .await;
    through
        .try_as(
            &caller,
            "ResendOTP",
            svc.resend_otp(Request::new(authn_pb::ResendOtpRequest {
                original_otp_id: otp.otp_id,
                reason: "not_received".to_string(),
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "RevokeSession",
            svc.revoke_session(Request::new(authn_pb::RevokeSessionRequest {
                session_id: signed_in.session_id.clone(),
                ..Default::default()
            })),
        )
        .await;
    sign_in(&svc, &victim).await;
    through
        .try_as(
            &caller,
            "RevokeSession(all_for_principal)",
            svc.revoke_session(Request::new(authn_pb::RevokeSessionRequest {
                principal_id: id(),
                all_for_principal: true,
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "AdminRevokeSession",
            svc.admin_revoke_session(Request::new(authn_pb::AdminRevokeSessionRequest {
                user_id: id(),
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "AdminRevokeAllUserSessions",
            svc.admin_revoke_all_user_sessions(Request::new(
                authn_pb::AdminRevokeAllUserSessionsRequest {
                    user_id: id(),
                    ..Default::default()
                },
            )),
        )
        .await;
    for (name, request) in [
        (
            "EmergencyRevoke(principal)",
            authn_pb::EmergencyRevokeRequest {
                principal_id: id(),
                ..Default::default()
            },
        ),
        (
            "EmergencyRevoke(tenant)",
            authn_pb::EmergencyRevokeRequest {
                tenant_id: OTHER_TENANT.to_string(),
                ..Default::default()
            },
        ),
        (
            "EmergencyRevoke(token family)",
            authn_pb::EmergencyRevokeRequest {
                token_family_id: uuid::Uuid::new_v4().to_string(),
                ..Default::default()
            },
        ),
        (
            "EmergencyRevoke(signing key)",
            authn_pb::EmergencyRevokeRequest {
                signing_key_id: "a-key-of-every-tenant".to_string(),
                ..Default::default()
            },
        ),
    ] {
        through
            .try_as(&caller, name, svc.emergency_revoke(Request::new(request)))
            .await;
    }
    through
        .try_as(
            &caller,
            "ChangePassword",
            svc.change_password(Request::new(authn_pb::ChangePasswordRequest {
                user_id: id(),
                current_password: PASSWORD.to_string(),
                new_password: NEW_PASSWORD.to_string(),
                ..Default::default()
            })),
        )
        .await;
    through.assert_none("a tenant owner, on another tenant's account,");
    assert_eq!(active_sessions(&svc, &victim.user_id).await, 2);
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_person_acts_on_their_own_account_only_live() {
    let _guard = live_auth_db_lock().lock().await;
    enable_soft_authenticator();
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service(pool.clone());
    let me = create_verified_user(&svc, "me", PASSWORD).await;
    let colleague = create_verified_user(&svc, "colleague", PASSWORD).await;
    let enroll = |user: &authn_entity_pb::User| {
        Request::new(authn_pb::EnrollMfaRequest {
            user_id: user.user_id.clone(),
            mfa_type: authn_entity_pb::AuthFactorKind::Totp as i32,
            ..Default::default()
        })
    };
    let codes = |user: &authn_entity_pb::User| {
        Request::new(authn_pb::GenerateRecoveryCodesRequest {
            user_id: user.user_id.clone(),
            count: 10,
            ..Default::default()
        })
    };

    let caller = person(&me.user_id);
    let mut through = GotThrough::default();
    through
        .try_as(&caller, "EnrollMFA", svc.enroll_mfa(enroll(&colleague)))
        .await;
    through
        .try_as(
            &caller,
            "GenerateRecoveryCodes",
            svc.generate_recovery_codes(codes(&colleague)),
        )
        .await;
    through
        .try_as(
            &caller,
            "StartWebAuthnRegistration",
            svc.start_web_authn_registration(Request::new(passkey_for(&colleague))),
        )
        .await;
    through
        .try_as(
            &caller,
            "CreateSession",
            svc.create_session(Request::new(session_for(&colleague))),
        )
        .await;
    through
        .try_as(
            &caller,
            "ListSessions",
            svc.list_sessions(Request::new(authn_pb::ListSessionsRequest {
                user_id: colleague.user_id.clone(),
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "ChangePassword",
            svc.change_password(Request::new(authn_pb::ChangePasswordRequest {
                user_id: colleague.user_id.clone(),
                current_password: PASSWORD.to_string(),
                new_password: NEW_PASSWORD.to_string(),
                ..Default::default()
            })),
        )
        .await;
    // A session may carry only what the account itself holds.
    let mut inflated = session_for(&me);
    if let Some(principal) = inflated.principal.as_mut() {
        principal.scopes = vec!["udb:admin".to_string()];
        principal.roles = vec!["platform_admin".to_string()];
    }
    through
        .try_as(
            &caller,
            "CreateSession(own account, admin scope)",
            svc.create_session(Request::new(inflated)),
        )
        .await;
    through.assert_none("an ordinary person");

    // What must keep working: the own account, the tenant's admin, and the
    // tenant's sign-in backend.
    let admin = owner(&me.user_id, TENANT);
    let backend = service("7d3c9c1e-3f0a-4a53-9d6e-0d6f3f1f0a11");
    scope_claim_context_for_test(caller.clone(), svc.enroll_mfa(enroll(&me)))
        .await
        .expect("a person enrolls their own second factor");
    scope_claim_context_for_test(
        caller.clone(),
        svc.create_session(Request::new(session_for(&me))),
    )
    .await
    .expect("a person opens their own session");
    for (who, allowed) in [("admin", &admin), ("service account", &backend)] {
        scope_claim_context_for_test(allowed.clone(), svc.enroll_mfa(enroll(&colleague)))
            .await
            .unwrap_or_else(|err| panic!("{who} enrolls a person of the tenant: {err}"));
        scope_claim_context_for_test(
            allowed.clone(),
            svc.create_session(Request::new(session_for(&colleague))),
        )
        .await
        .unwrap_or_else(|err| panic!("{who} opens a session in the tenant: {err}"));
    }
    scope_claim_context_for_test(
        admin.clone(),
        svc.start_web_authn_registration(Request::new(passkey_for(&colleague))),
    )
    .await
    .expect("an admin starts a passkey for a person of the tenant");
    scope_claim_context_for_test(
        admin,
        svc.admin_revoke_all_user_sessions(Request::new(
            authn_pb::AdminRevokeAllUserSessionsRequest {
                user_id: colleague.user_id.clone(),
                ..Default::default()
            },
        )),
    )
    .await
    .expect("an admin ends the sessions of a person of the tenant");
    assert_eq!(active_sessions(&svc, &colleague.user_id).await, 0);
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_tenant_owner_cannot_take_over_a_platform_admin_live() {
    let _guard = live_auth_db_lock().lock().await;
    enable_soft_authenticator();
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let setup = authn_service(pool.clone());
    let attacker = create_verified_user(&setup, "owner", PASSWORD).await;
    let platform = create_verified_user(&setup, "platform", PASSWORD).await;
    let svc = authn_service(pool.clone()).with_authz_snapshot(Some(std::sync::Arc::new(
        arc_swap::ArcSwap::from_pointee(AuthzSnapshot {
            role_bindings: vec![RoleBinding {
                subject: platform.user_id.clone(),
                role: "platform_admin".to_string(),
                tenant: TENANT.to_string(),
                project: String::new(),
            }],
            default_allow: true,
            ..Default::default()
        }),
    )));
    let caller = owner(&attacker.user_id, TENANT);
    let mut through = GotThrough::default();
    through
        .try_as(
            &caller,
            "StartWebAuthnRegistration",
            svc.start_web_authn_registration(Request::new(passkey_for(&platform))),
        )
        .await;
    through
        .try_as(
            &caller,
            "CreateSession",
            svc.create_session(Request::new(session_for(&platform))),
        )
        .await;
    through
        .try_as(
            &service("7d3c9c1e-3f0a-4a53-9d6e-0d6f3f1f0a11"),
            "CreateSession(service account)",
            svc.create_session(Request::new(session_for(&platform))),
        )
        .await;
    through
        .try_as(
            &caller,
            "UpdateUser(email)",
            svc.update_user(Request::new(authn_pb::UpdateUserRequest {
                user_id: platform.user_id.clone(),
                email: format!("taken_{}@example.com", uuid::Uuid::new_v4().simple()),
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "AdminResetMfa",
            svc.admin_reset_mfa(Request::new(authn_pb::AdminResetMfaRequest {
                user_id: platform.user_id.clone(),
                reason: "test".to_string(),
                ..Default::default()
            })),
        )
        .await;
    through
        .try_as(
            &caller,
            "AdminSetTemporaryPassword",
            svc.admin_set_temporary_password(Request::new(
                authn_pb::AdminSetTemporaryPasswordRequest {
                    user_id: platform.user_id.clone(),
                    temporary_password: NEW_PASSWORD.to_string(),
                    reason: "test".to_string(),
                    ..Default::default()
                },
            )),
        )
        .await;
    through.assert_none("a tenant owner, on a platform admin,");
    // Harmless changes stay possible.
    scope_claim_context_for_test(
        caller,
        svc.update_user(Request::new(authn_pb::UpdateUserRequest {
            user_id: platform.user_id.clone(),
            full_name: "New Name".to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("a tenant owner corrects a name");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn wrong_codes_and_wrong_current_passwords_lock_the_account_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service(pool.clone());

    // Five wrong authenticator codes behind a correct password.
    let user = create_verified_user(&svc, "codes", PASSWORD).await;
    let secret = svc
        .enroll_mfa(Request::new(authn_pb::EnrollMfaRequest {
            user_id: user.user_id.clone(),
            mfa_type: authn_entity_pb::AuthFactorKind::Totp as i32,
            ..Default::default()
        }))
        .await
        .expect("enroll")
        .into_inner()
        .totp_secret;
    let code =
        || crate::runtime::authn::totp::current_code(&secret, now_unix()).expect("current code");
    assert!(
        svc.confirm_mfa_enrollment(Request::new(authn_pb::ConfirmMfaEnrollmentRequest {
            user_id: user.user_id.clone(),
            code: code(),
            ..Default::default()
        }))
        .await
        .expect("confirm")
        .into_inner()
        .enrolled
    );
    let with_code = |code: String| {
        Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: PASSWORD.to_string(),
            totp_code: code,
            ..Default::default()
        })
    };
    for _ in 0..4 {
        svc.login(with_code("not-a-code".to_string()))
            .await
            .expect_err("a wrong code");
    }
    svc.login(with_code(code()))
        .await
        .expect("four wrong codes do not lock, and a correct one clears them");
    for _ in 0..5 {
        svc.login(with_code("not-a-code".to_string()))
            .await
            .expect_err("a wrong code");
    }
    let locked = svc.login(with_code(code())).await;

    // Five wrong current passwords.
    let other = create_verified_user(&svc, "passwords", PASSWORD).await;
    let me = test_claim_context(&other.user_id, TENANT, PROJECT, &[], &[]);
    let change = |current: &str| {
        scope_claim_context_for_test(
            me.clone(),
            svc.change_password(Request::new(authn_pb::ChangePasswordRequest {
                current_password: current.to_string(),
                new_password: NEW_PASSWORD.to_string(),
                user_id: other.user_id.clone(),
                ..Default::default()
            })),
        )
    };
    for _ in 0..5 {
        change("WrongPassword9!")
            .await
            .expect_err("a wrong current password");
    }
    let locked_change = change(PASSWORD).await;
    assert!(
        locked.is_err() && locked_change.is_err(),
        "guessing was not stopped: codes locked={}, passwords locked={}",
        locked.is_err(),
        locked_change.is_err()
    );
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_person_changes_their_own_password_without_naming_themselves_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service(pool.clone());
    let user = create_verified_user(&svc, "own_password", PASSWORD).await;
    let changed = scope_claim_context_for_test(
        test_claim_context(&user.user_id, TENANT, PROJECT, &[], &[]),
        svc.change_password(Request::new(authn_pb::ChangePasswordRequest {
            current_password: PASSWORD.to_string(),
            new_password: NEW_PASSWORD.to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("change own password")
    .into_inner();
    assert_eq!(changed.user_id, user.user_id);
    svc.login(Request::new(authn_pb::LoginRequest {
        username: user.email.clone(),
        password: NEW_PASSWORD.to_string(),
        ..Default::default()
    }))
    .await
    .expect("sign in with the new password");
    cleanup_native_auth_db(&pool).await;
}
