//! The quick-unlock PIN against a live PostgreSQL: right and wrong PIN, the
//! lock under parallel guesses, another person's session, no step-up from a
//! PIN, and the PIN cleared by a password change and by an erasure.

use tonic::Request;

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
use crate::runtime::security::{SecurityConfig, validate_bearer_token};
use crate::runtime::service::auth_service::AuthnServiceImpl;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};

const PASSWORD: &str = "CorrectHorse1!";
const NEW_PASSWORD: &str = "OwnHorse3!chosen";
const PIN: &str = "2580";
const WRONG: &str = "1739";

fn reason(status: &tonic::Status) -> String {
    status
        .metadata()
        .get_bin(ERROR_DETAIL_METADATA_KEY)
        .and_then(|raw| raw.to_bytes().ok())
        .map(|raw| {
            crate::runtime::executor_utils::decode_error_detail_from_raw(&raw).policy_decision_id
        })
        .unwrap_or_default()
}

/// Sign in and return the caller as the gate would see it, with the token.
async fn sign_in(
    svc: &AuthnServiceImpl,
    user: &authn_entity_pb::User,
) -> (VerifiedClaimContext, String) {
    let token = svc
        .login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "quick-unlock".to_string(),
            ..Default::default()
        }))
        .await
        .expect("login")
        .into_inner()
        .access_token;
    let security = SecurityConfig {
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..SecurityConfig::default()
    };
    let claims = validate_bearer_token(&security, &token).expect("token verifies");
    let mut caller = test_claim_context(&user.user_id, &user.tenant_id, &user.project_id, &[], &[]);
    caller.credential_id = claims.jti.expect("jti");
    (caller, token)
}

async fn set_pin(svc: &AuthnServiceImpl, caller: &VerifiedClaimContext, pin: &str) {
    scope_claim_context_for_test(
        caller.clone(),
        svc.set_quick_unlock_pin(Request::new(authn_pb::SetQuickUnlockPinRequest {
            pin: pin.to_string(),
            current_password: PASSWORD.to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("set PIN");
}

async fn unlock(
    svc: &AuthnServiceImpl,
    caller: &VerifiedClaimContext,
    pin: &str,
) -> Result<bool, String> {
    scope_claim_context_for_test(
        caller.clone(),
        svc.verify_quick_unlock_pin(Request::new(authn_pb::VerifyQuickUnlockPinRequest {
            pin: pin.to_string(),
            ..Default::default()
        })),
    )
    .await
    .map(|response| response.into_inner().unlocked)
    .map_err(|status| reason(&status))
}

async fn pin_rows(pool: &sqlx::PgPool, user_id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM udb_authn.quick_unlock_pins WHERE user_id = $1::UUID")
        .bind(user_id)
        .fetch_one(pool)
        .await
        .expect("count PIN rows")
}

#[tokio::test]
#[ignore = "requires live Postgres; native CI runs every ignored auth test"]
async fn live_postgres_quick_unlock_pin() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service_with_jwt(pool.clone());
    let person = create_verified_user(&svc, "pin-person", PASSWORD).await;
    let other = create_verified_user(&svc, "pin-other", PASSWORD).await;
    let (caller, token) = sign_in(&svc, &person).await;
    let (other_caller, _) = sign_in(&svc, &other).await;

    assert_eq!(
        unlock(&svc, &caller, PIN).await,
        Err("quick_unlock_pin_not_set".to_string())
    );
    set_pin(&svc, &caller, PIN).await;
    assert_eq!(unlock(&svc, &caller, PIN).await, Ok(true));
    assert_eq!(
        unlock(&svc, &caller, WRONG).await,
        Err("quick_unlock_pin_wrong".to_string())
    );
    assert_eq!(unlock(&svc, &caller, PIN).await, Ok(true));

    // Another person's session reaches only their own PIN, and a subject with
    // somebody else's session reaches nothing.
    assert_eq!(
        unlock(&svc, &other_caller, PIN).await,
        Err("quick_unlock_pin_not_set".to_string())
    );
    let mut borrowed = caller.clone();
    borrowed.credential_id = other_caller.credential_id.clone();
    assert_eq!(
        unlock(&svc, &borrowed, PIN).await,
        Err("quick_unlock_no_open_session".to_string())
    );

    // A PIN is no second factor: nothing here is a step-up.
    let stepped = scope_claim_context_for_test(
        caller.clone(),
        svc.check_step_up(Request::new(authn_pb::CheckStepUpRequest {
            action: "payments.approve".to_string(),
            step_up_token: token,
            ..Default::default()
        })),
    )
    .await
    .expect("check step up")
    .into_inner();
    assert!(!stepped.satisfied);

    // Twenty guesses at once: the limit is five, whoever gets there first.
    let guesses = futures::future::join_all((0..20).map(|_| unlock(&svc, &caller, WRONG))).await;
    let answered = |wanted: &str| {
        guesses
            .iter()
            .filter(|guess| guess.as_ref().err().is_some_and(|got| got == wanted))
            .count()
    };
    assert_eq!(answered("quick_unlock_pin_wrong"), 4, "{guesses:?}");
    assert_eq!(answered("quick_unlock_pin_locked"), 16, "{guesses:?}");
    assert_eq!(
        unlock(&svc, &caller, PIN).await,
        Err("quick_unlock_pin_locked".to_string())
    );

    // A new full sign-in opens it again.
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let (again, _) = sign_in(&svc, &person).await;
    assert_eq!(unlock(&svc, &again, PIN).await, Ok(true));

    // A password change clears it.
    scope_claim_context_for_test(
        again.clone(),
        svc.change_password(Request::new(authn_pb::ChangePasswordRequest {
            current_password: PASSWORD.to_string(),
            new_password: NEW_PASSWORD.to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("change password");
    assert_eq!(pin_rows(&pool, &person.user_id).await, 0);

    // An erasure clears it.
    set_pin(&svc, &other_caller, PIN).await;
    assert_eq!(pin_rows(&pool, &other.user_id).await, 1);
    let admin = test_claim_context(
        &person.user_id,
        &other.tenant_id,
        &other.project_id,
        &["udb:authn:erase-user"],
        &[],
    );
    scope_claim_context_for_test(
        admin,
        svc.erase_user(Request::new(authn_pb::EraseUserRequest {
            user_id: other.user_id.clone(),
            confirm_user_id: other.user_id.clone(),
            reason: "quick unlock live".to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("erase user");
    assert_eq!(pin_rows(&pool, &other.user_id).await, 0);
}
