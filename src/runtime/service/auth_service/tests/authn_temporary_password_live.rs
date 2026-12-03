//! Admin-issued temporary passwords: AdminSetTemporaryPassword, the
//! password_change_required gate on every token path, and
//! CompleteRequiredPasswordChange — against a live PostgreSQL.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
use crate::runtime::service::auth_service::events::{AuthEvent, AuthEventSink};
use crate::runtime::service::method_security::{scope_claim_context_for_test, test_claim_context};
use std::sync::{Arc, Mutex};
use tonic::Request;
use uuid::Uuid;

const TEMPORARY: &str = "TempHorse2!handover";
const CHOSEN: &str = "OwnHorse3!chosen";

/// Records every event body (and its compliance reason/decision) the service
/// emits, standalone or inside a transaction, so the test can prove no
/// password reaches the audit/outbox stream.
#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<(String, String)>>,
}

#[async_trait::async_trait]
impl AuthEventSink for RecordingSink {
    async fn emit(&self, event: AuthEvent) -> Result<(), String> {
        let record = format!(
            "{} {} {} {}",
            event.body,
            event.compliance.reason_code,
            event.compliance.decision_id,
            event.document_id
        );
        self.events
            .lock()
            .expect("recording sink lock")
            .push((event.topic.to_string(), record));
        Ok(())
    }

    async fn write_in_tx(
        &self,
        _conn: &mut sqlx::PgConnection,
        event: AuthEvent,
    ) -> Result<(), String> {
        self.emit(event).await
    }
}

fn reason(status: &tonic::Status) -> String {
    status
        .metadata()
        .get_bin(ERROR_DETAIL_METADATA_KEY)
        .and_then(|raw| raw.to_bytes().ok())
        .map(|raw| crate::runtime::executor_utils::decode_error_detail_from_raw(&raw).reason)
        .unwrap_or_default()
}

fn login(username: &str, password: &str) -> Request<authn_pb::LoginRequest> {
    Request::new(authn_pb::LoginRequest {
        username: username.to_string(),
        password: password.to_string(),
        device_name: "temporary-password".to_string(),
        ..Default::default()
    })
}

fn complete(
    username: &str,
    current: &str,
    new: &str,
) -> Request<authn_pb::CompleteRequiredPasswordChangeRequest> {
    Request::new(authn_pb::CompleteRequiredPasswordChangeRequest {
        username: username.to_string(),
        current_password: current.to_string(),
        new_password: new.to_string(),
        ..Default::default()
    })
}

#[tokio::test]
#[ignore = "requires live Postgres; native CI runs every ignored auth test"]
async fn live_postgres_admin_temporary_password_lifecycle() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let sink = Arc::new(RecordingSink::default());
    let svc = authn_service_with_jwt(pool.clone()).with_event_sink(sink.clone());
    let admin = create_verified_user(&svc, "tmp-admin", "CorrectHorse1!").await;
    let person = create_verified_user(&svc, "tmp-person", "CorrectHorse1!").await;
    let as_admin = |tenant: &str, scopes: &[&str]| {
        test_claim_context(&admin.user_id, tenant, &admin.project_id, scopes, &[])
    };
    let set_temporary = |user_id: &str| {
        Request::new(authn_pb::AdminSetTemporaryPasswordRequest {
            user_id: user_id.to_string(),
            temporary_password: TEMPORARY.to_string(),
            reason: "handed over in person".to_string(),
            ..Default::default()
        })
    };

    // Credentials the person holds before the admin acts.
    let before = svc
        .login(login(&person.email, "CorrectHorse1!"))
        .await
        .expect("login before the temporary password")
        .into_inner();
    assert!(before.refresh_token.starts_with("rt_"));

    // Without the method's scope (a reset grant is not enough) it is refused.
    let unscoped = scope_claim_context_for_test(
        as_admin(&person.tenant_id, &["udb:authn:admin-reset-password"]),
        svc.admin_set_temporary_password(set_temporary(&person.user_id)),
    )
    .await
    .expect_err("an admin-reset grant does not choose a person's password");
    assert_eq!(unscoped.code(), tonic::Code::PermissionDenied);

    // A tenant-A admin cannot set a tenant-B person's password.
    let foreign = scope_claim_context_for_test(
        as_admin("other-tenant", &["udb:authn:admin-set-temporary-password"]),
        svc.admin_set_temporary_password(set_temporary(&person.user_id)),
    )
    .await
    .expect_err("a foreign-tenant admin is refused");
    assert!(
        matches!(
            foreign.code(),
            tonic::Code::PermissionDenied | tonic::Code::NotFound
        ),
        "foreign tenant: {foreign:?}"
    );
    svc.login(login(&person.email, "CorrectHorse1!"))
        .await
        .expect("a refused admin call leaves the password unchanged");

    // A reason is required.
    let no_reason = scope_claim_context_for_test(
        as_admin(
            &person.tenant_id,
            &["udb:authn:admin-set-temporary-password"],
        ),
        svc.admin_set_temporary_password(Request::new(
            authn_pb::AdminSetTemporaryPasswordRequest {
                user_id: person.user_id.clone(),
                temporary_password: TEMPORARY.to_string(),
                ..Default::default()
            },
        )),
    )
    .await
    .expect_err("a temporary password needs a reason");
    assert_eq!(no_reason.code(), tonic::Code::InvalidArgument);

    let set = scope_claim_context_for_test(
        as_admin(
            &person.tenant_id,
            &["udb:authn:admin-set-temporary-password"],
        ),
        svc.admin_set_temporary_password(set_temporary(&person.user_id)),
    )
    .await
    .expect("the tenant's admin sets a temporary password")
    .into_inner();
    assert_eq!(set.user_id, person.user_id);
    assert!(set.revoked_sessions >= 2, "both earlier sessions end");
    assert!(set.password_change_required_at.is_some());

    // Everything issued before is dead: session, refresh family and bearer.
    let stale_session = svc
        .authenticate(Request::new(authn_pb::AuthnRequest {
            session_id: before.session_id.clone(),
            ..Default::default()
        }))
        .await
        .expect_err("the earlier session ends");
    assert_eq!(stale_session.code(), tonic::Code::Unauthenticated);
    svc.refresh_token(Request::new(authn_pb::RefreshTokenRequest {
        refresh_token: before.refresh_token.clone(),
        ..Default::default()
    }))
    .await
    .expect_err("the earlier refresh family ends");
    let stale_bearer = svc
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: before.access_token.clone(),
            token_type: authn_entity_pb::TokenType::JwtAccess as i32,
        }))
        .await
        .expect("validate the earlier bearer")
        .into_inner();
    assert!(
        !stale_bearer.valid,
        "the earlier bearer no longer validates"
    );
    let live_families: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM udb_authn.token_families \
         WHERE user_id::text = $1 AND revoked_at IS NULL",
    )
    .bind(&person.user_id)
    .fetch_one(&pool)
    .await
    .expect("count live refresh families");
    assert_eq!(live_families, 0);

    // The old password is gone; the temporary one opens no session. A wrong
    // password still answers as a wrong password (no state oracle).
    let old = svc
        .login(login(&person.email, "CorrectHorse1!"))
        .await
        .expect_err("the replaced password is refused");
    assert_eq!(old.code(), tonic::Code::Unauthenticated);
    let gated = svc
        .login(login(&person.email, TEMPORARY))
        .await
        .expect_err("a temporary password issues no token");
    assert_eq!(gated.code(), tonic::Code::FailedPrecondition);
    assert_eq!(reason(&gated), "UDB_PASSWORD_CHANGE_REQUIRED");
    let sessions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM udb_authn.sessions WHERE user_id::text = $1 AND is_active",
    )
    .bind(&person.user_id)
    .fetch_one(&pool)
    .await
    .expect("count live sessions");
    assert_eq!(sessions, 0, "the gated login opened no session");

    // Completing the change: same password refused, wrong temporary refused,
    // then it works exactly once.
    let same = svc
        .complete_required_password_change(complete(&person.email, TEMPORARY, TEMPORARY))
        .await
        .expect_err("the new password must differ");
    assert_eq!(same.code(), tonic::Code::InvalidArgument);
    let wrong = svc
        .complete_required_password_change(complete(&person.email, "WrongHorse4!x", CHOSEN))
        .await
        .expect_err("a wrong temporary password is refused");
    assert_eq!(wrong.code(), tonic::Code::Unauthenticated);
    let changed = svc
        .complete_required_password_change(complete(&person.username, TEMPORARY, CHOSEN))
        .await
        .expect("the person replaces the temporary password")
        .into_inner();
    assert_eq!(changed.user_id, person.user_id);
    let again = svc
        .complete_required_password_change(complete(&person.email, TEMPORARY, CHOSEN))
        .await
        .expect_err("the temporary password works once");
    assert_eq!(again.code(), tonic::Code::Unauthenticated);
    let replay = svc
        .login(login(&person.email, TEMPORARY))
        .await
        .expect_err("the temporary password no longer signs in");
    assert_eq!(replay.code(), tonic::Code::Unauthenticated);
    let after = svc
        .login(login(&person.email, CHOSEN))
        .await
        .expect("the chosen password signs in")
        .into_inner();
    assert!(!after.access_token.is_empty());
    let no_temporary = svc
        .complete_required_password_change(complete(&person.email, CHOSEN, "NextHorse5!y"))
        .await
        .expect_err("an account without a temporary password uses ChangePassword");
    assert_eq!(no_temporary.code(), tonic::Code::FailedPrecondition);

    // A service account keeps SetServiceAccountPassword.
    let (service, _) =
        create_service_account_with_grant(&svc, "tmp_service", "CorrectHorse1!", &["data:read"])
            .await;
    let refused = scope_claim_context_for_test(
        as_admin(
            &service.tenant_id,
            &["udb:authn:admin-set-temporary-password"],
        ),
        svc.admin_set_temporary_password(set_temporary(&service.user_id)),
    )
    .await
    .expect_err("a service account is refused");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);

    // CreateUser hands out a temporary password with the same first sign-in.
    let suffix = Uuid::new_v4().simple().to_string();
    let create = |reason: &str| {
        Request::new(authn_pb::CreateUserRequest {
            username: format!("tmp_created_{suffix}"),
            email: format!("tmp_created_{suffix}@example.com"),
            password: TEMPORARY.to_string(),
            tenant_id: person.tenant_id.clone(),
            project_id: person.project_id.clone(),
            full_name: "Temporary Created".to_string(),
            password_change_required: true,
            email_verified_by_admin: true,
            admin_reason: reason.to_string(),
            ..Default::default()
        })
    };
    let only_create = scope_claim_context_for_test(
        as_admin(&person.tenant_id, &["udb:authn:create-user"]),
        svc.create_user(create("radiologist onboarding")),
    )
    .await
    .expect_err("creating with a temporary password needs its own authority");
    assert_eq!(only_create.code(), tonic::Code::PermissionDenied);
    let both = [
        "udb:authn:create-user",
        "udb:authn:admin-set-temporary-password",
    ];
    let no_reason = scope_claim_context_for_test(
        as_admin(&person.tenant_id, &both),
        svc.create_user(create("")),
    )
    .await
    .expect_err("an admin attestation needs a reason");
    assert_eq!(no_reason.code(), tonic::Code::InvalidArgument);
    let created = scope_claim_context_for_test(
        as_admin(&person.tenant_id, &both),
        svc.create_user(create("radiologist onboarding")),
    )
    .await
    .expect("an admin creates a person with a temporary password")
    .into_inner();
    assert!(created.otp_id.is_empty(), "no verification code is issued");
    let created_user = created.user.expect("created user");
    assert_eq!(
        created_user.status,
        authn_entity_pb::UserStatus::Active as i32
    );
    let read = svc
        .get_user(Request::new(authn_pb::GetUserRequest {
            user_id: created_user.user_id.clone(),
            ..Default::default()
        }))
        .await
        .expect("read the created user")
        .into_inner()
        .user
        .expect("created user present");
    assert!(
        read.email_verified_at.is_some(),
        "the admin attested the email"
    );
    assert!(read.password_change_required_at.is_some());
    let otps: i64 =
        sqlx::query_scalar("SELECT COUNT(*)::bigint FROM udb_authn.otps WHERE user_id::text = $1")
            .bind(&created_user.user_id)
            .fetch_one(&pool)
            .await
            .expect("count the created user's codes");
    assert_eq!(otps, 0, "no verification code is stored");
    let first = svc
        .login(login(&created_user.email, TEMPORARY))
        .await
        .expect_err("the created person's first sign-in is gated");
    assert_eq!(reason(&first), "UDB_PASSWORD_CHANGE_REQUIRED");
    svc.complete_required_password_change(complete(&created_user.email, TEMPORARY, CHOSEN))
        .await
        .expect("the created person replaces the temporary password");
    let cleared = svc
        .get_user(Request::new(authn_pb::GetUserRequest {
            user_id: created_user.user_id.clone(),
            ..Default::default()
        }))
        .await
        .expect("re-read the created user")
        .into_inner()
        .user
        .expect("created user present");
    assert!(cleared.password_change_required_at.is_none());
    svc.login(login(&created_user.email, CHOSEN))
        .await
        .expect("the created person signs in with their own password");

    // The audit/outbox stream names the act, never a password.
    let events = sink.events.lock().expect("recording sink lock").clone();
    let temporary_set: Vec<&(String, String)> = events
        .iter()
        .filter(|(topic, record)| {
            topic == "udb.authn.user.password.temporary.set.v1" && record.contains(&person.user_id)
        })
        .collect();
    assert_eq!(temporary_set.len(), 1, "one temporary-password event");
    assert!(temporary_set[0].1.contains("handed over in person"));
    assert!(temporary_set[0].1.contains(&admin.user_id));
    for (topic, record) in &events {
        for secret in [TEMPORARY, CHOSEN] {
            assert!(
                !record.contains(secret),
                "{topic} carries a password: {record}"
            );
        }
    }
}
