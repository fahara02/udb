//! Every identity table forced, the broker an owner that cannot bypass row
//! security: sign-in, sessions, refresh, API keys and authorization work on the
//! identity pool, and a data-plane connection sees no identity row.

use super::support::*;
use crate::proto::udb::core::apikey::services::v1 as apikey_pb;
use crate::proto::udb::core::apikey::services::v1::api_key_service_server::ApiKeyService;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::authz::services::v1 as authz_pb;
use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;
use crate::proto::udb::core::common::v1 as common_pb;
use crate::runtime::authn::{PostgresSessionStore, SessionStore};
use crate::runtime::service::live_tests::owner_role_live::{OwnerDatabase, count};
use crate::runtime::service::method_security::{scope_claim_context_for_test, test_claim_context};
use crate::runtime::system_scope;
use tonic::Request;

const PASSWORD: &str = "CorrectHorse1!";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires live Postgres with CREATE ROLE and CREATE DATABASE; unfiltered native CI live lane"]
async fn live_forced_identity_tables_serve_sign_in_and_hide_from_the_data_plane() {
    let _guard = live_auth_db_lock().lock().await;
    for secret in ["UDB_PASSWORD_HASH_SECRET", "UDB_OTP_HASH_SECRET"] {
        if std::env::var_os(secret).is_none() {
            // SAFETY: the live auth tests run one at a time under `live_auth_db_lock`.
            unsafe { std::env::set_var(secret, "live-owner-role-hash") };
        }
    }
    system_scope::forget_identity_pools();
    crate::runtime::service::tenant_service::register_tenant_status_store(None);
    let db = OwnerDatabase::create().await;
    crate::runtime::service::live_tests::support::migrate_native_service_db(&db.owner).await;
    ensure_outbox_table(&db.owner).await;
    db.force_identity_tables().await;
    assert!(
        system_scope::establish_identity_pool(&db.owner)
            .await
            .expect("establish the identity pool"),
        "a forced identity table needs the identity pool"
    );
    let pool = system_scope::identity_pool("authn", db.owner.clone());
    let authn = authn_service_with_jwt(pool.clone());

    // The bootstrap the CLI runs, and a user of that tenant.
    let admin = crate::runtime::service::auth_service::bootstrap_admin_user(
        &db.owner_dsn,
        "owner-admin",
        "owner-admin@example.invalid",
        PASSWORD,
        "owner-auth",
        "billing",
    )
    .await
    .expect("bootstrap as the owner role");
    let tenant_id = admin.tenant_id.clone();
    let user = create_verified_user_in(&authn, "owner_user", PASSWORD, &tenant_id, "billing").await;

    // Sign-in, the session it opens, rotation and validation.
    let login = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "owner".to_string(),
            ..Default::default()
        }))
        .await
        .expect("sign in")
        .into_inner();
    let hash = crate::runtime::authn::hash_secret(&login.session_id, &authn.hash_key());
    assert!(
        PostgresSessionStore::new(pool.clone(), "")
            .get(&hash)
            .await
            .expect("read the session")
            .is_some()
    );
    let rotated = authn
        .refresh_token(Request::new(authn_pb::RefreshTokenRequest {
            refresh_token: login.refresh_token.clone(),
            ..Default::default()
        }))
        .await
        .expect("rotate the refresh token")
        .into_inner();
    let validated = authn
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: rotated.access_token,
            token_type: authn_entity_pb::TokenType::JwtAccess as i32,
        }))
        .await
        .expect("validate the bearer")
        .into_inner();
    assert!(validated.valid);

    // An API key of a service account, created and validated.
    let (owner, _) = create_service_account_with_grant_in(
        &authn,
        "owner_service",
        PASSWORD,
        &["data:read"],
        &tenant_id,
    )
    .await;
    let keys = api_key_service(pool.clone());
    let created = scope_claim_context_for_test(
        test_claim_context(&owner.user_id, &tenant_id, "billing", &[], &[]),
        keys.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "owner-key".to_string(),
            owner_id: owner.user_id.clone(),
            scopes: vec!["data:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: owner.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: tenant_id.clone(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create an API key")
    .into_inner();
    let valid = keys
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key,
            required_scope: "data:read".to_string(),
            ..Default::default()
        }))
        .await
        .expect("validate the API key")
        .into_inner();
    assert!(valid.valid);

    // An authorization decision through the services a broker builds.
    let broker = db.broker().await;
    let (_, authz, _) = broker.build_auth_services();
    let decision = authz
        .check_access(Request::new(authz_pb::CheckAccessRequest {
            user_id: admin.user_id.clone(),
            domain: tenant_id.clone(),
            tenant_id: tenant_id.clone(),
            project_id: "billing".to_string(),
            object: "invoice".to_string(),
            action: "data.select".to_string(),
            ..Default::default()
        }))
        .await
        .expect("authorization decision")
        .into_inner();
    assert!(decision.allowed, "{}", decision.reason);

    // A data-plane connection never set the platform setting: it sees nothing.
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT c.oid::regclass::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname IN ('udb_authn', 'udb_authz', 'udb_idp') AND c.relforcerowsecurity",
    )
    .fetch_all(&db.admin)
    .await
    .expect("list the forced tables");
    let mut stored = 0;
    for table in &tables {
        // Their policy shows a tenant-less code to anyone, forced or not.
        let shared = if table.ends_with(".otps") || table.ends_with(".recovery_codes") {
            " WHERE tenant_id IS NOT NULL"
        } else {
            ""
        };
        let sql = format!("SELECT count(*) FROM {table}{shared}");
        stored += count(&db.admin, &sql).await;
        assert_eq!(count(&db.owner, &sql).await, 0, "{table}");
    }
    assert!(stored > 0, "the identity tables hold rows");

    drop(broker);
    db.destroy().await;
    system_scope::forget_identity_pools();
}
