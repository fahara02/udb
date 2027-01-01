//! A role taken away while the access token is still valid: the next native call
//! and the next data-plane call are refused, and a service account keeps what
//! its grant gives — against a live PostgreSQL.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use tonic::Request;
use tonic::body::BoxBody;
use tonic::codegen::{Service, http};

use super::support::*;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::authz::services::v1 as authz_pb;
use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;
use crate::runtime::authz::AuthzPolicy;
use crate::runtime::credential_layer::{PreresolvedCredentials, VerifiedPrincipal};
use crate::runtime::security::{SecurityConfig, security_from_request, validate_bearer_token};
use crate::runtime::service::DataBrokerService;
use crate::runtime::service::method_security::MethodSecurityLayer;

const PASSWORD: &str = "CorrectHorse1!";
const ROLE_SCOPE: &str = "udb:authn:list-sessions";
const NATIVE_PATH: &str = "/udb.core.authn.services.v1.AuthnService/ListSessions";
const MESSAGE: &str = "udb.core.authn.entity.v1.User";

/// Stands for the served handler: reached only when the gate lets the call in.
#[derive(Clone)]
struct Reached;

impl Service<http::Request<BoxBody>> for Reached {
    type Response = http::Response<BoxBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: http::Request<BoxBody>) -> Self::Future {
        Box::pin(async {
            Ok(http::Response::builder()
                .header("grpc-status", "0")
                .body(tonic::codegen::empty_body())
                .expect("response"))
        })
    }
}

fn resolved(principal: &VerifiedPrincipal) -> PreresolvedCredentials {
    PreresolvedCredentials {
        bearer: Some(Ok(principal.clone())),
        ..Default::default()
    }
}

async fn native_status(principal: &VerifiedPrincipal) -> String {
    let mut request = http::Request::builder()
        .uri(NATIVE_PATH)
        .header("authorization", "Bearer live")
        .header("x-correlation-id", "present-grants")
        .body(tonic::codegen::empty_body())
        .expect("request");
    request.extensions_mut().insert(resolved(principal));
    let response = MethodSecurityLayer::new()
        .wrap(Reached)
        .call(request)
        .await
        .expect("gate answers");
    response
        .headers()
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("0")
        .to_string()
}

async fn data_call_allowed(broker: &DataBrokerService, principal: &VerifiedPrincipal) -> bool {
    let mut request = Request::new(());
    let metadata = request.metadata_mut();
    metadata.insert("authorization", "Bearer live".parse().expect("header"));
    metadata.insert("x-purpose", "admin".parse().expect("header"));
    request.extensions_mut().insert(resolved(principal));
    let security = security_from_request(&request).expect("security context");
    broker.authorize(&security, MESSAGE, "Select").await.is_ok()
}

/// The role may read the message on the data plane.
fn allow_by_role(broker: &DataBrokerService, role: &str) {
    let cell = broker.authz_snapshot();
    let mut snapshot = (**cell.load()).clone();
    snapshot.policies.push(AuthzPolicy {
        id: "present-grants-read".to_string(),
        enabled: true,
        tenant: "acme".to_string(),
        role: role.to_string(),
        action: "Select".to_string(),
        resource: "*".to_string(),
        ..AuthzPolicy::default()
    });
    cell.store(Arc::new(snapshot));
}

#[tokio::test]
#[ignore = "requires live Postgres; native CI runs every ignored auth test"]
async fn live_postgres_a_removed_role_is_refused_before_the_token_ends() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let runtime =
        crate::runtime::DataBrokerRuntime::from_config(crate::runtime::config::UdbConfig {
            primary: crate::runtime::config::DbConfig {
                direct_dsn: live_pg_dsn(),
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    runtime
        .establish_identity_pools()
        .await
        .expect("identity pools of the fixture broker");
    let broker = DataBrokerService::with_runtime_and_state(
        crate::runtime::native_catalog::native_manifest().clone(),
        runtime,
        Arc::new(RwLock::new(crate::FsmState::Completed)),
        Arc::new(crate::metrics::NoopMetrics),
        None,
        false,
    );
    let (_, authz, _) = broker.build_auth_services();
    let authn =
        authn_service_with_jwt(pool.clone()).with_authz_snapshot(Some(broker.authz_snapshot()));
    let security = SecurityConfig {
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..SecurityConfig::default()
    };
    let project = crate::runtime::catalog::DEFAULT_PROJECT_ID;

    let person = create_verified_user_in(&authn, "present", PASSWORD, "acme", project).await;
    let code = format!("reader_{}", uuid::Uuid::new_v4().simple());
    let role = authz
        .create_role(Request::new(authz_pb::CreateRoleRequest {
            name: code.clone(),
            description: "present grants".to_string(),
            created_by: person.user_id.clone(),
            role_code: code.clone(),
            domain: "acme".to_string(),
            tenant_id: "acme".to_string(),
            project_id: project.to_string(),
            token_scopes: vec![ROLE_SCOPE.to_string()],
            ..Default::default()
        }))
        .await
        .expect("create role")
        .into_inner()
        .role
        .expect("role");
    let binding = authz
        .assign_role(Request::new(authz_pb::AssignRoleRequest {
            user_id: person.user_id.clone(),
            role_id: role.role_id.clone(),
            domain: "acme".to_string(),
            assigned_by: person.user_id.clone(),
            tenant_id: "acme".to_string(),
            project_id: project.to_string(),
            ..Default::default()
        }))
        .await
        .expect("assign role")
        .into_inner()
        .user_role
        .expect("binding");
    authz.warm_shared_snapshot().await;

    let token = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: person.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "present-grants".to_string(),
            ..Default::default()
        }))
        .await
        .expect("login")
        .into_inner()
        .access_token;
    let claims = validate_bearer_token(&security, &token).expect("token verifies");
    let at_call = async || {
        let mut principal = VerifiedPrincipal::from_verified_bearer_claims(&claims);
        authn.narrow_to_present_grants(&mut principal).await;
        principal
    };

    allow_by_role(&broker, &code);
    let held = at_call().await;
    assert!(held.roles.contains(&code), "{held:?}");
    assert!(held.scopes.iter().any(|scope| scope == ROLE_SCOPE));
    assert_eq!(native_status(&held).await, "0");
    assert!(data_call_allowed(&broker, &held).await);

    let mut revoke = Request::new(authz_pb::RevokeRoleRequest {
        user_role_id: binding.user_role_id.clone(),
        user_id: person.user_id.clone(),
        reason: "present grants".to_string(),
        revoked_by: person.user_id.clone(),
    });
    revoke
        .metadata_mut()
        .insert("x-tenant-id", "acme".parse().expect("header"));
    authz.revoke_role(revoke).await.expect("revoke role");
    authz.warm_shared_snapshot().await;
    allow_by_role(&broker, &code);

    // The same token, still unexpired.
    let now = at_call().await;
    assert!(!now.roles.contains(&code), "{now:?}");
    assert!(!now.scopes.iter().any(|scope| scope == ROLE_SCOPE));
    assert_eq!(native_status(&now).await, "7", "PERMISSION_DENIED");
    assert!(!data_call_allowed(&broker, &now).await);

    // A service account is not narrowed: its scopes come from its grant.
    let (account, _grant) =
        create_service_account_with_grant(&authn, "present-svc", PASSWORD, &["udb:read"]).await;
    let token = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: account.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "present-grants".to_string(),
            ..Default::default()
        }))
        .await
        .expect("service login")
        .into_inner()
        .access_token;
    let claims = validate_bearer_token(&security, &token).expect("token verifies");
    let before = VerifiedPrincipal::from_verified_bearer_claims(&claims);
    let mut after = before.clone();
    authn.narrow_to_present_grants(&mut after).await;
    assert_eq!(before, after);
    assert!(!after.scopes.is_empty());
}
