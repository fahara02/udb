//! Live Postgres acceptance for typed service-account grants and certificate
//! bindings. These tests intentionally exercise the RPC/store boundaries used
//! by password login, API keys, refresh/JWT validation, and mTLS resolution.

use super::support::*;
use crate::generation::{CatalogManifest, ManifestColumn, ManifestTable};
use crate::proto::data_broker_client::DataBrokerClient;
use crate::proto::data_broker_server::DataBrokerServer;
use crate::proto::udb::core::apikey::services::v1 as apikey_pb;
use crate::proto::udb::core::apikey::services::v1::api_key_service_server::ApiKeyService;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnServiceServer;
use crate::proto::udb::core::common::v1 as common_pb;
use crate::runtime::service::method_security::{
    MethodSecurityLayer, scope_claim_context_for_test, test_claim_context,
};
use std::sync::{Arc, RwLock};
use tonic::Request;

fn login_request(username: &str, password: &str) -> authn_pb::LoginRequest {
    authn_pb::LoginRequest {
        username: username.to_string(),
        password: password.to_string(),
        device_name: "typed-grant-live-test".to_string(),
        tenant_hint: "acme".to_string(),
        project_hint: "billing".to_string(),
        ..Default::default()
    }
}

async fn validate_access_token(
    svc: &super::super::AuthnServiceImpl,
    token: String,
) -> authn_pb::ValidateTokenResponse {
    svc.validate_token(Request::new(authn_pb::ValidateTokenRequest {
        token,
        token_type: authn_entity_pb::TokenType::JwtAccess as i32,
    }))
    .await
    .expect("validate service access token")
    .into_inner()
}

pub(super) fn certificate_der(spiffe_uri: &str, dns_name: &str) -> Vec<u8> {
    let mut params =
        rcgen::CertificateParams::new(vec![dns_name.to_string()]).expect("valid test DNS SAN");
    params.subject_alt_names.insert(
        0,
        rcgen::SanType::URI(spiffe_uri.try_into().expect("valid test SPIFFE URI")),
    );
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, dns_name);
    let key_pair = rcgen::KeyPair::generate().expect("generate test certificate key");
    params
        .self_signed(&key_pair)
        .expect("self-sign test certificate")
        .der()
        .to_vec()
}

struct MtlsTestMaterial {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    client_der: Vec<u8>,
    unknown_cert_pem: String,
    unknown_key_pem: String,
}

fn mtls_test_material(registered_spiffe: &str) -> MtlsTestMaterial {
    let ca_key = rcgen::KeyPair::generate().expect("generate test CA key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new())
        .expect("test CA certificate parameters");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "UDB fix-plan test CA");
    let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign test CA");

    let server_key = rcgen::KeyPair::generate().expect("generate test server key");
    let mut server_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("server parameters");
    server_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "localhost");
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .expect("sign test server certificate");

    let client_key = rcgen::KeyPair::generate().expect("generate registered client key");
    let mut client_params = rcgen::CertificateParams::new(vec!["registered.test.udb".to_string()])
        .expect("registered client parameters");
    client_params.subject_alt_names.insert(
        0,
        rcgen::SanType::URI(registered_spiffe.try_into().expect("registered SPIFFE URI")),
    );
    client_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "registered.test.udb");
    let client_cert = client_params
        .signed_by(&client_key, &ca_cert, &ca_key)
        .expect("sign registered client certificate");

    let unknown_key = rcgen::KeyPair::generate().expect("generate unknown client key");
    let mut unknown_params = rcgen::CertificateParams::new(vec!["unknown.test.udb".to_string()])
        .expect("unknown client parameters");
    unknown_params.subject_alt_names.insert(
        0,
        rcgen::SanType::URI(
            "spiffe://test.udb/unknown"
                .try_into()
                .expect("unknown SPIFFE URI"),
        ),
    );
    let unknown_cert = unknown_params
        .signed_by(&unknown_key, &ca_cert, &ca_key)
        .expect("sign unknown client certificate");

    MtlsTestMaterial {
        ca_pem: ca_cert.pem(),
        server_cert_pem: server_cert.pem(),
        server_key_pem: server_key.serialize_pem(),
        client_cert_pem: client_cert.pem(),
        client_key_pem: client_key.serialize_pem(),
        client_der: client_cert.der().to_vec(),
        unknown_cert_pem: unknown_cert.pem(),
        unknown_key_pem: unknown_key.serialize_pem(),
    }
}

fn validate_token_request(token: &str) -> Request<authn_pb::ValidateTokenRequest> {
    let mut request = Request::new(authn_pb::ValidateTokenRequest {
        token: token.to_string(),
        token_type: authn_entity_pb::TokenType::JwtAccess as i32,
    });
    request.metadata_mut().insert(
        "x-correlation-id",
        "mtls-served-acceptance".parse().unwrap(),
    );
    request
}

async fn connect_mtls_authn(
    address: std::net::SocketAddr,
    ca_pem: &str,
    client_cert_pem: &str,
    client_key_pem: &str,
) -> AuthnServiceClient<tonic::transport::Channel> {
    let tls = tonic::transport::ClientTlsConfig::new()
        .ca_certificate(tonic::transport::Certificate::from_pem(ca_pem))
        .identity(tonic::transport::Identity::from_pem(
            client_cert_pem,
            client_key_pem,
        ))
        .domain_name("localhost");
    let channel = tonic::transport::Endpoint::from_shared(format!("https://{address}"))
        .expect("mTLS test endpoint")
        .tls_config(tls)
        .expect("mTLS client config")
        .connect()
        .await
        .expect("connect mTLS Authn client");
    AuthnServiceClient::new(channel)
}

fn api_key_data_request<T>(message: T, plain_key: &str) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("x-api-key", plain_key.parse().expect("API key metadata"));
    metadata.insert("x-tenant-id", "acme".parse().unwrap());
    metadata.insert("x-udb-project-id", "billing".parse().unwrap());
    metadata.insert("x-purpose", "typed-grant-acceptance".parse().unwrap());
    metadata.insert(
        "x-correlation-id",
        "api-key-data-only-listener".parse().unwrap(),
    );
    request
}

fn bearer_data_request<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .expect("bearer authorization metadata"),
    );
    metadata.insert("x-tenant-id", "acme".parse().unwrap());
    metadata.insert("x-udb-project-id", "billing".parse().unwrap());
    metadata.insert("x-purpose", "typed-grant-acceptance".parse().unwrap());
    metadata.insert(
        "x-correlation-id",
        "bearer-data-only-listener".parse().unwrap(),
    );
    request
}

fn bearer_native_request<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .expect("bearer authorization metadata"),
    );
    request.metadata_mut().insert(
        "x-correlation-id",
        "grant-management-served-acceptance".parse().unwrap(),
    );
    request
}

fn api_key_crud_manifest() -> CatalogManifest {
    let mut tables = Vec::new();
    for (package, schema) in [
        ("acme.authn.entity.v1", "fix_acme_authn"),
        ("udb.core.authn.entity.v1", "fix_udb_authn"),
    ] {
        for (message, physical) in [("OTP", "otps"), ("User", "users"), ("Session", "sessions")] {
            tables.push(ManifestTable {
                message_name: message.to_string(),
                proto_package: package.to_string(),
                schema: schema.to_string(),
                table: physical.to_string(),
                primary_key: vec!["id".to_string()],
                columns: vec![
                    ManifestColumn {
                        field_name: "id".to_string(),
                        column_name: "id".to_string(),
                        proto_type: "string".to_string(),
                        sql_type: "TEXT".to_string(),
                        is_primary: true,
                        not_null: true,
                        ..ManifestColumn::default()
                    },
                    ManifestColumn {
                        field_name: "status".to_string(),
                        column_name: "status".to_string(),
                        proto_type: "string".to_string(),
                        sql_type: "TEXT".to_string(),
                        not_null: true,
                        ..ManifestColumn::default()
                    },
                ],
                ..ManifestTable::default()
            });
        }
    }
    CatalogManifest {
        checksum_sha256: "api-key-data-only-listener".to_string(),
        tables,
        ..CatalogManifest::default()
    }
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_typed_grant_login_and_boundaries -- --ignored --nocapture"]
async fn live_postgres_typed_grant_login_and_boundaries() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = authn_service_with_jwt(pool.clone());
    let password = "CorrectHorse1!";
    let (user, grant) = create_service_account_with_grant(
        &svc,
        "typed_grant",
        password,
        &["udb:read", "udb:write"],
    )
    .await;

    let login = svc
        .login(Request::new(login_request(&user.email, password)))
        .await
        .expect("typed-grant service login")
        .into_inner();
    let validated = validate_access_token(&svc, login.access_token).await;
    assert!(validated.valid);
    assert_eq!(validated.user_id, user.user_id);
    assert_eq!(validated.tenant_id, "acme");
    assert_eq!(validated.project_id, "billing");
    assert_eq!(validated.scopes, vec!["udb:read", "udb:write"]);
    assert_eq!(
        validated
            .principal
            .as_ref()
            .expect("service principal")
            .service_identity,
        grant.service_identity
    );

    let mut attenuated_request = Request::new(login_request(&user.email, password));
    attenuated_request
        .metadata_mut()
        .insert("x-scopes", "udb:read".parse().unwrap());
    let attenuated_login = svc
        .login(attenuated_request)
        .await
        .expect("grant subset login")
        .into_inner();
    let attenuated = validate_access_token(&svc, attenuated_login.access_token.clone()).await;
    assert!(attenuated.valid);
    assert_eq!(attenuated.scopes, vec!["udb:read"]);
    let refreshed = svc
        .refresh_token(Request::new(authn_pb::RefreshTokenRequest {
            session_id: attenuated_login.session_id,
            ..Default::default()
        }))
        .await
        .expect("refresh attenuated service session")
        .into_inner();
    let refreshed = validate_access_token(&svc, refreshed.access_token).await;
    assert!(refreshed.valid);
    assert_eq!(
        refreshed.scopes,
        vec!["udb:read"],
        "refresh must preserve the service session's attenuation"
    );

    let mut widened_request = Request::new(login_request(&user.email, password));
    widened_request
        .metadata_mut()
        .insert("x-scopes", "udb:delete".parse().unwrap());
    let widened = svc
        .login(widened_request)
        .await
        .expect_err("service login must not widen beyond the typed grant");
    assert_eq!(widened.code(), tonic::Code::PermissionDenied);

    let wildcard = svc
        .create_service_account_grant(Request::new(authn_pb::CreateServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            service_identity: "spiffe://test.udb/forbidden".to_string(),
            project_id: "billing".to_string(),
            approved_scopes: vec!["udb:*".to_string()],
            reason: "must fail".to_string(),
        }))
        .await
        .expect_err("wildcard service grants must be rejected before persistence");
    assert_eq!(wildcard.code(), tonic::Code::PermissionDenied);

    macro_rules! assert_cross_tenant_denied {
        ($message:literal, $future:expr) => {{
            let error = scope_claim_context_for_test(
                test_claim_context(
                    "tenant-b-admin",
                    "tenant-b",
                    "billing",
                    &["udb:authn:read-grants", "udb:authn:manage-grants"],
                    &[],
                ),
                $future,
            )
            .await
            .expect_err($message);
            assert_eq!(error.code(), tonic::Code::PermissionDenied, $message);
        }};
    }

    assert_cross_tenant_denied!(
        "tenant-B claim must not create a tenant-A grant",
        svc.create_service_account_grant(Request::new(
            authn_pb::CreateServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                service_identity: "spiffe://test.udb/cross-tenant".to_string(),
                project_id: "billing".to_string(),
                approved_scopes: vec!["udb:read".to_string()],
                reason: "must fail".to_string(),
            },
        ))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not read a tenant-A grant",
        svc.get_service_account_grant(Request::new(authn_pb::GetServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
        }))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not list tenant-A grants",
        svc.list_service_account_grants(Request::new(authn_pb::ListServiceAccountGrantsRequest {
            tenant_id: "acme".to_string(),
            page_size: 50,
            page_token: String::new(),
        },))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not replace a tenant-A grant",
        svc.replace_service_account_grant(Request::new(
            authn_pb::ReplaceServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                approved_scopes: vec!["udb:read".to_string()],
                project_id: "billing".to_string(),
                reason: "must fail".to_string(),
                expected_revision: grant.revision,
            },
        ))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not rotate a tenant-A service identity",
        svc.rotate_service_account_identity(Request::new(
            authn_pb::RotateServiceAccountIdentityRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                new_service_identity: "spiffe://test.udb/cross-tenant".to_string(),
                expected_revision: grant.revision,
                reason: "must fail".to_string(),
            },
        ))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not revoke a tenant-A grant",
        svc.revoke_service_account_grant(Request::new(
            authn_pb::RevokeServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                reason: "must fail".to_string(),
            },
        ))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not create a tenant-A certificate binding",
        svc.create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "DNS_SAN".to_string(),
            selector_value: "cross-tenant.test.udb".to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "must fail".to_string(),
            not_before: None,
            not_after: None,
        },))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not list tenant-A certificate bindings",
        svc.list_certificate_bindings(Request::new(authn_pb::ListCertificateBindingsRequest {
            tenant_id: "acme".to_string(),
            page_size: 50,
            page_token: String::new(),
        },))
    );
    assert_cross_tenant_denied!(
        "tenant-B claim must not revoke a tenant-A certificate binding",
        svc.revoke_certificate_binding(Request::new(authn_pb::RevokeCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            binding_id: "00000000-0000-0000-0000-000000000000".to_string(),
            reason: "must fail".to_string(),
        },))
    );

    // Managing grants is not a way to gain a scope: a manager cannot approve one
    // they do not hold, and the refused change leaves the grant as it was.
    let manager = || {
        test_claim_context(
            "grant-manager",
            "acme",
            "billing",
            &["udb:authn:manage-grants"],
            &[],
        )
    };
    let widen = |scope: &str| {
        let mut approved_scopes: Vec<String> =
            serde_json::from_str(&grant.approved_scopes_json).expect("stored scopes");
        approved_scopes.push(scope.to_string());
        Request::new(authn_pb::ReplaceServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            approved_scopes,
            project_id: "billing".to_string(),
            reason: "must not outgrow the manager".to_string(),
            expected_revision: grant.revision,
        })
    };
    let escalated = scope_claim_context_for_test(
        manager(),
        svc.replace_service_account_grant(widen("app:payroll.export")),
    )
    .await
    .expect_err("a manager cannot approve a scope they do not hold");
    assert_eq!(escalated.code(), tonic::Code::PermissionDenied);
    assert!(escalated.message().contains("app:payroll.export"));

    let cross_project = scope_claim_context_for_test(
        test_claim_context(
            "project-b-admin",
            "acme",
            "project-b",
            &["udb:authn:manage-grants"],
            &[],
        ),
        svc.replace_service_account_grant(Request::new(
            authn_pb::ReplaceServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                approved_scopes: vec!["udb:read".to_string()],
                project_id: "billing".to_string(),
                reason: "must not cross projects".to_string(),
                expected_revision: grant.revision,
            },
        )),
    )
    .await
    .expect_err("project-B claim must not mutate a project-billing grant");
    assert_eq!(cross_project.code(), tonic::Code::PermissionDenied);

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_served_grant_management_binds_every_rpc_to_claim_tenant -- --ignored --nocapture"]
async fn live_postgres_served_grant_management_binds_every_rpc_to_claim_tenant() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    // Reproduce a tenant store left behind by a previous test's runtime. The
    // fixture must bind the durable request gate to this test's live pool.
    let previous_pool = live_pg_pool().await;
    crate::runtime::service::tenant_service::register_tenant_status_store(Some(
        previous_pool.clone(),
    ));
    previous_pool.close().await;
    migrate_native_auth_db(&pool).await;
    // Clearing the old pool alone would bypass durable tenant status checks.
    // Prove the fixture reads a suspension from this test's real database.
    let suspended_tenant = uuid::Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO udb_tenant.tenants (tenant_id, code, name, type, status) \
         VALUES ($1::UUID, $2, 'grant gate regression', 'ORGANIZATION', 'SUSPENDED')",
    )
    .bind(&suspended_tenant)
    .bind(&suspended_tenant)
    .execute(&pool)
    .await
    .expect("insert durable suspended tenant");
    let suspended =
        crate::runtime::service::tenant_service::tenant_status_gate_durable(&suspended_tenant)
            .await
            .expect_err("fixture must enforce durable tenant suspension");
    assert_eq!(suspended.code(), tonic::Code::FailedPrecondition);
    let authn = authn_service(pool.clone());
    let (owner, grant) = create_service_account_with_grant(
        &authn,
        "served_grant_admin",
        "CorrectHorse1!",
        &["udb:read"],
    )
    .await;

    let security = crate::runtime::security::SecurityConfig {
        jwt_private_key: Some(include_str!("../../../testdata/jwt_rs256_private.pem").to_string()),
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..crate::runtime::security::SecurityConfig::default()
    };
    let scopes = vec![
        "udb:authn:read-grants".to_string(),
        "udb:authn:manage-grants".to_string(),
    ];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after unix epoch")
        .as_secs();
    let tenant_a_token = crate::runtime::security::sign_access_token(
        &security,
        "tenant-a-grant-admin",
        "acme",
        "billing",
        &scopes,
        &[],
        "",
        "served-grant-admin-a",
        "password",
        0,
        now,
    )
    .expect("sign tenant-A grant admin token")
    .expect("tenant-A signing key configured")
    .0;
    let tenant_b_token = crate::runtime::security::sign_access_token(
        &security,
        "tenant-b-grant-admin",
        "tenant-b",
        "billing",
        &scopes,
        &[],
        "",
        "served-grant-admin-b",
        "password",
        0,
        now,
    )
    .expect("sign tenant-B grant admin token")
    .expect("tenant-B signing key configured")
    .0;
    crate::runtime::security::SecurityConfig::install_global(security);
    super::super::install_data_plane_credential_resolvers(
        pool.clone(),
        &crate::runtime::authn::AuthnConfig {
            session_enabled: true,
            session_hash_secret: "live-auth-test-secret".to_string(),
            ..crate::runtime::authn::AuthnConfig::default()
        },
        Arc::new(authn.clone()),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind served grant-management listener");
    let address = listener
        .local_addr()
        .expect("served grant-management listener address");
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let connection = listener.accept().await.map(|(stream, _)| stream);
        Some((connection, listener))
    });
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(crate::runtime::credential_layer::CredentialResolveLayer::new())
            .add_service(MethodSecurityLayer::new().wrap(AuthnServiceServer::new(authn)))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve grant-management Authn listener");
    });
    let mut client = AuthnServiceClient::connect(format!("http://{address}"))
        .await
        .expect("connect grant-management client");

    let positive = client
        .get_service_account_grant(bearer_native_request(
            authn_pb::GetServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
            },
            &tenant_a_token,
        ))
        .await
        .expect("tenant-A bearer reads tenant-A grant")
        .into_inner()
        .grant
        .expect("served grant response");
    assert_eq!(positive.grant_id, grant.grant_id);

    macro_rules! assert_served_cross_tenant_denied {
        ($message:literal, $call:expr) => {{
            let error = $call.await.expect_err($message);
            assert_eq!(error.code(), tonic::Code::PermissionDenied, $message);
        }};
    }
    assert_served_cross_tenant_denied!(
        "served create grant must reject a foreign body tenant",
        client.create_service_account_grant(bearer_native_request(
            authn_pb::CreateServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
                service_identity: "spiffe://test.udb/served-cross-tenant".to_string(),
                project_id: "billing".to_string(),
                approved_scopes: vec!["udb:read".to_string()],
                reason: "must fail".to_string(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served get grant must reject a foreign body tenant",
        client.get_service_account_grant(bearer_native_request(
            authn_pb::GetServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served list grants must reject a foreign body tenant",
        client.list_service_account_grants(bearer_native_request(
            authn_pb::ListServiceAccountGrantsRequest {
                tenant_id: "acme".to_string(),
                page_size: 50,
                page_token: String::new(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served replace grant must reject a foreign body tenant",
        client.replace_service_account_grant(bearer_native_request(
            authn_pb::ReplaceServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
                approved_scopes: vec!["udb:read".to_string()],
                project_id: "billing".to_string(),
                reason: "must fail".to_string(),
                expected_revision: grant.revision,
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served identity rotation must reject a foreign body tenant",
        client.rotate_service_account_identity(bearer_native_request(
            authn_pb::RotateServiceAccountIdentityRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
                new_service_identity: "spiffe://test.udb/served-cross-tenant".to_string(),
                expected_revision: grant.revision,
                reason: "must fail".to_string(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served revoke grant must reject a foreign body tenant",
        client.revoke_service_account_grant(bearer_native_request(
            authn_pb::RevokeServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
                reason: "must fail".to_string(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served create binding must reject a foreign body tenant",
        client.create_certificate_binding(bearer_native_request(
            authn_pb::CreateCertificateBindingRequest {
                tenant_id: "acme".to_string(),
                user_id: owner.user_id.clone(),
                selector_kind: "DNS_SAN".to_string(),
                selector_value: "served-cross-tenant.test.udb".to_string(),
                scope_subset: vec!["udb:read".to_string()],
                reason: "must fail".to_string(),
                not_before: None,
                not_after: None,
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served list bindings must reject a foreign body tenant",
        client.list_certificate_bindings(bearer_native_request(
            authn_pb::ListCertificateBindingsRequest {
                tenant_id: "acme".to_string(),
                page_size: 50,
                page_token: String::new(),
            },
            &tenant_b_token,
        ))
    );
    assert_served_cross_tenant_denied!(
        "served revoke binding must reject a foreign body tenant",
        client.revoke_certificate_binding(bearer_native_request(
            authn_pb::RevokeCertificateBindingRequest {
                tenant_id: "acme".to_string(),
                binding_id: "00000000-0000-0000-0000-000000000000".to_string(),
                reason: "must fail".to_string(),
            },
            &tenant_b_token,
        ))
    );

    let _ = shutdown_tx.send(());
    server.await.expect("join grant-management listener");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_api_key_crud_on_data_only_listener -- --ignored --nocapture"]
async fn live_postgres_api_key_crud_on_data_only_listener() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    sqlx::query("DROP SCHEMA IF EXISTS fix_acme_authn CASCADE")
        .execute(&pool)
        .await
        .expect("drop prior a downstream acceptance schema");
    sqlx::query("DROP SCHEMA IF EXISTS fix_udb_authn CASCADE")
        .execute(&pool)
        .await
        .expect("drop prior UDB acceptance schema");
    sqlx::raw_sql(
        "CREATE SCHEMA fix_acme_authn; CREATE SCHEMA fix_udb_authn; \
         CREATE TABLE fix_acme_authn.otps (id TEXT PRIMARY KEY, status TEXT NOT NULL); \
         CREATE TABLE fix_udb_authn.otps (id TEXT PRIMARY KEY, status TEXT NOT NULL)",
    )
    .execute(&pool)
    .await
    .expect("create API-key CRUD table");

    let authn = authn_service(pool.clone());
    let apikey = api_key_service(pool.clone());
    let (owner, grant) = create_service_account_with_grant(
        &authn,
        "data_only_key",
        "CorrectHorse1!",
        &["udb:read", "udb:write"],
    )
    .await;
    let created = scope_claim_context_for_test(
        test_claim_context(&owner.user_id, "acme", "billing", &[], &[]),
        apikey.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "data-only-listener".to_string(),
            owner_id: owner.user_id.clone(),
            scopes: vec!["udb:read".to_string(), "udb:write".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: owner.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create grant-backed data-plane API key")
    .into_inner();

    let authn_config = crate::runtime::authn::AuthnConfig {
        session_enabled: true,
        session_hash_secret: "live-auth-test-secret".to_string(),
        ..crate::runtime::authn::AuthnConfig::default()
    };
    super::super::install_data_plane_credential_resolvers(
        pool.clone(),
        &authn_config,
        Arc::new(authn.clone()),
    );
    let security = crate::runtime::security::SecurityConfig {
        allow_header_scopes: false,
        service_identity_required: true,
        jwt_private_key: Some(include_str!("../../../testdata/jwt_rs256_private.pem").to_string()),
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..crate::runtime::security::SecurityConfig::default()
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after unix epoch")
        .as_secs();
    let sign_bearer = |tenant: &str, project: &str, scopes: &[String], jti: &str| {
        crate::runtime::security::sign_access_token(
            &security,
            &owner.user_id,
            tenant,
            project,
            scopes,
            &[],
            &grant.service_identity,
            jti,
            "service_account",
            authn_entity_pb::AccountKind::ServiceAccount as i32,
            now,
        )
        .expect("sign data-only listener bearer")
        .expect("data-only listener signing key configured")
        .0
    };
    let full_bearer = sign_bearer(
        "acme",
        "billing",
        &["udb:read".to_string(), "udb:write".to_string()],
        "data-only-full",
    );
    let read_bearer = sign_bearer(
        "acme",
        "billing",
        &["udb:read".to_string()],
        "data-only-read",
    );
    let missing_tenant_bearer = sign_bearer(
        "",
        "billing",
        &["udb:read".to_string()],
        "data-only-no-tenant",
    );
    let missing_project_bearer = sign_bearer(
        "acme",
        "",
        &["udb:read".to_string()],
        "data-only-no-project",
    );
    crate::runtime::security::SecurityConfig::install_global(security);

    let runtime =
        crate::runtime::DataBrokerRuntime::from_config(crate::runtime::config::UdbConfig {
            primary: crate::runtime::config::DbConfig {
                direct_dsn: live_pg_dsn(),
                ..crate::runtime::config::DbConfig::default()
            },
            ..crate::runtime::config::UdbConfig::default()
        })
        .await;
    let broker = crate::runtime::service::DataBrokerService::with_runtime_and_state(
        api_key_crud_manifest(),
        runtime,
        Arc::new(RwLock::new(crate::FsmState::Completed)),
        Arc::new(crate::runtime::metrics::PrometheusMetrics::new().expect("metrics")),
        None,
        true,
    );
    activate_live_project_catalog(&broker, "billing", "data-only-api-key-crud").await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind data-only listener");
    let address = listener.local_addr().expect("data-only listener address");
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let connection = listener.accept().await.map(|(stream, _)| stream);
        Some((connection, listener))
    });
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(crate::runtime::credential_layer::CredentialResolveLayer::new())
            // Intentionally mount DataBroker only: native Authn/ApiKey services
            // are disabled on this listener and cannot provide resolver wiring.
            .add_service(DataBrokerServer::new(broker))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve data-only DataBroker");
    });
    let mut client = DataBrokerClient::connect(format!("http://{address}"))
        .await
        .expect("connect DataBroker client");
    let context = crate::proto::RequestContext {
        tenant_id: "acme".to_string(),
        project_id: "billing".to_string(),
        purpose: "typed-grant-acceptance".to_string(),
        correlation_id: "api-key-data-only-listener".to_string(),
        service_identity: grant.service_identity.clone(),
        scopes: vec!["udb:read".to_string(), "udb:write".to_string()],
        ..crate::proto::RequestContext::default()
    };

    let select_request = || crate::proto::SelectRequest {
        context: Some(context.clone()),
        message_type: "acme.authn.entity.v1.OTP".to_string(),
        limit: 10,
        ..crate::proto::SelectRequest::default()
    };

    let mut subject_mismatch = bearer_data_request(select_request(), &full_bearer);
    subject_mismatch
        .metadata_mut()
        .insert("x-user-id", "different-user".parse().unwrap());
    let denied = client
        .select(subject_mismatch)
        .await
        .expect_err("served JWT subject/header mismatch must fail closed");
    // The listener mounts no auth-plane RPCs, but its credential layer still
    // uses the fully wired durable Authn validator installed above. The caller's
    // conflicting subject is therefore rejected after real bearer/grant checks.
    assert_eq!(denied.code(), tonic::Code::Unauthenticated);

    let mut tenant_mismatch = bearer_data_request(select_request(), &full_bearer);
    tenant_mismatch
        .metadata_mut()
        .insert("x-tenant-id", "other-tenant".parse().unwrap());
    let denied = client
        .select(tenant_mismatch)
        .await
        .expect_err("served JWT tenant/header mismatch must fail closed");
    assert_eq!(denied.code(), tonic::Code::Unauthenticated);

    let mut project_mismatch = bearer_data_request(select_request(), &full_bearer);
    project_mismatch
        .metadata_mut()
        .insert("x-udb-project-id", "other-project".parse().unwrap());
    let denied = client
        .select(project_mismatch)
        .await
        .expect_err("served JWT project/header mismatch must fail closed");
    assert_eq!(denied.code(), tonic::Code::Unauthenticated);

    for (token, label) in [
        (&missing_tenant_bearer, "tenant"),
        (&missing_project_bearer, "project"),
    ] {
        let denied = match client
            .select(bearer_data_request(select_request(), token))
            .await
        {
            Ok(_) => panic!("served JWT missing authoritative {label} must fail"),
            Err(status) => status,
        };
        assert_eq!(denied.code(), tonic::Code::Unauthenticated);
    }

    let mut scope_injection = bearer_data_request(
        crate::proto::UpsertRequest {
            context: Some(context.clone()),
            message_type: "acme.authn.entity.v1.OTP".to_string(),
            record_json: br#"{"id":"scope-injection","status":"denied"}"#.to_vec(),
            ..crate::proto::UpsertRequest::default()
        },
        &read_bearer,
    );
    scope_injection
        .metadata_mut()
        .insert("x-scopes", "udb:write,udb:admin".parse().unwrap());
    let denied = client
        .upsert(scope_injection)
        .await
        .expect_err("caller scope headers must not widen a served bearer");
    // Same fail-closed path: the data-only listener cannot validate a service
    // bearer (no grant store), so the request is refused as Unauthenticated
    // before caller scope headers are ever considered. Header scope-widening is
    // rejected on the fully-wired path by the dedicated unit coverage.
    assert_eq!(denied.code(), tonic::Code::Unauthenticated);

    for (message_type, row_id, status) in [
        ("acme.authn.entity.v1.OTP", "acme-otp", "pending"),
        ("udb.core.authn.entity.v1.OTP", "udb-otp", "verified"),
    ] {
        let upsert = client
            .upsert(api_key_data_request(
                crate::proto::UpsertRequest {
                    context: Some(context.clone()),
                    message_type: message_type.to_string(),
                    record_json: serde_json::to_vec(&serde_json::json!({
                        "id": row_id,
                        "status": status,
                    }))
                    .expect("serialize acceptance row"),
                    return_record: true,
                    ..crate::proto::UpsertRequest::default()
                },
                &created.plain_key,
            ))
            .await
            .expect("exact-FQN API key Upsert over data-only listener")
            .into_inner();
        assert_eq!(upsert.affected_rows, 1);

        let selected = client
            .select(api_key_data_request(
                crate::proto::SelectRequest {
                    context: Some(context.clone()),
                    message_type: message_type.to_string(),
                    limit: 10,
                    ..crate::proto::SelectRequest::default()
                },
                &created.plain_key,
            ))
            .await
            .expect("exact-FQN API key Select over data-only listener")
            .into_inner();
        assert_eq!(selected.records_json.len(), 1);
        let row: serde_json::Value =
            serde_json::from_slice(&selected.records_json[0]).expect("selected row JSON");
        assert_eq!(row["id"], row_id);
        assert_eq!(row["status"], status);
    }

    let ambiguous = client
        .select(api_key_data_request(
            crate::proto::SelectRequest {
                context: Some(context),
                message_type: "OTP".to_string(),
                limit: 10,
                ..crate::proto::SelectRequest::default()
            },
            &created.plain_key,
        ))
        .await
        .expect_err("colliding short name must fail before backend dispatch");
    assert_eq!(ambiguous.code(), tonic::Code::InvalidArgument);
    assert!(ambiguous.message().contains("ambiguous message type 'OTP'"));
    assert!(ambiguous.message().contains("acme.authn.entity.v1.OTP"));
    assert!(ambiguous.message().contains("udb.core.authn.entity.v1.OTP"));

    let _ = shutdown_tx.send(());
    server.await.expect("join data-only listener");
    sqlx::query("DROP SCHEMA IF EXISTS fix_acme_authn CASCADE")
        .execute(&pool)
        .await
        .expect("drop a downstream acceptance schema");
    sqlx::query("DROP SCHEMA IF EXISTS fix_udb_authn CASCADE")
        .execute(&pool)
        .await
        .expect("drop UDB acceptance schema");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_mtls_native_listener_is_binding_backed_and_revocable -- --ignored --nocapture"]
async fn live_postgres_mtls_native_listener_is_binding_backed_and_revocable() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service_with_jwt(pool.clone());
    let password = "CorrectHorse1!";
    let registered_spiffe = "spiffe://test.udb/served-mtls";
    let (owner, _) = create_service_account_with_grant(
        &authn,
        "served_mtls",
        password,
        &[
            "udb:authn:validate-token",
            "udb:authn:forward-person-bearer",
        ],
    )
    .await;
    let (other_owner, _) = create_service_account_with_grant(
        &authn,
        "served_mtls_other",
        password,
        &["udb:authn:validate-token"],
    )
    .await;
    let material = mtls_test_material(registered_spiffe);
    let binding = authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: owner.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: registered_spiffe.to_string(),
            scope_subset: vec!["udb:authn:validate-token".to_string()],
            reason: "served mTLS acceptance".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("create registered mTLS binding")
        .into_inner()
        .binding
        .expect("registered mTLS binding");
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &material.client_der)
            .await
            .expect("resolve registered TLS certificate")
            .is_some()
    );
    let login = authn
        .login(Request::new(login_request(&owner.email, password)))
        .await
        .expect("mint token used as ValidateToken payload")
        .into_inner();
    let other_login = authn
        .login(Request::new(login_request(&other_owner.email, password)))
        .await
        .expect("mint independently valid mismatched service bearer")
        .into_inner();
    let person = create_verified_user(&authn, "served_mtls_person", password).await;
    let person_login = authn
        .login(Request::new(login_request(&person.email, password)))
        .await
        .expect("sign the person in")
        .into_inner();
    let revoker = authn_service(pool.clone());

    let security = crate::runtime::security::SecurityConfig {
        jwt_public_key: Some(include_str!("../../../testdata/jwt_rs256_public.pem").to_string()),
        ..crate::runtime::security::SecurityConfig::default()
    };
    crate::runtime::security::SecurityConfig::install_global(security);
    super::super::install_data_plane_credential_resolvers(
        pool.clone(),
        &crate::runtime::authn::AuthnConfig {
            session_enabled: true,
            session_hash_secret: "live-auth-test-secret".to_string(),
            ..crate::runtime::authn::AuthnConfig::default()
        },
        Arc::new(authn.clone()),
    );
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mTLS native listener");
    let address = listener.local_addr().expect("mTLS listener address");
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let connection = listener.accept().await.map(|(stream, _)| stream);
        Some((connection, listener))
    });
    let server_tls = tonic::transport::ServerTlsConfig::new()
        .identity(tonic::transport::Identity::from_pem(
            material.server_cert_pem.clone(),
            material.server_key_pem.clone(),
        ))
        .client_ca_root(tonic::transport::Certificate::from_pem(
            material.ca_pem.clone(),
        ));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let served_authn = authn;
    let server = tokio::spawn(async move {
        let mut builder = tonic::transport::Server::builder()
            .layer(crate::runtime::credential_layer::CredentialResolveLayer::new());
        builder = builder.tls_config(server_tls).expect("mTLS server config");
        builder
            .add_service(MethodSecurityLayer::new().wrap(AuthnServiceServer::new(served_authn)))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve mTLS Authn listener");
    });

    let mut registered_client = connect_mtls_authn(
        address,
        &material.ca_pem,
        &material.client_cert_pem,
        &material.client_key_pem,
    )
    .await;
    let validated = registered_client
        .validate_token(validate_token_request(&login.access_token))
        .await
        .expect("registered mTLS client reaches descriptor-approved RPC")
        .into_inner();
    assert!(validated.valid);
    assert_eq!(validated.user_id, owner.user_id);

    let mut mismatched = validate_token_request(&login.access_token);
    mismatched.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", other_login.access_token)
            .parse()
            .expect("mismatched bearer metadata"),
    );
    let mismatch = registered_client
        .validate_token(mismatched)
        .await
        .expect_err("a valid certificate and valid bearer for different services must not compose");
    assert_eq!(mismatch.code(), tonic::Code::PermissionDenied);

    // A person's bearer over this service's certificate: refused while the
    // binding does not carry the forwarding scope (the grant alone, which does,
    // is not enough).
    let person_logout = || {
        let mut request = Request::new(authn_pb::LogoutRequest {
            all_sessions: true,
            revoke_reason: "forwarded by the service".to_string(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-correlation-id", "mtls-forwarded".parse().unwrap());
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", person_login.access_token)
                .parse()
                .expect("person bearer metadata"),
        );
        request
    };
    let not_approved = registered_client
        .logout(person_logout())
        .await
        .expect_err("a binding without the scope must not forward people's bearers");
    assert_eq!(not_approved.code(), tonic::Code::PermissionDenied);
    assert!(
        not_approved
            .message()
            .contains("udb:authn:forward-person-bearer"),
        "{}",
        not_approved.message()
    );

    let mut unknown_client = connect_mtls_authn(
        address,
        &material.ca_pem,
        &material.unknown_cert_pem,
        &material.unknown_key_pem,
    )
    .await;
    let unknown = unknown_client
        .validate_token(validate_token_request(&login.access_token))
        .await
        .expect_err("unknown CA-trusted certificate must still lack a UDB binding");
    assert_eq!(unknown.code(), tonic::Code::Unauthenticated);

    revoker
        .revoke_certificate_binding(Request::new(authn_pb::RevokeCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            binding_id: binding.binding_id,
            reason: "served revocation acceptance".to_string(),
        }))
        .await
        .expect("revoke served certificate binding");
    let revoked = registered_client
        .validate_token(validate_token_request(&login.access_token))
        .await
        .expect_err("revoked certificate must stop authenticating immediately");
    assert_eq!(revoked.code(), tonic::Code::Unauthenticated);

    // Bound again, now with the forwarding scope: the person's call goes
    // through as the person, and another service's bearer is still refused.
    revoker
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: owner.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: registered_spiffe.to_string(),
            scope_subset: vec![
                "udb:authn:validate-token".to_string(),
                "udb:authn:forward-person-bearer".to_string(),
            ],
            reason: "forward people's bearers".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("bind the certificate with the forwarding scope");
    let mut spliced = validate_token_request(&login.access_token);
    spliced.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", other_login.access_token)
            .parse()
            .expect("mismatched bearer metadata"),
    );
    let spliced = registered_client
        .validate_token(spliced)
        .await
        .expect_err("forwarding people must not open another service's bearer");
    assert_eq!(spliced.code(), tonic::Code::PermissionDenied);
    // The person holds no validate-token scope; the service's own scope must
    // not leak into the forwarded call.
    let mut borrowed = validate_token_request(&login.access_token);
    borrowed.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", person_login.access_token)
            .parse()
            .expect("person bearer metadata"),
    );
    let borrowed = registered_client
        .validate_token(borrowed)
        .await
        .expect_err("a forwarded person must not gain the service's scopes");
    assert_eq!(borrowed.code(), tonic::Code::PermissionDenied);
    assert!(
        borrowed.message().contains("requires scope"),
        "{}",
        borrowed.message()
    );
    registered_client
        .logout(person_logout())
        .await
        .expect("an approved service forwards the person's own call");

    let _ = shutdown_tx.send(());
    server.await.expect("join mTLS native listener");
    cleanup_native_auth_db(&pool).await;
}

/// Adding a scope to a running service account: the grant gains the scope and
/// the key is reviewed to hold it. A grant replacement that only ADDS scopes
/// carries the account's keys to the new revision (no outage between the two
/// steps); one that removes a scope a key holds stops that key until it is
/// reviewed.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_grant_widening_keeps_keys_and_key_update_adds_the_scope -- --ignored --nocapture"]
async fn live_postgres_grant_widening_keeps_keys_and_key_update_adds_the_scope() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service_with_jwt(pool.clone());
    let apikey = api_key_service(pool.clone());
    let (user, grant) = create_service_account_with_grant(
        &authn,
        "grant_widening",
        "CorrectHorse1!",
        &["udb:read", "udb:write"],
    )
    .await;
    let claim = || test_claim_context(&user.user_id, "acme", "billing", &[], &[]);
    let created = scope_claim_context_for_test(
        claim(),
        apikey.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "widening-key".to_string(),
            owner_id: user.user_id.clone(),
            scopes: vec!["udb:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: user.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create grant-backed API key")
    .into_inner();
    let key_id = created.key.as_ref().expect("created key").key_id.clone();
    let validate = |scope: &'static str| {
        let plain_key = created.plain_key.clone();
        let apikey = &apikey;
        async move {
            apikey
                .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
                    plain_key,
                    required_scope: scope.to_string(),
                    ..Default::default()
                }))
                .await
                .expect("validate API key")
                .into_inner()
                .valid
        }
    };
    let replace = |scopes: &[&str], expected_revision: i64| {
        authn.replace_service_account_grant(Request::new(
            authn_pb::ReplaceServiceAccountGrantRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                approved_scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
                project_id: "billing".to_string(),
                reason: "live grant change".to_string(),
                expected_revision,
            },
        ))
    };
    assert!(validate("udb:read").await);
    assert!(!validate("udb:authn:get-user").await);

    // 1. Widen the grant: the key keeps working, still without the new scope.
    let widened = replace(
        &["udb:read", "udb:write", "udb:authn:get-user"],
        grant.revision,
    )
    .await
    .expect("widen the grant")
    .into_inner();
    assert!(
        widened.message.contains("carried to the new revision"),
        "{}",
        widened.message
    );
    let widened = widened.grant.expect("widened grant");
    assert_eq!(widened.revision, grant.revision + 1);
    assert!(
        validate("udb:read").await,
        "a key reviewed before a widening keeps working"
    );
    assert!(
        !validate("udb:authn:get-user").await,
        "a key never gains a scope it was not given"
    );

    // 2. Review the key to hold the new scope.
    let updated = scope_claim_context_for_test(
        claim(),
        apikey.update_api_key(Request::new(apikey_pb::UpdateApiKeyRequest {
            key_id: key_id.clone(),
            scopes: vec!["udb:read".to_string(), "udb:authn:get-user".to_string()],
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["scopes".to_string()],
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("add the scope to the key")
    .into_inner()
    .key
    .expect("updated key");
    assert!(updated.scopes_json.contains("udb:authn:get-user"));
    assert!(validate("udb:authn:get-user").await);
    assert!(validate("udb:read").await);

    // The row's UUID (the key_id column an operator reads from the table) names
    // the same key as the prefix the API returns: update resolves either.
    let api_keys = crate::runtime::native_catalog::native_model(
        "udb.core.apikey.entity.v1.ApiKey",
        &["key_id", "key_prefix"],
    );
    let row_uuid: String = sqlx::query_scalar(&format!(
        "SELECT {id}::text FROM {rel} WHERE {prefix} = $1",
        id = api_keys.q("key_id"),
        rel = api_keys.relation,
        prefix = api_keys.q("key_prefix"),
    ))
    .bind(&key_id)
    .fetch_one(&pool)
    .await
    .expect("read the key row's UUID");
    assert_ne!(row_uuid, key_id, "the row UUID is not the API key_id");
    let by_uuid = scope_claim_context_for_test(
        claim(),
        apikey.update_api_key(Request::new(apikey_pb::UpdateApiKeyRequest {
            key_id: row_uuid.clone(),
            scopes: vec![
                "udb:read".to_string(),
                "udb:write".to_string(),
                "udb:authn:get-user".to_string(),
            ],
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["scopes".to_string()],
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("update the key by its row UUID")
    .into_inner()
    .key
    .expect("updated key");
    assert_eq!(
        by_uuid.key_id, key_id,
        "the response names the key by its prefix"
    );
    assert!(by_uuid.scopes_json.contains("udb:write"));
    assert!(validate("udb:write").await);
    // A UUID that names no key stays NotFound.
    let missing = scope_claim_context_for_test(
        claim(),
        apikey.update_api_key(Request::new(apikey_pb::UpdateApiKeyRequest {
            key_id: uuid::Uuid::new_v4().to_string(),
            scopes: vec!["udb:read".to_string()],
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["scopes".to_string()],
            }),
            ..Default::default()
        })),
    )
    .await
    .expect_err("an unknown UUID is not found");
    assert_eq!(missing.code(), tonic::Code::NotFound);

    // A scope the grant does not hold is refused, not silently dropped.
    let refused = scope_claim_context_for_test(
        claim(),
        apikey.update_api_key(Request::new(apikey_pb::UpdateApiKeyRequest {
            key_id: key_id.clone(),
            scopes: vec!["udb:admin".to_string()],
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["scopes".to_string()],
            }),
            ..Default::default()
        })),
    )
    .await
    .expect_err("a scope outside the grant is refused");
    assert_ne!(refused.code(), tonic::Code::Ok);
    assert!(validate("udb:authn:get-user").await);

    // 3. Remove a scope the key holds: the key fails closed until it is
    // reviewed again, and the response names it.
    let narrowed = replace(&["udb:read"], widened.revision)
        .await
        .expect("narrow the grant")
        .into_inner();
    assert!(
        narrowed.message.contains("API key 'widening-key'")
            && narrowed.message.contains("udb:write")
            && narrowed.message.contains("udb:authn:get-user"),
        "{}",
        narrowed.message
    );
    assert!(
        !validate("udb:read").await,
        "a key that held a removed scope stops until it is reviewed"
    );

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_service_credentials_follow_grant_and_account_state -- --ignored --nocapture"]
async fn live_postgres_service_credentials_follow_grant_and_account_state() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service_with_jwt(pool.clone());
    let apikey = api_key_service(pool.clone());
    let password = "CorrectHorse1!";
    let (user, grant) = create_service_account_with_grant(
        &authn,
        "credential_state",
        password,
        &["udb:read", "udb:write"],
    )
    .await;

    let login = authn
        .login(Request::new(login_request(&user.email, password)))
        .await
        .expect("service login before grant replacement")
        .into_inner();
    let api_key = scope_claim_context_for_test(
        test_claim_context(&user.user_id, "acme", "billing", &[], &[]),
        apikey.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "grant-revision-key".to_string(),
            owner_id: user.user_id.clone(),
            scopes: vec!["udb:read".to_string(), "udb:write".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: user.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create grant-backed API key")
    .into_inner();
    assert!(
        apikey
            .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
                plain_key: api_key.plain_key.clone(),
                required_scope: "udb:read".to_string(),
                ..Default::default()
            }))
            .await
            .expect("validate grant-backed API key")
            .into_inner()
            .valid
    );

    let spiffe_uri = "spiffe://test.udb/credential-state";
    let cert_der = certificate_der(spiffe_uri, "credential-state.test.udb");
    let binding = authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: spiffe_uri.to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "live binding".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("create certificate binding")
        .into_inner()
        .binding
        .expect("created binding");
    let resolved = super::super::grants::resolve_certificate_grant(&pool, &cert_der)
        .await
        .expect("resolve certificate binding")
        .expect("active binding principal");
    assert_eq!(resolved.subject, user.user_id);
    assert_eq!(resolved.service_identity, grant.service_identity);
    assert_eq!(resolved.scopes, vec!["udb:read"]);
    // A second binding that uses a scope the next grant drops.
    let writer_spiffe = "spiffe://test.udb/credential-state-writer";
    let writer_der = certificate_der(writer_spiffe, "credential-state-writer.test.udb");
    authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: writer_spiffe.to_string(),
            scope_subset: vec!["udb:write".to_string()],
            reason: "live writer binding".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("create the writer binding");

    let replaced = authn
        .replace_service_account_grant(Request::new(authn_pb::ReplaceServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            approved_scopes: vec!["udb:read".to_string()],
            project_id: "billing".to_string(),
            reason: "narrow grant".to_string(),
            expected_revision: grant.revision,
        }))
        .await
        .expect("replace typed grant")
        .into_inner();
    for named in [
        "1 API key(s) and certificate binding(s) carried",
        "WARNING: 2 credential(s) stopped working",
        "API key 'grant-revision-key'",
        "certificate binding SPIFFE_URI 'spiffe://test.udb/credential-state-writer' \
         (lost udb:write)",
    ] {
        assert!(replaced.message.contains(named), "{}", replaced.message);
    }
    let replaced = replaced.grant.expect("replaced grant");
    assert_eq!(replaced.revision, grant.revision + 1);
    assert!(
        !validate_access_token(&authn, login.access_token)
            .await
            .valid,
        "an already-issued widened service JWT must die when the grant narrows"
    );
    assert!(
        !apikey
            .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
                plain_key: api_key.plain_key.clone(),
                required_scope: "udb:read".to_string(),
                ..Default::default()
            }))
            .await
            .expect("validate stale-revision API key")
            .into_inner()
            .valid,
        "an API key that held a removed scope must fail closed"
    );
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &writer_der)
            .await
            .expect("resolve stale certificate binding")
            .is_none(),
        "a certificate binding that held a removed scope must fail closed"
    );
    assert_eq!(
        super::super::grants::resolve_certificate_grant(&pool, &cert_der)
            .await
            .expect("resolve carried certificate binding")
            .expect("a binding within the narrowed grant keeps working")
            .scopes,
        vec!["udb:read"]
    );

    authn
        .revoke_certificate_binding(Request::new(authn_pb::RevokeCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            binding_id: binding.binding_id.clone(),
            reason: "re-review".to_string(),
        }))
        .await
        .expect("revoke stale binding");
    let reviewed = authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: spiffe_uri.to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "review against current grant".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("supersede revoked binding")
        .into_inner()
        .binding
        .expect("reviewed binding");
    assert_eq!(reviewed.binding_id, binding.binding_id);
    assert_eq!(reviewed.grant_revision, replaced.revision);
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &cert_der)
            .await
            .expect("resolve reviewed binding")
            .is_some()
    );

    let expired_spiffe = "spiffe://test.udb/expired";
    let expired_der = certificate_der(expired_spiffe, "expired.test.udb");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after unix epoch")
        .as_secs() as i64;
    authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: expired_spiffe.to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "expired validity-window acceptance".to_string(),
            not_before: Some(prost_types::Timestamp {
                seconds: now - 3_600,
                nanos: 0,
            }),
            not_after: Some(prost_types::Timestamp {
                seconds: now - 60,
                nanos: 0,
            }),
        }))
        .await
        .expect("persist an already-expired binding for resolution testing");
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &expired_der)
            .await
            .expect("resolve expired certificate binding")
            .is_none(),
        "an expired binding must never authenticate"
    );

    let dns_binding = authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "DNS_SAN".to_string(),
            selector_value: "credential-state.test.udb".to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "weaker fallback selector".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("create current DNS binding")
        .into_inner()
        .binding
        .expect("DNS binding");
    assert_eq!(dns_binding.grant_revision, replaced.revision);
    authn
        .revoke_certificate_binding(Request::new(authn_pb::RevokeCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            binding_id: reviewed.binding_id.clone(),
            reason: "prove strong-selector fail closed".to_string(),
        }))
        .await
        .expect("revoke stronger SPIFFE binding");
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &cert_der)
            .await
            .expect("resolve revoked strong selector")
            .is_none(),
        "a revoked SPIFFE binding must not fall through to an active DNS binding"
    );
    authn
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            selector_kind: "SPIFFE_URI".to_string(),
            selector_value: spiffe_uri.to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "restore strong binding before rotation".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await
        .expect("restore SPIFFE binding");

    let pre_rotation_login = authn
        .login(Request::new(login_request(&user.email, password)))
        .await
        .expect("service login before identity rotation")
        .into_inner();
    let pre_rotation_key = scope_claim_context_for_test(
        test_claim_context(&user.user_id, "acme", "billing", &[], &[]),
        apikey.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "identity-rotation-key".to_string(),
            owner_id: user.user_id.clone(),
            scopes: vec!["udb:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: user.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create key before identity rotation")
    .into_inner();
    let rotated = authn
        .rotate_service_account_identity(Request::new(
            authn_pb::RotateServiceAccountIdentityRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                new_service_identity: "spiffe://test.udb/credential-state-v2".to_string(),
                expected_revision: replaced.revision,
                reason: "rotate compromised service identity".to_string(),
            },
        ))
        .await
        .expect("rotate immutable service identity")
        .into_inner();
    assert!(
        rotated.message.contains("API key 'identity-rotation-key'")
            && rotated.message.contains(spiffe_uri),
        "{}",
        rotated.message
    );
    let rotated_grant = rotated.grant.expect("rotated grant");
    assert_eq!(rotated.previous_service_identity, grant.service_identity);
    assert_eq!(rotated_grant.revision, replaced.revision + 1);
    assert_eq!(
        rotated_grant.service_identity,
        "spiffe://test.udb/credential-state-v2"
    );
    assert!(
        !validate_access_token(&authn, pre_rotation_login.access_token)
            .await
            .valid,
        "identity rotation must invalidate JWTs carrying the previous identity"
    );
    assert!(
        !apikey
            .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
                plain_key: pre_rotation_key.plain_key,
                required_scope: "udb:read".to_string(),
                ..Default::default()
            }))
            .await
            .expect("validate key after identity rotation")
            .into_inner()
            .valid,
        "identity rotation must invalidate keys reviewed against the prior revision"
    );
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &cert_der)
            .await
            .expect("resolve binding after identity rotation")
            .is_none(),
        "identity rotation must invalidate bindings reviewed against the prior revision"
    );

    authn
        .change_user_status(Request::new(authn_pb::ChangeUserStatusRequest {
            user_id: user.user_id.clone(),
            new_status: authn_entity_pb::UserStatus::Suspended as i32,
            reason: "credential shutdown".to_string(),
            ..Default::default()
        }))
        .await
        .expect("suspend service account");
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &cert_der)
            .await
            .expect("resolve certificate for suspended owner")
            .is_none()
    );
    let login_error = authn
        .login(Request::new(login_request(&user.email, password)))
        .await
        .expect_err("suspended service account must not log in");
    // Suspended/disabled accounts authenticate their credentials but are refused
    // at the account-state gate — PermissionDenied, matching every other
    // suspended/revoked login path in the auth service.
    assert_eq!(login_error.code(), tonic::Code::PermissionDenied);

    let unknown_cert = certificate_der(
        "spiffe://test.udb/not-registered",
        "not-registered.test.udb",
    );
    assert!(
        super::super::grants::resolve_certificate_grant(&pool, &unknown_cert)
            .await
            .expect("unknown certificate lookup")
            .is_none()
    );

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_grant_and_binding_audit_failure_is_atomic -- --ignored --nocapture"]
async fn live_postgres_grant_and_binding_audit_failure_is_atomic() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let healthy = authn_service(pool.clone());
    let (user, grant) = create_service_account_with_grant(
        &healthy,
        "grant_atomic",
        "CorrectHorse1!",
        &["udb:read"],
    )
    .await;
    let failing = authn_service_with_failing_sink(pool.clone());

    let replace = failing
        .replace_service_account_grant(Request::new(authn_pb::ReplaceServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
            approved_scopes: vec!["udb:write".to_string()],
            project_id: "billing".to_string(),
            reason: "forced rollback".to_string(),
            expected_revision: grant.revision,
        }))
        .await;
    assert!(
        replace.is_err(),
        "grant replace must propagate audit failure"
    );
    let after = healthy
        .get_service_account_grant(Request::new(authn_pb::GetServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
        }))
        .await
        .expect("re-read grant after rolled-back replace")
        .into_inner()
        .grant
        .expect("grant remains");
    assert_eq!(after.revision, grant.revision);
    assert_eq!(after.approved_scopes_json, grant.approved_scopes_json);

    let rotate = failing
        .rotate_service_account_identity(Request::new(
            authn_pb::RotateServiceAccountIdentityRequest {
                tenant_id: "acme".to_string(),
                user_id: user.user_id.clone(),
                new_service_identity: "spiffe://test.udb/rolled-back".to_string(),
                expected_revision: grant.revision,
                reason: "forced rollback".to_string(),
            },
        ))
        .await;
    assert!(
        rotate.is_err(),
        "identity rotation must propagate audit failure"
    );
    let after_rotation = healthy
        .get_service_account_grant(Request::new(authn_pb::GetServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id.clone(),
        }))
        .await
        .expect("re-read grant after rolled-back identity rotation")
        .into_inner()
        .grant
        .expect("grant remains after rotation rollback");
    assert_eq!(after_rotation.revision, grant.revision);
    assert_eq!(after_rotation.service_identity, grant.service_identity);

    let binding = failing
        .create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: "acme".to_string(),
            user_id: user.user_id,
            selector_kind: "DNS_SAN".to_string(),
            selector_value: "atomic.test.udb".to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "forced rollback".to_string(),
            not_before: None,
            not_after: None,
        }))
        .await;
    assert!(
        binding.is_err(),
        "binding create must propagate audit failure"
    );
    let listed = healthy
        .list_certificate_bindings(Request::new(authn_pb::ListCertificateBindingsRequest {
            tenant_id: "acme".to_string(),
            page_size: 50,
            page_token: String::new(),
        }))
        .await
        .expect("list bindings after rolled-back create")
        .into_inner();
    assert!(listed.bindings.is_empty());

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_service_bearers_carry_filtered_bound_roles -- --ignored --nocapture"]
async fn live_postgres_service_bearers_carry_filtered_bound_roles() {
    // A role bound to a service account rides its bearers (password login,
    // API-key exchange, refresh); a code a workload credential may never carry
    // is withheld, login still succeeds, and the scopes stay the typed grant's.
    use crate::proto::udb::core::authz::services::v1 as authz_pb;
    use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;

    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let broker = native_broker_service().await;
    let (_, authz, _) = broker.build_auth_services();
    let svc =
        authn_service_with_jwt(pool.clone()).with_authz_snapshot(Some(broker.authz_snapshot()));
    let apikey = api_key_service(pool.clone());
    let password = "CorrectHorse1!";
    let (user, _grant) =
        create_service_account_with_grant(&svc, "svc_roles", password, &["udb:read"]).await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();

    let reader_code = format!("reader_{suffix}");
    let admin_code = format!("ops_admin_{suffix}");
    for code in [reader_code.clone(), admin_code.clone()] {
        let role = authz
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                name: format!("Role {code}"),
                description: "service bearer role live test".to_string(),
                created_by: user.user_id.clone(),
                role_code: code.clone(),
                domain: "acme".to_string(),
                tenant_id: "acme".to_string(),
                project_id: "billing".to_string(),
                ..Default::default()
            }))
            .await
            .expect("create role")
            .into_inner()
            .role
            .expect("role");
        authz
            .assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id: user.user_id.clone(),
                role_id: role.role_id,
                domain: "acme".to_string(),
                assigned_by: user.user_id.clone(),
                tenant_id: "acme".to_string(),
                project_id: "billing".to_string(),
                ..Default::default()
            }))
            .await
            .expect("assign role to service account");
    }
    authz.warm_shared_snapshot().await;

    let assert_roles = |validated: &authn_pb::ValidateTokenResponse, surface: &str| {
        assert!(validated.valid, "{surface}: bearer must validate");
        assert!(
            validated.roles.contains(&reader_code),
            "{surface}: the bound role rides the bearer, got {:?}",
            validated.roles
        );
        assert!(
            !validated.roles.contains(&admin_code),
            "{surface}: an admin-segment role is withheld, got {:?}",
            validated.roles
        );
        assert_eq!(
            validated.scopes,
            vec!["udb:read"],
            "{surface}: scopes stay the grant's"
        );
        let roles: Vec<&str> = validated.roles.iter().map(String::as_str).collect();
        let ctx = test_claim_context(
            &validated.user_id,
            &validated.tenant_id,
            &validated.project_id,
            &["udb:read"],
            &roles,
        );
        assert!(
            !ctx.is_cross_tenant_admin(),
            "{surface}: a service bearer's roles never confer cross-tenant authority"
        );
    };

    let login = svc
        .login(Request::new(login_request(&user.email, password)))
        .await
        .expect("service login with a withheld role still succeeds")
        .into_inner();
    let validated = validate_access_token(&svc, login.access_token.clone()).await;
    assert_roles(&validated, "password login");

    let refreshed = svc
        .refresh_token(Request::new(authn_pb::RefreshTokenRequest {
            session_id: login.session_id.clone(),
            ..Default::default()
        }))
        .await
        .expect("refresh service session")
        .into_inner();
    let validated = validate_access_token(&svc, refreshed.access_token).await;
    assert_roles(&validated, "refresh");

    let created = scope_claim_context_for_test(
        test_claim_context(&user.user_id, "acme", "billing", &[], &[]),
        apikey.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "service-roles-key".to_string(),
            owner_id: user.user_id.clone(),
            scopes: vec!["udb:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: user.user_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create service API key")
    .into_inner();
    let exchanged = svc
        .authenticate(Request::new(authn_pb::AuthnRequest {
            api_key: created.plain_key,
            ..Default::default()
        }))
        .await
        .expect("API-key exchange with a withheld role still succeeds")
        .into_inner();
    let principal = exchanged.principal.expect("api-key principal");
    assert!(principal.roles.contains(&reader_code));
    assert!(!principal.roles.contains(&admin_code));
    let validated = validate_access_token(&svc, exchanged.access_token).await;
    assert_roles(&validated, "api-key exchange");

    cleanup_native_auth_db(&pool).await;
}

/// The platform role is taken away: tokens issued with it end at the next call, and
/// the person's own refresh goes on without it. Another role stays until its token ends.
#[tokio::test]
#[ignore = "requires live Postgres"]
async fn live_postgres_a_revoked_platform_admin_loses_it_at_the_next_call() {
    use crate::proto::udb::core::authz::services::v1 as authz_pb;
    use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;

    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let broker = native_broker_service().await;
    let (_, authz, _) = broker.build_auth_services();
    let svc =
        authn_service_with_jwt(pool.clone()).with_authz_snapshot(Some(broker.authz_snapshot()));
    let password = "CorrectHorse1!";
    let code = crate::runtime::service::auth_service::PLATFORM_ADMIN_ROLE_CODE;
    let name = format!("platform_revoked_{}", uuid::Uuid::new_v4().simple());
    let email = format!("{name}@example.com");
    // Another platform admin, who takes the role away.
    let actor = test_claim_context(
        &uuid::Uuid::new_v4().to_string(),
        "acme",
        "billing",
        &["udb:admin", "udb:platform_admin"],
        &[code],
    );
    for round in 0..2 {
        // The only way to the role: offline, beside the database. It reads the
        // hash keys from the environment; the service here has its own.
        let before = ["UDB_PASSWORD_HASH_SECRET", "UDB_OTP_HASH_SECRET"].map(|key| {
            let value = std::env::var_os(key);
            // SAFETY: the live auth tests run one at a time under `live_auth_db_lock`.
            unsafe { std::env::set_var(key, "live-auth-test-secret") };
            (key, value)
        });
        let user = crate::runtime::service::bootstrap_platform_admin_user(
            &live_pg_dsn(),
            &name,
            &email,
            password,
            "acme",
            "billing",
        )
        .await;
        for (key, value) in before {
            // SAFETY: as above.
            unsafe {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
        let user = user.expect("give the role");
        authz.warm_shared_snapshot().await;
        let login = svc
            .login(Request::new(login_request(&email, password)))
            .await
            .expect("login")
            .into_inner();
        let before = validate_access_token(&svc, login.access_token.clone()).await;
        assert!(before.valid && before.roles.iter().any(|held| held == code));

        let held = scope_claim_context_for_test(
            actor.clone(),
            authz.list_user_roles(Request::new(authz_pb::ListUserRolesRequest {
                user_id: user.user_id.clone(),
                ..Default::default()
            })),
        )
        .await
        .expect("list the roles")
        .into_inner()
        .user_roles;
        let assignment = held
            .iter()
            .find(|held| {
                held.role_id == crate::runtime::service::auth_service::SYSTEM_PLATFORM_ADMIN_ROLE_ID
            })
            .expect("a platform admin sees the platform assignment");
        let mut request = Request::new(authz_pb::RevokeRoleRequest {
            user_role_id: assignment.user_role_id.clone(),
            reason: "left".to_string(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-tenant-id", "acme".parse().unwrap());
        assert!(
            scope_claim_context_for_test(actor.clone(), authz.revoke_role(request))
                .await
                .expect("revoke the role")
                .into_inner()
                .revoked
        );
        let after = validate_access_token(&svc, login.access_token.clone()).await;
        assert!(!after.valid, "round {round}: the live token ends");
        let refreshed = svc
            .refresh_token(Request::new(authn_pb::RefreshTokenRequest {
                refresh_token: login.refresh_token.clone(),
                ..Default::default()
            }))
            .await
            .expect("the person stays signed in")
            .into_inner();
        let now = validate_access_token(&svc, refreshed.access_token).await;
        assert!(
            now.valid && !now.roles.iter().any(|held| held == code),
            "round {round}: without the role, got {:?}",
            now.roles
        );
    }
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_role_token_scopes_ride_person_bearers_only -- --ignored --nocapture"]
async fn live_postgres_role_token_scopes_ride_person_bearers_only() {
    // CreateRole{token_scopes} → AssignRole → a PERSON's login token carries
    // the role's scope; a service account bound to the same role keeps only
    // its typed grant's scopes; clearing the role's scopes drops the scope at
    // the person's next refresh.
    use crate::proto::udb::core::authz::services::v1 as authz_pb;
    use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;

    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let broker = native_broker_service().await;
    let (_, authz, _) = broker.build_auth_services();
    let svc =
        authn_service_with_jwt(pool.clone()).with_authz_snapshot(Some(broker.authz_snapshot()));
    let password = "CorrectHorse1!";
    let person = create_verified_user(&svc, "role_scopes_person", password).await;
    let (service, _grant) =
        create_service_account_with_grant(&svc, "role_scopes_svc", password, &["udb:read"]).await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let scope = "udb:authn:manage-grants".to_string();

    let role = authz
        .create_role(Request::new(authz_pb::CreateRoleRequest {
            name: format!("Doctor {suffix}"),
            description: "role token scopes live test".to_string(),
            created_by: person.user_id.clone(),
            role_code: format!("doctor_{suffix}"),
            domain: "acme".to_string(),
            tenant_id: "acme".to_string(),
            project_id: "billing".to_string(),
            token_scopes: vec![scope.clone()],
            ..Default::default()
        }))
        .await
        .expect("create role with token scopes")
        .into_inner()
        .role
        .expect("role");
    assert_eq!(
        role.token_scopes_json,
        serde_json::json!([scope.clone()]).to_string()
    );
    for user_id in [person.user_id.clone(), service.user_id.clone()] {
        authz
            .assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id,
                role_id: role.role_id.clone(),
                domain: "acme".to_string(),
                assigned_by: person.user_id.clone(),
                tenant_id: "acme".to_string(),
                project_id: "billing".to_string(),
                ..Default::default()
            }))
            .await
            .expect("assign role");
    }
    authz.warm_shared_snapshot().await;

    let login = svc
        .login(Request::new(login_request(&person.email, password)))
        .await
        .expect("person login")
        .into_inner();
    let validated = validate_access_token(&svc, login.access_token.clone()).await;
    assert!(validated.valid);
    assert!(
        validated.scopes.contains(&scope),
        "the bound role's scope rides the person's bearer, got {:?}",
        validated.scopes
    );

    let service_login = svc
        .login(Request::new(login_request(&service.email, password)))
        .await
        .expect("service login")
        .into_inner();
    let validated = validate_access_token(&svc, service_login.access_token).await;
    assert_eq!(
        validated.scopes,
        vec!["udb:read"],
        "a service bearer's scopes stay the grant's"
    );

    authz
        .update_role(Request::new(authz_pb::UpdateRoleRequest {
            role_id: role.role_id.clone(),
            updated_by: person.user_id.clone(),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["token_scopes".to_string()],
            }),
            token_scopes: Vec::new(),
            ..Default::default()
        }))
        .await
        .expect("clear role token scopes");
    authz.warm_shared_snapshot().await;
    let refreshed = svc
        .refresh_token(Request::new(authn_pb::RefreshTokenRequest {
            session_id: login.session_id.clone(),
            ..Default::default()
        }))
        .await
        .expect("refresh person session")
        .into_inner();
    let validated = validate_access_token(&svc, refreshed.access_token).await;
    assert!(
        !validated.scopes.contains(&scope),
        "a cleared role scope is gone after refresh, got {:?}",
        validated.scopes
    );

    cleanup_native_auth_db(&pool).await;
}

/// An offline `udb auth bootstrap user` writes the role binding straight to
/// Postgres while a broker is running. The first sign-in after it must carry the
/// role's scopes: it used to wait for the interval reload, and the token it issued
/// meanwhile kept its missing scopes until it expired.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_sign_in_after_offline_bootstrap_carries_the_new_role -- --ignored --nocapture"]
async fn live_postgres_sign_in_after_offline_bootstrap_carries_the_new_role() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let broker = native_broker_service().await;
    let (_, authz, _) = broker.build_auth_services();
    let svc =
        authn_service_with_jwt(pool.clone()).with_authz_snapshot(Some(broker.authz_snapshot()));
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let (tenant, _) =
        super::super::ensure_tenant_reporting(&pool, &format!("bootstrap-{suffix}"), None)
            .await
            .expect("tenant");
    let username = format!("bootstrap_{suffix}");
    let email = format!("{username}@example.test");
    let password = "CorrectHorse1!";
    let user = svc
        .create_user(Request::new(authn_pb::CreateUserRequest {
            username: username.clone(),
            email: email.clone(),
            password: password.to_string(),
            tenant_id: tenant.clone(),
            project_id: "billing".to_string(),
            ..Default::default()
        }))
        .await
        .expect("create the user the bootstrap adopts")
        .into_inner()
        .user
        .expect("user");
    svc.change_user_status(Request::new(authn_pb::ChangeUserStatusRequest {
        user_id: user.user_id.clone(),
        new_status: authn_entity_pb::UserStatus::Active as i32,
        reason: "fixture".to_string(),
        ..Default::default()
    }))
    .await
    .expect("activate");
    let sign_in = || authn_pb::LoginRequest {
        username: username.clone(),
        password: password.to_string(),
        device_name: "bootstrap-live-test".to_string(),
        tenant_hint: tenant.clone(),
        project_hint: "billing".to_string(),
        ..Default::default()
    };

    // The broker's snapshot is current and the user has no role: the sign-in sees
    // no newer revision, so a role-less bearer here is the plain negative case.
    authz.warm_shared_snapshot().await;
    let before = svc
        .login(Request::new(sign_in()))
        .await
        .expect("login before bootstrap")
        .into_inner();
    let validated = validate_access_token(&svc, before.access_token).await;
    assert!(
        !validated.scopes.iter().any(|scope| scope == "udb:admin"),
        "no role yet, got {:?}",
        validated.scopes
    );

    // The offline bootstrap, with nothing telling this broker's snapshot.
    let admin = super::super::bootstrap_admin_user(
        &live_pg_dsn(),
        &username,
        &email,
        password,
        &tenant,
        "billing",
    )
    .await
    .expect("offline bootstrap binds the role");
    assert_eq!(admin.user_id, user.user_id);
    assert!(!admin.created_user);

    let after = svc
        .login(Request::new(sign_in()))
        .await
        .expect("login after bootstrap")
        .into_inner();
    let validated = validate_access_token(&svc, after.access_token).await;
    assert!(validated.valid);
    assert!(
        validated.scopes.iter().any(|scope| scope == "udb:admin"),
        "the first sign-in after the bootstrap carries the role's scopes, got {:?}",
        validated.scopes
    );

    cleanup_native_auth_db(&pool).await;
}

/// `udb policy diff|apply` against a real policy table: the preview names the
/// decisions that change, the apply makes them, and an unnamed removal stops.
#[tokio::test]
#[ignore = "requires live Postgres with the native authz schema"]
async fn live_postgres_a_policy_file_previews_what_it_then_changes() {
    use crate::runtime::authz::AuthzPolicy;
    use crate::runtime::service::{
        PolicyReconcileOptions, normalize_declared_policies, preview_authz_policies_offline,
        reconcile_authz_policies_offline_with,
    };
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let dsn = live_pg_dsn();
    let tenant = uuid::Uuid::new_v4().to_string();
    let rule = |action: &str| AuthzPolicy {
        role: "app".to_string(),
        action: action.to_string(),
        resource: "acme.v1.Note".to_string(),
        ..Default::default()
    };
    let file = |actions: &[&str]| {
        normalize_declared_policies(&tenant, actions.iter().map(|action| rule(action)).collect())
            .expect("valid policies")
    };
    let apply = |removals: Vec<String>| PolicyReconcileOptions {
        apply: true,
        additive: false,
        allowed_removals: removals,
    };

    let first = file(&["Select", "Delete"]);
    let preview = preview_authz_policies_offline(&dsn, &tenant, first.clone(), false, true)
        .await
        .expect("preview on an empty tenant")
        .decisions
        .expect("decisions");
    assert_eq!(preview.engine_errors, 0);
    assert_eq!(preview.deny_to_allow.len(), 2, "{preview:?}");
    assert!(preview.allow_to_deny.is_empty());
    let done = reconcile_authz_policies_offline_with(&dsn, &tenant, first, apply(vec![]), "test")
        .await
        .expect("apply");
    assert_eq!(done.added.len(), 2);

    let second = file(&["Select", "Upsert"]);
    let preview = preview_authz_policies_offline(&dsn, &tenant, second.clone(), false, true)
        .await
        .expect("preview a change")
        .decisions
        .expect("decisions");
    let actions = |cases: &[crate::runtime::authz::preview::DecisionCase]| {
        cases
            .iter()
            .map(|case| case.action.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(actions(&preview.allow_to_deny), vec!["Delete"]);
    assert_eq!(actions(&preview.deny_to_allow), vec!["Upsert"]);

    let refused =
        reconcile_authz_policies_offline_with(&dsn, &tenant, second.clone(), apply(vec![]), "test")
            .await
            .expect_err("a removal must be named");
    let removed = reconcile_authz_policies_offline_with(
        &dsn,
        &tenant,
        second.clone(),
        PolicyReconcileOptions::default(),
        "test",
    )
    .await
    .expect("diff")
    .removed;
    assert!(refused.contains(&removed[0].id), "{refused}");
    reconcile_authz_policies_offline_with(
        &dsn,
        &tenant,
        second.clone(),
        apply(vec![removed[0].id.clone()]),
        "test",
    )
    .await
    .expect("apply with the removal named");
    let preview = preview_authz_policies_offline(&dsn, &tenant, second, false, true)
        .await
        .expect("preview after the apply")
        .decisions
        .expect("decisions");
    assert_eq!(preview.combinations, 0, "nothing is left to change");
    cleanup_native_auth_db(&pool).await;
}
