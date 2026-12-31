//! The vault's lists against a live PostgreSQL: what they return, page by page, and
//! that a caller limited to a folder learns nothing about the others.

use std::sync::Arc;

use tonic::{Code, Request};

use super::VaultServiceImpl;
use crate::proto::udb::core::vault::services::v1 as vault_pb;
use crate::proto::udb::core::vault::services::v1::vault_service_server::VaultService;
use crate::runtime::authz::{AuthzPolicy, AuthzSnapshot, RoleBinding};
use crate::runtime::service::live_tests::support::{
    live_native_service_db_lock, live_pg_pool, migrate_native_service_db, vault_service,
};
use crate::runtime::service::method_security::{scope_claim_context_for_test, test_claim_context};

const TENANT: &str = "tenant-a";

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("x-tenant-id", TENANT.parse().expect("tenant header"));
    metadata.insert(
        "x-udb-project-id",
        "default".parse().expect("project header"),
    );
    request
}

fn limited_to(svc: VaultServiceImpl, rules: &[(&str, &str)]) -> VaultServiceImpl {
    svc.with_authz_snapshot(Some(Arc::new(arc_swap::ArcSwap::from_pointee(
        AuthzSnapshot {
            policies: rules
                .iter()
                .map(|(action, resource)| AuthzPolicy {
                    id: format!("{action}-{resource}"),
                    enabled: true,
                    tenant: TENANT.to_string(),
                    role: "db_engineer".to_string(),
                    action: action.to_string(),
                    resource: resource.to_string(),
                    ..AuthzPolicy::default()
                })
                .collect(),
            role_bindings: vec![RoleBinding {
                subject: "dana".to_string(),
                role: "db_engineer".to_string(),
                tenant: TENANT.to_string(),
                project: String::new(),
            }],
            ..Default::default()
        },
    ))))
}

/// Every page of a listing, two names at a time.
async fn secret_pages(svc: &VaultServiceImpl) -> (Vec<Vec<String>>, i32) {
    let (mut pages, mut token) = (Vec::new(), String::new());
    loop {
        let page = svc
            .list_secrets(request(vault_pb::ListSecretsRequest {
                tenant_id: TENANT.to_string(),
                path_prefix: "env/".to_string(),
                page_size: 2,
                page_token: token,
                ..Default::default()
            }))
            .await
            .expect("list secrets")
            .into_inner();
        pages.push(page.secrets.into_iter().map(|s| s.secret_path).collect());
        token = page.next_page_token;
        if token.is_empty() {
            return (pages, page.total_count);
        }
    }
}

async fn key_names(svc: &VaultServiceImpl) -> Vec<String> {
    let (mut names, mut token) = (Vec::new(), String::new());
    loop {
        let page = svc
            .list_transit_keys(request(vault_pb::ListTransitKeysRequest {
                page_size: 1,
                page_token: token,
                ..Default::default()
            }))
            .await
            .expect("list keys")
            .into_inner();
        names.extend(page.keys.into_iter().map(|key| key.key_name));
        token = page.next_page_token;
        if token.is_empty() {
            return names;
        }
    }
}

#[tokio::test]
#[ignore = "requires live PostgreSQL"]
async fn vault_lists_show_a_limited_caller_only_its_own_names_live() {
    if std::env::var("UDB_LIVE_AUTH_TESTS").ok().as_deref() != Some("1") {
        return;
    }
    let _guard = live_native_service_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_service_db(&pool).await;
    let svc = vault_service().await;
    let put = |path: &str, version: i32| vault_pb::PutSecretRequest {
        tenant_id: TENANT.to_string(),
        secret_path: path.to_string(),
        secret_value: "v".to_string(),
        expected_version: version,
        metadata_json: "{}".to_string(),
    };
    for path in [
        "env/ai/KEY",
        "env/pg/A",
        "env/pg/B",
        "env/pg/C",
        "env/zz/LAST",
    ] {
        svc.put_secret(request(put(path, 0)))
            .await
            .expect("put secret");
    }
    svc.put_secret(request(put("env/pg/A", 1)))
        .await
        .expect("second version");
    for name in ["ai/docs", "pg/backup", "pg/dump"] {
        svc.create_transit_key(request(vault_pb::CreateTransitKeyRequest {
            tenant_id: TENANT.to_string(),
            key_name: name.to_string(),
            ..Default::default()
        }))
        .await
        .expect("create key");
    }
    svc.rotate_transit_key(request(vault_pb::RotateTransitKeyRequest {
        tenant_id: TENANT.to_string(),
        key_name: "pg/dump".to_string(),
        ..Default::default()
    }))
    .await
    .expect("rotate key");

    // Without rules the lists show everything of the tenant.
    let (pages, total) = secret_pages(&svc).await;
    assert_eq!((pages.concat().len(), total), (5, 5));
    assert_eq!(key_names(&svc).await, ["ai/docs", "pg/backup", "pg/dump"]);
    let keys = svc
        .list_transit_keys(request(vault_pb::ListTransitKeysRequest {
            name_prefix: "pg/d".to_string(),
            ..Default::default()
        }))
        .await
        .expect("list by prefix")
        .into_inner()
        .keys;
    assert_eq!(keys.len(), 1);
    assert_eq!(
        (
            keys[0].active_version,
            keys[0].latest_version,
            keys[0].version_count
        ),
        (2, 2, 2)
    );
    let versions = |path: &str| {
        request(vault_pb::ListSecretVersionsRequest {
            secret_path: path.to_string(),
            ..Default::default()
        })
    };
    let of_a = svc
        .list_secret_versions(versions("env/pg/A"))
        .await
        .expect("versions")
        .into_inner()
        .versions;
    assert_eq!(of_a.iter().map(|v| v.version).collect::<Vec<_>>(), [2, 1]);
    assert!(of_a.iter().all(|v| v.created_at.is_some()));
    let mut page = vault_pb::ListSecretVersionsRequest {
        secret_path: "env/pg/A".to_string(),
        page_size: 1,
        ..Default::default()
    };
    let mut paged = Vec::new();
    loop {
        let answer = svc
            .list_secret_versions(request(page.clone()))
            .await
            .expect("page")
            .into_inner();
        assert_eq!(answer.versions.len(), 1);
        paged.push(answer.versions[0].version);
        page.page_token = answer.next_page_token;
        if page.page_token.is_empty() {
            break;
        }
    }
    assert_eq!(paged, [2, 1]);
    page.page_token = "newest".to_string();
    assert!(svc.list_secret_versions(request(page)).await.is_err());
    let logins = svc
        .list_database_credentials(request(vault_pb::ListDatabaseCredentialsRequest::default()))
        .await
        .expect("list logins")
        .into_inner();
    assert!(logins.credentials.is_empty() && logins.next_page_token.is_empty());

    // With rules, a caller sees its folder: names, pages and totals of nothing else.
    let svc = limited_to(
        svc,
        &[
            ("vault.secret.list", "env/pg/*"),
            ("vault.secret.read", "env/pg/*"),
            ("vault.key.read", "pg/*"),
        ],
    );
    let scopes = [
        "udb:vault:list-secrets",
        "udb:vault:get-secret",
        "udb:vault:read-key",
    ];
    let caller = |user: &str| test_claim_context(user, TENANT, "default", &scopes, &[]);
    scope_claim_context_for_test(caller("dana"), async {
        let (pages, total) = secret_pages(&svc).await;
        assert_eq!(pages, [vec!["env/pg/A", "env/pg/B"], vec!["env/pg/C"]]);
        assert_eq!(total, 3);
        assert_eq!(key_names(&svc).await, ["pg/backup", "pg/dump"]);
        let read = |path: &str| {
            request(vault_pb::GetSecretRequest {
                tenant_id: TENANT.to_string(),
                secret_path: path.to_string(),
                version: 0,
            })
        };
        svc.get_secret(read("env/pg/A")).await.expect("own secret");
        // An existing and a missing name are refused in the same way.
        for path in ["env/ai/KEY", "env/ai/MISSING"] {
            let refused = svc
                .get_secret(read(path))
                .await
                .expect_err("foreign folder");
            assert_eq!(refused.code(), Code::PermissionDenied, "{path}");
            let refused = svc
                .list_secret_versions(versions(path))
                .await
                .expect_err("foreign folder");
            assert_eq!(refused.code(), Code::PermissionDenied, "{path}");
        }
    })
    .await;
    scope_claim_context_for_test(caller("somebody"), async {
        let (pages, total) = secret_pages(&svc).await;
        assert_eq!((pages.concat().len(), total), (0, 0));
        assert!(key_names(&svc).await.is_empty());
    })
    .await;
}
