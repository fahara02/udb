use super::support::*;
use crate::proto::udb::core::apikey::entity::v1 as apikey_entity_pb;
use crate::proto::udb::core::apikey::services::v1 as apikey_pb;
use crate::proto::udb::core::apikey::services::v1::api_key_service_server::ApiKeyService;
use crate::proto::udb::core::common::v1 as common_pb;
use crate::runtime::service::method_security::{scope_claim_context_for_test, test_claim_context};
use tonic::Request;
use uuid::Uuid;

/// Deterministic store race: both contenders hold the SAME resolved snapshot,
/// so the loser must reach the serialized predecessor fence (not a late 404).
#[tokio::test]
#[ignore = "requires isolated live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_one_successor -- --ignored"]
async fn live_postgres_apikey_one_successor() {
    use crate::runtime::authn::{ApiKeyMutationError, ApiKeyStore, PostgresApiKeyStore};
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, _) =
        create_service_account_with_grant(&authn, "apikey_cas", "CorrectHorse1!", &["data:read"])
            .await;
    let owner_id = owner.user_id;
    let created = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            owner_id: owner_id.clone(),
            name: "rotation-cas".into(),
            scopes: vec!["data:read".into()],
            context: Some(common_pb::RequestContext {
                principal_id: owner_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".into(),
                    project_id: "billing".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .await
    .expect("create disposable predecessor")
    .into_inner()
    .key
    .expect("created key");
    let store = PostgresApiKeyStore::new(pool.clone(), "udb_authn");
    let previous = store
        .get_by_prefix(&created.key_prefix)
        .await
        .expect("read predecessor")
        .expect("stored predecessor");
    let successor = || {
        let mut next = previous.clone();
        next.key_prefix = format!("udbk_{}", &Uuid::new_v4().simple().to_string()[..12]);
        next.key_hash = crate::runtime::authn::hash_secret(
            &Uuid::new_v4().to_string(),
            b"isolated-cas-fixture",
        );
        next
    };
    let (left, right) = tokio::join!(
        store.rotate_scoped(&previous, successor(), previous.created_at_unix),
        store.rotate_scoped(&previous, successor(), previous.created_at_unix),
    );
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    let loser = if left.is_err() { left } else { right };
    assert!(matches!(loser, Err(ApiKeyMutationError::Stale)));
    let counts: (i64, i64) = sqlx::query_as("SELECT COUNT(*)::bigint, COUNT(*) FILTER (WHERE status = 'ACTIVE' AND deleted_at IS NULL)::bigint FROM udb_authn.api_keys WHERE owner_id = $1 AND tenant_id = 'acme' AND project_id = 'billing'")
        .bind(&owner_id).fetch_one(&pool).await.expect("read actual persisted key counts");
    assert_eq!(
        counts,
        (2, 1),
        "one predecessor and exactly one committed successor"
    );

    // A rotation must not copy scopes or budgets that changed after it read
    // the predecessor: the swap refuses as stale, and no successor is written.
    let winner = sqlx::query_scalar::<_, String>(
        "SELECT key_prefix FROM udb_authn.api_keys WHERE owner_id = $1 AND status = 'ACTIVE' AND deleted_at IS NULL",
    )
    .bind(&owner_id)
    .fetch_one(&pool)
    .await
    .expect("the committed successor");
    let read = store
        .get_by_prefix(&winner)
        .await
        .expect("read the successor")
        .expect("stored successor");
    for change in [
        "UPDATE udb_authn.api_keys SET scopes_json = '[\"data:read\",\"data:write\"]'::jsonb WHERE key_prefix = $1",
        "UPDATE udb_authn.api_keys SET rate_limit_per_minute = rate_limit_per_minute + 7 WHERE key_prefix = $1",
    ] {
        sqlx::query(change)
            .bind(&winner)
            .execute(&pool)
            .await
            .expect("change the key after the rotation read it");
        let mut next = read.clone();
        next.key_prefix = format!("udbk_{}", &Uuid::new_v4().simple().to_string()[..12]);
        next.key_hash =
            crate::runtime::authn::hash_secret(&Uuid::new_v4().to_string(), b"stale-fixture");
        assert!(
            matches!(
                store.rotate_scoped(&read, next, read.created_at_unix).await,
                Err(ApiKeyMutationError::Stale)
            ),
            "{change}"
        );
    }
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM udb_authn.api_keys WHERE owner_id = $1 AND status = 'ACTIVE' AND deleted_at IS NULL",
    )
    .bind(&owner_id)
    .fetch_one(&pool)
    .await
    .expect("count active keys");
    assert_eq!(active, 1, "a stale rotation writes no successor");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_roundtrip -- --ignored --nocapture"]
async fn live_postgres_apikey_roundtrip() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, grant) = create_service_account_with_grant(
        &authn,
        "apikey_roundtrip",
        "CorrectHorse1!",
        &["data:read"],
    )
    .await;
    let principal_id = owner.user_id;

    let created = scope_claim_context_for_test(
        test_claim_context(&principal_id, "acme", "billing", &[], &[]),
        svc.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "live-key".to_string(),
            owner_id: principal_id.clone(),
            scopes: vec!["data:read".to_string()],
            rate_limit_per_minute: 1234,
            rate_limit_per_day: 12345,
            context: Some(common_pb::RequestContext {
                principal_id: principal_id.clone(),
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
    .expect("create API key through Postgres store")
    .into_inner();
    let key = created.key.expect("created API key");
    assert!(created.plain_key.starts_with("udbk_"));
    assert_eq!(key.owner_id, principal_id);
    assert_eq!(key.name, "live-key");
    assert_ne!(key.name, key.key_prefix);
    assert_eq!(key.rate_limit_per_minute, 1234);
    assert_eq!(key.rate_limit_per_day, 12345);
    // AUTH-006: `service_identity` is OUTPUT_VIEW_STORAGE_ONLY on the ApiKey
    // entity (never returned over the wire), so the lineage is asserted against
    // the STORED record — it must carry the grant's immutable service identity.
    let stored_identity: String = sqlx::query_scalar(
        "SELECT metadata_json->>'service_identity' FROM udb_authn.api_keys WHERE key_prefix = $1",
    )
    .bind(&key.key_prefix)
    .fetch_one(&pool)
    .await
    .expect("read stored api key service_identity");
    assert_eq!(stored_identity, grant.service_identity);

    let valid = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key.clone(),
            required_scope: "data:read".to_string(),
            ..Default::default()
        }))
        .await
        .expect("validate API key through Postgres store")
        .into_inner();
    assert!(valid.valid);
    assert_eq!(valid.owner_id, principal_id);
    // CRIT-4: the validated scopes are the grant-attenuated set.
    assert!(valid.scopes.contains(&"data:read".to_string()));

    let caller = || test_claim_context(&principal_id, "acme", "billing", &[], &[]);
    let listed = scope_claim_context_for_test(
        caller(),
        svc.list_api_keys(Request::new(apikey_pb::ListApiKeysRequest {
            owner_id: principal_id.clone(),
            ..Default::default()
        })),
    )
    .await
    .expect("list stored named API key")
    .into_inner();
    let listed_key = listed
        .keys
        .iter()
        .find(|row| row.key_prefix == key.key_prefix)
        .expect("new key appears in ListApiKeys");
    assert_eq!(listed_key.name, key.name);
    assert_eq!(listed_key.rate_limit_per_minute, 1234);
    assert_eq!(listed_key.rate_limit_per_day, 12345);
    let fetched = scope_claim_context_for_test(
        caller(),
        svc.get_api_key(Request::new(apikey_pb::GetApiKeyRequest {
            key_id: key.key_id.clone(),
            ..Default::default()
        })),
    )
    .await
    .expect("get stored named API key")
    .into_inner()
    .key
    .expect("fetched key");
    assert_eq!(fetched.name, key.name);
    assert_eq!(fetched.rate_limit_per_minute, 1234);
    assert_eq!(fetched.rate_limit_per_day, 12345);
    let rotated = scope_claim_context_for_test(
        caller(),
        svc.rotate_api_key(Request::new(apikey_pb::RotateApiKeyRequest {
            key_id: key.key_id.clone(),
            rotation_reason: "roundtrip-budget-proof".into(),
            ..Default::default()
        })),
    )
    .await
    .expect("rotate stored named API key")
    .into_inner();
    let rotated_key = rotated.key.expect("rotated key");
    assert_eq!(rotated_key.name, key.name);
    assert_ne!(rotated_key.key_prefix, key.key_prefix);
    assert_eq!(rotated_key.rate_limit_per_minute, 1234);
    assert_eq!(rotated_key.rate_limit_per_day, 12345);
    let old_valid = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key,
            ..Default::default()
        }))
        .await
        .expect("validate replaced key")
        .into_inner();
    assert!(!old_valid.valid, "rotation must revoke the previous secret");

    // Revoke runs as the authenticated tenant-`acme` admin — the same validated
    // claim `MethodSecurityLayer` installs from the bearer token over the wire.
    // The tenant guard stays strict: the caller IS tenant `acme`, so it matches
    // the key's tenant (no bypass).
    let caller = test_claim_context(&principal_id, "acme", "billing", &[], &[]);
    scope_claim_context_for_test(
        caller,
        svc.revoke_api_key(Request::new(apikey_pb::RevokeApiKeyRequest {
            key_id: rotated_key.key_id,
            revoke_reason: "live_test".to_string(),
            ..Default::default()
        })),
    )
    .await
    .expect("revoke API key through Postgres store");

    let invalid = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: rotated.plain_key,
            ..Default::default()
        }))
        .await
        .expect("validate revoked API key")
        .into_inner();
    assert!(!invalid.valid);

    cleanup_native_auth_db(&pool).await;
}

// ── B1: ValidateApiKey hot-path ───────────────────────────────────────────────

/// B1 (composite index): the `api_key_usages` index `idx_aku_key_id_day` must be
/// a COMPOSITE on `(key_id, requested_at)` so the trailing-window rate-limit
/// COUNT is index-only, not a `requested_at`-only scan across all keys. The DDL
/// is proto-derived, so this asserts the generated index over a live Postgres.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_usage_composite_index -- --ignored --nocapture"]
async fn live_postgres_apikey_usage_composite_index() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let def: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_aku_key_id_day'",
    )
    .fetch_one(&pool)
    .await
    .expect("idx_aku_key_id_day must exist on api_key_usages");
    let lower = def.to_lowercase();
    let ki = lower
        .find("key_id")
        .unwrap_or_else(|| panic!("index must cover key_id: {def}"));
    let ra = lower
        .find("requested_at")
        .unwrap_or_else(|| panic!("index must cover requested_at: {def}"));
    assert!(
        ki < ra,
        "index must be composite with key_id LEADING requested_at: {def}"
    );
    cleanup_native_auth_db(&pool).await;
}

/// B1 (off-hot-path write): `ValidateApiKey` returns the decision immediately,
/// then persists the usage row in a detached `tokio::spawn`. Prove the spawned
/// write (a) still lands and (b) is non-fatal — the validate succeeded above
/// regardless. (The rate-limit COUNT runs synchronously BEFORE the spawn, so a
/// key never counts itself; that ordering is structural — this test guards the
/// persistence + non-fatal contract that the spawn must keep.)
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_validate_records_usage -- --ignored --nocapture"]
async fn live_postgres_apikey_validate_records_usage() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, _) =
        create_service_account_with_grant(&authn, "apikey_usage", "CorrectHorse1!", &["data:read"])
            .await;
    let principal_id = owner.user_id;
    let created = scope_claim_context_for_test(
        test_claim_context(&principal_id, "acme", "billing", &[], &[]),
        svc.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "usage-key".to_string(),
            owner_id: principal_id.clone(),
            scopes: vec!["data:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: principal_id.clone(),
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
    .expect("create API key")
    .into_inner();

    let count_usages = |pool: sqlx::PgPool| async move {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*)::bigint FROM udb_authn.api_key_usages")
            .fetch_one(&pool)
            .await
            .unwrap_or(0)
    };
    let before = count_usages(pool.clone()).await;

    let valid = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key.clone(),
            required_scope: "data:read".to_string(),
            endpoint: "/b1-test".to_string(),
            ..Default::default()
        }))
        .await
        .expect("validate must succeed independent of the detached usage write")
        .into_inner();
    assert!(
        valid.valid,
        "ValidateApiKey returned invalid for a good key"
    );

    // The usage write is detached; poll until it lands (proves it persists and
    // is non-fatal — the response already returned).
    let mut after = before;
    for _ in 0..50 {
        after = count_usages(pool.clone()).await;
        if after > before {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        after > before,
        "the detached ValidateApiKey usage write must persist a row (before={before}, after={after})"
    );
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_admin_lifecycle -- --ignored --nocapture"]
async fn live_postgres_apikey_admin_lifecycle() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, _) = create_service_account_with_grant(
        &authn,
        "apikey_admin",
        "CorrectHorse1!",
        &["data:read", "data:write"],
    )
    .await;
    let owner_id = owner.user_id;

    let created = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "admin-live-key".to_string(),
            owner_type: apikey_entity_pb::ApiKeyOwnerType::ServiceAccount as i32,
            owner_id: owner_id.clone(),
            scopes: vec!["data:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: owner_id.clone(),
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
    .expect("create admin API key")
    .into_inner();
    let key_id = created.key.as_ref().expect("created key").key_id.clone();

    let missing_scope = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key.clone(),
            required_scope: "data:write".to_string(),
            ..Default::default()
        }))
        .await
        .expect("validate missing scope")
        .into_inner();
    assert!(!missing_scope.valid);

    // All admin operations run as the authenticated tenant-`acme` admin (the
    // validated claim the transport layer installs over the wire).
    let listed = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.list_api_keys(Request::new(apikey_pb::ListApiKeysRequest {
            owner_id: owner_id.clone(),
            status: apikey_entity_pb::ApiKeyStatus::Active as i32,
            ..Default::default()
        })),
    )
    .await
    .expect("list active API keys")
    .into_inner();
    assert_eq!(listed.keys.len(), 1);
    assert_eq!(listed.keys[0].key_id, key_id);

    let updated = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.update_api_key(Request::new(apikey_pb::UpdateApiKeyRequest {
            key_id: key_id.clone(),
            scopes: vec!["data:read".to_string(), "data:write".to_string()],
            ..Default::default()
        })),
    )
    .await
    .expect("update API key scopes")
    .into_inner()
    .key
    .expect("updated key");
    assert!(updated.scopes_json.contains("data:write"));

    let write_ok = svc
        .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
            plain_key: created.plain_key,
            required_scope: "data:write".to_string(),
            ..Default::default()
        }))
        .await
        .expect("validate updated scope")
        .into_inner();
    assert!(write_ok.valid);
    assert_eq!(write_ok.owner_id, owner_id);

    let got = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.get_api_key(Request::new(apikey_pb::GetApiKeyRequest { key_id })),
    )
    .await
    .expect("get API key")
    .into_inner()
    .key
    .expect("got key");
    assert_eq!(got.owner_id, owner_id);

    cleanup_native_auth_db(&pool).await;
}

/// §1 read-after-write (13.7.1.3): the `key_id` `CreateApiKey` returns is
/// IMMEDIATELY gettable by `GetApiKey` on the SAME served path with the SAME
/// validated claim context a client carries (the tenant-`acme` admin the transport
/// layer installs from the bearer token). Reverting the create/get guarantee fails.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_read_after_write -- --ignored --nocapture"]
async fn live_postgres_apikey_read_after_write() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, _) =
        create_service_account_with_grant(&authn, "apikey_ryw", "CorrectHorse1!", &["data:read"])
            .await;
    let owner_id = owner.user_id;

    let created = scope_claim_context_for_test(
        test_claim_context(&owner_id, "acme", "billing", &[], &[]),
        svc.create_api_key(Request::new(apikey_pb::CreateApiKeyRequest {
            name: "ryw-key".to_string(),
            owner_id: owner_id.clone(),
            scopes: vec!["data:read".to_string()],
            context: Some(common_pb::RequestContext {
                principal_id: owner_id.clone(),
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
    .expect("create_api_key")
    .into_inner();
    let key_id = created.key.expect("created key").key_id;

    // CreateApiKey → GetApiKey, run as the same validated tenant-`acme` admin claim.
    assert_create_then_get("CreateApiKey→GetApiKey", &key_id, |id| {
        let svc = &svc;
        let owner_id = owner_id.clone();
        async move {
            let got = scope_claim_context_for_test(
                test_claim_context(&owner_id, "acme", "billing", &[], &[]),
                svc.get_api_key(Request::new(apikey_pb::GetApiKeyRequest {
                    key_id: id.clone(),
                })),
            )
            .await?
            .into_inner()
            .key;
            Ok(got.is_some_and(|k| k.key_id == id))
        }
    })
    .await;

    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_usage_stats_contract -- --ignored --nocapture"]
async fn live_postgres_apikey_usage_stats_contract() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let svc = api_key_service(pool.clone());

    let stats = svc
        .get_api_key_usage_stats(Request::new(apikey_pb::GetApiKeyUsageStatsRequest {
            key_id: Uuid::new_v4().to_string(),
            ..Default::default()
        }))
        .await
        .expect("usage stats endpoint reads the live Postgres usage table")
        .into_inner();
    assert_eq!(stats.total_requests, 0);
    assert!(stats.stats.is_empty());

    cleanup_native_auth_db(&pool).await;
}

/// Rotation with an overlap: the old key works inside it and is refused after
/// it, and revoking ends it at once inside it. The new key is unaffected.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_apikey_rotation_overlap -- --ignored"]
async fn live_postgres_apikey_rotation_overlap() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let svc = api_key_service(pool.clone());
    let (owner, _) = create_service_account_with_grant(
        &authn,
        "apikey_overlap",
        "CorrectHorse1!",
        &["data:read"],
    )
    .await;
    let owner_id = owner.user_id;
    let caller = || test_claim_context(&owner_id, "acme", "billing", &[], &[]);
    let create = |name: &str| {
        let request = apikey_pb::CreateApiKeyRequest {
            owner_id: owner_id.clone(),
            name: name.into(),
            scopes: vec!["data:read".into()],
            context: Some(common_pb::RequestContext {
                principal_id: owner_id.clone(),
                tenant: Some(common_pb::TenantContext {
                    tenant_id: "acme".into(),
                    project_id: "billing".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        scope_claim_context_for_test(caller(), svc.create_api_key(Request::new(request)))
    };
    let rotate = |key_id: String, overlap_seconds: i64| {
        scope_claim_context_for_test(
            caller(),
            svc.rotate_api_key(Request::new(apikey_pb::RotateApiKeyRequest {
                key_id,
                overlap_seconds,
                ..Default::default()
            })),
        )
    };
    let svc_ref = &svc;
    let valid = move |plain_key: String| async move {
        svc_ref
            .validate_api_key(Request::new(apikey_pb::ValidateApiKeyRequest {
                plain_key,
                ..Default::default()
            }))
            .await
            .expect("validate")
            .into_inner()
            .valid
    };

    let first = create("overlap").await.expect("create").into_inner();
    let old = first.key.expect("key");
    let rotated = rotate(old.key_id.clone(), 3)
        .await
        .expect("rotate")
        .into_inner();
    assert!(rotated.previous_key_expires_at.is_some());
    assert!(
        valid(first.plain_key.clone()).await,
        "old key inside the overlap"
    );
    assert!(valid(rotated.plain_key.clone()).await);
    assert_eq!(
        rotate(old.key_id.clone(), 3)
            .await
            .expect_err("a rotated key is not rotated again")
            .code(),
        tonic::Code::FailedPrecondition
    );
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert!(!valid(first.plain_key).await, "old key after the overlap");
    assert!(
        valid(rotated.plain_key).await,
        "the successor keeps working"
    );

    let second = create("overlap-revoked")
        .await
        .expect("create")
        .into_inner();
    let old = second.key.expect("key");
    rotate(old.key_id.clone(), 600).await.expect("rotate");
    assert!(valid(second.plain_key.clone()).await);
    scope_claim_context_for_test(
        caller(),
        svc.revoke_api_key(Request::new(apikey_pb::RevokeApiKeyRequest {
            key_id: old.key_id,
            revoke_reason: "live_test".into(),
            ..Default::default()
        })),
    )
    .await
    .expect("revoke inside the overlap");
    assert!(
        !valid(second.plain_key).await,
        "revoke ends the old key at once"
    );
    cleanup_native_auth_db(&pool).await;
}
