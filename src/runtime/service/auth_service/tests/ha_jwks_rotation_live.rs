//! #28 (Tier 5) — signing-key compromise / JWKS rotation propagation across nodes.
//!
//! Completes the multi-node HA matrix (the 5th scenario from `urgent_fix.md` #28 /
//! `docs/auth-ha-test-plan.md`) alongside `ha_convergence_live` (HA-1/HA-2 session
//! + logout-all) and `ha_multinode_live` (authz-revision, policy-bundle,
//! policy-distribution ACK/NACK/rollback, apikey revocation, refresh-replay race,
//! CDC idempotency, native-service matrix).
//!
//! Topology, exactly as the rest of the suite: two independent `AuthnServiceImpl`
//! instances (`node1`/`node2`) share ONE live Postgres signing-key registry. JWKS
//! is served from ACTIVE+VERIFYING registry rows read FRESH per request
//! (`jwks_document` → `jwks_registry_keys`), so a key rotated-in or compromised on
//! one node must appear / disappear in the OTHER node's JWKS within the same
//! request — there is no per-node JWKS cache to lag.
//!
//! Run: UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_ha_signing_key_jwks_rotation -- --ignored --nocapture

use super::super::AuthnServiceImpl;
use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::authn::signing_keys as skd;
use crate::runtime::native_catalog::native_model;
use tonic::Request;

/// Valid RS256 public PEM so `rsa_jwk_value_from_pem` parses each registry key
/// into a real JWK (the same fixture key the JWT-keyed service uses).
const TEST_RSA_PUBLIC_PEM: &str = include_str!("../../../testdata/jwt_rs256_public.pem");

fn signing_key_model() -> crate::runtime::native_catalog::NativeModel {
    native_model(
        "udb.core.authn.entity.v1.SigningKey",
        &[
            "key_id",
            "tenant_id",
            "algorithm",
            "public_material",
            "encrypted_private_material",
            "state",
            "not_before",
            "not_after",
            "created_by",
        ],
    )
}

/// Insert (or re-state) a registry signing key directly in the shared store —
/// stands in for an operator rotation / the signing-key registry write path that
/// any node performs against the same durable table.
async fn upsert_signing_key(pool: &sqlx::PgPool, kid: &str, state: &str) {
    upsert_signing_key_material(pool, kid, state, TEST_RSA_PUBLIC_PEM).await;
}

async fn upsert_signing_key_material(pool: &sqlx::PgPool, kid: &str, state: &str, public: &str) {
    let m = signing_key_model();
    let sql = format!(
        "INSERT INTO {rel} ({kid}, {tenant}, {alg}, {pubm}, {privm}, {state}, {by}) \
         VALUES ($1, '', $2, $3, 'sealed-test', $4, 'ha-jwks-test') \
         ON CONFLICT ({kid}) DO UPDATE SET {state} = EXCLUDED.{state}",
        rel = m.relation,
        kid = m.q("key_id"),
        tenant = m.q("tenant_id"),
        alg = m.q("algorithm"),
        pubm = m.q("public_material"),
        privm = m.q("encrypted_private_material"),
        state = m.q("state"),
        by = m.q("created_by"),
    );
    sqlx::query(&sql)
        .bind(kid)
        .bind(skd::DEFAULT_SIGNING_ALGORITHM)
        .bind(public)
        .bind(state)
        .execute(pool)
        .await
        .expect("upsert signing key");
}

/// Transition an existing registry key to a new state (e.g. compromise).
async fn set_state(pool: &sqlx::PgPool, kid: &str, state: &str) {
    let m = signing_key_model();
    let sql = format!(
        "UPDATE {rel} SET {state} = $2 WHERE {kid} = $1",
        rel = m.relation,
        state = m.q("state"),
        kid = m.q("key_id"),
    );
    sqlx::query(&sql)
        .bind(kid)
        .bind(state)
        .execute(pool)
        .await
        .expect("update signing key state");
}

/// The `kid`s a node currently publishes in its JWKS document.
async fn published_kids(node: &AuthnServiceImpl) -> Vec<String> {
    let resp = node
        .get_jwks(Request::new(authn_pb::GetJwksRequest { context: None }))
        .await
        .expect("get_jwks")
        .into_inner();
    let doc: serde_json::Value =
        serde_json::from_str(&resp.jwks_json).expect("jwks_json is valid JSON");
    doc["keys"]
        .as_array()
        .map(|keys| {
            keys.iter()
                .filter_map(|k| k["kid"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// HA-7: signing-key rotation + compromise propagate across nodes via the durable
/// JWKS registry. `node1` rotates in an ACTIVE key (plus a VERIFYING overlap key);
/// `node2` — which performed neither write — publishes BOTH in its JWKS. When
/// `node1` then compromises the ACTIVE key, `node2` immediately stops publishing
/// it (compromised/retired keys are excluded) while the VERIFYING key remains,
/// proving JWKS is a fresh durable read with no per-node cache to lag.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_ha_signing_key_jwks_rotation -- --ignored --nocapture"]
async fn live_postgres_ha_signing_key_jwks_rotation() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;

    // Two "nodes": independent service instances over one shared Postgres store.
    let node1 = authn_service_with_jwt(pool.clone());
    let node2 = authn_service_with_jwt(pool.clone());

    // node1 rotates in a new ACTIVE key and keeps the previous one VERIFYING
    // (the rotation overlap window where both must verify).
    upsert_signing_key(&pool, "ha-key-active", skd::STATE_ACTIVE).await;
    upsert_signing_key(&pool, "ha-key-verifying", skd::STATE_VERIFYING).await;
    let _ = &node1; // node1 is the writer's vantage point; the assertions read node2.

    // node2 (which wrote neither) publishes BOTH — JWKS is read fresh from the
    // shared registry, so the rotation converged with no propagation gap.
    let kids = published_kids(&node2).await;
    assert!(
        kids.contains(&"ha-key-active".to_string()),
        "rotated-in ACTIVE key must appear in node2 JWKS: {kids:?}"
    );
    assert!(
        kids.contains(&"ha-key-verifying".to_string()),
        "VERIFYING overlap key must appear in node2 JWKS: {kids:?}"
    );

    // node1 compromises the ACTIVE key (durable registry mutation, as
    // `emergency_revoke` / `compromise_signing_key` would).
    set_state(&pool, "ha-key-active", skd::STATE_COMPROMISED).await;

    // node2 immediately stops publishing the compromised key; the VERIFYING key
    // (still publishable) remains. No per-node JWKS cache lag.
    let kids_after = published_kids(&node2).await;
    assert!(
        !kids_after.contains(&"ha-key-active".to_string()),
        "compromised key must vanish from node2 JWKS within the request: {kids_after:?}"
    );
    assert!(
        kids_after.contains(&"ha-key-verifying".to_string()),
        "non-compromised VERIFYING key must still be published: {kids_after:?}"
    );

    cleanup_native_auth_db(&pool).await;
}

/// Restores the process-global signing-key snapshot other tests rely on.
struct SnapshotRestore(crate::runtime::security::SigningKeyRegistrySnapshot);

impl Drop for SnapshotRestore {
    fn drop(&mut self) {
        crate::runtime::security::install_signing_key_registry_snapshot(self.0.clone());
    }
}

async fn token_is_valid(node: &AuthnServiceImpl, token: &str) -> bool {
    node.validate_token(Request::new(authn_pb::ValidateTokenRequest {
        token: token.to_string(),
        token_type: authn_entity_pb::TokenType::JwtAccess as i32,
        ..Default::default()
    }))
    .await
    .is_ok_and(|response| response.into_inner().valid)
}

/// `EmergencyRevoke{signing_key_id}` on a single-key deployment: the registry key
/// IS the env key. The running broker must stop verifying, signing with and
/// publishing it at once (it kept doing all three until a restart, because the
/// cached registry was never refreshed and the env fallback is the same key), and
/// the key event, which has no tenant, must reach CDC rather than the DLQ.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_emergency_revoke_retires_the_running_signing_key -- --ignored --nocapture"]
async fn live_postgres_emergency_revoke_retires_the_running_signing_key() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let _restore = SnapshotRestore(crate::runtime::security::signing_key_registry_snapshot());
    crate::runtime::security::install_signing_key_registry_snapshot(Default::default());

    let node = authn_service_with_jwt(pool.clone());
    let kid = crate::runtime::security::UDB_RS256_KID;
    upsert_signing_key(&pool, kid, skd::STATE_ACTIVE).await;
    node.refresh_signing_key_cache(None)
        .await
        .expect("publish the registry");

    let user = create_verified_user(&node, "revokedkey", "CorrectHorse1!").await;
    let login = || {
        Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: "CorrectHorse1!".to_string(),
            tenant_hint: "acme".to_string(),
            ..Default::default()
        })
    };
    let token = node
        .login(login())
        .await
        .expect("login")
        .into_inner()
        .access_token;
    assert!(
        token_is_valid(&node, &token).await,
        "a fresh token verifies"
    );

    let revoked = node
        .emergency_revoke(Request::new(authn_pb::EmergencyRevokeRequest {
            signing_key_id: kid.to_string(),
            reason: "key leaked".to_string(),
            ..Default::default()
        }))
        .await
        .expect("emergency revoke")
        .into_inner();
    assert_eq!(revoked.keys_compromised, 1);

    assert!(
        !token_is_valid(&node, &token).await,
        "a token signed with the compromised key must stop verifying without a restart"
    );
    assert!(
        node.usable_signing_key_gate().is_err(),
        "a broker left with only this key must refuse to start"
    );
    assert!(
        !published_kids(&node).await.contains(&kid.to_string()),
        "the compromised env key must not be republished by the JWKS fallback"
    );
    let after = node.login(login()).await;
    assert!(
        after.map_or(true, |response| response
            .into_inner()
            .access_token
            .is_empty()),
        "nothing may be signed with the compromised key"
    );
    // Another broker node learns it from the registry.
    crate::runtime::security::install_signing_key_registry_snapshot(Default::default());
    assert!(
        token_is_valid(&node, &token).await,
        "(a node that has not refreshed yet)"
    );
    node.refresh_signing_key_cache(None)
        .await
        .expect("periodic refresh");
    assert!(
        !token_is_valid(&node, &token).await,
        "the refresh must carry the compromise to every node"
    );

    cleanup_native_auth_db(&pool).await;
}

/// A deployment that replaced its key files after an emergency revoke: the registry
/// holds only the OLD key, COMPROMISED, and the files hold a NEW key that signs under
/// the same static `kid`. The refusal is by key material, so the new key keeps
/// signing, verifying and starting, and only the old key's tokens are refused.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_compromised_key_does_not_refuse_its_replacement_under_the_same_kid -- --ignored --nocapture"]
async fn live_postgres_compromised_key_does_not_refuse_its_replacement_under_the_same_kid() {
    use rsa::pkcs8::{EncodePrivateKey as _, EncodePublicKey as _, LineEnding};

    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let _restore = SnapshotRestore(crate::runtime::security::signing_key_registry_snapshot());
    crate::runtime::security::install_signing_key_registry_snapshot(Default::default());
    let kid = crate::runtime::security::UDB_RS256_KID;

    let old = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("old key");
    let old_public = old
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .expect("old public PEM");
    let node = authn_service_with_jwt(pool.clone());
    let user = create_verified_user(&node, "replacedkey", "CorrectHorse1!").await;
    let old_token = crate::runtime::security::sign_access_token(
        &crate::runtime::security::SecurityConfig {
            jwt_private_key: Some(
                old.to_pkcs8_pem(LineEnding::LF)
                    .expect("old private PEM")
                    .to_string(),
            ),
            jwt_public_key: Some(old_public.clone()),
            ..Default::default()
        },
        &user.user_id,
        "acme",
        "billing",
        &[],
        &[],
        "",
        "",
        "pwd",
        0,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .expect("sign with the old key")
    .expect("old key configured")
    .0;

    upsert_signing_key_material(&pool, kid, skd::STATE_COMPROMISED, &old_public).await;
    let login = async || {
        node.login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: "CorrectHorse1!".to_string(),
            tenant_hint: "acme".to_string(),
            ..Default::default()
        }))
        .await
        .expect("sign-in works with the replacement key")
        .into_inner()
        .access_token
    };
    // Issued before the upgrade, when nothing had read the COMPROMISED row.
    let before = login().await;
    node.refresh_signing_key_cache(None)
        .await
        .expect("startup refresh");
    node.usable_signing_key_gate()
        .expect("a usable replacement key starts");

    assert!(
        token_is_valid(&node, &before).await,
        "tokens already signed by the replacement key keep verifying"
    );
    let after = login().await;
    assert!(!after.is_empty() && token_is_valid(&node, &after).await);
    assert!(
        !token_is_valid(&node, &old_token).await,
        "a token signed by the compromised key is refused, same kid or not"
    );
    assert_eq!(
        published_kids(&node).await,
        vec![kid.to_string()],
        "JWKS publishes the replacement key"
    );

    cleanup_native_auth_db(&pool).await;
}

/// A planned rotation, starting from a broker that signs with its key file: the new
/// key signs only once every broker can verify it, the file's key verifies through
/// the grace period and is refused after `retire`, all without a restart.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_signing_key_rotates_with_grace_and_retires -- --ignored --nocapture"]
async fn live_postgres_signing_key_rotates_with_grace_and_retires() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let _restore = SnapshotRestore(crate::runtime::security::signing_key_registry_snapshot());
    crate::runtime::security::install_signing_key_registry_snapshot(Default::default());
    let runtime = keyed_live_runtime().await;
    let node = authn_service_with_jwt(pool.clone()).with_runtime(Some(runtime.clone()));
    let user = create_verified_user(&node, "rotatedkey", "CorrectHorse1!").await;
    let login = async || {
        node.login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: "CorrectHorse1!".to_string(),
            tenant_hint: "acme".to_string(),
            ..Default::default()
        }))
        .await
        .expect("login")
        .into_inner()
        .access_token
    };
    let kid_of = |token: &str| {
        jsonwebtoken::decode_header(token)
            .expect("header")
            .kid
            .unwrap_or_default()
    };
    let refresh = async || {
        node.refresh_signing_key_cache(Some(runtime.as_ref()))
            .await
            .expect("periodic refresh")
    };
    let m = signing_key_model();
    // Let time pass: move every key's dates back.
    let age = async |secs: i64| {
        sqlx::query(&format!(
            "UPDATE {rel} SET {nb} = {nb} - make_interval(secs => $1::DOUBLE PRECISION), \
                    {na} = {na} - make_interval(secs => $1::DOUBLE PRECISION)",
            rel = m.relation,
            nb = m.q("not_before"),
            na = m.q("not_after"),
        ))
        .bind(secs)
        .execute(&pool)
        .await
        .expect("age keys");
    };

    let file_token = login().await;
    let rotated = node
        .rotate_signing_key(3600, "cli:test", "yearly rotation")
        .await
        .expect("rotate");
    let first = rotated["key_id"].as_str().expect("key id").to_string();
    let file_key = rotated["replaced_key_ids"][0]
        .as_str()
        .expect("the key file's key is recorded")
        .to_string();
    refresh().await;
    let during = login().await;
    assert_eq!(
        kid_of(&during),
        crate::runtime::security::UDB_RS256_KID,
        "the new key waits until every broker can verify it"
    );
    let published = published_kids(&node).await;
    assert!(
        published.contains(&first)
            && published.contains(&crate::runtime::security::UDB_RS256_KID.to_string()),
        "both are published: {published:?}"
    );
    assert!(
        node.rotate_signing_key(0, "cli:test", "again")
            .await
            .is_err()
            && node
                .retire_signing_key(&file_key, "cli:test", "early")
                .await
                .is_err(),
        "nothing else changes while the rotation takes effect"
    );

    age(11).await;
    refresh().await;
    let after = login().await;
    assert_eq!(kid_of(&after), first);
    for token in [&file_token, &during, &after] {
        assert!(
            token_is_valid(&node, token).await,
            "valid during the grace period"
        );
    }
    let listed = node.list_signing_keys().await.expect("list");
    let text = listed.to_string();
    assert!(
        !text.contains("PRIVATE") && !text.contains("udb-aead"),
        "{text}"
    );
    assert!(
        listed["keys"]
            .as_array()
            .expect("keys")
            .iter()
            .any(|key| key["key_id"] == first.as_str() && key["signs"] == true),
        "{text}"
    );

    assert!(
        node.retire_signing_key(&first, "cli:test", "wrong key")
            .await
            .is_err(),
        "the ACTIVE key cannot be retired"
    );
    node.retire_signing_key(&file_key, "cli:test", "done")
        .await
        .expect("retire the replaced key");
    refresh().await;
    assert!(
        !token_is_valid(&node, &file_token).await && !token_is_valid(&node, &during).await,
        "the retired key's tokens are refused, though its file is still configured"
    );
    assert!(token_is_valid(&node, &after).await);
    assert_eq!(published_kids(&node).await, vec![first.clone()]);

    // A second rotation whose grace period simply runs out.
    let second = node
        .rotate_signing_key(60, "cli:test", "second")
        .await
        .expect("rotate again")["key_id"]
        .as_str()
        .expect("key id")
        .to_string();
    refresh().await;
    assert_eq!(
        kid_of(&login().await),
        first,
        "the replaced key signs until then"
    );
    age(71).await;
    refresh().await;
    let last = login().await;
    assert_eq!(kid_of(&last), second);
    assert!(token_is_valid(&node, &last).await);
    assert!(
        !token_is_valid(&node, &after).await,
        "a replaced key stops verifying when its grace period ends"
    );

    cleanup_native_auth_db(&pool).await;
}
