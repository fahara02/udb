//! Live Postgres acceptance for cross-tenant service tokens: a target-tenant
//! admin approves a service account homed in another tenant
//! (ServiceAccountTenantMembership); the account exchanges its home bearer for
//! a short-lived target-tenant token that is re-validated on every use.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, enforce_body_tenant_matches_claim, scope_claim_context_for_test,
    test_claim_context,
};
use std::sync::Arc;
use tonic::Request;
use uuid::Uuid;

const PASSWORD: &str = "CorrectHorse1!";
const OUTBOX_RELATION: &str = "udb_system.outbox_events";

fn decode_policy_id(status: &tonic::Status) -> String {
    let raw = status
        .metadata()
        .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
        .expect("error-detail trailer present")
        .to_bytes()
        .expect("trailer decodes to bytes");
    crate::runtime::executor_utils::decode_error_detail_from_raw(&raw).policy_decision_id
}

async fn validate(
    authn: &super::super::AuthnServiceImpl,
    token: &str,
) -> authn_pb::ValidateTokenResponse {
    authn
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: token.to_string(),
            token_type: authn_entity_pb::TokenType::JwtAccess as i32,
        }))
        .await
        .expect("validate token")
        .into_inner()
}

fn membership_request(
    target: &str,
    user_id: &str,
) -> Request<authn_pb::CreateServiceAccountTenantMembershipRequest> {
    let expires = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs() as i64
        + 3_600;
    Request::new(authn_pb::CreateServiceAccountTenantMembershipRequest {
        every_tenant: false,
        target_tenant_id: target.to_string(),
        user_id: user_id.to_string(),
        home_tenant_id: "acme".to_string(),
        target_project_id: "clinic".to_string(),
        approved_scopes: vec!["udb:read".to_string()],
        reason: "live exchange test".to_string(),
        expires_at: Some(prost_types::Timestamp {
            seconds: expires,
            nanos: 0,
        }),
        replace_active: false,
    })
}

fn exchange_request(target: &str) -> Request<authn_pb::ExchangeServiceTokenForTenantRequest> {
    Request::new(authn_pb::ExchangeServiceTokenForTenantRequest {
        target_tenant_id: target.to_string(),
        target_project_id: "clinic".to_string(),
        requested_scopes: Vec::new(),
    })
}

/// The tenants (`payload.tenant_id`) an outbox topic was published in for one
/// membership.
async fn event_tenants(pool: &sqlx::PgPool, topic: &str, membership_id: &str) -> Vec<String> {
    let mut tenants: Vec<String> = sqlx::query_scalar(
        "SELECT payload->>'tenant_id' FROM udb_system.outbox_events \
         WHERE topic = $1 AND payload->'payload'->>'membership_id' = $2",
    )
    .bind(topic)
    .bind(membership_id)
    .fetch_all(pool)
    .await
    .expect("read membership events");
    tenants.sort();
    tenants.dedup();
    tenants
}

/// A gateway serves several tenants: it reads its home tenant's sign-in policy with its home
/// bearer, and another tenant's with a token exchanged for that tenant, before anyone signs in.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_a_service_account_reads_a_tenant_auth_policy -- --ignored --nocapture"]
async fn live_postgres_a_service_account_reads_a_tenant_auth_policy() {
    const SCOPE: &str = "udb:authn:read-auth-policy";
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let authn = authn_service_with_jwt(pool.clone()).with_event_sink(Arc::new(
        super::super::events::OutboxAuthEventSink::new(pool.clone(), OUTBOX_RELATION),
    ));
    let (account, grant) = create_service_account_with_grant(
        &authn,
        "policy_reader",
        PASSWORD,
        &[SCOPE, "udb:authn:exchange-tenant-token"],
    )
    .await;
    let target = Uuid::new_v4().to_string();
    let third = Uuid::new_v4().to_string();
    let login = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: account.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "policy-reader-live".to_string(),
            ..Default::default()
        }))
        .await
        .expect("service-account login")
        .into_inner();
    let home = validate(&authn, &login.access_token).await;
    assert!(home.valid);
    let context_of =
        |bearer: &authn_pb::ValidateTokenResponse, method: &str| VerifiedClaimContext {
            subject: bearer.user_id.clone(),
            service_identity: grant.service_identity.clone(),
            tenant_id: bearer.tenant_id.clone(),
            project_id: bearer.project_id.clone(),
            scopes: bearer.scopes.clone(),
            roles: bearer.roles.clone(),
            // CREDENTIAL_TYPE_SERVICE_ACCOUNT
            credential_type: 4,
            credential_id: bearer.token_id.clone(),
            auth_method: method.to_string(),
            authenticated: true,
        };
    let read = |context: VerifiedClaimContext, tenant: String| {
        scope_claim_context_for_test(
            context,
            authn.get_tenant_auth_policy(Request::new(authn_pb::GetTenantAuthPolicyRequest {
                tenant_id: tenant,
                ..Default::default()
            })),
        )
    };

    let home_context = context_of(&home, "pwd");
    for _ in 0..3 {
        let own = read(home_context.clone(), home.tenant_id.clone())
            .await
            .expect("the home bearer reads its own tenant")
            .into_inner();
        assert!(own.policy.is_some());
    }
    assert!(
        read(home_context.clone(), target.clone()).await.is_err(),
        "the home bearer does not read another tenant"
    );

    let target_admin = test_claim_context(
        "target-admin",
        &target,
        "",
        &["udb:authn:manage-grants", SCOPE],
        &[],
    );
    let mut membership = membership_request(&target, &account.user_id);
    membership.get_mut().approved_scopes = vec![SCOPE.to_string()];
    scope_claim_context_for_test(
        target_admin,
        authn.create_service_account_tenant_membership(membership),
    )
    .await
    .expect("the target tenant approves the scope");
    let exchanged = scope_claim_context_for_test(
        home_context,
        authn.exchange_service_token_for_tenant(exchange_request(&target)),
    )
    .await
    .expect("exchange for the target tenant")
    .into_inner();
    assert_eq!(exchanged.scopes, vec![SCOPE]);
    let in_target = validate(&authn, &exchanged.access_token).await;
    assert!(in_target.valid);
    let target_context = context_of(&in_target, "membership_exchange");
    for _ in 0..3 {
        let policy = read(target_context.clone(), target.clone())
            .await
            .expect("the exchanged token reads the target tenant")
            .into_inner();
        assert!(policy.is_default, "the target tenant wrote no policy");
    }
    assert!(
        read(target_context.clone(), third).await.is_err(),
        "the exchanged token does not read a third tenant"
    );
    assert!(
        read(target_context, home.tenant_id.clone()).await.is_err(),
        "the exchanged token does not read the home tenant"
    );
}

#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_service_tenant_token_exchange -- --ignored --nocapture"]
async fn live_postgres_service_tenant_token_exchange() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let authn = authn_service_with_jwt(pool.clone()).with_event_sink(Arc::new(
        super::super::events::OutboxAuthEventSink::new(pool.clone(), OUTBOX_RELATION),
    ));
    let (account, grant) = create_service_account_with_grant(
        &authn,
        "tenant_exchange",
        PASSWORD,
        &["udb:read", "udb:authn:exchange-tenant-token"],
    )
    .await;
    let target = Uuid::new_v4().to_string();
    let third = Uuid::new_v4().to_string();

    // The service account's HOME bearer (tenant acme), as the transport would
    // install it for the exchange call.
    let login = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: account.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "tenant-exchange-live".to_string(),
            ..Default::default()
        }))
        .await
        .expect("service-account login")
        .into_inner();
    let home_bearer = validate(&authn, &login.access_token).await;
    assert!(home_bearer.valid);
    let home_ctx = VerifiedClaimContext {
        subject: home_bearer.user_id.clone(),
        service_identity: grant.service_identity.clone(),
        tenant_id: home_bearer.tenant_id.clone(),
        project_id: home_bearer.project_id.clone(),
        scopes: home_bearer.scopes.clone(),
        roles: home_bearer.roles.clone(),
        // CREDENTIAL_TYPE_SERVICE_ACCOUNT
        credential_type: 4,
        credential_id: home_bearer.token_id.clone(),
        auth_method: "pwd".to_string(),
        authenticated: true,
    };

    // A service account learns the tenants it can reach from its own memberships.
    let own = async |ctx: VerifiedClaimContext| {
        scope_claim_context_for_test(
            ctx,
            authn.list_own_tenant_memberships(Request::new(
                authn_pb::ListOwnTenantMembershipsRequest::default(),
            )),
        )
        .await
    };
    assert!(
        own(home_ctx.clone())
            .await
            .expect("list own memberships")
            .into_inner()
            .memberships
            .is_empty(),
        "no membership approved yet"
    );

    // No membership yet: refused.
    let denied = scope_claim_context_for_test(
        home_ctx.clone(),
        authn.exchange_service_token_for_tenant(exchange_request(&target)),
    )
    .await
    .expect_err("no membership, no target-tenant token");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        decode_policy_id(&denied),
        "service_tenant_membership_required"
    );

    // The home tenant's admin cannot approve its account into another tenant.
    let home_admin =
        test_claim_context("home-admin", "acme", "", &["udb:authn:manage-grants"], &[]);
    let refused = scope_claim_context_for_test(
        home_admin,
        authn.create_service_account_tenant_membership(membership_request(
            &target,
            &account.user_id,
        )),
    )
    .await
    .expect_err("a home-tenant admin alone cannot create a membership");
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);

    // The target tenant's admin approves it.
    let target_admin = test_claim_context(
        "target-admin",
        &target,
        "",
        &[
            "udb:authn:manage-grants",
            "udb:authn:read-grants",
            "udb:read",
        ],
        &[],
    );
    let membership = scope_claim_context_for_test(
        target_admin.clone(),
        authn.create_service_account_tenant_membership(membership_request(
            &target,
            &account.user_id,
        )),
    )
    .await
    .expect("target-tenant admin approves the membership")
    .into_inner()
    .membership
    .expect("membership");
    assert_eq!(membership.status, "ACTIVE");
    assert_eq!(membership.home_tenant_id, "acme");
    let listed = scope_claim_context_for_test(
        target_admin.clone(),
        authn.list_service_account_tenant_memberships(Request::new(
            authn_pb::ListServiceAccountTenantMembershipsRequest {
                target_tenant_id: target.clone(),
                ..Default::default()
            },
        )),
    )
    .await
    .expect("list target memberships")
    .into_inner();
    assert!(
        listed
            .memberships
            .iter()
            .any(|listed| listed.membership_id == membership.membership_id)
    );

    // The account now sees the tenant it was approved into, each time it asks.
    for _ in 0..3 {
        let mine = own(home_ctx.clone())
            .await
            .expect("list own memberships")
            .into_inner()
            .memberships;
        assert_eq!(mine.len(), 1, "{mine:?}");
        assert_eq!(mine[0].membership_id, membership.membership_id);
        assert_eq!(mine[0].target_tenant_id, target);
        assert_eq!(mine[0].home_tenant_id, "acme");
    }
    // A person's bearer is not a service account: refused, nothing listed.
    let person = own(test_claim_context(
        "someone",
        "acme",
        "",
        &["udb:authn:exchange-tenant-token"],
        &[],
    ))
    .await
    .expect_err("a person cannot list service-account memberships");
    assert_eq!(person.code(), tonic::Code::PermissionDenied);

    // Exchange: a target-tenant token pinned to the membership.
    let exchanged = scope_claim_context_for_test(
        home_ctx.clone(),
        authn.exchange_service_token_for_tenant(exchange_request(&target)),
    )
    .await
    .expect("exchange the home bearer")
    .into_inner();
    assert_eq!(exchanged.tenant_id, target);
    assert_eq!(exchanged.project_id, "clinic");
    assert_eq!(exchanged.scopes, vec!["udb:read"]);
    assert_eq!(exchanged.membership_id, membership.membership_id);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs() as i64;
    assert!(exchanged.expires_at_unix > now);
    assert!(exchanged.expires_at_unix <= now + 15 * 60 + 5);

    let in_target = validate(&authn, &exchanged.access_token).await;
    assert!(
        in_target.valid,
        "the exchanged token works in the target tenant"
    );
    assert_eq!(in_target.user_id, account.user_id);
    assert_eq!(in_target.tenant_id, target);
    assert_eq!(in_target.project_id, "clinic");
    assert_eq!(in_target.scopes, vec!["udb:read"]);
    assert!(in_target.token_id.starts_with("mbx_"));
    let claims = crate::runtime::security::validate_bearer_token(
        &crate::runtime::security::SecurityConfig {
            jwt_public_key: Some(
                include_str!("../../../testdata/jwt_rs256_public.pem").to_string(),
            ),
            ..Default::default()
        },
        &exchanged.access_token,
    )
    .expect("exchanged token verifies");
    assert_eq!(claims.home_tenant_id.as_deref(), Some("acme"));
    assert_eq!(
        claims.mbr.as_deref(),
        Some(format!("{}:1", membership.membership_id).as_str())
    );
    assert_eq!(
        claims.service_identity.as_deref(),
        Some(grant.service_identity.as_str())
    );

    // The token is bound to the target tenant: neither the home tenant nor a
    // third tenant accepts it, and the third tenant cannot be exchanged for.
    let token_ctx = VerifiedClaimContext {
        subject: in_target.user_id.clone(),
        service_identity: grant.service_identity.clone(),
        tenant_id: in_target.tenant_id.clone(),
        project_id: in_target.project_id.clone(),
        scopes: in_target.scopes.clone(),
        roles: in_target.roles.clone(),
        credential_type: 4,
        credential_id: in_target.token_id.clone(),
        auth_method: "membership_exchange".to_string(),
        authenticated: true,
    };
    // The guard is a no-op without an installed claim context (in-process
    // callers), so each check runs as the exchanged token's request would.
    let body_tenant_check = |tenant: String, project: &'static str| {
        let ctx = token_ctx.clone();
        scope_claim_context_for_test(token_ctx.clone(), async move {
            enforce_body_tenant_matches_claim(&ctx, &tenant, project)
        })
    };
    body_tenant_check(target.clone(), "clinic")
        .await
        .expect("the target tenant accepts the token");
    assert!(body_tenant_check("acme".to_string(), "").await.is_err());
    assert!(body_tenant_check(third.clone(), "").await.is_err());
    let third_denied = scope_claim_context_for_test(
        home_ctx.clone(),
        authn.exchange_service_token_for_tenant(exchange_request(&third)),
    )
    .await
    .expect_err("no membership in a third tenant");
    // Same words for every tenant, existing or not: only the ids differ.
    assert_eq!(
        third_denied.message(),
        denied.message().replace(&target, &third)
    );
    // An exchanged token never exchanges again.
    let chained = scope_claim_context_for_test(
        token_ctx.clone(),
        authn.exchange_service_token_for_tenant(exchange_request(&target)),
    )
    .await
    .expect_err("an exchanged token is not a home bearer");
    assert_eq!(chained.code(), tonic::Code::PermissionDenied);

    // Audited in BOTH tenants: the approval and the exchange.
    let mut both = vec!["acme".to_string(), target.clone()];
    both.sort();
    assert_eq!(
        event_tenants(
            &pool,
            super::super::memberships::TOPIC_MEMBERSHIP_CHANGED,
            &membership.membership_id
        )
        .await,
        both
    );
    assert_eq!(
        event_tenants(
            &pool,
            super::super::memberships::TOPIC_TENANT_TOKEN_EXCHANGED,
            &membership.membership_id
        )
        .await,
        both
    );

    // Revoking the membership kills the token already issued.
    let revoked = scope_claim_context_for_test(
        target_admin.clone(),
        authn.revoke_service_account_tenant_membership(Request::new(
            authn_pb::RevokeServiceAccountTenantMembershipRequest {
                every_tenant: false,
                target_tenant_id: target.clone(),
                membership_id: membership.membership_id.clone(),
                reason: "live revoke".to_string(),
            },
        )),
    )
    .await
    .expect("revoke membership")
    .into_inner();
    assert!(revoked.revoked);
    assert!(
        !validate(&authn, &exchanged.access_token).await.valid,
        "a revoked membership's token stops validating"
    );

    // A fresh approval, a fresh token — then revoking the HOME grant kills it.
    scope_claim_context_for_test(
        target_admin.clone(),
        authn.create_service_account_tenant_membership(membership_request(
            &target,
            &account.user_id,
        )),
    )
    .await
    .expect("re-approve after revoke");
    let second = scope_claim_context_for_test(
        home_ctx.clone(),
        authn.exchange_service_token_for_tenant(exchange_request(&target)),
    )
    .await
    .expect("exchange under the new membership")
    .into_inner();
    assert!(validate(&authn, &second.access_token).await.valid);
    authn
        .revoke_service_account_grant(Request::new(authn_pb::RevokeServiceAccountGrantRequest {
            tenant_id: "acme".to_string(),
            user_id: account.user_id.clone(),
            reason: "live revoke home grant".to_string(),
        }))
        .await
        .expect("revoke the home grant");
    assert!(
        !validate(&authn, &second.access_token).await.valid,
        "revoking the home grant kills the exchanged token"
    );

    cleanup_native_auth_db(&pool).await;
}

/// A parent tenant's admin manages service-account memberships in its DIRECT
/// child tenants (and so does a platform admin), with the approved scopes held
/// to the service's ACTIVE home grant; an unrelated tenant's admin, and the
/// parent's admin for a grandchild, stay refused.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_parent_tenant_admin_approves_child_memberships -- --ignored --nocapture"]
async fn live_postgres_parent_tenant_admin_approves_child_memberships() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let authn = authn_service_with_jwt(pool.clone()).with_event_sink(Arc::new(
        super::super::events::OutboxAuthEventSink::new(pool.clone(), OUTBOX_RELATION),
    ));
    let (account, _grant) = create_service_account_with_grant(
        &authn,
        "parent_child_membership",
        PASSWORD,
        &["udb:read", "udb:authn:exchange-tenant-token"],
    )
    .await;
    let parent = Uuid::new_v4().to_string();
    let child = Uuid::new_v4().to_string();
    let grandchild = Uuid::new_v4().to_string();
    let unrelated = Uuid::new_v4().to_string();
    for (tenant, parent_of) in [
        (&parent, None),
        (&child, Some(&parent)),
        (&grandchild, Some(&child)),
        (&unrelated, None),
    ] {
        sqlx::query(
            "INSERT INTO udb_tenant.tenants (tenant_id, code, name, type, status, parent_tenant_id) \
             VALUES ($1::UUID, $1, 'membership hierarchy', 'ORGANIZATION', 'ACTIVE', $2::UUID)",
        )
        .bind(tenant)
        .bind(parent_of)
        .execute(&pool)
        .await
        .expect("insert hierarchy tenant");
    }
    let admin_of = |tenant: &str, extra: &[&str]| {
        let mut scopes = vec!["udb:authn:manage-grants", "udb:authn:read-grants"];
        scopes.extend_from_slice(extra);
        test_claim_context("tenant-admin", tenant, "", &scopes, &[])
    };
    let create = |ctx: VerifiedClaimContext, target: String, scopes: Vec<String>| {
        let authn = &authn;
        let user_id = account.user_id.clone();
        async move {
            let mut request = membership_request(&target, &user_id);
            request.get_mut().approved_scopes = scopes;
            scope_claim_context_for_test(
                ctx,
                authn.create_service_account_tenant_membership(request),
            )
            .await
        }
    };
    let read = || vec!["udb:read".to_string()];

    // The parent's admin approves the service into its direct child.
    let approved = create(admin_of(&parent, &[]), child.clone(), read())
        .await
        .expect("a parent-tenant admin approves a membership in its child tenant")
        .into_inner()
        .membership
        .expect("membership");
    assert_eq!(approved.status, "ACTIVE");
    assert_eq!(approved.target_tenant_id, child);
    assert_eq!(
        event_tenants(
            &pool,
            super::super::memberships::TOPIC_MEMBERSHIP_CHANGED,
            &approved.membership_id
        )
        .await
        .len(),
        2,
        "the approval is audited in both the child and the home tenant"
    );

    // ...but never beyond what the service's home grant holds.
    let inflated = create(
        admin_of(&parent, &[]),
        child.clone(),
        vec!["udb:read".to_string(), "udb:write".to_string()],
    )
    .await
    .expect_err("a parent-tenant approval cannot exceed the home grant");
    assert_eq!(inflated.code(), tonic::Code::InvalidArgument);

    // The parent's admin lists and revokes in its child too.
    let listed = scope_claim_context_for_test(
        admin_of(&parent, &[]),
        authn.list_service_account_tenant_memberships(Request::new(
            authn_pb::ListServiceAccountTenantMembershipsRequest {
                target_tenant_id: child.clone(),
                ..Default::default()
            },
        )),
    )
    .await
    .expect("a parent-tenant admin lists its child's memberships")
    .into_inner();
    assert!(
        listed
            .memberships
            .iter()
            .any(|m| m.membership_id == approved.membership_id)
    );

    // Only the DIRECT parent: not a grandparent, not an unrelated tenant.
    for (ctx, target, why) in [
        (admin_of(&parent, &[]), grandchild.clone(), "a grandparent"),
        (
            admin_of(&unrelated, &[]),
            child.clone(),
            "an unrelated tenant",
        ),
        (
            admin_of(&child, &[]),
            parent.clone(),
            "a child, for its parent",
        ),
    ] {
        let refused = create(ctx, target, read()).await.expect_err(why);
        assert_eq!(refused.code(), tonic::Code::PermissionDenied, "{why}");
    }

    // A platform admin approves into any tenant, held to the home grant too.
    let platform = admin_of(&unrelated, &["udb:platform_admin"]);
    create(platform.clone(), grandchild.clone(), read())
        .await
        .expect("a platform admin approves a membership in any tenant");
    let platform_inflated = create(platform, grandchild.clone(), vec!["udb:write".to_string()])
        .await
        .expect_err("a platform approval cannot exceed the home grant");
    assert_eq!(platform_inflated.code(), tonic::Code::InvalidArgument);

    // A standing membership is not silently replaced...
    let standing = create(admin_of(&child, &["udb:read"]), child.clone(), read())
        .await
        .expect_err("a second approval without replace_active is refused");
    assert_eq!(standing.code(), tonic::Code::FailedPrecondition);

    // ...but replace_active supersedes it in one transaction. The target
    // tenant's own admin is not held to the home grant, only to the scopes it
    // holds itself.
    let replace = |ctx: VerifiedClaimContext, target: String, scopes: Vec<String>| {
        let authn = &authn;
        let user_id = account.user_id.clone();
        async move {
            let mut request = membership_request(&target, &user_id);
            request.get_mut().approved_scopes = scopes;
            request.get_mut().replace_active = true;
            scope_claim_context_for_test(
                ctx,
                authn.create_service_account_tenant_membership(request),
            )
            .await
        }
    };
    let beyond_own = replace(
        admin_of(&child, &["udb:read"]),
        child.clone(),
        vec!["udb:read".to_string(), "udb:write".to_string()],
    )
    .await
    .expect_err("a target-tenant admin approves only scopes it holds");
    assert_eq!(beyond_own.code(), tonic::Code::PermissionDenied);
    let replaced = replace(
        admin_of(&child, &["udb:read", "udb:write"]),
        child.clone(),
        vec!["udb:read".to_string(), "udb:write".to_string()],
    )
    .await
    .expect("the target tenant's own admin is not held to the home grant")
    .into_inner()
    .membership
    .expect("replacement membership");
    assert_ne!(replaced.membership_id, approved.membership_id);
    let previous_status: String = sqlx::query_scalar(
        "SELECT status FROM udb_authn.service_account_tenant_memberships WHERE membership_id = $1::UUID",
    )
    .bind(&approved.membership_id)
    .fetch_one(&pool)
    .await
    .expect("read the replaced membership");
    assert_eq!(previous_status, "REVOKED", "the replaced membership ends");

    cleanup_native_auth_db(&pool).await;
}

/// An account declared for every tenant reaches a tenant created afterwards,
/// with no further approval; only a platform admin can declare it.
#[tokio::test]
#[ignore = "requires live Postgres; run with UDB_LIVE_AUTH_TESTS=1 cargo test --lib live_postgres_a_new_tenant_gets_the_declared_service_account -- --ignored"]
async fn live_postgres_a_new_tenant_gets_the_declared_service_account() {
    use crate::proto::udb::core::tenant::services::v1 as tenant_pb;
    use crate::proto::udb::core::tenant::services::v1::tenant_service_server::TenantService;
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let authn = authn_service_with_jwt(pool.clone()).with_event_sink(Arc::new(
        super::super::events::OutboxAuthEventSink::new(pool.clone(), OUTBOX_RELATION),
    ));
    let (account, grant) = create_service_account_with_grant(
        &authn,
        "every_tenant",
        PASSWORD,
        &["udb:read", "udb:authn:exchange-tenant-token"],
    )
    .await;
    let login = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: account.email.clone(),
            password: PASSWORD.to_string(),
            device_name: "every-tenant-live".to_string(),
            ..Default::default()
        }))
        .await
        .expect("service-account login")
        .into_inner();
    let home = validate(&authn, &login.access_token).await;

    let declaration = || {
        let mut request = membership_request("", &account.user_id);
        request.get_mut().every_tenant = true;
        request
    };
    let tenant_admin =
        test_claim_context("acme-admin", "acme", "", &["udb:authn:manage-grants"], &[]);
    let refused = scope_claim_context_for_test(
        tenant_admin,
        authn.create_service_account_tenant_membership(declaration()),
    )
    .await
    .expect_err("a tenant admin cannot declare every tenant");
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    let platform = test_claim_context(
        "platform",
        "acme",
        "",
        &["udb:authn:manage-grants", "udb:platform_admin"],
        &[],
    );
    scope_claim_context_for_test(
        platform,
        authn.create_service_account_tenant_membership(declaration()),
    )
    .await
    .expect("a platform admin declares it");

    let tenants = crate::runtime::service::tenant_service::TenantServiceImpl::new()
        .with_postgres(Some(pool.clone()))
        .with_outbox(Some(OUTBOX_RELATION.to_string()));
    let created = tenants
        .create_tenant(Request::new(tenant_pb::CreateTenantRequest {
            code: format!("late-{}", Uuid::new_v4().simple()),
            name: "Created after the declaration".to_string(),
            ..Default::default()
        }))
        .await
        .expect("create a tenant")
        .into_inner();

    let home_context = VerifiedClaimContext {
        subject: home.user_id.clone(),
        service_identity: grant.service_identity.clone(),
        tenant_id: home.tenant_id.clone(),
        project_id: home.project_id.clone(),
        scopes: home.scopes.clone(),
        roles: home.roles.clone(),
        // CREDENTIAL_TYPE_SERVICE_ACCOUNT
        credential_type: 4,
        credential_id: home.token_id.clone(),
        auth_method: "pwd".to_string(),
        authenticated: true,
    };
    let exchanged = scope_claim_context_for_test(
        home_context,
        authn.exchange_service_token_for_tenant(exchange_request(&created.tenant_id)),
    )
    .await
    .expect("the new tenant is reachable")
    .into_inner();
    assert_eq!(exchanged.tenant_id, created.tenant_id);
    assert_eq!(exchanged.scopes, vec!["udb:read"]);
}
