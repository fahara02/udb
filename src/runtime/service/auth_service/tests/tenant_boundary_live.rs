//! What a tenant's own administrator can write that reaches beyond the tenant:
//! authorization documents, certificate selectors, linked identities and message
//! templates. Each refusal is paired with the same call a platform admin may make
//! or with the tenant's own version of it.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::authz::services::v1 as authz_pb;
use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;
use crate::proto::udb::core::common::v1 as common_pb;
use crate::proto::udb::core::idp::entity::v1 as idp_entity_pb;
use crate::proto::udb::core::idp::services::v1 as idp_pb;
use crate::proto::udb::core::idp::services::v1::identity_provider_service_server::IdentityProviderService;
use crate::proto::udb::core::notification::entity::v1 as notif_entity_pb;
use crate::proto::udb::core::notification::services::v1 as notif_pb;
use crate::proto::udb::core::notification::services::v1::notification_service_server::NotificationService;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};
use tonic::{Code, Request};
use uuid::Uuid;

const PASSWORD: &str = "CorrectHorse1!";

fn owner_of(user_id: &str, tenant: &str) -> VerifiedClaimContext {
    test_claim_context(
        user_id,
        tenant,
        "billing",
        &["udb:admin", "udb:*"],
        &["organization_owner"],
    )
}

fn platform_admin(user_id: &str) -> VerifiedClaimContext {
    test_claim_context(
        user_id,
        "acme",
        "billing",
        &["udb:admin", "udb:platform_admin"],
        &["platform_admin"],
    )
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_tenant_draft_holds_rules_of_its_own_tenant_only_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let authz = authz_service(pool.clone()).await;
    let author = create_verified_user(&authn, "draft_author", PASSWORD).await;
    let draft = |rule_tenant: &str, rule_project: &str| {
        scope_claim_context_for_test(
            test_claim_context(
                &author.user_id,
                "acme",
                "billing",
                &["udb:admin", "udb:*", "udb:authz:policy:write"],
                &["organization_owner"],
            ),
            authz.create_policy_draft(Request::new(authz_pb::CreatePolicyDraftRequest {
                actor: Some(authz_pb::GovernanceActor {
                    subject: author.user_id.clone(),
                    tenant_id: "acme".to_string(),
                    project_id: "billing".to_string(),
                    ..Default::default()
                }),
                tenant_id: "acme".to_string(),
                project_id: "billing".to_string(),
                policy_set_name: format!("boundary-{}", Uuid::new_v4().simple()),
                title: "Boundary".to_string(),
                change_reason: "boundary test".to_string(),
                document: Some(authz_pb::PolicyDocument {
                    policies: vec![authz_pb::AuthzPolicyRecord {
                        id: Uuid::new_v4().to_string(),
                        enabled: true,
                        effect: "allow".to_string(),
                        tenant: rule_tenant.to_string(),
                        project: rule_project.to_string(),
                        subject: author.user_id.clone(),
                        action: "data.read".to_string(),
                        resource: "ledger".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
    };
    draft("acme", "billing")
        .await
        .expect("a rule for the tenant itself");
    for (tenant, project) in [("*", "billing"), ("globex", "billing"), ("acme", "payroll")] {
        let refused = draft(tenant, project)
            .await
            .expect_err("a rule that reaches outside the draft's scope");
        assert!(
            refused.code() == Code::FailedPrecondition
                && refused.message().contains("another tenant or project"),
            "{tenant}/{project}: {refused:?}"
        );
    }
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn a_later_binding_of_another_tenant_does_not_take_over_a_certificate_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service_with_jwt(pool.clone());
    let (first, _) =
        create_service_account_with_grant(&authn, "first", PASSWORD, &["udb:read"]).await;
    let (second, _) =
        create_service_account_with_grant_in(&authn, "second", PASSWORD, &["udb:read"], "globex")
            .await;

    let spiffe = "spiffe://test.udb/boundary";
    let dns = "boundary.test.udb";
    let cert = super::grants_live::certificate_der(spiffe, dns);
    let bind = |user: &authn_entity_pb::User, kind: &str, value: &str| {
        authn.create_certificate_binding(Request::new(authn_pb::CreateCertificateBindingRequest {
            tenant_id: user.tenant_id.clone(),
            user_id: user.user_id.clone(),
            selector_kind: kind.to_string(),
            selector_value: value.to_string(),
            scope_subset: vec!["udb:read".to_string()],
            reason: "boundary".to_string(),
            not_before: None,
            not_after: None,
        }))
    };
    bind(&first, "DNS_SAN", dns)
        .await
        .expect("the first binding");
    // The stronger selector of the same certificate, registered by somebody else.
    bind(&second, "SPIFFE_URI", spiffe)
        .await
        .expect("a selector nobody holds");
    let resolved = super::super::grants::resolve_certificate_grant(&pool, &cert)
        .await
        .expect("resolve")
        .expect("a principal");
    assert_eq!(
        resolved.subject, first.user_id,
        "the certificate now signs in as another tenant's account"
    );
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn an_identity_is_linked_to_an_account_of_its_own_tenant_only_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let authn = authn_service(pool.clone());
    let idp = super::super::idp::IdentityProviderServiceImpl::new()
        .with_postgres(Some(pool.clone()))
        .with_runtime(keyed_live_runtime().await);
    let owner = create_verified_user(&authn, "idp_owner", PASSWORD).await;
    let colleague = create_verified_user(&authn, "idp_colleague", PASSWORD).await;
    let stranger =
        create_verified_user_in(&authn, "idp_stranger", PASSWORD, "globex", "billing").await;
    let provider_id = idp
        .create_provider(Request::new(idp_pb::CreateProviderRequest {
            tenant_id: "acme".to_string(),
            kind: idp_entity_pb::IdpKind::Oidc as i32,
            display_name: "Own provider".to_string(),
            issuer: "https://idp.example.test".to_string(),
            client_ids: vec!["client".to_string()],
            enabled: true,
            ..Default::default()
        }))
        .await
        .expect("create provider")
        .into_inner()
        .provider
        .expect("provider")
        .provider_id;
    let link = |user_id: &str| {
        scope_claim_context_for_test(
            owner_of(&owner.user_id, "acme"),
            idp.link_identity(Request::new(idp_pb::LinkIdentityRequest {
                tenant_id: "acme".to_string(),
                provider_id: provider_id.clone(),
                subject: Uuid::new_v4().to_string(),
                user_id: user_id.to_string(),
                ..Default::default()
            })),
        )
    };
    link(&colleague.user_id)
        .await
        .expect("an account of the tenant");
    let refused = link(&stranger.user_id)
        .await
        .expect_err("an account of another tenant");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn only_a_platform_admin_sets_the_template_of_every_tenant_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let broker = native_broker_service().await;
    activate_live_project_catalog(&broker, "billing", "tenant-boundary").await;
    let notifier = broker.build_notification_service();
    let user = Uuid::new_v4().to_string();
    let upsert = |caller: VerifiedClaimContext, tenant: Option<&str>| {
        let context = tenant.map(|tenant| common_pb::RequestContext {
            tenant: Some(common_pb::TenantContext {
                tenant_id: tenant.to_string(),
                project_id: "billing".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        scope_claim_context_for_test(
            caller,
            notifier.upsert_template(Request::new(notif_pb::UpsertTemplateRequest {
                event_type: "authn.password_reset".into(),
                channel: notif_entity_pb::NotificationChannel::Email as i32,
                subject_template: "Reset".into(),
                body_template: "Use {{code}}".into(),
                is_active: true,
                context,
                ..Default::default()
            })),
        )
    };
    let refused = upsert(owner_of(&user, "acme"), None)
        .await
        .expect_err("the template every tenant falls back to");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    upsert(owner_of(&user, "acme"), Some("acme"))
        .await
        .expect("the tenant's own template");
    upsert(platform_admin(&user), None)
        .await
        .expect("a platform admin");
    cleanup_native_auth_db(&pool).await;
}
