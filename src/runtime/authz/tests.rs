use super::*;

#[test]
fn snapshot_staleness_bound_fails_closed_only_past_the_limit() {
    // Never loaded from the durable store: no bound (in-memory/dev snapshot).
    assert_eq!(snapshot_staleness(0, 10_000, 600), None);
    // Fresh enough.
    assert_eq!(snapshot_staleness(10_000, 10_600, 600), None);
    // Past the bound: reports the age.
    assert_eq!(snapshot_staleness(10_000, 10_601, 600), Some(601));
    // Bound disabled.
    assert_eq!(snapshot_staleness(10_000, 99_999, 0), None);
    // Config parsing: default, explicit, disabled, garbage.
    assert_eq!(
        resolve_snapshot_max_staleness_secs(None),
        DEFAULT_SNAPSHOT_MAX_STALENESS_SECS
    );
    assert_eq!(resolve_snapshot_max_staleness_secs(Some(" 120 ")), 120);
    assert_eq!(resolve_snapshot_max_staleness_secs(Some("0")), 0);
    assert_eq!(
        resolve_snapshot_max_staleness_secs(Some("ten")),
        DEFAULT_SNAPSHOT_MAX_STALENESS_SECS
    );
}

fn principal(subject: &str, tenant: &str, scopes: &[&str], roles: &[&str]) -> Principal {
    Principal {
        principal_id: subject.to_string(),
        subject: subject.to_string(),
        user_id: subject.to_string(),
        service_identity: subject.to_string(),
        tenant_id: tenant.to_string(),
        project_id: String::new(),
        scopes: scopes.iter().map(|s| s.to_string()).collect(),
        roles: roles.iter().map(|s| s.to_string()).collect(),
        provider_id: String::new(),
        auth_method: "test".to_string(),
    }
}

fn query<'a>(
    principal: &'a Principal,
    resource: &'a ResourceRef,
    action: &'a str,
    purpose: &'a str,
    attrs: &'a BTreeMap<String, String>,
) -> AuthzQuery<'a> {
    AuthzQuery {
        principal,
        resource,
        action,
        purpose,
        attributes: attrs,
    }
}

fn no_attrs() -> BTreeMap<String, String> {
    BTreeMap::new()
}

#[tokio::test]
async fn rbac_role_policy_allows_and_default_denies() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            role: "admin".into(),
            action: "data.*".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();

    // Has the role → allowed.
    let admin = principal("svc", "acme", &[], &["admin"]);
    let d = snap
        .casbin_authorize(&query(&admin, &res, "data.select", "billing", &attrs))
        .await;
    assert!(d.allowed);
    assert_eq!(d.matched_policy_ids, vec!["p1"]);

    // No role → no match → default deny.
    let nobody = principal("svc", "acme", &[], &[]);
    let d = snap
        .casbin_authorize(&query(&nobody, &res, "data.select", "billing", &attrs))
        .await;
    assert!(!d.allowed);
    assert!(d.audit_required);
}

#[tokio::test]
async fn role_binding_grants_role() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            role: "writer".into(),
            action: "data.upsert".into(),
            ..Default::default()
        }],
        role_bindings: vec![RoleBinding {
            subject: "svc".into(),
            role: "writer".into(),
            tenant: "acme".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]); // no inline roles
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();
    let d = snap
        .casbin_authorize(&query(&p, &res, "data.upsert", "billing", &attrs))
        .await;
    assert!(d.allowed, "role binding should grant the writer role");
}

#[tokio::test]
async fn explicit_deny_wins_at_equal_priority() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![
            AuthzPolicy {
                id: "allow".into(),
                priority: 5,
                effect: Effect::Allow,
                action: "data.select".into(),
                ..Default::default()
            },
            AuthzPolicy {
                id: "deny".into(),
                priority: 5,
                effect: Effect::Deny,
                action: "data.select".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();
    let d = snap
        .casbin_authorize(&query(&p, &res, "data.select", "billing", &attrs))
        .await;
    assert!(!d.allowed, "deny must win at equal priority");
    assert_eq!(d.effect, Effect::Deny);
}

#[tokio::test]
async fn explicit_deny_overrides_higher_priority_allow() {
    // Deny-override: an explicit matched Deny wins even over a higher-priority
    // Allow. This matches the Casbin engine's deny-override semantics so the
    // two authz engines never disagree (previously the higher-priority Allow
    // won here, diverging from Casbin).
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![
            AuthzPolicy {
                id: "allow".into(),
                priority: 10,
                effect: Effect::Allow,
                action: "*".into(),
                ..Default::default()
            },
            AuthzPolicy {
                id: "deny".into(),
                priority: 1,
                effect: Effect::Deny,
                action: "*".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();
    let d = snap
        .casbin_authorize(&query(&p, &res, "data.select", "billing", &attrs))
        .await;
    assert!(
        !d.allowed,
        "explicit deny must override a higher-priority allow"
    );
}

#[tokio::test]
async fn disabled_policy_is_ignored() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            enabled: false,
            action: "*".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();
    let d = snap
        .casbin_authorize(&query(&p, &res, "data.select", "billing", &attrs))
        .await;
    assert!(!d.allowed, "disabled policy must not grant access");
}

#[tokio::test]
async fn abac_condition_gates_match() {
    let mut conditions = BTreeMap::new();
    conditions.insert("region".to_string(), "eu".to_string());
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            action: "*".into(),
            conditions,
            ..Default::default()
        }],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let res = ResourceRef::message("acme.Invoice");

    let mut eu = BTreeMap::new();
    eu.insert("region".to_string(), "eu".to_string());
    assert!(
        snap.casbin_authorize(&query(&p, &res, "data.select", "x", &eu))
            .await
            .allowed,
        "matching attribute should allow"
    );

    let mut us = BTreeMap::new();
    us.insert("region".to_string(), "us".to_string());
    assert!(
        !snap
            .casbin_authorize(&query(&p, &res, "data.select", "x", &us))
            .await
            .allowed,
        "mismatched attribute should deny"
    );
}

#[tokio::test]
async fn rebac_relationship_required() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            action: "data.select".into(),
            relationship: "owner".into(),
            ..Default::default()
        }],
        tuples: vec![RelationshipTuple {
            subject: "svc".into(),
            relation: "owner".into(),
            object: "inv_001".into(),
            tenant: "acme".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let mut res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();

    // Owns inv_001 → allowed.
    res.resource_name = "inv_001".into();
    assert!(
        snap.casbin_authorize(&query(&p, &res, "data.select", "x", &attrs))
            .await
            .allowed
    );

    // Does not own inv_002 → denied.
    res.resource_name = "inv_002".into();
    assert!(
        !snap
            .casbin_authorize(&query(&p, &res, "data.select", "x", &attrs))
            .await
            .allowed
    );
}

#[tokio::test]
async fn required_scope_must_be_present() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            action: "*".into(),
            required_scopes: vec!["udb:write".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();

    let with = principal("svc", "acme", &["udb:write"], &[]);
    assert!(
        snap.casbin_authorize(&query(&with, &res, "data.upsert", "x", &attrs))
            .await
            .allowed
    );

    let without = principal("svc", "acme", &["udb:read"], &[]);
    let denied = snap
        .casbin_authorize(&query(&without, &res, "data.upsert", "x", &attrs))
        .await;
    assert!(!denied.allowed);
    assert_eq!(
        denied.missing.get("scope").map(String::as_str),
        Some("udb:write")
    );
    assert_eq!(
        denied.missing.get("candidate_rule").map(String::as_str),
        Some("p1")
    );
}

#[tokio::test]
async fn denial_diagnostics_honor_matched_relationships_and_name_only_failed_conditions() {
    let snap = AuthzSnapshot {
        policies: vec![
            AuthzPolicy {
                id: "closest".into(),
                tenant: "acme".into(),
                subject: "svc".into(),
                action: "Select".into(),
                resource: "acme.Invoice".into(),
                purpose: "billing".into(),
                relationship: "owns".into(),
                conditions: BTreeMap::from([("department".into(), "billing".into())]),
                ..Default::default()
            },
            AuthzPolicy {
                id: "unrelated".into(),
                tenant: "acme".into(),
                subject: "other".into(),
                resource: "acme.Other".into(),
                ..Default::default()
            },
        ],
        tuples: vec![RelationshipTuple {
            subject: "svc".into(),
            tenant: "acme".into(),
            relation: "owns".into(),
            object: "acme.Invoice".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let caller = principal("svc", "acme", &[], &[]);
    let resource = ResourceRef::message("acme.Invoice");
    let attributes = no_attrs();
    let denied = snap
        .casbin_authorize(&query(&caller, &resource, "Select", "billing", &attributes))
        .await;
    assert!(!denied.allowed);
    assert_eq!(
        denied.missing.get("candidate_rule").map(String::as_str),
        Some("closest")
    );
    assert_eq!(
        denied.missing.get("attributes").map(String::as_str),
        Some("department")
    );
    assert!(
        !denied.missing.contains_key("relationship"),
        "the real tuple already matches"
    );
    assert!(
        denied.deny_reason.contains("Diagnosis:"),
        "an unrelated applicable rule cannot hide the closest miss"
    );
    assert!(
        denied.deny_reason.contains("Diagnosis:"),
        "an unrelated applicable rule cannot hide the closest miss"
    );
    let attributes = BTreeMap::from([("department".into(), "billing".into())]);
    let allowed = snap
        .casbin_authorize(&query(&caller, &resource, "Select", "billing", &attributes))
        .await;
    assert!(allowed.allowed);
    assert!(allowed.missing.is_empty());
}

#[tokio::test]
async fn decision_id_is_stable_for_same_inputs() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: vec![AuthzPolicy {
            id: "p1".into(),
            action: "*".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let p = principal("svc", "acme", &[], &[]);
    let res = ResourceRef::message("acme.Invoice");
    let attrs = no_attrs();
    let a = snap
        .casbin_authorize(&query(&p, &res, "data.select", "x", &attrs))
        .await;
    let b = snap
        .casbin_authorize(&query(&p, &res, "data.select", "x", &attrs))
        .await;
    assert_eq!(a.decision_id, b.decision_id);
    assert!(a.decision_id.starts_with("authz_"));

    // Different action → different id.
    let c = snap
        .casbin_authorize(&query(&p, &res, "data.delete", "x", &attrs))
        .await;
    assert_ne!(a.decision_id, c.decision_id);
}

#[test]
fn rpc_action_mapping_covers_core_rpcs() {
    assert_eq!(rpc_action("Select"), "data.select");
    assert_eq!(rpc_action("BatchUpsert"), "data.upsert");
    assert_eq!(rpc_action("VectorSearch"), "vector.search");
    assert_eq!(rpc_action("GetObject"), "object.read");
    assert_eq!(rpc_action("GeneratePresignedUrl"), "object.presign");
    // Unmapped/admin RPCs collapse to the admin action.
    assert_eq!(rpc_action("ListPolicies"), "admin.manage");
    assert_eq!(rpc_action("ApplyMigration"), "admin.manage");
}

#[test]
fn principal_from_security_context_prefers_user_then_service() {
    let mut ctx = SecurityContext::default();
    ctx.service_identity = "billing-api".into();
    ctx.tenant_id = "acme".into();
    ctx.scopes = vec!["udb:read".into()];
    // No user id → subject falls back to the service identity.
    let p = Principal::from_security_context(&ctx, vec!["reader".into()]);
    assert_eq!(p.subject, "billing-api");
    assert_eq!(p.tenant_id, "acme");
    assert_eq!(p.roles, vec!["reader"]);

    ctx.user_id = "user_1".into();
    let p = Principal::from_security_context(&ctx, vec![]);
    assert_eq!(p.subject, "user_1");
}

#[test]
fn pattern_match_handles_dotted_prefix() {
    assert!(pattern_match("data.*", "data.select"));
    assert!(pattern_match("data.*", "data"));
    assert!(!pattern_match("data.*", "vector.search"));
    assert!(pattern_match("*", "anything"));
    assert!(pattern_match("", "anything"));
    assert!(pattern_match("data.select", "data.select"));
    assert!(!pattern_match("data.select", "data.delete"));
}

#[test]
fn authz_catalog_ddl_covers_v2_tables_and_is_idempotent() {
    let ddl = authz_catalog_ddl("udb_system");
    let joined = ddl.join("\n");
    for fragment in [
        "CREATE TABLE IF NOT EXISTS \"udb_authz\".\"policy_tuples\"",
        "CREATE TABLE IF NOT EXISTS \"udb_authz\".\"roles\"",
        "CREATE TABLE IF NOT EXISTS \"udb_authz\".\"user_roles\"",
        "CREATE TABLE IF NOT EXISTS \"udb_authz\".\"policy_rules\"",
        "CREATE TABLE IF NOT EXISTS \"udb_authz\".\"access_decision_audits\"",
    ] {
        assert!(
            joined.contains(fragment),
            "missing generated DDL fragment {fragment}"
        );
    }
    assert!(
        joined.contains("UDB:proto_manifest_checksum"),
        "native authz DDL must carry proto manifest metadata"
    );
}

#[test]
fn static_code_coverage_requires_the_declared_domain_purpose_and_scopes() {
    let mut caller = principal("account", "tenant-a", &["udb:data:read"], &[]);
    caller.service_identity = "billing".into();
    caller.project_id = "project-a".into();
    let resource = ResourceRef::message("billing.Invoice");
    let policy = AuthzPolicy {
        subject: "billing".into(),
        tenant: "tenant-a".into(),
        project: "project-a".into(),
        action: "Select".into(),
        resource: "billing.Invoice".into(),
        purpose: "billing".into(),
        required_scopes: vec!["udb:data:read".into()],
        ..Default::default()
    };
    let policies = [policy];
    assert!(policies_allow_statically(
        &policies,
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
    assert!(!policies_allow_statically(
        &policies,
        &caller,
        &resource,
        "Select",
        Some("support")
    ));
    assert!(!policies_allow_statically(
        &policies, &caller, &resource, "Select", None
    ));
    caller.tenant_id = "tenant-b".into();
    assert!(!policies_allow_statically(
        &policies,
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
    caller.tenant_id = "tenant-a".into();
    caller.project_id = "project-b".into();
    assert!(!policies_allow_statically(
        &policies,
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
    caller.project_id = "project-a".into();
    caller.scopes.clear();
    assert!(!policies_allow_statically(
        &policies,
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
}

#[test]
fn static_code_coverage_cannot_prove_attribute_or_relationship_permissions() {
    let caller = principal("account", "tenant-a", &[], &[]);
    let resource = ResourceRef::message("billing.Invoice");
    let allow = AuthzPolicy {
        action: "Select".into(),
        resource: "billing.Invoice".into(),
        ..Default::default()
    };
    let mut conditional = allow.clone();
    conditional
        .conditions
        .insert("owner".into(), "account".into());
    assert!(!policies_allow_statically(
        &[conditional.clone()],
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
    conditional.effect = Effect::Deny;
    assert!(!policies_allow_statically(
        &[allow.clone(), conditional],
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
    let related = AuthzPolicy {
        relationship: "owner".into(),
        ..allow
    };
    assert!(!policies_allow_statically(
        &[related],
        &caller,
        &resource,
        "Select",
        Some("billing")
    ));
}

#[tokio::test]
async fn default_deny_names_the_tuple_and_ends_with_the_grant_command() {
    let snap = AuthzSnapshot {
        version: "v1".into(),
        policies: (0..40)
            .map(|index| AuthzPolicy {
                id: format!("p{index}"),
                tenant: "acme".into(),
                role: "billing".into(),
                action: "Select".into(),
                resource: format!("acme.Other{index}"),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let res = ResourceRef::message("acme.Lesson");
    let attrs = no_attrs();
    let caller = principal("svc:lessons", "acme", &[], &["teacher"]);
    let denied = snap
        .casbin_authorize(&query(&caller, &res, "Upsert", "ops", &attrs))
        .await;
    assert!(!denied.allowed);
    let message = &denied.deny_reason;
    assert!(
        !message.contains("candidate polic") && !message.contains("40"),
        "the evaluated-policy count must not be in the message: {message}"
    );
    assert!(message.contains("action 'Upsert'"), "{message}");
    assert!(message.contains("acme.Lesson"), "{message}");
    assert!(
        message.contains(
            "{role: \"teacher\", action: \"Upsert\", resource: \"acme.Lesson\", effect: allow}"
        ),
        "{message}"
    );
    assert!(
        message.contains("udb policy apply -f <policies.yaml> --tenant acme"),
        "{message}"
    );
    assert!(message.contains("keep the existing entries"), "{message}");
    assert!(
        message.contains("with --additive a file holding only this entry adds it"),
        "{message}"
    );
    assert!(
        denied.matched_policy_ids.is_empty(),
        "a default deny matched no policy"
    );
    assert_eq!(denied.evaluated_policies, 40, "audit keeps the count");

    // No role: the grant names the caller's identity instead.
    let bare = principal("svc:lessons", "acme", &[], &[]);
    let denied = snap
        .casbin_authorize(&query(&bare, &res, "Upsert", "ops", &attrs))
        .await;
    assert!(
        denied
            .deny_reason
            .contains("{subject: \"svc:lessons\", action: \"Upsert\""),
        "{}",
        denied.deny_reason
    );
}

#[test]
fn grant_policy_entry_parses_as_a_policy_file_entry() {
    let entry = grant_policy_entry(Grantee::Role("teacher"), "Upsert", "acme.v1.Lesson");
    let yaml = format!("policies:\n- {entry}\n");
    #[derive(serde::Deserialize)]
    struct File {
        policies: Vec<AuthzPolicy>,
    }
    let parsed: File = serde_yaml::from_str(&yaml).expect("the hint is valid policies YAML");
    assert_eq!(parsed.policies.len(), 1);
    assert_eq!(parsed.policies[0].role, "teacher");
    assert_eq!(parsed.policies[0].action, "Upsert");
    assert_eq!(parsed.policies[0].resource, "acme.v1.Lesson");
    assert_eq!(parsed.policies[0].effect, Effect::Allow);
    assert!(parsed.policies[0].enabled);
}

#[test]
fn a_snapshot_is_behind_only_when_both_revisions_are_known_and_differ() {
    assert!(snapshot_predates_revision(Some("r1"), Some("r2")));
    assert!(!snapshot_predates_revision(Some("r1"), Some("r1")));
    assert!(!snapshot_predates_revision(None, Some("r2")));
    assert!(!snapshot_predates_revision(Some("r1"), None));
    assert!(!snapshot_predates_revision(Some(""), Some("r2")));
    assert!(!snapshot_predates_revision(Some("r1"), Some("")));
}

#[test]
fn a_deny_on_a_snapshot_behind_the_durable_revision_says_so_with_a_retry_time() {
    // Same revision, or nothing known: no note (a real missing grant).
    assert_eq!(stale_snapshot_message(Some("r1"), Some("r1"), 5, 1), None);
    assert_eq!(stale_snapshot_message(None, Some("r2"), 5, 1), None);
    assert_eq!(stale_snapshot_message(Some("r1"), None, 5, 1), None);
    // Durable revision moved on after the load: name the cause and the wait.
    let note = stale_snapshot_message(Some("r1"), Some("r2"), 5, 2).expect("behind");
    assert!(
        note.contains("predates the latest durable policy/role revision"),
        "{note}"
    );
    assert!(note.contains("udb policy apply"), "{note}");
    assert!(note.contains("UDB_AUTHZ_SNAPSHOT_TTL_SECS"), "{note}");
    assert!(note.contains("Retry after 3s"), "{note}");
    // A reload that is overdue still asks for at least a second.
    let overdue = stale_snapshot_message(Some("r1"), Some("r2"), 5, 60).expect("behind");
    assert!(overdue.contains("Retry after 1s"), "{overdue}");
}

#[test]
fn a_role_without_a_grant_on_a_new_entity_is_named_with_its_grant() {
    let rule = |role: &str, action: &str, resource: &str| AuthzPolicy {
        role: role.into(),
        action: action.into(),
        resource: resource.into(),
        ..Default::default()
    };
    let policies = vec![
        rule("svc_lessons", "Select", "acme.v1.Course"),
        rule("svc_lessons", "Upsert", "acme.v1.Course"),
        rule("svc_billing", "Select", "acme.v1.*"),
    ];
    let new_entities = vec![("acme.v1.Lesson".to_string(), "edu.lessons".to_string())];
    let missing = missing_role_grants_for_new_entities(&policies, &new_entities);
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert_eq!(missing[0].role, "svc_lessons");
    assert_eq!(missing[0].actions, vec!["Select", "Upsert"]);
    let message = missing[0].message("policies.yaml", "t-1");
    assert!(
        message.starts_with("role svc_lessons has no grant on new entity acme.v1.Lesson"),
        "{message}"
    );
    assert!(message.contains("will be denied"), "{message}");
    assert!(
        message
            .contains("{role: \"svc_lessons\", action: \"Upsert\", resource: \"acme.v1.Lesson\""),
        "{message}"
    );
    assert!(
        message.contains("udb policy apply -f policies.yaml --tenant t-1"),
        "{message}"
    );

    // A rule with no role and no subject covers every caller.
    let mut open = policies.clone();
    open.push(rule("", "Select", "acme.v1.Lesson"));
    assert!(missing_role_grants_for_new_entities(&open, &new_entities).is_empty());
}

#[tokio::test]
async fn a_denial_names_the_callers_roles_and_the_explain_command_and_nothing_of_others() {
    let snap = AuthzSnapshot {
        policies: vec![AuthzPolicy {
            id: "secret-rule-id".to_string(),
            tenant: "acme".to_string(),
            subject: "someone-else".to_string(),
            action: "Select".to_string(),
            resource: "acme.Invoice".to_string(),
            effect: Effect::Allow,
            ..Default::default()
        }],
        ..Default::default()
    };
    let caller = principal("svc", "acme", &[], &[]);
    let resource = ResourceRef::message("acme.Invoice");
    let attributes = no_attrs();
    let denied = snap
        .casbin_authorize(&query(&caller, &resource, "Select", "", &attributes))
        .await;
    assert!(!denied.allowed);
    let reason = &denied.deny_reason;
    for wanted in [
        "'Select'",
        "acme.Invoice",
        "tenant 'acme'",
        "Your roles: none.",
        "udb authz explain",
        "--tenant acme",
    ] {
        assert!(reason.contains(wanted), "{wanted}: {reason}");
    }
    assert!(!reason.contains("someone-else"), "{reason}");
}
