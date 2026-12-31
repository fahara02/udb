//! Which secrets, keys and database logins a caller may use.
//!
//! A method's scope (`udb:vault:get-secret`) is the right to make the call; it says
//! nothing about WHICH secret. A policy rule does:
//!
//! ```yaml
//! - role: db_engineer
//!   action: vault.secret.read
//!   resource: env/billing/prod/postgres/*
//! ```
//!
//! Rules are asked per family (`vault.secret.*`, `vault.key.*`, `vault.db_login.*`).
//! A tenant without a rule of a family keeps the scope-only behavior for it; from its
//! first such rule on, a name no rule allows is refused. A DENY rule that matches
//! always counts, one for every action (`*`) included. An admin scope is not limited:
//! it may change the rules anyway.
//!
//! The answer comes from the policy snapshot in memory, before anything is read, so a
//! refusal does not tell whether the name exists.

use std::collections::BTreeMap;

use tonic::Status;

use super::VaultServiceImpl;
use crate::runtime::authz::{AuthzQuery, AuthzSnapshot, Effect, ResourceRef};
use crate::runtime::service::method_security::{
    VerifiedClaimContext, claim_context_present, current_claim_context,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VaultRight {
    ReadSecret,
    WriteSecret,
    ListSecret,
    DeleteSecret,
    /// An access token from a stored OAuth credential, not the credential itself.
    LeaseSecret,
    UseKey,
    ManageKey,
    ReadKey,
    IssueDbLogin,
    ListDbLogin,
}

impl VaultRight {
    pub(crate) fn action(self) -> &'static str {
        match self {
            Self::ReadSecret => "vault.secret.read",
            Self::WriteSecret => "vault.secret.write",
            Self::ListSecret => "vault.secret.list",
            Self::DeleteSecret => "vault.secret.delete",
            Self::LeaseSecret => "vault.secret.lease",
            Self::UseKey => "vault.key.use",
            Self::ManageKey => "vault.key.manage",
            Self::ReadKey => "vault.key.read",
            Self::IssueDbLogin => "vault.db_login.issue",
            Self::ListDbLogin => "vault.db_login.list",
        }
    }

    /// `vault.secret.`, `vault.key.` or `vault.db_login.`.
    fn family(self) -> &'static str {
        let action = self.action();
        &action[..=action.rfind('.').unwrap_or(0)]
    }
}

/// How the rules of this tenant (or of every tenant) speak about the family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Governed {
    /// No rule names the family and none denies anything.
    No,
    /// No rule names the family, but a DENY rule may match.
    DenyOnly,
    Yes,
}

fn governed(snapshot: &AuthzSnapshot, tenant_id: &str, family: &str) -> Governed {
    let mut governed = Governed::No;
    for policy in snapshot.policies.iter().filter(|policy| {
        let tenant = policy.tenant.trim();
        policy.enabled && (tenant.is_empty() || tenant == "*" || tenant == tenant_id.trim())
    }) {
        let action = policy.action.trim();
        if action.starts_with(family) || action == "vault.*" {
            return Governed::Yes;
        }
        if policy.effect == Effect::Deny {
            governed = Governed::DenyOnly;
        }
    }
    governed
}

/// The caller's rules for one kind of use. Decides many names of one request
/// against the same snapshot.
pub(crate) struct NameRules {
    right: VaultRight,
    /// `None`: every name is allowed.
    rules: Option<Rules>,
}

struct Rules {
    snapshot: std::sync::Arc<AuthzSnapshot>,
    caller: VerifiedClaimContext,
    needs_allow: bool,
}

impl NameRules {
    pub(crate) fn is_limited(&self) -> bool {
        self.rules.is_some()
    }

    pub(crate) async fn allows(&self, name: &str) -> bool {
        let Some(rules) = &self.rules else {
            return true;
        };
        let mut principal = rules.caller.to_principal();
        if signed_in_person(&rules.caller) {
            // Their token lists the roles of its issue time. The snapshot has the
            // present ones, so a role that was taken away opens no more names.
            principal.roles.clear();
        }
        let resource = ResourceRef {
            resource_name: name.to_string(),
            ..ResourceRef::default()
        };
        let decision = rules
            .snapshot
            .casbin_authorize(&AuthzQuery {
                principal: &principal,
                resource: &resource,
                action: self.right.action(),
                purpose: "",
                attributes: &BTreeMap::new(),
            })
            .await;
        decision.allowed || !(rules.needs_allow || decision.is_explicit_deny())
    }
}

/// A person's own sign-in. Its roles are always bound here; those of a service
/// account or of a token from elsewhere need not be.
fn signed_in_person(caller: &VerifiedClaimContext) -> bool {
    use crate::proto::udb::core::common::v1::CredentialType::{BearerJwt, Session};
    let jti = caller.credential_id.as_str();
    [BearerJwt as i32, Session as i32].contains(&caller.credential_type)
        && (jti.starts_with("rtf_")
            || crate::runtime::authn::session_hash_from_jti(jti, b"").is_some())
}

impl VaultServiceImpl {
    /// The service for its own reads and writes inside a call that was already
    /// allowed by name.
    pub(crate) fn already_authorized(&self) -> Self {
        Self {
            authz_snapshot: None,
            ..self.clone()
        }
    }

    pub(crate) fn name_rules(&self, right: VaultRight) -> NameRules {
        let rules = self
            .authz_snapshot
            .as_ref()
            .filter(|_| claim_context_present())
            .and_then(|cell| {
                let snapshot = cell.load_full();
                let caller = current_claim_context();
                let governed = governed(&snapshot, &caller.tenant_id, right.family());
                (!caller.has_admin_scope() && governed != Governed::No).then_some(Rules {
                    snapshot,
                    caller,
                    needs_allow: governed == Governed::Yes,
                })
            });
        NameRules { right, rules }
    }

    /// The kinds of names no rule of the caller's tenant limits.
    pub(crate) fn kinds_without_rules(&self) -> Vec<String> {
        let snapshot = self.authz_snapshot.as_ref().map(|cell| cell.load_full());
        let tenant_id = current_claim_context().tenant_id;
        [
            VaultRight::ReadSecret,
            VaultRight::UseKey,
            VaultRight::IssueDbLogin,
        ]
        .into_iter()
        .map(VaultRight::family)
        .filter(|family| {
            snapshot
                .as_ref()
                .is_none_or(|snapshot| governed(snapshot, &tenant_id, family) != Governed::Yes)
        })
        .map(|family| {
            family
                .trim_start_matches("vault.")
                .trim_end_matches('.')
                .to_string()
        })
        .collect()
    }

    /// Refuse `name` unless the caller may use it this way. An empty name is left
    /// to the handler, which says what is missing.
    pub(crate) async fn authorize_name(&self, right: VaultRight, name: &str) -> Result<(), Status> {
        if name.trim().is_empty() || self.name_rules(right).allows(name).await {
            return Ok(());
        }
        let ctx = current_claim_context();
        tracing::warn!(
            target: "udb.audit.authz",
            subject = %ctx.subject,
            tenant = %ctx.tenant_id,
            action = right.action(),
            name,
            "DENY: no vault rule allows this caller to use this name"
        );
        Err(crate::runtime::executor_utils::policy_status_with_code(
            tonic::Code::PermissionDenied,
            "vault",
            "vault_name_not_allowed",
            format!(
                "no rule allows you '{action}' on '{name}', whether or not it exists. An \
                 administrator adds one to the policy file: action '{action}', resource \
                 '{name}' (or a pattern such as 'folder/*'), and the role that may",
                action = right.action(),
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::authz::{AuthzPolicy, RoleBinding};
    use crate::runtime::service::method_security::{
        scope_claim_context_for_test, test_claim_context,
    };
    use std::sync::Arc;

    fn rule(role: &str, action: &str, resource: &str) -> AuthzPolicy {
        AuthzPolicy {
            id: format!("{role}-{action}"),
            enabled: true,
            tenant: "acme".to_string(),
            role: role.to_string(),
            action: action.to_string(),
            resource: resource.to_string(),
            ..AuthzPolicy::default()
        }
    }

    fn vault(policies: Vec<AuthzPolicy>) -> VaultServiceImpl {
        let role = |subject: &str, role: &str| RoleBinding {
            subject: subject.to_string(),
            role: role.to_string(),
            tenant: "acme".to_string(),
            project: String::new(),
        };
        VaultServiceImpl::new().with_authz_snapshot(Some(Arc::new(
            arc_swap::ArcSwap::from_pointee(AuthzSnapshot {
                policies,
                role_bindings: vec![role("dana", "db_engineer"), role("ali", "ai_engineer")],
                ..Default::default()
            }),
        )))
    }

    async fn may(
        svc: &VaultServiceImpl,
        user: &str,
        scopes: &[&str],
        right: VaultRight,
        name: &str,
    ) -> bool {
        let caller = test_claim_context(user, "acme", "billing", scopes, &[]);
        scope_claim_context_for_test(caller, svc.authorize_name(right, name))
            .await
            .is_ok()
    }

    const READ: &[&str] = &["udb:vault:get-secret"];

    #[tokio::test]
    async fn each_role_reads_its_own_folder_only() {
        let svc = vault(vec![
            rule("db_engineer", "vault.secret.read", "env/prod/postgres/*"),
            rule("ai_engineer", "vault.secret.read", "env/prod/ai/*"),
        ]);
        let postgres = "env/prod/postgres/PG_DSN";
        let ai = "env/prod/ai/MODEL_KEY";
        let read = VaultRight::ReadSecret;
        assert!(may(&svc, "dana", READ, read, postgres).await);
        assert!(!may(&svc, "dana", READ, read, ai).await);
        assert!(may(&svc, "ali", READ, read, ai).await);
        assert!(!may(&svc, "ali", READ, read, postgres).await);
        assert!(!may(&svc, "somebody", READ, read, postgres).await);
        // Reading is not writing, and a longer name with the same start is another folder.
        assert!(!may(&svc, "dana", READ, VaultRight::WriteSecret, postgres).await);
        assert!(!may(&svc, "dana", READ, read, "env/prod/postgres-old/PG_DSN").await);
        // An administrator may change the rules anyway.
        assert!(may(&svc, "boss", &["udb:admin"], read, ai).await);
    }

    #[tokio::test]
    async fn a_family_without_a_rule_keeps_the_scope_only_behavior() {
        let svc = vault(vec![
            rule("db_engineer", "vault.secret.read", "env/*"),
            rule("db_engineer", "data.select", "*"),
        ]);
        assert!(may(&svc, "ali", READ, VaultRight::UseKey, "docs").await);
        assert!(!may(&svc, "ali", READ, VaultRight::ListSecret, "env/x").await);
        // `vault.*` speaks about every family.
        let svc = vault(vec![rule("db_engineer", "vault.*", "env/*")]);
        assert!(may(&svc, "dana", READ, VaultRight::WriteSecret, "env/x").await);
        assert!(!may(&svc, "ali", READ, VaultRight::UseKey, "docs").await);
        let mut foreign = rule("db_engineer", "vault.secret.read", "env/*");
        foreign.tenant = "globex".to_string();
        let mut disabled = rule("db_engineer", "vault.secret.read", "env/*");
        disabled.enabled = false;
        let svc = vault(vec![foreign, disabled]);
        assert!(may(&svc, "ali", READ, VaultRight::ReadSecret, "env/x").await);
    }

    #[tokio::test]
    async fn a_role_taken_away_counts_before_the_token_ends() {
        let svc = vault(vec![rule("ai_engineer", "vault.secret.read", "env/*")]);
        let reads = async |credential_id: &str| {
            // "dana" is no ai_engineer here, whatever the token says.
            let mut caller = test_claim_context("dana", "acme", "billing", READ, &["ai_engineer"]);
            caller.credential_id = credential_id.to_string();
            let read = svc.authorize_name(VaultRight::ReadSecret, "env/x");
            scope_claim_context_for_test(caller, read).await.is_ok()
        };
        assert!(!reads("rtf_1").await);
        assert!(!reads("sessh_1").await);
        assert!(reads("issued-elsewhere").await);
    }

    #[tokio::test]
    async fn the_status_names_what_no_rule_limits() {
        let without = |svc: VaultServiceImpl| async move {
            let caller = test_claim_context("dana", "acme", "billing", READ, &[]);
            scope_claim_context_for_test(caller, async { svc.kinds_without_rules() }).await
        };
        assert_eq!(without(vault(vec![])).await, ["secret", "key", "db_login"]);
        let secrets = rule("db_engineer", "vault.secret.read", "env/*");
        assert_eq!(without(vault(vec![secrets])).await, ["key", "db_login"]);
        let all = rule("db_engineer", "vault.*", "*");
        assert!(without(vault(vec![all])).await.is_empty());
    }

    #[tokio::test]
    async fn a_deny_rule_counts_with_and_without_other_rules() {
        let deny = |action: &str, resource: &str| AuthzPolicy {
            effect: Effect::Deny,
            ..rule("db_engineer", action, resource)
        };
        let read = VaultRight::ReadSecret;
        // Alone, it takes away what it names and nothing else.
        let svc = vault(vec![deny("*", "env/prod/ai/*")]);
        assert!(!may(&svc, "dana", READ, read, "env/prod/ai/KEY").await);
        assert!(may(&svc, "dana", READ, read, "env/prod/postgres/DSN").await);
        assert!(may(&svc, "ali", READ, read, "env/prod/ai/KEY").await);
        // It wins over a wider allow.
        let svc = vault(vec![
            rule("db_engineer", "vault.secret.read", "env/*"),
            deny("vault.secret.read", "env/prod/ai/*"),
        ]);
        assert!(!may(&svc, "dana", READ, read, "env/prod/ai/KEY").await);
        assert!(may(&svc, "dana", READ, read, "env/prod/postgres/DSN").await);
    }
}
