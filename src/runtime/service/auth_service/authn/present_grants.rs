//! A role taken away ends its rights at the next call, not when the access
//! token expires.
//!
//! The roles and scopes in a person's own sign-in token are a copy of the role
//! bindings at issue time. Each call keeps of them only what the bindings still
//! give, read from the policy snapshot in memory: no database round trip. A call
//! never gains anything here; a role granted after the token was issued arrives
//! with the next token.
//!
//! Left as the token says it:
//! * service accounts, API keys and delegated job tokens, whose rights are
//!   re-checked against their durable grant;
//! * tokens of another issuer, whose roles need not be stored in UDB;
//! * a node whose snapshot was not read from the durable store, which holds no
//!   binding and must not take that for "no role".
//!
//! A platform admin whose role is gone is refused outright
//! (`platform_admin_still_bound`).

use super::*;
use crate::runtime::credential_layer::VerifiedPrincipal;
use crate::runtime::security::SecurityClaims;
use crate::runtime::service::method_security::{is_person_bearer, is_person_sign_in};

impl AuthnServiceImpl {
    /// Drop from a person's own sign-in the roles, and the scopes roles gave,
    /// that the present role bindings no longer give.
    ///
    /// Before anything is dropped the snapshot is brought up to date if a newer
    /// revision is stored: a role granted on another node must not be taken for one
    /// that is gone. Only such a call costs the revision read.
    pub(crate) async fn narrow_to_present_grants(&self, principal: &mut VerifiedPrincipal) {
        if !is_person_bearer(principal)
            || !is_person_sign_in(principal.credential_type, &principal.credential_id)
        {
            return;
        }
        let loaded = self
            .authz_snapshot
            .as_ref()
            .is_some_and(|cell| cell.load().loaded_from_store());
        if !loaded {
            return;
        }
        // Every scope of a person's token came from a role, so the present
        // projection is the whole of what may stay.
        let present = || {
            self.resolve_effective_grants(
                &principal.subject,
                &principal.tenant_id,
                &principal.project_id,
            )
        };
        let (mut scopes, mut roles) = present();
        let all_there = principal.roles.iter().all(|role| roles.contains(role))
            && principal.scopes.iter().all(|scope| scopes.contains(scope));
        if all_there {
            return;
        }
        self.reload_snapshot_if_stale().await;
        (scopes, roles) = present();
        principal.roles.retain(|role| roles.contains(role));
        principal.scopes.retain(|scope| scopes.contains(scope));
    }

    /// The scopes and roles a verified token still stands for, for the answers
    /// that report them to a gateway.
    pub(super) async fn present_token_grants(
        &self,
        claims: &SecurityClaims,
    ) -> (Vec<String>, Vec<String>) {
        let mut principal = VerifiedPrincipal::from_verified_bearer_claims(claims);
        self.narrow_to_present_grants(&mut principal).await;
        (principal.scopes, principal.roles)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::authz::{AuthzSnapshot, RoleBinding, RoleTokenScopes};

    fn service(version: &str, bound: &[&str]) -> AuthnServiceImpl {
        let snapshot = AuthzSnapshot {
            version: version.to_string(),
            role_bindings: bound
                .iter()
                .map(|role| RoleBinding {
                    subject: "user-1".to_string(),
                    role: role.to_string(),
                    tenant: "acme".to_string(),
                    project: String::new(),
                })
                .collect(),
            role_token_scopes: ["doctor", "nurse"]
                .iter()
                .map(|role| RoleTokenScopes {
                    role: role.to_string(),
                    tenant: "acme".to_string(),
                    project: String::new(),
                    scopes: vec![format!("udb:{role}:read")],
                })
                .collect(),
            ..AuthzSnapshot::default()
        };
        AuthnServiceImpl::new(AuthnConfig::default(), SecurityConfig::default())
            .with_authz_snapshot(Some(Arc::new(arc_swap::ArcSwap::from_pointee(snapshot))))
    }

    /// A token issued while the person was both doctor and nurse.
    fn person(jti: &str) -> SecurityClaims {
        SecurityClaims {
            sub: Some("user-1".to_string()),
            tenant_id: Some("acme".to_string()),
            jti: Some(jti.to_string()),
            roles: Some(vec!["doctor".to_string(), "nurse".to_string()]),
            scopes: Some(vec![
                "udb:doctor:read".to_string(),
                "udb:nurse:read".to_string(),
            ]),
            ..Default::default()
        }
    }

    async fn after(svc: &AuthnServiceImpl, claims: &SecurityClaims) -> (Vec<String>, Vec<String>) {
        svc.present_token_grants(claims).await
    }

    #[tokio::test]
    async fn a_removed_role_takes_its_scopes_with_it() {
        let svc = service("pg-test", &["nurse"]);
        for jti in ["sessh_1", "rtf_1"] {
            let (scopes, roles) = after(&svc, &person(jti)).await;
            assert_eq!(roles, ["nurse"]);
            assert_eq!(scopes, ["udb:nurse:read"]);
        }
        let (scopes, roles) = after(&service("pg-test", &[]), &person("rtf_1")).await;
        assert!(roles.is_empty() && scopes.is_empty());
    }

    #[tokio::test]
    async fn a_call_never_gains_a_role_the_token_does_not_have() {
        let svc = service("pg-test", &["doctor", "nurse"]);
        let mut claims = person("rtf_1");
        claims.roles = Some(vec!["doctor".to_string()]);
        claims.scopes = Some(vec!["udb:doctor:read".to_string()]);
        let (scopes, roles) = after(&svc, &claims).await;
        assert_eq!(roles, ["doctor"]);
        assert_eq!(scopes, ["udb:doctor:read"]);
    }

    #[tokio::test]
    async fn other_credentials_and_an_unread_snapshot_keep_the_token() {
        let svc = service("pg-test", &[]);
        async fn untouched(svc: &AuthnServiceImpl, claims: SecurityClaims) {
            let (scopes, roles) = after(svc, &claims).await;
            assert_eq!(roles.len(), 2, "{claims:?}");
            assert_eq!(scopes.len(), 2, "{claims:?}");
        }
        // Another issuer's token.
        untouched(&svc, person("issued-elsewhere")).await;
        // A service account.
        let mut account = person("rtf_1");
        account.service_identity = Some("spiffe://acme/svc".to_string());
        untouched(&svc, account).await;
        // An exchanged API key.
        let mut key = person("apikey_udbk");
        key.auth_method = Some("api_key".to_string());
        untouched(&svc, key).await;
        // No role binding was ever read.
        untouched(&service("", &[]), person("rtf_1")).await;
    }
}
