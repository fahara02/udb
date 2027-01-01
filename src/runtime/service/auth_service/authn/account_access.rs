//! Who a served call may act on.
//!
//! The method-security gate checks that a caller holds a method's scope. It
//! never sees whose account the request body names, so every handler that acts
//! on an account asks here:
//!
//! * a person may act on their own account;
//! * acting on somebody else's account takes an admin scope or a service
//!   account, and the account must be in the caller's tenant. A method's own
//!   scope is NOT an admin permission: it is what lets a person use the method
//!   for themselves;
//! * nobody below platform authority may change the credentials of an account
//!   that has it, or a tenant owner could take such an account over.
//!
//! In-process callers have no claim context and are not limited.

use super::*;
use crate::runtime::service::method_security::{
    VerifiedClaimContext, claim_context_present, current_claim_context,
    enforce_body_tenant_matches_claim, is_platform_authority_role, is_platform_authority_scope,
};

/// Wrong passwords or second-factor codes in a row before an account is locked.
pub(super) const MAX_FAILED_LOGINS: i32 = 5;
/// How long such a lock lasts.
pub(super) const LOCKOUT_SECONDS: u64 = 15 * 60;

/// A credential proof that failed, for [`AuthnServiceImpl::record_failed_proof`].
pub(super) struct FailedProof<'a> {
    pub operation: &'static str,
    /// Empty for the password step of a sign-in.
    pub stage: &'static str,
    pub reason_code: &'static str,
    pub auth_method: &'static str,
    pub ip_address: &'a str,
    pub user_agent: &'a str,
}

fn account_access_denied(policy: &'static str, message: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        "account_access",
        policy,
        message,
    )
}

fn is_own_account(ctx: &VerifiedClaimContext, user_id: &str) -> bool {
    ctx.authenticated && !ctx.subject.trim().is_empty() && ctx.subject.trim() == user_id.trim()
}

/// Whether the caller may act on accounts other than its own.
fn may_act_for_others(ctx: &VerifiedClaimContext) -> bool {
    ctx.has_admin_scope() || ctx.is_service_account()
}

/// Whether `held` grants the scope `wanted`. A broad scope never grants
/// platform authority or the right to change a project's schema, which must be
/// held by name.
fn scope_is_held(held: &[String], wanted: &str) -> bool {
    let wanted = wanted.trim();
    held.iter()
        .any(|scope| scope.trim().eq_ignore_ascii_case(wanted))
        || (wanted.starts_with("udb:")
            && !is_platform_authority_scope(wanted)
            && !crate::runtime::service::schema_permission::is_schema_permission_scope(wanted)
            && held
                .iter()
                .any(|scope| matches!(scope.trim(), "*" | "udb:*")))
}

impl AuthnServiceImpl {
    /// The caller may use a per-account method on `user_id`: their own account,
    /// or another one in their tenant when they are an admin or a service
    /// account.
    pub(super) async fn authorize_target_user(&self, user_id: &str) -> Result<(), Status> {
        if !claim_context_present() {
            return Ok(());
        }
        let ctx = current_claim_context();
        if ctx.is_cross_tenant_admin() || is_own_account(&ctx, user_id) {
            return Ok(());
        }
        if !may_act_for_others(&ctx) {
            tracing::warn!(
                target: "udb.audit.authz",
                subject = %ctx.subject,
                claim_tenant = %ctx.tenant_id,
                target_user = %user_id,
                "DENY: a signed-in user may only act on their own account"
            );
            return Err(account_access_denied(
                "own_account_only",
                "a signed-in user may only act on their own account; acting on another \
                 account takes an admin scope (udb:admin or udb:auth:admin)",
            ));
        }
        self.authorize_tenant_account(user_id).await
    }

    /// [`Self::authorize_target_user`] for a method that adds, replaces or
    /// removes a way to sign in. A service account is the sign-in backend of its
    /// tenant and keeps acting for all of the tenant's people.
    pub(super) async fn authorize_credential_target(&self, user_id: &str) -> Result<(), Status> {
        self.authorize_target_user(user_id).await?;
        if claim_context_present() && current_claim_context().is_service_account() {
            return Ok(());
        }
        self.refuse_platform_authority_target(user_id).await
    }

    /// The account must be in the caller's tenant. For the admin methods, whose
    /// scope is itself the permission to act on other accounts.
    pub(super) async fn authorize_tenant_account(&self, user_id: &str) -> Result<(), Status> {
        if !claim_context_present() {
            return Ok(());
        }
        let ctx = current_claim_context();
        if ctx.is_cross_tenant_admin() || is_own_account(&ctx, user_id) {
            return Ok(());
        }
        let target = self
            .users
            .get_user_by_id(user_id)
            .await
            .map_err(|err| authn_internal_status("authorize_target_user_load", err.to_string()))?
            .ok_or_else(authn_user_not_found_status)?;
        enforce_body_tenant_matches_claim(&ctx, &target.tenant_id, &target.project_id)
    }

    /// Refuse a caller without platform authority when `user_id` has it. Their
    /// own account is never refused.
    pub(super) async fn refuse_platform_authority_target(
        &self,
        user_id: &str,
    ) -> Result<(), Status> {
        if !claim_context_present() {
            return Ok(());
        }
        let ctx = current_claim_context();
        if ctx.is_cross_tenant_admin()
            || is_own_account(&ctx, user_id)
            || !self.holds_platform_authority(user_id)
        {
            return Ok(());
        }
        tracing::warn!(
            target: "udb.audit.authz",
            subject = %ctx.subject,
            claim_tenant = %ctx.tenant_id,
            target_user = %user_id,
            "DENY: the target account holds platform authority and the caller does not"
        );
        Err(account_access_denied(
            "platform_account_protected",
            "this account holds platform authority; only a platform admin may do this to it",
        ))
    }

    /// Whether any role bound to `user_id`, in any tenant, carries platform
    /// authority by its code or by the token scopes configured for it.
    fn holds_platform_authority(&self, user_id: &str) -> bool {
        let Some(cell) = self.authz_snapshot.as_ref() else {
            return false;
        };
        let user_id = user_id.trim();
        let snapshot = cell.load();
        snapshot
            .role_bindings
            .iter()
            .filter(|binding| binding.subject.as_str() == user_id)
            .any(|binding| {
                is_platform_authority_role(&binding.role)
                    || snapshot.role_token_scopes.iter().any(|configured| {
                        configured.role == binding.role
                            && configured.tenant == binding.tenant
                            && (configured.project.is_empty()
                                || configured.project == binding.project)
                            && configured
                                .scopes
                                .iter()
                                .any(|scope| is_platform_authority_scope(scope))
                    })
            })
    }

    /// The principal a served CreateSession may open a session for. The request
    /// names an account; what the session carries is decided here from that
    /// account, and anything the request claims beyond it is refused.
    pub(super) async fn authorize_session_principal(
        &self,
        mut principal: authn_pb::Principal,
    ) -> Result<authn_pb::Principal, Status> {
        if !claim_context_present() {
            return Ok(principal);
        }
        let ctx = current_claim_context();
        let user_id = [&principal.user_id, &principal.principal_id]
            .into_iter()
            .map(|id| id.trim())
            .find(|id| !id.is_empty())
            .unwrap_or_default()
            .to_string();
        if user_id.is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "principal.user_id is required",
                [("principal.user_id", "must name the account to sign in")],
            ));
        }
        if !principal.principal_id.trim().is_empty() && principal.principal_id.trim() != user_id {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "principal.principal_id and principal.user_id name different accounts",
                [("principal.principal_id", "must equal principal.user_id")],
            ));
        }
        self.authorize_target_user(&user_id).await?;
        // A session IS a credential, so no caller is exempt, not even a service
        // account.
        self.refuse_platform_authority_target(&user_id).await?;
        let user = self
            .users
            .get_user_by_id(&user_id)
            .await
            .map_err(|err| authn_internal_status("create_session_user_load", err.to_string()))?
            .ok_or_else(authn_user_not_found_status)?;
        if !user.status.is_active() || user.password_change_required_at_unix > 0 {
            return Err(account_access_denied(
                "session_account_active",
                "a session can only be created for an active account",
            ));
        }
        for (field, asked, actual) in [
            ("tenant", &principal.tenant_id, &user.tenant_id),
            ("project", &principal.project_id, &user.project_id),
        ] {
            if !asked.trim().is_empty() && asked.trim() != actual.trim() {
                return Err(account_access_denied(
                    "session_principal_matches_account",
                    if field == "tenant" {
                        "principal.tenant_id is not the account's tenant"
                    } else {
                        "principal.project_id is not the account's project"
                    },
                ));
            }
        }
        let (held_scopes, held_roles, service_identity) =
            if user.account_kind == AccountKind::ServiceAccount {
                if !is_own_account(&ctx, &user_id) || !ctx.is_service_account() {
                    return Err(account_access_denied(
                        "session_service_account_self",
                        "only a service account itself may create a session for it",
                    ));
                }
                (
                    ctx.scopes.clone(),
                    ctx.roles.clone(),
                    ctx.service_identity.clone(),
                )
            } else {
                let (scopes, roles) =
                    self.resolve_effective_grants(&user_id, &user.tenant_id, &user.project_id);
                (scopes, roles, String::new())
            };
        if !principal.service_identity.trim().is_empty()
            && principal.service_identity.trim() != service_identity.trim()
        {
            return Err(account_access_denied(
                "session_principal_matches_account",
                "principal.service_identity is not the account's service identity",
            ));
        }
        if principal
            .scopes
            .iter()
            .any(|scope| !scope_is_held(&held_scopes, scope))
            || principal
                .roles
                .iter()
                .any(|role| !held_roles.iter().any(|held| held.trim() == role.trim()))
        {
            return Err(account_access_denied(
                "session_grants_held",
                "principal.scopes and principal.roles may only name what the account holds",
            ));
        }
        if !is_own_account(&ctx, &user_id) {
            tracing::info!(
                target: "udb.audit.authz",
                subject = %ctx.subject,
                service_identity = %ctx.service_identity,
                target_user = %user_id,
                "session created for another account"
            );
        }
        principal.principal_id = user_id.clone();
        principal.user_id = user_id;
        principal.tenant_id = user.tenant_id;
        principal.project_id = user.project_id;
        principal.service_identity = service_identity;
        Ok(principal)
    }

    /// Count a wrong password or second-factor code against `user`, lock the
    /// account at [`MAX_FAILED_LOGINS`], and audit both.
    pub(super) async fn record_failed_proof(
        &self,
        mut user: UserRecord,
        proof: FailedProof<'_>,
        now: u64,
    ) -> Result<(), Status> {
        user.failed_login_count += 1;
        let attempt_count = user.failed_login_count;
        let now_locked = attempt_count >= MAX_FAILED_LOGINS;
        if now_locked {
            user.locked_until_unix = now + LOCKOUT_SECONDS;
            user.failed_login_count = 0;
        }
        user.updated_at_unix = now;
        let locked_until_unix = user.locked_until_unix;
        let user_id = user.user_id.clone();
        let tenant_id = user.tenant_id.clone();
        self.users
            .put_user(user)
            .await
            .map_err(|err| authn_internal_status("failed_proof_update", err.to_string()))?;
        let envelope = |operation: &str, outcome: &str, reason_code: &str| ComplianceEnvelope {
            actor: user_id.clone(),
            target_resource: user_id.clone(),
            operation: operation.to_string(),
            outcome: outcome.to_string(),
            reason_code: reason_code.to_string(),
            auth_method: proof.auth_method.to_string(),
            source_ip: proof.ip_address.to_string(),
            user_agent: proof.user_agent.to_string(),
            ..ComplianceEnvelope::default()
        };
        let mut body = serde_json::json!({
            "user_id": user_id.clone(),
            "attempt_count": attempt_count,
            "ip_address": proof.ip_address,
            "locked": now_locked,
        });
        if !proof.stage.is_empty() {
            body["stage"] = serde_json::Value::String(proof.stage.to_string());
        }
        self.emit_event(
            AuthEvent::new(
                topics::LOGIN_FAILED,
                user_id.clone(),
                tenant_id.clone(),
                body,
            )
            .with_correlation(format!("login_failed:{user_id}"))
            .with_compliance(envelope(proof.operation, "failure", proof.reason_code)),
        )
        .await;
        if now_locked {
            self.metrics.record_auth_lockout();
            self.emit_event(
                AuthEvent::new(
                    topics::USER_LOCKED,
                    user_id.clone(),
                    tenant_id,
                    serde_json::json!({
                        "user_id": user_id.clone(),
                        "attempt_count": attempt_count,
                        "ip_address": proof.ip_address,
                        "locked_until_unix": locked_until_unix,
                    }),
                )
                .with_correlation(format!("user_locked:{user_id}"))
                .with_compliance(envelope("lock", "success", "max_failed_logins")),
            )
            .await;
        }
        Ok(())
    }

    /// A correct proof ends the row of wrong ones. Writes only when there was one.
    pub(super) async fn clear_failed_proofs(
        &self,
        user: &mut UserRecord,
        now: u64,
    ) -> Result<(), Status> {
        if user.failed_login_count == 0 {
            return Ok(());
        }
        user.failed_login_count = 0;
        user.updated_at_unix = now;
        self.users
            .put_user(user.clone())
            .await
            .map_err(|err| authn_internal_status("failed_proof_clear", err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::scope_is_held;

    #[test]
    fn a_broad_scope_never_grants_platform_authority() {
        let held = vec!["udb:*".to_string(), "orders:read".to_string()];
        assert!(scope_is_held(&held, "udb:read"));
        assert!(scope_is_held(&held, "orders:read"));
        assert!(!scope_is_held(&held, "orders:write"));
        assert!(!scope_is_held(&held, "udb:platform_admin"));
        assert!(!scope_is_held(&held, "udb:schema:migrate:shop"));
        assert!(!scope_is_held(&[], "udb:read"));
    }
}
