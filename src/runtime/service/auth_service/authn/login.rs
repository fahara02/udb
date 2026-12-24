//! Credential authentication: the multi-credential `Authenticate` probe, the
//! interactive `Login` (password + MFA second factor), and the password
//! change / forgot / reset flows.

use super::*;

fn login_invalid_fields<I, F, D>(message: impl Into<String>, fields: I) -> Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    crate::runtime::executor_utils::invalid_argument_fields(message, fields)
}

fn oidc_feature_required_status() -> Status {
    authn_capability_status(
        "oidc_authentication",
        "oidc_feature",
        "OIDC authentication requires building UDB with the `oidc` feature",
    )
}

#[derive(Debug, Clone, Default)]
struct PasswordLoginGrants {
    scopes: Vec<String>,
    roles: Vec<String>,
    service_identity: String,
}

/// The per-path inputs of [`AuthnServiceImpl::complete_sign_in`].
pub(super) struct SignIn<'a> {
    pub device_name: &'a str,
    pub ip_address: &'a str,
    pub user_agent: &'a str,
    /// Client device fingerprint; empty when the client sent none.
    pub device_id: &'a str,
    /// Scopes the caller asked for (`x-scopes`), narrowed by the user's grants.
    pub requested_scopes: &'a [String],
    /// Stamped into the token's `auth_method` claim; drives `acr`.
    pub token_auth_method: &'static str,
    /// The compliance record's `auth_method` and `reason_code`.
    pub audit_auth_method: &'static str,
    pub audit_reason_code: &'static str,
    /// Written back when opening the session fails, undoing the caller's own
    /// pre-session user update (the password path's attempt counters).
    pub restore_on_failure: Option<authn::UserRecord>,
}

fn requested_scopes_from_metadata(metadata: &tonic::metadata::MetadataMap) -> Vec<String> {
    metadata
        .get("x-scopes")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .map(ToString::to_string)
        .fold(Vec::new(), |mut acc, scope| {
            if !acc.contains(&scope) {
                acc.push(scope);
            }
            acc
        })
}

fn service_scope_policy_status(message: &'static str) -> Status {
    login_policy_status_with_code("password_login", "service_account_scope_grant", message)
}
fn tenant_mfa_enrollment_required_status() -> Status {
    crate::runtime::executor_utils::policy_status(
        "password_login",
        "tenant_mfa_enrollment_required",
        "MFA enrollment required by tenant policy",
    )
}

fn login_policy_status_with_code(
    operation: impl Into<String>,
    policy_decision_id: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        operation,
        policy_decision_id,
        message,
    )
}

fn login_internal_status(operation: impl Into<String>, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authn", operation, message)
}

fn password_login_user_active_status() -> Status {
    login_policy_status_with_code("password_login", "user_not_active", "user is not active")
}

/// The account holds an admin-issued temporary password: FAILED_PRECONDITION
/// `UDB_PASSWORD_CHANGE_REQUIRED`, and no token.
pub(super) fn password_change_required_status() -> Status {
    crate::runtime::error_reasons::Refusal::new(
        crate::runtime::error_reasons::PASSWORD_CHANGE_REQUIRED,
        "this account has a temporary password set by an admin: replace it with \
         CompleteRequiredPasswordChange (the temporary password and a new one), then log in",
    )
    .into_status()
}

/// Whether an `Authenticate` call spends the caller's public bootstrap budget.
/// Exchanging an API key or an external token for a bearer does, and so does a
/// call that names no credential at all. Validating a bearer or a session id
/// does not: neither can be guessed, and it is what a gateway calls for every
/// request it serves. A call that carries an exchange credential next to a
/// bearer counts, since the handler serves the exchange first.
fn authenticate_counts_against_public_budget(req: &authn_pb::AuthnRequest) -> bool {
    let exchanges = !req.api_key.trim().is_empty()
        || !req.external_token.trim().is_empty()
        || !req.external_provider_id.trim().is_empty();
    let validates = !req.bearer_token.trim().is_empty() || !req.session_id.trim().is_empty();
    exchanges || !validates
}

fn password_change_otp_verified_status() -> Status {
    login_policy_status_with_code(
        "change_password",
        "password_change_otp_verified",
        "password-change OTP is not verified",
    )
}

fn reset_password_request_valid_status() -> Status {
    login_policy_status_with_code(
        "reset_password",
        "reset_request_valid",
        "invalid reset request",
    )
}

impl AuthnServiceImpl {
    /// Service-account password login resolves only through the typed durable
    /// grant. Legacy profile attributes are migration input, never a parallel
    /// runtime authority. The bearer's roles are the account's role bindings
    /// minus every code a workload credential may never carry; its scopes come
    /// only from the grant.
    async fn resolve_password_login_grants_with_typed(
        &self,
        user: &UserRecord,
        requested_scopes: &[String],
        typed_grant: Option<&super::super::grants::GrantRecord>,
    ) -> Result<PasswordLoginGrants, Status> {
        if user.account_kind != authn::AccountKind::ServiceAccount {
            let (scopes, roles) =
                self.resolve_effective_grants(&user.user_id, &user.tenant_id, &user.project_id);
            return Ok(PasswordLoginGrants {
                scopes,
                roles,
                service_identity: String::new(),
            });
        }

        if let Some(grant) = typed_grant {
            if !grant.status.eq_ignore_ascii_case("ACTIVE") {
                return Err(service_scope_policy_status(
                    "service account grant is revoked",
                ));
            }
            if grant.tenant_id.trim() != user.tenant_id.trim()
                || grant.project_id.trim() != user.project_id.trim()
                || grant.service_identity.trim().is_empty()
            {
                return Err(service_scope_policy_status(
                    "service account grant lineage does not match the active account",
                ));
            }
            let scopes =
                super::super::grants::validate_service_scopes(requested_scopes, &grant.scopes)?;
            let roles = self
                .service_account_bearer_roles(
                    &user.user_id,
                    &user.tenant_id,
                    &user.project_id,
                    "password_login",
                )
                .await;
            return Ok(PasswordLoginGrants {
                scopes,
                roles,
                service_identity: grant.service_identity.clone(),
            });
        }

        Err(service_scope_policy_status(
            "service account has no active typed grant; run `udb auth migrate-grants` or create a grant",
        ))
    }
    pub(super) async fn authenticate_impl(
        &self,
        request: Request<authn_pb::AuthnRequest>,
    ) -> Result<Response<authn_pb::AuthnResponse>, Status> {
        // The gate defers this RPC's public budgets to here, where the credential
        // form is known: exchanges count, bearer and session validation does not.
        if authenticate_counts_against_public_budget(request.get_ref()) {
            crate::runtime::service::method_security::enforce_deferred_public_limits(
                crate::runtime::service::method_security::AUTHENTICATE_PATH,
                request.metadata(),
                request.remote_addr(),
            )?;
        }
        let req = request.into_inner();
        let now = now_unix();

        // API/service key.
        if !req.api_key.trim().is_empty() {
            let rec = authn::validate_api_key(
                self.api_keys.as_ref(),
                &req.api_key,
                &self.api_key_hash_key(),
                now,
            )
            .await
            .map_err(|err| login_internal_status("authenticate_api_key", err.to_string()))?
            .ok_or_else(|| {
                crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                )
            })?;
            // CRIT-4: attenuate the key's stored scopes against the owner's
            // CURRENT typed grant — the same live check the data-plane
            // credential layer applies. A revoked/replaced grant or inactive
            // owner invalidates the key here too; the exchanged bearer can
            // never carry scopes wider than the live grant.
            let rec = {
                let mut rec = rec;
                let pool = self.require_pool()?;
                match super::super::grants::attenuate_key_scopes_against_grant(
                    pool,
                    &rec.tenant_id,
                    &rec.principal_id,
                    rec.grant_revision,
                    &rec.scopes,
                )
                .await
                {
                    Ok(Some(effective)) => rec.scopes = effective,
                    Ok(None) => {
                        return Err(crate::runtime::executor_utils::unauthenticated_status(
                            "invalid_credential",
                            "invalid credential",
                        ));
                    }
                    Err(error) => {
                        return Err(login_internal_status("authenticate_api_key", error));
                    }
                }
                rec
            };
            // An API key always authenticates as its own tenant. A tenant hint that names
            // another one used to be ignored, so a caller believed it had picked a tenant it
            // never got. Refuse it: an empty hint, or one naming the key's tenant by id or
            // code, is fine.
            let hint = req.tenant_hint.trim();
            if !hint.is_empty()
                && !self
                    .resolve_sign_in_tenant(hint)
                    .await
                    .eq_ignore_ascii_case(rec.tenant_id.trim())
            {
                tracing::warn!(
                    target: "udb.audit.authn",
                    tenant_hint = %hint,
                    key_tenant = %rec.tenant_id,
                    "Authenticate: the API key's tenant differs from the tenant hint; refused"
                );
                return Err(login_invalid_fields(
                    format!(
                        "tenant_hint '{hint}' does not name this API key's tenant; an API key \
                         always authenticates as its own tenant ({}). Send no tenant hint, or \
                         that tenant's id or code",
                        rec.tenant_id
                    ),
                    [(
                        "tenant_hint",
                        format!("must be empty or name tenant {}", rec.tenant_id),
                    )],
                ));
            }
            let mut principal = principal_from_api_key(&rec);
            let mut requested_scopes = req.requested_scopes.clone();
            requested_scopes.retain(|scope| !scope.trim().is_empty());
            requested_scopes.dedup();
            let token_scopes = if requested_scopes.is_empty() {
                rec.scopes.clone()
            } else {
                for requested in &requested_scopes {
                    if !rec.scopes.contains(requested) {
                        return Err(crate::runtime::executor_utils::policy_status_with_code(
                            tonic::Code::PermissionDenied,
                            "login",
                            "api_key_scope_not_granted",
                            "requested API-key scope is not granted to this key",
                        ));
                    }
                }
                requested_scopes
            };
            principal.scopes = token_scopes.clone();
            // The owner's bound roles ride the exchanged bearer (filtered:
            // never a platform / owner / admin / break-glass code); the scopes
            // stay the grant-attenuated key scopes above.
            let roles = self
                .service_account_bearer_roles(
                    &rec.principal_id,
                    &rec.tenant_id,
                    &rec.project_id,
                    "api_key_exchange",
                )
                .await;
            principal.roles = roles.clone();
            let (access_token, access_exp) = self.issue_access_token(
                &rec.principal_id,
                &rec.tenant_id,
                &rec.project_id,
                &token_scopes,
                &roles,
                &rec.service_identity,
                &format!("apikey_{}", rec.key_prefix),
                "api_key",
                authn_entity_pb::AccountKind::ServiceAccount as i32,
                now,
            );
            let expires_at_unix = if access_exp > 0 {
                access_exp
            } else {
                rec.expires_at_unix as i64
            };
            // The key owner's live row names the account (one primary-key read,
            // uncached so a rename or suspension is never served stale).
            let owner = self.load_subject_user(&rec.principal_id).await?;
            return Ok(Response::new(authn_pb::AuthnResponse {
                principal: Some(authn_principal_to_pb_for_user(
                    &principal,
                    expires_at_unix,
                    authn_entity_pb::AccountKind::ServiceAccount as i32,
                    owner.as_ref(),
                )),
                session_id: String::new(),
                access_token,
                expires_at_unix,
                relationship_version: String::new(),
                warnings: Vec::new(),
            }));
        }

        // Server-side session.
        if !req.session_id.trim().is_empty() {
            let rec = authn::validate_session(
                self.sessions.as_ref(),
                &req.session_id,
                &self.hash_key(),
                now,
                self.config.session_idle_ttl_secs,
            )
            .await
            .map_err(|err| login_internal_status("authenticate_session", err.to_string()))?
            .ok_or_else(|| {
                crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                )
            })?;
            let principal = principal_from_session(&rec);
            let user = self.load_subject_user(&rec.user_id).await?;
            // A session outlives nothing its user lost: a suspended, locked or
            // deactivated account is refused here as on password sign-in.
            // So is an account an admin gave a temporary password.
            if user.as_ref().is_some_and(|user| {
                (user.status != crate::runtime::authn::AccountStatus::Active
                    && user.status != crate::runtime::authn::AccountStatus::PendingVerification)
                    || user.password_change_required_at_unix > 0
            }) {
                return Err(crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                ));
            }
            return Ok(Response::new(authn_pb::AuthnResponse {
                principal: Some(authn_principal_to_pb_for_user(
                    &principal,
                    rec.expires_at_unix as i64,
                    // A server-side session record does not persist the account
                    // classification, so it stays UNSPECIFIED on this path.
                    authn_entity_pb::AccountKind::Unspecified as i32,
                    user.as_ref(),
                )),
                session_id: String::new(),
                access_token: String::new(),
                expires_at_unix: rec.expires_at_unix as i64,
                relationship_version: rec.relationship_version,
                warnings: Vec::new(),
            }));
        }

        if req.credential_type == authn_entity_pb::AuthCredentialType::OidcToken as i32 {
            #[cfg(feature = "oidc")]
            {
                let principal = self.authenticate_oidc_token(&req).await?;
                return Ok(Response::new(authn_pb::AuthnResponse {
                    principal: Some(authn_principal_to_pb(
                        &principal,
                        0,
                        authn_entity_pb::AccountKind::Unspecified as i32,
                    )),
                    session_id: String::new(),
                    access_token: String::new(),
                    expires_at_unix: 0,
                    relationship_version: String::new(),
                    warnings: vec![
                        "OIDC ID token verified via provider discovery and JWKS".to_string(),
                    ],
                }));
            }
            #[cfg(not(feature = "oidc"))]
            {
                return Err(oidc_feature_required_status());
            }
        }

        // Hybrid external provider: verify a signed JWT first, then map the
        // verified claims to a UDB principal. Raw JSON "claims" are not accepted
        // here; trusted PEPs must pass a bearer token validated by UDB.
        if !req.external_provider_id.trim().is_empty() {
            if req.external_token.matches('.').count() != 2 {
                return Err(crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                ));
            }
            let claims =
                validate_bearer_token(&self.security, &req.external_token).map_err(|_| {
                    crate::runtime::executor_utils::unauthenticated_status(
                        "invalid_credential",
                        "invalid credential",
                    )
                })?;
            if !req.issuer.trim().is_empty()
                && claims.iss.as_deref().unwrap_or_default() != req.issuer
            {
                return Err(crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                ));
            }
            if !req.audience.trim().is_empty()
                && self.security.jwt_audience.as_deref() != Some(req.audience.as_str())
            {
                return Err(crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_credential",
                    "invalid credential",
                ));
            }
            let subject = claims.sub.clone().unwrap_or_default();
            let verified_claims = serde_json::json!({
                "sub": subject,
                "tenant_id": claims.tenant_id.clone().unwrap_or_default(),
                "project_id": claims.project_id.clone().unwrap_or_default(),
                "scopes": claims.resolved_scopes(),
                "roles": claims.roles.clone().unwrap_or_default(),
            });
            let provider = ExternalJwtProvider::new(ExternalProviderConfig {
                provider_id: req.external_provider_id.clone(),
                ..ExternalProviderConfig::default()
            });
            let principal = provider
                .map_identity(&subject, &verified_claims.to_string())
                .map_err(|_| {
                    crate::runtime::executor_utils::unauthenticated_status(
                        "invalid_credential",
                        "invalid credential",
                    )
                })?;
            return Ok(Response::new(authn_pb::AuthnResponse {
                principal: Some(authn_principal_to_pb(
                    &principal,
                    0,
                    // External-IdP mapping does not classify the account kind;
                    // UDB authz still governs access regardless.
                    authn_entity_pb::AccountKind::Unspecified as i32,
                )),
                session_id: String::new(),
                access_token: String::new(),
                expires_at_unix: 0,
                relationship_version: String::new(),
                warnings: vec![
                    "external identity mapped; UDB authz still governs access".to_string(),
                ],
            }));
        }

        // Native UDB JWT.
        if !req.bearer_token.trim().is_empty() {
            let claims = validate_bearer_token(&self.security, &req.bearer_token).map_err(|e| {
                crate::runtime::security::bearer_refusal_status(
                    "bearer_verification_failed",
                    &e,
                    &e,
                )
            })?;
            // Phase 3: a UDB-issued JWT must still be backed by live persisted
            // state — reject it here too if the subject user was suspended or the
            // issuing session revoked (same rule as ValidateToken).
            // A gateway calls this for every request it serves, so the verdict is
            // the per-request cached one (see `verdict_cache`).
            let user = match self.jwt_persisted_state_cached(&claims, now_unix()).await? {
                // A human subject's row was already read by the check.
                super::JwtPersistedState::Valid { user: Some(user) } => Some(user),
                // Service bearers were checked against the typed grant; read
                // the account row once to name it.
                super::JwtPersistedState::Valid { user: None } => {
                    self.load_subject_user(claims.sub.as_deref().unwrap_or_default())
                        .await?
                }
                super::JwtPersistedState::Rejected => {
                    // No longer backed by live state: UDB_TOKEN_REVOKED.
                    return Err(crate::runtime::error_reasons::annotate(
                        crate::runtime::executor_utils::unauthenticated_status(
                            "subject_inactive",
                            "token subject is no longer active, or the token was revoked",
                        ),
                        crate::runtime::error_reasons::TOKEN_REVOKED,
                        None,
                        None,
                    ));
                }
            };
            let subject = claims.sub.clone().unwrap_or_default();
            // A token without a tenant (or project) claim falls back to the
            // caller's hint. The hint is unverified, so say so: the caller must
            // not treat that tenant as proven by the token.
            let mut warnings = Vec::new();
            let claim_tenant = claims.tenant_id.clone().filter(|t| !t.trim().is_empty());
            if claim_tenant.is_none() && !req.tenant_hint.trim().is_empty() {
                tracing::warn!(
                    target: "udb.audit.authn",
                    subject = %subject,
                    tenant_hint = %req.tenant_hint,
                    "Authenticate: bearer carries no tenant claim; tenant_id taken from the unverified tenant_hint"
                );
                warnings.push(
                    "tenant_id was taken from tenant_hint: the token carries no tenant claim, so the tenant is not verified"
                        .to_string(),
                );
            }
            let claim_project = claims.project_id.clone().filter(|p| !p.trim().is_empty());
            if claim_project.is_none() && !req.project_hint.trim().is_empty() {
                warnings.push(
                    "project_id was taken from project_hint: the token carries no project claim, so the project is not verified"
                        .to_string(),
                );
            }
            let principal = Principal {
                principal_id: subject.clone(),
                subject: subject.clone(),
                user_id: subject,
                service_identity: claims.service_identity.clone().unwrap_or_default(),
                tenant_id: claim_tenant.unwrap_or_else(|| req.tenant_hint.clone()),
                project_id: claim_project.unwrap_or_else(|| req.project_hint.clone()),
                scopes: claims.resolved_scopes(),
                roles: claims.roles.clone().unwrap_or_default(),
                provider_id: String::new(),
                auth_method: authn::AuthnMethod::Jwt.as_str().to_string(),
            };
            return Ok(Response::new(authn_pb::AuthnResponse {
                principal: Some(authn_principal_to_pb_for_user(
                    &principal,
                    0,
                    // Carry the account classification the login minted into the
                    // token so a service account stays assertable as one here —
                    // this is the path the enterprise SDKs read after login.
                    claims.account_kind.unwrap_or(0),
                    user.as_ref(),
                )),
                session_id: String::new(),
                access_token: String::new(),
                expires_at_unix: 0,
                relationship_version: claims.relationships_version.unwrap_or_default(),
                warnings,
            }));
        }

        Err(login_invalid_fields(
            "no credential supplied (set api_key, session_id, bearer_token, or external_provider_id+external_token)",
            [
                ("api_key", "must include one supported credential"),
                ("session_id", "must include one supported credential"),
                ("bearer_token", "must include one supported credential"),
                ("external_token", "must include one supported credential"),
            ],
        ))
    }

    pub(super) async fn login_impl(
        &self,
        request: Request<authn_pb::LoginRequest>,
    ) -> Result<Response<authn_pb::LoginResponse>, Status> {
        let requested_scopes = requested_scopes_from_metadata(request.metadata());
        let req = request.into_inner();
        let now = now_unix();
        let login_name = req.username.to_ascii_lowercase();
        let mut user = match self
            .users
            .get_user_by_username(&login_name)
            .await
            .map_err(|err| login_internal_status("password_login_user_lookup", err.to_string()))?
        {
            Some(user) => user,
            None => self
                .users
                .get_user_by_email(&login_name)
                .await
                .map_err(|err| {
                    login_internal_status("password_login_email_lookup", err.to_string())
                })?
                .ok_or_else(|| {
                    crate::runtime::executor_utils::unauthenticated_status(
                        "invalid_login",
                        "invalid username or password",
                    )
                })?,
        };
        // Brute-force lockout: reject while locked, using the same opaque
        // error as a bad password so the lock state is not an enumeration
        // oracle.
        const MAX_FAILED_LOGINS: i32 = 5;
        const LOCKOUT_SECONDS: u64 = 15 * 60;
        if user.locked_until_unix > now {
            self.metrics.record_auth_login(false);
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "invalid_login",
                "invalid username or password",
            ));
        }
        // A passwordless invite has no valid first factor. Its explicit next
        // action is password setup; do not test the random placeholder password
        // or accrue failed-login lockouts before the invited user can set one.
        if user.status == crate::runtime::authn::AccountStatus::PasswordSetupRequired {
            self.metrics.record_auth_login(false);
            return Err(crate::runtime::error_reasons::Refusal::new(
                crate::runtime::error_reasons::PASSWORD_SETUP_REQUIRED,
                "complete password setup using the emailed invitation code before logging in",
            )
            .into_status());
        }
        // For accounts with a password, the first factor is verified before any account
        // status is revealed (so a caller without the password cannot tell
        // unknown / inactive / locked accounts apart) AND before any MFA second
        // factor is considered. An MFA code (totp_code / mfa_otp_id) is purely
        // additive — it can never stand in for the password.
        if !authn::password_cpu::verify(
            &req.password,
            &self.password_hash_key(),
            &user.password_hash,
        )
        .await
        .map_err(|err| login_internal_status("password_login_verify", err))?
        {
            user.failed_login_count += 1;
            let now_locked = user.failed_login_count >= MAX_FAILED_LOGINS;
            let attempt_count = user.failed_login_count;
            if now_locked {
                user.locked_until_unix = now + LOCKOUT_SECONDS;
                user.failed_login_count = 0;
            }
            user.updated_at_unix = now;
            let locked_until_unix = user.locked_until_unix;
            let event_user_id = user.user_id.clone();
            let event_tenant = user.tenant_id.clone();
            let event_ip = req.ip_address.clone();
            let event_ua = req.user_agent.clone();
            self.users.put_user(user).await.map_err(|err| {
                login_internal_status("password_login_failed_attempt_update", err.to_string())
            })?;
            // Audit the failed credential attempt (security-sensitive).
            self.emit_event(
                AuthEvent::new(
                    topics::LOGIN_FAILED,
                    event_user_id.clone(),
                    event_tenant.clone(),
                    serde_json::json!({
                        "user_id": event_user_id.clone(),
                        "attempt_count": attempt_count,
                        "ip_address": event_ip.clone(),
                        "locked": now_locked,
                    }),
                )
                .with_correlation(format!("login_failed:{event_user_id}"))
                .with_compliance(ComplianceEnvelope {
                    actor: event_user_id.clone(),
                    target_resource: event_user_id.clone(),
                    operation: "login".to_string(),
                    outcome: "failure".to_string(),
                    reason_code: "invalid_password".to_string(),
                    auth_method: "password".to_string(),
                    source_ip: event_ip.clone(),
                    user_agent: event_ua.clone(),
                    ..ComplianceEnvelope::default()
                }),
            )
            .await;
            if now_locked {
                self.metrics.record_auth_lockout();
                self.emit_event(
                    AuthEvent::new(
                        topics::USER_LOCKED,
                        event_user_id.clone(),
                        event_tenant.clone(),
                        serde_json::json!({
                            "user_id": event_user_id.clone(),
                            "attempt_count": attempt_count,
                            "ip_address": event_ip.clone(),
                            "locked_until_unix": locked_until_unix,
                        }),
                    )
                    .with_correlation(format!("user_locked:{event_user_id}"))
                    .with_compliance(ComplianceEnvelope {
                        actor: event_user_id.clone(),
                        target_resource: event_user_id.clone(),
                        operation: "lock".to_string(),
                        outcome: "success".to_string(),
                        reason_code: "max_failed_logins".to_string(),
                        auth_method: "password".to_string(),
                        source_ip: event_ip.clone(),
                        user_agent: event_ua.clone(),
                        ..ComplianceEnvelope::default()
                    }),
                )
                .await;
            }
            self.metrics.record_auth_login(false);
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "invalid_login",
                "invalid username or password",
            ));
        }
        // Password proven — now it is safe to surface account status.
        if user.status != crate::runtime::authn::AccountStatus::Active
            && user.status != crate::runtime::authn::AccountStatus::PendingVerification
        {
            return Err(password_login_user_active_status());
        }
        // Proven password, but it is a temporary one an admin set: no token
        // until the user replaces it. Checked after the password so the refusal
        // tells a caller without the password nothing.
        if user.password_change_required_at_unix > 0 {
            self.metrics.record_auth_login(false);
            return Err(password_change_required_status());
        }
        let prior_failed_login_count = user.failed_login_count;
        let prior_locked_until_unix = user.locked_until_unix;
        let prior_last_login_at_unix = user.last_login_at_unix;
        let prior_updated_at_unix = user.updated_at_unix;
        let prior_password_hash = user.password_hash.clone();
        user.failed_login_count = 0;
        user.locked_until_unix = 0;
        user.last_login_at_unix = now;
        user.updated_at_unix = now;
        // Transparently re-hash legacy keyed-HMAC passwords with Argon2id on
        // the first successful login after the KDF upgrade.
        if authn::password_hash_needs_upgrade(&user.password_hash) {
            user.password_hash =
                authn::password_cpu::hash(&req.password, &self.password_hash_key())
                    .await
                    .map_err(|err| login_internal_status("password_login_hash_upgrade", err))?;
        }
        self.users.put_user(user.clone()).await.map_err(|err| {
            login_internal_status("password_login_success_update", err.to_string())
        })?;
        // Tenant MFA-enforcement policy: when the tenant requires MFA, a user who
        // has not yet enrolled a second factor cannot complete a password-only
        // login — they must enrol first.
        if !user.mfa_enabled
            && self
                .users
                .tenant_requires_mfa(&user.tenant_id)
                .await
                .map_err(|err| {
                    login_internal_status("password_login_tenant_mfa_policy", err.to_string())
                })?
        {
            return Err(tenant_mfa_enrollment_required_status());
        }
        // Second factor (only when the user has MFA enrolled). The password is
        // already proven above; the factor here is additive and bound to THIS
        // authenticated user — an OTP minted for another account can never
        // complete this login.
        let mut finished_with_sms = false;
        if user.mfa_enabled {
            let has_otp = !req.mfa_otp_id.trim().is_empty();
            let has_totp = !req.totp_code.trim().is_empty();
            let has_recovery = !req.recovery_code.trim().is_empty();
            let has_passkey = !req.webauthn_challenge_id.trim().is_empty();
            if !has_otp && !has_totp && !has_recovery && !has_passkey {
                // Step-1: signal MFA is required (and send the SMS code when
                // that is the factor). The client re-submits username +
                // password + the second factor on the next call.
                return self
                    .second_factor_prompt(&user, req.mfa_factor, now)
                    .await
                    .map(Response::new);
            }
            let verified = if has_recovery {
                // Single-use recovery/backup code, consumed atomically and bound
                // to this authenticated user.
                let hash = authn::hash_recovery_code(&req.recovery_code, &self.otp_hash_key()?);
                self.users
                    .consume_recovery_code(&user.user_id, &hash, now)
                    .await
                    .map_err(|err| {
                        login_internal_status(
                            "password_login_consume_recovery_code",
                            err.to_string(),
                        )
                    })?
            } else if has_passkey {
                // Passkey assertion against a StartWebAuthnAuthentication
                // challenge issued for this same user (single use).
                self.verify_webauthn_assertion_for_user(
                    &user.user_id,
                    &req.webauthn_challenge_id,
                    &req.webauthn_assertion_json,
                )
                .await?
            } else if has_otp {
                // Email/SMS one-time code: must be a LOGIN_2FA code issued to
                // this same user (the code itself is carried in totp_code).
                let code = self
                    .verify_login_code(&user, &req.mfa_otp_id, &req.totp_code, now)
                    .await?;
                finished_with_sms = code == Some(true);
                code.is_some()
            } else {
                // TOTP authenticator code verified against the enrolled secret.
                authn::totp::decrypt_secret(&user.totp_secret_hash, &self.otp_hash_key()?)
                    .map(|secret| authn::totp::verify(&secret, &req.totp_code, now))
                    .unwrap_or(false)
            };
            // A single-use recovery/backup code was consumed to satisfy MFA
            // (security-sensitive — the raw code never enters the body).
            if has_recovery && verified {
                self.emit_event(
                    AuthEvent::new(
                        topics::RECOVERY_CODE_USED,
                        user.user_id.clone(),
                        user.tenant_id.clone(),
                        serde_json::json!({
                            "user_id": user.user_id.clone(),
                            "ip_address": req.ip_address.clone(),
                        }),
                    )
                    .with_correlation(format!("recovery_code_used:{}", user.user_id))
                    .with_compliance(ComplianceEnvelope {
                        actor: user.user_id.clone(),
                        target_resource: user.user_id.clone(),
                        operation: "recovery_code_use".to_string(),
                        outcome: "success".to_string(),
                        reason_code: "recovery_code_consumed".to_string(),
                        auth_method: "recovery_code".to_string(),
                        source_ip: req.ip_address.clone(),
                        user_agent: req.user_agent.clone(),
                        ..ComplianceEnvelope::default()
                    }),
                )
                .await;
            }
            if !verified {
                self.metrics.record_auth_mfa_failure();
                self.metrics.record_auth_login(false);
                self.emit_event(
                    AuthEvent::new(
                        topics::LOGIN_FAILED,
                        user.user_id.clone(),
                        user.tenant_id.clone(),
                        serde_json::json!({
                            "user_id": user.user_id.clone(),
                            "ip_address": req.ip_address.clone(),
                            "stage": "second_factor",
                        }),
                    )
                    .with_correlation(format!("login_failed:{}", user.user_id))
                    .with_compliance(ComplianceEnvelope {
                        actor: user.user_id.clone(),
                        target_resource: user.user_id.clone(),
                        operation: "login".to_string(),
                        outcome: "failure".to_string(),
                        reason_code: "invalid_second_factor".to_string(),
                        auth_method: "mfa".to_string(),
                        source_ip: req.ip_address.clone(),
                        user_agent: req.user_agent.clone(),
                        ..ComplianceEnvelope::default()
                    }),
                )
                .await;
                return Err(crate::runtime::executor_utils::unauthenticated_status(
                    "invalid_second_factor",
                    "invalid second factor",
                ));
            }
        }
        let response = self
            .complete_sign_in(
                user.clone(),
                SignIn {
                    device_name: &req.device_name,
                    ip_address: &req.ip_address,
                    user_agent: &req.user_agent,
                    device_id: &req.device_id,
                    requested_scopes: &requested_scopes,
                    // Password plus the second factor that was verified above
                    // (`pwd_sms`, `pwd_otp`, `pwd_totp`, ...): drives
                    // `acr = aal2` and `amr`.
                    token_auth_method: if finished_with_sms {
                        "pwd_sms"
                    } else {
                        super::step_up::password_sign_in_auth_method(
                            user.mfa_enabled,
                            &req.recovery_code,
                            &req.mfa_otp_id,
                            &req.totp_code,
                        )
                    },
                    audit_auth_method: if user.mfa_enabled { "mfa" } else { "password" },
                    audit_reason_code: "credentials_verified",
                    restore_on_failure: Some({
                        let mut restored = user.clone();
                        restored.failed_login_count = prior_failed_login_count;
                        restored.locked_until_unix = prior_locked_until_unix;
                        restored.last_login_at_unix = prior_last_login_at_unix;
                        restored.updated_at_unix = prior_updated_at_unix;
                        restored.password_hash = prior_password_hash;
                        restored
                    }),
                },
                now,
            )
            .await?;
        Ok(Response::new(response))
    }

    /// Everything a successful sign-in does once the user is authenticated, for
    /// every sign-in path (password, one-time code, passkey, OIDC, invitation):
    /// resolve the role/grant scopes, open the session, emit `USER_LOGGED_IN`,
    /// sign the access token, register the device, mint the refresh family and
    /// the CSRF token. One implementation so no path issues a weaker or
    /// differently shaped credential than `Login`.
    pub(super) async fn complete_sign_in(
        &self,
        user: authn::UserRecord,
        sign_in: SignIn<'_>,
        now: u64,
    ) -> Result<authn_pb::LoginResponse, Status> {
        self.complete_sign_in_proven_at(user, sign_in, None, now)
            .await
    }

    /// [`Self::complete_sign_in`] when the user authenticated earlier than now
    /// (an approved device sign-in): `auth_time` is that time, zero or less
    /// when unknown. `None` is an ordinary sign-in, proven now.
    pub(super) async fn complete_sign_in_proven_at(
        &self,
        user: authn::UserRecord,
        sign_in: SignIn<'_>,
        auth_time: Option<i64>,
        now: u64,
    ) -> Result<authn_pb::LoginResponse, Status> {
        // An admin-issued temporary password opens no session on any path: the
        // user replaces it first (CompleteRequiredPasswordChange).
        if user.password_change_required_at_unix > 0 {
            self.metrics.record_auth_login(false);
            return Err(password_change_required_status());
        }
        self.reload_snapshot_if_unbound_and_stale(&user.user_id, &user.tenant_id, &user.project_id)
            .await;
        // Block 1 (auth_fix.md, Decision E): resolve the user's role-derived
        // grants ONCE from the warm authz snapshot and thread them into both the
        // session record (the refresh carrier) and the issued JWT below.
        // fix_plan §2.2: for a service account, the TYPED durable grant (when
        // one exists) is authoritative over profile attributes.
        let typed_grant = if user.account_kind == authn::AccountKind::ServiceAccount {
            match self.pg_pool.as_ref() {
                Some(pool) => {
                    super::super::grants::get_grant_by_user(pool, &user.tenant_id, &user.user_id)
                        .await?
                }
                None => None,
            }
        } else {
            None
        };
        let grants = self
            .resolve_password_login_grants_with_typed(
                &user,
                sign_in.requested_scopes,
                typed_grant.as_ref(),
            )
            .await?;
        let scopes = grants.scopes.clone();
        let roles = grants.roles.clone();
        let session_result = self
            .create_login_session(
                &user,
                format!(
                    "{}|{}|{}",
                    sign_in.device_name, sign_in.ip_address, sign_in.user_agent
                ),
                scopes.clone(),
                roles.clone(),
                grants.service_identity.clone(),
                now,
            )
            .await;
        let (session_id, _expires) = match session_result {
            Ok(session) => session,
            Err(err) => {
                if let Some(restored) = sign_in.restore_on_failure
                    && let Err(restore_err) = self.users.put_user(restored).await
                {
                    tracing::warn!(
                        user_id = %user.user_id,
                        error = %restore_err,
                        "failed to restore login state after session creation failure"
                    );
                }
                return Err(err);
            }
        };
        self.metrics.record_auth_login(true);
        self.emit_event(
            AuthEvent::new(
                topics::USER_LOGGED_IN,
                user.user_id.clone(),
                user.tenant_id.clone(),
                serde_json::json!({
                    "user_id": user.user_id.clone(),
                    "session_public_id": public_session_handle_from_hash(&authn::hash_secret(&session_id, &self.hash_key())),
                    "tenant_id": user.tenant_id.clone(),
                    "project_id": user.project_id.clone(),
                    "device_name": sign_in.device_name,
                    "ip_address": sign_in.ip_address,
                }),
            )
            .with_correlation(format!("login:{}", user.user_id))
            .with_compliance(ComplianceEnvelope {
                actor: user.user_id.clone(),
                actor_project: user.project_id.clone(),
                target_resource: user.user_id.clone(),
                operation: "login".to_string(),
                outcome: "success".to_string(),
                reason_code: sign_in.audit_reason_code.to_string(),
                auth_method: sign_in.audit_auth_method.to_string(),
                source_ip: sign_in.ip_address.to_string(),
                user_agent: sign_in.user_agent.to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        // Issue a short-lived signed access token when JWT signing is configured;
        // the server-side session id doubles as the refresh credential. The token
        // carries the grants resolved above so the coarse `udb:admin` gate sees
        // the admin's projected scope.
        let account_kind = super::account_kind_to_proto(user.account_kind);
        let (access_token, access_exp) = match auth_time {
            None => self.issue_access_token(
                &user.user_id,
                &user.tenant_id,
                &user.project_id,
                &scopes,
                &roles,
                &grants.service_identity,
                &session_id,
                sign_in.token_auth_method,
                account_kind,
                now,
            ),
            Some(auth_time) => self.issue_access_token_proven_at(
                &user.user_id,
                &user.tenant_id,
                &user.project_id,
                &scopes,
                &roles,
                &grants.service_identity,
                &session_id,
                sign_in.token_auth_method,
                auth_time,
                account_kind,
                now,
            ),
        };
        let access_token_expires_in = if access_exp > 0 {
            (access_exp - now as i64).max(0) as i32
        } else {
            self.config.session_ttl_secs as i32
        };
        // Phase 3 (I2.2): the refresh credential is a token-family token
        // (rt_<family>.<jti>), NOT the server-side session id. It is rotated on
        // every RefreshToken call and reuse of a superseded value revokes the
        // family. Falls back to empty when no Postgres pool backs the registry.
        // P3 (bug_report.md): register/refresh this device so ListDevices returns
        // it and RevokeDevice is reachable. `sign_in.device_id` is the client device
        // fingerprint (LoginRequest field 7 on the password path). Best-effort; empty when no fingerprint.
        let login_device_id = self
            .register_login_device(
                &user.user_id,
                &user.tenant_id,
                &user.project_id,
                sign_in.device_id,
                sign_in.device_name,
                sign_in.ip_address,
            )
            .await
            .unwrap_or_default();
        let refresh_token = if user.account_kind == authn::AccountKind::ServiceAccount {
            String::new()
        } else {
            self.mint_refresh_family(
                &user.user_id,
                &user.user_id,
                &user.tenant_id,
                &user.project_id,
                &login_device_id,
                &session_id,
                now,
            )
            .await
            .unwrap_or_default()
        };
        let refresh_token_expires_in = if refresh_token.is_empty() {
            0
        } else {
            self.config.session_ttl_secs as i32
        };
        // CSRF token for the double-submit cookie pattern (WEB flows); bound to
        // the session and validated by `ValidateCSRF`.
        let csrf_token = self.csrf_token_for(&session_id);
        // Stable non-secret session id: the same `sesspub_…` value ValidateToken
        // and RefreshToken report for every token of this session.
        let session_public_id =
            public_session_handle_from_hash(&authn::hash_secret(&session_id, &self.hash_key()));
        Ok(authn_pb::LoginResponse {
            user_id: user.user_id,
            session_public_id,
            session_id: session_id.clone(),
            session_token: session_id,
            access_token,
            refresh_token,
            csrf_token,
            access_token_expires_in,
            refresh_token_expires_in,
            ..Default::default()
        })
    }

    pub(super) async fn change_password_impl(
        &self,
        request: Request<authn_pb::ChangePasswordRequest>,
    ) -> Result<Response<authn_pb::ChangePasswordResponse>, Status> {
        let req = request.into_inner();
        authn::PasswordPolicy::from_env()
            .validate(&req.new_password)
            .map_err(|err| {
                login_invalid_fields(
                    err,
                    [(
                        "new_password",
                        "must satisfy the configured password policy",
                    )],
                )
            })?;
        let mut user = self
            .users
            .get_user_by_id(&req.user_id)
            .await
            .map_err(|err| login_internal_status("change_password_user_load", err.to_string()))?
            .ok_or_else(super::authn_user_not_found_status)?;
        if !authn::password_cpu::verify(
            &req.current_password,
            &self.password_hash_key(),
            &user.password_hash,
        )
        .await
        .map_err(|err| login_internal_status("change_password_verify", err))?
        {
            return Err(crate::runtime::executor_utils::unauthenticated_status(
                "invalid_current_password",
                "invalid current password",
            ));
        }
        if !req.otp_id.trim().is_empty() {
            let otp = self
                .users
                .get_otp(&req.otp_id)
                .await
                .map_err(|err| login_internal_status("change_password_otp_load", err.to_string()))?
                .ok_or_else(super::authn_otp_not_found_status)?;
            // The OTP must belong to the user, be consumed, AND be of a
            // sensitive-operation / password-reset type — otherwise a consumed
            // login-2FA or email-verification OTP would satisfy the gate.
            let type_ok = otp.otp_type == authn_entity_pb::OtpType::PasswordReset as i32
                || otp.otp_type == authn_entity_pb::OtpType::SensitiveOperation as i32;
            if otp.user_id != user.user_id
                || otp.status != authn_entity_pb::OtpStatus::Used as i32
                || !type_ok
            {
                return Err(password_change_otp_verified_status());
            }
        }
        let now = now_unix();
        let event_tenant = user.tenant_id.clone();
        user.password_hash =
            authn::password_cpu::hash(&req.new_password, &self.password_hash_key())
                .await
                .map_err(|err| login_internal_status("change_password_hash", err))?;
        user.updated_at_unix = now;
        self.users
            .put_user(user)
            .await
            .map_err(|err| login_internal_status("change_password_store", err.to_string()))?;
        self.emit_event(
            AuthEvent::new(
                topics::PASSWORD_CHANGED,
                req.user_id.clone(),
                event_tenant,
                serde_json::json!({
                    "user_id": req.user_id.clone(),
                    "is_reset": false,
                    "changed_by": req.user_id.clone(),
                }),
            )
            .with_correlation(format!("password_change:{}", req.user_id))
            .with_compliance(ComplianceEnvelope {
                actor: req.user_id.clone(),
                target_resource: req.user_id.clone(),
                operation: "password_change".to_string(),
                outcome: "success".to_string(),
                reason_code: "self_service_change".to_string(),
                auth_method: "password".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authn_pb::ChangePasswordResponse {
            user_id: req.user_id,
            changed_at: timestamp_from_unix(now),
            operation_id: Uuid::new_v4().to_string(),
        }))
    }

    /// Replace an admin-issued temporary password with the user's own. Public:
    /// the account cannot hold a token yet, so the temporary password is the
    /// proof. A wrong password, an unknown name and a locked account answer
    /// alike, and count toward the same lockout as Login.
    pub(super) async fn complete_required_password_change_impl(
        &self,
        request: Request<authn_pb::CompleteRequiredPasswordChangeRequest>,
    ) -> Result<Response<authn_pb::CompleteRequiredPasswordChangeResponse>, Status> {
        let req = request.into_inner();
        authn::PasswordPolicy::from_env()
            .validate(&req.new_password)
            .map_err(|err| {
                login_invalid_fields(
                    err,
                    [(
                        "new_password",
                        "must satisfy the configured password policy",
                    )],
                )
            })?;
        if req.new_password == req.current_password {
            return Err(login_invalid_fields(
                "the new password must differ from the temporary password",
                [("new_password", "must differ from current_password")],
            ));
        }
        let invalid = || {
            crate::runtime::executor_utils::unauthenticated_status(
                "invalid_login",
                "invalid username or password",
            )
        };
        let login_name = req.username.trim().to_ascii_lowercase();
        let mut user = match self
            .users
            .get_user_by_username(&login_name)
            .await
            .map_err(|err| {
                login_internal_status("required_password_change_user_lookup", err.to_string())
            })? {
            Some(user) => user,
            None => self
                .users
                .get_user_by_email(&login_name)
                .await
                .map_err(|err| {
                    login_internal_status("required_password_change_email_lookup", err.to_string())
                })?
                .ok_or_else(invalid)?,
        };
        let now = now_unix();
        const MAX_FAILED_LOGINS: i32 = 5;
        const LOCKOUT_SECONDS: u64 = 15 * 60;
        if user.locked_until_unix > now {
            return Err(invalid());
        }
        if !authn::password_cpu::verify(
            &req.current_password,
            &self.password_hash_key(),
            &user.password_hash,
        )
        .await
        .map_err(|err| login_internal_status("required_password_change_verify", err))?
        {
            user.failed_login_count += 1;
            let locked = user.failed_login_count >= MAX_FAILED_LOGINS;
            if locked {
                user.locked_until_unix = now + LOCKOUT_SECONDS;
                user.failed_login_count = 0;
            }
            user.updated_at_unix = now;
            let user_id = user.user_id.clone();
            let tenant_id = user.tenant_id.clone();
            self.users.put_user(user).await.map_err(|err| {
                login_internal_status(
                    "required_password_change_failed_attempt_update",
                    err.to_string(),
                )
            })?;
            self.emit_event(
                AuthEvent::new(
                    topics::LOGIN_FAILED,
                    user_id.clone(),
                    tenant_id,
                    serde_json::json!({
                        "user_id": user_id.clone(),
                        "ip_address": req.ip_address.clone(),
                        "locked": locked,
                        "stage": "required_password_change",
                    }),
                )
                .with_correlation(format!("login_failed:{user_id}"))
                .with_compliance(ComplianceEnvelope {
                    actor: user_id.clone(),
                    target_resource: user_id,
                    operation: "password_change".to_string(),
                    outcome: "failure".to_string(),
                    reason_code: "invalid_password".to_string(),
                    auth_method: "password".to_string(),
                    source_ip: req.ip_address.clone(),
                    user_agent: req.user_agent.clone(),
                    ..ComplianceEnvelope::default()
                }),
            )
            .await;
            return Err(invalid());
        }
        // The password is proven: account state may now be named.
        if user.status != crate::runtime::authn::AccountStatus::Active
            && user.status != crate::runtime::authn::AccountStatus::PendingVerification
        {
            return Err(password_login_user_active_status());
        }
        if user.password_change_required_at_unix == 0 {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                "this account has no temporary password to replace; change the password with \
                 ChangePassword while signed in",
                [("username", "must name an account with a temporary password")],
            ));
        }
        user.password_hash =
            authn::password_cpu::hash(&req.new_password, &self.password_hash_key())
                .await
                .map_err(|err| login_internal_status("required_password_change_hash", err))?;
        user.failed_login_count = 0;
        user.locked_until_unix = 0;
        user.updated_at_unix = now;
        let user_id = user.user_id.clone();
        let tenant_id = user.tenant_id.clone();
        let pool = self.require_pool()?;
        let mut tx = pool.begin().await.map_err(|err| {
            login_internal_status("required_password_change_tx_begin", err.to_string())
        })?;
        self.users
            .put_user_in_tx(&mut *tx, user)
            .await
            .map_err(|err| login_internal_status("required_password_change_store", err))?;
        self.users
            .set_password_change_required_in_tx(&mut *tx, &user_id, None)
            .await
            .map_err(|err| login_internal_status("required_password_change_clear", err))?;
        self.emit_event_in_tx(
            &mut *tx,
            AuthEvent::new(
                topics::PASSWORD_CHANGED,
                user_id.clone(),
                tenant_id.clone(),
                serde_json::json!({
                    "user_id": user_id.clone(),
                    "is_reset": false,
                    "changed_by": user_id.clone(),
                    "temporary_password_replaced": true,
                    "ip_address": req.ip_address.clone(),
                }),
            )
            .with_correlation(format!("password_change:{user_id}"))
            .with_compliance(ComplianceEnvelope {
                actor: user_id.clone(),
                target_resource: user_id.clone(),
                target_tenant: tenant_id,
                operation: "password_change".to_string(),
                outcome: "success".to_string(),
                reason_code: "temporary_password_replaced".to_string(),
                auth_method: "password".to_string(),
                source_ip: req.ip_address.clone(),
                user_agent: req.user_agent.clone(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await?;
        tx.commit().await.map_err(|err| {
            login_internal_status("required_password_change_tx_commit", err.to_string())
        })?;
        Ok(Response::new(
            authn_pb::CompleteRequiredPasswordChangeResponse {
                user_id,
                changed_at: timestamp_from_unix(now),
            },
        ))
    }

    pub(super) async fn forgot_password_impl(
        &self,
        request: Request<authn_pb::ForgotPasswordRequest>,
    ) -> Result<Response<authn_pb::ForgotPasswordResponse>, Status> {
        let req = request.into_inner();
        let identifier = req.identifier.trim().to_ascii_lowercase();
        // Resolve by username, then email. The response is uniform whether or not
        // the account exists, so it is not an account-enumeration oracle.
        let user = match self
            .users
            .get_user_by_username(&identifier)
            .await
            .map_err(|err| {
                login_internal_status("forgot_password_username_lookup", err.to_string())
            })? {
            Some(u) => Some(u),
            None => self
                .users
                .get_user_by_email(&identifier)
                .await
                .map_err(|err| {
                    login_internal_status("forgot_password_email_lookup", err.to_string())
                })?,
        };
        // Cooldown: a reset requested again within UDB_OTP_COOLDOWN_SECONDS issues
        // no new code. It answers exactly like an unknown address (a refusal
        // would reveal that the account exists), and the code already sent
        // stays valid.
        let user = match user {
            Some(user) => match self
                .enforce_otp_cooldown(
                    &user.user_id,
                    authn_entity_pb::OtpType::PasswordReset as i32,
                    now_unix(),
                )
                .await
            {
                Ok(()) => Some(user),
                Err(status) if status.code() == tonic::Code::ResourceExhausted => None,
                Err(status) => return Err(status),
            },
            None => None,
        };
        let (otp_id, code) = if let Some(user) = user {
            let issued = self
                .issue_otp(
                    &user,
                    authn_entity_pb::OtpType::PasswordReset as i32,
                    format!("forgot_password:{}", user.user_id),
                    now_unix(),
                )
                .await;
            match issued {
                Ok((otp_id, code)) => {
                    // Audit the reset request (only for a real account — emitting on a
                    // miss would both leak account existence and lack a tenant/actor for
                    // the compliance envelope).
                    self.emit_event(
                        AuthEvent::new(
                            topics::PASSWORD_RESET_REQUESTED,
                            user.user_id.clone(),
                            user.tenant_id.clone(),
                            serde_json::json!({
                                "user_id": user.user_id.clone(),
                                "otp_id": otp_id.clone(),
                            }),
                        )
                        .with_correlation(format!("password_reset:{}", user.user_id))
                        .with_compliance(ComplianceEnvelope {
                            actor: user.user_id.clone(),
                            target_resource: user.user_id.clone(),
                            operation: "password_reset_request".to_string(),
                            outcome: "success".to_string(),
                            reason_code: "reset_otp_issued".to_string(),
                            auth_method: "otp".to_string(),
                            ..ComplianceEnvelope::default()
                        }),
                    )
                    .await;
                    (otp_id, code)
                }
                // Another request can win after the preflight read. Keep the
                // atomic cooldown refusal indistinguishable from an unknown
                // address, just like the earlier cooldown check.
                Err(status) if status.code() == tonic::Code::ResourceExhausted => {
                    (Uuid::new_v4().to_string(), String::new())
                }
                Err(status) => return Err(status),
            }
        } else {
            // Uniform (non-enumerating) miss branch: a throwaway otp_id and NO echo.
            (Uuid::new_v4().to_string(), String::new())
        };
        // Dev-only echo of the reset OTP under the single fail-closed gate (empty in
        // production / when the env opt-in is unset). The miss branch already carries
        // an empty `code`, so the response shape stays uniform.
        let dev_otp_code = if super::mfa::otp_dev_echo_enabled() {
            code
        } else {
            String::new()
        };
        Ok(Response::new(authn_pb::ForgotPasswordResponse {
            otp_id,
            dev_otp_code,
        }))
    }

    pub(super) async fn reset_password_impl(
        &self,
        request: Request<authn_pb::ResetPasswordRequest>,
    ) -> Result<Response<authn_pb::ResetPasswordResponse>, Status> {
        let req = request.into_inner();
        Self::require_uuid_arg(&req.otp_id, "otp_id")?;
        authn::PasswordPolicy::from_env()
            .validate(&req.new_password)
            .map_err(|err| {
                login_invalid_fields(
                    err,
                    [(
                        "new_password",
                        "must satisfy the configured password policy",
                    )],
                )
            })?;
        let now = now_unix();
        // The PASSWORD_RESET OTP is the proof of control — no current password.
        let rec = self
            .verify_otp_record(
                &req.otp_id,
                &req.code,
                Some(authn_entity_pb::OtpType::PasswordReset as i32),
                now,
            )
            .await?
            .ok_or_else(reset_password_request_valid_status)?;
        let mut user = self
            .users
            .get_user_by_id(&rec.user_id)
            .await
            .map_err(|err| login_internal_status("reset_password_user_load", err.to_string()))?
            .ok_or_else(super::authn_user_not_found_status)?;
        user.password_hash =
            authn::password_cpu::hash(&req.new_password, &self.password_hash_key())
                .await
                .map_err(|err| login_internal_status("reset_password_hash", err))?;
        user.failed_login_count = 0;
        user.locked_until_unix = 0;
        user.updated_at_unix = now;
        // An invited account is activated by setting its first password: the
        // code arrived at its email (or, for a phone-only account, by SMS at
        // its phone), which proves that address.
        let invite_proved_phone = user.status
            == crate::runtime::authn::AccountStatus::PasswordSetupRequired
            && rec.delivery_channel.eq_ignore_ascii_case("sms");
        if user.status == crate::runtime::authn::AccountStatus::PasswordSetupRequired {
            user.status = crate::runtime::authn::AccountStatus::Active;
            if user.email_verified_at_unix == 0 && !invite_proved_phone {
                user.email_verified_at_unix = now;
            }
        }
        let user_id = user.user_id.clone();
        let tenant = user.tenant_id.clone();
        // A reset code proves control of the account, and the new password is
        // the user's own: it also replaces an admin-issued temporary password.
        let had_temporary_password = user.password_change_required_at_unix > 0;
        self.users
            .put_user(user)
            .await
            .map_err(|err| login_internal_status("reset_password_store", err.to_string()))?;
        if had_temporary_password {
            let mut conn = self.require_pool()?.acquire().await.map_err(|err| {
                login_internal_status("reset_password_temporary_clear", err.to_string())
            })?;
            self.users
                .set_password_change_required_in_tx(&mut *conn, &user_id, None)
                .await
                .map_err(|err| login_internal_status("reset_password_temporary_clear", err))?;
        }
        if invite_proved_phone {
            // Proves the number the code was sent to; a number set since then
            // stays unverified.
            self.users
                .mark_phone_verified(&user_id, &rec.delivery_address, now)
                .await
                .map_err(|err| {
                    login_internal_status("reset_password_phone_verified", err.to_string())
                })?;
        }
        // Invalidate every existing session after a reset.
        let _ = self.sessions.revoke_all_for_principal(&user_id, now).await;
        self.emit_event(
            AuthEvent::new(
                topics::PASSWORD_CHANGED,
                user_id.clone(),
                tenant.clone(),
                serde_json::json!({
                    "user_id": user_id.clone(),
                    "is_reset": true,
                    "changed_by": user_id.clone(),
                }),
            )
            .with_correlation(format!("password_reset:{user_id}"))
            .with_compliance(ComplianceEnvelope {
                actor: user_id.clone(),
                target_resource: user_id.clone(),
                operation: "password_change".to_string(),
                outcome: "success".to_string(),
                reason_code: "password_reset".to_string(),
                auth_method: "otp".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        // Distinct reset-completed audit event (the reset flow proved control via
        // the PASSWORD_RESET OTP rather than the current password).
        self.emit_event(
            AuthEvent::new(
                topics::PASSWORD_RESET_COMPLETED,
                user_id.clone(),
                tenant,
                serde_json::json!({
                    "user_id": user_id.clone(),
                    "otp_id": req.otp_id.clone(),
                }),
            )
            .with_correlation(format!("password_reset:{user_id}"))
            .with_compliance(ComplianceEnvelope {
                actor: user_id.clone(),
                target_resource: user_id.clone(),
                operation: "password_reset_complete".to_string(),
                outcome: "success".to_string(),
                reason_code: "reset_otp_verified".to_string(),
                auth_method: "otp".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authn_pb::ResetPasswordResponse {
            user_id,
            changed_at_unix: now as i64,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    fn svc() -> AuthnServiceImpl {
        AuthnServiceImpl::new(
            authn::AuthnConfig::default(),
            crate::runtime::security::SecurityConfig::default(),
        )
    }

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_validation_fields(status: &Status, expected: &[(&str, &str)]) {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert_eq!(detail.field_violations.len(), expected.len());
        for (actual, (field, description)) in detail.field_violations.iter().zip(expected) {
            assert_eq!(actual.field, *field);
            assert_eq!(actual.description, *description);
        }
    }

    fn assert_capability_detail(
        status: &Status,
        operation: &str,
        capability_required: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Capability as i32);
        assert_eq!(detail.backend, "authn");
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, capability_required);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_policy_detail(
        status: &Status,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_permission_policy_detail(
        status: &Status,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_internal_detail(status: &Status, operation: &str, message: &str) {
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "authn");
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn login_internal_status_carries_typed_detail() {
        let status = login_internal_status("password_login_user_lookup", "login lookup failed");
        assert_internal_detail(&status, "password_login_user_lookup", "login lookup failed");
    }

    #[test]
    fn oidc_feature_required_status_carries_capability_detail() {
        let err = oidc_feature_required_status();

        assert_capability_detail(
            &err,
            "oidc_authentication",
            "oidc_feature",
            "OIDC authentication requires building UDB with the `oidc` feature",
        );
    }

    #[test]
    fn tenant_mfa_enrollment_policy_carries_typed_detail() {
        assert_policy_detail(
            &tenant_mfa_enrollment_required_status(),
            "password_login",
            "tenant_mfa_enrollment_required",
            "MFA enrollment required by tenant policy",
        );
    }

    #[test]
    fn login_password_policy_denials_carry_permission_detail() {
        assert_permission_policy_detail(
            &password_login_user_active_status(),
            "password_login",
            "user_not_active",
            "user is not active",
        );
        assert_permission_policy_detail(
            &password_change_otp_verified_status(),
            "change_password",
            "password_change_otp_verified",
            "password-change OTP is not verified",
        );
        assert_permission_policy_detail(
            &reset_password_request_valid_status(),
            "reset_password",
            "reset_request_valid",
            "invalid reset request",
        );
    }

    #[tokio::test]
    async fn authenticate_missing_credential_carries_field_violations() {
        let err = svc()
            .authenticate(Request::new(authn_pb::AuthnRequest::default()))
            .await
            .expect_err("missing credential must fail before any store lookup");

        assert_eq!(
            err.message(),
            "no credential supplied (set api_key, session_id, bearer_token, or external_provider_id+external_token)"
        );
        assert_validation_fields(
            &err,
            &[
                ("api_key", "must include one supported credential"),
                ("session_id", "must include one supported credential"),
                ("bearer_token", "must include one supported credential"),
                ("external_token", "must include one supported credential"),
            ],
        );
    }

    #[tokio::test]
    async fn change_password_weak_new_password_carries_field_violation() {
        let err = svc()
            .change_password(Request::new(authn_pb::ChangePasswordRequest {
                new_password: "short".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("weak new password must fail before user lookup");

        assert_eq!(err.message(), "password must be at least 10 characters");
        assert_validation_fields(
            &err,
            &[(
                "new_password",
                "must satisfy the configured password policy",
            )],
        );
    }

    #[tokio::test]
    async fn reset_password_weak_new_password_carries_field_violation() {
        let err = svc()
            .reset_password(Request::new(authn_pb::ResetPasswordRequest {
                otp_id: "00000000-0000-0000-0000-000000000001".to_string(),
                new_password: "short".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("weak new password must fail before otp lookup");

        assert_eq!(err.message(), "password must be at least 10 characters");
        assert_validation_fields(
            &err,
            &[(
                "new_password",
                "must satisfy the configured password policy",
            )],
        );
    }

    fn svc_with_role_bindings(bindings: &[(&str, &str, &str)]) -> AuthnServiceImpl {
        use crate::runtime::authz::{AuthzSnapshot, RoleBinding};
        let snapshot = AuthzSnapshot {
            version: "service-roles-v1".to_string(),
            role_bindings: bindings
                .iter()
                .map(|(subject, role, tenant)| RoleBinding {
                    subject: subject.to_string(),
                    role: role.to_string(),
                    tenant: tenant.to_string(),
                    project: String::new(),
                })
                .collect(),
            ..AuthzSnapshot::default()
        };
        let cell = std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(snapshot));
        svc().with_authz_snapshot(Some(cell))
    }

    fn service_account(user_id: &str) -> UserRecord {
        UserRecord {
            user_id: user_id.to_string(),
            username: "svc-reader".to_string(),
            account_kind: authn::AccountKind::ServiceAccount,
            status: authn::AccountStatus::Active,
            tenant_id: "acme".to_string(),
            project_id: "billing".to_string(),
            ..UserRecord::default()
        }
    }

    #[test]
    fn service_forbidden_roles_cover_platform_owner_admin_and_break_glass() {
        use super::super::tokens::is_service_forbidden_role;
        for role in [
            "platform_admin",
            "udb:platform_admin",
            "superadmin",
            "Super_Admin",
            "organization_owner",
            "break_glass_admin",
            "Break-Glass",
            "tenant_admin",
            "owner",
            "org-owner",
            "root",
            "*",
            "",
            "  ",
        ] {
            assert!(is_service_forbidden_role(role), "{role:?} must be withheld");
        }
        for role in ["reader", "billing_writer", "clinic.scheduler", "auditor"] {
            assert!(!is_service_forbidden_role(role), "{role:?} must be carried");
        }
    }

    #[test]
    fn service_account_roles_keep_bound_roles_and_withhold_forbidden_codes() {
        let svc = svc_with_role_bindings(&[
            ("svc-1", "reader", "acme"),
            ("svc-1", "organization_owner", "acme"),
            ("svc-1", "platform_admin", "acme"),
            ("svc-1", "break_glass_admin", "acme"),
            // Another tenant's binding never applies.
            ("svc-1", "writer", "globex"),
            // Another subject's binding never applies.
            ("svc-2", "auditor", "acme"),
        ]);
        let resolved = svc.resolve_service_account_roles("svc-1", "acme", "billing");
        assert_eq!(resolved.kept, vec!["reader".to_string()]);
        assert_eq!(
            resolved.withheld,
            vec![
                "organization_owner".to_string(),
                "platform_admin".to_string(),
                "break_glass_admin".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn service_password_login_carries_filtered_roles_and_grant_scopes_only() {
        let svc = svc_with_role_bindings(&[
            ("svc-1", "reader", "acme"),
            ("svc-1", "organization_owner", "acme"),
            ("svc-1", "platform_admin", "acme"),
        ]);
        let grant = super::super::super::grants::GrantRecord {
            user_id: "svc-1".to_string(),
            service_identity: "spiffe://acme/svc-1".to_string(),
            tenant_id: "acme".to_string(),
            project_id: "billing".to_string(),
            scopes: vec!["data:read".to_string()],
            status: "ACTIVE".to_string(),
            revision: 1,
            ..Default::default()
        };
        let grants = svc
            .resolve_password_login_grants_with_typed(&service_account("svc-1"), &[], Some(&grant))
            .await
            .expect("service login grants resolve");
        assert_eq!(grants.roles, vec!["reader".to_string()]);
        // Scopes come only from the typed grant: the withheld
        // organization_owner / platform_admin bindings project nothing.
        assert_eq!(grants.scopes, vec!["data:read".to_string()]);
        assert_eq!(grants.service_identity, "spiffe://acme/svc-1");
    }

    /// `doctor` is a tenant role in BOTH acme and globex, each configuring its
    /// own token scopes; the caller passes the bindings to install.
    fn svc_with_doctor_role_scopes(bindings: &[(&str, &str, &str)]) -> AuthnServiceImpl {
        use crate::runtime::authz::{AuthzSnapshot, RoleBinding, RoleTokenScopes};
        let snapshot = AuthzSnapshot {
            version: "role-token-scopes-v1".to_string(),
            role_bindings: bindings
                .iter()
                .map(|(subject, role, tenant)| RoleBinding {
                    subject: subject.to_string(),
                    role: role.to_string(),
                    tenant: tenant.to_string(),
                    project: String::new(),
                })
                .collect(),
            role_token_scopes: vec![
                RoleTokenScopes {
                    role: "doctor".to_string(),
                    tenant: "acme".to_string(),
                    project: String::new(),
                    scopes: vec!["udb:authn:manage-grants".to_string()],
                },
                RoleTokenScopes {
                    role: "doctor".to_string(),
                    tenant: "globex".to_string(),
                    project: String::new(),
                    scopes: vec!["udb:authn:read-sessions".to_string()],
                },
            ],
            ..AuthzSnapshot::default()
        };
        let cell = std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(snapshot));
        svc().with_authz_snapshot(Some(cell))
    }

    #[test]
    fn bound_tenant_role_projects_its_token_scopes_for_a_person() {
        let svc = svc_with_doctor_role_scopes(&[
            ("user-1", "doctor", "acme"),
            ("user-1", "organization_owner", "acme"),
        ]);
        let (scopes, roles) = svc.resolve_effective_grants("user-1", "acme", "");
        assert_eq!(
            roles,
            vec!["doctor".to_string(), "organization_owner".to_string()]
        );
        // The hardcoded projection and the role's configured scope are unioned,
        // deduplicated; globex's `doctor` scopes never apply in acme.
        assert_eq!(
            scopes,
            vec![
                "udb:admin".to_string(),
                "udb:*".to_string(),
                "udb:authn:manage-grants".to_string(),
            ]
        );
    }

    #[test]
    fn role_token_scopes_do_not_apply_in_another_tenant() {
        let svc = svc_with_doctor_role_scopes(&[("user-1", "doctor", "acme")]);
        let (scopes, roles) = svc.resolve_effective_grants("user-1", "globex", "");
        assert!(roles.is_empty(), "{roles:?}");
        assert!(scopes.is_empty(), "{scopes:?}");
        // Another subject bound in acme never inherits user-1's scopes.
        let (scopes, _) = svc.resolve_effective_grants("user-2", "acme", "");
        assert!(scopes.is_empty(), "{scopes:?}");
    }

    #[tokio::test]
    async fn service_account_never_carries_role_token_scopes() {
        let svc = svc_with_doctor_role_scopes(&[("svc-1", "doctor", "acme")]);
        let grant = super::super::super::grants::GrantRecord {
            user_id: "svc-1".to_string(),
            service_identity: "spiffe://acme/svc-1".to_string(),
            tenant_id: "acme".to_string(),
            project_id: "billing".to_string(),
            scopes: vec!["data:read".to_string()],
            status: "ACTIVE".to_string(),
            revision: 1,
            ..Default::default()
        };
        let grants = svc
            .resolve_password_login_grants_with_typed(&service_account("svc-1"), &[], Some(&grant))
            .await
            .expect("service login grants resolve");
        assert_eq!(grants.roles, vec!["doctor".to_string()]);
        assert_eq!(grants.scopes, vec!["data:read".to_string()]);
    }

    #[test]
    fn only_credential_exchanges_spend_the_public_authenticate_budget() {
        let req = |f: fn(&mut authn_pb::AuthnRequest)| {
            let mut req = authn_pb::AuthnRequest::default();
            f(&mut req);
            req
        };
        // Validation: what a gateway calls for every request.
        assert!(!authenticate_counts_against_public_budget(&req(|r| {
            r.bearer_token = "eyJ.a.b".into()
        })));
        assert!(!authenticate_counts_against_public_budget(&req(|r| {
            r.session_id = "sess_x".into()
        })));
        // Exchanges mint a bearer: they count, even next to a bearer.
        assert!(authenticate_counts_against_public_budget(&req(|r| {
            r.api_key = "udb_k".into()
        })));
        assert!(authenticate_counts_against_public_budget(&req(|r| {
            r.external_provider_id = "google".into();
            r.external_token = "tok".into();
        })));
        assert!(authenticate_counts_against_public_budget(&req(|r| {
            r.bearer_token = "eyJ.a.b".into();
            r.api_key = "udb_k".into();
        })));
        // No credential at all still counts.
        assert!(authenticate_counts_against_public_budget(&req(|_| {})));
        assert!(authenticate_counts_against_public_budget(&req(|r| {
            r.bearer_token = "   ".into()
        })));
    }
}
