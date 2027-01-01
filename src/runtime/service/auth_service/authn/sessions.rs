//! Server-side sessions: creation/refresh/revocation, listing, logout, CSRF
//! validation, and token (session / api-key / JWT) validation.

use super::*;

fn session_invalid_fields<I, F, D>(message: impl Into<String>, fields: I) -> Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    crate::runtime::executor_utils::invalid_argument_fields(message, fields)
}

fn unsupported_validate_token_type_status() -> Status {
    session_invalid_fields(
        "supported token_type values are SESSION, API_KEY, JWT_ACCESS, and JWT_REFRESH",
        [(
            "token_type",
            "must be SESSION, API_KEY, JWT_ACCESS, or JWT_REFRESH",
        )],
    )
}

fn session_policy_status_with_code(
    code: tonic::Code,
    operation: &'static str,
    policy_decision_id: &'static str,
    message: &'static str,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        code,
        operation,
        policy_decision_id,
        message,
    )
}

fn list_sessions_tenant_scope_required_status() -> Status {
    session_policy_status_with_code(
        tonic::Code::PermissionDenied,
        "list_sessions",
        "tenant_scoped_bearer_required",
        "operation requires a tenant-scoped bearer token or a cross-tenant admin role",
    )
}

fn list_sessions_target_tenant_required_status() -> Status {
    session_policy_status_with_code(
        tonic::Code::PermissionDenied,
        "list_sessions",
        "target_user_tenant_required",
        "target user must belong to the bearer token tenant",
    )
}

fn refresh_user_active_status() -> Status {
    session_policy_status_with_code(
        tonic::Code::PermissionDenied,
        "refresh_token",
        "user_not_active",
        "user is not active",
    )
}

fn refresh_service_grant_status() -> Status {
    session_policy_status_with_code(
        tonic::Code::PermissionDenied,
        "refresh_token",
        "service_account_grant_invalid",
        "service account has no current valid typed grant",
    )
}

struct RefreshGrants {
    scopes: Vec<String>,
    roles: Vec<String>,
    service_identity: String,
    /// Account classification of the durable account being refreshed, so the
    /// re-minted access token carries the same `account_kind` claim the original
    /// login did (a service account stays assertable as one across refreshes).
    account_kind: authn::AccountKind,
}

fn session_internal_status(operation: impl Into<String>, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authn", operation, message)
}

/// Bind token-family side effects to the same validated tenant/project authority
/// as the Logout or RevokeSession request. A served request with no body scope inherits the
/// bearer claim; a conflicting body scope is rejected. Direct in-process callers
/// retain their explicit body scope through the shared resolver contract.
fn logout_family_scope(
    request_context: Option<&crate::proto::udb::core::common::v1::RequestContext>,
) -> Result<(String, String), Status> {
    let tenant = request_context.and_then(|context| context.tenant.as_ref());
    let body_tenant = tenant
        .map(|scope| scope.tenant_id.as_str())
        .unwrap_or_default();
    let body_project = tenant
        .map(|scope| scope.project_id.as_str())
        .unwrap_or_default();
    let claim = crate::runtime::service::method_security::current_claim_context();
    crate::runtime::service::method_security::resolve_body_tenant_scope(
        &claim,
        body_tenant,
        body_project,
    )
}

/// Who a served Logout/RevokeSession may act on. A person ends only their own
/// sessions; an admin-scoped caller or a service account (whose grant carried
/// the method scope through the gate) may end another principal's. Direct
/// in-process callers (no claim context installed) keep their explicit target.
enum SessionRevokeAuthority {
    Any,
    OwnOnly(String),
}

fn session_revoke_authority() -> Result<SessionRevokeAuthority, Status> {
    use crate::runtime::service::method_security::{claim_context_present, current_claim_context};
    if !claim_context_present() {
        return Ok(SessionRevokeAuthority::Any);
    }
    let claim = current_claim_context();
    if !claim.authenticated {
        return Err(Status::unauthenticated(
            "ending a session requires a signed-in caller",
        ));
    }
    if claim.has_admin_scope() || claim.is_service_account_bearer() {
        return Ok(SessionRevokeAuthority::Any);
    }
    let subject = claim.subject.trim();
    if subject.is_empty() {
        return Err(session_permission_denied(
            "a caller without a subject can only end sessions with an admin scope",
        ));
    }
    Ok(SessionRevokeAuthority::OwnOnly(subject.to_string()))
}

fn session_permission_denied(message: &'static str) -> Status {
    session_policy_status_with_code(
        tonic::Code::PermissionDenied,
        "session_revoke",
        "session_owner",
        message,
    )
}

impl SessionRevokeAuthority {
    /// The principal whose sessions an all-sessions request ends. A person who
    /// names no principal means themselves; naming another is refused.
    fn principal_target(&self, requested: &str) -> Result<String, Status> {
        let requested = requested.trim();
        match self {
            Self::Any => Ok(requested.to_string()),
            Self::OwnOnly(own) if requested.is_empty() || requested == own => Ok(own.clone()),
            Self::OwnOnly(_) => Err(session_permission_denied(
                "a signed-in user can only end their own sessions",
            )),
        }
    }

    /// Refuse a single-session revoke of a session another principal owns.
    fn check_session(&self, record: Option<&SessionRecord>) -> Result<(), Status> {
        match (self, record) {
            (Self::OwnOnly(own), Some(rec))
                if rec.principal_id.trim() != own && rec.user_id.trim() != own =>
            {
                Err(session_permission_denied(
                    "a signed-in user can only end their own sessions",
                ))
            }
            // An admin ends other people's sessions inside its own tenant only.
            (Self::Any, Some(rec)) => {
                use crate::runtime::service::method_security::{
                    current_claim_context, enforce_body_tenant_matches_claim,
                };
                enforce_body_tenant_matches_claim(
                    &current_claim_context(),
                    &rec.tenant_id,
                    &rec.project_id,
                )
            }
            _ => Ok(()),
        }
    }

    /// Whether [`Self::check_session`] can refuse this caller, so the session
    /// must be read first.
    fn needs_session_record(&self) -> bool {
        match self {
            Self::OwnOnly(_) => true,
            Self::Any => {
                use crate::runtime::service::method_security::{
                    claim_context_present, current_claim_context,
                };
                claim_context_present() && !current_claim_context().is_cross_tenant_admin()
            }
        }
    }
}

fn validate_session_response(
    rec: Option<SessionRecord>,
    now_unix: u64,
) -> authn_pb::ValidateTokenResponse {
    let Some(rec) = rec else {
        return authn_pb::ValidateTokenResponse {
            valid: false,
            ..Default::default()
        };
    };
    let principal = principal_from_session(&rec);
    authn_pb::ValidateTokenResponse {
        valid: true,
        user_id: rec.user_id.clone(),
        session_id: String::new(),
        account_kind: authn_entity_pb::AccountKind::Unspecified as i32,
        tenant_id: rec.tenant_id.clone(),
        roles: rec.roles.clone(),
        expires_at: timestamp_from_unix(rec.expires_at_unix),
        access_surface: "session".to_string(),
        device_id: rec.client_fingerprint.clone(),
        token_id: public_session_handle_from_hash(&rec.session_id_hash),
        session_public_id: public_session_handle_from_hash(&rec.session_id_hash),
        session_type: authn_entity_pb::SessionType::ServerSide as i32,
        principal: Some(authn_principal_to_pb(
            &principal,
            rec.expires_at_unix as i64,
            authn_entity_pb::AccountKind::Unspecified as i32,
        )),
        project_id: rec.project_id.clone(),
        scopes: rec.scopes.clone(),
        attributes: [
            ("active".to_string(), rec.is_active(now_unix).to_string()),
            (
                "relationship_version".to_string(),
                rec.relationship_version.clone(),
            ),
        ]
        .into_iter()
        .collect(),
        // A server-side session states no JWT assurance claims.
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    fn session_record() -> SessionRecord {
        SessionRecord {
            session_id_hash: "hmac-sha256:0123456789abcdef".to_string(),
            principal_id: "user-1".to_string(),
            user_id: "user-1".to_string(),
            service_identity: String::new(),
            tenant_id: "acme".to_string(),
            project_id: "billing".to_string(),
            scopes: vec!["data:read".to_string()],
            roles: vec!["reader".to_string()],
            relationship_version: "rv1".to_string(),
            created_at_unix: 10,
            updated_at_unix: 20,
            expires_at_unix: 300,
            revoked_at_unix: 0,
            client_fingerprint: "device".to_string(),
        }
    }

    #[test]
    fn validate_session_response_does_not_echo_raw_session_id_or_hash() {
        let rec = session_record();
        let response = validate_session_response(Some(rec.clone()), 20);

        assert!(response.valid);
        assert!(response.session_id.is_empty());
        assert!(response.token_id.starts_with("sesspub_"));
        assert_ne!(response.token_id, rec.session_id_hash);
        assert!(!response.token_id.contains("hmac-sha256"));
    }

    fn session_test_service() -> AuthnServiceImpl {
        AuthnServiceImpl::new(
            authn::AuthnConfig {
                session_enabled: true,
                session_hash_secret: "session-test-secret".to_string(),
                ..authn::AuthnConfig::default()
            },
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
        assert!(detail.field_violations.is_empty());
    }

    fn assert_policy_detail(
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
        assert!(detail.field_violations.is_empty());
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

    fn user_record() -> UserRecord {
        UserRecord {
            user_id: "user-1".to_string(),
            username: "ada".to_string(),
            email: "ada@example.com".to_string(),
            password_hash: "argon2id$secret".to_string(),
            account_kind: authn::AccountKind::Person,
            status: authn::AccountStatus::Active,
            tenant_id: "acme".to_string(),
            full_name: "Ada".to_string(),
            totp_secret_hash: String::new(),
            mfa_enabled: false,
            failed_login_count: 0,
            locked_until_unix: 0,
            email_verified_at_unix: 0,
            last_login_at_unix: 0,
            created_by: "admin".to_string(),
            created_at_unix: 1,
            updated_at_unix: 2,
            deleted_at_unix: 0,
            deleted_by: String::new(),
            project_id: "billing".to_string(),
            external_provider_id: String::new(),
            external_subject: String::new(),
            profile_attributes_json: "{}".to_string(),
            phone: String::new(),
            phone_verified_at_unix: 0,
            locale: String::new(),
            password_change_required_at_unix: 0,
            sms_mfa_enrolled_at_unix: 0,
        }
    }

    #[test]
    fn session_internal_status_carries_typed_detail() {
        let status = session_internal_status("validate_token_session", "session validation failed");
        assert_internal_detail(
            &status,
            "validate_token_session",
            "session validation failed",
        );
    }

    #[tokio::test]
    async fn create_session_disabled_carries_capability_detail() {
        let svc = AuthnServiceImpl::new(
            authn::AuthnConfig::default(),
            crate::runtime::security::SecurityConfig::default(),
        );

        let err = svc
            .create_session(Request::new(authn_pb::CreateSessionRequest::default()))
            .await
            .expect_err("disabled sessions must fail before principal validation");

        assert_capability_detail(
            &err,
            "create_session",
            "server_side_sessions",
            "sessions disabled (set UDB_SESSION_ENABLED and UDB_SESSION_HASH_SECRET)",
        );
    }

    #[tokio::test]
    async fn create_login_session_disabled_carries_capability_detail() {
        let svc = AuthnServiceImpl::new(
            authn::AuthnConfig::default(),
            crate::runtime::security::SecurityConfig::default(),
        );

        let err = svc
            .create_login_session(
                &user_record(),
                String::new(),
                Vec::new(),
                Vec::new(),
                String::new(),
                1,
            )
            .await
            .expect_err("disabled sessions must fail before session persistence");

        assert_capability_detail(
            &err,
            "session_creation",
            "server_side_sessions",
            "sessions disabled (set UDB_SESSION_ENABLED and UDB_SESSION_HASH_SECRET)",
        );
    }

    #[tokio::test]
    async fn create_session_missing_principal_carries_field_violation() {
        let err = session_test_service()
            .create_session(Request::new(authn_pb::CreateSessionRequest::default()))
            .await
            .expect_err("missing principal must fail before session store access");

        assert_eq!(err.message(), "principal is required");
        assert_validation_fields(
            &err,
            &[("principal", "must include an authenticated principal")],
        );
    }

    #[tokio::test]
    async fn refresh_token_missing_credential_carries_field_violations() {
        let err = session_test_service()
            .refresh_token(Request::new(authn_pb::RefreshTokenRequest::default()))
            .await
            .expect_err("missing refresh credential must fail before session store access");

        assert_eq!(err.message(), "refresh_token or session_id is required");
        assert_validation_fields(
            &err,
            &[
                (
                    "refresh_token",
                    "must include a refresh token or session id",
                ),
                ("session_id", "must include a refresh token or session id"),
            ],
        );
    }

    #[tokio::test]
    async fn logout_all_sessions_missing_principal_context_carries_field_violation() {
        let err = session_test_service()
            .logout(Request::new(authn_pb::LogoutRequest {
                all_sessions: true,
                ..Default::default()
            }))
            .await
            .expect_err("missing principal context must fail before session store access");

        assert_eq!(
            err.message(),
            "context.principal_id is required for all_sessions logout"
        );
        assert_validation_fields(
            &err,
            &[(
                "context.principal_id",
                "must be a non-empty principal id when all_sessions is true",
            )],
        );
    }

    #[tokio::test]
    async fn an_admin_who_names_nobody_ends_their_own_sessions() {
        use crate::runtime::service::method_security::{
            scope_claim_context_for_test, test_claim_context,
        };
        let err = scope_claim_context_for_test(
            test_claim_context("admin", "tenant-a", "project-a", &["udb:auth:admin"], &[]),
            session_test_service().logout(Request::new(authn_pb::LogoutRequest {
                all_sessions: true,
                ..Default::default()
            })),
        )
        .await
        .expect_err("the test service has no store");
        // The request is complete; only the missing store stops it.
        assert_ne!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
    }

    #[tokio::test]
    async fn a_person_ends_only_their_own_sessions() {
        use crate::runtime::service::method_security::{
            scope_claim_context_for_test, test_claim_context,
        };
        let person = || test_claim_context("user-a", "tenant-a", "project-a", &[], &[]);
        let context = |principal: &str| crate::proto::udb::core::common::v1::RequestContext {
            principal_id: principal.to_string(),
            ..Default::default()
        };

        let err = scope_claim_context_for_test(
            person(),
            session_test_service().logout(Request::new(authn_pb::LogoutRequest {
                all_sessions: true,
                context: Some(context("user-b")),
                ..Default::default()
            })),
        )
        .await
        .expect_err("a person must not end another user's sessions");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let err = scope_claim_context_for_test(
            person(),
            session_test_service().revoke_session(Request::new(authn_pb::RevokeSessionRequest {
                all_for_principal: true,
                principal_id: "user-b".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("a person must not revoke another user's sessions");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // Naming nobody, or naming yourself, targets your own sessions.
        let own = scope_claim_context_for_test(person(), async {
            let authority = session_revoke_authority()?;
            Ok::<_, Status>((
                authority.principal_target("")?,
                authority.principal_target("user-a")?,
            ))
        })
        .await
        .expect("own sessions");
        assert_eq!(own, ("user-a".to_string(), "user-a".to_string()));

        // A single session owned by someone else is refused; your own passes.
        let mut other = session_record();
        other.principal_id = "user-b".to_string();
        other.user_id = "user-b".to_string();
        let mut mine = session_record();
        mine.principal_id = "user-a".to_string();
        mine.user_id = "user-a".to_string();
        let authority = SessionRevokeAuthority::OwnOnly("user-a".to_string());
        assert_eq!(
            authority.check_session(Some(&other)).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert!(authority.check_session(Some(&mine)).is_ok());
        assert!(authority.check_session(None).is_ok());

        // An admin scope or a service account may act on another principal.
        for claim in [
            test_claim_context("admin", "tenant-a", "project-a", &["udb:auth:admin"], &[]),
            {
                let mut service = test_claim_context("svc", "tenant-a", "project-a", &[], &[]);
                service.service_identity = "svc:medview".to_string();
                service.credential_type =
                    crate::proto::udb::core::common::v1::CredentialType::ServiceAccount as i32;
                service
            },
        ] {
            let target = scope_claim_context_for_test(claim, async {
                session_revoke_authority()?.principal_target("user-b")
            })
            .await
            .expect("privileged callers may target another principal");
            assert_eq!(target, "user-b");
        }
    }

    #[tokio::test]
    async fn logout_family_scope_inherits_claim_and_rejects_foreign_body_scope() {
        let claim = crate::runtime::service::method_security::test_claim_context(
            "user-a",
            "tenant-a",
            "project-a",
            &["udb:authn:logout"],
            &[],
        );
        let inherited = crate::runtime::service::method_security::scope_claim_context_for_test(
            claim.clone(),
            async { logout_family_scope(None) },
        )
        .await
        .expect("an omitted Logout body scope inherits the validated claim");
        assert_eq!(inherited, ("tenant-a".to_string(), "project-a".to_string()));

        let foreign = crate::proto::udb::core::common::v1::RequestContext {
            tenant: Some(crate::proto::udb::core::common::v1::TenantContext {
                tenant_id: "tenant-b".to_string(),
                project_id: "project-b".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let err =
            crate::runtime::service::method_security::scope_claim_context_for_test(claim, async {
                logout_family_scope(Some(&foreign))
            })
            .await
            .expect_err("Logout family cleanup must not accept a foreign body scope");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn list_sessions_missing_user_id_carries_field_violation() {
        let err = session_test_service()
            .list_sessions(Request::new(authn_pb::ListSessionsRequest::default()))
            .await
            .expect_err("missing user_id must fail before authz or session store access");

        assert_eq!(err.message(), "user_id is required");
        assert_validation_fields(&err, &[("user_id", "must be a non-empty user id")]);
    }

    #[test]
    fn unsupported_validate_token_type_carries_field_violation() {
        let err = unsupported_validate_token_type_status();

        assert_eq!(
            err.message(),
            "supported token_type values are SESSION, API_KEY, JWT_ACCESS, and JWT_REFRESH"
        );
        assert_validation_fields(
            &err,
            &[(
                "token_type",
                "must be SESSION, API_KEY, JWT_ACCESS, or JWT_REFRESH",
            )],
        );
    }

    #[tokio::test]
    async fn list_sessions_denies_tenantless_non_admin_before_store_access() {
        let svc = AuthnServiceImpl::new(
            authn::AuthnConfig::default(),
            crate::runtime::security::SecurityConfig::default(),
        );
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "",
            "",
            &["udb:authn:read"],
            &[],
        );
        let req = Request::new(authn_pb::ListSessionsRequest {
            user_id: "target-user".to_string(),
            active_only: true,
            page: None,
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.list_sessions_impl(req),
        )
        .await
        .expect_err("tenantless non-admin must be denied before session listing");
        assert_policy_detail(
            &err,
            "list_sessions",
            "tenant_scoped_bearer_required",
            "operation requires a tenant-scoped bearer token or a cross-tenant admin role",
        );
    }

    #[test]
    fn session_policy_denials_carry_typed_detail() {
        let target_tenant = list_sessions_target_tenant_required_status();
        assert_policy_detail(
            &target_tenant,
            "list_sessions",
            "target_user_tenant_required",
            "target user must belong to the bearer token tenant",
        );

        let inactive = refresh_user_active_status();
        assert_policy_detail(
            &inactive,
            "refresh_token",
            "user_not_active",
            "user is not active",
        );
    }
}

fn validate_api_key_response(rec: Option<authn::ApiKeyRecord>) -> authn_pb::ValidateTokenResponse {
    let Some(rec) = rec else {
        return authn_pb::ValidateTokenResponse {
            valid: false,
            ..Default::default()
        };
    };
    let principal = principal_from_api_key(&rec);
    authn_pb::ValidateTokenResponse {
        valid: true,
        user_id: String::new(),
        session_id: String::new(),
        account_kind: authn_entity_pb::AccountKind::ServiceAccount as i32,
        tenant_id: rec.tenant_id.clone(),
        roles: Vec::new(),
        expires_at: timestamp_from_unix(rec.expires_at_unix),
        access_surface: "api_key".to_string(),
        device_id: String::new(),
        token_id: rec.key_prefix.clone(),
        // An API key is not a login session.
        session_public_id: String::new(),
        session_type: authn_entity_pb::SessionType::ApiKey as i32,
        principal: Some(authn_principal_to_pb(
            &principal,
            rec.expires_at_unix as i64,
            authn_entity_pb::AccountKind::ServiceAccount as i32,
        )),
        project_id: rec.project_id.clone(),
        scopes: rec.scopes.clone(),
        attributes: Default::default(),
        // An API key states no JWT assurance claims.
        ..Default::default()
    }
}

impl AuthnServiceImpl {
    async fn current_refresh_grants(
        &self,
        user_id: &str,
        tenant_id: &str,
        project_id: &str,
        expected_service_identity: &str,
        carried_scopes: &[String],
    ) -> Result<RefreshGrants, Status> {
        let user = self
            .users
            .get_user_by_id(user_id)
            .await
            .map_err(|error| session_internal_status("refresh_user_load", error))?
            .ok_or_else(refresh_user_active_status)?;
        if !user.status.is_active()
            || user.password_change_required_at_unix > 0
            || user.tenant_id.trim() != tenant_id.trim()
            || user.project_id.trim() != project_id.trim()
        {
            return Err(refresh_user_active_status());
        }
        if user.account_kind != authn::AccountKind::ServiceAccount {
            if !expected_service_identity.trim().is_empty() {
                return Err(refresh_service_grant_status());
            }
            let (scopes, roles) =
                self.resolve_effective_grants(&user.user_id, &user.tenant_id, &user.project_id);
            return Ok(RefreshGrants {
                scopes,
                roles,
                service_identity: String::new(),
                account_kind: user.account_kind,
            });
        }

        let grant = super::super::grants::get_grant_by_user(
            self.require_pool()?,
            &user.tenant_id,
            &user.user_id,
        )
        .await?
        .filter(|grant| grant.status.eq_ignore_ascii_case("ACTIVE"))
        .ok_or_else(refresh_service_grant_status)?;
        if grant.tenant_id.trim() != user.tenant_id.trim()
            || grant.project_id.trim() != user.project_id.trim()
            || grant.service_identity.trim().is_empty()
            || (!expected_service_identity.trim().is_empty()
                && expected_service_identity.trim() != grant.service_identity.trim())
        {
            return Err(refresh_service_grant_status());
        }
        // Refresh may preserve an attenuated service session, but it must never
        // widen that session back to the grant's full approved set. A service
        // refresh without carried scopes has no trustworthy attenuation state.
        if carried_scopes.is_empty() {
            return Err(refresh_service_grant_status());
        }
        let scopes = super::super::grants::validate_service_scopes(carried_scopes, &grant.scopes)?;
        if scopes.is_empty() {
            return Err(refresh_service_grant_status());
        }
        // Roles are re-resolved on every refresh like the scopes: an unbound
        // role drops at the next refresh, a forbidden code is never carried.
        let roles = self
            .service_account_bearer_roles(
                &user.user_id,
                &user.tenant_id,
                &user.project_id,
                "refresh",
            )
            .await;
        Ok(RefreshGrants {
            scopes,
            roles,
            service_identity: grant.service_identity,
            account_kind: user.account_kind,
        })
    }

    async fn authorize_list_sessions_target_user(&self, user_id: &str) -> Result<(), Status> {
        if !crate::runtime::service::method_security::claim_context_present() {
            return Ok(());
        }
        let ctx = crate::runtime::service::method_security::current_claim_context();
        if ctx.is_cross_tenant_admin() {
            return Ok(());
        }
        if !ctx.subject.trim().is_empty() && ctx.subject.trim() == user_id.trim() {
            return Ok(());
        }
        if ctx.tenant_id.trim().is_empty() {
            tracing::warn!(
                target: "udb.audit.authz",
                subject = %ctx.subject,
                target_user = %user_id,
                "DENY: list_sessions requires a tenant-bound bearer or cross-tenant admin"
            );
            return Err(list_sessions_tenant_scope_required_status());
        }
        self.authorize_target_user(user_id).await?;
        let target = self
            .users
            .get_user_by_id(user_id)
            .await
            .map_err(|err| session_internal_status("authorize_list_sessions_target_user", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        if target.tenant_id.trim().is_empty() {
            tracing::warn!(
                target: "udb.audit.authz",
                subject = %ctx.subject,
                target_user = %user_id,
                "DENY: list_sessions target user has no tenant boundary"
            );
            return Err(list_sessions_target_tenant_required_status());
        }
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &ctx,
            &target.tenant_id,
            &target.project_id,
        )
    }

    /// Create a server-side login session for `user`, returning the raw session
    /// id (the refresh credential) and its absolute expiry.
    pub(super) async fn create_login_session(
        &self,
        user: &UserRecord,
        client_fingerprint: String,
        scopes: Vec<String>,
        roles: Vec<String>,
        service_identity: String,
        now: u64,
    ) -> Result<(String, u64), Status> {
        if !self.config.sessions_usable() {
            return Err(authn_capability_status(
                "session_creation",
                "server_side_sessions",
                "sessions disabled (set UDB_SESSION_ENABLED and UDB_SESSION_HASH_SECRET)",
            ));
        }
        let raw_session_id = format!("sess_{}", Uuid::new_v4().simple());
        let expires = now.saturating_add(self.config.session_ttl_secs);
        let rec = SessionRecord {
            session_id_hash: authn::hash_secret(&raw_session_id, &self.hash_key()),
            principal_id: user.user_id.clone(),
            user_id: user.user_id.clone(),
            service_identity,
            tenant_id: user.tenant_id.clone(),
            project_id: user.project_id.clone(),
            // Block 1 (auth_fix.md, Decision E): the SessionRecord is the carrier —
            // seed the resolved role-derived grants here so the legacy session
            // refresh path (`:443`) and any consumer reads the real grants, not
            // an empty set. The caller resolves once and threads them in.
            scopes,
            roles,
            relationship_version: String::new(),
            created_at_unix: now,
            updated_at_unix: now,
            expires_at_unix: expires,
            revoked_at_unix: 0,
            client_fingerprint,
        };
        self.sessions
            .put(&rec)
            .await
            .map_err(|err| session_internal_status("create_login_session", err))?;
        Ok((raw_session_id, expires))
    }

    pub(super) async fn create_session_impl(
        &self,
        request: Request<authn_pb::CreateSessionRequest>,
    ) -> Result<Response<authn_pb::CreateSessionResponse>, Status> {
        if !self.config.sessions_usable() {
            return Err(authn_capability_status(
                "create_session",
                "server_side_sessions",
                "sessions disabled (set UDB_SESSION_ENABLED and UDB_SESSION_HASH_SECRET)",
            ));
        }
        let req = request.into_inner();
        let p = req.principal.ok_or_else(|| {
            session_invalid_fields(
                "principal is required",
                [("principal", "must include an authenticated principal")],
            )
        })?;
        let p = self.authorize_session_principal(p).await?;
        let now = now_unix();
        let ttl = if req.ttl_seconds > 0 {
            req.ttl_seconds as u64
        } else {
            self.config.session_ttl_secs
        };
        let expires = now.saturating_add(ttl);
        let raw_session_id = format!("sess_{}", Uuid::new_v4().simple());
        let rec = SessionRecord {
            session_id_hash: authn::hash_secret(&raw_session_id, &self.hash_key()),
            principal_id: p.principal_id,
            user_id: p.user_id,
            service_identity: p.service_identity,
            tenant_id: p.tenant_id,
            project_id: p.project_id,
            scopes: p.scopes,
            roles: p.roles,
            relationship_version: String::new(),
            created_at_unix: now,
            updated_at_unix: now,
            expires_at_unix: expires,
            revoked_at_unix: 0,
            client_fingerprint: req.client_fingerprint,
        };
        self.sessions
            .put(&rec)
            .await
            .map_err(|err| session_internal_status("create_session", err))?;
        Ok(Response::new(authn_pb::CreateSessionResponse {
            session_id: raw_session_id,
            expires_at_unix: expires as i64,
        }))
    }

    pub(super) async fn refresh_session_impl(
        &self,
        request: Request<authn_pb::RefreshSessionRequest>,
    ) -> Result<Response<authn_pb::RefreshSessionResponse>, Status> {
        let req = request.into_inner();
        let now = now_unix();
        let ttl = if req.ttl_seconds > 0 {
            req.ttl_seconds as u64
        } else {
            self.config.session_ttl_secs
        };
        match authn::refresh_session(
            self.sessions.as_ref(),
            &req.session_id,
            &self.hash_key(),
            now,
            ttl,
            self.config.session_idle_ttl_secs,
        )
        .await
        .map_err(|err| session_internal_status("refresh_session", err))?
        {
            Some(rec) => {
                // A server-side service session is still a credential. Recheck
                // its owner and typed grant before extending it so revocation or
                // identity rotation cannot preserve a stale refresh handle.
                if !rec.service_identity.trim().is_empty() {
                    self.current_refresh_grants(
                        &rec.user_id,
                        &rec.tenant_id,
                        &rec.project_id,
                        &rec.service_identity,
                        &rec.scopes,
                    )
                    .await?;
                } else if self
                    .load_subject_user(&rec.user_id)
                    .await?
                    .is_some_and(|user| {
                        (user.status != authn::AccountStatus::Active
                            && user.status != authn::AccountStatus::PendingVerification)
                            || user.password_change_required_at_unix > 0
                    })
                {
                    // A person's session never outlives a suspension: end it
                    // instead of extending it.
                    let hash = authn::hash_secret(&req.session_id, &self.hash_key());
                    self.sessions
                        .revoke(&hash, now)
                        .await
                        .map_err(|err| session_internal_status("refresh_session_revoke", err))?;
                    return Err(Status::unauthenticated(
                        "session is not active (revoked, expired, or unknown)",
                    ));
                }
                // Phase L2: emit a session-refresh event (no raw token material —
                // a public handle derived from the session-id hash is used).
                let public_session_id = public_session_handle_from_hash(&authn::hash_secret(
                    &req.session_id,
                    &self.hash_key(),
                ));
                self.emit_event(
                    AuthEvent::new(
                        topics::SESSION_REFRESHED,
                        public_session_id.clone(),
                        rec.tenant_id.clone(),
                        serde_json::json!({
                            "session_public_id": public_session_id,
                            "user_id": rec.user_id.clone(),
                            "tenant_id": rec.tenant_id.clone(),
                            "project_id": rec.project_id.clone(),
                        }),
                    )
                    .with_correlation(format!("session-refresh:{}", rec.user_id)),
                )
                .await;
                Ok(Response::new(authn_pb::RefreshSessionResponse {
                    expires_at_unix: rec.expires_at_unix as i64,
                    active: true,
                }))
            }
            // A revoked / expired / unknown session cannot be refreshed. Return an
            // ERROR (not `Ok { active: false }`): a logged-out session must FAIL to
            // refresh, and `authn::refresh_session` already returned `None` without
            // extending it. Returning a success envelope let a caller treat the RPC
            // as "session still works" after logout.
            None => Err(Status::unauthenticated(
                "session is not active (revoked, expired, or unknown)",
            )),
        }
    }

    /// The stored hash of the session a request names: by its secret id, by the
    /// public handle (`sesspub_…`) that ListSessions and LoginResponse report, or by
    /// the `jti` of its access token, which was the secret id before 0.6.33. A
    /// handle is looked up among one principal's active sessions: the caller's own, or
    /// `requested_principal` for an admin or a service. Returns whether it was a handle.
    async fn session_target_hash(
        &self,
        session_id: &str,
        authority: &SessionRevokeAuthority,
        requested_principal: &str,
    ) -> Result<(String, bool), Status> {
        let session_id = session_id.trim();
        if !session_id.starts_with("sesspub_") && !session_id.starts_with(authn::SESSION_JTI_PREFIX)
        {
            return Ok((authn::hash_secret(session_id, &self.hash_key()), false));
        }
        let mut principal_id = authority.principal_target(requested_principal)?;
        if principal_id.is_empty() {
            principal_id = crate::runtime::service::method_security::current_claim_context()
                .subject
                .trim()
                .to_string();
        }
        let sessions = self
            .sessions
            .list_for_principal(&principal_id, true, now_unix())
            .await
            .map_err(|err| session_internal_status("session_by_public_handle", err))?;
        // An unknown handle ends nothing, like an unknown session id.
        let hash = sessions
            .into_iter()
            .map(|session| session.session_id_hash)
            .find(|hash| {
                public_session_handle_from_hash(hash) == session_id
                    || authn::session_jti(hash) == session_id
            })
            .unwrap_or_else(|| authn::hash_secret(session_id, &self.hash_key()));
        Ok((hash, true))
    }

    /// [`SessionRevokeAuthority::check_session`] for every session an
    /// all-sessions request would end.
    async fn check_principal_sessions(
        &self,
        authority: &SessionRevokeAuthority,
        principal_id: &str,
    ) -> Result<(), Status> {
        if matches!(authority, SessionRevokeAuthority::OwnOnly(_))
            || !authority.needs_session_record()
        {
            return Ok(());
        }
        let sessions = self
            .sessions
            .list_for_principal(principal_id, true, now_unix())
            .await
            .map_err(|err| session_internal_status("revoke_sessions_owner", err))?;
        sessions
            .iter()
            .try_for_each(|session| authority.check_session(Some(session)))
    }

    pub(super) async fn revoke_session_impl(
        &self,
        request: Request<authn_pb::RevokeSessionRequest>,
    ) -> Result<Response<authn_pb::RevokeSessionResponse>, Status> {
        let req = request.into_inner();
        let now = now_unix();
        let (tenant_id, project_id) = logout_family_scope(req.context.as_ref())?;
        let authority = session_revoke_authority()?;
        if req.all_for_principal && !req.principal_id.trim().is_empty() {
            let principal_id = authority.principal_target(&req.principal_id)?;
            let propagation_started = std::time::Instant::now();
            self.check_principal_sessions(&authority, &principal_id)
                .await?;
            self.revoke_families_for_principal(&principal_id, &tenant_id, &project_id)
                .await?;
            let n = self
                .sessions
                .revoke_all_for_principal(&principal_id, now)
                .await
                .map_err(|err| session_internal_status("revoke_sessions_for_principal", err))?;
            self.metrics.observe_revocation_propagation_seconds(
                propagation_started.elapsed().as_secs_f64(),
            );
            return Ok(Response::new(authn_pb::RevokeSessionResponse {
                session_id: String::new(),
                revoked_at: None,
                operation_id: Uuid::new_v4().to_string(),
                revoked_count: n as i32,
            }));
        }
        let (hash, by_handle) = self
            .session_target_hash(&req.session_id, &authority, &req.principal_id)
            .await?;
        let public_session_id = public_session_handle_from_hash(&hash);
        if authority.needs_session_record() {
            let record = self
                .sessions
                .get(&hash)
                .await
                .map_err(|err| session_internal_status("revoke_session_owner", err))?;
            authority.check_session(record.as_ref())?;
        }
        let ok = self
            .sessions
            .revoke(&hash, now)
            .await
            .map_err(|err| session_internal_status("revoke_session", err))?;
        // A family rotation authenticates its own credential, so invalidating
        // the session alone cannot stop it minting another access token. Replay
        // this idempotent revoke even after a partially completed earlier call.
        self.revoke_families_for_session_hash(&hash, &tenant_id, &project_id)
            .await?;
        if ok {
            // I2.3 — push the revoked session handle (which is the JWT `jti` for any
            // access token issued against this session) onto the durable cluster-wide
            // revocation deny list, so a still-unexpired JWT for this session stops
            // verifying on EVERY node via the fast denylist before its natural expiry
            // (the per-validate session lookup in `jwt_persisted_state_valid` already
            // covers it durably; this is the accelerator). Best-effort + tenant from
            // the validated claim. `0` expiry → the denylist's default TTL.
            let claim_tenant =
                crate::runtime::service::method_security::current_claim_context().tenant_id;
            let reason = if req.revoke_reason.trim().is_empty() {
                "session_revoked"
            } else {
                req.revoke_reason.trim()
            };
            // A public handle does not reveal the `jti`; the ended session and its
            // refresh family already refuse every bearer issued under it.
            if !by_handle {
                self.revoke_token_jti(
                    &authn::session_jti(&hash),
                    "session",
                    &claim_tenant,
                    0,
                    &req.principal_id,
                    reason,
                )
                .await?;
            }
            self.emit_event(AuthEvent::new(
                topics::SESSION_REVOKED,
                public_session_id.clone(),
                claim_tenant.clone(),
                serde_json::json!({
                    "session_public_id": public_session_id.clone(),
                    "revoke_reason": req.revoke_reason.clone(),
                    "revoked_by": req.principal_id.clone(),
                }),
            ))
            .await;
        }
        Ok(Response::new(authn_pb::RevokeSessionResponse {
            session_id: if ok { public_session_id } else { String::new() },
            revoked_at: None,
            operation_id: Uuid::new_v4().to_string(),
            revoked_count: i32::from(ok),
        }))
    }

    pub(super) async fn refresh_token_impl(
        &self,
        request: Request<authn_pb::RefreshTokenRequest>,
    ) -> Result<Response<authn_pb::RefreshTokenResponse>, Status> {
        let req = request.into_inner();
        let now = now_unix();
        // Phase 3 (I2.2): the primary refresh credential is a token-family token
        // (rt_<family>.<jti>). Rotate it atomically — reuse of a superseded value
        // revokes the whole family and emits a high-severity audit event.
        let presented = if !req.refresh_token.trim().is_empty() {
            req.refresh_token.clone()
        } else {
            req.session_id.clone()
        };
        if let Some(parts) = authn::token_family::parse_refresh_token(presented.trim()) {
            return self
                .refresh_with_family(&parts.family_id, &parts.jti, now)
                .await
                .map(Response::new);
        }
        // Legacy fallback: a server-side session id was presented as the refresh
        // credential (back-compat for session-only callers that predate the
        // token-family flow). No rotation token is returned in this path.
        let session_ref = presented;
        if session_ref.trim().is_empty() {
            return Err(session_invalid_fields(
                "refresh_token or session_id is required",
                [
                    (
                        "refresh_token",
                        "must include a refresh token or session id",
                    ),
                    ("session_id", "must include a refresh token or session id"),
                ],
            ));
        }
        // Mint a fresh short-lived access token bound to the session. The session
        // must be alive as for any call, idle time included, and keeps its end:
        // only RefreshSession moves that.
        let Some(rec) = authn::validate_session(
            self.sessions.as_ref(),
            &session_ref,
            &self.hash_key(),
            now,
            self.config.session_idle_ttl_secs,
        )
        .await
        .map_err(|err| session_internal_status("refresh_token_legacy_session", err))?
        else {
            return Err(Status::unauthenticated("invalid credential"));
        };
        // Re-resolve every refresh against current durable authority. Human
        // users get the latest role projection; service accounts must still
        // own an ACTIVE typed grant with matching tenant/project/identity.
        let grants = self
            .current_refresh_grants(
                &rec.user_id,
                &rec.tenant_id,
                &rec.project_id,
                &rec.service_identity,
                &rec.scopes,
            )
            .await?;
        let (access_token, access_exp) = self.issue_access_token(
            &rec.user_id,
            &rec.tenant_id,
            &rec.project_id,
            &grants.scopes,
            &grants.roles,
            &grants.service_identity,
            &session_ref,
            "refresh",
            account_kind_to_proto(grants.account_kind),
            now,
        );
        let access_token_expires_in = if access_exp > 0 {
            (access_exp - now as i64).max(0) as i32
        } else {
            self.config.session_ttl_secs as i32
        };
        Ok(Response::new(authn_pb::RefreshTokenResponse {
            access_token,
            access_token_expires_in,
            // Legacy session-id refresh path does not rotate a family token.
            refresh_token: String::new(),
            refresh_token_expires_in: 0,
            session_public_id: public_session_handle_from_hash(&rec.session_id_hash),
        }))
    }

    /// Token-family refresh (I2.2): atomically rotate the family, mint a fresh
    /// access token + the next refresh token, and fail closed (revoking the
    /// family) on reuse of a superseded refresh token.
    async fn refresh_with_family(
        &self,
        family_id: &str,
        jti: &str,
        now: u64,
    ) -> Result<authn_pb::RefreshTokenResponse, Status> {
        use super::token_family::RotateOutcome;
        match self.rotate_refresh_family(family_id, jti, now).await? {
            RotateOutcome::Rotated {
                new_refresh_token,
                family,
            } => {
                let grants = self
                    .current_refresh_grants(
                        &family.user_id,
                        &family.tenant_id,
                        &family.project_id,
                        "",
                        &[],
                    )
                    .await?;
                let (access_token, access_exp) = self.issue_access_token(
                    &family.user_id,
                    &family.tenant_id,
                    &family.project_id,
                    &grants.scopes,
                    &grants.roles,
                    &grants.service_identity,
                    &format!("rtf_{family_id}"),
                    "refresh",
                    account_kind_to_proto(grants.account_kind),
                    now,
                );
                let access_token_expires_in = if access_exp > 0 {
                    (access_exp - now as i64).max(0) as i32
                } else {
                    self.config.session_ttl_secs as i32
                };
                let session_public_id = self
                    .family_session_public_id(family_id, &family.tenant_id)
                    .await;
                Ok(authn_pb::RefreshTokenResponse {
                    access_token,
                    access_token_expires_in,
                    refresh_token: new_refresh_token,
                    refresh_token_expires_in: self.config.session_ttl_secs as i32,
                    session_public_id,
                })
            }
            // Reuse of a rotated-away token: the family is now revoked + audited
            // inside rotate_refresh_family. Fail closed.
            RotateOutcome::Reuse => Err(Status::unauthenticated("invalid credential")),
            RotateOutcome::NotFound => Err(Status::unauthenticated("invalid credential")),
        }
    }

    pub(super) async fn logout_impl(
        &self,
        request: Request<authn_pb::LogoutRequest>,
    ) -> Result<Response<authn_pb::LogoutResponse>, Status> {
        let req = request.into_inner();
        let now = now_unix();
        let (tenant_id, project_id) = logout_family_scope(req.context.as_ref())?;
        let authority = session_revoke_authority()?;
        let count = if req.all_sessions {
            let propagation_started = std::time::Instant::now();
            let mut principal_id = authority.principal_target(
                &req.context
                    .as_ref()
                    .map(|ctx| ctx.principal_id.clone())
                    .unwrap_or_default(),
            )?;
            // Naming nobody means yourself, for an administrator too.
            if principal_id.trim().is_empty() {
                principal_id = crate::runtime::service::method_security::current_claim_context()
                    .subject
                    .trim()
                    .to_string();
            }
            if principal_id.trim().is_empty() {
                return Err(session_invalid_fields(
                    "context.principal_id is required for all_sessions logout",
                    [(
                        "context.principal_id",
                        "must be a non-empty principal id when all_sessions is true",
                    )],
                ));
            }
            // Kill every refresh-token family for the principal too — otherwise a
            // refresh token survives the all-sessions logout and keeps minting
            // access tokens.
            self.check_principal_sessions(&authority, &principal_id)
                .await?;
            self.revoke_families_for_principal(&principal_id, &tenant_id, &project_id)
                .await?;
            self.sessions
                .revoke_all_for_principal(&principal_id, now)
                .await
                .map_err(|err| session_internal_status("logout_all_sessions", err))
                .map(|count| {
                    self.metrics.observe_revocation_propagation_seconds(
                        propagation_started.elapsed().as_secs_f64(),
                    );
                    count as i32
                })?
        } else {
            let requested_principal = req
                .context
                .as_ref()
                .map(|ctx| ctx.principal_id.clone())
                .unwrap_or_default();
            let (hash, by_handle) = self
                .session_target_hash(&req.session_id, &authority, &requested_principal)
                .await?;
            if authority.needs_session_record() {
                let record = self
                    .sessions
                    .get(&hash)
                    .await
                    .map_err(|err| session_internal_status("logout_session_owner", err))?;
                authority.check_session(record.as_ref())?;
            }
            let revoked = self
                .sessions
                .revoke(&hash, now)
                .await
                .map_err(|err| session_internal_status("logout_session", err))?;
            if revoked {
                // I2.3 — denylist the session handle (== JWT `jti`) so any still-valid
                // access token for this session is rejected cluster-wide on logout,
                // before its natural expiry. Best-effort accelerator over the durable
                // session lookup. Tenant comes from the validated claim.
                let claim_tenant =
                    crate::runtime::service::method_security::current_claim_context().tenant_id;
                if by_handle {
                    let public_session_id = public_session_handle_from_hash(&hash);
                    self.emit_event(AuthEvent::new(
                        topics::SESSION_REVOKED,
                        public_session_id.clone(),
                        claim_tenant,
                        serde_json::json!({
                            "session_public_id": public_session_id,
                            "revoke_reason": "logout",
                            "revoked_by": "",
                        }),
                    ))
                    .await;
                } else {
                    self.revoke_token_jti(
                        &authn::session_jti(&hash),
                        "session",
                        &claim_tenant,
                        0,
                        "",
                        "logout",
                    )
                    .await?;
                }
            }
            // Always replay the idempotent family revoke, even when the session
            // was already revoked by a prior partial Logout attempt. Otherwise a
            // retry after session-revoke/family-revoke failure would report success
            // while its refresh family remained live.
            self.revoke_families_for_session_hash(&hash, &tenant_id, &project_id)
                .await?;
            i32::from(revoked)
        };
        Ok(Response::new(authn_pb::LogoutResponse {
            sessions_revoked: count,
        }))
    }

    pub(super) async fn validate_token_impl(
        &self,
        request: Request<authn_pb::ValidateTokenRequest>,
    ) -> Result<Response<authn_pb::ValidateTokenResponse>, Status> {
        let req = request.into_inner();
        let now = now_unix();
        let token_type = authn_entity_pb::TokenType::try_from(req.token_type).unwrap_or_default();
        let response = match token_type {
            authn_entity_pb::TokenType::Session => {
                let rec = authn::validate_session(
                    self.sessions.as_ref(),
                    &req.token,
                    &self.hash_key(),
                    now,
                    self.config.session_idle_ttl_secs,
                )
                .await
                .map_err(|err| session_internal_status("validate_token_session", err))?;
                let rec = match rec {
                    Some(mut rec) if !rec.service_identity.trim().is_empty() => {
                        match self
                            .current_refresh_grants(
                                &rec.user_id,
                                &rec.tenant_id,
                                &rec.project_id,
                                &rec.service_identity,
                                &rec.scopes,
                            )
                            .await
                        {
                            Ok(grants) => {
                                rec.scopes = grants.scopes;
                                rec.roles = grants.roles;
                                rec.service_identity = grants.service_identity;
                                Some(rec)
                            }
                            Err(_) => None,
                        }
                    }
                    Some(rec) => Some(rec),
                    None => None,
                };
                validate_session_response(rec, now)
            }
            authn_entity_pb::TokenType::ApiKey => {
                let rec = authn::validate_api_key(
                    self.api_keys.as_ref(),
                    &req.token,
                    &self.api_key_hash_key(),
                    now,
                )
                .await
                .map_err(|err| session_internal_status("validate_token_api_key", err))?;
                let rec = match rec {
                    Some(mut rec) => {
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
                            Ok(Some(scopes)) => {
                                rec.scopes = scopes;
                                Some(rec)
                            }
                            Ok(None) => None,
                            Err(error) => {
                                return Err(session_internal_status(
                                    "validate_token_api_key_grant",
                                    error,
                                ));
                            }
                        }
                    }
                    None => None,
                };
                validate_api_key_response(rec)
            }
            authn_entity_pb::TokenType::JwtAccess | authn_entity_pb::TokenType::JwtRefresh => {
                // An access token, else a step-up token from VerifyMfaChallenge
                // (reported with its `step_up_action` and no scopes; the
                // bearer path never accepts one).
                let (claims, assurance) =
                    match crate::runtime::security::validate_bearer_token_with_assurance(
                        &self.security,
                        &req.token,
                    ) {
                        Ok(validated) => validated,
                        Err(_) => crate::runtime::security::validate_step_up_token(
                            &self.security,
                            &req.token,
                        )
                        .map_err(|_| Status::unauthenticated("invalid credential"))?,
                    };
                let is_step_up = !assurance.step_up_action.is_empty();
                let subject = claims.sub.clone().unwrap_or_default();
                // Phase 3: bind UDB-issued JWT validity to live persisted state
                // (user status + issuing-session revocation). See
                // `jwt_persisted_state_valid`.
                let user = match self.jwt_persisted_state_user(&claims, now).await? {
                    // A human subject's row was already read by the check.
                    super::JwtPersistedState::Valid { user: Some(user) } => Some(user),
                    // Service bearers were checked against the typed grant;
                    // read the account row once to name it.
                    super::JwtPersistedState::Valid { user: None } => {
                        self.load_subject_user(&subject).await?
                    }
                    super::JwtPersistedState::Rejected => {
                        self.metrics.record_auth_token_validation_failure();
                        return Ok(Response::new(authn_pb::ValidateTokenResponse {
                            valid: false,
                            ..Default::default()
                        }));
                    }
                };
                // A role that was taken away is no longer reported.
                let (scopes, roles) = self.present_token_grants(&claims).await;
                let principal = Principal {
                    principal_id: subject.clone(),
                    subject: subject.clone(),
                    user_id: subject.clone(),
                    service_identity: claims.service_identity.clone().unwrap_or_default(),
                    tenant_id: claims.tenant_id.clone().unwrap_or_default(),
                    project_id: claims.project_id.clone().unwrap_or_default(),
                    scopes,
                    roles,
                    provider_id: String::new(),
                    auth_method: authn::AuthnMethod::Jwt.as_str().to_string(),
                };
                // The account classification travels as a token claim, minted at
                // login; surface it here so a service-account JWT validates AS a
                // service account (UNSPECIFIED on legacy tokens minted before the
                // claim existed).
                let token_account_kind = claims.account_kind.unwrap_or(0);
                let jti = claims.jti.clone().unwrap_or_default();
                let session_hash = authn::session_hash_from_jti(&jti, &self.hash_key());
                // The session's stable public id: derived from the login token's
                // own handle, or — for a token refreshed from a family — from the
                // session hash that family was minted with. Equal to
                // LoginResponse.session_public_id for every token of the session.
                let session_public_id = if let Some(hash) = session_hash.as_deref() {
                    public_session_handle_from_hash(hash)
                } else if let Some(family_id) = jti.strip_prefix("rtf_") {
                    self.family_session_public_id(
                        family_id,
                        claims.tenant_id.as_deref().unwrap_or_default(),
                    )
                    .await
                } else {
                    String::new()
                };
                authn_pb::ValidateTokenResponse {
                    valid: true,
                    user_id: subject,
                    // A login token names its session here, as IntrospectToken
                    // does: by the public id, never by the session id, which is
                    // a credential of its own.
                    session_id: if session_hash.is_some() {
                        session_public_id.clone()
                    } else {
                        String::new()
                    },
                    session_public_id,
                    account_kind: token_account_kind,
                    tenant_id: principal.tenant_id.clone(),
                    roles: principal.roles.clone(),
                    expires_at: claims
                        .exp
                        .filter(|exp| *exp > 0)
                        .and_then(|exp| super::super::mappings::timestamp_from_unix(exp as u64)),
                    access_surface: if is_step_up { "step_up" } else { "jwt" }.to_string(),
                    device_id: String::new(),
                    token_id: self.public_jti(&jti),
                    session_type: authn_entity_pb::SessionType::Jwt as i32,
                    principal: Some(authn_principal_to_pb_for_user(
                        &principal,
                        0,
                        token_account_kind,
                        user.as_ref(),
                    )),
                    project_id: principal.project_id.clone(),
                    scopes: principal.scopes.clone(),
                    attributes: Default::default(),
                    acr: assurance.acr,
                    amr: assurance.amr,
                    auth_time: assurance.auth_time,
                    step_up_action: assurance.step_up_action,
                }
            }
            _ => {
                return Err(unsupported_validate_token_type_status());
            }
        };
        Ok(Response::new(response))
    }

    pub(super) async fn get_session_impl(
        &self,
        request: Request<authn_pb::GetSessionRequest>,
    ) -> Result<Response<authn_pb::GetSessionResponse>, Status> {
        let req = request.into_inner();
        let hash = authn::hash_secret(&req.session_id, &self.hash_key());
        let now = now_unix();
        let session = self
            .sessions
            .get(&hash)
            .await
            .map_err(|err| session_internal_status("get_session", err))?
            .map(|rec| session_record_to_pb(&rec, now));
        Ok(Response::new(authn_pb::GetSessionResponse { session }))
    }

    pub(super) async fn list_sessions_impl(
        &self,
        request: Request<authn_pb::ListSessionsRequest>,
    ) -> Result<Response<authn_pb::ListSessionsResponse>, Status> {
        let req = request.into_inner();
        if req.user_id.trim().is_empty() {
            return Err(session_invalid_fields(
                "user_id is required",
                [("user_id", "must be a non-empty user id")],
            ));
        }
        // D3: bind the target user to the validated bearer claim before reading
        // sessions, mirroring the ListDevices target-user authorization.
        self.authorize_list_sessions_target_user(&req.user_id)
            .await?;
        let now = now_unix();
        let page = req.page.as_ref();
        let (limit, offset, _) = bounded_page_window(page);
        let (sessions, total) = self
            .sessions
            .list_for_principal_page(&req.user_id, req.active_only, now, limit, offset)
            .await
            .map_err(|err| session_internal_status("list_sessions", err))?;
        let sessions = sessions
            .iter()
            .map(|rec| session_record_to_pb(rec, now))
            .collect();
        Ok(Response::new(authn_pb::ListSessionsResponse {
            sessions,
            page: Some(bounded_page_response(total, page)),
        }))
    }

    pub(super) async fn validate_csrf_impl(
        &self,
        request: Request<authn_pb::ValidateCsrfRequest>,
    ) -> Result<Response<authn_pb::ValidateCsrfResponse>, Status> {
        let req = request.into_inner();
        if req.session_id.trim().is_empty() || req.csrf_token.trim().is_empty() {
            return Ok(Response::new(authn_pb::ValidateCsrfResponse {
                valid: false,
            }));
        }
        let now = now_unix();
        // Signed double-submit cookie pattern: the CSRF token is a keyed HMAC
        // bound to the session id (issued at login). Validate the session is
        // live, then constant-time compare the presented token to the expected
        // binding — a forged token can't be produced without the server secret.
        let session_live = authn::validate_session(
            self.sessions.as_ref(),
            &req.session_id,
            &self.hash_key(),
            now,
            self.config.session_idle_ttl_secs,
        )
        .await
        .map_err(|err| session_internal_status("validate_csrf_session", err))?
        .is_some();
        let expected = self.csrf_token_for(&req.session_id);
        let token_ok = authn::constant_time_eq(&expected, &req.csrf_token);
        Ok(Response::new(authn_pb::ValidateCsrfResponse {
            valid: session_live && token_ok,
        }))
    }
}
