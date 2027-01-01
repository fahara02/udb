//! User lifecycle: create / read / list / update, status changes, and
//! admin-initiated password reset.

use super::*;

// gRPC paths for the admin-mutation RPCs, used to look up each method's
// `endpoint_security.decision_resource`/`policy_ref` and synthesize the per-action
// authz resource (`native.rpc:<path>`) for the native authz DECISION ENGINE
// (Tier-0 #5, D2-full). Defined once here so the resource string is consistent
// with the descriptor registry key (`/<package>.<Service>/<Method>`).
const AUTHN_CREATE_USER_PATH: &str = "/udb.core.authn.services.v1.AuthnService/CreateUser";
const AUTHN_UPDATE_USER_PATH: &str = "/udb.core.authn.services.v1.AuthnService/UpdateUser";
const AUTHN_CHANGE_USER_STATUS_PATH: &str =
    "/udb.core.authn.services.v1.AuthnService/ChangeUserStatus";
const AUTHN_ADMIN_RESET_PASSWORD_PATH: &str =
    "/udb.core.authn.services.v1.AuthnService/AdminResetPassword";
const AUTHN_SET_SERVICE_ACCOUNT_PASSWORD_PATH: &str =
    "/udb.core.authn.services.v1.AuthnService/SetServiceAccountPassword";
const AUTHN_ADMIN_SET_TEMPORARY_PASSWORD_PATH: &str =
    "/udb.core.authn.services.v1.AuthnService/AdminSetTemporaryPassword";

fn authn_core_invalid_fields<I, F, D>(message: impl Into<String>, fields: I) -> Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    crate::runtime::executor_utils::invalid_argument_fields(message, fields)
}

fn create_user_password_policy_status(message: impl Into<String>) -> Status {
    authn_core_invalid_fields(
        message,
        [(
            "password",
            "must satisfy the configured password policy for native users",
        )],
    )
}

fn create_user_password_secret_status() -> Status {
    authn_capability_status(
        "native_user_passwords",
        "password_hash_secret",
        "native user passwords require UDB_PASSWORD_HASH_SECRET or UDB_SESSION_HASH_SECRET",
    )
}

fn authn_core_policy_status(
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

fn authn_core_internal_status(operation: impl Into<String>, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authn", operation, message)
}

fn authn_read_tenant_scope_required_status() -> Status {
    authn_core_policy_status(
        "authn_user_read",
        "tenant_scoped_bearer_required",
        "operation requires a tenant-scoped bearer token or a cross-tenant admin role",
    )
}

fn authn_read_tenant_mismatch_status() -> Status {
    authn_core_policy_status(
        "authn_user_read",
        "tenant_mismatch",
        "request tenant must match the bearer token tenant",
    )
}

fn created_by_principal_mismatch_status() -> Status {
    authn_core_policy_status(
        "create_user",
        "created_by_principal_mismatch",
        "created_by principal must match the authenticated bearer subject",
    )
}

pub(super) fn user_record_to_pb(rec: &UserRecord) -> authn_entity_pb::User {
    let mut dto = authn_entity_pb::User {
        user_id: rec.user_id.clone(),
        username: rec.username.clone(),
        email: rec.email.clone(),
        // Phase 0 (seal sensitive surfaces): credential material must never leave
        // the process through an outbound DTO. `user_record_to_pb` feeds every
        // User response (Create/Get/List/Update/ChangeStatus), so the password
        // hash and the encrypted TOTP secret are redacted here unconditionally —
        // mirroring the API-key mapper, which already blanks `key_hash`. There is
        // no legitimate caller (admin included) that needs the hash over the wire.
        password_hash: String::new(),
        account_kind: account_kind_to_proto(rec.account_kind),
        status: account_status_to_proto(rec.status),
        tenant_id: rec.tenant_id.clone(),
        full_name: rec.full_name.clone(),
        totp_secret_enc: String::new(),
        mfa_enabled: rec.mfa_enabled,
        failed_login_count: rec.failed_login_count,
        locked_until: timestamp_from_unix(rec.locked_until_unix),
        email_verified_at: timestamp_from_unix(rec.email_verified_at_unix),
        last_login_at: timestamp_from_unix(rec.last_login_at_unix),
        created_by: rec.created_by.clone(),
        created_at: timestamp_from_unix(rec.created_at_unix),
        updated_at: timestamp_from_unix(rec.updated_at_unix),
        deleted_at: timestamp_from_unix(rec.deleted_at_unix),
        deleted_by: rec.deleted_by.clone(),
        project_id: rec.project_id.clone(),
        external_provider_id: rec.external_provider_id.clone(),
        external_subject: rec.external_subject.clone(),
        locale: rec.locale.clone(),
        timezone: String::new(),
        profile_attributes_json: crate::runtime::authn::profile::redact_profile_attributes_json(
            &rec.profile_attributes_json,
        ),
        external_references_json: "[]".to_string(),
        // Read with the user; written only by the dedicated phone UPDATEs
        // (set_user_phone / mark_phone_verified), never by the user upsert.
        phone: rec.phone.clone(),
        phone_verified_at: timestamp_from_unix(rec.phone_verified_at_unix),
        // Read with the user; written only by the dedicated UPDATE that sets or
        // clears a temporary password, never by the user upsert.
        password_change_required_at: timestamp_from_unix(rec.password_change_required_at_unix),
        // Read with the user; written only by the dedicated SMS-factor UPDATEs.
        sms_mfa_enrolled_at: timestamp_from_unix(rec.sms_mfa_enrolled_at_unix),
    };
    // §7: structurally blank every OUTPUT_VIEW_STORAGE_ONLY field (descriptor-driven
    // codegen) — covers new sensitive fields automatically, not just the hand-listed ones.
    crate::proto_redaction::RedactStorageOnly::redact_storage_only(&mut dto);
    dto
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use std::collections::BTreeSet;

    fn storage_only_field_names(message_full_name: &str) -> BTreeSet<String> {
        const OUTPUT_VIEW_STORAGE_ONLY: i32 = 1;
        let manifest = crate::runtime::descriptor_manifest::descriptor_contract_manifest_static();
        let message = manifest
            .messages
            .iter()
            .find(|message| message.full_name == message_full_name)
            .unwrap_or_else(|| panic!("descriptor message {message_full_name} must exist"));

        message
            .fields
            .iter()
            .filter(|field| {
                field
                    .db_column_security
                    .as_ref()
                    .is_some_and(|security| security.output_view == OUTPUT_VIEW_STORAGE_ONLY)
            })
            .map(|field| field.name.clone())
            .collect()
    }

    fn user_pb_string_field<'a>(pb: &'a authn_entity_pb::User, field: &str) -> &'a str {
        match field {
            "password_hash" => &pb.password_hash,
            "totp_secret_enc" => &pb.totp_secret_enc,
            other => panic!("User mapper has no storage-only assertion for {other}"),
        }
    }

    fn user_record() -> UserRecord {
        UserRecord {
            user_id: "user-1".to_string(),
            username: "ada".to_string(),
            email: "ada@example.com".to_string(),
            password_hash: "argon2id$secret".to_string(),
            account_kind: crate::runtime::authn::AccountKind::Person,
            status: crate::runtime::authn::AccountStatus::Active,
            tenant_id: "acme".to_string(),
            full_name: "Ada".to_string(),
            totp_secret_hash: "ciphertext".to_string(),
            mfa_enabled: true,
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
            profile_attributes_json: serde_json::json!({
                "display_theme": "dark",
                "_internal_score": 42,
                "nested": {
                    "api_token": "secret",
                    "nickname": "ada"
                }
            })
            .to_string(),
            phone: String::new(),
            phone_verified_at_unix: 0,
            locale: String::new(),
            password_change_required_at_unix: 0,
            sms_mfa_enrolled_at_unix: 0,
        }
    }

    #[test]
    fn user_mapper_redacts_storage_credentials_and_sensitive_profile_fields() {
        let pb = user_record_to_pb(&user_record());
        let attrs: serde_json::Value = serde_json::from_str(&pb.profile_attributes_json).unwrap();

        assert!(pb.password_hash.is_empty());
        assert!(pb.totp_secret_enc.is_empty());
        assert_eq!(attrs["display_theme"], "dark");
        assert_eq!(attrs["_internal_score"], "[REDACTED]");
        assert_eq!(attrs["nested"]["api_token"], "[REDACTED]");
        assert_eq!(attrs["nested"]["nickname"], "ada");
    }

    fn deny_test_service() -> AuthnServiceImpl {
        // A no-pool service is enough: the D1/D2 admin-mutation guards fire BEFORE
        // any DB access, so a cross-tenant call is denied without a live Postgres.
        // `session_hash_secret` is set so `password_hash_key()` is non-empty and the
        // create_user precondition does not short-circuit before the guard.
        let config = crate::runtime::authn::AuthnConfig {
            session_hash_secret: "deny-test-secret".to_string(),
            ..crate::runtime::authn::AuthnConfig::default()
        };
        AuthnServiceImpl::new(config, crate::runtime::security::SecurityConfig::default())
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

    #[test]
    fn authn_core_internal_status_carries_typed_detail() {
        let status = authn_core_internal_status("list_users", "list users failed: store closed");
        assert_internal_detail(&status, "list_users", "list users failed: store closed");
    }

    #[test]
    fn create_user_password_secret_status_carries_capability_detail() {
        let err = create_user_password_secret_status();

        assert_capability_detail(
            &err,
            "native_user_passwords",
            "password_hash_secret",
            "native user passwords require UDB_PASSWORD_HASH_SECRET or UDB_SESSION_HASH_SECRET",
        );
    }

    #[tokio::test]
    async fn create_user_missing_identity_carries_field_violations() {
        let err = deny_test_service()
            .create_user(Request::new(authn_pb::CreateUserRequest::default()))
            .await
            .expect_err("missing username/email must fail before authz or pool access");

        assert_eq!(
            err.message(),
            "username and one of email or phone are required"
        );
        assert_validation_fields(
            &err,
            &[
                ("username", "must be a non-empty username"),
                ("email", "must include an email address or a phone number"),
                ("phone", "must include an email address or a phone number"),
            ],
        );
    }

    #[test]
    fn create_user_identity_validation_matrix() {
        // Accepted: username plus email, phone, or both.
        for (email, phone) in [
            ("ada@example.com", ""),
            ("", "+8801712345678"),
            ("ada@example.com", "+14155550123"),
            ("", " +4915123456789 "),
        ] {
            validate_create_user_identity("ada", email, phone)
                .unwrap_or_else(|err| panic!("{email:?}/{phone:?} must pass: {err}"));
        }

        let err = validate_create_user_identity("ada", "", "").expect_err("no contact");
        assert_eq!(err.message(), "one of email or phone is required");
        assert_validation_fields(
            &err,
            &[
                ("email", "must include an email address or a phone number"),
                ("phone", "must include an email address or a phone number"),
            ],
        );

        let err =
            validate_create_user_identity(" ", "", "+8801712345678").expect_err("no username");
        assert_eq!(err.message(), "username is required");
        assert_validation_fields(&err, &[("username", "must be a non-empty username")]);

        for phone in [
            "8801712345678",
            "+0801712345678",
            "+123456",
            "+1234567890123456",
            "+88017-1234567",
            "+880 1712345678",
            "+",
        ] {
            let err = validate_create_user_identity("ada", "", phone)
                .expect_err("a malformed phone is refused");
            assert_eq!(err.message(), "phone must be an E.164 number", "{phone:?}");
            assert_validation_fields(
                &err,
                &[(
                    "phone",
                    "must be an E.164 number: + then 7 to 15 digits, not starting with 0",
                )],
            );
        }
        // A malformed phone is refused even when an email is present.
        assert!(validate_create_user_identity("ada", "ada@example.com", "12345").is_err());
    }

    #[test]
    fn e164_bounds_follow_the_documented_pattern() {
        assert!(is_e164_phone("+1234567"));
        assert!(is_e164_phone("+123456789012345"));
        assert!(!is_e164_phone("+123456"));
        assert!(!is_e164_phone("+1234567890123456"));
        assert!(!is_e164_phone("+01234567"));
    }

    #[tokio::test]
    async fn phone_only_create_user_without_sms_delivery_is_refused_before_any_write() {
        // No notifier is mounted and no OTP webhook is configured in unit
        // tests: a phone-only account could never receive its code.
        if crate::runtime::authn::otp_delivery_webhook_configured() {
            return;
        }
        let svc = deny_test_service();
        assert!(!svc.sms_code_delivery_available());
        assert_capability_detail(
            &sms_delivery_unavailable_status(),
            "create_user",
            "sms_delivery_unavailable",
            "a phone-only account needs SMS code delivery: configure an SMS provider in UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON or UDB_OTP_DELIVERY_WEBHOOK_URL",
        );
    }

    #[tokio::test]
    async fn get_user_missing_lookup_identity_carries_field_violations() {
        let err = deny_test_service()
            .get_user(Request::new(authn_pb::GetUserRequest::default()))
            .await
            .expect_err("missing lookup identity must fail before claim/store access");

        assert_eq!(
            err.message(),
            "one of user_id, username, or email is required"
        );
        assert_validation_fields(
            &err,
            &[
                ("user_id", "must include at least one lookup identity"),
                ("username", "must include at least one lookup identity"),
                ("email", "must include at least one lookup identity"),
            ],
        );
    }

    #[tokio::test]
    async fn change_user_status_missing_new_status_carries_field_violation() {
        let err = deny_test_service()
            .change_user_status(Request::new(authn_pb::ChangeUserStatusRequest::default()))
            .await
            .expect_err("missing new_status must fail before authz or store access");

        assert_eq!(err.message(), "new_status is required");
        assert_validation_fields(&err, &[("new_status", "must specify a target user status")]);
    }

    #[test]
    fn create_user_password_policy_status_carries_field_violation() {
        let err = create_user_password_policy_status("password must contain a symbol");

        assert_eq!(err.message(), "password must contain a symbol");
        assert_validation_fields(
            &err,
            &[(
                "password",
                "must satisfy the configured password policy for native users",
            )],
        );
    }

    /// Build a deny-test service whose admin-mutation handlers decide against a
    /// caller-supplied authz snapshot (the D2-full native decision engine).
    fn deny_test_service_with_snapshot(
        snapshot: crate::runtime::authz::AuthzSnapshot,
    ) -> AuthnServiceImpl {
        let cell = std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(snapshot));
        deny_test_service().with_authz_snapshot(Some(cell))
    }

    #[tokio::test]
    async fn create_user_denied_by_explicit_native_authz_policy() {
        // D2-full: the per-action NATIVE authz decision engine denies CreateUser
        // when an explicit Deny policy governs the synthesized RPC resource — even
        // though the caller passed the coarse transport gate AND carries the action
        // scope. Proves the decision engine (not just the scope) is consulted.
        use crate::runtime::authz::{AuthzPolicy, AuthzSnapshot, Effect};
        let deny = AuthzPolicy {
            id: "deny-create-user".to_string(),
            priority: 100,
            enabled: true,
            effect: Effect::Deny,
            action: "authn.user.create".to_string(),
            // CreateUser's endpoint_security declares `decision_resource:
            // "authn.CreateUser"`, so the engine authorizes against THAT resource
            // (not the synthetic `native.rpc:` form). The deny policy must target it.
            resource: "authn.CreateUser".to_string(),
            ..AuthzPolicy::default()
        };
        let snapshot = AuthzSnapshot {
            version: "test-v1".to_string(),
            policies: vec![deny],
            ..AuthzSnapshot::default()
        };
        let svc = deny_test_service_with_snapshot(snapshot);
        // Same-tenant body so the body-tenant guard does NOT fire first; the caller
        // carries the action scope so the scope gate passes — only the native
        // decision can deny here.
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "admin-a",
            "tenant-a",
            "",
            &["authn.user.create"],
            &[],
        );
        let req = Request::new(authn_pb::CreateUserRequest {
            username: "victim".to_string(),
            email: "victim@example.com".to_string(),
            password: "CorrectHorse1!".to_string(),
            tenant_id: "tenant-a".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.create_user_impl(req),
        )
        .await
        .expect_err("explicit native authz deny must block create_user");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            err.message().contains("denied by authz policy"),
            "deny should surface the native authz reason, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn create_user_denies_cross_tenant_body_even_with_action_scope() {
        // D1/D2: a tenant-A admin (carrying the create action scope) cannot mint a
        // tenant-B user. The body-tenant guard denies before any DB access.
        let svc = deny_test_service();
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "admin-a",
            "tenant-a",
            "",
            &["authn.user.create"],
            &[],
        );
        let req = Request::new(authn_pb::CreateUserRequest {
            username: "victim".to_string(),
            email: "victim@example.com".to_string(),
            password: "CorrectHorse1!".to_string(),
            tenant_id: "tenant-b".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.create_user_impl(req),
        )
        .await
        .expect_err("cross-tenant create_user must be denied");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn create_user_created_by_mismatch_carries_policy_detail() {
        let svc = deny_test_service();
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "admin-a",
            "tenant-a",
            "",
            &["authn.user.create"],
            &[],
        );
        let req = Request::new(authn_pb::CreateUserRequest {
            username: "victim".to_string(),
            email: "victim@example.com".to_string(),
            password: "CorrectHorse1!".to_string(),
            tenant_id: "tenant-a".to_string(),
            context: Some(crate::proto::udb::core::common::v1::RequestContext {
                principal_id: "other-admin".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.create_user_impl(req),
        )
        .await
        .expect_err("created_by mismatch must be denied before store access");
        assert_policy_detail(
            &err,
            "create_user",
            "created_by_principal_mismatch",
            "created_by principal must match the authenticated bearer subject",
        );
    }

    #[tokio::test]
    async fn create_user_denies_caller_without_action_scope() {
        // D2: authenticated, same-tenant, but no concrete action scope and no broad
        // admin scope → the per-action guard denies (coarse gate was the only check
        // before this fix).
        let svc = deny_test_service();
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "user-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let req = Request::new(authn_pb::CreateUserRequest {
            username: "newbie".to_string(),
            email: "newbie@example.com".to_string(),
            password: "CorrectHorse1!".to_string(),
            tenant_id: "tenant-a".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.create_user_impl(req),
        )
        .await
        .expect_err("missing action scope must be denied");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn read_tenant_filter_binds_empty_request_to_claim_tenant() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let tenant =
            crate::runtime::service::method_security::scope_claim_context_for_test(ctx, async {
                claim_bound_read_tenant("")
            })
            .await
            .expect("claim tenant should bind an empty read tenant");
        assert_eq!(tenant.as_deref(), Some("tenant-a"));
    }

    #[tokio::test]
    async fn read_tenant_filter_denies_cross_tenant_request_for_non_admin() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let err =
            crate::runtime::service::method_security::scope_claim_context_for_test(ctx, async {
                claim_bound_read_tenant("tenant-b")
            })
            .await
            .expect_err("non-admin read must stay in the claim tenant");
        assert_policy_detail(
            &err,
            "authn_user_read",
            "tenant_mismatch",
            "request tenant must match the bearer token tenant",
        );
    }

    #[tokio::test]
    async fn read_tenant_filter_denies_tenantless_non_admin() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "",
            "",
            &["udb:authn:read"],
            &[],
        );
        let err =
            crate::runtime::service::method_security::scope_claim_context_for_test(ctx, async {
                claim_bound_read_tenant("")
            })
            .await
            .expect_err("non-admin read must have a tenant-bound bearer");
        assert_policy_detail(
            &err,
            "authn_user_read",
            "tenant_scoped_bearer_required",
            "operation requires a tenant-scoped bearer token or a cross-tenant admin role",
        );
    }

    #[tokio::test]
    async fn read_tenant_filter_allows_empty_tenant_for_cross_tenant_admin() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "platform-admin",
            "",
            "",
            &[],
            &["platform_admin"],
        );
        let tenant =
            crate::runtime::service::method_security::scope_claim_context_for_test(ctx, async {
                claim_bound_read_tenant("")
            })
            .await
            .expect("cross-tenant admin may perform an unfiltered read");
        assert!(tenant.is_none());
    }

    /// Read-only [`UserStore`] double serving ONE canned record, so the
    /// user-resolution tests can drive the REAL serving path (`get_user_impl` /
    /// `list_users_impl` → `claim_bound_read_tenant` → the store's in-tenant
    /// lookups — the trait's actual default tenant filters in `runtime::authn`)
    /// without a live Postgres. `list_users` captures the tenant the handler
    /// bound, so the claim-tenant binding is asserted against the real store
    /// call rather than re-derived; the double itself never filters, so a
    /// filtered outcome can only come from the serving path. Every mutation
    /// fails closed. The Postgres store's SQL override of the in-tenant lookups
    /// is covered by the env-gated live suite (`tests/authn_user_live.rs`).
    struct CannedUserStore {
        record: UserRecord,
        listed_tenants: std::sync::Mutex<Vec<String>>,
    }

    impl CannedUserStore {
        fn new(record: UserRecord) -> Self {
            Self {
                record,
                listed_tenants: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn listed_tenants(&self) -> Vec<String> {
            self.listed_tenants
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }
    }

    #[async_trait::async_trait]
    impl crate::runtime::authn::UserStore for CannedUserStore {
        async fn put_user(&self, _record: UserRecord) -> Result<(), String> {
            Err("read-only canned user store (test double)".to_string())
        }

        async fn get_user_by_id(&self, user_id: &str) -> Result<Option<UserRecord>, String> {
            Ok((user_id == self.record.user_id).then(|| self.record.clone()))
        }

        async fn get_user_by_username(&self, username: &str) -> Result<Option<UserRecord>, String> {
            Ok((username == self.record.username).then(|| self.record.clone()))
        }

        async fn get_user_by_email(&self, email: &str) -> Result<Option<UserRecord>, String> {
            Ok((email == self.record.email).then(|| self.record.clone()))
        }

        async fn list_users(
            &self,
            tenant_id: &str,
            _account_kind: crate::runtime::authn::AccountKind,
            _status: crate::runtime::authn::AccountStatus,
        ) -> Result<Vec<UserRecord>, String> {
            self.listed_tenants
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(tenant_id.to_string());
            Ok(vec![self.record.clone()])
        }

        async fn delete_user(
            &self,
            _user_id: &str,
            _deleted_by: &str,
            _now_unix: u64,
        ) -> Result<bool, String> {
            Err("read-only canned user store (test double)".to_string())
        }

        async fn put_otp(&self, _record: crate::runtime::authn::OtpRecord) -> Result<(), String> {
            Err("read-only canned user store (test double)".to_string())
        }

        async fn get_otp(
            &self,
            _otp_id: &str,
        ) -> Result<Option<crate::runtime::authn::OtpRecord>, String> {
            Err("read-only canned user store (test double)".to_string())
        }

        async fn update_otp(
            &self,
            _record: crate::runtime::authn::OtpRecord,
        ) -> Result<(), String> {
            Err("read-only canned user store (test double)".to_string())
        }
    }

    fn user_record_in_tenant(tenant: &str) -> UserRecord {
        UserRecord {
            tenant_id: tenant.to_string(),
            ..user_record()
        }
    }

    /// Service over the canned read-only user store: the claim context plus the
    /// store's real default tenant filters do all the work (no Postgres).
    fn read_test_service(users: std::sync::Arc<CannedUserStore>) -> AuthnServiceImpl {
        let config = crate::runtime::authn::AuthnConfig {
            session_hash_secret: "deny-test-secret".to_string(),
            ..crate::runtime::authn::AuthnConfig::default()
        };
        AuthnServiceImpl::with_stores(
            config,
            crate::runtime::security::SecurityConfig::default(),
            std::sync::Arc::new(crate::runtime::authn::UnavailableSessionStore),
            std::sync::Arc::new(crate::runtime::authn::UnavailableApiKeyStore),
            users,
        )
    }

    #[tokio::test]
    async fn get_user_hides_cross_tenant_target_as_not_found() {
        // TEST-6: a tenant-A reader resolving a tenant-B user through the REAL
        // lookup-filter path (`get_user_impl` → `claim_bound_read_tenant` →
        // `get_user_by_id_in_tenant`) gets NOT_FOUND — the foreign record never
        // leaves the handler.
        let store = std::sync::Arc::new(CannedUserStore::new(user_record_in_tenant("tenant-b")));
        let svc = read_test_service(store);
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.get_user_impl(Request::new(authn_pb::GetUserRequest {
                user_id: "user-1".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("a tenant-B user must be NOT_FOUND for a tenant-A reader");
        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn get_user_resolves_same_tenant_target() {
        // Positive control for the cross-tenant test above: the SAME claim
        // context and the SAME lookup succeed when the record IS in the claim
        // tenant — proving the NOT_FOUND comes from the tenant filter, not the
        // test scaffolding.
        let store = std::sync::Arc::new(CannedUserStore::new(user_record_in_tenant("tenant-a")));
        let svc = read_test_service(store);
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let user = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.get_user_impl(Request::new(authn_pb::GetUserRequest {
                user_id: "user-1".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect("same-tenant get_user must resolve")
        .into_inner()
        .user
        .expect("resolved user");
        assert_eq!(user.user_id, "user-1");
        assert_eq!(user.tenant_id, "tenant-a");
    }

    #[tokio::test]
    async fn list_users_binds_empty_request_tenant_to_claim_tenant() {
        // TEST-6: an empty-tenant list from a tenant-bound reader reaches the
        // store ALREADY bound to the claim tenant (asserted on the captured
        // store call), never as an unfiltered cross-tenant list.
        let store = std::sync::Arc::new(CannedUserStore::new(user_record_in_tenant("tenant-a")));
        let svc = read_test_service(store.clone());
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let listed = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.list_users_impl(Request::new(authn_pb::ListUsersRequest::default())),
        )
        .await
        .expect("tenant-bound list_users must succeed")
        .into_inner();
        assert_eq!(
            store.listed_tenants(),
            vec!["tenant-a".to_string()],
            "the store lookup must be bound to the claim tenant"
        );
        assert_eq!(listed.users.len(), 1);
    }

    #[tokio::test]
    async fn list_users_denies_cross_tenant_request_before_store_access() {
        // TEST-6: a tenant-A reader requesting a tenant-B list is denied by the
        // real handler BEFORE any store access (fail closed).
        let store = std::sync::Arc::new(CannedUserStore::new(user_record_in_tenant("tenant-a")));
        let svc = read_test_service(store.clone());
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "reader-a",
            "tenant-a",
            "",
            &["udb:authn:read"],
            &[],
        );
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc.list_users_impl(Request::new(authn_pb::ListUsersRequest {
                tenant_id: "tenant-b".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("cross-tenant list_users must be denied");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            store.listed_tenants().is_empty(),
            "the deny must fire before any store access"
        );
    }

    #[test]
    fn user_mapper_blanks_descriptor_storage_only_fields() {
        let storage_only = storage_only_field_names("udb.core.authn.entity.v1.User");
        assert_eq!(
            storage_only,
            ["password_hash", "totp_secret_enc"]
                .into_iter()
                .map(str::to_string)
                .collect()
        );

        let pb = user_record_to_pb(&user_record());
        for field in storage_only {
            assert!(
                user_pb_string_field(&pb, &field).is_empty(),
                "descriptor storage-only User field {field} must be blanked by the mapper"
            );
        }
    }
}

fn claim_bound_read_tenant(request_tenant: &str) -> Result<Option<String>, Status> {
    let request_tenant = request_tenant.trim();
    if !crate::runtime::service::method_security::claim_context_present() {
        return Ok((!request_tenant.is_empty()).then(|| request_tenant.to_string()));
    }

    let ctx = crate::runtime::service::method_security::current_claim_context();
    if ctx.is_cross_tenant_admin() {
        return Ok((!request_tenant.is_empty()).then(|| request_tenant.to_string()));
    }

    let claim_tenant = ctx.tenant_id.trim();
    if claim_tenant.is_empty() {
        tracing::warn!(
            target: "udb.audit.authz",
            subject = %ctx.subject,
            "DENY: authn read requires a tenant-bound bearer or cross-tenant admin"
        );
        return Err(authn_read_tenant_scope_required_status());
    }

    if !request_tenant.is_empty() && request_tenant != claim_tenant {
        tracing::warn!(
            target: "udb.audit.authz",
            subject = %ctx.subject,
            claim_tenant = %claim_tenant,
            request_tenant = %request_tenant,
            "DENY: authn read tenant does not match the validated bearer tenant"
        );
        return Err(authn_read_tenant_mismatch_status());
    }

    Ok(Some(claim_tenant.to_string()))
}

/// E.164 as CreateUser accepts it: `+`, a non-zero leading digit, 7 to 15
/// digits in all (`^\+[1-9]\d{6,14}$`).
/// A BCP 47 language tag for a user's messages (`bn`, `en-US`): at most 35
/// letters, digits and hyphens; empty means English. Auth codes, magic links
/// and invitations render in this language when a template for it exists.
pub(super) fn validated_user_locale(raw: &str) -> Result<String, Status> {
    let locale = raw.trim();
    let valid = locale.len() <= 35
        && locale
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
        && !locale.starts_with('-')
        && !locale.ends_with('-');
    if valid {
        Ok(locale.to_string())
    } else {
        Err(authn_core_invalid_fields(
            "locale must be a BCP 47 language tag",
            [(
                "locale",
                "must be at most 35 letters, digits and hyphens, e.g. bn or en-US",
            )],
        ))
    }
}

/// Write `users.locale`. Like the phone columns, the locale is written by this
/// dedicated UPDATE (inside the caller's transaction), never by the user upsert.
pub(super) async fn set_user_locale_in_tx(
    conn: &mut sqlx::PgConnection,
    user_id: &Uuid,
    locale: &str,
) -> Result<(), Status> {
    let um = crate::runtime::native_catalog::native_model(
        "udb.core.authn.entity.v1.User",
        &["user_id", "locale", "updated_at"],
    );
    let sql = format!(
        "UPDATE {rel} SET {locale} = $2, {updated} = now() WHERE {uid} = $1",
        rel = um.relation,
        locale = um.q("locale"),
        updated = um.q("updated_at"),
        uid = um.q("user_id"),
    );
    sqlx::query(&sql)
        .bind(user_id)
        .bind(locale)
        .execute(&mut *conn)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("user locale update failed", &err)
        })?;
    Ok(())
}

pub(super) fn is_e164_phone(phone: &str) -> bool {
    let Some(digits) = phone.strip_prefix('+') else {
        return false;
    };
    (7..=15).contains(&digits.len())
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && !digits.starts_with('0')
}

/// CreateUser identity: a username, plus an email or an E.164 phone (or both).
/// Every missing field is named in the field violations.
pub(super) fn validate_create_user_identity(
    username: &str,
    email: &str,
    phone: &str,
) -> Result<(), Status> {
    let missing_username = username.trim().is_empty();
    let missing_contact = email.trim().is_empty() && phone.trim().is_empty();
    let mut violations = Vec::new();
    if missing_username {
        violations.push(("username", "must be a non-empty username"));
    }
    if missing_contact {
        violations.push(("email", "must include an email address or a phone number"));
        violations.push(("phone", "must include an email address or a phone number"));
    }
    if !violations.is_empty() {
        let message = match (missing_username, missing_contact) {
            (true, true) => "username and one of email or phone are required",
            (true, false) => "username is required",
            _ => "one of email or phone is required",
        };
        return Err(authn_core_invalid_fields(message, violations));
    }
    let phone = phone.trim();
    if !phone.is_empty() && !is_e164_phone(phone) {
        return Err(authn_core_invalid_fields(
            "phone must be an E.164 number",
            [(
                "phone",
                "must be an E.164 number: + then 7 to 15 digits, not starting with 0",
            )],
        ));
    }
    Ok(())
}

fn sms_delivery_unavailable_status() -> Status {
    authn_capability_status(
        "create_user",
        "sms_delivery_unavailable",
        "a phone-only account needs SMS code delivery: configure an SMS provider in UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON or UDB_OTP_DELIVERY_WEBHOOK_URL",
    )
}

impl AuthnServiceImpl {
    /// Whether an SMS code can actually reach the phone: the operator webhook,
    /// or the mounted NotificationService WITH a provider for the SMS channel.
    /// A mounted NotificationService alone only queues the code, which then
    /// fails after the no-provider grace window, so it does not count.
    pub(super) fn sms_code_delivery_available(&self) -> bool {
        authn::otp_delivery_webhook_configured()
            || self.system_notifier.as_ref().is_some_and(|notifier| {
                notifier.can_deliver(
                    crate::proto::udb::core::notification::entity::v1::NotificationChannel::Sms
                        as i32,
                )
            })
    }

    pub(super) async fn create_user_impl(
        &self,
        request: Request<authn_pb::CreateUserRequest>,
    ) -> Result<Response<authn_pb::CreateUserResponse>, Status> {
        if self.password_hash_key().is_empty() {
            return Err(create_user_password_secret_status());
        }
        let req = request.into_inner();
        validate_create_user_identity(&req.username, &req.email, &req.phone)?;
        let locale = validated_user_locale(&req.locale)?;
        let phone = req.phone.trim().to_string();
        // A phone-only account: every code it needs (verification, invite)
        // travels by SMS instead of email.
        let phone_only = req.email.trim().is_empty();
        // D2: per-action authz beyond the coarse transport `udb:admin` gate, plus
        // D1: the new user's body tenant/project must match the validated bearer
        // tenant/project (a tenant-A admin token cannot mint a tenant-B user) unless
        // the caller is a cross-tenant admin. Both fail closed + audit on deny.
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.create",
            &[
                "authn.user.create",
                "authn.user.write",
                // The method's own descriptor scope: a least-privilege service
                // grant that passed the transport gate must pass this one too.
                "udb:authn:create-user",
                "udb:authn:admin",
            ],
        )?;
        // D2-full: per-action NATIVE authz decision via the shared decision engine
        // (the same AuthzSnapshot the AuthzService decides against). Denies on an
        // explicit policy deny; returns the engine's real `decision_id` to thread
        // into the audit compliance envelope below.
        let decision_id = self
            .decide_action_native(&claim_ctx, AUTHN_CREATE_USER_PATH, "authn.user.create")
            .await?;
        // 01.4.2.1 — resolve the tenant/project to STORE from the verified claim
        // (validate-equal on a non-empty body; inherit the claim tenant/project on
        // an omitted body so the row is visible to claim-bound reads instead of
        // being stored as ""). Same fail-closed semantics as the prior
        // enforce_body_tenant_matches_claim call.
        let (tenant_id, project_id) =
            crate::runtime::service::method_security::resolve_body_tenant_scope(
                &claim_ctx,
                &req.tenant_id,
                &req.project_id,
            )?;
        // Invite: no password now; the user sets one with the emailed code.
        let invite = req.password_setup_required;
        if invite && !req.password.is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "password_setup_required creates the account without a password; leave password empty",
                [(
                    "password",
                    "must be empty when password_setup_required is set",
                )],
            ));
        }
        // An admin hands the password over in person (password_change_required)
        // and/or vouches for the email (email_verified_by_admin): both need the
        // temporary-password authority and a recorded reason, and the account
        // starts ACTIVE with no verification code.
        let temporary = req.password_change_required;
        let email_attested = req.email_verified_by_admin;
        let admin_reason = req.admin_reason.trim().to_string();
        let mut admin_decision_id = String::new();
        if temporary || email_attested {
            crate::runtime::service::method_security::authorize_action(
                &claim_ctx,
                "authn.user.password.set_temporary",
                &["udb:authn:admin-set-temporary-password", "udb:authn:admin"],
            )?;
            admin_decision_id = self
                .decide_action_native(
                    &claim_ctx,
                    AUTHN_ADMIN_SET_TEMPORARY_PASSWORD_PATH,
                    "authn.user.password.set_temporary",
                )
                .await?;
            if admin_reason.is_empty() {
                return Err(authn_core_invalid_fields(
                    "admin_reason is required with password_change_required or \
                     email_verified_by_admin: it is recorded with the account",
                    [("admin_reason", "must not be empty")],
                ));
            }
            if invite {
                return Err(authn_core_invalid_fields(
                    "password_setup_required (an emailed invite) cannot be combined with \
                     password_change_required or email_verified_by_admin",
                    [(
                        "password_setup_required",
                        "must be false with an admin-set password or attested email",
                    )],
                ));
            }
        }
        if temporary {
            if req.password.is_empty() || !req.external_provider_id.trim().is_empty() {
                return Err(authn_core_invalid_fields(
                    "password_change_required needs the temporary password in `password`, and \
                     an account with a UDB password (no external_provider_id)",
                    [("password", "must carry the temporary password")],
                ));
            }
            let kind = account_kind_from_proto(req.account_kind);
            if !matches!(
                kind,
                crate::runtime::authn::AccountKind::Unspecified
                    | crate::runtime::authn::AccountKind::Person
            ) {
                return Err(crate::runtime::executor_utils::failed_precondition_fields(
                    "password_change_required is for a person; a service account's password is \
                     set with SetServiceAccountPassword",
                    [("account_kind", "must be PERSON")],
                ));
            }
        }
        if email_attested && req.email.trim().is_empty() {
            return Err(authn_core_invalid_fields(
                "email_verified_by_admin needs an email to attest",
                [("email", "must not be empty with email_verified_by_admin")],
            ));
        }
        // Passwordless: a tenant whose auth policy says password_required=false
        // accepts an empty password; the account then signs in by one-time
        // code (SendLoginOtp / LoginWithOtp). The policy is read only for such
        // a request, so every other CreateUser is unchanged.
        let passwordless = !invite
            && req.password.is_empty()
            && req.external_provider_id.trim().is_empty()
            && !self.tenant_password_required(&tenant_id).await?;
        // Externally-provisioned (SSO/OIDC) users have no local password to vet.
        if !invite && !passwordless && req.external_provider_id.trim().is_empty() {
            authn::PasswordPolicy::from_env()
                .validate(&req.password)
                .map_err(create_user_password_policy_status)?;
        }
        // An invited or passwordless account holds the hash of a random secret
        // nobody knows, so no password matches it (until ResetPassword sets one).
        let initial_password = if invite || passwordless {
            format!("{}{}", Uuid::new_v4(), Uuid::new_v4())
        } else {
            req.password.clone()
        };
        let now = now_unix();
        let user_id = Uuid::new_v4().to_string();
        // Default an unspecified request to PERSON, then cross the adapter boundary
        // into the domain enum so the record never carries a proto integer.
        let account_kind = match account_kind_from_proto(req.account_kind) {
            crate::runtime::authn::AccountKind::Unspecified => {
                crate::runtime::authn::AccountKind::Person
            }
            kind => kind,
        };
        // 01.4.3.1 — attribution comes from the verified claim, not a forgeable body
        // principal. Default an omitted `created_by` to the bearer subject; a body
        // principal that disagrees with the bearer (and is not a cross-tenant /
        // impersonation admin) is rejected so attribution cannot be forged. Skipped
        // on the in-process loopback path where no claim context is installed.
        let body_principal = req
            .context
            .as_ref()
            .map(|ctx| ctx.principal_id.trim().to_string())
            .unwrap_or_default();
        let created_by = if !crate::runtime::service::method_security::claim_context_present() {
            body_principal
        } else if body_principal.is_empty() {
            claim_ctx.subject.clone()
        } else if body_principal.as_str() != claim_ctx.subject.trim()
            && !claim_ctx.is_cross_tenant_admin()
        {
            return Err(created_by_principal_mismatch_status());
        } else {
            body_principal
        };
        let rec = UserRecord {
            user_id: user_id.clone(),
            username: req.username.trim().to_ascii_lowercase(),
            email: req.email.trim().to_ascii_lowercase(),
            password_hash: authn::password_cpu::hash(&initial_password, &self.password_hash_key())
                .await
                .map_err(|err| authn_core_internal_status("create_user_password_hash", err))?,
            account_kind,
            status: if invite {
                crate::runtime::authn::AccountStatus::PasswordSetupRequired
            } else if temporary || email_attested {
                crate::runtime::authn::AccountStatus::Active
            } else {
                crate::runtime::authn::AccountStatus::PendingVerification
            },
            tenant_id,
            full_name: req.full_name,
            totp_secret_hash: String::new(),
            mfa_enabled: false,
            failed_login_count: 0,
            locked_until_unix: 0,
            email_verified_at_unix: if email_attested { now } else { 0 },
            last_login_at_unix: 0,
            created_by,
            created_at_unix: now,
            updated_at_unix: now,
            deleted_at_unix: 0,
            deleted_by: String::new(),
            project_id,
            external_provider_id: req.external_provider_id,
            external_subject: req.external_subject,
            profile_attributes_json: serde_json::to_string(&req.profile_attributes)
                .unwrap_or_else(|_| "{}".to_string()),
            phone: phone.clone(),
            phone_verified_at_unix: 0,
            locale: String::new(),
            password_change_required_at_unix: if temporary { now } else { 0 },
            sms_mfa_enrolled_at_unix: 0,
        };
        // Prepare the verification OTP (record + plaintext code) WITHOUT
        // persisting or sending it yet, so the row can land inside the same
        // transaction as the user upsert and the registration event. The
        // notification is a side-effect that cannot be rolled back, so it is sent
        // only AFTER the transaction commits (best-effort, post-commit).
        // An invite sends a password-reset code instead: completing it sets the
        // password and proves the address in one step. A phone-only account
        // gets the same codes by SMS: a phone-verification code, or the invite's
        // password-reset code.
        let otp_type = match (invite, phone_only) {
            (true, _) => authn_entity_pb::OtpType::PasswordReset as i32,
            (false, true) => authn_entity_pb::OtpType::PhoneVerification as i32,
            (false, false) => authn_entity_pb::OtpType::EmailVerification as i32,
        };
        let (otp_channel, otp_target) = if phone_only {
            ("sms", phone.as_str())
        } else {
            ("email", rec.email.as_str())
        };
        // An account whose only code channel cannot be delivered could never be
        // verified or activated: refuse it before anything is written.
        // An admin-created account (temporary password or attested email) is
        // ACTIVE at once: no verification code is issued or sent.
        let sends_code = !(temporary || email_attested);
        if sends_code && phone_only && !self.sms_code_delivery_available() {
            return Err(sms_delivery_unavailable_status());
        }
        let prepared_otp = if sends_code {
            Some(self.prepare_otp_record(
                &rec,
                otp_type,
                otp_channel,
                otp_target,
                format!("create_user:{user_id}"),
                now,
            )?)
        } else {
            None
        };
        let otp_id = prepared_otp
            .as_ref()
            .map(|(otp_rec, _)| otp_rec.otp_id.clone())
            .unwrap_or_default();
        let otp_channel = prepared_otp
            .as_ref()
            .map(|(otp_rec, _)| otp_rec.delivery_channel.clone())
            .unwrap_or_default();
        let otp_address = prepared_otp
            .as_ref()
            .map(|(otp_rec, _)| otp_rec.delivery_address.clone())
            .unwrap_or_default();
        let event = AuthEvent::new(
            topics::USER_REGISTERED,
            rec.user_id.clone(),
            rec.tenant_id.clone(),
            serde_json::json!({
                "user_id": rec.user_id.clone(),
                "username": rec.username.clone(),
                "email": rec.email.clone(),
                "tenant_id": rec.tenant_id.clone(),
                "project_id": rec.project_id.clone(),
                "account_kind": account_kind_to_proto(rec.account_kind),
                "created_by": rec.created_by.clone(),
                // Admin attestations, audited with the account (never the password).
                "password_change_required": temporary,
                "email_verified_by_admin": email_attested,
                "admin_reason": admin_reason.clone(),
                "admin_decision_id": admin_decision_id.clone(),
            }),
        )
        .with_correlation(format!("create_user:{user_id}"))
        // D2-full: link the native authz decision to the audit record so the
        // compliance envelope carries the real per-action `decision_id`.
        .with_compliance(ComplianceEnvelope {
            actor: claim_ctx.subject.clone(),
            actor_project: claim_ctx.project_id.clone(),
            target_resource: rec.user_id.clone(),
            target_tenant: rec.tenant_id.clone(),
            target_project: rec.project_id.clone(),
            operation: "create".to_string(),
            outcome: "success".to_string(),
            reason_code: if temporary || email_attested {
                "admin_attested".to_string()
            } else {
                "authz_allow".to_string()
            },
            decision_id: decision_id.clone(),
            ..ComplianceEnvelope::default()
        });
        // Atomicity (§7): the user upsert, its email-verification OTP row, and the
        // USER_REGISTERED audit/outbox event commit in ONE transaction — a failure
        // at any step (incl. the audit write) rolls the whole creation back rather
        // than leaving a user without its OTP or without its event.
        let pool = self.require_pool()?;
        let mut tx = pool.begin().await.map_err(|err| {
            authn_core_internal_status(
                "create_user_tx_begin",
                format!("create user tx begin failed: {err}"),
            )
        })?;
        self.users
            .put_user_in_tx(&mut *tx, rec.clone())
            .await
            .map_err(crate::runtime::executor_utils::status_from_store_string)?;
        if !phone.is_empty() {
            // Recorded unverified; the SMS code (phone-only) or a later
            // SendPhoneVerification proves it.
            self.users
                .set_user_phone_in_tx(&mut *tx, &rec.user_id, &phone)
                .await
                .map_err(crate::runtime::executor_utils::status_from_store_string)?;
        }
        if !locale.is_empty() {
            let user_uuid = Uuid::parse_str(&rec.user_id)
                .map_err(|err| authn_core_internal_status("create_user_locale", err.to_string()))?;
            set_user_locale_in_tx(&mut *tx, &user_uuid, &locale).await?;
        }
        if temporary {
            self.users
                .set_password_change_required_in_tx(&mut *tx, &rec.user_id, Some(now))
                .await
                .map_err(crate::runtime::executor_utils::status_from_store_string)?;
        }
        let otp_code = match prepared_otp {
            Some((otp_rec, otp_code)) => {
                self.users
                    .put_otp_in_tx(&mut *tx, otp_rec)
                    .await
                    .map_err(crate::runtime::executor_utils::status_from_store_string)?;
                Some(otp_code)
            }
            None => None,
        };
        self.emit_event_in_tx(&mut *tx, event).await?;
        tx.commit().await.map_err(|err| {
            authn_core_internal_status(
                "create_user_tx_commit",
                format!("create user commit failed: {err}"),
            )
        })?;
        // Post-commit, best-effort OTP delivery (cannot be rolled back; the OTP is
        // already durable and the caller holds the otp_id).
        if let Some(otp_code) = otp_code {
            self.deliver_otp_code(
                &rec,
                &otp_channel,
                &otp_address,
                &otp_code,
                otp_type,
                &otp_id,
            )
            .await;
        }
        Ok(Response::new(authn_pb::CreateUserResponse {
            user: Some(user_record_to_pb(&rec)),
            otp_id,
        }))
    }

    pub(super) async fn get_user_impl(
        &self,
        request: Request<authn_pb::GetUserRequest>,
    ) -> Result<Response<authn_pb::GetUserResponse>, Status> {
        let req = request.into_inner();
        let has_user_id = !req.user_id.trim().is_empty();
        let has_username = !req.username.trim().is_empty();
        let has_email = !req.email.trim().is_empty();
        if !has_user_id && !has_username && !has_email {
            return Err(authn_core_invalid_fields(
                "one of user_id, username, or email is required",
                [
                    ("user_id", "must include at least one lookup identity"),
                    ("username", "must include at least one lookup identity"),
                    ("email", "must include at least one lookup identity"),
                ],
            ));
        }
        let tenant = claim_bound_read_tenant("")?;
        let user = if has_user_id {
            if let Some(tenant) = tenant.as_deref() {
                self.users
                    .get_user_by_id_in_tenant(&req.user_id, tenant)
                    .await
            } else {
                self.users.get_user_by_id(&req.user_id).await
            }
        } else if has_username {
            let username = req.username.to_ascii_lowercase();
            if let Some(tenant) = tenant.as_deref() {
                self.users
                    .get_user_by_username_in_tenant(&username, tenant)
                    .await
            } else {
                self.users.get_user_by_username(&username).await
            }
        } else {
            let email = req.email.to_ascii_lowercase();
            if let Some(tenant) = tenant.as_deref() {
                self.users.get_user_by_email_in_tenant(&email, tenant).await
            } else {
                self.users.get_user_by_email(&email).await
            }
        }
        .map_err(|err| authn_core_internal_status("get_user", err))?
        .ok_or_else(super::authn_user_not_found_status)?;
        Ok(Response::new(authn_pb::GetUserResponse {
            user: Some(user_record_to_pb(&user)),
        }))
    }

    pub(super) async fn list_users_impl(
        &self,
        request: Request<authn_pb::ListUsersRequest>,
    ) -> Result<Response<authn_pb::ListUsersResponse>, Status> {
        let req = request.into_inner();
        let tenant = claim_bound_read_tenant(&req.tenant_id)?;
        let page = req.page.as_ref();
        let (limit, offset, _) = bounded_page_window(page);
        let (users, total) = self
            .users
            .list_users_page(
                tenant.as_deref().unwrap_or(""),
                account_kind_from_proto(req.account_kind),
                account_status_from_proto(req.status),
                limit,
                offset,
            )
            .await
            .map_err(|err| authn_core_internal_status("list_users", err))?;
        let users = users.iter().map(user_record_to_pb).collect();
        Ok(Response::new(authn_pb::ListUsersResponse {
            users,
            page: Some(bounded_page_response(total, page)),
        }))
    }

    pub(super) async fn update_user_impl(
        &self,
        request: Request<authn_pb::UpdateUserRequest>,
    ) -> Result<Response<authn_pb::UpdateUserResponse>, Status> {
        let req = request.into_inner();
        // D2 + D1: require a concrete update action scope (beyond the coarse
        // transport gate), then bind the operation to the validated bearer tenant.
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.update",
            &[
                "authn.user.update",
                "authn.user.write",
                "udb:authn:update-user",
                "udb:authn:admin",
            ],
        )?;
        // D2-full: per-action native authz decision (denies on an explicit policy
        // deny). UpdateUser emits no domain event, so the decision_id is not
        // threaded into an envelope here; the decision still gates the mutation.
        let _decision_id = self
            .decide_action_native(&claim_ctx, AUTHN_UPDATE_USER_PATH, "authn.user.update")
            .await?;
        let mut rec = self
            .users
            .get_user_by_id(&req.user_id)
            .await
            .map_err(|err| authn_core_internal_status("update_user_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        // The EXISTING user must be in the caller's tenant (a tenant-A admin cannot
        // edit a tenant-B user). Cross-tenant admins bypass.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &rec.tenant_id,
            &rec.project_id,
        )?;
        super::erase_user::refuse_erased_account(&rec)?;
        // If the request RE-TARGETS the user's tenant/project, the new values must
        // also be within the caller's authority — otherwise a tenant-A admin could
        // move a user into tenant-B. Cross-tenant admins may relocate freely.
        if !req.tenant_id.trim().is_empty() || !req.project_id.trim().is_empty() {
            crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
                &claim_ctx,
                &req.tenant_id,
                &req.project_id,
            )?;
        }
        let identity_before = (
            rec.email.clone(),
            rec.external_provider_id.clone(),
            rec.external_subject.clone(),
        );
        let update_mask = crate::runtime::service::native_helpers::update_mask_path_set(
            req.update_mask.as_ref(),
            &[
                "full_name",
                "email",
                "tenant_id",
                "account_kind",
                "project_id",
                "profile_attributes",
                "external_provider_id",
                "external_subject",
                "locale",
            ],
        )?;
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "full_name",
            !req.full_name.trim().is_empty(),
        ) {
            rec.full_name = req.full_name;
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "email",
            !req.email.trim().is_empty(),
        ) {
            rec.email = req.email.trim().to_ascii_lowercase();
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "tenant_id",
            !req.tenant_id.trim().is_empty(),
        ) {
            rec.tenant_id = req.tenant_id;
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "account_kind",
            req.account_kind != authn_entity_pb::AccountKind::Unspecified as i32,
        ) {
            rec.account_kind = account_kind_from_proto(req.account_kind);
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "project_id",
            !req.project_id.trim().is_empty(),
        ) {
            rec.project_id = req.project_id;
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "external_provider_id",
            !req.external_provider_id.trim().is_empty(),
        ) {
            rec.external_provider_id = req.external_provider_id;
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "external_subject",
            !req.external_subject.trim().is_empty(),
        ) {
            rec.external_subject = req.external_subject;
        }
        if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "profile_attributes",
            !req.profile_attributes.is_empty(),
        ) {
            rec.profile_attributes_json =
                serde_json::to_string(&req.profile_attributes).unwrap_or_else(|_| "{}".to_string());
        }
        let new_locale = if crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "locale",
            !req.locale.trim().is_empty(),
        ) {
            Some(validated_user_locale(&req.locale)?)
        } else {
            None
        };
        // The address and the linked identity are ways into the account: a reset
        // code goes to the one, a sign-in arrives through the other.
        if rec.email != identity_before.0
            || rec.external_provider_id != identity_before.1
            || rec.external_subject != identity_before.2
        {
            self.refuse_platform_authority_target(&rec.user_id).await?;
        }
        rec.updated_at_unix = now_unix();
        self.users
            .put_user(rec.clone())
            .await
            .map_err(crate::runtime::executor_utils::status_from_store_string)?;
        if let Some(locale) = new_locale {
            let user_uuid = Uuid::parse_str(&rec.user_id)
                .map_err(|err| authn_core_internal_status("update_user_locale", err.to_string()))?;
            let pool = self.require_pool()?;
            let mut conn = pool
                .acquire()
                .await
                .map_err(|err| authn_core_internal_status("update_user_locale", err.to_string()))?;
            set_user_locale_in_tx(&mut conn, &user_uuid, &locale).await?;
            rec.locale = locale;
        }
        Ok(Response::new(authn_pb::UpdateUserResponse {
            user: Some(user_record_to_pb(&rec)),
        }))
    }

    pub(super) async fn change_user_status_impl(
        &self,
        request: Request<authn_pb::ChangeUserStatusRequest>,
    ) -> Result<Response<authn_pb::ChangeUserStatusResponse>, Status> {
        let req = request.into_inner();
        if req.new_status == authn_entity_pb::UserStatus::Unspecified as i32 {
            return Err(authn_core_invalid_fields(
                "new_status is required",
                [("new_status", "must specify a target user status")],
            ));
        }
        // D2: status changes are privileged; require a concrete action scope.
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.status.write",
            &[
                "authn.user.status.write",
                "authn.user.write",
                "udb:authn:change-user-status",
                "udb:authn:admin",
            ],
        )?;
        // D2-full: per-action native authz decision; decision_id is threaded into
        // the USER_STATUS_CHANGED compliance envelope below.
        let decision_id = self
            .decide_action_native(
                &claim_ctx,
                AUTHN_CHANGE_USER_STATUS_PATH,
                "authn.user.status.write",
            )
            .await?;
        let mut rec = self
            .users
            .get_user_by_id(&req.user_id)
            .await
            .map_err(|err| authn_core_internal_status("change_user_status_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        // D1: the target user must be in the caller's tenant (cross-tenant admins
        // bypass) — a tenant-A admin cannot suspend/lock a tenant-B user.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &rec.tenant_id,
            &rec.project_id,
        )?;
        self.refuse_platform_authority_target(&rec.user_id).await?;
        super::erase_user::refuse_erased_account(&rec)?;
        let old_status = account_status_to_proto(rec.status);
        rec.status = account_status_from_proto(req.new_status);
        let now = now_unix();
        rec.updated_at_unix = now;
        // Back to ACTIVE is also the admin unlock: clear the failed-sign-in lock,
        // which a status change would otherwise leave in force for 15 minutes.
        if req.new_status == authn_entity_pb::UserStatus::Active as i32 {
            rec.failed_login_count = 0;
            rec.locked_until_unix = 0;
        }
        // A blocked user keeps no live credential: a status that refuses sign-in
        // also ends every session and refresh family, in the same transaction, so
        // nothing minted before the change keeps working after it.
        let ends_sessions = matches!(
            authn_entity_pb::UserStatus::try_from(req.new_status),
            Ok(authn_entity_pb::UserStatus::Suspended
                | authn_entity_pb::UserStatus::Locked
                | authn_entity_pb::UserStatus::Deactivated)
        );
        let event = AuthEvent::new(
            topics::USER_STATUS_CHANGED,
            rec.user_id.clone(),
            rec.tenant_id.clone(),
            serde_json::json!({
                "user_id": rec.user_id.clone(),
                "old_status": old_status,
                "new_status": req.new_status,
                "reason": req.reason.clone(),
                "tenant_id": rec.tenant_id.clone(),
            }),
        )
        .with_correlation(format!("change_user_status:{}", rec.user_id))
        // D2-full: link the native authz decision to the status-change audit row.
        .with_compliance(ComplianceEnvelope {
            actor: claim_ctx.subject.clone(),
            actor_project: claim_ctx.project_id.clone(),
            target_resource: rec.user_id.clone(),
            target_tenant: rec.tenant_id.clone(),
            target_project: rec.project_id.clone(),
            operation: "status_change".to_string(),
            outcome: "success".to_string(),
            reason_code: "authz_allow".to_string(),
            decision_id: decision_id.clone(),
            ..ComplianceEnvelope::default()
        });
        // Atomicity (§7): the user-status UPDATE and its audit event commit in one
        // transaction on the shared auth Postgres pool.
        let pool = self.require_pool()?;
        let mut tx = pool.begin().await.map_err(|err| {
            authn_core_internal_status(
                "change_user_status_tx_begin",
                format!("status change tx begin failed: {err}"),
            )
        })?;
        self.users
            .put_user_in_tx(&mut *tx, rec.clone())
            .await
            .map_err(|err| authn_core_internal_status("change_user_status_store", err))?;
        if ends_sessions {
            self.sessions
                .revoke_all_for_principal_in_tx(&mut *tx, &rec.user_id, now)
                .await
                .map_err(|err| {
                    authn_core_internal_status(
                        "change_user_status_revoke_sessions",
                        err.to_string(),
                    )
                })?;
            self.revoke_all_user_families_on(&mut *tx, &rec.user_id, "user_status_changed")
                .await?;
            self.forget_quick_unlock_pin_in_tx(
                &mut *tx,
                &rec.user_id,
                &rec.tenant_id,
                &claim_ctx.subject,
                "account_status_changed",
            )
            .await?;
        }
        self.emit_event_in_tx(&mut *tx, event).await?;
        tx.commit().await.map_err(|err| {
            authn_core_internal_status(
                "change_user_status_tx_commit",
                format!("status change commit failed: {err}"),
            )
        })?;
        Ok(Response::new(authn_pb::ChangeUserStatusResponse {
            user: Some(user_record_to_pb(&rec)),
        }))
    }

    pub(super) async fn admin_reset_password_impl(
        &self,
        request: Request<authn_pb::AdminResetPasswordRequest>,
    ) -> Result<Response<authn_pb::AdminResetPasswordResponse>, Status> {
        let req = request.into_inner();
        // D2: admin password reset is highly privileged; require a concrete action
        // scope beyond the coarse transport gate.
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.password.reset",
            &[
                "authn.user.password.reset",
                "authn.user.write",
                // The method's own descriptor scope: a least-privilege grant
                // that passed the transport gate must pass this one too
                // (same rule as CreateUser).
                "udb:authn:admin-reset-password",
                "udb:authn:admin",
            ],
        )?;
        // D2-full: per-action native authz decision (denies on an explicit policy
        // deny). The reset issues an OTP whose event is emitted inside `issue_otp`;
        // the decision still gates this highly-privileged mutation.
        let _decision_id = self
            .decide_action_native(
                &claim_ctx,
                AUTHN_ADMIN_RESET_PASSWORD_PATH,
                "authn.user.password.reset",
            )
            .await?;
        let user = self
            .users
            .get_user_by_id(&req.user_id)
            .await
            .map_err(|err| authn_core_internal_status("admin_reset_password_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        // D1: the target user must be in the caller's tenant (cross-tenant admins
        // bypass) — a tenant-A admin cannot trigger a reset for a tenant-B user.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &user.tenant_id,
            &user.project_id,
        )?;
        // The same per-(user, type) cooldown SendOTP enforces: an admin loop
        // must not flood a user's inbox with reset codes.
        self.enforce_otp_cooldown(
            &user.user_id,
            authn_entity_pb::OtpType::PasswordReset as i32,
            now_unix(),
        )
        .await?;
        let (otp_id, _code) = self
            .issue_otp(
                &user,
                authn_entity_pb::OtpType::PasswordReset as i32,
                format!("admin_reset_password:{}", user.user_id),
                now_unix(),
            )
            .await?;
        self.forget_quick_unlock_pin(&user.user_id, &user.tenant_id, "admin_password_reset")
            .await;
        Ok(Response::new(authn_pb::AdminResetPasswordResponse {
            otp_id,
        }))
    }
    /// Set a service account's password as an admin of its tenant. A service account
    /// has no mailbox for AdminResetPassword's code and ChangePassword needs the current
    /// password, so a lost password left the account unable to sign in again. Never for
    /// a person: a person resets through their own verified channel.
    pub(super) async fn set_service_account_password_impl(
        &self,
        request: Request<authn_pb::SetServiceAccountPasswordRequest>,
    ) -> Result<Response<authn_pb::SetServiceAccountPasswordResponse>, Status> {
        let req = request.into_inner();
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.password.reset",
            &[
                "authn.user.password.reset",
                "authn.user.write",
                "udb:authn:admin-reset-password",
                "udb:authn:admin",
            ],
        )?;
        let _decision_id = self
            .decide_action_native(
                &claim_ctx,
                AUTHN_SET_SERVICE_ACCOUNT_PASSWORD_PATH,
                "authn.user.password.reset",
            )
            .await?;
        if req.reason.trim().is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "reason is required: it is recorded with the password change",
                [("reason", "must not be empty")],
            ));
        }
        authn::PasswordPolicy::from_env()
            .validate(&req.new_password)
            .map_err(|err| {
                crate::runtime::executor_utils::invalid_argument_fields(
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
            .map_err(|err| authn_core_internal_status("set_service_account_password_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        // The target must be in the caller's tenant, and the one the request names.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &user.tenant_id,
            &user.project_id,
        )?;
        if !req.tenant_id.trim().is_empty() && req.tenant_id.trim() != user.tenant_id.trim() {
            return Err(super::authn_user_not_found_status());
        }
        if user.account_kind != authn::AccountKind::ServiceAccount {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                "SetServiceAccountPassword sets a service account's password; this user is a \
                 person, who resets through their own verified channel (ForgotPassword / \
                 AdminResetPassword)",
                [("user_id", "must name a service account")],
            ));
        }
        let now = now_unix();
        user.password_hash =
            authn::password_cpu::hash(&req.new_password, &self.password_hash_key())
                .await
                .map_err(|err| {
                    authn_core_internal_status("set_service_account_password_hash", err)
                })?;
        user.updated_at_unix = now;
        let tenant_id = user.tenant_id.clone();
        self.users.put_user(user).await.map_err(|err| {
            authn_core_internal_status("set_service_account_password_store", err.to_string())
        })?;
        // Sessions opened with the old password end with it.
        let revoked = self
            .sessions
            .revoke_all_for_principal(&req.user_id, now)
            .await
            .map_err(|err| {
                authn_core_internal_status("set_service_account_password_revoke", err)
            })?;
        let actor = claim_ctx.subject.clone();
        self.emit_event(
            AuthEvent::new(
                topics::PASSWORD_CHANGED,
                req.user_id.clone(),
                tenant_id,
                serde_json::json!({
                    "user_id": req.user_id.clone(),
                    "is_reset": true,
                    "changed_by": actor.clone(),
                    "reason": req.reason.trim(),
                    "revoked_sessions": revoked,
                }),
            )
            .with_correlation(format!("service_account_password:{}", req.user_id))
            .with_compliance(ComplianceEnvelope {
                actor,
                target_resource: req.user_id.clone(),
                operation: "service_account_password_set".to_string(),
                outcome: "success".to_string(),
                reason_code: "admin_set".to_string(),
                auth_method: "bearer".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authn_pb::SetServiceAccountPasswordResponse {
            user_id: req.user_id,
            changed_at: timestamp_from_unix(now),
            revoked_sessions: revoked as i64,
        }))
    }

    /// Give a PERSON a temporary password, as an admin of their tenant. The
    /// password, the password_change_required mark, the end of every session
    /// and refresh family, and the audit event commit in one transaction. The
    /// password never reaches a log, an event, a response or an error.
    pub(super) async fn admin_set_temporary_password_impl(
        &self,
        request: Request<authn_pb::AdminSetTemporaryPasswordRequest>,
    ) -> Result<Response<authn_pb::AdminSetTemporaryPasswordResponse>, Status> {
        if self.password_hash_key().is_empty() {
            return Err(create_user_password_secret_status());
        }
        let req = request.into_inner();
        let claim_ctx = crate::runtime::service::method_security::current_claim_context();
        // Only the method's own scope or the broad authn admin scope: a reset or
        // user-write grant does not carry the power to choose a person's password.
        crate::runtime::service::method_security::authorize_action(
            &claim_ctx,
            "authn.user.password.set_temporary",
            &["udb:authn:admin-set-temporary-password", "udb:authn:admin"],
        )?;
        let decision_id = self
            .decide_action_native(
                &claim_ctx,
                AUTHN_ADMIN_SET_TEMPORARY_PASSWORD_PATH,
                "authn.user.password.set_temporary",
            )
            .await?;
        let reason = req.reason.trim().to_string();
        if reason.is_empty() {
            return Err(authn_core_invalid_fields(
                "reason is required: it is recorded with the temporary password",
                [("reason", "must not be empty")],
            ));
        }
        authn::PasswordPolicy::from_env()
            .validate(&req.temporary_password)
            .map_err(|err| {
                authn_core_invalid_fields(
                    err,
                    [(
                        "temporary_password",
                        "must satisfy the configured password policy",
                    )],
                )
            })?;
        let mut user = self
            .users
            .get_user_by_id(&req.user_id)
            .await
            .map_err(|err| authn_core_internal_status("admin_set_temporary_password_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        // D1: the target must be in the caller's tenant (cross-tenant admins
        // bypass); a tenant-A admin cannot choose a tenant-B person's password.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &user.tenant_id,
            &user.project_id,
        )?;
        self.refuse_platform_authority_target(&user.user_id).await?;
        super::erase_user::refuse_erased_account(&user)?;
        if user.account_kind != authn::AccountKind::Person {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                "AdminSetTemporaryPassword sets a person's temporary password; a service \
                 account's password is set with SetServiceAccountPassword, and an account \
                 of another kind has no password an admin may choose",
                [("user_id", "must name a person")],
            ));
        }
        if !user.external_provider_id.trim().is_empty() {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                "this person signs in through an external identity provider; their password \
                 is managed there, not by UDB",
                [("user_id", "must name a person with a UDB password")],
            ));
        }
        let now = now_unix();
        user.password_hash =
            authn::password_cpu::hash(&req.temporary_password, &self.password_hash_key())
                .await
                .map_err(|err| {
                    authn_core_internal_status("admin_set_temporary_password_hash", err)
                })?;
        // The admin's new password also ends a failed-sign-in lock.
        user.failed_login_count = 0;
        user.locked_until_unix = 0;
        user.updated_at_unix = now;
        let user_id = user.user_id.clone();
        let tenant_id = user.tenant_id.clone();
        let project_id = user.project_id.clone();
        let pool = self.require_pool()?;
        let mut tx = pool.begin().await.map_err(|err| {
            authn_core_internal_status(
                "admin_set_temporary_password_tx_begin",
                format!("temporary password tx begin failed: {err}"),
            )
        })?;
        self.users
            .put_user_in_tx(&mut *tx, user)
            .await
            .map_err(|err| authn_core_internal_status("admin_set_temporary_password_store", err))?;
        self.users
            .set_password_change_required_in_tx(&mut *tx, &user_id, Some(now))
            .await
            .map_err(|err| authn_core_internal_status("admin_set_temporary_password_mark", err))?;
        let revoked = self
            .sessions
            .revoke_all_for_principal_in_tx(&mut *tx, &user_id, now)
            .await
            .map_err(|err| {
                authn_core_internal_status("admin_set_temporary_password_revoke", err)
            })?;
        self.revoke_all_user_families_on(&mut *tx, &user_id, "temporary_password_set")
            .await?;
        self.forget_quick_unlock_pin_in_tx(
            &mut *tx,
            &user_id,
            &tenant_id,
            &claim_ctx.subject,
            "temporary_password_set",
        )
        .await?;
        let actor = claim_ctx.subject.clone();
        self.emit_event_in_tx(
            &mut *tx,
            AuthEvent::new(
                topics::TEMPORARY_PASSWORD_SET,
                user_id.clone(),
                tenant_id.clone(),
                serde_json::json!({
                    "user_id": user_id.clone(),
                    "set_by": actor.clone(),
                    "reason": reason,
                    "decision_id": decision_id.clone(),
                    "revoked_sessions": revoked,
                    "tenant_id": tenant_id.clone(),
                    "project_id": project_id.clone(),
                }),
            )
            .with_correlation(format!("temporary_password:{user_id}"))
            .with_compliance(ComplianceEnvelope {
                actor,
                actor_project: claim_ctx.project_id.clone(),
                target_resource: user_id.clone(),
                target_tenant: tenant_id,
                target_project: project_id,
                operation: "temporary_password_set".to_string(),
                outcome: "success".to_string(),
                reason_code: "admin_set".to_string(),
                auth_method: "bearer".to_string(),
                decision_id,
                ..ComplianceEnvelope::default()
            }),
        )
        .await?;
        tx.commit().await.map_err(|err| {
            authn_core_internal_status(
                "admin_set_temporary_password_tx_commit",
                format!("temporary password commit failed: {err}"),
            )
        })?;
        Ok(Response::new(authn_pb::AdminSetTemporaryPasswordResponse {
            user_id,
            password_change_required_at: timestamp_from_unix(now),
            revoked_sessions: revoked as i64,
        }))
    }
}
