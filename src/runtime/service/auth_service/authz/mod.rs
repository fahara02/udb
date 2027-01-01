//! `AuthzService` handler over an atomically-swappable [`AuthzSnapshot`], with
//! an optional Postgres-backed policy/role-binding/relationship store.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::udb::core::authz::entity::v1 as authz_entity_pb;
use crate::proto::udb::core::authz::services::v1 as authz_pb;
use authz_pb::authz_service_server::AuthzService;

use super::mappings::{
    authz_principal_to_runtime, decision_to_pb, effect_to_entity, entity_effect_to_runtime,
    page_response, policy_from_pg_row, policy_to_rule_pb, resource_to_runtime, scopes_to_db,
    timestamp_from_unix,
};
use super::now_unix;
use crate::ir::{
    ComparisonOp, ConflictStrategy, LogicalAssignment, LogicalDelete, LogicalFilter,
    LogicalPagination, LogicalProjection, LogicalRead, LogicalRecord, LogicalUpdate, LogicalValue,
    LogicalWrite,
};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::authz::Effect;
use crate::runtime::authz::{
    AuthzPolicy, AuthzQuery, AuthzSnapshot, Decision, PolicyEngine, Principal, RelationshipTuple,
    ResourceRef, RoleBinding, RoleTokenScopes,
};
use crate::runtime::channels::{ChannelManager, ChannelPermit, OperationChannel};
use crate::runtime::core::native_store::NativeEntityTransactionOp;
use crate::runtime::native_catalog::{NativeModel, native_model};
use crate::runtime::service::native_helpers::{
    metadata_tenant_id, native_next_page_token_for_total, native_offset_page_window,
    tenant_only_native_service_context,
};

use super::events::{self, AuthEvent, AuthEventSink, topics};

// Topic submodules: inherent `impl AuthzServiceImpl` blocks (+ helpers); the
// single `impl AuthzService` trait block below delegates to them.
pub(crate) mod allow_audit;
mod audit;
mod delegation;
mod tuples;

// Phase K: Authz Policy Governance. Pure logic in `governance_logic`; DB-backed
// handlers split across topic submodules (drafts, activation, simulation, store).
mod governance;
// Invitation acceptance binds roles and must honour governed mode too.
pub(crate) use governance::governed_mode_enabled;
mod governance_activate;
mod governance_drafts;
mod governance_logic;
mod governance_sim;
mod governance_store;

fn authz_capability_status(
    operation: &'static str,
    capability_required: &'static str,
    message: &'static str,
) -> Status {
    crate::runtime::executor_utils::capability_status(
        "authz",
        operation,
        capability_required,
        message,
    )
}

fn authz_not_found_status(
    operation: &'static str,
    schema_code: &'static str,
    message: &'static str,
) -> Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::NotFound,
        "authz",
        operation,
        schema_code,
        message,
    )
}

fn authz_internal_status(operation: impl Into<String>, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authz", operation, message)
}

/// The dev/bootstrap default-allow escape hatch (`UDB_ABAC_DEFAULT_ALLOW`). Read
/// when assembling the PG-warmed authorization snapshot so it SURVIVES reloads —
/// the broker's data plane reads this same cell. Production leaves it unset
/// (deny-by-default). Named `abac_*` for continuity with the documented env var.
fn abac_default_allow_env() -> bool {
    crate::runtime::security::abac_default_allow_requested()
}

fn governed_direct_mutation_status(rpc: &'static str, policy_decision_id: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        "authz_governed_direct_mutation",
        policy_decision_id,
        format!(
            "governed mode: direct {rpc} is disabled; create a policy draft and activate it (or use break-glass governance)"
        ),
    )
}

fn authz_attribution_policy_status(
    operation: &'static str,
    policy_decision_id: &'static str,
    message: &'static str,
) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        operation,
        policy_decision_id,
        message,
    )
}

/// Recover the tenant authority already verified by method security for Authz
/// identifier-only mutations. These request messages do not repeat tenant_id,
/// but their neutral IR targets are tenant-scoped and must never compile under
/// an empty RequestContext.
fn authz_tenant_mutation_context(
    metadata: &tonic::metadata::MetadataMap,
    operation: &'static str,
) -> Result<crate::RequestContext, Status> {
    let tenant_id = metadata_tenant_id(metadata).ok_or_else(|| {
        authz_attribution_policy_status(
            operation,
            "tenant_metadata_required",
            "tenant-scoped metadata is required",
        )
    })?;
    Ok(tenant_only_native_service_context(metadata, &tenant_id))
}

fn created_by_caller_mismatch_status(operation: &'static str) -> Status {
    authz_attribution_policy_status(
        operation,
        "created_by_caller_mismatch",
        "created_by must match the authenticated caller",
    )
}

fn assigned_by_caller_mismatch_status() -> Status {
    authz_attribution_policy_status(
        "assign_role",
        "assigned_by_caller_mismatch",
        "assigned_by must match the authenticated caller",
    )
}

fn reserved_platform_role_status(operation: &'static str, message: &'static str) -> Status {
    authz_attribution_policy_status(
        operation,
        "reserved_platform_role_authority_required",
        message,
    )
}

/// Platform-authority role tokens are claim authority, not tenant-defined labels.
/// A normal role create or literal tuple must never be able to manufacture one.
fn is_reserved_platform_role(role: &str) -> bool {
    crate::runtime::service::method_security::is_platform_authority_role(role)
}

/// A platform role loaded from the durable role table is trusted only when it is
/// an explicitly system-owned, global role.  This provenance check also prevents
/// a role planted by an older vulnerable binary from becoming authority after an
/// upgrade.
fn platform_role_has_system_provenance(
    role: &str,
    is_system: bool,
    role_tenant: &str,
    role_project: &str,
    role_scope_type: &str,
) -> bool {
    !is_reserved_platform_role(role)
        || (is_system
            && role_tenant.trim().is_empty()
            && role_project.trim().is_empty()
            && matches!(
                role_scope_type.trim().to_ascii_uppercase().as_str(),
                "GLOBAL" | "ROLE_SCOPE_TYPE_GLOBAL"
            ))
}

fn require_platform_claim_for_reserved_role(
    role: &str,
    operation: &'static str,
) -> Result<(), Status> {
    if !is_reserved_platform_role(role)
        || !crate::runtime::service::method_security::claim_context_present()
    {
        return Ok(());
    }
    let claim = crate::runtime::service::method_security::current_claim_context();
    if claim.is_cross_tenant_admin() {
        Ok(())
    } else {
        Err(reserved_platform_role_status(
            operation,
            "reserved platform roles require an existing platform-authorized identity",
        ))
    }
}

/// Most token scopes one role may confer on a person.
const ROLE_TOKEN_SCOPES_MAX: usize = 128;
/// Most characters those scopes may have together. They travel in the access
/// token on every call, and request headers are limited by servers and proxies.
const ROLE_TOKEN_SCOPES_MAX_TOTAL_CHARS: usize = 7_680;
/// Longest single role token scope, in characters.
const ROLE_TOKEN_SCOPE_MAX_CHARS: usize = 120;

/// The token scopes a role may confer on a PERSON (`token_scopes`): every
/// entry non-empty, at most [`ROLE_TOKEN_SCOPE_MAX_CHARS`] characters with no
/// whitespace or control characters, and never a scope the service-scope
/// validator forbids (wildcard / admin / owner / superuser / root segment,
/// platform authority), never any `*`, and never the token-exchange scope.
/// Deduplicated case-insensitively, first spelling kept, at most
/// [`ROLE_TOKEN_SCOPES_MAX`] and [`ROLE_TOKEN_SCOPES_MAX_TOTAL_CHARS`]. A refusal is INVALID_ARGUMENT on `token_scopes`.
fn validated_role_token_scopes(raw: &[String]) -> Result<Vec<String>, Status> {
    let refuse = |message: String, description: &str| {
        authz_invalid_fields(message, [("token_scopes", description.to_string())])
    };
    for scope in raw {
        let scope = scope.trim();
        if scope.is_empty() {
            return Err(refuse(
                "token_scopes must not contain an empty scope".to_string(),
                "every scope must be non-empty",
            ));
        }
        if scope.chars().count() > ROLE_TOKEN_SCOPE_MAX_CHARS
            || scope.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(refuse(
                format!("token scope '{scope}' is malformed"),
                "every scope must be at most 120 characters with no whitespace or control characters",
            ));
        }
        if scope.contains('*')
            || super::grants::is_forbidden_service_scope(scope)
            || scope.eq_ignore_ascii_case(super::memberships::EXCHANGE_TENANT_TOKEN_SCOPE)
            || scope.eq_ignore_ascii_case(super::delegated_tokens::DELEGATE_TOKEN_SCOPE)
        {
            return Err(refuse(
                format!("token scope '{scope}' cannot be conferred by a role"),
                "must not be a wildcard, admin, owner, platform or token-exchange scope",
            ));
        }
    }
    let scopes = super::grants::normalized_scope_list(raw);
    if scopes.len() > ROLE_TOKEN_SCOPES_MAX {
        return Err(refuse(
            format!("token_scopes must contain at most {ROLE_TOKEN_SCOPES_MAX} scopes"),
            "must contain at most 128 distinct scopes",
        ));
    }
    let total: usize = scopes.iter().map(|scope| scope.chars().count()).sum();
    if total > ROLE_TOKEN_SCOPES_MAX_TOTAL_CHARS {
        return Err(refuse(
            format!(
                "token_scopes are {total} characters together; at most {ROLE_TOKEN_SCOPES_MAX_TOTAL_CHARS} fit in an access token"
            ),
            "must be at most 7680 characters together",
        ));
    }
    Ok(scopes)
}

/// `organization_owner` projects the tenant superuser scopes (`udb:admin`,
/// `udb:*`) into the bearer's token, so granting or revoking it is reserved for
/// a caller who already holds it (in its own tenant; the cross-tenant check
/// runs separately) or a cross-tenant admin. Holding `udb:authz:assign-role`
/// alone would otherwise let any role administrator mint a tenant owner. Keyed
/// on the role CODE, which is what token issuance projects from.
fn require_owner_claim_for_owner_role(role: &str, operation: &'static str) -> Result<(), Status> {
    if !role
        .trim()
        .eq_ignore_ascii_case(crate::runtime::service::auth_service::ORG_OWNER_ROLE_CODE)
        || !crate::runtime::service::method_security::claim_context_present()
    {
        return Ok(());
    }
    let claim = crate::runtime::service::method_security::current_claim_context();
    let holds_owner = claim.roles.iter().any(|held| {
        held.trim()
            .eq_ignore_ascii_case(crate::runtime::service::auth_service::ORG_OWNER_ROLE_CODE)
    });
    if claim.is_cross_tenant_admin() || holds_owner {
        Ok(())
    } else {
        Err(authz_attribution_policy_status(
            operation,
            "organization_owner_authority_required",
            "only an organization_owner or a cross-tenant admin may grant or revoke organization_owner",
        ))
    }
}

fn policy_bundle_signing_not_configured_status() -> Status {
    authz_capability_status(
        "policy_bundle_signing",
        "policy_bundle_signing_secret",
        "policy bundle signing is not configured; set UDB_POLICY_BUNDLE_SECRET \
                 (or UDB_SESSION_HASH_SECRET)",
    )
}

fn policy_rule_model() -> NativeModel {
    native_model(
        "udb.core.authz.entity.v1.PolicyRule",
        &[
            "policy_id",
            "subject",
            "domain",
            "object",
            "action",
            "effect",
            "condition",
            "description",
            "is_active",
            "created_by",
            "deleted_at",
            "tenant_id",
            "deleted_by",
            "project_id",
            "resource_type",
            "attributes_json",
        ],
    )
}

fn policy_tuple_model() -> NativeModel {
    native_model(
        "udb.core.authz.entity.v1.PolicyTuple",
        &[
            "tuple_kind",
            "subject",
            "domain",
            "object",
            "action",
            "effect",
            "condition",
            "tenant_id",
            "project_id",
        ],
    )
}

fn role_model() -> NativeModel {
    native_model(
        "udb.core.authz.entity.v1.Role",
        &[
            "role_id",
            "name",
            "description",
            "is_system",
            "is_active",
            "created_by",
            "deleted_at",
            "tenant_id",
            "deleted_by",
            "role_code",
            "domain",
            "project_id",
            "scope_type",
            "access_surface",
            "metadata_json",
            "token_scopes_json",
        ],
    )
}

fn user_role_model() -> NativeModel {
    native_model(
        "udb.core.authz.entity.v1.UserRole",
        &[
            "user_role_id",
            "user_id",
            "role_id",
            "domain",
            "assigned_by",
            "expires_at",
            "created_by",
            "tenant_id",
        ],
    )
}

fn access_decision_audit_model() -> NativeModel {
    native_model(
        "udb.core.authz.entity.v1.AccessDecisionAudit",
        &[
            "decision_audit_id",
            "user_id",
            "domain",
            "object",
            "action",
            "effect",
            "decision_source",
            "matched_rule",
            "reason",
            "ip_address",
            "correlation_id",
            "decided_at",
            "tenant_id",
            // Phase L3 task4 expanded compliance columns.
            "decision_id",
            "policy_version",
            "relationship_version",
            "purpose",
            "scopes",
            "matched_policy_ids",
            "project_id",
            "actor_kind",
            "resource_type",
            "trace_id",
            "span_id",
            "user_agent_hash",
            "decision_input",
            // Delegated CheckAccess: the service caller that evaluated the row.
            "evaluated_by",
            "evaluated_by_service_identity",
        ],
    )
}

/// Request context threaded into the access-decision audit (Phase L3 task4): the
/// source IP, correlation/trace ids, user-agent, declared purpose, and redacted
/// decision-input attributes — populated from `AccessContext` instead of the
/// empty strings the audit-write previously bound.
#[derive(Default, Clone)]
pub(super) struct AuditContext {
    pub source_ip: String,
    pub correlation_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub user_agent: String,
    pub purpose: String,
    /// Redacted decision-input attributes as a JSON object string.
    pub decision_input: String,
}

impl AuditContext {
    /// Build from the request attributes/context map. Pulls IP, user-agent,
    /// correlation/trace ids out of the attribute bag (the broker merges
    /// `AccessContext` fields into `attributes`), masks/hashes the sensitive
    /// ones, and captures the remaining attributes as a redacted JSON blob.
    pub(super) fn from_attributes(
        attributes: &std::collections::BTreeMap<String, String>,
        purpose: &str,
    ) -> Self {
        let get = |k: &str| attributes.get(k).cloned().unwrap_or_default();
        let source_ip = {
            let raw = get("ip_address");
            let raw = if raw.is_empty() {
                get("source_ip")
            } else {
                raw
            };
            events::mask_source_ip(&raw)
        };
        let user_agent = events::hash_user_agent(&get("user_agent"));
        let correlation_id = {
            let c = get("correlation_id");
            if c.is_empty() {
                get("x-correlation-id")
            } else {
                c
            }
        };
        // Capture non-sensitive attributes as a redacted JSON object so the audit
        // row records WHAT was evaluated without leaking credentials.
        let mut input = serde_json::Map::new();
        for (k, v) in attributes {
            if matches!(
                k.as_str(),
                "ip_address" | "source_ip" | "user_agent" | "correlation_id" | "x-correlation-id"
            ) {
                continue;
            }
            input.insert(k.clone(), serde_json::Value::String(v.clone()));
        }
        let mut input_value = serde_json::Value::Object(input);
        events::redact_auth_payload(&mut input_value);
        Self {
            source_ip,
            correlation_id,
            trace_id: get("trace_id"),
            span_id: get("span_id"),
            user_agent,
            purpose: purpose.to_string(),
            decision_input: input_value.to_string(),
        }
    }
}

fn role_select_projection(model: &NativeModel) -> String {
    [
        model.text("role_id"),
        model.select("name"),
        model.text_or_empty("description"),
        model.select("is_system"),
        model.select("is_active"),
        model.text_or_empty("created_by"),
        model.text_or_empty_as("tenant_id", "tenant"),
        model.text_or_empty_as("project_id", "project"),
        model.text_or_empty("role_code"),
        model.text_or_empty("domain"),
        model.select("scope_type"),
        model.text_or_empty("access_surface"),
        model.json_text_as("metadata_json", "metadata_json"),
        model.json_text_as("token_scopes_json", "token_scopes_json"),
        model.text_or_empty("deleted_by"),
    ]
    .join(", ")
}

fn user_role_select_projection(model: &NativeModel) -> String {
    [
        model.text("user_role_id"),
        model.text("user_id"),
        model.text("role_id"),
        model.text_or_empty("domain"),
        model.text_or_empty("assigned_by"),
        model.timestamp_unix_as("expires_at", "expires_at_unix"),
        model.text_or_empty_as("tenant_id", "tenant"),
        model.text_or_empty("created_by"),
    ]
    .join(", ")
}

fn policy_rule_select_projection(model: &NativeModel) -> String {
    [
        model.text("policy_id"),
        model.text_or_empty("subject"),
        model.text_or_empty("domain"),
        model.text_or_empty("object"),
        model.text_or_empty("action"),
        model.select("effect"),
        model.text_or_empty("condition"),
        model.text_or_empty("description"),
        model.select("is_active"),
        model.text_or_empty("created_by"),
        model.text_or_empty("tenant_id"),
        model.text_or_empty("deleted_by"),
        model.text_or_empty("project_id"),
        model.text_or_empty("resource_type"),
        model.json_text_as("attributes_json", "attributes_json"),
    ]
    .join(", ")
}

fn stable_audit_user_uuid(principal: &Principal) -> Uuid {
    let subject = [
        principal.subject.as_str(),
        principal.user_id.as_str(),
        principal.principal_id.as_str(),
        principal.service_identity.as_str(),
    ]
    .into_iter()
    .find(|value| !value.trim().is_empty())
    .unwrap_or("anonymous");
    stable_uuid_from_subject(subject)
}

pub(super) fn stable_uuid_from_subject(subject: &str) -> Uuid {
    if let Ok(uuid) = Uuid::parse_str(subject) {
        return uuid;
    }
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(subject.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

fn authz_invalid_fields<I, F, D>(message: impl Into<String>, fields: I) -> Status
where
    I: IntoIterator<Item = (F, D)>,
    F: Into<String>,
    D: Into<String>,
{
    crate::runtime::executor_utils::invalid_argument_fields(message, fields)
}

fn authz_required_field(
    message: &'static str,
    field: &'static str,
    description: &'static str,
) -> Status {
    authz_invalid_fields(message, [(field, description)])
}

pub(super) fn parse_uuid_field(field_name: &str, value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value).map_err(|_| {
        authz_invalid_fields(
            format!("{field_name} must be a UUID"),
            [(field_name.to_string(), "must be a UUID")],
        )
    })
}

pub(super) fn timestamp_unix_field(
    field_name: &str,
    value: Option<prost_types::Timestamp>,
) -> Result<Option<i64>, Status> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.seconds <= 0 {
        return Err(authz_invalid_fields(
            format!("{field_name} must be a positive unix timestamp"),
            [(field_name.to_string(), "must be a positive unix timestamp")],
        ));
    }
    Ok(Some(value.seconds))
}

/// Bind a body-supplied authorization scope to the VERIFIED claim.
///
/// Authz RPCs are bearer-protected and declare `tenant_required`, but the
/// handlers derived their tenant/project from caller-controlled body fields and
/// bound only the ACTOR (`created_by`) to the claim. A tenant-scoped credential
/// holding the method scope could therefore create or mutate authorization
/// state - roles, assignments, policy rules - inside ANOTHER tenant, which is
/// the boundary authorization exists to defend.
///
/// A genuine cross-tenant admin is still allowed through, and the guard is
/// skipped on the in-process / loopback path where no claim is installed (the
/// broker's own bootstrap), matching every other body-scope check.
/// The tenant a UUID-addressed authz record operation is confined to.
///
/// `None` means unconstrained - the in-process / loopback path (no claim), or a
/// genuine cross-tenant admin. Otherwise the caller's VERIFIED tenant, applied
/// as a SQL predicate rather than checked after the row is read: these handlers
/// address a role by globally unique UUID, so without it a tenant-A caller could
/// mutate a tenant-B record and the row would already be changed by the time its
/// tenant was visible.
///
/// A claim with no tenant on a `tenant_required` RPC is an anomaly and yields
/// `Some("")`, which matches no row - fail closed, not unconstrained.
fn authz_record_tenant_scope() -> Option<String> {
    if !crate::runtime::service::method_security::claim_context_present() {
        return None;
    }
    let ctx = crate::runtime::service::method_security::current_claim_context();
    if ctx.is_cross_tenant_admin() {
        return None;
    }
    Some(ctx.tenant_id.trim().to_string())
}

/// Whether the caller may read a record stored under `tenant`, for records
/// that are loaded first and checked after: governance rows addressed by id,
/// and entries of the in-memory snapshot.
pub(super) fn caller_owns_tenant_record(tenant: &str) -> bool {
    match authz_record_tenant_scope() {
        None => true,
        Some(caller) => !caller.is_empty() && caller == tenant.trim(),
    }
}

/// [`caller_owns_tenant_record`] for a record that also names a project: a
/// caller bound to a project does not reach another project's record. A record
/// of the whole tenant (no project) stays reachable.
pub(super) fn caller_owns_workspace_record(tenant: &str, project: &str) -> bool {
    if !caller_owns_tenant_record(tenant) {
        return false;
    }
    if authz_record_tenant_scope().is_none() {
        return true;
    }
    let caller = crate::runtime::service::method_security::current_claim_context().project_id;
    let (caller, project) = (caller.trim(), project.trim());
    caller.is_empty() || project.is_empty() || caller == project
}

/// [`caller_owns_tenant_record`], plus records that apply to every tenant
/// (stored under an empty or `*` tenant), which shape the caller's own access.
fn caller_sees_tenant_record(tenant: &str) -> bool {
    matches!(tenant.trim(), "" | "*") || caller_owns_tenant_record(tenant)
}

pub(super) fn enforce_authz_body_scope(tenant_id: &str, project_id: &str) -> Result<(), Status> {
    if !crate::runtime::service::method_security::claim_context_present() {
        return Ok(());
    }
    let ctx = crate::runtime::service::method_security::current_claim_context();
    crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
        &ctx, tenant_id, project_id,
    )
}

/// Pure tenant-boundary rule for a policy WRITE. `caller_tenant` is the scope
/// from [`authz_record_tenant_scope`]: `None` = cross-tenant admin or the
/// in-process path (unrestricted); `Some(t)` = a tenant-bound caller.
///
/// A tenant-bound caller may only write policies for its own tenant. An empty
/// or `*` policy tenant is a wildcard domain (the Casbin matcher applies it to
/// EVERY tenant), so only a cross-tenant admin may write one.
fn check_policy_tenant_boundary(
    caller_tenant: Option<&str>,
    policy_tenant: &str,
    operation: &'static str,
) -> Result<(), Status> {
    let Some(caller) = caller_tenant else {
        return Ok(());
    };
    let policy_tenant = policy_tenant.trim();
    if policy_tenant.is_empty() || policy_tenant == "*" {
        return Err(authz_attribution_policy_status(
            operation,
            "policy_tenant_wildcard_requires_platform_admin",
            "a policy with an empty or '*' tenant applies to every tenant and requires a cross-tenant admin",
        ));
    }
    let caller = caller.trim();
    if caller.is_empty() || caller != policy_tenant {
        return Err(authz_attribution_policy_status(
            operation,
            "policy_tenant_mismatch",
            "the policy tenant must equal the caller's verified tenant",
        ));
    }
    Ok(())
}

/// Pure overwrite rule: a tenant-bound caller may not replace a policy id that
/// already belongs to another tenant (`existing_tenant` is the stored row's
/// tenant, `None` when the id is new).
fn check_policy_overwrite_boundary(
    caller_tenant: Option<&str>,
    existing_tenant: Option<&str>,
    operation: &'static str,
) -> Result<(), Status> {
    match (caller_tenant, existing_tenant) {
        (Some(caller), Some(existing)) if existing.trim() != caller.trim() => {
            Err(authz_attribution_policy_status(
                operation,
                "policy_id_owned_by_another_tenant",
                "policy id is already in use outside the caller's tenant",
            ))
        }
        _ => Ok(()),
    }
}

/// The tenant a policy rule is STORED under. `tenant_id` wins; otherwise a
/// `tenant:<id>` domain is stored as the bare `<id>` so the snapshot loader
/// (which reads `tenant_id`) and the Casbin domain token see the same value the
/// caller's verified tenant carries. Any other domain shape is kept verbatim.
fn normalized_policy_tenant(tenant_id: &str, domain: &str) -> String {
    if !tenant_id.trim().is_empty() {
        return tenant_id.trim().to_string();
    }
    match domain.trim().split_once(':') {
        Some(("tenant", suffix)) if !suffix.trim().is_empty() => suffix.trim().to_string(),
        _ => domain.to_string(),
    }
}

/// The `domain` column a policy rule is STORED with, kept consistent with
/// [`normalized_policy_tenant`]. A tenant domain (`tenant:<id>`, any spacing) is
/// rewritten to the canonical `tenant:<stored tenant>` — so `" tenant: X "`
/// becomes `tenant:X`, and a body `tenant_id` that wins over a mismatching
/// `tenant:<other>` domain no longer leaves the row claiming the other tenant.
/// Any other domain shape is trimmed and otherwise kept verbatim.
fn normalized_policy_domain(domain: &str, stored_tenant: &str) -> String {
    let domain = domain.trim();
    match domain.split_once(':') {
        Some((prefix, _)) if prefix.trim() == "tenant" && !stored_tenant.trim().is_empty() => {
            format!("tenant:{}", stored_tenant.trim())
        }
        _ => domain.to_string(),
    }
}

/// Non-admin principal binding for the decision RPCs (Authorize/CheckAccess):
/// every identity field AND the role set come from the verified claim/binding
/// snapshot — never from the body. Roles are cleared so `effective_roles`
/// derives them from durable role bindings, exactly as the data plane does
/// (`Principal::from_security_context(.., Vec::new())`).
fn bind_principal_to_claim(base: Principal) -> Principal {
    let principal_id = if base.subject.trim().is_empty() {
        base.principal_id.clone()
    } else {
        base.subject.clone()
    };
    Principal {
        principal_id,
        roles: Vec::new(),
        ..base
    }
}

fn tenant_from_domain(tenant_id: &str, domain: &str) -> String {
    if !tenant_id.trim().is_empty() {
        tenant_id.to_string()
    } else if let Some((prefix, suffix)) = domain.split_once(':') {
        if matches!(prefix, "tenant" | "project" | "resource") && !suffix.trim().is_empty() {
            suffix.to_string()
        } else {
            domain.to_string()
        }
    } else {
        domain.to_string()
    }
}

fn tuple_condition_expired(condition: &str, now: u64) -> bool {
    tuple_condition_expiry(condition).is_some_and(|expires_at| expires_at <= now)
}

/// The positive `expires_at_unix` a tuple condition carries, if any.
fn tuple_condition_expiry(condition: &str) -> Option<u64> {
    if condition.trim().is_empty() {
        return None;
    }
    let value = serde_json::from_str::<serde_json::Value>(condition).ok()?;
    let expires_at = value
        .get("expires_at_unix")
        .and_then(serde_json::Value::as_i64)?;
    u64::try_from(expires_at).ok().filter(|at| *at > 0)
}

/// The earlier of two optional expiry instants (unix seconds).
fn earliest_expiry(current: Option<u64>, candidate: Option<u64>) -> Option<u64> {
    match (current, candidate) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// What the last FULL durable snapshot load saw.
#[derive(Debug, Clone)]
struct LoadedSnapshotRevision {
    /// Durable authz revision fingerprint the load was consistent with.
    fingerprint: String,
    full_loaded_at: Instant,
    /// Earliest future expiry (unix seconds) among the loaded role bindings and
    /// tuples: past it the snapshot still holds a grant the store no longer
    /// serves, with no revision append to signal it.
    next_expiry_unix: Option<u64>,
}

/// Whether a timed refresh must re-read the whole snapshot rather than confirm
/// it with the revision read it already made. Pure for testing.
///
/// Full reload when: nothing was fully loaded yet; the durable fingerprint is
/// unknown or moved; a loaded grant has expired since; or the full load is
/// older than `max_age` (`0` disables the cheap path entirely).
fn snapshot_needs_full_reload(
    loaded: Option<&LoadedSnapshotRevision>,
    durable_fingerprint: &str,
    now_unix: u64,
    max_age: Duration,
) -> bool {
    let Some(loaded) = loaded else {
        return true;
    };
    durable_fingerprint.is_empty()
        || loaded.fingerprint != durable_fingerprint
        || loaded
            .next_expiry_unix
            .is_some_and(|expires_at| expires_at <= now_unix)
        || loaded.full_loaded_at.elapsed() >= max_age
}

/// Item 81: enrich a `ResourceRef` with the concrete manifest schema/table/store
/// resolved from its message type, so policies can match on
/// `schema`/`table`/`backend` and audits record the real relation. Looks the
/// message type up in the native manifest; leaves the ref untouched when it is
/// already populated or the type is not a known native relation.
fn enrich_resource(resource: &mut ResourceRef) {
    if !resource.table.trim().is_empty() {
        return;
    }
    let key = if !resource.message_type.trim().is_empty() {
        resource.message_type.clone()
    } else {
        resource.resource_name.clone()
    };
    if key.trim().is_empty() {
        return;
    }
    if let Some((schema, table)) = crate::runtime::native_catalog::native_relation(&key) {
        resource.schema = schema;
        resource.table = table;
        if resource.backend.trim().is_empty() {
            resource.backend = "postgres".to_string();
        }
    }
}

fn role_scope_type_to_db(scope_type: i32) -> &'static str {
    match authz_entity_pb::RoleScopeType::try_from(scope_type).unwrap_or_default() {
        authz_entity_pb::RoleScopeType::Global => "GLOBAL",
        authz_entity_pb::RoleScopeType::Tenant => "TENANT",
        authz_entity_pb::RoleScopeType::Project => "PROJECT",
        authz_entity_pb::RoleScopeType::Resource => "RESOURCE",
        authz_entity_pb::RoleScopeType::External => "EXTERNAL",
        authz_entity_pb::RoleScopeType::Unspecified => "UNSPECIFIED",
    }
}

fn role_scope_type_from_db(value: &str) -> i32 {
    match value {
        "GLOBAL" | "ROLE_SCOPE_TYPE_GLOBAL" => authz_entity_pb::RoleScopeType::Global as i32,
        "TENANT" | "ROLE_SCOPE_TYPE_TENANT" => authz_entity_pb::RoleScopeType::Tenant as i32,
        "PROJECT" | "ROLE_SCOPE_TYPE_PROJECT" => authz_entity_pb::RoleScopeType::Project as i32,
        "RESOURCE" | "ROLE_SCOPE_TYPE_RESOURCE" => authz_entity_pb::RoleScopeType::Resource as i32,
        "EXTERNAL" | "ROLE_SCOPE_TYPE_EXTERNAL" => authz_entity_pb::RoleScopeType::External as i32,
        _ => authz_entity_pb::RoleScopeType::Unspecified as i32,
    }
}

fn effect_to_db(effect: Effect) -> &'static str {
    match effect {
        Effect::Allow => "ALLOW",
        Effect::Deny => "DENY",
    }
}

/// Direct mutations and governed documents share the same effect contract.
fn policy_record_effect(value: &str) -> Result<Effect, Status> {
    if value.eq_ignore_ascii_case("deny") {
        Ok(Effect::Deny)
    } else if value.eq_ignore_ascii_case("allow") {
        Ok(Effect::Allow)
    } else {
        Err(authz_invalid_fields(
            format!("policy effect must be 'allow' or 'deny', got '{}'", value),
            [("policy.effect", "must be either 'allow' or 'deny'")],
        ))
    }
}

pub(super) fn effect_from_db(value: &str) -> i32 {
    match value {
        "ALLOW" | "allow" | "POLICY_EFFECT_ALLOW" => authz_entity_pb::PolicyEffect::Allow as i32,
        "DENY" | "deny" | "POLICY_EFFECT_DENY" => authz_entity_pb::PolicyEffect::Deny as i32,
        _ => authz_entity_pb::PolicyEffect::Unspecified as i32,
    }
}

/// Map a `roles` row to the `Role` entity. Timestamps are not read back
/// (left `None`); the durable columns carry the role's logical state.
fn role_from_row(row: &sqlx::postgres::PgRow) -> Result<authz_entity_pb::Role, Status> {
    let map =
        |e: sqlx::Error| crate::runtime::executor_utils::sqlx_error_to_status("decode_role", &e);
    Ok(authz_entity_pb::Role {
        role_id: row.try_get("role_id").map_err(map)?,
        name: row.try_get("name").map_err(map)?,
        description: row.try_get("description").map_err(map)?,
        is_system: row.try_get("is_system").map_err(map)?,
        is_active: row.try_get("is_active").map_err(map)?,
        created_by: row.try_get("created_by").map_err(map)?,
        created_at: None,
        updated_at: None,
        deleted_at: None,
        tenant_id: row.try_get("tenant").map_err(map)?,
        deleted_by: row.try_get("deleted_by").map_err(map)?,
        role_code: row.try_get("role_code").map_err(map)?,
        domain: row.try_get("domain").map_err(map)?,
        project_id: row.try_get("project").map_err(map)?,
        scope_type: role_scope_type_from_db(&row.try_get::<String, _>("scope_type").map_err(map)?),
        access_surface: row.try_get("access_surface").map_err(map)?,
        metadata_json: row.try_get("metadata_json").map_err(map)?,
        token_scopes_json: row.try_get("token_scopes_json").map_err(map)?,
    })
}

fn authz_native_text(row: &serde_json::Value, field: &str) -> Result<String, Status> {
    match row.get(field) {
        Some(serde_json::Value::String(value)) => Ok(value.clone()),
        Some(serde_json::Value::Null) => Ok(String::new()),
        _ => Err(crate::runtime::executor_utils::status_with_typed_detail(
            crate::runtime::error_reasons::DECODE_FAILED.status,
            "stored authz field is not text",
            crate::proto::ErrorDetail {
                backend: "authz".to_string(),
                operation: "decode_authz_mutation_row".to_string(),
                column: field.to_string(),
                kind: crate::runtime::error_reasons::DECODE_FAILED.kind as i32,
                reason: crate::runtime::error_reasons::DECODE_FAILED
                    .code
                    .to_string(),
                ..Default::default()
            },
        )),
    }
}

/// Lets its holder write role token scopes they do not hold themselves:
/// appointing is not holding, so an administrator who manages the roles of a
/// profession need not hold that profession's permissions. An admin gives it on
/// purpose; no other scope implies it, and it does not reach service-account
/// grants or tenant memberships.
const DELEGATE_ROLE_SCOPES_SCOPE: &str = "udb:authz:delegate-role-scopes";

/// Newly added role token scopes must be held by the caller (or the caller is a
/// broad admin), unless the caller holds [`DELEGATE_ROLE_SCOPES_SCOPE`]. The
/// forbidden scopes of [`validated_role_token_scopes`] stay forbidden for all.
fn require_role_scopes_approvable(
    approving: &[String],
    already_approved: &[String],
) -> Result<(), Status> {
    super::grants::refuse_schema_permissions(approving, already_approved)?;
    if crate::runtime::service::method_security::claim_context_present()
        && crate::runtime::service::method_security::current_claim_context()
            .has_exact_scope(DELEGATE_ROLE_SCOPES_SCOPE)
    {
        return Ok(());
    }
    super::grants::require_caller_holds_scopes(approving, already_approved).map_err(|err| {
        crate::runtime::executor_utils::prefix_status(
            "role token_scopes (udb:authz:delegate-role-scopes allows approving scopes you do not hold)",
            err,
        )
    })
}

/// The token scopes a role already confers. A value that is not a list of text
/// counts as none, so it never excuses a scope the caller lacks.
fn stored_role_token_scopes(row: &serde_json::Value) -> Vec<String> {
    match row.get("token_scopes_json") {
        Some(serde_json::Value::String(raw)) => serde_json::from_str(raw).unwrap_or_default(),
        Some(value) => serde_json::from_value(value.clone()).unwrap_or_default(),
        None => Vec::new(),
    }
}

/// Keep the mutation in the scope observed before choosing its revision lock.
/// A concurrent rehome must become a typed miss, not append to the old scope.
fn authz_native_scope_filter(
    row: &serde_json::Value,
    fields: &[&str],
) -> Result<LogicalFilter, Status> {
    let parts = fields
        .iter()
        .map(|field| {
            let value = authz_native_text(row, field)?;
            Ok(if row.get(*field).is_some_and(serde_json::Value::is_null) {
                LogicalFilter::IsNull((*field).to_string())
            } else {
                LogicalFilter::Comparison {
                    field: (*field).to_string(),
                    op: ComparisonOp::Eq,
                    value: LogicalValue::String(value),
                }
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    Ok(LogicalFilter::And(parts))
}

/// The same logical role fields as `role_from_row`, from the transaction's
/// actual RETURNING row. Optional SQL text remains empty; booleans stay typed.
fn role_from_native_row(row: &serde_json::Value) -> Result<authz_entity_pb::Role, Status> {
    let boolean = |field| {
        row.get(field)
            .and_then(serde_json::Value::as_bool)
            .ok_or_else(|| authz_internal_status("decode_role", "returned role boolean is invalid"))
    };
    Ok(authz_entity_pb::Role {
        role_id: authz_native_text(row, "role_id")?,
        name: authz_native_text(row, "name")?,
        description: authz_native_text(row, "description")?,
        is_system: boolean("is_system")?,
        is_active: boolean("is_active")?,
        created_by: authz_native_text(row, "created_by")?,
        tenant_id: authz_native_text(row, "tenant_id")?,
        project_id: authz_native_text(row, "project_id")?,
        deleted_by: authz_native_text(row, "deleted_by")?,
        role_code: authz_native_text(row, "role_code")?,
        domain: authz_native_text(row, "domain")?,
        scope_type: role_scope_type_from_db(&authz_native_text(row, "scope_type")?),
        access_surface: authz_native_text(row, "access_surface")?,
        metadata_json: match row.get("metadata_json") {
            Some(serde_json::Value::Null) => "{}".to_string(),
            Some(value) => value.to_string(),
            None => {
                return Err(authz_internal_status(
                    "decode_role",
                    "returned role metadata is missing",
                ));
            }
        },
        token_scopes_json: match row.get("token_scopes_json") {
            Some(serde_json::Value::Null) => "[]".to_string(),
            Some(value) => value.to_string(),
            None => {
                return Err(authz_internal_status(
                    "decode_role",
                    "returned role token scopes are missing",
                ));
            }
        },
        created_at: None,
        updated_at: None,
        deleted_at: None,
    })
}

/// Map a `user_roles` row to the `UserRole` entity.
fn user_role_from_row(row: &sqlx::postgres::PgRow) -> Result<authz_entity_pb::UserRole, Status> {
    let map = |e: sqlx::Error| {
        crate::runtime::executor_utils::sqlx_error_to_status("decode_user_role", &e)
    };
    Ok(authz_entity_pb::UserRole {
        user_role_id: row.try_get("user_role_id").map_err(map)?,
        user_id: row.try_get("user_id").map_err(map)?,
        role_id: row.try_get("role_id").map_err(map)?,
        domain: row.try_get("domain").map_err(map)?,
        assigned_by: row.try_get("assigned_by").map_err(map)?,
        assigned_at: None,
        expires_at: timestamp_from_unix(
            row.try_get::<i64, _>("expires_at_unix")
                .map_err(map)?
                .max(0) as u64,
        ),
        created_at: None,
        updated_at: None,
        created_by: row.try_get("created_by").map_err(map)?,
        tenant_id: row.try_get("tenant").map_err(map)?,
    })
}

/// Map a `policy_rules` row to the `PolicyRule` entity without going through
/// the evaluation snapshot. The snapshot intentionally drops management fields
/// such as description/deleted_by; admin read APIs must return the durable row.
fn policy_rule_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<authz_entity_pb::PolicyRule, Status> {
    let map = |e: sqlx::Error| {
        crate::runtime::executor_utils::sqlx_error_to_status("decode_policy_rule", &e)
    };
    Ok(authz_entity_pb::PolicyRule {
        policy_id: row.try_get("policy_id").map_err(map)?,
        subject: row.try_get("subject").map_err(map)?,
        domain: row.try_get("domain").map_err(map)?,
        object: row.try_get("object").map_err(map)?,
        action: row.try_get("action").map_err(map)?,
        effect: effect_from_db(&row.try_get::<String, _>("effect").map_err(map)?),
        condition: row.try_get("condition").map_err(map)?,
        description: row.try_get("description").map_err(map)?,
        is_active: row.try_get("is_active").map_err(map)?,
        created_by: row.try_get("created_by").map_err(map)?,
        created_at: None,
        updated_at: None,
        deleted_at: None,
        tenant_id: row.try_get("tenant_id").map_err(map)?,
        deleted_by: row.try_get("deleted_by").map_err(map)?,
        project_id: row.try_get("project_id").map_err(map)?,
        resource_type: row.try_get("resource_type").map_err(map)?,
        attributes_json: row.try_get("attributes_json").map_err(map)?,
    })
}

/// `AuthzService` handler over an atomically-swappable [`AuthzSnapshot`].
/// `Clone` is cheap (every field is an `Arc`/`Duration`/`Option<PgPool>`) and is
/// used to hand a detached executor to the Phase-9 canary evaluator task.
#[derive(Clone)]
pub struct AuthzServiceImpl {
    snapshot: Arc<ArcSwap<AuthzSnapshot>>,
    snapshot_loaded_at: Arc<Mutex<Option<Instant>>>,
    /// Serialize durable reloads and mutation publication so an older load
    /// cannot overwrite the snapshot published by a completed mutation.
    snapshot_reload_lock: Arc<tokio::sync::Mutex<()>>,
    snapshot_ttl: Duration,
    /// What the last FULL durable load saw (revision fingerprint, earliest
    /// pending grant expiry, when). A timed refresh reads only the revision
    /// fingerprint and skips the full reload while it still matches.
    snapshot_revision: Arc<Mutex<Option<LoadedSnapshotRevision>>>,
    /// Upper bound on how long the cheap revision check may stand in for a full
    /// reload (`UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS`; `0` = always full reload).
    /// Covers writes that bypass the revision fence (restore, raw SQL).
    snapshot_full_reload_max_age: Duration,
    pg_pool: Option<PgPool>,
    event_sink: Arc<dyn AuthEventSink>,
    /// Records authz metrics (deny count). Defaults to a no-op; production wires
    /// the broker's shared recorder via [`AuthzServiceImpl::with_metrics`].
    metrics: Arc<dyn crate::metrics::MetricsRecorder>,
    /// Per-tenant fair-admission manager (the SAME one the data/media planes use).
    /// The hot authz decision RPCs (`authorize`, `check_access`,
    /// `batch_check_permissions`) acquire a per-tenant `Admin` budget through this
    /// so one tenant flooding authz checks cannot starve others or exhaust the
    /// shared PG pool / snapshot path. `None` only in bare/test construction (no
    /// runtime wired) — production wires it via [`AuthzServiceImpl::with_channels`].
    channels: Option<ChannelManager>,
    /// Runtime handle used for native typed entity persistence. `pg_pool` remains
    /// for raw SQL paths that need joins, transactions, or conditional updates
    /// until the native substrate supports those shapes.
    runtime: Option<Arc<DataBrokerRuntime>>,
}

impl AuthzServiceImpl {
    /// Owning constructor over an in-memory snapshot. Production wires the
    /// service through [`AuthzServiceImpl::shared`] (a shared `ArcSwap` cell so
    /// reloads are visible across handlers); `new` is the convenience
    /// constructor used by the unit/integration tests, which exercise the
    /// service over a self-owned snapshot.
    #[cfg(test)]
    pub fn new(snapshot: AuthzSnapshot) -> Self {
        Self {
            snapshot: Arc::new(ArcSwap::from_pointee(snapshot)),
            snapshot_loaded_at: Arc::new(Mutex::new(Some(Instant::now()))),
            snapshot_reload_lock: Arc::new(tokio::sync::Mutex::new(())),
            snapshot_ttl: authz_snapshot_ttl(),
            snapshot_revision: Arc::new(Mutex::new(None)),
            snapshot_full_reload_max_age: authz_snapshot_full_reload_max_age(),
            pg_pool: None,
            event_sink: events::noop_sink(),
            metrics: Arc::new(crate::metrics::NoopMetrics),
            channels: None,
            runtime: None,
        }
    }

    /// Share an externally-owned snapshot cell (so reloads are visible here).
    pub fn shared(snapshot: Arc<ArcSwap<AuthzSnapshot>>) -> Self {
        Self {
            snapshot,
            snapshot_loaded_at: Arc::new(Mutex::new(None)),
            snapshot_reload_lock: Arc::new(tokio::sync::Mutex::new(())),
            snapshot_ttl: authz_snapshot_ttl(),
            snapshot_revision: Arc::new(Mutex::new(None)),
            snapshot_full_reload_max_age: authz_snapshot_full_reload_max_age(),
            pg_pool: None,
            event_sink: events::noop_sink(),
            metrics: Arc::new(crate::metrics::NoopMetrics),
            channels: None,
            runtime: None,
        }
    }

    /// Wire the broker's shared per-tenant fair-admission manager (mirror of
    /// `StorageServiceImpl::with_object`'s channel wiring). The parent builder
    /// (`build_auth_services`) passes `Some(runtime.channels().clone())`. `None`
    /// keeps the bare/test path admitting without a permit.
    pub(crate) fn with_channels(mut self, channels: Option<ChannelManager>) -> Self {
        self.channels = channels;
        self
    }

    pub(crate) fn with_runtime(mut self, runtime: Option<Arc<DataBrokerRuntime>>) -> Self {
        self.runtime = runtime;
        self
    }

    /// Per-tenant fair admission for the hot authz decision RPCs, keyed by the
    /// VALIDATED caller tenant (never an unverified body field). Acquires the
    /// `Read` channel budget scoped to the tenant: a decision is an in-memory
    /// snapshot read made once per gateway request, so it shares the read
    /// channel's concurrency and short queue. (It used the `Admin` channel: 20
    /// concurrent calls broker-wide and no queue, so a busy page's 21st check was
    /// refused at once and retried a second later.) The
    /// returned [`ChannelPermit`] MUST be held across the decision (drop =
    /// release). `None` channels (bare/test construction — no runtime wired) admit
    /// without a permit, since there is no shared admission budget to starve.
    ///
    /// On budget/concurrency exhaustion this returns the same
    /// `Status::resource_exhausted` backpressure the data plane returns.
    async fn admit(&self, tenant: &str) -> Result<Option<ChannelPermit>, Status> {
        let Some(channels) = self.channels.as_ref() else {
            return Ok(None);
        };
        let op = OperationChannel::Read;
        // Local tenant hash for the metric label (the parent module's
        // `tenant_hash_label` is private to `service/mod.rs`); never logs the raw
        // tenant id.
        let tenant_hash = {
            use sha2::{Digest, Sha256};
            let digest = Sha256::digest(tenant.as_bytes());
            digest[..8]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        match channels
            .acquire_fair_with_backpressure(op, Some(tenant), None, None, None, op.default_cost())
            .await
        {
            Ok(permit) => {
                self.metrics.record_fair_admission(
                    "default",
                    &tenant_hash,
                    "authz",
                    "default",
                    op.as_str(),
                    "accepted",
                );
                self.metrics.add_fair_cost(
                    "default",
                    &tenant_hash,
                    "authz",
                    "default",
                    op.as_str(),
                    f64::from(op.default_cost()),
                );
                Ok(Some(permit))
            }
            Err(err) => {
                self.metrics.inc_channel_rejected(op.as_str());
                self.metrics.record_fair_admission(
                    "default",
                    &tenant_hash,
                    "authz",
                    "default",
                    op.as_str(),
                    "rejected",
                );
                Err(err)
            }
        }
    }

    pub fn with_postgres(mut self, pool: Option<PgPool>) -> Self {
        let has_pool = pool.is_some();
        self.pg_pool = pool;
        // A durable Postgres pool is the source of truth. The constructor seeds
        // `snapshot_loaded_at = Some(now)` over the (possibly empty) in-memory
        // snapshot, which would otherwise be served as "fresh" for the whole TTL
        // and suppress the first load from Postgres. Force the next read to load
        // the real snapshot from PG.
        if has_pool {
            self.invalidate_snapshot_cache();
            // A deny decided on a snapshot older than the durable revision says
            // so (see `runtime::authz::stale_snapshot_hint`).
            let probe_service = self.clone();
            crate::runtime::authz::register_revision_probe(
                std::sync::Arc::new(move || {
                    let service = probe_service.clone();
                    Box::pin(async move { service.authz_revision_fingerprint().await.ok() })
                }),
                self.snapshot_ttl.as_secs(),
            );
        }
        self
    }

    /// Invalidate the local reload timestamp. Constructors and the explicit
    /// warmer use this; mutation publication invalidates under the reload lock
    /// and loads the durable snapshot before returning to the caller.
    pub(super) fn invalidate_snapshot_cache(&self) {
        if let Ok(mut guard) = self.snapshot_loaded_at.lock() {
            *guard = None;
        }
    }

    /// The shared-snapshot reload TTL (used by the broker's boot/interval warmer
    /// to pace its reloads — auth_fix.md Block 1, Decision A).
    pub(crate) fn snapshot_ttl(&self) -> Duration {
        self.snapshot_ttl
    }

    /// Force a Postgres reload of the SHARED authz snapshot cell. The broker's
    /// startup eager-warm + interval warmer call this so the authn login path
    /// (which only reads the shared cell, never triggers a reload) sees role
    /// bindings on the very first login instead of the cold ABAC-only snapshot
    /// (auth_fix.md Block 1, Decision A). GAP-36 posture: `current_snapshot`
    /// only `store()`s on a successful load, so a reload error leaves the last
    /// good snapshot in place — we just log it, never blank the cell.
    ///
    /// Always a FULL reload: callers use it right after a write that may not
    /// have gone through the revision fence. The interval warmer uses
    /// [`Self::refresh_shared_snapshot`] instead.
    pub(crate) async fn warm_shared_snapshot(&self) {
        self.invalidate_snapshot_cache();
        if let Ok(mut guard) = self.snapshot_revision.lock() {
            *guard = None;
        }
        if let Err(err) = self.current_snapshot().await {
            tracing::warn!(
                error = %err,
                "authz snapshot warm reload failed; retaining last good snapshot"
            );
        }
    }

    /// The interval warmer's refresh: one small revision read, and the full
    /// policy/role/tuple reload only when the durable revision moved, a loaded
    /// grant has since expired, or the last full load is older than
    /// `UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS`. Same retain-last-good posture as
    /// [`Self::warm_shared_snapshot`].
    pub(crate) async fn refresh_shared_snapshot(&self) {
        self.invalidate_snapshot_cache();
        if let Err(err) = self.current_snapshot().await {
            tracing::warn!(
                error = %err,
                "authz snapshot refresh failed; retaining last good snapshot"
            );
        }
    }

    pub(crate) fn with_event_sink(mut self, sink: Arc<dyn AuthEventSink>) -> Self {
        self.event_sink = sink;
        self
    }

    /// Attach the metrics recorder (the broker's shared recorder in production).
    /// Defaults to a no-op.
    pub(crate) fn with_metrics(
        mut self,
        metrics: Arc<dyn crate::metrics::MetricsRecorder>,
    ) -> Self {
        self.metrics = metrics;
        self
    }

    pub(super) async fn emit_event(&self, event: AuthEvent) {
        // Grant, role and membership changes can end a bearer's validity.
        crate::runtime::service::auth_service::authn::verdict_cache::invalidate();
        let topic = event.topic;
        if let Err(err) = self.event_sink.emit(event).await {
            tracing::warn!(topic, error = %err, "failed to publish authz event");
        }
    }

    pub(super) async fn decide_with_snapshot(
        &self,
        snapshot: &AuthzSnapshot,
        principal: &Principal,
        resource: &ResourceRef,
        action: &str,
        purpose: &str,
        attributes: &BTreeMap<String, String>,
    ) -> Decision {
        // Item 82: the service consumes the pluggable `PolicyEngine` seam (the
        // snapshot's impl drives the real Casbin enforcer in
        // `runtime::authz::casbin_engine`), so a future engine slots in here
        // without touching the service boundary.
        PolicyEngine::decide(
            snapshot,
            &AuthzQuery {
                principal,
                resource,
                action,
                purpose,
                attributes,
            },
        )
        .await
    }

    pub(super) fn policies_model(&self) -> NativeModel {
        policy_rule_model()
    }

    pub(super) fn relationship_tuples_model(&self) -> NativeModel {
        policy_tuple_model()
    }

    pub(super) fn roles_model(&self) -> NativeModel {
        role_model()
    }

    pub(super) fn user_roles_model(&self) -> NativeModel {
        user_role_model()
    }

    pub(super) fn audits_model(&self) -> NativeModel {
        access_decision_audit_model()
    }

    /// Resolve a role's stable `role_code` (falling back to `name`) for use as
    /// the grouping-tuple role token when binding a non-UUID principal. Returns
    /// `None` when the role is missing.
    pub(super) async fn role_code_for(
        &self,
        role_id: Uuid,
        domain: &str,
    ) -> Result<Option<String>, Status> {
        let pool = self.require_pool()?;
        let m = self.roles_model();
        let rel = m.relation.clone();
        let row = sqlx::query(&format!(
            "SELECT COALESCE(NULLIF({role_code}, ''), {name}) AS role FROM {rel} \
             WHERE {role_id} = $1::UUID AND {deleted_at} IS NULL AND ($2 = '' OR {domain_col} = $2) LIMIT 1",
            role_code = m.q("role_code"),
            name = m.q("name"),
            role_id = m.q("role_id"),
            deleted_at = m.q("deleted_at"),
            domain_col = m.q("domain"),
        ))
        .bind(role_id)
        .bind(domain)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("resolve_role_code", &err)
        })?;
        row.map(|r| {
            r.try_get::<String, _>("role").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("decode_role_code", &err)
            })
        })
        .transpose()
    }

    /// Resolve the authority-sensitive provenance of a role before assignment or
    /// mutation. Reserved platform roles must be system-owned and globally scoped;
    /// ordinary tenant-created rows with a lookalike role_code are never authority.
    async fn role_authority_provenance(
        &self,
        role_id: Uuid,
    ) -> Result<Option<(String, bool, String, String, String)>, Status> {
        let pool = self.require_pool()?;
        let m = self.roles_model();
        let row = sqlx::query(&format!(
            "SELECT COALESCE(NULLIF({role_code}, ''), {name}) AS role, \
                    {is_system} AS is_system, {tenant_id}::TEXT AS role_tenant, \
                    COALESCE({project_id}, '') AS role_project, {scope_type} AS role_scope_type \
             FROM {rel} WHERE {role_id} = $1::UUID AND {deleted_at} IS NULL LIMIT 1",
            rel = m.relation.clone(),
            role_code = m.q("role_code"),
            name = m.q("name"),
            is_system = m.q("is_system"),
            tenant_id = m.q("tenant_id"),
            project_id = m.q("project_id"),
            scope_type = m.q("scope_type"),
            role_id = m.q("role_id"),
            deleted_at = m.q("deleted_at"),
        ))
        .bind(role_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "resolve_role_authority_provenance",
                &err,
            )
        })?;
        row.map(|row| {
            Ok((
                row.try_get("role").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_authority",
                        &err,
                    )
                })?,
                row.try_get("is_system").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_authority",
                        &err,
                    )
                })?,
                row.try_get("role_tenant").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_authority",
                        &err,
                    )
                })?,
                row.try_get("role_project").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_authority",
                        &err,
                    )
                })?,
                row.try_get("role_scope_type").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_authority",
                        &err,
                    )
                })?,
            ))
        })
        .transpose()
    }

    async fn enforce_role_authority_mutation(
        &self,
        role_id: Uuid,
        operation: &'static str,
    ) -> Result<(), Status> {
        let Some((role, is_system, role_tenant, role_project, role_scope_type)) =
            self.role_authority_provenance(role_id).await?
        else {
            return Ok(());
        };
        if !platform_role_has_system_provenance(
            &role,
            is_system,
            &role_tenant,
            &role_project,
            &role_scope_type,
        ) {
            return Err(reserved_platform_role_status(
                operation,
                "reserved platform role lacks trusted system/global provenance",
            ));
        }
        require_platform_claim_for_reserved_role(&role, operation)?;
        require_owner_claim_for_owner_role(&role, operation)
    }

    /// Role/assignment/audit management is durable-only: fail closed when no
    /// Postgres pool is configured.
    pub(super) fn require_pool(&self) -> Result<&PgPool, Status> {
        self.pg_pool.as_ref().ok_or_else(|| {
            authz_capability_status(
                "postgres_auth_store",
                "postgres_auth_store",
                "this operation requires a Postgres-backed auth store (no PG pool configured)",
            )
        })
    }

    /// The tenant to read one record under. A tenant's caller reads its own; a
    /// platform admin names a record of any tenant by its id, so the record says.
    async fn authz_record_tenant(
        &self,
        caller_tenant: &str,
        message_type: &str,
        id_field: &str,
        id: uuid::Uuid,
    ) -> Result<String, Status> {
        // An internal call has no verified caller: it keeps the tenant it was given.
        let is_platform_admin = crate::runtime::service::method_security::claim_context_present()
            && authz_record_tenant_scope().is_none();
        let (true, Some(pool)) = (is_platform_admin, self.pg_pool.as_ref()) else {
            return Ok(caller_tenant.to_string());
        };
        let m =
            crate::runtime::native_catalog::native_model(message_type, &[id_field, "tenant_id"]);
        let tenant: Option<String> = sqlx::query_scalar(&format!(
            "SELECT COALESCE({}::text, '') FROM {} WHERE {} = $1",
            m.q("tenant_id"),
            m.relation,
            m.q(id_field),
        ))
        .bind(id)
        .fetch_optional(crate::runtime::system_scope::system(pool))
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("authz_record_tenant", &err)
        })?;
        Ok(tenant.unwrap_or_else(|| caller_tenant.to_string()))
    }

    /// Read one UUID-addressed mutation target from the same control primary
    /// used by revision transactions. Preserve the resolved request tenant on
    /// internal calls as well as the verified caller's tenant on public calls.
    async fn read_authz_mutation_row(
        &self,
        tenant: &str,
        message_type: &str,
        filter: LogicalFilter,
        fields: &[&str],
    ) -> Result<Option<serde_json::Value>, Status> {
        let runtime = self.runtime.as_ref().ok_or_else(|| {
            authz_capability_status(
                "mutation_scope",
                "runtime_native_entity_dispatch",
                "native authz requires runtime-backed scope reads",
            )
        })?;
        let context = governance::authz_revision_context(runtime, tenant)?;
        let rows = runtime
            .native_entity_read_for_service(
                "authz",
                &context,
                LogicalRead {
                    message_type: message_type.to_string(),
                    filter: Some(filter),
                    projection: Some(LogicalProjection::fields(
                        fields.iter().map(|field| (*field).to_string()),
                    )),
                    pagination: Some(LogicalPagination::limit(1)),
                    ..LogicalRead::default()
                },
            )
            .await?;
        Ok(rows.into_iter().next())
    }

    /// Best-effort access-decision audit write (items 84–86): records denies and
    /// audit-flagged allows into the proto-defined `access_decision_audits`
    /// table. Errors are logged, never surfaced — auditing must not block the
    /// decision path. The UUID `user_id` column accepts any principal subject by
    /// deriving a stable UUID from it (service/external identities aren't UUIDs).
    ///
    /// `delegation` is set when a service account evaluated the decision for
    /// another user (delegated CheckAccess): such a decision is audited, allow
    /// included (callers pass it only when the allow-audit window admits it), with
    /// the caller in `evaluated_by` /
    /// `evaluated_by_service_identity`.
    pub(super) async fn write_decision_audit(
        &self,
        principal: &Principal,
        resource: &ResourceRef,
        action: &str,
        decision: &Decision,
        ctx: &AuditContext,
        delegation: Option<&delegation::DelegatedEvaluation>,
    ) {
        // Phase 5: count every deny decision regardless of audit-sink/pool state
        // (this is the chokepoint all decision paths route through).
        if !decision.allowed {
            self.metrics.record_authz_deny();
        }
        if decision.allowed && !decision.audit_required && delegation.is_none() {
            return;
        }
        let Some(runtime) = &self.runtime else {
            tracing::warn!(
                "skipping access-decision audit write: authz runtime handle is not wired"
            );
            return;
        };
        let user_uuid = stable_audit_user_uuid(principal);
        let effect = if decision.allowed { "ALLOW" } else { "DENY" };
        // A default-deny lists its candidates in `matched_policy_ids`, so
        // that field alone cannot classify a deny as a policy match.
        let source = if decision.matched_policy_ids.is_empty()
            || (!decision.allowed && !decision.is_explicit_deny())
        {
            "NO_MATCH"
        } else if decision.allowed && decision.via_role {
            "ROLE_POLICY"
        } else {
            "DIRECT_POLICY"
        };
        let domain = if principal.project_id.trim().is_empty() {
            principal.tenant_id.clone()
        } else {
            principal.project_id.clone()
        };
        // Phase L3 task4: classify the actor and join the scope/policy lists.
        let actor_kind = if !principal.user_id.trim().is_empty() {
            "user"
        } else if !principal.service_identity.trim().is_empty() {
            "service"
        } else {
            "external"
        };
        let scopes = decision.required_scopes.join(",");
        let mut decision_input = serde_json::from_str(&ctx.decision_input)
            .unwrap_or_else(|_| serde_json::Value::String(ctx.decision_input.clone()));
        let mut add_input = |key: &str, value: serde_json::Value| {
            if decision_input
                .as_str()
                .is_some_and(|input| input.trim().is_empty())
            {
                decision_input = serde_json::json!({});
            } else if !decision_input.is_object() {
                decision_input = serde_json::json!({ "input": decision_input.take() });
            }
            if let Some(input) = decision_input.as_object_mut() {
                input.insert(key.to_string(), value);
            }
        };
        if let Some(suppressed) = delegation
            .map(|delegation| delegation.suppressed_identical_allows)
            .filter(|suppressed| *suppressed > 0)
        {
            add_input(
                "suppressed_identical_allows",
                serde_json::Value::from(suppressed),
            );
        }
        // The candidates the engine evaluated are kept as a count only.
        if decision.evaluated_policies > 0 {
            add_input(
                "evaluated_policies",
                serde_json::Value::from(decision.evaluated_policies),
            );
        }
        let mut record = LogicalRecord::new();
        record.insert(
            "decision_audit_id".to_string(),
            LogicalValue::String(Uuid::new_v4().to_string()),
        );
        record.insert(
            "user_id".to_string(),
            LogicalValue::String(user_uuid.to_string()),
        );
        record.insert("domain".to_string(), LogicalValue::String(domain));
        record.insert(
            "object".to_string(),
            LogicalValue::String(resource.resource_name.clone()),
        );
        record.insert(
            "action".to_string(),
            LogicalValue::String(action.to_string()),
        );
        record.insert(
            "effect".to_string(),
            LogicalValue::String(effect.to_string()),
        );
        record.insert(
            "decision_source".to_string(),
            LogicalValue::String(source.to_string()),
        );
        record.insert(
            "matched_rule".to_string(),
            LogicalValue::String(
                decision
                    .matched_policy_ids
                    .first()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        record.insert(
            "reason".to_string(),
            LogicalValue::String(decision.deny_reason.clone()),
        );
        // Phase L3 task4: populate source IP + correlation id from AccessContext
        // instead of binding empty strings.
        record.insert(
            "ip_address".to_string(),
            LogicalValue::String(ctx.source_ip.clone()),
        );
        record.insert(
            "correlation_id".to_string(),
            LogicalValue::String(ctx.correlation_id.clone()),
        );
        record.insert(
            "tenant_id".to_string(),
            LogicalValue::String(principal.tenant_id.clone()),
        );
        record.insert(
            "decision_id".to_string(),
            LogicalValue::String(decision.decision_id.clone()),
        );
        record.insert(
            "policy_version".to_string(),
            LogicalValue::String(decision.policy_version.clone()),
        );
        record.insert(
            "relationship_version".to_string(),
            LogicalValue::String(decision.relationship_version.clone()),
        );
        record.insert(
            "purpose".to_string(),
            LogicalValue::String(ctx.purpose.clone()),
        );
        record.insert("scopes".to_string(), LogicalValue::String(scopes));
        record.insert(
            "matched_policy_ids".to_string(),
            LogicalValue::Array(
                decision
                    .matched_policy_ids
                    .iter()
                    .cloned()
                    .map(LogicalValue::String)
                    .collect(),
            ),
        );
        record.insert(
            "project_id".to_string(),
            LogicalValue::String(principal.project_id.clone()),
        );
        record.insert(
            "actor_kind".to_string(),
            LogicalValue::String(actor_kind.to_string()),
        );
        record.insert(
            "resource_type".to_string(),
            LogicalValue::String(resource.resource_type.clone()),
        );
        record.insert(
            "trace_id".to_string(),
            LogicalValue::String(ctx.trace_id.clone()),
        );
        record.insert(
            "span_id".to_string(),
            LogicalValue::String(ctx.span_id.clone()),
        );
        record.insert(
            "user_agent_hash".to_string(),
            LogicalValue::String(ctx.user_agent.clone()),
        );
        record.insert(
            "decision_input".to_string(),
            LogicalValue::Json(decision_input),
        );
        if let Some(delegation) = delegation {
            record.insert(
                "evaluated_by".to_string(),
                LogicalValue::String(delegation.evaluated_by.clone()),
            );
            record.insert(
                "evaluated_by_service_identity".to_string(),
                LogicalValue::String(delegation.evaluated_by_service_identity.clone()),
            );
        }
        let audit_context = crate::RequestContext {
            tenant_id: principal.tenant_id.clone(),
            project_id: principal.project_id.clone(),
            ..crate::RequestContext::default()
        };
        let result = runtime
            .native_entity_write_for_service(
                "authz",
                &audit_context,
                "udb.core.authz.entity.v1.AccessDecisionAudit",
                record,
                ConflictStrategy::Error,
            )
            .await;
        if let Err(err) = result {
            tracing::warn!(error = %err, "failed to write access-decision audit");
        }

        // Phase L2: an ALLOW that the policy flagged `audit_required` is a
        // security-sensitive event in its own right (e.g. access to a regulated
        // resource that is permitted but must be reviewed). Publish it so the
        // compliance plane sees the audited-allow, distinct from the typed audit
        // row above. Denies already surface via `ACCESS_DENIED` at the decision
        // sites, so we only emit here for the allow+audit_required case.
        if decision.allowed && decision.audit_required {
            let actor = if principal.subject.trim().is_empty() {
                principal.principal_id.clone()
            } else {
                principal.subject.clone()
            };
            let correlation = if ctx.correlation_id.trim().is_empty() {
                format!("audit_allow:{}:{}", actor, resource.resource_name)
            } else {
                ctx.correlation_id.clone()
            };
            self.emit_event(
                AuthEvent::new(
                    topics::ACCESS_AUDIT_REQUIRED_ALLOW,
                    actor.clone(),
                    principal.tenant_id.clone(),
                    serde_json::json!({
                        "subject": actor.clone(),
                        "resource": resource.resource_name.clone(),
                        "action": action,
                        "purpose": ctx.purpose.clone(),
                        "matched_policy_ids": decision.matched_policy_ids.clone(),
                    }),
                )
                .with_correlation(correlation)
                .with_compliance(events::ComplianceEnvelope {
                    actor: actor.clone(),
                    actor_project: principal.project_id.clone(),
                    target_resource: resource.resource_name.clone(),
                    operation: action.to_string(),
                    outcome: "allow".to_string(),
                    reason_code: "audit_required_allow".to_string(),
                    decision_id: decision.decision_id.clone(),
                    policy_version: decision.policy_version.clone(),
                    relationship_version: decision.relationship_version.clone(),
                    trace_id: ctx.trace_id.clone(),
                    span_id: ctx.span_id.clone(),
                    ..events::ComplianceEnvelope::default()
                }),
            )
            .await;
        }
    }

    /// Native authz reads and mutations require a Postgres-backed store. There is
    /// no in-memory fallback, so a missing pool fails closed.
    pub(super) fn require_snapshot_fallback(&self) -> Result<(), Status> {
        Err(authz_capability_status(
            "snapshot_fallback",
            "postgres_auth_store",
            "native authz requires a Postgres-backed auth store",
        ))
    }

    async fn authz_revision_fingerprint(&self) -> Result<String, Status> {
        let Some(pool) = &self.pg_pool else {
            return Ok(String::new());
        };
        let m = self.authz_revisions_model();
        let rows = sqlx::query(&format!(
            "SELECT DISTINCT ON ({tenant_id}, {project_id}) \
                    {tenant_id}::TEXT AS tenant_id, COALESCE({project_id}, '') AS project_id, \
                    {policy_revision} AS policy_revision, \
                    {relationship_revision} AS relationship_revision, \
                    COALESCE({content_hash}, '') AS content_hash \
             FROM {rel} \
             ORDER BY {tenant_id}, {project_id}, {policy_revision} DESC, \
                      {relationship_revision} DESC, {changed_at} DESC",
            rel = m.relation.clone(),
            tenant_id = m.q("tenant_id"),
            project_id = m.q("project_id"),
            policy_revision = m.q("policy_revision"),
            relationship_revision = m.q("relationship_revision"),
            content_hash = m.q("content_hash"),
            changed_at = m.q("changed_at"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("read_authz_revision_fence", &err)
        })?;

        let mut hasher = Sha256::new();
        for row in rows {
            let tenant_id: String = row.try_get("tenant_id").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_authz_revision_fence",
                    &err,
                )
            })?;
            let project_id: String = row.try_get("project_id").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_authz_revision_fence",
                    &err,
                )
            })?;
            let policy_revision: i64 = row.try_get("policy_revision").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_authz_revision_fence",
                    &err,
                )
            })?;
            let relationship_revision: i64 =
                row.try_get("relationship_revision").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_authz_revision_fence",
                        &err,
                    )
                })?;
            let content_hash: String = row.try_get("content_hash").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_authz_revision_fence",
                    &err,
                )
            })?;
            hasher.update(tenant_id.as_bytes());
            hasher.update([0]);
            hasher.update(project_id.as_bytes());
            hasher.update([0]);
            hasher.update(policy_revision.to_be_bytes());
            hasher.update(relationship_revision.to_be_bytes());
            hasher.update(content_hash.as_bytes());
            hasher.update([0xff]);
        }
        Ok(format!("{:x}", hasher.finalize()))
    }

    /// Load the full durable snapshot plus the earliest FUTURE expiry among the
    /// loaded role bindings and tuples (unix seconds): the moment this snapshot
    /// stops matching the store without any write, so a timed refresh must not
    /// skip the full reload past it.
    async fn load_snapshot_from_postgres(
        &self,
    ) -> Result<Option<(AuthzSnapshot, Option<u64>)>, Status> {
        let Some(pool) = &self.pg_pool else {
            return Ok(None);
        };
        let mut next_expiry_unix: Option<u64> = None;
        let policy = self.policies_model();
        let binding = self.user_roles_model();
        let role = self.roles_model();
        let tuple = self.relationship_tuples_model();

        let policy_rows = sqlx::query(&format!(
            "SELECT {policy_id_text} AS id, COALESCE(NULLIF({attributes_json}->>'priority', '')::INT, 0) AS priority, {is_active} AS enabled, {effect}, {tenant_id} AS tenant, COALESCE({project_id}, '') AS project, {subject}, \
                    COALESCE({attributes_json}->>'role', '') AS role, {action}, {object_col} AS resource, COALESCE({attributes_json}->>'purpose', '') AS purpose, \
                    COALESCE({attributes_json}->>'relationship', '') AS relationship, {attributes_json} AS conditions, COALESCE({attributes_json}->>'required_scopes', '') AS required_scopes \
             FROM {policy_rel} \
             WHERE {deleted_at} IS NULL AND {is_active} = TRUE \
             ORDER BY priority DESC, {policy_id} ASC",
            policy_rel = policy.relation.clone(),
            policy_id_text = format!("{}::TEXT", policy.q("policy_id")),
            policy_id = policy.q("policy_id"),
            attributes_json = policy.q("attributes_json"),
            is_active = policy.q("is_active"),
            effect = policy.q("effect"),
            tenant_id = policy.q("tenant_id"),
            project_id = policy.q("project_id"),
            subject = policy.q("subject"),
            action = policy.q("action"),
            object_col = policy.q("object"),
            deleted_at = policy.q("deleted_at"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_authz_policies", &err)
        })?;

        let mut policies = Vec::with_capacity(policy_rows.len());
        for row in &policy_rows {
            policies.push(policy_from_pg_row(row).map_err(|err| {
                authz_internal_status(
                    "decode_authz_policy",
                    format!("decode authz policy failed: {err}"),
                )
            })?);
        }

        let binding_rows = sqlx::query(&format!(
            "SELECT ur.{user_id}::TEXT AS subject, COALESCE(NULLIF(r.{role_code}, ''), NULLIF(r.{name}, ''), ur.{role_id}::TEXT) AS role, ur.{tenant_id} AS tenant, COALESCE(r.{project_id}, '') AS project, \
                    COALESCE(r.{is_system}, FALSE) AS role_is_system, COALESCE(r.{role_tenant_id}, '') AS role_tenant, COALESCE(r.{role_scope_type}, '') AS role_scope_type, \
                    CEIL(EXTRACT(EPOCH FROM ur.{expires_at}))::BIGINT AS expires_unix \
             FROM {binding_rel} ur \
             LEFT JOIN {role_rel} r ON r.{role_role_id} = ur.{role_id} \
             WHERE (ur.{expires_at} IS NULL OR ur.{expires_at} > NOW()) \
               AND r.{deleted_at} IS NULL \
               AND (r.{is_active} IS NULL OR r.{is_active} = TRUE)",
            binding_rel = binding.relation.clone(),
            role_rel = role.relation.clone(),
            user_id = binding.q("user_id"),
            role_id = binding.q("role_id"),
            tenant_id = binding.q("tenant_id"),
            expires_at = binding.q("expires_at"),
            role_role_id = role.q("role_id"),
            role_code = role.q("role_code"),
            name = role.q("name"),
            project_id = role.q("project_id"),
            role_tenant_id = role.q("tenant_id"),
            role_scope_type = role.q("scope_type"),
            deleted_at = role.q("deleted_at"),
            is_active = role.q("is_active"),
            is_system = role.q("is_system"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_role_bindings", &err)
        })?;
        let mut role_bindings = Vec::with_capacity(binding_rows.len());
        for row in binding_rows {
            let expires_unix: Option<i64> = row.try_get("expires_unix").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_binding_expiry",
                    &err,
                )
            })?;
            next_expiry_unix = earliest_expiry(
                next_expiry_unix,
                expires_unix.and_then(|value| u64::try_from(value).ok()),
            );
            let role: String = row.try_get("role").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("decode_role_binding", &err)
            })?;
            let role_is_system: bool = row.try_get("role_is_system").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_binding_provenance",
                    &err,
                )
            })?;
            let role_tenant: String = row.try_get("role_tenant").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_binding_provenance",
                    &err,
                )
            })?;
            let role_project: String = row.try_get("project").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_binding_provenance",
                    &err,
                )
            })?;
            let role_scope_type: String = row.try_get("role_scope_type").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_binding_provenance",
                    &err,
                )
            })?;
            if !platform_role_has_system_provenance(
                &role,
                role_is_system,
                &role_tenant,
                &role_project,
                &role_scope_type,
            ) {
                tracing::error!(
                    role = %role,
                    role_tenant = %role_tenant,
                    role_project = %role_project,
                    role_scope_type = %role_scope_type,
                    "ignoring reserved platform role binding without trusted system/global provenance"
                );
                continue;
            }
            role_bindings.push(RoleBinding {
                subject: row.try_get("subject").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_binding",
                        &err,
                    )
                })?,
                role,
                tenant: row.try_get("tenant").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_role_binding",
                        &err,
                    )
                })?,
                project: role_project,
            });
        }

        // Person token scopes configured on active roles, keyed exactly like the
        // binding above (role code, else name, else id) plus the role row's own
        // tenant/project. Each stored scope is re-validated so a row written
        // outside CreateRole/UpdateRole can never project a forbidden scope.
        let role_scope_rows = sqlx::query(&format!(
            "SELECT COALESCE(NULLIF({role_code}, ''), NULLIF({name}, ''), {role_id}::TEXT) AS role, COALESCE({tenant_id}, '') AS tenant, \
                    COALESCE({project_id}, '') AS project, {token_scopes_json}::TEXT AS token_scopes_json \
             FROM {role_rel} \
             WHERE {deleted_at} IS NULL AND {is_active} = TRUE AND {token_scopes_json} <> '[]'::jsonb",
            role_rel = role.relation.clone(),
            role_code = role.q("role_code"),
            name = role.q("name"),
            role_id = role.q("role_id"),
            tenant_id = role.q("tenant_id"),
            project_id = role.q("project_id"),
            token_scopes_json = role.q("token_scopes_json"),
            deleted_at = role.q("deleted_at"),
            is_active = role.q("is_active"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_role_token_scopes", &err)
        })?;
        let mut role_token_scopes = Vec::with_capacity(role_scope_rows.len());
        for row in role_scope_rows {
            let decode = |err: sqlx::Error| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_role_token_scopes",
                    &err,
                )
            };
            let role: String = row.try_get("role").map_err(decode)?;
            let raw: String = row.try_get("token_scopes_json").map_err(decode)?;
            let (scopes, refused): (Vec<String>, Vec<String>) =
                super::grants::scopes_from_json(&raw)
                    .into_iter()
                    .partition(|scope| {
                        validated_role_token_scopes(std::slice::from_ref(scope)).is_ok()
                    });
            if !refused.is_empty() {
                tracing::error!(
                    role = %role,
                    refused_scopes = ?refused,
                    "ignoring stored role token scopes a role may never confer"
                );
            }
            if scopes.is_empty() {
                continue;
            }
            role_token_scopes.push(RoleTokenScopes {
                role,
                tenant: row.try_get("tenant").map_err(decode)?,
                project: row.try_get("project").map_err(decode)?,
                scopes,
            });
        }

        let grouping_rows = sqlx::query(&format!(
            "SELECT {subject}, {action} AS role, {tenant_id} AS tenant, COALESCE({project_id}, '') AS project, {condition} \
             FROM {tuple_rel} \
             WHERE {tuple_kind} = 'grouping'",
            tuple_rel = tuple.relation.clone(),
            subject = tuple.q("subject"),
            action = tuple.q("action"),
            tenant_id = tuple.q("tenant_id"),
            project_id = tuple.q("project_id"),
            condition = tuple.q("condition"),
            tuple_kind = tuple.q("tuple_kind"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_grouping_tuples", &err)
        })?;
        let now = now_unix();
        for row in grouping_rows {
            let condition: String = row.try_get("condition").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("decode_grouping_tuple", &err)
            })?;
            if tuple_condition_expired(&condition, now) {
                continue;
            }
            next_expiry_unix =
                earliest_expiry(next_expiry_unix, tuple_condition_expiry(&condition));
            let role: String = row.try_get("role").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("decode_grouping_tuple", &err)
            })?;
            if is_reserved_platform_role(&role) {
                tracing::error!(
                    role = %role,
                    "ignoring reserved platform role from provenance-free grouping tuple"
                );
                continue;
            }
            role_bindings.push(RoleBinding {
                subject: row.try_get("subject").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_grouping_tuple",
                        &err,
                    )
                })?,
                role,
                tenant: row.try_get("tenant").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_grouping_tuple",
                        &err,
                    )
                })?,
                project: row.try_get("project").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_grouping_tuple",
                        &err,
                    )
                })?,
            });
        }

        let tuple_rows = sqlx::query(&format!(
            "SELECT {subject}, {action} AS relation, {object_col}, {tenant_id} AS tenant, COALESCE({project_id}, '') AS project, {condition} FROM {tuple_rel} \
             WHERE {tuple_kind} = 'relationship'",
            tuple_rel = tuple.relation.clone(),
            subject = tuple.q("subject"),
            action = tuple.q("action"),
            object_col = tuple.q("object"),
            tenant_id = tuple.q("tenant_id"),
            project_id = tuple.q("project_id"),
            condition = tuple.q("condition"),
            tuple_kind = tuple.q("tuple_kind"),
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_relationship_tuples", &err)
        })?;
        let mut tuples = Vec::with_capacity(tuple_rows.len());
        for row in tuple_rows {
            let condition: String = row.try_get("condition").map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "decode_relationship_tuple",
                    &err,
                )
            })?;
            if tuple_condition_expired(&condition, now) {
                continue;
            }
            next_expiry_unix =
                earliest_expiry(next_expiry_unix, tuple_condition_expiry(&condition));
            tuples.push(RelationshipTuple {
                subject: row.try_get("subject").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_relationship_tuple",
                        &err,
                    )
                })?,
                relation: row.try_get("relation").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_relationship_tuple",
                        &err,
                    )
                })?,
                object: row.try_get("object").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_relationship_tuple",
                        &err,
                    )
                })?,
                tenant: row.try_get("tenant").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_relationship_tuple",
                        &err,
                    )
                })?,
                project: row.try_get("project").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_relationship_tuple",
                        &err,
                    )
                })?,
            });
        }

        let snapshot = AuthzSnapshot {
            // Content-addressed versions (not count-only): any in-place policy/
            // tuple edit changes the version even when the row count is unchanged,
            // so SDK-cached bundles and cross-node snapshot caches invalidate
            // correctly. See `policy_content_version` / `tuple_content_version`.
            version: policy_content_version(&policies),
            relationship_version: tuple_content_version(&tuples),
            policies,
            role_bindings,
            tuples,
            role_token_scopes,
            // The dev/bootstrap escape hatch must SURVIVE a PG warm: the broker's
            // data-plane authorize() reads this same PG-warmed cell, so if this were
            // hardcoded false, `UDB_ABAC_DEFAULT_ALLOW=true` would silently stop
            // working the moment the first reload replaced the initial snapshot.
            default_allow: abac_default_allow_env(),
            default_allow_per_tenant: crate::runtime::security::abac_default_allow_per_tenant(),
        };
        Ok(Some((snapshot, next_expiry_unix)))
    }

    fn snapshot_cache_is_fresh(&self) -> bool {
        self.snapshot_loaded_at
            .lock()
            .map(|guard| {
                guard
                    .map(|t| t.elapsed() < self.snapshot_ttl)
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }

    pub(super) async fn current_snapshot(&self) -> Result<Arc<AuthzSnapshot>, Status> {
        if self.snapshot_cache_is_fresh() {
            return Ok(self.snapshot.load_full());
        }
        let _reload_guard = self.snapshot_reload_lock.lock().await;
        self.current_snapshot_locked().await
    }

    /// Called with snapshot_reload_lock held, including by the revision append
    /// path after it commits. Recheck freshness after waiting for another loader.
    async fn current_snapshot_locked(&self) -> Result<Arc<AuthzSnapshot>, Status> {
        if self.snapshot_cache_is_fresh() {
            return Ok(self.snapshot.load_full());
        }
        // H1: time the policy-snapshot (re)load so operators can alert on a slow
        // authz reload path. The histogram + recorder already exist; this is the
        // missing call site. Covers the real DB round-trip + decode in
        // `load_snapshot_from_postgres`.
        //
        // Cheap path first: one revision read. While it matches what the last
        // full load saw (and no loaded grant has expired since, and the full
        // load is younger than the safety bound) the snapshot IS the durable
        // state, so confirm it instead of re-reading every policy/role/tuple.
        let mut probed_revision = None;
        if self.pg_pool.is_some() {
            let durable = self.authz_revision_fingerprint().await?;
            let full_reload = self
                .snapshot_revision
                .lock()
                .map(|guard| {
                    snapshot_needs_full_reload(
                        guard.as_ref(),
                        &durable,
                        now_unix(),
                        self.snapshot_full_reload_max_age,
                    )
                })
                .unwrap_or(true);
            if !full_reload {
                if let Ok(mut guard) = self.snapshot_loaded_at.lock() {
                    *guard = Some(Instant::now());
                }
                crate::runtime::authz::record_snapshot_reload_success();
                return Ok(self.snapshot.load_full());
            }
            probed_revision = Some(durable);
        }
        let mut revision_retries = 0;
        loop {
            let reload_started = Instant::now();
            let revision_before = match probed_revision.take() {
                Some(revision) => revision,
                None => self.authz_revision_fingerprint().await?,
            };
            let loaded = self.load_snapshot_from_postgres().await?;
            let revision_after = self.authz_revision_fingerprint().await?;
            self.metrics
                .observe_policy_reload_seconds(reload_started.elapsed().as_secs_f64());
            if revision_before != revision_after {
                if revision_retries < crate::engine::MAX_RETRIES {
                    revision_retries += 1;
                    continue;
                }
                return Err(crate::runtime::executor_utils::retryable_aborted_status(
                    "authz",
                    "snapshot reload revision",
                    0,
                    "authz revision changed while loading snapshot; retry snapshot load",
                ));
            }
            if let Some((snapshot, next_expiry_unix)) = loaded {
                self.snapshot.store(Arc::new(snapshot));
                if let Ok(mut guard) = self.snapshot_loaded_at.lock() {
                    *guard = Some(Instant::now());
                }
                if let Ok(mut guard) = self.snapshot_revision.lock() {
                    *guard = Some(LoadedSnapshotRevision {
                        fingerprint: revision_after.clone(),
                        full_loaded_at: Instant::now(),
                        next_expiry_unix,
                    });
                }
                // Staleness bound: the data plane fails closed once the last good
                // durable load is older than UDB_AUTHZ_SNAPSHOT_MAX_STALENESS_SECS.
                crate::runtime::authz::record_snapshot_reload_success();
                crate::runtime::authz::record_loaded_revision(&revision_after);
                return Ok(self.snapshot.load_full());
            }
            self.require_snapshot_fallback()?;
            if let Ok(mut guard) = self.snapshot_loaded_at.lock() {
                *guard = Some(Instant::now());
            }
            return Ok(self.snapshot.load_full());
        }
    }
}

/// Resolve the authz-snapshot refresh cadence (seconds). C13: the canonical
/// `UDB_AUTHZ_SNAPSHOT_TTL_SECS` wins, but the advertised `UDB_ABAC_REFRESH_SECS`
/// alias is honored when the canonical is unset so the documented knob is not a
/// no-op. Floors at 1s; defaults to 5s. Pure for testability.
fn resolve_snapshot_ttl_secs(canonical: Option<&str>, alias: Option<&str>) -> u64 {
    canonical
        .or(alias)
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(5)
        .max(1)
}

/// Default bound on how long an unchanged revision fingerprint may stand in for
/// a full authz snapshot reload. Writes that skip the revision fence (tenant
/// restore, raw SQL against the authz tables) are picked up within this bound.
const DEFAULT_SNAPSHOT_FULL_RELOAD_SECS: u64 = 60;

/// Parse `UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS`; `0` means every refresh is a
/// full reload (the pre-0.6.15 behavior). Pure for testability.
fn resolve_snapshot_full_reload_secs(raw: Option<&str>) -> u64 {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SNAPSHOT_FULL_RELOAD_SECS)
}

fn authz_snapshot_full_reload_max_age() -> Duration {
    Duration::from_secs(resolve_snapshot_full_reload_secs(
        std::env::var("UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS")
            .ok()
            .as_deref(),
    ))
}

fn authz_snapshot_ttl() -> Duration {
    let canonical = std::env::var("UDB_AUTHZ_SNAPSHOT_TTL_SECS").ok();
    let alias = std::env::var("UDB_ABAC_REFRESH_SECS").ok();
    Duration::from_secs(resolve_snapshot_ttl_secs(
        canonical.as_deref(),
        alias.as_deref(),
    ))
}

#[cfg(test)]
mod c13_snapshot_ttl_tests {
    use super::resolve_snapshot_ttl_secs;

    #[test]
    fn abac_refresh_secs_aliases_snapshot_ttl_when_canonical_unset() {
        assert_eq!(resolve_snapshot_ttl_secs(Some("30"), None), 30);
        // C13: the advertised alias drives the cadence when the canonical is unset.
        assert_eq!(resolve_snapshot_ttl_secs(None, Some("45")), 45);
        // Canonical wins when both are set.
        assert_eq!(resolve_snapshot_ttl_secs(Some("30"), Some("45")), 30);
        assert_eq!(resolve_snapshot_ttl_secs(None, None), 5);
        assert_eq!(resolve_snapshot_ttl_secs(Some("0"), None), 1);
    }
}

#[cfg(test)]
mod snapshot_refresh_plan_tests {
    use super::{
        LoadedSnapshotRevision, earliest_expiry, resolve_snapshot_full_reload_secs,
        snapshot_needs_full_reload, tuple_condition_expired, tuple_condition_expiry,
    };
    use std::time::{Duration, Instant};

    const MAX_AGE: Duration = Duration::from_secs(60);

    fn loaded(
        fingerprint: &str,
        age: Duration,
        next_expiry: Option<u64>,
    ) -> LoadedSnapshotRevision {
        LoadedSnapshotRevision {
            fingerprint: fingerprint.to_string(),
            full_loaded_at: Instant::now()
                .checked_sub(age)
                .expect("test instant in range"),
            next_expiry_unix: next_expiry,
        }
    }

    #[test]
    fn unchanged_revision_skips_the_full_reload() {
        let state = loaded("rev-a", Duration::from_secs(5), None);
        assert!(!snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_000,
            MAX_AGE
        ));
        // A pending expiry still in the future does not force a reload.
        let state = loaded("rev-a", Duration::from_secs(5), Some(2_000));
        assert!(!snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_000,
            MAX_AGE
        ));
    }

    #[test]
    fn moved_or_unknown_revision_forces_a_full_reload() {
        let state = loaded("rev-a", Duration::from_secs(5), None);
        assert!(snapshot_needs_full_reload(
            Some(&state),
            "rev-b",
            1_000,
            MAX_AGE
        ));
        assert!(snapshot_needs_full_reload(Some(&state), "", 1_000, MAX_AGE));
        assert!(snapshot_needs_full_reload(None, "rev-a", 1_000, MAX_AGE));
    }

    #[test]
    fn an_expired_loaded_grant_forces_a_full_reload() {
        let state = loaded("rev-a", Duration::from_secs(5), Some(1_000));
        assert!(snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_000,
            MAX_AGE
        ));
        assert!(snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_001,
            MAX_AGE
        ));
    }

    #[test]
    fn the_full_reload_bound_caps_the_cheap_path() {
        let state = loaded("rev-a", Duration::from_secs(61), None);
        assert!(snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_000,
            MAX_AGE
        ));
        // `0` disables the cheap path: every refresh is a full reload.
        let state = loaded("rev-a", Duration::ZERO, None);
        assert!(snapshot_needs_full_reload(
            Some(&state),
            "rev-a",
            1_000,
            Duration::ZERO
        ));
    }

    #[test]
    fn full_reload_bound_env_parses_with_a_speed_first_default() {
        assert_eq!(resolve_snapshot_full_reload_secs(None), 60);
        assert_eq!(resolve_snapshot_full_reload_secs(Some(" 300 ")), 300);
        assert_eq!(resolve_snapshot_full_reload_secs(Some("0")), 0);
        assert_eq!(resolve_snapshot_full_reload_secs(Some("soon")), 60);
    }

    #[test]
    fn tuple_expiry_extraction_matches_the_expired_filter() {
        assert_eq!(
            tuple_condition_expiry(r#"{"expires_at_unix":1700}"#),
            Some(1700)
        );
        assert_eq!(tuple_condition_expiry(r#"{"expires_at_unix":0}"#), None);
        assert_eq!(tuple_condition_expiry(r#"{"expires_at_unix":-5}"#), None);
        assert_eq!(tuple_condition_expiry(""), None);
        assert_eq!(tuple_condition_expiry("not json"), None);
        assert!(tuple_condition_expired(r#"{"expires_at_unix":1700}"#, 1700));
        assert!(!tuple_condition_expired(
            r#"{"expires_at_unix":1700}"#,
            1699
        ));
        assert!(!tuple_condition_expired(r#"{"expires_at_unix":-5}"#, 1700));
        assert_eq!(earliest_expiry(None, Some(9)), Some(9));
        assert_eq!(earliest_expiry(Some(4), Some(9)), Some(4));
        assert_eq!(earliest_expiry(Some(4), None), Some(4));
        assert_eq!(earliest_expiry(None, None), None);
    }
}

#[tonic::async_trait]
impl AuthzService for AuthzServiceImpl {
    async fn authorize(
        &self,
        request: Request<authz_pb::AuthzRequest>,
    ) -> Result<Response<authz_pb::AuthzResponse>, Status> {
        let started = Instant::now();
        let req = request.into_inner();
        // 01.5.2.1 — capture the body-REQUESTED scopes BEFORE the claim-binding below
        // forces `principal.scopes` to the EFFECTIVE claim set, so the durable audit
        // can show requested-vs-effective (a scope the body asked for but the claim
        // did not grant is then observable).
        let requested_scopes = req
            .principal
            .as_ref()
            .map(|p| p.scopes.clone())
            .unwrap_or_default();
        let mut principal = req
            .principal
            .as_ref()
            .map(authz_principal_to_runtime)
            .unwrap_or_default();
        if principal.tenant_id.trim().is_empty() {
            principal.tenant_id = if req.tenant_id.trim().is_empty() {
                req.domain.clone()
            } else {
                req.tenant_id.clone()
            };
        }
        if principal.project_id.trim().is_empty() {
            principal.project_id = req.project_id.clone();
        }
        if principal.subject.trim().is_empty() {
            principal.subject = if !principal.user_id.trim().is_empty() {
                principal.user_id.clone()
            } else {
                principal.principal_id.clone()
            };
        }
        if principal.principal_id.trim().is_empty() {
            principal.principal_id = principal.subject.clone();
        }
        // Claim-binding (served path only): the decision must be evaluated as the
        // AUTHENTICATED caller, not as whatever principal the body claims. Seed the
        // principal from the verified claim and enforce the body tenant/project
        // matches the claim. A non-admin caller may NOT impersonate another
        // subject/tenant/project/scope set — those are forced to the claim and the
        // body `req.principal` is treated only as the asked-about TARGET. A genuine
        // cross-tenant admin may keep the body-derived principal to ask "can X do Y".
        // The in-process / loopback path (no claim) preserves the body-derived
        // behavior built above.
        if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
                &ctx,
                &req.tenant_id,
                &req.project_id,
            )?;
            if !ctx.is_cross_tenant_admin() {
                // Every identity field (incl. user_id / service_identity /
                // principal_id) and the role set come from the claim + binding
                // snapshot; a body-supplied role or identity must not widen it.
                principal = bind_principal_to_claim(ctx.to_principal());
            }
        }
        let mut resource = req
            .resource
            .as_ref()
            .map(resource_to_runtime)
            .unwrap_or_default();
        enrich_resource(&mut resource);
        let mut attributes: BTreeMap<String, String> = req.attributes.into_iter().collect();
        if let Some(ctx) = req.context {
            attributes.extend(ctx.attributes.into_iter());
        }
        // Tier-0 #1: per-tenant fair admission keyed by the resolved caller
        // tenant. Held across the snapshot load + decision so a single tenant
        // flooding `Authorize` can't starve others / exhaust the PG pool.
        let _admit = self.admit(&principal.tenant_id).await?;
        let snap = self.current_snapshot().await?;
        let decision = self
            .decide_with_snapshot(
                &snap,
                &principal,
                &resource,
                &req.action,
                &req.purpose,
                &attributes,
            )
            .await;
        // Milestone 6: decision-evaluation latency.
        tracing::debug!(
            decision_id = %decision.decision_id,
            allowed = decision.allowed,
            action = %req.action,
            latency_us = started.elapsed().as_micros() as u64,
            "authz decision",
        );
        // 01.5.2.1 — fold the body-requested scopes into the audit attribute bag
        // (AFTER the decision, so the decision input is unchanged) so the durable
        // decision-audit row records what was REQUESTED next to what was EFFECTIVE.
        if !requested_scopes.is_empty() {
            attributes.insert("requested_scopes".to_string(), requested_scopes.join(","));
        }
        // Items 84–86: persist denies / audit-flagged allows to the proto audit table.
        let audit_ctx = AuditContext::from_attributes(&attributes, &req.purpose);
        // Authorize evaluates the caller only (no delegation).
        self.write_decision_audit(
            &principal,
            &resource,
            &req.action,
            &decision,
            &audit_ctx,
            None,
        )
        .await;
        // Publish a denial event so security dashboards (Kafka → Spark) see
        // deny rates in near-real-time, alongside the durable audit row.
        if !decision.allowed {
            let subject = if principal.user_id.trim().is_empty() {
                principal.subject.clone()
            } else {
                principal.user_id.clone()
            };
            self.emit_event(
                AuthEvent::new(
                    topics::ACCESS_DENIED,
                    subject.clone(),
                    principal.tenant_id.clone(),
                    serde_json::json!({
                        "user_id": principal.user_id.clone(),
                        "subject": subject.clone(),
                        "tenant_id": principal.tenant_id.clone(),
                        "resource": resource.resource_name.clone(),
                        "action": req.action.clone(),
                        "deny_reason": decision.deny_reason.clone(),
                        "decision_id": decision.decision_id.clone(),
                        // 01.5.2.1 — requested-vs-effective scope visibility on the
                        // deny event: the body-requested set vs the decision scopes.
                        "requested_scopes": requested_scopes.clone(),
                        "effective_scopes": principal.scopes.clone(),
                    }),
                )
                .with_correlation(if decision.decision_id.trim().is_empty() {
                    format!("deny:{}:{}", subject, resource.resource_name)
                } else {
                    decision.decision_id.clone()
                })
                .with_compliance(events::ComplianceEnvelope {
                    actor: subject.clone(),
                    actor_project: principal.project_id.clone(),
                    target_resource: resource.resource_name.clone(),
                    operation: req.action.clone(),
                    outcome: "deny".to_string(),
                    reason_code: if decision.deny_reason.trim().is_empty() {
                        "access_denied".to_string()
                    } else {
                        decision.deny_reason.clone()
                    },
                    decision_id: decision.decision_id.clone(),
                    policy_version: decision.policy_version.clone(),
                    relationship_version: decision.relationship_version.clone(),
                    source_ip: audit_ctx.source_ip.clone(),
                    trace_id: audit_ctx.trace_id.clone(),
                    span_id: audit_ctx.span_id.clone(),
                    ..events::ComplianceEnvelope::default()
                }),
            )
            .await;
        }
        Ok(Response::new(authz_pb::AuthzResponse {
            decision: Some(decision_to_pb(&decision)),
        }))
    }

    async fn put_role_binding(
        &self,
        request: Request<authz_pb::PutRoleBindingRequest>,
    ) -> Result<Response<authz_pb::AuthMutationResponse>, Status> {
        self.put_role_binding_impl(request).await
    }

    async fn put_relationship(
        &self,
        request: Request<authz_pb::PutRelationshipRequest>,
    ) -> Result<Response<authz_pb::AuthMutationResponse>, Status> {
        self.put_relationship_impl(request).await
    }

    async fn put_authz_policy(
        &self,
        request: Request<authz_pb::PutAuthzPolicyRequest>,
    ) -> Result<Response<authz_pb::AuthMutationResponse>, Status> {
        // K2.2: in governed mode a direct active mutation is rejected — callers
        // must go through the draft -> approve -> activate flow (or use a
        // break-glass governance RPC). Off by default so legacy deployments keep
        // the direct path.
        if governance::governed_mode_enabled() {
            return Err(governed_direct_mutation_status(
                "PutAuthzPolicy",
                "put_authz_policy_disabled",
            ));
        }
        let p = request.into_inner().policy.ok_or_else(|| {
            authz_required_field(
                "policy is required",
                "policy",
                "must include an authz policy",
            )
        })?;
        // Tenant boundary (same rule as CreatePolicyRule): settled before field
        // validation. The body tenant/project must match the verified claim, and
        // an empty/`*` tenant (every tenant) needs a cross-tenant admin.
        enforce_authz_body_scope(&p.tenant, &p.project)?;
        check_policy_tenant_boundary(
            authz_record_tenant_scope().as_deref(),
            &p.tenant,
            "put_authz_policy",
        )?;
        if p.id.trim().is_empty() {
            return Err(authz_required_field(
                "policy id is required",
                "policy.id",
                "must be a non-empty policy id",
            ));
        }
        // Reject unknown effect strings rather than silently defaulting to Allow:
        // a typo'd effect must never become a permissive policy.
        let effect = policy_record_effect(&p.effect)?;
        let policy = AuthzPolicy {
            id: p.id,
            priority: p.priority,
            enabled: p.enabled,
            effect,
            tenant: p.tenant,
            project: p.project,
            subject: p.subject,
            role: p.role,
            action: p.action,
            resource: p.resource,
            purpose: p.purpose,
            relationship: p.relationship,
            conditions: p.conditions.into_iter().collect(),
            required_scopes: p.required_scopes,
        };
        if self.pg_pool.is_some() {
            let _runtime = self.runtime.as_ref().ok_or_else(|| {
                authz_capability_status(
                    "policy_persistence",
                    "runtime_native_entity_dispatch",
                    "native authz requires runtime-backed policy persistence",
                )
            })?;
            let policy_id = parse_uuid_field("policy.id", &policy.id)?;
            // The write below is an upsert on `policy_id`: refuse to replace a
            // row another tenant owns (a tenant-bound caller who learned a
            // foreign policy id must not rewrite or re-home it).
            let caller_scope = authz_record_tenant_scope();
            if let (Some(_), Some(pool)) = (caller_scope.as_ref(), self.pg_pool.as_ref()) {
                let policy_model = self.policies_model();
                let existing: Option<String> = sqlx::query_scalar(&format!(
                    "SELECT COALESCE({tenant_id}, '') FROM {rel} WHERE {policy_id} = $1::UUID LIMIT 1",
                    tenant_id = policy_model.q("tenant_id"),
                    rel = &policy_model.relation,
                    policy_id = policy_model.q("policy_id"),
                ))
                .bind(policy_id)
                .fetch_optional(pool)
                .await
                .map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status("store_authz_policy", &err)
                })?;
                check_policy_overwrite_boundary(
                    caller_scope.as_deref(),
                    existing.as_deref(),
                    "put_authz_policy",
                )?;
            }
            let mut attributes = serde_json::Map::new();
            for (key, value) in &policy.conditions {
                attributes.insert(key.clone(), serde_json::Value::String(value.clone()));
            }
            attributes.insert(
                "priority".to_string(),
                serde_json::Value::String(policy.priority.to_string()),
            );
            attributes.insert(
                "role".to_string(),
                serde_json::Value::String(policy.role.clone()),
            );
            attributes.insert(
                "purpose".to_string(),
                serde_json::Value::String(policy.purpose.clone()),
            );
            attributes.insert(
                "relationship".to_string(),
                serde_json::Value::String(policy.relationship.clone()),
            );
            attributes.insert(
                "required_scopes".to_string(),
                serde_json::Value::String(scopes_to_db(&policy.required_scopes)),
            );
            // P6.10 Wave 4: typed upsert on PK `policy_id` (was raw INSERT … ON
            // CONFLICT (policy_id) DO UPDATE). `condition`/`description` are
            // insert-only ('' literals, NOT in the update set); `domain` binds to
            // `policy.tenant` exactly as the raw `$3` reuse; attributes_json → JSONB.
            let mut record = LogicalRecord::new();
            record.insert(
                "policy_id".to_string(),
                LogicalValue::String(policy_id.to_string()),
            );
            record.insert(
                "subject".to_string(),
                LogicalValue::String(policy.subject.clone()),
            );
            record.insert(
                "domain".to_string(),
                LogicalValue::String(policy.tenant.clone()),
            );
            record.insert(
                "object".to_string(),
                LogicalValue::String(policy.resource.clone()),
            );
            record.insert(
                "action".to_string(),
                LogicalValue::String(policy.action.clone()),
            );
            record.insert(
                "effect".to_string(),
                LogicalValue::String(effect_to_db(policy.effect).to_string()),
            );
            record.insert("condition".to_string(), LogicalValue::String(String::new()));
            record.insert(
                "description".to_string(),
                LogicalValue::String(String::new()),
            );
            record.insert("is_active".to_string(), LogicalValue::Bool(policy.enabled));
            record.insert(
                "tenant_id".to_string(),
                LogicalValue::String(policy.tenant.clone()),
            );
            record.insert(
                "project_id".to_string(),
                LogicalValue::String(policy.project.clone()),
            );
            record.insert(
                "attributes_json".to_string(),
                LogicalValue::Json(serde_json::Value::Object(attributes)),
            );
            self.mutate_authz_with_revision(
                &policy.tenant,
                &policy.project,
                authz_entity_pb::AuthzChangeType::Policy,
                "policy-put",
                "",
                vec![NativeEntityTransactionOp::Write(LogicalWrite {
                    message_type: "udb.core.authz.entity.v1.PolicyRule".to_string(),
                    records: vec![record],
                    conflict: ConflictStrategy::update(vec![
                        "subject".to_string(),
                        "domain".to_string(),
                        "object".to_string(),
                        "action".to_string(),
                        "effect".to_string(),
                        "is_active".to_string(),
                        "tenant_id".to_string(),
                        "project_id".to_string(),
                        "attributes_json".to_string(),
                    ]),
                    return_fields: Vec::new(),
                })],
            )
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::prefix_status("store authz policy failed", err)
            })?;
        } else {
            self.require_snapshot_fallback()?;
        }
        Ok(Response::new(authz_pb::AuthMutationResponse {
            ok: true,
            message: "authz policy stored".to_string(),
        }))
    }

    async fn lint_authz_policies(
        &self,
        _request: Request<authz_pb::LintAuthzPoliciesRequest>,
    ) -> Result<Response<authz_pb::LintAuthzPoliciesResponse>, Status> {
        // Item 82: lint through the `PolicyEngine` seam — the snapshot's v2
        // linter covers the previous inline checks (empty/duplicate ids,
        // disabled rules, overly broad allows) plus shadowed allows, dangling
        // role refs, and duplicate relationship tuples.
        let mut snap = self.current_snapshot().await?;
        // A tenant's caller sees findings about its own rules only.
        if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            if !ctx.is_cross_tenant_admin() {
                let own = |tenant: &str| tenant.trim() == ctx.tenant_id.trim();
                let mut scoped = snap.as_ref().clone();
                scoped.policies.retain(|entry| own(&entry.tenant));
                scoped.role_bindings.retain(|entry| own(&entry.tenant));
                scoped.tuples.retain(|entry| own(&entry.tenant));
                scoped.role_token_scopes.retain(|entry| own(&entry.tenant));
                snap = scoped.into();
            }
        }
        let findings = PolicyEngine::lint(snap.as_ref())
            .await
            .into_iter()
            .map(|f| format!("[{}] {}: {}", f.severity, f.category, f.message))
            .collect();
        Ok(Response::new(authz_pb::LintAuthzPoliciesResponse {
            findings,
        }))
    }

    // Snapshot-backed authz helpers. Role entity CRUD + audits remain DB-backed
    // surfaces for later milestones.

    async fn check_access(
        &self,
        request: Request<authz_pb::CheckAccessRequest>,
    ) -> Result<Response<authz_pb::CheckAccessResponse>, Status> {
        let req = request.into_inner();
        if req.user_id.trim().is_empty() {
            return Err(authz_required_field(
                "user_id is required",
                "user_id",
                "must be a non-empty user id",
            ));
        }
        if req.object.trim().is_empty() {
            return Err(authz_required_field(
                "object is required",
                "object",
                "must be a non-empty object",
            ));
        }
        if req.action.trim().is_empty() {
            return Err(authz_required_field(
                "action is required",
                "action",
                "must be a non-empty action",
            ));
        }

        let mut principal = req
            .principal
            .as_ref()
            .map(authz_principal_to_runtime)
            .unwrap_or_default();
        if principal.principal_id.trim().is_empty() {
            principal.principal_id = req.user_id.clone();
        }
        if principal.subject.trim().is_empty() {
            principal.subject = req.user_id.clone();
        }
        if principal.user_id.trim().is_empty() {
            principal.user_id = req.user_id.clone();
        }
        if principal.tenant_id.trim().is_empty() {
            principal.tenant_id = if req.tenant_id.trim().is_empty() {
                req.domain.clone()
            } else {
                req.tenant_id.clone()
            };
        }
        if principal.project_id.trim().is_empty() {
            principal.project_id = req.project_id.clone();
        }

        // Claim-binding (served path only): a non-admin caller may only ask the PDP
        // about THEMSELVES — force the evaluated principal's subject/tenant/project/
        // scopes to the verified claim so a tenant-A token cannot probe a tenant-B
        // user's access by supplying that user_id. A cross-tenant admin keeps the
        // body-derived "can user X do Y?" query. The in-process/loopback path (no
        // claim) preserves the body-derived behavior above. The one exception is
        // a delegated check (see `delegation`): a service account holding
        // `udb:authz:check-access-for` evaluates a person of its own tenant.
        let mut delegated = None;
        if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
                &ctx,
                &req.tenant_id,
                &req.project_id,
            )?;
            if !ctx.is_cross_tenant_admin() {
                match delegation::delegated_check_subject(&ctx, &req.user_id)? {
                    Some(subject) => {
                        principal = delegation::delegated_principal(&subject, &ctx);
                        delegated = Some(delegation::DelegatedEvaluation::from_claim(&ctx));
                    }
                    // Roles, service_identity and principal_id are NOT taken from
                    // the body: a non-admin could otherwise inject
                    // `roles: ["admin"]` or another principal_id and have the PDP
                    // answer as that identity. Roles come from the binding
                    // snapshot, same as the data plane.
                    None => principal = bind_principal_to_claim(ctx.to_principal()),
                }
            }
        }

        let mut resource = req
            .resource
            .as_ref()
            .map(resource_to_runtime)
            .unwrap_or_default();
        if resource.resource_name.trim().is_empty() {
            resource.resource_name = req.object.clone();
        }
        if resource.message_type.trim().is_empty() {
            resource.message_type = req.object.clone();
        }
        enrich_resource(&mut resource);

        let mut attributes: BTreeMap<String, String> = req.attributes.into_iter().collect();
        if let Some(ctx) = req.context {
            attributes.extend(ctx.attributes.into_iter());
        }
        // Tier-0 #1: per-tenant fair admission keyed by the resolved caller
        // tenant, held across the snapshot load + decision (same backpressure the
        // data plane returns on exhaustion).
        let _admit = self.admit(&principal.tenant_id).await?;
        // A delegated subject must be an active person of the claim tenant
        // before anything is evaluated for it (read under admission).
        if delegated.is_some() {
            self.resolve_delegated_subject(&principal.tenant_id, &principal.subject)
                .await?;
        }
        let snap = self.current_snapshot().await?;
        let decision = self
            .decide_with_snapshot(
                &snap,
                &principal,
                &resource,
                &req.action,
                &req.purpose,
                &attributes,
            )
            .await;
        let audit_ctx = AuditContext::from_attributes(&attributes, &req.purpose);
        let audit = delegation::delegated_audit(
            delegated.as_ref(),
            &principal,
            &resource,
            &req.action,
            &decision,
        );
        if audit != delegation::DelegatedAudit::Suppressed {
            self.write_decision_audit(
                &principal,
                &resource,
                &req.action,
                &decision,
                &audit_ctx,
                audit.evaluation(),
            )
            .await;
        }
        if let Some(delegated) = audit.evaluation() {
            self.emit_delegated_decision_event(
                delegated,
                &principal,
                &resource,
                &req.action,
                &decision,
                &audit_ctx.correlation_id,
            )
            .await;
        }
        Ok(Response::new(authz_pb::CheckAccessResponse {
            allowed: decision.allowed,
            effect: effect_to_entity(decision.effect),
            matched_rule: decision
                .matched_policy_ids
                .first()
                .cloned()
                .unwrap_or_default(),
            reason: decision.deny_reason.clone(),
            decision: Some(decision_to_pb(&decision)),
            // The subject actually evaluated: the caller itself, a delegated
            // subject, or (cross-tenant admin / in-process) the body subject.
            evaluated_subject: principal.subject.clone(),
        }))
    }
    async fn create_role(
        &self,
        request: Request<authz_pb::CreateRoleRequest>,
    ) -> Result<Response<authz_pb::CreateRoleResponse>, Status> {
        governance::guard_governed_role_mutation("CreateRole")?;
        let req = request.into_inner();
        // The tenant boundary is an authorization decision, so it is settled
        // BEFORE any field validation: a caller aiming at another tenant is
        // refused, not coached on which field is malformed.
        enforce_authz_body_scope(
            &tenant_from_domain(&req.tenant_id, &req.domain),
            &req.project_id,
        )?;
        if req.name.trim().is_empty() {
            return Err(authz_required_field(
                "name is required",
                "name",
                "must be a non-empty role name",
            ));
        }
        let tenant_id = tenant_from_domain(&req.tenant_id, &req.domain);
        if tenant_id.trim().is_empty() {
            return Err(authz_invalid_fields(
                "tenant_id or domain is required",
                [
                    (
                        "tenant_id",
                        "must include tenant_id or a tenant/project/resource domain",
                    ),
                    (
                        "domain",
                        "must include tenant_id or a tenant/project/resource domain",
                    ),
                ],
            ));
        }
        if is_reserved_platform_role(&req.role_code) || is_reserved_platform_role(&req.name) {
            return Err(reserved_platform_role_status(
                "create_role",
                "reserved platform roles can only be provisioned by the trusted offline bootstrap",
            ));
        }
        let token_scopes = validated_role_token_scopes(&req.token_scopes)?;
        require_role_scopes_approvable(&token_scopes, &[])?;
        // Bind `created_by` to the authenticated caller on the served path: derive
        // it from the claim subject when the body omits it, and forge-guard a
        // supplied value that disagrees with the caller's claim-derived UUID unless
        // the caller is a cross-tenant/governance admin acting on someone's behalf.
        let created_by = if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            let claim_id = stable_uuid_from_subject(&ctx.subject);
            if req.created_by.trim().is_empty() {
                claim_id
            } else {
                let supplied = parse_uuid_field("created_by", &req.created_by)?;
                if supplied != claim_id && !ctx.is_cross_tenant_admin() {
                    return Err(created_by_caller_mismatch_status("create_role"));
                }
                supplied
            }
        } else {
            if req.created_by.trim().is_empty() {
                return Err(authz_required_field(
                    "created_by is required",
                    "created_by",
                    "must be a non-empty creator id",
                ));
            }
            parse_uuid_field("created_by", &req.created_by)?
        };
        let _runtime = self.runtime.as_ref().ok_or_else(|| {
            authz_capability_status(
                "role_persistence",
                "runtime_native_entity_dispatch",
                "native authz requires runtime-backed role persistence",
            )
        })?;
        let role_id = Uuid::new_v4().to_string();
        let metadata_json =
            serde_json::to_string(&req.metadata).unwrap_or_else(|_| "{}".to_string());
        // P6.10 Wave 1: typed native insert (was raw INSERT). `is_system=false`,
        // `is_active=true` literals preserved; `created_by` is a validated UUID
        // (so the old `NULLIF($4,'')` never fired); `metadata_json` binds as JSONB
        // via `LogicalValue::Json`.
        let mut record = LogicalRecord::new();
        record.insert("role_id".to_string(), LogicalValue::String(role_id.clone()));
        record.insert("name".to_string(), LogicalValue::String(req.name.clone()));
        record.insert(
            "description".to_string(),
            LogicalValue::String(req.description.clone()),
        );
        record.insert("is_system".to_string(), LogicalValue::Bool(false));
        record.insert("is_active".to_string(), LogicalValue::Bool(true));
        record.insert(
            "created_by".to_string(),
            LogicalValue::String(created_by.to_string()),
        );
        record.insert(
            "tenant_id".to_string(),
            LogicalValue::String(tenant_id.clone()),
        );
        record.insert(
            "project_id".to_string(),
            LogicalValue::String(req.project_id.clone()),
        );
        record.insert(
            "role_code".to_string(),
            LogicalValue::String(req.role_code.clone()),
        );
        record.insert(
            "domain".to_string(),
            LogicalValue::String(req.domain.clone()),
        );
        record.insert(
            "scope_type".to_string(),
            LogicalValue::String(role_scope_type_to_db(req.scope_type).to_string()),
        );
        record.insert(
            "access_surface".to_string(),
            LogicalValue::String(req.access_surface.clone()),
        );
        record.insert(
            "metadata_json".to_string(),
            LogicalValue::Json(
                serde_json::from_str(&metadata_json)
                    .unwrap_or_else(|_| serde_json::Value::Object(Default::default())),
            ),
        );
        record.insert(
            "token_scopes_json".to_string(),
            LogicalValue::Json(serde_json::json!(token_scopes)),
        );
        self.mutate_authz_with_revision(
            &tenant_id,
            &req.project_id,
            authz_entity_pb::AuthzChangeType::Role,
            "role-created",
            &created_by.to_string(),
            vec![NativeEntityTransactionOp::Write(LogicalWrite {
                message_type: "udb.core.authz.entity.v1.Role".to_string(),
                records: vec![record],
                conflict: ConflictStrategy::Error,
                return_fields: Vec::new(),
            })],
        )
        .await
        .map_err(|err| crate::runtime::executor_utils::prefix_status("create role failed", err))?;
        self.emit_event(
            AuthEvent::new(
                topics::ROLE_CREATED,
                role_id.clone(),
                tenant_id.clone(),
                serde_json::json!({
                    "role_id": role_id.clone(),
                    "role_code": req.role_code.clone(),
                    "tenant_id": tenant_id.clone(),
                    "project_id": req.project_id.clone(),
                    "created_by": req.created_by.clone(),
                    "token_scopes": token_scopes.clone(),
                }),
            )
            .with_correlation(format!("role_create:{role_id}"))
            .with_compliance(events::ComplianceEnvelope {
                actor: if req.created_by.trim().is_empty() {
                    created_by.to_string()
                } else {
                    req.created_by.clone()
                },
                actor_project: req.project_id.clone(),
                target_resource: format!("role:{role_id}"),
                operation: "role_create".to_string(),
                outcome: "success".to_string(),
                reason_code: "role_created".to_string(),
                ..events::ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authz_pb::CreateRoleResponse {
            role: Some(authz_entity_pb::Role {
                role_id,
                name: req.name,
                description: req.description,
                is_system: false,
                is_active: true,
                created_by: req.created_by,
                created_at: None,
                updated_at: None,
                deleted_at: None,
                tenant_id,
                deleted_by: String::new(),
                role_code: req.role_code,
                domain: req.domain,
                project_id: req.project_id,
                scope_type: req.scope_type,
                access_surface: req.access_surface,
                metadata_json,
                token_scopes_json: serde_json::json!(token_scopes).to_string(),
            }),
        }))
    }
    async fn assign_role(
        &self,
        request: Request<authz_pb::AssignRoleRequest>,
    ) -> Result<Response<authz_pb::AssignRoleResponse>, Status> {
        governance::guard_governed_role_mutation("AssignRole")?;
        let req = request.into_inner();
        // The tenant boundary is an authorization decision, so it is settled
        // BEFORE any field validation: a caller aiming at another tenant is
        // refused, not coached on which field is malformed.
        enforce_authz_body_scope(
            &tenant_from_domain(&req.tenant_id, &req.domain),
            &req.project_id,
        )?;
        // K7 principal-kind parity: a binding identifies a principal by either a
        // UUID user_id (USER compat) or a non-UUID principal_id for service
        // accounts / workloads / groups / external subjects. The `user_roles`
        // table keys on a UUID column, so non-UUID principals are mapped to a
        // STABLE UUID derived from their canonical principal id (deterministic,
        // so the same principal always resolves to the same row). Groups may be
        // bound only through an explicit principal_id (IdP/SCIM mapping policy).
        use authz_entity_pb::PrincipalKind;
        let principal_kind = PrincipalKind::try_from(req.principal_kind).map_err(|_| {
            authz_invalid_fields(
                "principal_kind must be a declared PrincipalKind value",
                [("principal_kind", "must be a declared PrincipalKind value")],
            )
        })?;
        let principal_ref = if !req.principal_id.trim().is_empty() {
            req.principal_id.clone()
        } else {
            req.user_id.clone()
        };
        if principal_ref.trim().is_empty() || req.role_id.trim().is_empty() {
            return Err(authz_invalid_fields(
                "user_id (or principal_id) and role_id are required",
                [
                    (
                        "user_id",
                        "must include user_id or principal_id for the role binding",
                    ),
                    (
                        "principal_id",
                        "must include user_id or principal_id for the role binding",
                    ),
                    ("role_id", "must be a non-empty role id"),
                ],
            ));
        }
        if matches!(principal_kind, PrincipalKind::Group) && req.principal_id.trim().is_empty() {
            return Err(authz_required_field(
                "group role bindings require an explicit principal_id (IdP/SCIM group mapping)",
                "principal_id",
                "must be explicit for group role bindings",
            ));
        }
        // Bind `assigned_by` to the authenticated caller on the served path (same
        // shape as create_role.created_by): derive from the claim subject when the
        // body omits it; forge-guard a supplied value that disagrees with the
        // caller's claim-derived UUID unless the caller is a cross-tenant admin.
        let assigned_by_uuid = if crate::runtime::service::method_security::claim_context_present()
        {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            let claim_id = stable_uuid_from_subject(&ctx.subject);
            if req.assigned_by.trim().is_empty() {
                claim_id
            } else {
                let supplied = parse_uuid_field("assigned_by", &req.assigned_by)?;
                if supplied != claim_id && !ctx.is_cross_tenant_admin() {
                    return Err(assigned_by_caller_mismatch_status());
                }
                supplied
            }
        } else {
            if req.assigned_by.trim().is_empty() {
                return Err(authz_required_field(
                    "assigned_by is required",
                    "assigned_by",
                    "must be a non-empty assigner id",
                ));
            }
            parse_uuid_field("assigned_by", &req.assigned_by)?
        };
        // USER with a UUID keeps its UUID; every other kind (and non-UUID users)
        // gets a stable derived UUID so service/workload/group/external principals
        // are first-class without forcing them through a real user_id.
        let user_id = match principal_kind {
            PrincipalKind::User | PrincipalKind::Unspecified => {
                Uuid::parse_str(principal_ref.trim())
                    .unwrap_or_else(|_| stable_uuid_from_subject(principal_ref.trim()))
            }
            _ => stable_uuid_from_subject(principal_ref.trim()),
        };
        let role_id = parse_uuid_field("role_id", &req.role_id)?;
        let assigned_by = assigned_by_uuid;
        let expires_at_unix = timestamp_unix_field("expires_at", req.expires_at.clone())?;
        let tenant_id = tenant_from_domain(&req.tenant_id, &req.domain);
        if tenant_id.trim().is_empty() {
            return Err(authz_invalid_fields(
                "tenant_id or domain is required",
                [
                    (
                        "tenant_id",
                        "must include tenant_id or a tenant/project/resource domain",
                    ),
                    (
                        "domain",
                        "must include tenant_id or a tenant/project/resource domain",
                    ),
                ],
            ));
        }
        self.enforce_role_authority_mutation(role_id, "assign_role")
            .await?;

        // Non-USER principals (service account / workload / group / external)
        // bind via a grouping tuple keyed on the LITERAL principal id so the
        // snapshot loader exposes the real subject string (a derived UUID in
        // user_roles would never match at decision time). USER (UUID) keeps the
        // user_roles path for backward compatibility.
        let is_literal_principal = matches!(
            principal_kind,
            PrincipalKind::ServiceAccount
                | PrincipalKind::Workload
                | PrincipalKind::Group
                | PrincipalKind::ExternalSubject
        ) || (matches!(
            principal_kind,
            PrincipalKind::Unspecified | PrincipalKind::User
        ) && Uuid::parse_str(principal_ref.trim()).is_err());
        if is_literal_principal {
            let role_code = self
                .role_code_for(role_id, &req.domain)
                .await?
                .unwrap_or_else(|| req.role_id.clone());
            let condition = serde_json::json!({
                "source": "assign_role",
                "principal_kind": req.principal_kind,
                "expires_at_unix": expires_at_unix.unwrap_or(0),
            })
            .to_string();
            // P6.10 Wave 4: typed grouping-tuple upsert on the composite unique
            // (tuple_kind,subject,domain,object,action,effect); only condition+tenant_id
            // update on conflict. domain and tenant_id both = tenant_id (raw `$3` reuse);
            // object/effect are insert literals ''.
            let _runtime = self.runtime.as_ref().ok_or_else(|| {
                authz_capability_status(
                    "tuple_persistence",
                    "runtime_native_entity_dispatch",
                    "native authz requires runtime-backed tuple persistence",
                )
            })?;
            let mut record = LogicalRecord::new();
            record.insert(
                "tuple_kind".to_string(),
                LogicalValue::String("grouping".to_string()),
            );
            record.insert(
                "subject".to_string(),
                LogicalValue::String(principal_ref.trim().to_string()),
            );
            record.insert(
                "domain".to_string(),
                LogicalValue::String(tenant_id.clone()),
            );
            record.insert("object".to_string(), LogicalValue::String(String::new()));
            record.insert(
                "action".to_string(),
                LogicalValue::String(role_code.clone()),
            );
            record.insert("effect".to_string(), LogicalValue::String(String::new()));
            record.insert(
                "condition".to_string(),
                LogicalValue::String(condition.clone()),
            );
            record.insert(
                "tenant_id".to_string(),
                LogicalValue::String(tenant_id.clone()),
            );
            record.insert(
                "project_id".to_string(),
                LogicalValue::String(req.project_id.clone()),
            );
            self.mutate_authz_with_revision(
                &tenant_id,
                &req.project_id,
                authz_entity_pb::AuthzChangeType::RoleAssignment,
                "role-assignment",
                &assigned_by.to_string(),
                vec![NativeEntityTransactionOp::Write(LogicalWrite {
                    message_type: "udb.core.authz.entity.v1.PolicyTuple".to_string(),
                    records: vec![record],
                    conflict: ConflictStrategy::update_on(
                        vec!["condition".to_string(), "tenant_id".to_string()],
                        vec![
                            "tuple_kind".to_string(),
                            "subject".to_string(),
                            "domain".to_string(),
                            "object".to_string(),
                            "action".to_string(),
                            "effect".to_string(),
                        ],
                    ),
                    return_fields: Vec::new(),
                })],
            )
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::prefix_status("assign role (principal) failed", err)
            })?;
            self.emit_event(
                AuthEvent::new(
                    topics::ROLE_ASSIGNED,
                    principal_ref.clone(),
                    tenant_id.clone(),
                    serde_json::json!({
                        "principal_id": principal_ref.clone(),
                        "principal_kind": req.principal_kind,
                        "role_id": req.role_id.clone(),
                        "role_code": role_code.clone(),
                        "tenant_id": tenant_id.clone(),
                        "domain": req.domain.clone(),
                        "assigned_by": req.assigned_by.clone(),
                    }),
                )
                .with_correlation(format!("role_assign:{principal_ref}:{}", req.role_id))
                .with_compliance(events::ComplianceEnvelope {
                    actor: if req.assigned_by.trim().is_empty() {
                        principal_ref.clone()
                    } else {
                        req.assigned_by.clone()
                    },
                    actor_project: req.project_id.clone(),
                    target_resource: principal_ref.clone(),
                    operation: "role_assign".to_string(),
                    outcome: "success".to_string(),
                    reason_code: "role_assigned".to_string(),
                    ..events::ComplianceEnvelope::default()
                }),
            )
            .await;
            return Ok(Response::new(authz_pb::AssignRoleResponse {
                user_role: Some(authz_entity_pb::UserRole {
                    user_role_id: stable_uuid_from_subject(&format!(
                        "{principal_ref}:{}:{}",
                        req.role_id, req.domain
                    ))
                    .to_string(),
                    user_id: principal_ref,
                    role_id: req.role_id,
                    domain: req.domain,
                    assigned_by: req.assigned_by.clone(),
                    assigned_at: None,
                    expires_at: req.expires_at,
                    created_at: None,
                    updated_at: None,
                    created_by: req.assigned_by,
                    tenant_id,
                }),
            }));
        }

        let new_user_role_id = Uuid::new_v4().to_string();
        // P6.10 Wave 4: typed UserRole upsert on the composite unique
        // (user_id,role_id,domain) + RETURNING user_role_id (existing on conflict,
        // new on insert). The raw `CASE WHEN $8 <= 0 THEN NULL ELSE to_timestamp($8)`
        // expiry is computed here as a typed Timestamp (NULL when absent/non-positive).
        // `created_by` binds req.assigned_by verbatim (parity with the raw `$7`).
        let expires_value = match expires_at_unix {
            Some(seconds) if seconds > 0 => chrono::DateTime::from_timestamp(seconds, 0)
                .map(LogicalValue::Timestamp)
                .unwrap_or(LogicalValue::Null),
            _ => LogicalValue::Null,
        };
        let _runtime = self.runtime.as_ref().ok_or_else(|| {
            authz_capability_status(
                "user_role_persistence",
                "runtime_native_entity_dispatch",
                "native authz requires runtime-backed user-role persistence",
            )
        })?;
        let mut record = LogicalRecord::new();
        record.insert(
            "user_role_id".to_string(),
            LogicalValue::String(new_user_role_id.clone()),
        );
        record.insert(
            "user_id".to_string(),
            LogicalValue::String(user_id.to_string()),
        );
        record.insert(
            "role_id".to_string(),
            LogicalValue::String(role_id.to_string()),
        );
        record.insert(
            "domain".to_string(),
            LogicalValue::String(req.domain.clone()),
        );
        record.insert(
            "assigned_by".to_string(),
            LogicalValue::String(assigned_by.to_string()),
        );
        record.insert(
            "tenant_id".to_string(),
            LogicalValue::String(tenant_id.clone()),
        );
        record.insert(
            "created_by".to_string(),
            LogicalValue::String(req.assigned_by.clone()),
        );
        record.insert("expires_at".to_string(), expires_value);
        let (_, _, results) = self
            .mutate_authz_with_revision(
                &tenant_id,
                &req.project_id,
                authz_entity_pb::AuthzChangeType::RoleAssignment,
                "role-assignment",
                &assigned_by.to_string(),
                vec![NativeEntityTransactionOp::Write(LogicalWrite {
                    message_type: "udb.core.authz.entity.v1.UserRole".to_string(),
                    records: vec![record],
                    conflict: ConflictStrategy::update_on(
                        vec![
                            "assigned_by".to_string(),
                            "tenant_id".to_string(),
                            "created_by".to_string(),
                            "expires_at".to_string(),
                        ],
                        vec![
                            "user_id".to_string(),
                            "role_id".to_string(),
                            "domain".to_string(),
                        ],
                    ),
                    return_fields: vec!["user_role_id".to_string()],
                })],
            )
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::prefix_status("assign role failed", err)
            })?;
        let returned = &results
            .first()
            .ok_or_else(|| {
                authz_internal_status("assign_role", "assignment receipt is unavailable")
            })?
            .rows;
        let user_role_id = returned
            .first()
            .and_then(|r| r.get("user_role_id"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or(new_user_role_id);
        self.emit_event(
            AuthEvent::new(
                topics::ROLE_ASSIGNED,
                req.user_id.clone(),
                tenant_id.clone(),
                serde_json::json!({
                    "user_role_id": user_role_id.clone(),
                    "user_id": req.user_id.clone(),
                    "role_id": req.role_id.clone(),
                    "tenant_id": tenant_id.clone(),
                    "domain": req.domain.clone(),
                    "assigned_by": req.assigned_by.clone(),
                }),
            )
            .with_correlation(format!("role_assign:{}:{}", req.user_id, req.role_id))
            .with_compliance(events::ComplianceEnvelope {
                actor: if req.assigned_by.trim().is_empty() {
                    req.user_id.clone()
                } else {
                    req.assigned_by.clone()
                },
                actor_project: req.project_id.clone(),
                target_resource: req.user_id.clone(),
                operation: "role_assign".to_string(),
                outcome: "success".to_string(),
                reason_code: "role_assigned".to_string(),
                ..events::ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authz_pb::AssignRoleResponse {
            user_role: Some(authz_entity_pb::UserRole {
                user_role_id,
                user_id: req.user_id,
                role_id: req.role_id,
                domain: req.domain,
                assigned_by: req.assigned_by.clone(),
                assigned_at: None,
                expires_at: req.expires_at,
                created_at: None,
                updated_at: None,
                created_by: req.assigned_by,
                tenant_id,
            }),
        }))
    }
    async fn create_policy_rule(
        &self,
        request: Request<authz_pb::CreatePolicyRuleRequest>,
    ) -> Result<Response<authz_pb::CreatePolicyRuleResponse>, Status> {
        // K2.2: governed mode disables direct active mutation (use the draft flow).
        if governance::governed_mode_enabled() {
            return Err(governed_direct_mutation_status(
                "CreatePolicyRule",
                "create_policy_rule_disabled",
            ));
        }
        let req = request.into_inner();
        // The tenant boundary is an authorization decision, so it is settled
        // BEFORE any field validation: a caller aiming at another tenant is
        // refused, not coached on which field is malformed.
        enforce_authz_body_scope(
            &tenant_from_domain(&req.tenant_id, &req.domain),
            &req.project_id,
        )?;
        // The tenant the rule is STORED under: `tenant:<uuid>` is normalized to
        // the bare id the snapshot loader and the caller's claim both carry.
        let stored_tenant = normalized_policy_tenant(&req.tenant_id, &req.domain);
        // The `domain` column is normalized the same way (B7), so the stored row
        // and the readback agree with the tenant the rule is enforced under.
        let stored_domain = normalized_policy_domain(&req.domain, &stored_tenant);
        if !req.domain.trim().is_empty() || !req.tenant_id.trim().is_empty() {
            check_policy_tenant_boundary(
                authz_record_tenant_scope().as_deref(),
                &stored_tenant,
                "create_policy_rule",
            )?;
        }
        if req.subject.trim().is_empty() {
            return Err(authz_required_field(
                "subject is required",
                "subject",
                "must be a non-empty policy subject",
            ));
        }
        if req.domain.trim().is_empty() {
            return Err(authz_required_field(
                "domain is required",
                "domain",
                "must be a non-empty policy domain",
            ));
        }
        if req.object.trim().is_empty() {
            return Err(authz_required_field(
                "object is required",
                "object",
                "must be a non-empty policy object",
            ));
        }
        if req.action.trim().is_empty() {
            return Err(authz_required_field(
                "action is required",
                "action",
                "must be a non-empty policy action",
            ));
        }
        // Bind `created_by` to the authenticated caller on the served path (same
        // shape as create_role.created_by): derive from the claim subject when the
        // body omits it; forge-guard a supplied mismatch unless cross-tenant admin.
        let created_by = if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            let claim_id = stable_uuid_from_subject(&ctx.subject);
            if req.created_by.trim().is_empty() {
                claim_id
            } else {
                let supplied = parse_uuid_field("created_by", &req.created_by)?;
                if supplied != claim_id && !ctx.is_cross_tenant_admin() {
                    return Err(created_by_caller_mismatch_status("create_policy_rule"));
                }
                supplied
            }
        } else {
            if req.created_by.trim().is_empty() {
                return Err(authz_required_field(
                    "created_by is required",
                    "created_by",
                    "must be a non-empty creator id",
                ));
            }
            parse_uuid_field("created_by", &req.created_by)?
        };
        let effect = entity_effect_to_runtime(req.effect)?;
        let policy = AuthzPolicy {
            id: Uuid::new_v4().to_string(),
            priority: 0,
            enabled: true,
            effect,
            tenant: stored_tenant,
            project: req.project_id.clone(),
            subject: req.subject.clone(),
            role: String::new(),
            action: req.action.clone(),
            resource: req.object.clone(),
            purpose: String::new(),
            relationship: String::new(),
            conditions: req.attributes.into_iter().collect(),
            required_scopes: Vec::new(),
        };
        let policy_rule = policy_to_rule_pb(&policy);
        if self.pg_pool.is_some() {
            let _runtime = self.runtime.as_ref().ok_or_else(|| {
                authz_capability_status(
                    "policy_persistence",
                    "runtime_native_entity_dispatch",
                    "native authz requires runtime-backed policy persistence",
                )
            })?;
            let attributes = serde_json::to_value(&policy.conditions).map_err(|err| {
                authz_internal_status(
                    "encode_policy_conditions",
                    format!("encode policy conditions failed: {err}"),
                )
            })?;
            // P6.10 Wave 1: typed native insert (was raw INSERT). `is_active=TRUE`
            // literal preserved; `created_by` is a validated UUID; `attributes_json`
            // binds as JSONB via `LogicalValue::Json`. Column→value parity is exact:
            // domain=normalized req.domain, object=policy.resource, tenant_id=policy.tenant.
            let mut record = LogicalRecord::new();
            record.insert(
                "policy_id".to_string(),
                LogicalValue::String(policy.id.clone()),
            );
            record.insert(
                "subject".to_string(),
                LogicalValue::String(policy.subject.clone()),
            );
            record.insert(
                "domain".to_string(),
                LogicalValue::String(stored_domain.clone()),
            );
            record.insert(
                "object".to_string(),
                LogicalValue::String(policy.resource.clone()),
            );
            record.insert(
                "action".to_string(),
                LogicalValue::String(policy.action.clone()),
            );
            record.insert(
                "effect".to_string(),
                LogicalValue::String(effect_to_db(policy.effect).to_string()),
            );
            record.insert(
                "condition".to_string(),
                LogicalValue::String(req.condition.clone()),
            );
            record.insert(
                "description".to_string(),
                LogicalValue::String(req.description.clone()),
            );
            record.insert("is_active".to_string(), LogicalValue::Bool(true));
            record.insert(
                "created_by".to_string(),
                LogicalValue::String(created_by.to_string()),
            );
            record.insert(
                "tenant_id".to_string(),
                LogicalValue::String(policy.tenant.clone()),
            );
            record.insert(
                "project_id".to_string(),
                LogicalValue::String(policy.project.clone()),
            );
            record.insert(
                "resource_type".to_string(),
                LogicalValue::String(req.resource_type.clone()),
            );
            record.insert(
                "attributes_json".to_string(),
                LogicalValue::Json(attributes),
            );
            let (_, _, results) = self
                .mutate_authz_with_revision(
                    &policy.tenant,
                    &policy.project,
                    authz_entity_pb::AuthzChangeType::Policy,
                    "policy-created",
                    &created_by.to_string(),
                    vec![NativeEntityTransactionOp::Write(LogicalWrite {
                        message_type: "udb.core.authz.entity.v1.PolicyRule".to_string(),
                        records: vec![record],
                        conflict: ConflictStrategy::Error,
                        return_fields: vec!["policy_id".to_string()],
                    })],
                )
                .await
                .map_err(|err| {
                    crate::runtime::executor_utils::prefix_status("create policy rule failed", err)
                })?;
            let returned = &results
                .first()
                .ok_or_else(|| {
                    authz_internal_status("create_policy_rule", "policy receipt is unavailable")
                })?
                .rows;
            let created_policy_id = returned
                .first()
                .and_then(|r| r.get("policy_id"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    authz_internal_status(
                        "create_policy_rule",
                        "create policy rule returned no persisted id",
                    )
                })?
                .to_string();
            if created_policy_id != policy.id {
                return Err(authz_internal_status(
                    "create_policy_rule",
                    "create policy rule returned mismatched policy_id",
                ));
            }
        } else {
            self.require_snapshot_fallback()?;
        }
        Ok(Response::new(authz_pb::CreatePolicyRuleResponse {
            policy: Some(authz_entity_pb::PolicyRule {
                domain: stored_domain,
                description: req.description,
                created_by: req.created_by,
                resource_type: req.resource_type,
                condition: req.condition,
                ..policy_rule
            }),
        }))
    }
    async fn list_user_permissions(
        &self,
        request: Request<authz_pb::ListUserPermissionsRequest>,
    ) -> Result<Response<authz_pb::ListUserPermissionsResponse>, Status> {
        let req = request.into_inner();
        if req.user_id.trim().is_empty() {
            return Err(authz_required_field(
                "user_id is required",
                "user_id",
                "must be a non-empty user id",
            ));
        }
        let snap = self.current_snapshot().await?;
        let mut roles = Vec::new();
        for binding in &snap.role_bindings {
            if binding.subject == req.user_id
                && caller_sees_tenant_record(&binding.tenant)
                && (req.domain.trim().is_empty()
                    || binding.tenant == req.domain
                    || binding.project == req.domain)
                && !roles.contains(&binding.role)
            {
                roles.push(binding.role.clone());
            }
        }
        let mut permissions = Vec::new();
        for policy in &snap.policies {
            if !policy.enabled
                || policy.effect != Effect::Allow
                || !caller_sees_tenant_record(&policy.tenant)
            {
                continue;
            }
            let domain_matches = req.domain.trim().is_empty()
                || policy.tenant == req.domain
                || policy.project == req.domain;
            let subject_matches =
                policy.subject.is_empty() || policy.subject == "*" || policy.subject == req.user_id;
            let role_matches =
                !policy.role.trim().is_empty() && roles.iter().any(|r| r == &policy.role);
            if domain_matches && (subject_matches || role_matches) {
                permissions.push(authz_pb::EffectivePermission {
                    object: policy.resource.clone(),
                    action: policy.action.clone(),
                    via_role: if role_matches {
                        policy.role.clone()
                    } else {
                        String::new()
                    },
                    resource_type: String::new(),
                    domain: if policy.tenant.trim().is_empty() {
                        policy.project.clone()
                    } else {
                        policy.tenant.clone()
                    },
                });
            }
        }
        let page_window = native_offset_page_window(1, req.page_size, &req.page_token, 50);
        let total = permissions.len() as i64;
        let permissions = permissions
            .into_iter()
            .skip(page_window.offset)
            .take(page_window.limit)
            .collect();
        Ok(Response::new(authz_pb::ListUserPermissionsResponse {
            permissions,
            next_page_token: native_next_page_token_for_total(
                page_window.offset,
                page_window.limit,
                total,
            ),
        }))
    }
    async fn list_access_decision_audits(
        &self,
        request: Request<authz_pb::ListAccessDecisionAuditsRequest>,
    ) -> Result<Response<authz_pb::ListAccessDecisionAuditsResponse>, Status> {
        self.list_access_decision_audits_impl(request).await
    }
    async fn revoke_role(
        &self,
        request: Request<authz_pb::RevokeRoleRequest>,
    ) -> Result<Response<authz_pb::RevokeRoleResponse>, Status> {
        governance::guard_governed_role_mutation("RevokeRole")?;
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        if req.user_role_id.trim().is_empty() {
            return Err(authz_required_field(
                "user_role_id is required",
                "user_role_id",
                "must be a non-empty user-role assignment id",
            ));
        }
        let user_role_id = parse_uuid_field("user_role_id", &req.user_role_id)?;
        // Use the same claim-derived UUID and impersonation guard as assignment.
        // The affected user is read from the assignment, independently of the actor.
        let revoked_by = if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            let claim_id = stable_uuid_from_subject(&ctx.subject);
            if req.revoked_by.trim().is_empty() {
                claim_id.to_string()
            } else {
                let supplied = parse_uuid_field("revoked_by", &req.revoked_by)?;
                if supplied != claim_id && !ctx.is_cross_tenant_admin() {
                    return Err(authz_attribution_policy_status(
                        "revoke_role",
                        "revoked_by_caller_mismatch",
                        "revoked_by must match the authenticated caller",
                    ));
                }
                supplied.to_string()
            }
        } else {
            req.revoked_by.clone()
        };
        let context = authz_tenant_mutation_context(&metadata, "revoke_role")?;
        let _runtime = self.runtime.as_ref().ok_or_else(|| {
            authz_capability_status(
                "user_role_persistence",
                "runtime_native_entity_dispatch",
                "native authz requires runtime-backed user-role persistence",
            )
        })?;
        // Return the persisted tenant and target user, and keep both in the delete
        // guard. UserRole has no project column; its revision remains tenant-wide.
        // A user_role_id is globally unique, so an id alone addresses any tenant's
        // assignment. Confine the delete to the caller's verified tenant; a
        // cross-tenant admin and the claim-less loopback path stay unconstrained.
        let mut filter = LogicalFilter::Comparison {
            field: "user_role_id".to_string(),
            op: ComparisonOp::Eq,
            value: LogicalValue::String(user_role_id.to_string()),
        };
        if let Some(scope) = authz_record_tenant_scope() {
            filter = LogicalFilter::And(vec![
                filter,
                LogicalFilter::Comparison {
                    field: "tenant_id".to_string(),
                    op: ComparisonOp::Eq,
                    value: LogicalValue::String(scope),
                },
            ]);
        }
        let record_tenant = self
            .authz_record_tenant(
                &context.tenant_id,
                "udb.core.authz.entity.v1.UserRole",
                "user_role_id",
                user_role_id,
            )
            .await?;
        let Some(scope_row) = self
            .read_authz_mutation_row(
                &record_tenant,
                "udb.core.authz.entity.v1.UserRole",
                filter.clone(),
                &["tenant_id", "user_id"],
            )
            .await?
        else {
            return Ok(Response::new(authz_pb::RevokeRoleResponse {
                revoked: false,
            }));
        };
        let tenant = authz_native_text(&scope_row, "tenant_id")?;
        let user_id = authz_native_text(&scope_row, "user_id")?;
        let scope_filter = authz_native_scope_filter(&scope_row, &["tenant_id", "user_id"])?;
        let op = LogicalDelete {
            message_type: "udb.core.authz.entity.v1.UserRole".to_string(),
            filter: LogicalFilter::And(vec![filter, scope_filter]),
            return_fields: vec!["tenant_id".to_string(), "user_id".to_string()],
        };
        let outcome = self
            .mutate_authz_with_revision(
                &tenant,
                "",
                authz_entity_pb::AuthzChangeType::RoleAssignment,
                "role-revoked",
                &revoked_by,
                vec![NativeEntityTransactionOp::DeleteRequired(op)],
            )
            .await;
        let results = match outcome {
            Ok((_, _, results)) => results,
            Err(err)
                if crate::runtime::error_reasons::reason_of(&err).as_deref()
                    == Some(crate::runtime::error_reasons::NO_ROWS_AFFECTED.code) =>
            {
                return Ok(Response::new(authz_pb::RevokeRoleResponse {
                    revoked: false,
                }));
            }
            Err(err) => {
                return Err(crate::runtime::executor_utils::prefix_status(
                    "revoke role failed",
                    err,
                ));
            }
        };
        let deleted_rows = &results
            .first()
            .ok_or_else(|| {
                authz_internal_status("revoke_role", "revocation receipt is unavailable")
            })?
            .rows;
        let revoked = !deleted_rows.is_empty();
        if revoked {
            self.emit_event(
                AuthEvent::new(
                    topics::ROLE_REVOKED,
                    user_id.clone(),
                    tenant.clone(),
                    serde_json::json!({
                        "user_role_id": req.user_role_id.clone(),
                        "user_id": user_id.clone(),
                        "reason": req.reason.clone(),
                        "revoked_by": revoked_by.clone(),
                    }),
                )
                .with_correlation(format!("role_revoke:{}", req.user_role_id))
                .with_compliance(events::ComplianceEnvelope {
                    actor: revoked_by.clone(),
                    target_resource: user_id.clone(),
                    operation: "role_revoke".to_string(),
                    outcome: "success".to_string(),
                    reason_code: if req.reason.trim().is_empty() {
                        "role_revoked".to_string()
                    } else {
                        req.reason.clone()
                    },
                    ..events::ComplianceEnvelope::default()
                }),
            )
            .await;
        }
        Ok(Response::new(authz_pb::RevokeRoleResponse { revoked }))
    }
    async fn list_user_roles(
        &self,
        request: Request<authz_pb::ListUserRolesRequest>,
    ) -> Result<Response<authz_pb::ListUserRolesResponse>, Status> {
        let req = request.into_inner();
        if req.user_id.trim().is_empty() {
            return Err(authz_required_field(
                "user_id is required",
                "user_id",
                "must be a non-empty user id",
            ));
        }
        let user_id = parse_uuid_field("user_id", &req.user_id)?;
        let pool = self.require_pool()?;
        let user_role_model = self.user_roles_model();
        let rel = user_role_model.relation.clone();
        let projection = user_role_select_projection(&user_role_model);
        let rows = sqlx::query(&format!(
            "SELECT {projection} \
             FROM {rel} \
             WHERE {user_id} = $1::UUID \
               AND ($2 = '' OR {domain_col} = $2) \
               AND (NOT $3 OR {expires_at} IS NULL OR {expires_at} > NOW()) \
               AND ($4::TEXT IS NULL OR ($4 <> '' AND {tenant_id} IN ($4, '*')))",
            user_id = user_role_model.q("user_id"),
            domain_col = user_role_model.q("domain"),
            expires_at = user_role_model.q("expires_at"),
            tenant_id = user_role_model.q("tenant_id"),
        ))
        .bind(user_id)
        .bind(&req.domain)
        .bind(req.active_only)
        // A user id is globally unique, so an id alone reached the bindings of
        // any tenant. `*` bindings apply in every tenant and stay visible.
        .bind(authz_record_tenant_scope())
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("list_user_roles", &err)
        })?;
        let mut user_roles = Vec::with_capacity(rows.len());
        for row in &rows {
            user_roles.push(user_role_from_row(row)?);
        }
        let page_window = native_offset_page_window(1, req.page_size, &req.page_token, 50);
        let total = user_roles.len() as i64;
        let user_roles = user_roles
            .into_iter()
            .skip(page_window.offset)
            .take(page_window.limit)
            .collect();
        Ok(Response::new(authz_pb::ListUserRolesResponse {
            user_roles,
            next_page_token: native_next_page_token_for_total(
                page_window.offset,
                page_window.limit,
                total,
            ),
        }))
    }
    async fn get_role(
        &self,
        request: Request<authz_pb::GetRoleRequest>,
    ) -> Result<Response<authz_pb::GetRoleResponse>, Status> {
        let req = request.into_inner();
        if req.role_id.trim().is_empty() && req.role_code.trim().is_empty() {
            return Err(authz_invalid_fields(
                "role_id or role_code is required",
                [
                    ("role_id", "must include role_id or role_code"),
                    ("role_code", "must include role_id or role_code"),
                ],
            ));
        }
        let role_id_filter = if req.role_id.trim().is_empty() {
            None
        } else {
            Some(parse_uuid_field("role_id", &req.role_id)?)
        };
        let pool = self.require_pool()?;
        let role_model = self.roles_model();
        let rel = role_model.relation.clone();
        let projection = role_select_projection(&role_model);
        let row = sqlx::query(&format!(
            "SELECT {projection} \
             FROM {rel} \
             WHERE {deleted_at} IS NULL \
               AND (($1::UUID IS NOT NULL AND {role_id} = $1) OR ($1::UUID IS NULL AND {role_code} = $2)) \
               AND ($3 = '' OR {domain_col} = $3) \
               AND ($4::TEXT IS NULL OR {tenant_id} = $4) \
             LIMIT 1",
            role_id = role_model.q("role_id"),
            role_code = role_model.q("role_code"),
            domain_col = role_model.q("domain"),
            deleted_at = role_model.q("deleted_at"),
            tenant_id = role_model.q("tenant_id"),
        ))
        .bind(role_id_filter)
        .bind(&req.role_code)
        .bind(&req.domain)
        // `domain` is caller-supplied and OPTIONAL, so omitting it exposed every
        // role the service pool can see. Confine the read to the verified tenant.
        .bind(authz_record_tenant_scope())
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("get_role", &err)
        })?;
        match row {
            Some(row) => Ok(Response::new(authz_pb::GetRoleResponse {
                role: Some(role_from_row(&row)?),
            })),
            None => Err(authz_not_found_status(
                "get_role",
                "role_not_found",
                "role not found",
            )),
        }
    }
    async fn list_roles(
        &self,
        request: Request<authz_pb::ListRolesRequest>,
    ) -> Result<Response<authz_pb::ListRolesResponse>, Status> {
        let req = request.into_inner();
        let pool = self.require_pool()?;
        let role_model = self.roles_model();
        let rel = role_model.relation.clone();
        let projection = role_select_projection(&role_model);
        let rows = sqlx::query(&format!(
            "SELECT {projection} \
             FROM {rel} \
             WHERE {deleted_at} IS NULL \
               AND ($1 = '' OR {domain_col} = $1) \
               AND (NOT $2 OR {is_active} = TRUE) \
               AND ($3::TEXT IS NULL OR {tenant_id} = $3) \
             ORDER BY {name} ASC",
            domain_col = role_model.q("domain"),
            is_active = role_model.q("is_active"),
            name = role_model.q("name"),
            deleted_at = role_model.q("deleted_at"),
            tenant_id = role_model.q("tenant_id"),
        ))
        .bind(&req.domain)
        .bind(req.active_only)
        // Without this, omitting the optional `domain` listed every role the
        // service pool can see, across every tenant.
        .bind(authz_record_tenant_scope())
        .fetch_all(pool)
        .await
        .map_err(|err| crate::runtime::executor_utils::sqlx_error_to_status("list_roles", &err))?;
        let mut all = Vec::with_capacity(rows.len());
        for row in &rows {
            all.push(role_from_row(row)?);
        }
        let page = req.page.as_ref();
        let page_number = page.map(|p| p.page).filter(|p| *p > 0).unwrap_or(1) as usize;
        let page_size = page
            .map(|p| p.page_size)
            .filter(|s| *s > 0)
            .unwrap_or(all.len().max(1) as i32) as usize;
        let start = page_number.saturating_sub(1).saturating_mul(page_size);
        let total = all.len();
        let roles = all.into_iter().skip(start).take(page_size).collect();
        Ok(Response::new(authz_pb::ListRolesResponse {
            page: Some(page_response(total, page)),
            roles,
        }))
    }
    async fn batch_check_permissions(
        &self,
        request: Request<authz_pb::BatchCheckPermissionsRequest>,
    ) -> Result<Response<authz_pb::BatchCheckPermissionsResponse>, Status> {
        let req = request.into_inner();
        if req.user_id.trim().is_empty() {
            return Err(authz_required_field(
                "user_id is required",
                "user_id",
                "must be a non-empty user id",
            ));
        }
        let attributes: BTreeMap<String, String> = req
            .context
            .map(|ctx| ctx.attributes.into_iter().collect())
            .unwrap_or_default();
        let mut principal = Principal {
            principal_id: req.user_id.clone(),
            subject: req.user_id.clone(),
            user_id: req.user_id.clone(),
            tenant_id: req.domain.clone(),
            ..Default::default()
        };
        // Same claim binding as CheckAccess: a non-admin caller may only ask
        // about itself, in its own tenant, with roles from the binding snapshot —
        // or, as a service account holding `udb:authz:check-access-for`, about a
        // person of its own tenant (the same delegation as CheckAccess).
        let mut delegated = None;
        if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            if !ctx.is_cross_tenant_admin() {
                match delegation::delegated_check_subject(&ctx, &req.user_id)? {
                    Some(subject) => {
                        principal = delegation::delegated_principal(&subject, &ctx);
                        delegated = Some(delegation::DelegatedEvaluation::from_claim(&ctx));
                    }
                    None => principal = bind_principal_to_claim(ctx.to_principal()),
                }
            }
        }
        // Tier-0 #1: acquire ONE per-tenant fair-admission permit for the whole
        // batch (bounded cost) — not per-check — keyed by the resolved tenant.
        // Held across all checks in the batch (same backpressure on exhaustion).
        let _admit = self.admit(&principal.tenant_id).await?;
        if delegated.is_some() {
            self.resolve_delegated_subject(&principal.tenant_id, &principal.subject)
                .await?;
        }
        let snap = self.current_snapshot().await?;
        let audit_ctx = AuditContext::from_attributes(&attributes, "");
        let mut results = std::collections::HashMap::new();
        for check in req.checks {
            let mut resource = ResourceRef {
                resource_name: check.object.clone(),
                message_type: check.object.clone(),
                ..Default::default()
            };
            enrich_resource(&mut resource);
            let decision = self
                .decide_with_snapshot(&snap, &principal, &resource, &check.action, "", &attributes)
                .await;
            let audit = delegation::delegated_audit(
                delegated.as_ref(),
                &principal,
                &resource,
                &check.action,
                &decision,
            );
            if audit != delegation::DelegatedAudit::Suppressed {
                self.write_decision_audit(
                    &principal,
                    &resource,
                    &check.action,
                    &decision,
                    &audit_ctx,
                    audit.evaluation(),
                )
                .await;
            }
            if let Some(delegated) = audit.evaluation() {
                self.emit_delegated_decision_event(
                    delegated,
                    &principal,
                    &resource,
                    &check.action,
                    &decision,
                    &audit_ctx.correlation_id,
                )
                .await;
            }
            results.insert(
                format!("{}:{}", check.object, check.action),
                decision.allowed,
            );
        }
        Ok(Response::new(authz_pb::BatchCheckPermissionsResponse {
            results,
        }))
    }
    async fn update_role(
        &self,
        request: Request<authz_pb::UpdateRoleRequest>,
    ) -> Result<Response<authz_pb::UpdateRoleResponse>, Status> {
        governance::guard_governed_role_mutation("UpdateRole")?;
        let req = request.into_inner();
        if req.role_id.trim().is_empty() {
            return Err(authz_required_field(
                "role_id is required",
                "role_id",
                "must be a non-empty role id",
            ));
        }
        let role_id = parse_uuid_field("role_id", &req.role_id)?;
        if req.updated_by.trim().is_empty() {
            return Err(authz_required_field(
                "updated_by is required",
                "updated_by",
                "must be a non-empty updater id",
            ));
        }
        let update_mask = crate::runtime::service::native_helpers::update_mask_path_set(
            req.update_mask.as_ref(),
            &["name", "description", "is_active", "token_scopes"],
        )?;
        if update_mask
            .as_ref()
            .is_some_and(|paths| paths.contains("is_active"))
            && req.is_active.is_none()
        {
            return Err(authz_required_field(
                "is_active is required when present in update_mask",
                "is_active",
                "must be supplied when update_mask includes is_active",
            ));
        }
        let update_name = crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "name",
            !req.name.trim().is_empty(),
        );
        let update_description = crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "description",
            !req.description.trim().is_empty(),
        );
        let update_is_active = crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "is_active",
            req.is_active.is_some(),
        );
        // Without a mask only a non-empty list replaces the stored scopes; an
        // explicit `token_scopes` mask path may also clear them.
        let update_token_scopes = crate::runtime::service::native_helpers::update_mask_allows(
            &update_mask,
            "token_scopes",
            !req.token_scopes.is_empty(),
        );
        let token_scopes = if update_token_scopes {
            validated_role_token_scopes(&req.token_scopes)?
        } else {
            Vec::new()
        };
        self.enforce_role_authority_mutation(role_id, "update_role")
            .await?;
        let id_filter = LogicalFilter::Comparison {
            field: "role_id".to_string(),
            op: ComparisonOp::Eq,
            value: LogicalValue::String(role_id.to_string()),
        };
        let fields = [
            "role_id",
            "name",
            "description",
            "is_system",
            "is_active",
            "created_by",
            "tenant_id",
            "project_id",
            "deleted_by",
            "role_code",
            "domain",
            "scope_type",
            "access_surface",
            "metadata_json",
            "token_scopes_json",
        ];
        let Some(scope_row) = self
            .read_authz_mutation_row(
                &authz_record_tenant_scope().unwrap_or_default(),
                "udb.core.authz.entity.v1.Role",
                id_filter.clone(),
                &["tenant_id", "project_id", "token_scopes_json"],
            )
            .await?
        else {
            return Err(authz_not_found_status(
                "update_role",
                "role_not_found",
                "role not found",
            ));
        };
        let tenant = authz_native_text(&scope_row, "tenant_id")?;
        let project = authz_native_text(&scope_row, "project_id")?;
        enforce_authz_body_scope(&tenant, &project)?;
        require_role_scopes_approvable(&token_scopes, &stored_role_token_scopes(&scope_row))?;
        let mut assignments = BTreeMap::new();
        for (field, enabled, value) in [
            ("name", update_name, LogicalValue::String(req.name.clone())),
            (
                "description",
                update_description,
                LogicalValue::String(req.description.clone()),
            ),
            (
                "is_active",
                update_is_active,
                LogicalValue::Bool(req.is_active.unwrap_or(false)),
            ),
            (
                "token_scopes_json",
                update_token_scopes,
                LogicalValue::Json(serde_json::json!(token_scopes)),
            ),
        ] {
            if enabled {
                assignments.insert(field.to_string(), LogicalAssignment::Set { value });
            }
        }
        // An empty patch still checks the live row without overwriting a field
        // another writer may have changed since the scope read.
        if assignments.is_empty() {
            assignments.insert(
                "is_active".to_string(),
                LogicalAssignment::Coalesce {
                    value: LogicalValue::Null,
                },
            );
        }
        let (_, _, results) = self
            .mutate_authz_with_revision(
                &tenant,
                &project,
                authz_entity_pb::AuthzChangeType::Role,
                "role-updated",
                &req.updated_by,
                vec![NativeEntityTransactionOp::Update(LogicalUpdate {
                    message_type: "udb.core.authz.entity.v1.Role".to_string(),
                    filter: LogicalFilter::And(vec![
                        id_filter,
                        LogicalFilter::IsNull("deleted_at".to_string()),
                        authz_native_scope_filter(&scope_row, &["tenant_id", "project_id"])?,
                    ]),
                    assignments,
                    return_fields: fields.map(str::to_string).to_vec(),
                    require_affected: true,
                })],
            )
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::prefix_status("update role failed", err)
            })?;
        let row = results
            .first()
            .and_then(|result| result.rows.first())
            .ok_or_else(|| {
                authz_internal_status("update_role", "updated role receipt is unavailable")
            })?;
        let role = role_from_native_row(row)?;
        self.emit_event(
            AuthEvent::new(
                topics::ROLE_UPDATED,
                role.role_id.clone(),
                role.tenant_id.clone(),
                serde_json::json!({
                    "role_id": role.role_id.clone(),
                    "role_code": role.role_code.clone(),
                    "tenant_id": role.tenant_id.clone(),
                    "updated_by": req.updated_by.clone(),
                }),
            )
            .with_correlation(format!("role_update:{}", role.role_id))
            .with_compliance(events::ComplianceEnvelope {
                actor: if req.updated_by.trim().is_empty() {
                    role.role_id.clone()
                } else {
                    req.updated_by.clone()
                },
                actor_project: role.project_id.clone(),
                target_resource: format!("role:{}", role.role_id),
                operation: "role_update".to_string(),
                outcome: "success".to_string(),
                reason_code: "role_updated".to_string(),
                ..events::ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok(Response::new(authz_pb::UpdateRoleResponse {
            role: Some(role),
        }))
    }
    async fn delete_role(
        &self,
        request: Request<authz_pb::DeleteRoleRequest>,
    ) -> Result<Response<authz_pb::DeleteRoleResponse>, Status> {
        governance::guard_governed_role_mutation("DeleteRole")?;
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        if req.role_id.trim().is_empty() {
            return Err(authz_required_field(
                "role_id is required",
                "role_id",
                "must be a non-empty role id",
            ));
        }
        if req.deleted_by.trim().is_empty() {
            return Err(authz_required_field(
                "deleted_by is required",
                "deleted_by",
                "must be a non-empty deleter id",
            ));
        }
        let role_id = parse_uuid_field("role_id", &req.role_id)?;
        let deleted_by = parse_uuid_field("deleted_by", &req.deleted_by)?;
        let context = authz_tenant_mutation_context(&metadata, "delete_role")?;
        self.enforce_role_authority_mutation(role_id, "delete_role")
            .await?;
        let id_filter = LogicalFilter::Comparison {
            field: "role_id".to_string(),
            op: ComparisonOp::Eq,
            value: LogicalValue::String(role_id.to_string()),
        };
        let record_tenant = self
            .authz_record_tenant(
                &context.tenant_id,
                "udb.core.authz.entity.v1.Role",
                "role_id",
                role_id,
            )
            .await?;
        let Some(scope_row) = self
            .read_authz_mutation_row(
                &record_tenant,
                "udb.core.authz.entity.v1.Role",
                id_filter.clone(),
                &["tenant_id", "project_id"],
            )
            .await?
        else {
            if authz_record_tenant_scope().is_some() {
                return Err(authz_not_found_status(
                    "delete_role",
                    "role_not_found",
                    "role not found",
                ));
            }
            return Ok(Response::new(authz_pb::DeleteRoleResponse {
                deleted: false,
            }));
        };
        let role_tenant = authz_native_text(&scope_row, "tenant_id")?;
        let role_project = authz_native_text(&scope_row, "project_id")?;
        enforce_authz_body_scope(&role_tenant, &role_project)?;
        let scope_filter = authz_native_scope_filter(&scope_row, &["tenant_id", "project_id"])?;
        // P6.10 Wave 1: typed soft-delete (deleted_at=NOW, deleted_by, is_active=FALSE)
        // with the `deleted_at IS NULL` idempotency guard, then the typed cascade
        // delete of the role's user_role assignments.
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert("deleted_at".to_string(), LogicalAssignment::ServerNow);
        assignments.insert(
            "deleted_by".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String(deleted_by.to_string()),
            },
        );
        assignments.insert(
            "is_active".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::Bool(false),
            },
        );
        let outcome = self
            .mutate_authz_with_revision(
                &role_tenant,
                &role_project,
                authz_entity_pb::AuthzChangeType::Role,
                "role-deleted",
                &req.deleted_by,
                vec![
                    NativeEntityTransactionOp::Update(LogicalUpdate {
                        message_type: "udb.core.authz.entity.v1.Role".to_string(),
                        filter: LogicalFilter::And(vec![
                            id_filter,
                            LogicalFilter::IsNull("deleted_at".to_string()),
                            scope_filter,
                        ]),
                        assignments,
                        return_fields: Vec::new(),
                        require_affected: true,
                    }),
                    NativeEntityTransactionOp::Delete(LogicalDelete {
                        message_type: "udb.core.authz.entity.v1.UserRole".to_string(),
                        filter: LogicalFilter::Comparison {
                            field: "role_id".to_string(),
                            op: ComparisonOp::Eq,
                            value: LogicalValue::String(role_id.to_string()),
                        },
                        return_fields: Vec::new(),
                    }),
                ],
            )
            .await;
        let deleted = match outcome {
            Ok(_) => true,
            Err(err)
                if crate::runtime::error_reasons::reason_of(&err).as_deref()
                    == Some(crate::runtime::error_reasons::NO_ROWS_AFFECTED.code) =>
            {
                false
            }
            Err(err) => {
                return Err(crate::runtime::executor_utils::prefix_status(
                    "delete role failed",
                    err,
                ));
            }
        };
        Ok(Response::new(authz_pb::DeleteRoleResponse { deleted }))
    }
    async fn get_policy_rule(
        &self,
        request: Request<authz_pb::GetPolicyRuleRequest>,
    ) -> Result<Response<authz_pb::GetPolicyRuleResponse>, Status> {
        let req = request.into_inner();
        if req.policy_id.trim().is_empty() {
            return Err(authz_required_field(
                "policy_id is required",
                "policy_id",
                "must be a non-empty policy id",
            ));
        }
        if let Some(pool) = &self.pg_pool {
            let policy_id = parse_uuid_field("policy_id", &req.policy_id)?;
            let policy_model = self.policies_model();
            let rel = policy_model.relation.clone();
            let projection = policy_rule_select_projection(&policy_model);
            let row = sqlx::query(&format!(
                "SELECT {projection} \
                 FROM {rel} \
                 WHERE {policy_id} = $1::UUID AND {deleted_at} IS NULL \
                   AND ($2::TEXT IS NULL OR {tenant_id} = $2) \
                 LIMIT 1",
                policy_id = policy_model.q("policy_id"),
                deleted_at = policy_model.q("deleted_at"),
                tenant_id = policy_model.q("tenant_id"),
            ))
            .bind(policy_id)
            .bind(authz_record_tenant_scope())
            .fetch_optional(pool)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("get_policy_rule", &err)
            })?;
            return match row {
                Some(row) => Ok(Response::new(authz_pb::GetPolicyRuleResponse {
                    policy: Some(policy_rule_from_row(&row)?),
                })),
                None => Err(authz_not_found_status(
                    "get_policy_rule",
                    "policy_rule_not_found",
                    "policy rule not found",
                )),
            };
        }
        let snap = self.current_snapshot().await?;
        let policy = snap
            .policies
            .iter()
            .find(|p| p.id == req.policy_id && caller_owns_tenant_record(&p.tenant))
            .map(policy_to_rule_pb);
        Ok(Response::new(authz_pb::GetPolicyRuleResponse { policy }))
    }
    async fn list_policy_rules(
        &self,
        request: Request<authz_pb::ListPolicyRulesRequest>,
    ) -> Result<Response<authz_pb::ListPolicyRulesResponse>, Status> {
        let req = request.into_inner();
        if let Some(pool) = &self.pg_pool {
            let policy_model = self.policies_model();
            let rel = policy_model.relation.clone();
            let projection = policy_rule_select_projection(&policy_model);
            let rows = sqlx::query(&format!(
                "SELECT {projection} \
                 FROM {rel} \
                 WHERE {deleted_at} IS NULL \
                   AND ($1 = '' OR {domain_col} = $1 OR {tenant_id} = $1 OR {project_id} = $1) \
                   AND ($2 = '' OR {subject} = $2) \
                   AND ($3 = '' OR {object_col} = $3) \
                   AND (NOT $4 OR {is_active} = TRUE) \
                   AND ($5::TEXT IS NULL OR {tenant_id} = $5) \
                 ORDER BY {is_active} DESC, {policy_id} ASC",
                deleted_at = policy_model.q("deleted_at"),
                domain_col = policy_model.q("domain"),
                tenant_id = policy_model.q("tenant_id"),
                project_id = policy_model.q("project_id"),
                subject = policy_model.q("subject"),
                object_col = policy_model.q("object"),
                is_active = policy_model.q("is_active"),
                policy_id = policy_model.q("policy_id"),
            ))
            .bind(&req.domain)
            .bind(&req.subject)
            .bind(&req.object)
            .bind(req.active_only)
            // `domain` is optional and caller-supplied; without a tenant bound
            // from the CLAIM, omitting it listed every policy rule in the store.
            .bind(authz_record_tenant_scope())
            .fetch_all(pool)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("list_policy_rules", &err)
            })?;
            let all = rows
                .iter()
                .map(policy_rule_from_row)
                .collect::<Result<Vec<_>, _>>()?;
            let page = req.page.as_ref();
            let page_number = page.map(|p| p.page).filter(|p| *p > 0).unwrap_or(1) as usize;
            let page_size = page
                .map(|p| p.page_size)
                .filter(|s| *s > 0)
                .unwrap_or(all.len().max(1) as i32) as usize;
            let start = page_number.saturating_sub(1).saturating_mul(page_size);
            let policies = all.into_iter().skip(start).take(page_size).collect();
            return Ok(Response::new(authz_pb::ListPolicyRulesResponse {
                page: Some(page_response(rows.len(), page)),
                policies,
            }));
        }
        let snap = self.current_snapshot().await?;
        let policies: Vec<_> = snap
            .policies
            .iter()
            .filter(|p| caller_owns_tenant_record(&p.tenant))
            .filter(|p| !req.active_only || p.enabled)
            .filter(|p| {
                req.domain.trim().is_empty() || p.tenant == req.domain || p.project == req.domain
            })
            .filter(|p| req.subject.trim().is_empty() || p.subject == req.subject)
            .filter(|p| req.object.trim().is_empty() || p.resource == req.object)
            .map(policy_to_rule_pb)
            .collect();
        Ok(Response::new(authz_pb::ListPolicyRulesResponse {
            page: Some(page_response(policies.len(), req.page.as_ref())),
            policies,
        }))
    }
    async fn delete_policy_rule(
        &self,
        request: Request<authz_pb::DeletePolicyRuleRequest>,
    ) -> Result<Response<authz_pb::DeletePolicyRuleResponse>, Status> {
        if governance::governed_mode_enabled() {
            return Err(governed_direct_mutation_status(
                "DeletePolicyRule",
                "delete_policy_rule_disabled",
            ));
        }
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        if req.policy_id.trim().is_empty() {
            return Err(authz_required_field(
                "policy_id is required",
                "policy_id",
                "must be a non-empty policy id",
            ));
        }
        let mut deleted = false;
        if self.pg_pool.is_some() {
            let _runtime = self.runtime.as_ref().ok_or_else(|| {
                authz_capability_status(
                    "policy_persistence",
                    "runtime_native_entity_dispatch",
                    "native authz requires runtime-backed policy persistence",
                )
            })?;
            let policy_id = parse_uuid_field("policy_id", &req.policy_id)?;
            let deleted_by = if req.deleted_by.trim().is_empty() {
                None
            } else {
                Some(parse_uuid_field("deleted_by", &req.deleted_by)?)
            };
            // P6.10 Wave 1: typed conditional soft-delete (was raw UPDATE). The
            // `deleted_at IS NULL` guard preserves idempotency; `deleted_by` is NULL
            // when absent. A typed zero-row refusal rolls back the revision and
            // becomes the caller's idempotent deleted=false response.
            let mut assignments = std::collections::BTreeMap::new();
            assignments.insert("deleted_at".to_string(), LogicalAssignment::ServerNow);
            assignments.insert(
                "deleted_by".to_string(),
                LogicalAssignment::Set {
                    value: match &deleted_by {
                        Some(u) => LogicalValue::String(u.to_string()),
                        None => LogicalValue::Null,
                    },
                },
            );
            assignments.insert(
                "is_active".to_string(),
                LogicalAssignment::Set {
                    value: LogicalValue::Bool(false),
                },
            );
            let mut op = LogicalUpdate {
                message_type: "udb.core.authz.entity.v1.PolicyRule".to_string(),
                filter: LogicalFilter::And({
                    // A policy_id is globally unique, so confine the soft delete
                    // to the caller's verified tenant.
                    let mut parts = vec![
                        LogicalFilter::Comparison {
                            field: "policy_id".to_string(),
                            op: ComparisonOp::Eq,
                            value: LogicalValue::String(policy_id.to_string()),
                        },
                        LogicalFilter::IsNull("deleted_at".to_string()),
                    ];
                    if let Some(scope) = authz_record_tenant_scope() {
                        parts.push(LogicalFilter::Comparison {
                            field: "tenant_id".to_string(),
                            op: ComparisonOp::Eq,
                            value: LogicalValue::String(scope),
                        });
                    }
                    parts
                }),
                assignments,
                return_fields: vec!["tenant_id".to_string(), "project_id".to_string()],
                require_affected: true,
            };
            let context = authz_tenant_mutation_context(&metadata, "delete_policy_rule")?;
            let record_tenant = self
                .authz_record_tenant(
                    &context.tenant_id,
                    "udb.core.authz.entity.v1.PolicyRule",
                    "policy_id",
                    policy_id,
                )
                .await?;
            let Some(scope_row) = self
                .read_authz_mutation_row(
                    &record_tenant,
                    "udb.core.authz.entity.v1.PolicyRule",
                    op.filter.clone(),
                    &["tenant_id", "project_id"],
                )
                .await?
            else {
                return Ok(Response::new(authz_pb::DeletePolicyRuleResponse {
                    deleted: false,
                }));
            };
            let tenant = authz_native_text(&scope_row, "tenant_id")?;
            let project = authz_native_text(&scope_row, "project_id")?;
            enforce_authz_body_scope(&tenant, &project)?;
            op.filter = LogicalFilter::And(vec![
                op.filter,
                authz_native_scope_filter(&scope_row, &["tenant_id", "project_id"])?,
            ]);
            match self
                .mutate_authz_with_revision(
                    &tenant,
                    &project,
                    authz_entity_pb::AuthzChangeType::Policy,
                    "policy-delete",
                    &req.deleted_by,
                    vec![NativeEntityTransactionOp::Update(op)],
                )
                .await
            {
                Ok(_) => deleted = true,
                Err(err)
                    if crate::runtime::error_reasons::reason_of(&err).as_deref()
                        == Some(crate::runtime::error_reasons::NO_ROWS_AFFECTED.code) => {}
                Err(err) => {
                    return Err(crate::runtime::executor_utils::prefix_status(
                        "delete policy rule failed",
                        err,
                    ));
                }
            }
        } else {
            self.require_snapshot_fallback()?;
        }
        Ok(Response::new(authz_pb::DeletePolicyRuleResponse {
            deleted,
        }))
    }

    /// Stage 2 (item 133): authorize through the same engine and, when allowed,
    /// mint a short-lived native-access contract (restricted role + scoped DSN +
    /// RLS session variables). The decision is always returned; the grant is
    /// present only on allow and only when native access is configured.
    async fn get_native_access(
        &self,
        request: Request<authz_pb::NativeAccessRequest>,
    ) -> Result<Response<authz_pb::NativeAccessResponse>, Status> {
        use crate::runtime::authz::native_access::NativeAccessConfig;

        let req = request.into_inner();
        // 01.5.1.1 — capture the body-REQUESTED scopes before the claim-binding /
        // narrow-only intersection below rewrites `principal.scopes` into the
        // EFFECTIVE set, so the grant audit can surface a narrowed/rejected scope
        // request distinct from what was actually granted.
        let requested_scopes = req.requested_scopes.clone();
        let mut principal = req
            .principal
            .as_ref()
            .map(authz_principal_to_runtime)
            .unwrap_or_default();
        if principal.tenant_id.trim().is_empty() {
            principal.tenant_id = req.tenant_id.clone();
        }
        if principal.project_id.trim().is_empty() {
            principal.project_id = req.project_id.clone();
        }
        // Claim-binding (served path only): seed the principal from the verified
        // claim so the minted native-access contract is scoped to the AUTHENTICATED
        // caller, not the body. `req.requested_scopes` may only NARROW the claim
        // scopes (intersection) — never widen them into a superset of the token.
        // `req.principal` stays a TARGET only for a genuine cross-tenant admin. The
        // in-process / loopback path (no claim) preserves the body-derived behavior.
        if crate::runtime::service::method_security::claim_context_present() {
            let ctx = crate::runtime::service::method_security::current_claim_context();
            crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
                &ctx,
                &req.tenant_id,
                &req.project_id,
            )?;
            if !ctx.is_cross_tenant_admin() {
                // The whole principal: a role or an identity from the body
                // would match rules the caller does not.
                principal = ctx.to_principal();
            }
            // Intersect requested scopes with the claim scopes (narrow-only). When
            // the caller requests no specific scopes, keep the full claim set.
            if !req.requested_scopes.is_empty() {
                principal.scopes.retain(|scope| {
                    req.requested_scopes
                        .iter()
                        .any(|requested| requested == scope)
                });
            }
        } else if principal.scopes.is_empty() {
            principal.scopes = req.requested_scopes.clone();
        }
        if principal.subject.trim().is_empty() {
            principal.subject = if !principal.user_id.trim().is_empty() {
                principal.user_id.clone()
            } else {
                principal.principal_id.clone()
            };
        }
        if principal.principal_id.trim().is_empty() {
            principal.principal_id = principal.subject.clone();
        }
        if principal.tenant_id.trim().is_empty() {
            return Err(authz_required_field(
                "tenant_id is required",
                "tenant_id",
                "must be a non-empty tenant id",
            ));
        }

        let mut resource = req
            .resource
            .as_ref()
            .map(resource_to_runtime)
            .unwrap_or_default();
        if !req.backend.trim().is_empty() && resource.backend.trim().is_empty() {
            resource.backend = req.backend.clone();
        }
        enrich_resource(&mut resource);

        let mut attributes: BTreeMap<String, String> = req.attributes.into_iter().collect();
        if let Some(ctx) = req.context {
            attributes.extend(ctx.attributes.into_iter());
        }

        let snap = self.current_snapshot().await?;
        let decision = self
            .decide_with_snapshot(
                &snap,
                &principal,
                &resource,
                &req.action,
                &req.purpose,
                &attributes,
            )
            .await;
        let audit_ctx = AuditContext::from_attributes(&attributes, &req.purpose);
        self.write_decision_audit(
            &principal,
            &resource,
            &req.action,
            &decision,
            &audit_ctx,
            None,
        )
        .await;

        let grant = NativeAccessConfig::from_env()
            .mint(
                &principal,
                &resource,
                &req.action,
                &req.purpose,
                &decision,
                now_unix() as i64,
            )
            .map(|g| authz_pb::NativeAccessGrant {
                dsn: g.dsn,
                role: g.role,
                backend: g.backend,
                database: g.database,
                schema: g.schema,
                session_variables: g.session_variables.into_iter().collect(),
                expires_at_unix: g.expires_at_unix,
                ttl_seconds: g.ttl_seconds,
            });

        // Audit the native-access grant outcome (security-sensitive). A grant is
        // only ISSUED when the decision allowed AND a DSN was minted; otherwise it
        // is DENIED. The DSN/role NEVER enter the event body (credential material).
        let actor = if principal.subject.trim().is_empty() {
            principal.principal_id.clone()
        } else {
            principal.subject.clone()
        };
        let correlation = if audit_ctx.correlation_id.trim().is_empty() {
            format!("native_access:{}:{}", actor, resource.resource_name)
        } else {
            audit_ctx.correlation_id.clone()
        };
        let issued = decision.allowed && grant.is_some();
        let (grant_topic, grant_op, grant_outcome, grant_reason) = if issued {
            (
                topics::NATIVE_ACCESS_GRANT_ISSUED,
                "native_access_grant",
                "allow",
                "grant_issued".to_string(),
            )
        } else {
            (
                topics::NATIVE_ACCESS_GRANT_DENIED,
                "native_access_grant",
                "deny",
                if decision.deny_reason.trim().is_empty() {
                    "no_grant_minted".to_string()
                } else {
                    decision.deny_reason.clone()
                },
            )
        };
        self.emit_event(
            AuthEvent::new(
                grant_topic,
                actor.clone(),
                principal.tenant_id.clone(),
                serde_json::json!({
                    "subject": actor.clone(),
                    "resource": resource.resource_name.clone(),
                    "backend": resource.backend.clone(),
                    "action": req.action.clone(),
                    "purpose": req.purpose.clone(),
                    "allowed": decision.allowed,
                    "granted": issued,
                    // 01.5.1.1 — requested-vs-effective scope visibility: the raw
                    // body-requested set next to the narrowed set actually granted.
                    "requested_scopes": requested_scopes.clone(),
                    "effective_scopes": principal.scopes.clone(),
                }),
            )
            .with_correlation(correlation)
            .with_compliance(events::ComplianceEnvelope {
                actor: actor.clone(),
                actor_project: principal.project_id.clone(),
                target_resource: resource.resource_name.clone(),
                operation: grant_op.to_string(),
                outcome: grant_outcome.to_string(),
                reason_code: grant_reason,
                decision_id: decision.decision_id.clone(),
                policy_version: decision.policy_version.clone(),
                relationship_version: decision.relationship_version.clone(),
                ..events::ComplianceEnvelope::default()
            }),
        )
        .await;

        Ok(Response::new(authz_pb::NativeAccessResponse {
            decision: Some(decision_to_pb(&decision)),
            grant,
        }))
    }

    /// Stage 2 (item 139): return a signed, tenant-scoped projection of the live
    /// authorization snapshot so SDKs can cache it and answer `can()` locally.
    async fn get_policy_bundle(
        &self,
        request: Request<authz_pb::PolicyBundleRequest>,
    ) -> Result<Response<authz_pb::PolicyBundleResponse>, Status> {
        use crate::runtime::authz::bundle::PolicyBundleConfig;

        let req = request.into_inner();
        // A bundle is always tenant-scoped; an empty tenant must not fall through
        // to "all tenants" (that would sign + return every tenant's policies).
        if req.tenant_id.trim().is_empty() {
            return Err(authz_required_field(
                "tenant_id is required for a policy bundle",
                "tenant_id",
                "must be a non-empty tenant id for a policy bundle",
            ));
        }
        enforce_authz_body_scope(&req.tenant_id, &req.project_id)?;
        let cfg = PolicyBundleConfig::from_env();
        if !cfg.enabled() {
            return Err(policy_bundle_signing_not_configured_status());
        }
        let snap = self.current_snapshot().await?;
        let tenant = if req.tenant_id.trim().is_empty() {
            req.domain.clone()
        } else {
            req.tenant_id.clone()
        };
        // Item 82: signing goes through the `PolicyEngine` seam (the snapshot's
        // impl forwards to `PolicyBundleConfig::sign`).
        let now = now_unix() as i64;
        let signed = PolicyEngine::bundle(snap.as_ref(), &cfg, &tenant, &req.project_id, now)
            .await
            .ok_or_else(|| {
                authz_internal_status("sign_policy_bundle", "failed to sign policy bundle")
            })?;

        // Audit the bundle issuance (security-sensitive). Only the bundle metadata
        // (key id, versions) is recorded — never the signed bundle bytes.
        // `PolicyBundleRequest` is a server-only RPC carrying no principal, so the
        // requesting tenant is the audited actor.
        let bundle_actor = format!("tenant:{tenant}");
        self.emit_event(
            AuthEvent::new(
                topics::POLICY_BUNDLE_ISSUED,
                format!("{tenant}/{}", req.project_id),
                tenant.clone(),
                serde_json::json!({
                    "tenant_id": tenant.clone(),
                    "project_id": req.project_id.clone(),
                    "key_id": signed.key_id.clone(),
                    "policy_version": signed.policy_version.clone(),
                    "relationship_version": signed.relationship_version.clone(),
                }),
            )
            .with_correlation(format!("policy_bundle:{tenant}/{}", req.project_id))
            .with_compliance(events::ComplianceEnvelope {
                actor: bundle_actor,
                target_resource: format!("policy_bundle:{tenant}/{}", req.project_id),
                operation: "policy_bundle_issue".to_string(),
                outcome: "success".to_string(),
                reason_code: "bundle_signed".to_string(),
                policy_version: signed.policy_version.clone(),
                relationship_version: signed.relationship_version.clone(),
                ..events::ComplianceEnvelope::default()
            }),
        )
        .await;

        Ok(Response::new(authz_pb::PolicyBundleResponse {
            bundle: Some(authz_pb::SignedPolicyBundle {
                bundle: signed.bundle,
                signature: signed.signature,
                key_id: signed.key_id,
                algorithm: signed.algorithm,
                policy_version: signed.policy_version,
                relationship_version: signed.relationship_version,
                issued_at_unix: signed.issued_at_unix,
                expires_at_unix: signed.expires_at_unix,
                ttl_seconds: signed.ttl_seconds,
            }),
        }))
    }

    // ── Phase K: Authz Policy Governance — delegate to topic submodules ──────

    async fn create_policy_draft(
        &self,
        request: Request<authz_pb::CreatePolicyDraftRequest>,
    ) -> Result<Response<authz_pb::PolicyDraftResponse>, Status> {
        self.create_policy_draft_impl(request).await
    }

    async fn update_policy_draft(
        &self,
        request: Request<authz_pb::UpdatePolicyDraftRequest>,
    ) -> Result<Response<authz_pb::PolicyDraftResponse>, Status> {
        self.update_policy_draft_impl(request).await
    }

    async fn diff_policy_draft(
        &self,
        request: Request<authz_pb::DiffPolicyDraftRequest>,
    ) -> Result<Response<authz_pb::DiffPolicyDraftResponse>, Status> {
        self.diff_policy_draft_impl(request).await
    }

    async fn submit_policy_draft(
        &self,
        request: Request<authz_pb::SubmitPolicyDraftRequest>,
    ) -> Result<Response<authz_pb::PolicyDraftResponse>, Status> {
        self.submit_policy_draft_impl(request).await
    }

    async fn approve_policy_draft(
        &self,
        request: Request<authz_pb::ApprovePolicyDraftRequest>,
    ) -> Result<Response<authz_pb::PolicyApprovalResponse>, Status> {
        self.approve_policy_draft_impl(request).await
    }

    async fn reject_policy_draft(
        &self,
        request: Request<authz_pb::RejectPolicyDraftRequest>,
    ) -> Result<Response<authz_pb::PolicyApprovalResponse>, Status> {
        self.reject_policy_draft_impl(request).await
    }

    async fn activate_policy_version(
        &self,
        request: Request<authz_pb::ActivatePolicyVersionRequest>,
    ) -> Result<Response<authz_pb::ActivationResponse>, Status> {
        self.activate_policy_version_impl(request).await
    }

    async fn rollback_policy_version(
        &self,
        request: Request<authz_pb::RollbackPolicyVersionRequest>,
    ) -> Result<Response<authz_pb::ActivationResponse>, Status> {
        self.rollback_policy_version_impl(request).await
    }

    async fn activate_canary(
        &self,
        request: Request<authz_pb::ActivateCanaryRequest>,
    ) -> Result<Response<authz_pb::CanaryResponse>, Status> {
        self.activate_canary_impl(request).await
    }

    async fn promote_canary(
        &self,
        request: Request<authz_pb::PromoteCanaryRequest>,
    ) -> Result<Response<authz_pb::CanaryResponse>, Status> {
        self.promote_canary_impl(request).await
    }

    async fn get_canary_status(
        &self,
        request: Request<authz_pb::GetCanaryStatusRequest>,
    ) -> Result<Response<authz_pb::GetCanaryStatusResponse>, Status> {
        self.get_canary_status_impl(request).await
    }

    async fn list_policy_versions(
        &self,
        request: Request<authz_pb::ListPolicyVersionsRequest>,
    ) -> Result<Response<authz_pb::ListPolicyVersionsResponse>, Status> {
        self.list_policy_versions_impl(request).await
    }

    async fn simulate_policy(
        &self,
        request: Request<authz_pb::SimulatePolicyRequest>,
    ) -> Result<Response<authz_pb::SimulatePolicyResponse>, Status> {
        self.simulate_policy_impl(request).await
    }

    async fn explain_policy(
        &self,
        request: Request<authz_pb::ExplainPolicyRequest>,
    ) -> Result<Response<authz_pb::ExplainPolicyResponse>, Status> {
        self.explain_policy_impl(request).await
    }

    async fn get_authz_revision(
        &self,
        request: Request<authz_pb::GetAuthzRevisionRequest>,
    ) -> Result<Response<authz_pb::GetAuthzRevisionResponse>, Status> {
        self.get_authz_revision_impl(request).await
    }

    async fn invalidate_policy_bundles(
        &self,
        request: Request<authz_pb::InvalidatePolicyBundlesRequest>,
    ) -> Result<Response<authz_pb::InvalidatePolicyBundlesResponse>, Status> {
        self.invalidate_policy_bundles_impl(request).await
    }

    async fn seed_builtin_roles(
        &self,
        request: Request<authz_pb::SeedBuiltinRolesRequest>,
    ) -> Result<Response<authz_pb::SeedBuiltinRolesResponse>, Status> {
        self.seed_builtin_roles_impl(request).await
    }

    async fn migrate_legacy_policies(
        &self,
        request: Request<authz_pb::MigrateLegacyPoliciesRequest>,
    ) -> Result<Response<authz_pb::MigrateLegacyPoliciesResponse>, Status> {
        self.migrate_legacy_policies_impl(request).await
    }
}

/// Derive a content-addressed snapshot version for the policy set. Unlike a
/// count-only `pg-{len}` version, this changes whenever any policy's *content*
/// changes (effect flip, condition edit, scope change) even if the row count is
/// unchanged — which is exactly the case a count-only version missed, letting
/// SDK-cached bundles and cross-node snapshot caches serve stale policy. The
/// hash is computed over a sorted canonical form, so DB row order never affects
/// it; the `pg-{len}-…` shape keeps the version human-readable. `DefaultHasher`
/// is seeded with fixed keys, so it is deterministic across nodes running the
/// same binary (which is all snapshot-cache invalidation requires).
fn policy_content_version(policies: &[AuthzPolicy]) -> String {
    use std::hash::{Hash, Hasher};
    let mut entries: Vec<String> = policies
        .iter()
        .map(|p| {
            let mut scopes = p.required_scopes.clone();
            scopes.sort();
            format!(
                "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{:?}\u{1f}{}\u{1f}{:?}",
                p.id, p.priority, p.enabled, p.effect.as_str(), p.tenant, p.project, p.subject,
                p.role, p.action, p.resource, p.purpose, p.conditions, p.relationship, scopes,
            )
        })
        .collect();
    entries.sort();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    entries.len().hash(&mut hasher);
    for entry in &entries {
        entry.hash(&mut hasher);
    }
    format!("pg-{}-{:016x}", policies.len(), hasher.finish())
}

/// Content-addressed version for the relationship-tuple set (see
/// [`policy_content_version`] for the rationale and determinism guarantees).
fn tuple_content_version(tuples: &[RelationshipTuple]) -> String {
    use std::hash::{Hash, Hasher};
    let mut entries: Vec<String> = tuples
        .iter()
        .map(|t| {
            format!(
                "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
                t.subject, t.relation, t.object, t.tenant, t.project,
            )
        })
        .collect();
    entries.sort();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    entries.len().hash(&mut hasher);
    for entry in &entries {
        entry.hash(&mut hasher);
    }
    format!("pg-{}-{:016x}", tuples.len(), hasher.finish())
}

#[cfg(test)]
mod mutation_context_tests {
    use super::authz_tenant_mutation_context;
    use tonic::metadata::MetadataMap;

    #[test]
    fn identifier_mutation_context_requires_verified_tenant_metadata() {
        let error = authz_tenant_mutation_context(&MetadataMap::new(), "delete_role")
            .expect_err("identifier-only mutation must fail closed without tenant authority");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        assert_eq!(error.message(), "tenant-scoped metadata is required");
    }

    #[test]
    fn identifier_mutation_context_is_tenant_scoped_and_project_neutral() {
        let mut metadata = MetadataMap::new();
        metadata.insert("x-tenant-id", "tenant-a".parse().unwrap());
        metadata.insert("x-udb-project-id", "project-a".parse().unwrap());

        let context = authz_tenant_mutation_context(&metadata, "revoke_role")
            .expect("verified tenant metadata must produce a compiler context");
        assert_eq!(context.tenant_id, "tenant-a");
        assert!(
            context.project_id.is_empty(),
            "Authz Role/PolicyRule/UserRole declare tenant, not project, isolation"
        );
    }
}

#[cfg(test)]
mod version_tests {
    use super::*;

    fn policy(id: &str, effect: Effect) -> AuthzPolicy {
        AuthzPolicy {
            id: id.to_string(),
            priority: 0,
            enabled: true,
            effect,
            tenant: "acme".to_string(),
            project: String::new(),
            subject: "u1".to_string(),
            role: String::new(),
            action: "read".to_string(),
            resource: "doc".to_string(),
            purpose: String::new(),
            relationship: String::new(),
            conditions: Default::default(),
            required_scopes: Vec::new(),
        }
    }

    #[test]
    fn version_changes_on_in_place_edit_same_count() {
        let before = vec![policy("p1", Effect::Allow)];
        // Same row count, but the effect flipped — a count-only version would NOT
        // change; the content version MUST.
        let after = vec![policy("p1", Effect::Deny)];
        assert_ne!(
            policy_content_version(&before),
            policy_content_version(&after),
            "an in-place effect change must bump the version"
        );
    }

    #[test]
    fn version_is_order_independent_and_stable() {
        let a = vec![policy("p1", Effect::Allow), policy("p2", Effect::Deny)];
        let b = vec![policy("p2", Effect::Deny), policy("p1", Effect::Allow)];
        // DB row order must not change the version.
        assert_eq!(policy_content_version(&a), policy_content_version(&b));
        // And it is stable across calls.
        assert_eq!(policy_content_version(&a), policy_content_version(&a));
    }

    #[test]
    fn reserved_platform_roles_require_system_global_provenance() {
        assert!(platform_role_has_system_provenance(
            "reader",
            false,
            "tenant-a",
            "project-a",
            "TENANT"
        ));
        assert!(platform_role_has_system_provenance(
            "platform_admin",
            true,
            "",
            "",
            "GLOBAL"
        ));
        for (is_system, tenant, project, scope_type) in [
            (false, "", "", "GLOBAL"),
            (true, "tenant-a", "", "GLOBAL"),
            (true, "", "project-a", "GLOBAL"),
            (true, "", "", "TENANT"),
        ] {
            assert!(
                !platform_role_has_system_provenance(
                    "platform_admin",
                    is_system,
                    tenant,
                    project,
                    scope_type
                ),
                "platform role must fail closed without system/global provenance"
            );
        }
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;
    use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::authz::AuthzSnapshot;
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use tonic::{Code, Request, Status};

    fn svc() -> AuthzServiceImpl {
        AuthzServiceImpl::new(AuthzSnapshot::default())
    }

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_validation_fields(status: &Status, expected: &[(&str, &str)]) {
        assert_eq!(status.code(), Code::InvalidArgument);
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
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Capability as i32);
        assert_eq!(detail.backend, "authz");
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, capability_required);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_schema_detail(status: &Status, operation: &str, schema_code: &str, message: &str) {
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "authz");
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, schema_code);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_policy_detail(
        status: &Status,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), Code::FailedPrecondition);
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
        assert_eq!(status.code(), Code::PermissionDenied);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_internal_detail(status: &Status, operation: &str, message: &str) {
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "authz");
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn authz_internal_status_carries_typed_detail() {
        let status = authz_internal_status("load_authz_policies", "load authz policies failed");

        assert_internal_detail(&status, "load_authz_policies", "load authz policies failed");
    }

    #[test]
    fn authz_missing_store_capabilities_carry_typed_detail() {
        let svc = svc();

        let pool_err = match svc.require_pool() {
            Err(status) => status,
            Ok(_) => panic!("pool-less authz service must fail closed"),
        };
        assert_capability_detail(
            &pool_err,
            "postgres_auth_store",
            "postgres_auth_store",
            "this operation requires a Postgres-backed auth store (no PG pool configured)",
        );

        let fallback_err = match svc.require_snapshot_fallback() {
            Err(status) => status,
            Ok(_) => panic!("snapshot fallback without Postgres must fail closed"),
        };
        assert_capability_detail(
            &fallback_err,
            "snapshot_fallback",
            "postgres_auth_store",
            "native authz requires a Postgres-backed auth store",
        );
    }

    #[test]
    fn authz_missing_runtime_capabilities_carry_typed_detail() {
        for (operation, message) in [
            (
                "policy_persistence",
                "native authz requires runtime-backed policy persistence",
            ),
            (
                "role_persistence",
                "native authz requires runtime-backed role persistence",
            ),
            (
                "tuple_persistence",
                "native authz requires runtime-backed tuple persistence",
            ),
            (
                "user_role_persistence",
                "native authz requires runtime-backed user-role persistence",
            ),
            (
                "draft_persistence",
                "native authz requires runtime-backed draft persistence",
            ),
            (
                "policy_set_persistence",
                "native authz requires runtime-backed policy-set persistence",
            ),
            (
                "revision_persistence",
                "native authz requires runtime-backed revision persistence",
            ),
            (
                "canary_persistence",
                "native authz requires runtime-backed canary persistence",
            ),
        ] {
            let status =
                authz_capability_status(operation, "runtime_native_entity_dispatch", message);
            assert_capability_detail(
                &status,
                operation,
                "runtime_native_entity_dispatch",
                message,
            );
        }
    }

    #[test]
    fn policy_bundle_signing_missing_secret_carries_capability_detail() {
        let status = policy_bundle_signing_not_configured_status();

        assert_capability_detail(
            &status,
            "policy_bundle_signing",
            "policy_bundle_signing_secret",
            "policy bundle signing is not configured; set UDB_POLICY_BUNDLE_SECRET (or UDB_SESSION_HASH_SECRET)",
        );
    }

    #[test]
    fn authz_not_found_denials_carry_schema_detail() {
        for (status, operation, schema_code, message) in [
            (
                authz_not_found_status("get_role", "role_not_found", "role not found"),
                "get_role",
                "role_not_found",
                "role not found",
            ),
            (
                authz_not_found_status("update_role", "role_not_found", "role not found"),
                "update_role",
                "role_not_found",
                "role not found",
            ),
            (
                authz_not_found_status(
                    "get_policy_rule",
                    "policy_rule_not_found",
                    "policy rule not found",
                ),
                "get_policy_rule",
                "policy_rule_not_found",
                "policy rule not found",
            ),
            (
                authz_not_found_status(
                    "load_policy_draft",
                    "policy_draft_not_found",
                    "policy draft not found",
                ),
                "load_policy_draft",
                "policy_draft_not_found",
                "policy draft not found",
            ),
            (
                authz_not_found_status(
                    "load_policy_version",
                    "policy_version_not_found",
                    "policy version not found",
                ),
                "load_policy_version",
                "policy_version_not_found",
                "policy version not found",
            ),
            (
                authz_not_found_status(
                    "load_policy_set",
                    "policy_set_not_found",
                    "policy set not found",
                ),
                "load_policy_set",
                "policy_set_not_found",
                "policy set not found",
            ),
            (
                authz_not_found_status(
                    "load_canary",
                    "policy_canary_not_found",
                    "canary not found",
                ),
                "load_canary",
                "policy_canary_not_found",
                "canary not found",
            ),
        ] {
            assert_schema_detail(&status, operation, schema_code, message);
        }
    }

    #[test]
    fn governed_direct_mutation_denials_carry_policy_detail() {
        for (rpc, decision_id) in [
            ("PutAuthzPolicy", "put_authz_policy_disabled"),
            ("CreatePolicyRule", "create_policy_rule_disabled"),
            ("PutRoleBinding", "put_role_binding_disabled"),
            ("PutRelationship", "put_relationship_disabled"),
        ] {
            assert_policy_detail(
                &governed_direct_mutation_status(rpc, decision_id),
                "authz_governed_direct_mutation",
                decision_id,
                &format!(
                    "governed mode: direct {rpc} is disabled; create a policy draft and activate it (or use break-glass governance)"
                ),
            );
        }
    }

    #[tokio::test]
    async fn put_authz_policy_missing_policy_carries_field_violation() {
        let err = svc()
            .put_authz_policy(Request::new(authz_pb::PutAuthzPolicyRequest::default()))
            .await
            .expect_err("missing policy must fail before persistence");

        assert_eq!(err.message(), "policy is required");
        assert_validation_fields(&err, &[("policy", "must include an authz policy")]);
    }

    #[tokio::test]
    async fn put_authz_policy_missing_policy_id_carries_field_violation() {
        let err = svc()
            .put_authz_policy(Request::new(authz_pb::PutAuthzPolicyRequest {
                policy: Some(authz_pb::AuthzPolicyRecord {
                    enabled: true,
                    effect: "allow".to_string(),
                    ..Default::default()
                }),
            }))
            .await
            .expect_err("missing policy id must fail before persistence");

        assert_eq!(err.message(), "policy id is required");
        assert_validation_fields(&err, &[("policy.id", "must be a non-empty policy id")]);
    }

    #[tokio::test]
    async fn put_authz_policy_invalid_effect_carries_field_violation() {
        let err = svc()
            .put_authz_policy(Request::new(authz_pb::PutAuthzPolicyRequest {
                policy: Some(authz_pb::AuthzPolicyRecord {
                    id: "policy-1".to_string(),
                    enabled: true,
                    effect: "maybe".to_string(),
                    ..Default::default()
                }),
            }))
            .await
            .expect_err("invalid policy effect must fail before persistence");

        assert_eq!(
            err.message(),
            "policy effect must be 'allow' or 'deny', got 'maybe'"
        );
        assert_validation_fields(
            &err,
            &[("policy.effect", "must be either 'allow' or 'deny'")],
        );
    }

    #[tokio::test]
    async fn check_access_missing_user_id_carries_field_violation() {
        let err = svc()
            .check_access(Request::new(authz_pb::CheckAccessRequest {
                object: "invoice".to_string(),
                action: "read".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing user_id must fail before policy evaluation");

        assert_eq!(err.message(), "user_id is required");
        assert_validation_fields(&err, &[("user_id", "must be a non-empty user id")]);
    }

    #[tokio::test]
    async fn check_access_missing_object_carries_field_violation() {
        let err = svc()
            .check_access(Request::new(authz_pb::CheckAccessRequest {
                user_id: "user-1".to_string(),
                action: "read".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing object must fail before policy evaluation");

        assert_eq!(err.message(), "object is required");
        assert_validation_fields(&err, &[("object", "must be a non-empty object")]);
    }

    #[tokio::test]
    async fn check_access_missing_action_carries_field_violation() {
        let err = svc()
            .check_access(Request::new(authz_pb::CheckAccessRequest {
                user_id: "user-1".to_string(),
                object: "invoice".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing action must fail before policy evaluation");

        assert_eq!(err.message(), "action is required");
        assert_validation_fields(&err, &[("action", "must be a non-empty action")]);
    }

    #[tokio::test]
    async fn create_role_missing_name_carries_field_violation() {
        let err = svc()
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                tenant_id: "tenant-a".to_string(),
                created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing role name must fail before runtime access");

        assert_eq!(err.message(), "name is required");
        assert_validation_fields(&err, &[("name", "must be a non-empty role name")]);
    }

    #[tokio::test]
    async fn create_role_missing_scope_carries_field_violations() {
        let err = svc()
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "Reader".to_string(),
                created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing tenant scope must fail before runtime access");

        assert_eq!(err.message(), "tenant_id or domain is required");
        assert_validation_fields(
            &err,
            &[
                (
                    "tenant_id",
                    "must include tenant_id or a tenant/project/resource domain",
                ),
                (
                    "domain",
                    "must include tenant_id or a tenant/project/resource domain",
                ),
            ],
        );
    }

    #[tokio::test]
    async fn create_role_missing_created_by_carries_field_violation() {
        let err = svc()
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "Reader".to_string(),
                tenant_id: "tenant-a".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing creator must fail before runtime access");

        assert_eq!(err.message(), "created_by is required");
        assert_validation_fields(&err, &[("created_by", "must be a non-empty creator id")]);
    }

    #[tokio::test]
    async fn create_role_invalid_created_by_carries_field_violation() {
        let err = svc()
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "Reader".to_string(),
                tenant_id: "tenant-a".to_string(),
                created_by: "not-a-uuid".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("invalid creator UUID must fail before runtime access");

        assert_eq!(err.message(), "created_by must be a UUID");
        assert_validation_fields(&err, &[("created_by", "must be a UUID")]);
    }

    #[tokio::test]
    async fn create_role_rejects_reserved_platform_authority_labels() {
        for (role_code, name) in [
            ("platform_admin", "Tenant operator"),
            ("udb:platform_admin", "Tenant operator"),
            ("tenant_operator", "superadmin"),
            ("tenant_operator", "super_admin"),
        ] {
            let err = svc()
                .create_role(Request::new(authz_pb::CreateRoleRequest {
                    name: name.to_string(),
                    role_code: role_code.to_string(),
                    tenant_id: "tenant-a".to_string(),
                    created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                    ..Default::default()
                }))
                .await
                .expect_err("tenant role creation must not mint platform authority");

            assert_permission_policy_detail(
                &err,
                "create_role",
                "reserved_platform_role_authority_required",
                "reserved platform roles can only be provisioned by the trusted offline bootstrap",
            );
        }
    }

    #[tokio::test]
    async fn owner_role_grant_requires_an_owner_or_cross_tenant_admin() {
        use crate::runtime::service::method_security::{
            scope_claim_context_for_test, test_claim_context,
        };
        let check = |roles: &[&str], role: &'static str| {
            let ctx =
                test_claim_context("caller", "tenant-a", "", &["udb:authz:assign-role"], roles);
            scope_claim_context_for_test(ctx, async move {
                require_owner_claim_for_owner_role(role, "assign_role")
            })
        };
        let refused = check(&[], "organization_owner")
            .await
            .expect_err("a role administrator alone cannot mint a tenant owner");
        assert!(
            refused.message().contains("organization_owner"),
            "{}",
            refused.message()
        );
        check(&[], "Organization_Owner")
            .await
            .expect_err("the role code is matched case-insensitively");
        check(&["organization_owner"], "organization_owner")
            .await
            .expect("an owner may grant owner in its tenant");
        check(&["platform_admin"], "organization_owner")
            .await
            .expect("a cross-tenant admin may grant owner");
        check(&[], "doctor")
            .await
            .expect("other roles are unaffected");
    }

    const ROLE_TOKEN_SCOPE_REFUSAL: &str =
        "must not be a wildcard, admin, owner, platform or token-exchange scope";

    #[test]
    fn role_token_scopes_are_trimmed_deduplicated_and_order_preserving() {
        let raw = [" udb:authn:manage-grants ", "udb:read", "UDB:READ"].map(str::to_string);
        assert_eq!(
            validated_role_token_scopes(&raw).unwrap(),
            vec![
                "udb:authn:manage-grants".to_string(),
                "udb:read".to_string()
            ]
        );
        assert!(validated_role_token_scopes(&[]).unwrap().is_empty());
    }

    #[tokio::test]
    async fn role_scopes_beyond_the_callers_own_need_the_delegation_scope() {
        use crate::runtime::service::method_security::{
            scope_claim_context_for_test, test_claim_context,
        };
        let check = |held: &'static [&'static str]| {
            scope_claim_context_for_test(
                test_claim_context("hospital-it", "tenant-a", "", held, &[]),
                async {
                    require_role_scopes_approvable(
                        &["app:report.sign".to_string(), "app:kept".to_string()],
                        &["app:kept".to_string()],
                    )
                },
            )
        };
        let refused = check(&["udb:authz:update-role"])
            .await
            .expect_err("a role manager without the scope or the delegation");
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        assert!(refused.message().contains("app:report.sign"));
        assert!(!refused.message().contains("app:kept"));
        assert!(refused.message().contains(DELEGATE_ROLE_SCOPES_SCOPE));
        for held in [
            &["udb:authz:update-role", "udb:authz:delegate-role-scopes"][..],
            &["udb:authz:update-role", "app:report.sign"][..],
            &["udb:admin"][..],
        ] {
            check(held).await.expect("holder, delegate or admin");
        }
        // The delegation is about roles only.
        scope_claim_context_for_test(
            test_claim_context(
                "it",
                "tenant-a",
                "",
                &["udb:authz:delegate-role-scopes"],
                &[],
            ),
            async {
                super::super::grants::require_caller_holds_scopes(&["udb:read".to_string()], &[])
            },
        )
        .await
        .expect_err("a grant still needs the scope itself");
    }

    #[test]
    fn role_token_scopes_refuse_admin_wildcard_platform_exchange_and_empty() {
        for scope in [
            "udb:admin",
            "udb:*",
            "*",
            "udb:auth:admin",
            "udb:platform_admin",
            "foo:*",
            "udb:read*",
            "tenant:owner",
            "udb:authn:exchange-tenant-token",
            "udb:token:delegate",
        ] {
            let err = validated_role_token_scopes(&["udb:read".to_string(), scope.to_string()])
                .expect_err(scope);
            assert_validation_fields(&err, &[("token_scopes", ROLE_TOKEN_SCOPE_REFUSAL)]);
        }
        for (scopes, description) in [
            (vec![String::new()], "every scope must be non-empty"),
            (vec!["  ".to_string()], "every scope must be non-empty"),
            (
                vec!["a".repeat(121)],
                "every scope must be at most 120 characters with no whitespace or control characters",
            ),
            (
                (0..129).map(|i| format!("app:scope{i}")).collect(),
                "must contain at most 128 distinct scopes",
            ),
            (
                (0..70)
                    .map(|i| format!("app:{i:03}{}", "x".repeat(113)))
                    .collect(),
                "must be at most 7680 characters together",
            ),
        ] {
            let err = validated_role_token_scopes(&scopes).expect_err(description);
            assert_validation_fields(&err, &[("token_scopes", description)]);
        }
    }

    #[tokio::test]
    async fn create_role_refuses_forbidden_token_scope_before_runtime_access() {
        let err = svc()
            .create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "Doctor".to_string(),
                role_code: "doctor".to_string(),
                tenant_id: "tenant-a".to_string(),
                created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                token_scopes: vec!["udb:authn:manage-grants".to_string(), "udb:*".to_string()],
                ..Default::default()
            }))
            .await
            .expect_err("a role must not confer a wildcard scope");
        assert_validation_fields(&err, &[("token_scopes", ROLE_TOKEN_SCOPE_REFUSAL)]);
    }

    #[tokio::test]
    async fn update_role_refuses_forbidden_token_scope_before_postgres_access() {
        let err = svc()
            .update_role(Request::new(authz_pb::UpdateRoleRequest {
                role_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                updated_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                token_scopes: vec!["udb:admin".to_string()],
                ..Default::default()
            }))
            .await
            .expect_err("a role must not confer the admin scope");
        assert_validation_fields(&err, &[("token_scopes", ROLE_TOKEN_SCOPE_REFUSAL)]);
    }

    #[tokio::test]
    async fn create_role_created_by_mismatch_carries_policy_detail() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "role-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let req = Request::new(authz_pb::CreateRoleRequest {
            name: "Reader".to_string(),
            tenant_id: "tenant-a".to_string(),
            created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().create_role(req),
        )
        .await
        .expect_err("created_by mismatch must fail before runtime access");

        assert_permission_policy_detail(
            &err,
            "create_role",
            "created_by_caller_mismatch",
            "created_by must match the authenticated caller",
        );
    }

    #[tokio::test]
    async fn assign_role_missing_identity_carries_field_violations() {
        let err = svc()
            .assign_role(Request::new(authz_pb::AssignRoleRequest::default()))
            .await
            .expect_err("missing assignment identity must fail before runtime access");

        assert_eq!(
            err.message(),
            "user_id (or principal_id) and role_id are required"
        );
        assert_validation_fields(
            &err,
            &[
                (
                    "user_id",
                    "must include user_id or principal_id for the role binding",
                ),
                (
                    "principal_id",
                    "must include user_id or principal_id for the role binding",
                ),
                ("role_id", "must be a non-empty role id"),
            ],
        );
    }

    #[tokio::test]
    async fn assign_role_group_missing_principal_id_carries_field_violation() {
        let err = svc()
            .assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id: "external-group".to_string(),
                role_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                principal_kind: authz_entity_pb::PrincipalKind::Group as i32,
                ..Default::default()
            }))
            .await
            .expect_err("group binding without principal_id must fail before runtime access");

        assert_eq!(
            err.message(),
            "group role bindings require an explicit principal_id (IdP/SCIM group mapping)"
        );
        assert_validation_fields(
            &err,
            &[("principal_id", "must be explicit for group role bindings")],
        );
    }

    #[tokio::test]
    async fn assign_role_missing_assigned_by_carries_field_violation() {
        let err = svc()
            .assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                role_id: "3d89cab2-1b72-46c8-9577-4a09d3a08848".to_string(),
                tenant_id: "tenant-a".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing assigner must fail before runtime access");

        assert_eq!(err.message(), "assigned_by is required");
        assert_validation_fields(&err, &[("assigned_by", "must be a non-empty assigner id")]);
    }

    /// A tenant-scoped credential holding the method scope could create a role,
    /// an assignment or a policy rule inside ANOTHER tenant: the handlers bound
    /// only the actor to the claim and took the resource scope from the body.
    /// Writing authorization state across that boundary grants access there.
    #[tokio::test]
    async fn authz_writes_cannot_target_another_tenant() {
        let claim = || {
            crate::runtime::service::method_security::test_claim_context(
                "role-admin",
                "tenant-a",
                "",
                &["udb:authz:admin"],
                &[],
            )
        };

        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            claim(),
            svc().create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "ops".to_string(),
                tenant_id: "tenant-b".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("create_role into a foreign tenant must be refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            claim(),
            svc().assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                role_id: "3d89cab2-1b72-46c8-9577-4a09d3a08848".to_string(),
                tenant_id: "tenant-b".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("assign_role into a foreign tenant must be refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            claim(),
            svc().create_policy_rule(Request::new(authz_pb::CreatePolicyRuleRequest {
                subject: "user:1".to_string(),
                effect: 1,
                tenant_id: "tenant-b".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("create_policy_rule into a foreign tenant must be refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    /// The caller's OWN tenant is unaffected - the guard binds the boundary, it
    /// does not block ordinary use. (The call still fails later for want of a
    /// runtime; what matters is that it is not refused as cross-tenant.)
    #[tokio::test]
    async fn authz_writes_in_the_callers_own_tenant_are_not_refused_as_cross_tenant() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "role-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().create_role(Request::new(authz_pb::CreateRoleRequest {
                name: "ops".to_string(),
                tenant_id: "tenant-a".to_string(),
                ..Default::default()
            })),
        )
        .await
        .expect_err("no runtime is wired in this unit context");
        assert_ne!(
            err.code(),
            tonic::Code::PermissionDenied,
            "a same-tenant write must not be refused as cross-tenant: {err:?}"
        );
    }

    #[tokio::test]
    async fn assign_role_unknown_principal_kind_carries_field_violation() {
        for principal_kind in [-1, i32::MAX] {
            let err = svc()
                .assign_role(Request::new(authz_pb::AssignRoleRequest {
                    principal_kind,
                    tenant_id: "tenant-a".to_string(),
                    ..Default::default()
                }))
                .await
                .expect_err("unknown principal kind must fail before runtime access");
            assert_validation_fields(
                &err,
                &[("principal_kind", "must be a declared PrincipalKind value")],
            );
        }
    }

    #[tokio::test]
    async fn assign_role_assigned_by_mismatch_carries_policy_detail() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "role-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let req = Request::new(authz_pb::AssignRoleRequest {
            user_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
            role_id: "3d89cab2-1b72-46c8-9577-4a09d3a08848".to_string(),
            tenant_id: "tenant-a".to_string(),
            assigned_by: "4b0d3c76-16d1-4c91-9831-d62a25d6e37b".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().assign_role(req),
        )
        .await
        .expect_err("assigned_by mismatch must fail before runtime access");

        assert_permission_policy_detail(
            &err,
            "assign_role",
            "assigned_by_caller_mismatch",
            "assigned_by must match the authenticated caller",
        );
    }

    #[tokio::test]
    async fn assign_role_missing_scope_carries_field_violations() {
        let err = svc()
            .assign_role(Request::new(authz_pb::AssignRoleRequest {
                user_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                role_id: "3d89cab2-1b72-46c8-9577-4a09d3a08848".to_string(),
                assigned_by: "4b0d3c76-16d1-4c91-9831-d62a25d6e37b".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing assignment scope must fail before runtime access");

        assert_eq!(err.message(), "tenant_id or domain is required");
        assert_validation_fields(
            &err,
            &[
                (
                    "tenant_id",
                    "must include tenant_id or a tenant/project/resource domain",
                ),
                (
                    "domain",
                    "must include tenant_id or a tenant/project/resource domain",
                ),
            ],
        );
    }

    #[tokio::test]
    async fn create_policy_rule_missing_subject_carries_field_violation() {
        let err = svc()
            .create_policy_rule(Request::new(authz_pb::CreatePolicyRuleRequest {
                domain: "tenant:tenant-a".to_string(),
                object: "invoice".to_string(),
                action: "read".to_string(),
                created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing policy subject must fail before runtime access");

        assert_eq!(err.message(), "subject is required");
        assert_validation_fields(&err, &[("subject", "must be a non-empty policy subject")]);
    }

    #[tokio::test]
    async fn create_policy_rule_missing_effect_carries_field_violation() {
        let err = svc()
            .create_policy_rule(Request::new(authz_pb::CreatePolicyRuleRequest {
                subject: "user:reader".to_string(),
                domain: "tenant:tenant-a".to_string(),
                object: "invoice".to_string(),
                action: "read".to_string(),
                created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing policy effect must fail before runtime access");

        assert_eq!(err.message(), "policy effect is required");
        assert_validation_fields(&err, &[("effect", "must be either ALLOW or DENY")]);
    }

    #[tokio::test]
    async fn create_policy_rule_created_by_mismatch_carries_policy_detail() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "policy-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let req = Request::new(authz_pb::CreatePolicyRuleRequest {
            subject: "user:reader".to_string(),
            domain: "tenant:tenant-a".to_string(),
            object: "invoice".to_string(),
            action: "read".to_string(),
            effect: authz_entity_pb::PolicyEffect::Allow as i32,
            created_by: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().create_policy_rule(req),
        )
        .await
        .expect_err("created_by mismatch must fail before runtime access");

        assert_permission_policy_detail(
            &err,
            "create_policy_rule",
            "created_by_caller_mismatch",
            "created_by must match the authenticated caller",
        );
    }

    #[tokio::test]
    async fn list_user_permissions_missing_user_id_carries_field_violation() {
        let err = svc()
            .list_user_permissions(Request::new(authz_pb::ListUserPermissionsRequest::default()))
            .await
            .expect_err("missing user_id must fail before snapshot access");

        assert_eq!(err.message(), "user_id is required");
        assert_validation_fields(&err, &[("user_id", "must be a non-empty user id")]);
    }

    #[tokio::test]
    async fn get_role_missing_lookup_carries_field_violations() {
        let err = svc()
            .get_role(Request::new(authz_pb::GetRoleRequest::default()))
            .await
            .expect_err("missing role lookup must fail before Postgres access");

        assert_eq!(err.message(), "role_id or role_code is required");
        assert_validation_fields(
            &err,
            &[
                ("role_id", "must include role_id or role_code"),
                ("role_code", "must include role_id or role_code"),
            ],
        );
    }

    #[tokio::test]
    async fn update_role_missing_updated_by_carries_field_violation() {
        let err = svc()
            .update_role(Request::new(authz_pb::UpdateRoleRequest {
                role_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing updater must fail before Postgres access");

        assert_eq!(err.message(), "updated_by is required");
        assert_validation_fields(&err, &[("updated_by", "must be a non-empty updater id")]);
    }

    #[tokio::test]
    async fn delete_role_missing_deleted_by_carries_field_violation() {
        let err = svc()
            .delete_role(Request::new(authz_pb::DeleteRoleRequest {
                role_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing deleter must fail before Postgres access");

        assert_eq!(err.message(), "deleted_by is required");
        assert_validation_fields(&err, &[("deleted_by", "must be a non-empty deleter id")]);
    }

    #[tokio::test]
    async fn revoke_role_missing_user_role_id_carries_field_violation() {
        let err = svc()
            .revoke_role(Request::new(authz_pb::RevokeRoleRequest::default()))
            .await
            .expect_err("missing user_role_id must fail before runtime access");

        assert_eq!(err.message(), "user_role_id is required");
        assert_validation_fields(
            &err,
            &[(
                "user_role_id",
                "must be a non-empty user-role assignment id",
            )],
        );
    }

    #[tokio::test]
    async fn revoke_role_revoked_by_mismatch_carries_policy_detail() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "role-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let request = Request::new(authz_pb::RevokeRoleRequest {
            user_role_id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
            revoked_by: "4b0d3c76-16d1-4c91-9831-d62a25d6e37b".to_string(),
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().revoke_role(request),
        )
        .await
        .expect_err("revoked_by mismatch must fail before runtime access");
        assert_permission_policy_detail(
            &err,
            "revoke_role",
            "revoked_by_caller_mismatch",
            "revoked_by must match the authenticated caller",
        );
    }

    #[tokio::test]
    async fn get_policy_rule_missing_policy_id_carries_field_violation() {
        let err = svc()
            .get_policy_rule(Request::new(authz_pb::GetPolicyRuleRequest::default()))
            .await
            .expect_err("missing policy id must fail before lookup");

        assert_eq!(err.message(), "policy_id is required");
        assert_validation_fields(&err, &[("policy_id", "must be a non-empty policy id")]);
    }

    #[tokio::test]
    async fn delete_policy_rule_missing_policy_id_carries_field_violation() {
        let err = svc()
            .delete_policy_rule(Request::new(authz_pb::DeletePolicyRuleRequest::default()))
            .await
            .expect_err("missing policy id must fail before delete");

        assert_eq!(err.message(), "policy_id is required");
        assert_validation_fields(&err, &[("policy_id", "must be a non-empty policy id")]);
    }

    #[tokio::test]
    async fn get_native_access_missing_tenant_id_carries_field_violation() {
        let err = svc()
            .get_native_access(Request::new(authz_pb::NativeAccessRequest {
                principal: Some(authz_pb::Principal {
                    subject: "user-1".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .expect_err("missing native-access tenant must fail before decision evaluation");

        assert_eq!(err.message(), "tenant_id is required");
        assert_validation_fields(&err, &[("tenant_id", "must be a non-empty tenant id")]);
    }

    #[tokio::test]
    async fn get_policy_bundle_missing_tenant_id_carries_field_violation() {
        let err = svc()
            .get_policy_bundle(Request::new(authz_pb::PolicyBundleRequest::default()))
            .await
            .expect_err("missing bundle tenant must fail before signing config access");

        assert_eq!(err.message(), "tenant_id is required for a policy bundle");
        assert_validation_fields(
            &err,
            &[(
                "tenant_id",
                "must be a non-empty tenant id for a policy bundle",
            )],
        );
    }

    #[test]
    fn policy_tenant_boundary_refuses_wildcard_and_foreign_tenants() {
        // Unrestricted (cross-tenant admin / in-process) may write any tenant.
        assert!(check_policy_tenant_boundary(None, "*", "put_authz_policy").is_ok());
        assert!(check_policy_tenant_boundary(None, "", "put_authz_policy").is_ok());
        // A tenant-bound caller writes only its own tenant.
        assert!(
            check_policy_tenant_boundary(Some("tenant-a"), "tenant-a", "put_authz_policy").is_ok()
        );
        for bad in ["", "  ", "*", "tenant-b"] {
            let err = check_policy_tenant_boundary(Some("tenant-a"), bad, "put_authz_policy")
                .expect_err("tenant-bound caller must not write a wildcard/foreign tenant policy");
            assert_eq!(err.code(), Code::PermissionDenied, "tenant {bad:?}");
        }
        // A claim without a tenant fails closed.
        assert!(check_policy_tenant_boundary(Some(""), "tenant-a", "put_authz_policy").is_err());
    }

    #[test]
    fn policy_overwrite_boundary_refuses_foreign_owned_ids() {
        assert!(
            check_policy_overwrite_boundary(Some("tenant-a"), None, "put_authz_policy").is_ok()
        );
        assert!(
            check_policy_overwrite_boundary(Some("tenant-a"), Some("tenant-a"), "put_authz_policy")
                .is_ok()
        );
        let err =
            check_policy_overwrite_boundary(Some("tenant-a"), Some("tenant-b"), "put_authz_policy")
                .expect_err("a foreign-owned policy id must not be overwritten");
        assert_permission_policy_detail(
            &err,
            "put_authz_policy",
            "policy_id_owned_by_another_tenant",
            "policy id is already in use outside the caller's tenant",
        );
        // A global (empty-tenant) row is not the caller's either.
        assert!(
            check_policy_overwrite_boundary(Some("tenant-a"), Some(""), "put_authz_policy")
                .is_err()
        );
        assert!(
            check_policy_overwrite_boundary(None, Some("tenant-b"), "put_authz_policy").is_ok()
        );
    }

    #[test]
    fn create_policy_rule_tenant_domain_is_stored_normalized() {
        let id = "9f1c2d3e-0000-4000-8000-000000000001";
        assert_eq!(normalized_policy_tenant("", &format!("tenant:{id}")), id);
        assert_eq!(normalized_policy_tenant("", &format!(" tenant: {id} ")), id);
        assert_eq!(normalized_policy_tenant(id, "tenant:other"), id);
        assert_eq!(normalized_policy_tenant("", id), id);
        // Other domain shapes are not reinterpreted as a tenant.
        assert_eq!(
            normalized_policy_tenant("", "project:billing"),
            "project:billing"
        );
    }

    #[test]
    fn create_policy_rule_domain_column_is_stored_normalized() {
        let id = "9f1c2d3e-0000-4000-8000-000000000001";
        let stored = |tenant_id: &str, domain: &str| {
            normalized_policy_domain(domain, &normalized_policy_tenant(tenant_id, domain))
        };
        assert_eq!(
            stored("", &format!(" tenant: {id} ")),
            format!("tenant:{id}")
        );
        assert_eq!(stored("", &format!("tenant:{id}")), format!("tenant:{id}"));
        // The body tenant wins, and the domain column follows it.
        assert_eq!(stored(id, "tenant:other"), format!("tenant:{id}"));
        // Non-tenant shapes are trimmed, not reinterpreted.
        assert_eq!(stored("", " project:billing "), "project:billing");
        assert_eq!(stored(id, "*"), "*");
    }

    #[tokio::test]
    async fn put_authz_policy_refuses_wildcard_tenant_for_tenant_bound_caller() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "policy-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        for tenant in ["", "*"] {
            let req = Request::new(authz_pb::PutAuthzPolicyRequest {
                policy: Some(authz_pb::AuthzPolicyRecord {
                    id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                    enabled: true,
                    effect: "allow".to_string(),
                    tenant: tenant.to_string(),
                    resource: "*".to_string(),
                    action: "*".to_string(),
                    ..Default::default()
                }),
            });
            let err = crate::runtime::service::method_security::scope_claim_context_for_test(
                ctx.clone(),
                svc().put_authz_policy(req),
            )
            .await
            .expect_err("a tenant-bound caller must not write an every-tenant policy");
            assert_eq!(err.code(), Code::PermissionDenied, "tenant {tenant:?}");
        }
        let req = Request::new(authz_pb::PutAuthzPolicyRequest {
            policy: Some(authz_pb::AuthzPolicyRecord {
                id: "2a75f9e0-11b2-4625-80a3-1f47e4b45151".to_string(),
                enabled: true,
                effect: "allow".to_string(),
                tenant: "tenant-b".to_string(),
                ..Default::default()
            }),
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().put_authz_policy(req),
        )
        .await
        .expect_err("a tenant-bound caller must not write another tenant's policy");
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    #[tokio::test]
    async fn create_policy_rule_refuses_wildcard_domain_for_tenant_bound_caller() {
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "policy-admin",
            "tenant-a",
            "",
            &["udb:authz:admin"],
            &[],
        );
        let req = Request::new(authz_pb::CreatePolicyRuleRequest {
            subject: "*".to_string(),
            domain: "*".to_string(),
            object: "*".to_string(),
            action: "*".to_string(),
            effect: authz_entity_pb::PolicyEffect::Allow as i32,
            ..Default::default()
        });
        let err = crate::runtime::service::method_security::scope_claim_context_for_test(
            ctx,
            svc().create_policy_rule(req),
        )
        .await
        .expect_err("a '*' domain applies to every tenant");
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    #[tokio::test]
    async fn check_access_principal_ignores_body_roles_and_identity() {
        // A policy granting the `admin` role delete on invoices in tenant-a.
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        snap.policies.push(AuthzPolicy {
            id: "admin-delete".to_string(),
            effect: Effect::Allow,
            tenant: "tenant-a".to_string(),
            role: "admin".to_string(),
            action: "Delete".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        snap.policies.push(AuthzPolicy {
            id: "victim-direct".to_string(),
            effect: Effect::Allow,
            tenant: "tenant-a".to_string(),
            subject: "victim".to_string(),
            action: "Delete".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        let ctx = crate::runtime::service::method_security::test_claim_context(
            "mallory",
            "tenant-a",
            "",
            &["udb:read"],
            &[],
        );
        // What a forged body would have produced before the fix.
        let forged = Principal {
            principal_id: "victim".to_string(),
            subject: "mallory".to_string(),
            service_identity: "victim".to_string(),
            tenant_id: "tenant-a".to_string(),
            roles: vec!["admin".to_string()],
            ..Default::default()
        };
        let bound = bind_principal_to_claim(ctx.to_principal());
        assert!(
            bound.roles.is_empty(),
            "roles come from the binding snapshot"
        );
        assert_eq!(bound.principal_id, "mallory");
        assert!(bound.service_identity.is_empty());

        let service = svc();
        let resource = ResourceRef::message("invoice");
        let attrs = BTreeMap::new();
        assert!(
            service
                .decide_with_snapshot(&snap, &forged, &resource, "Delete", "", &attrs)
                .await
                .allowed,
            "control: the forged principal would have been allowed"
        );
        assert!(
            !service
                .decide_with_snapshot(&snap, &bound, &resource, "Delete", "", &attrs)
                .await
                .allowed,
            "the claim-bound principal must not inherit body roles or identities"
        );
    }
}

#[cfg(test)]
mod fair_admission_tests {
    use super::*;

    /// Tier-0 #1: with a wired `ChannelManager`, the hot authz decision path
    /// acquires a per-tenant `Admin` fair-admission permit (held across the
    /// decision). Without channels (bare/test construction) it degrades to a
    /// no-op permit so callers are admitted unchanged.
    #[tokio::test]
    async fn admit_acquires_permit_when_channels_wired() {
        // Bare construction: no channels → admit without a permit (no-op).
        let bare = AuthzServiceImpl::new(AuthzSnapshot::default());
        let none = bare
            .admit("tenant-a")
            .await
            .expect("bare admit must never reject");
        assert!(
            none.is_none(),
            "no channels wired ⇒ admit must return None (no-op, callers still admitted)"
        );

        // Wired construction: a real ChannelManager → admit acquires a permit.
        let svc = AuthzServiceImpl::new(AuthzSnapshot::default())
            .with_channels(Some(ChannelManager::from_env()));
        let permit = svc
            .admit("tenant-a")
            .await
            .expect("Admin channel has capacity ⇒ permit must be granted");
        assert!(
            permit.is_some(),
            "channels wired + capacity available ⇒ admit must hold a ChannelPermit"
        );
    }
}
