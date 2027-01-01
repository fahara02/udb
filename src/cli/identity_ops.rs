//! Declarative identity reconciliation through the canonical native services.
//! Account/grant/key responses remain authoritative. Local output receipts only
//! prevent repeating a one-time secret operation; a pending outcome is refused.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};
use udb::proto::udb::core::apikey::entity::v1 as key_entity;
use udb::proto::udb::core::apikey::services::v1 as key_pb;
use udb::proto::udb::core::apikey::services::v1::api_key_service_client::ApiKeyServiceClient;
use udb::proto::udb::core::authn::entity::v1 as user_pb;
use udb::proto::udb::core::authn::services::v1 as authn_pb;
use udb::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;
use udb::proto::udb::core::authz::services::v1 as authz_pb;
use udb::proto::udb::core::authz::services::v1::authz_service_client::AuthzServiceClient;
use udb::proto::udb::core::common::v1 as common;

const MAX_ACCOUNTS: usize = 128;
const MAX_KEYS: usize = 32;
const MAX_PAGES: usize = 1024;
/// The longest overlap a declared key rotation may ask for (the server's cap).
const MAX_OVERLAP_SECS: u32 = 7 * 24 * 60 * 60;
/// The home-grant scope that lets an account exchange into another tenant; a
/// membership can never carry it.
const EXCHANGE_SCOPE: &str = "udb:authn:exchange-tenant-token";
const DEFAULT_MEMBERSHIP_DAYS: u64 = 365;
/// A declared membership this close to its end is approved again.
const MEMBERSHIP_RENEW_SECS: i64 = 30 * 24 * 60 * 60;
const SELECTOR_KINDS: &[&str] = &["SPIFFE_URI", "DNS_SAN", "SUBJECT_CN", "FINGERPRINT_SHA256"];

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SecretRef {
    #[serde(default)]
    env: String,
    #[serde(default)]
    file: String,
    /// Create the file with a random password when it does not exist yet. An
    /// existing file is never changed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    generate: bool,
}

// No Debug/Serialize implementation: a resolved credential never enters a report.
pub(super) struct Secret(String);

impl Secret {
    pub(super) fn expose(self) -> String {
        self.0
    }
}

impl SecretRef {
    /// Whether [`Self::resolve`] would have to create the password file.
    pub(super) fn pending(&self, base: &Path) -> bool {
        self.generate
            && !self.file.is_empty()
            && fs::symlink_metadata(base.join(&self.file)).is_err()
    }

    pub(super) fn absolute_file(&mut self, base: &Path) -> Result<(), String> {
        if !self.file.is_empty() {
            self.file = base
                .join(&self.file)
                .to_str()
                .ok_or("password reference path is not valid UTF-8")?
                .to_string();
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<(), String> {
        if self.generate && self.file.is_empty() {
            return Err("password_ref with generate: true needs a file".into());
        }
        if self.env.is_empty() == self.file.is_empty()
            || (!self.env.is_empty()
                && (!self
                    .env
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || self.env.as_bytes()[0].is_ascii_digit()))
        {
            return Err("password_ref requires exactly one valid env or file reference".into());
        }
        Ok(())
    }

    pub(super) fn resolve(&self, base: &Path) -> Result<Secret, String> {
        self.validate()?;
        if self.pending(base) {
            // One character of each class the default password policy asks for.
            let password = format!("Aa1!{}", super::keygen::generated_secret());
            super::private_file::publish(&base.join(&self.file), password.as_bytes())?;
        }
        let raw = if !self.env.is_empty() {
            std::env::var(&self.env).map_err(|_| "password environment reference is unavailable")?
        } else {
            read_private(&base.join(&self.file), 4096)?
        };
        let raw = raw.trim_end_matches(['\r', '\n']).to_string();
        if raw.is_empty() || raw.len() > 4096 || raw.chars().any(char::is_control) {
            return Err("password reference must contain one nonempty bounded line".into());
        }
        udb::runtime::authn::PasswordPolicy::from_env()
            .validate(&raw)
            .map_err(|_| "password reference does not satisfy the local password policy")?;
        Ok(Secret(raw))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProvisionAccount {
    username: String,
    email: String,
    password_ref: SecretRef,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeclaredKey {
    name: String,
    scopes: Vec<String>,
    secret_output: String,
    // Explicit old prefix, never a boolean that would rotate on every apply.
    #[serde(default)]
    rotate_from: String,
    /// Seconds the `rotate_from` key keeps working after the rotation; 0 ends
    /// it at once.
    #[serde(default, skip_serializing_if = "is_zero")]
    overlap_seconds: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

/// Where else an account may act: `all` (every tenant, now and new; platform
/// admin only) or a list of tenant ids.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum DeclaredTenants {
    Every(String),
    Listed(Vec<String>),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeclaredBinding {
    selector_kind: String,
    selector_value: String,
    /// A subset of the account's scopes; empty means the whole grant.
    #[serde(default)]
    scopes: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeclaredAccount {
    #[serde(default)]
    pub(super) account: String,
    pub(super) identity: String,
    #[serde(default)]
    pub(super) project: String,
    pub(super) scopes: Vec<String>,
    #[serde(default)]
    pub(super) reason: String,
    #[serde(default)]
    provision: Option<ProvisionAccount>,
    #[serde(default)]
    api_keys: Vec<DeclaredKey>,
    /// Role ids, names or codes. Absent: role bindings are not looked at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    roles: Option<Vec<String>>,
    /// Absent: certificate bindings are not looked at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cert_bindings: Option<Vec<DeclaredBinding>>,
    /// Absent: tenant memberships are not looked at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tenants: Option<DeclaredTenants>,
    /// What the account may do in those tenants; absent means its scopes
    /// without the exchange scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tenant_scopes: Option<Vec<String>>,
    /// Lifetime of each approval, 1-365 days (default 365).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tenants_expire_in_days: Option<u64>,
}

impl DeclaredAccount {
    pub(super) fn declared_roles(&self) -> impl Iterator<Item = String> + '_ {
        self.roles.iter().flatten().cloned()
    }

    /// The `up` bridge serializes several declarations into one temporary file.
    /// Preserve each declaration's original reference base before that move.
    pub(super) fn resolve_file_references(&mut self, base: &Path) -> Result<(), String> {
        let absolute = |value: &str| {
            base.join(value)
                .to_str()
                .map(str::to_string)
                .ok_or_else(|| "identity reference path is not valid UTF-8".to_string())
        };
        if let Some(provision) = &mut self.provision {
            provision.password_ref.absolute_file(base)?;
        }
        for key in &mut self.api_keys {
            key.secret_output = absolute(&key.secret_output)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IdentityFile {
    #[serde(default)]
    pub(super) tenant: String,
    pub(super) service_accounts: Vec<DeclaredAccount>,
}

#[derive(Debug, Clone, Serialize)]
struct LiveGrant {
    account: String,
    identity: String,
    project: String,
    scopes: Vec<String>,
    active: bool,
    revision: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum IdentityStep {
    Unchanged,
    Create,
    Transfer {
        from: String,
        expected_revision: i64,
    },
    RotateIdentity {
        expected_revision: i64,
    },
    ReplaceScopes {
        expected_revision: i64,
    },
    Refused {
        reason: String,
        detail: String,
    },
}

fn sorted_scopes(scopes: &[String]) -> Vec<String> {
    let mut out: Vec<_> = scopes
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .collect();
    out.sort();
    out.dedup();
    out
}

fn checked_scopes(requested: &[String], approved: &[String]) -> Result<Vec<String>, String> {
    if approved.is_empty()
        || approved
            .iter()
            .chain(requested)
            .any(|s| s.trim().is_empty())
    {
        return Err("scope lists must contain nonempty entries".into());
    }
    udb::runtime::service::validate_declared_service_scopes(requested, approved)
        .map_err(|_| "service scopes are forbidden or outside the declared grant".into())
}

fn plan_identity(
    d: &DeclaredAccount,
    live: &[LiveGrant],
    allow_transfer: bool,
) -> Vec<IdentityStep> {
    let own = live.iter().find(|g| g.account == d.account);
    let holder = live
        .iter()
        .find(|g| g.identity == d.identity && g.account != d.account);
    let differ = |g: &LiveGrant| {
        sorted_scopes(&g.scopes) != sorted_scopes(&d.scopes) || g.project != d.project
    };
    match (own, holder) {
        (Some(g), _) if !g.active => vec![IdentityStep::Refused {
            reason: "grant_revoked".into(),
            detail: "a revoked grant is final; use a new service account".into(),
        }],
        (Some(_), Some(_)) => vec![IdentityStep::Refused {
            reason: "UDB_GRANT_OWNED_BY_OTHER".into(),
            detail: "the account and identity already hold different grants".into(),
        }],
        (Some(g), None) => {
            let mut steps = vec![];
            if g.identity != d.identity {
                steps.push(IdentityStep::RotateIdentity {
                    expected_revision: g.revision,
                });
            }
            if differ(g) {
                steps.push(IdentityStep::ReplaceScopes {
                    expected_revision: g.revision,
                });
            }
            if steps.is_empty() {
                steps.push(IdentityStep::Unchanged);
            }
            steps
        }
        (None, Some(_)) if !allow_transfer => vec![IdentityStep::Refused {
            reason: "UDB_GRANT_OWNED_BY_OTHER".into(),
            detail: "an explicit --allow-transfer is required".into(),
        }],
        (None, Some(g)) => {
            let mut steps = vec![IdentityStep::Transfer {
                from: g.account.clone(),
                expected_revision: g.revision,
            }];
            if differ(g) {
                steps.push(IdentityStep::ReplaceScopes {
                    expected_revision: g.revision + 1,
                });
            }
            steps
        }
        (None, None) => vec![IdentityStep::Create],
    }
}

fn bounded_field(s: &str, max: usize, name: &str, empty: bool) -> Result<(), String> {
    if (!empty && s.is_empty()) || s != s.trim() || s.len() > max || s.chars().any(char::is_control)
    {
        Err(format!("invalid {name}"))
    } else {
        Ok(())
    }
}

fn canonical_uuid(s: &str) -> Result<(), String> {
    if uuid::Uuid::parse_str(s)
        .map(|id| id.to_string())
        .ok()
        .as_deref()
        != Some(s)
    {
        return Err("account must be a canonical server-assigned UUID".into());
    }
    Ok(())
}

fn membership_scopes(d: &DeclaredAccount) -> Vec<String> {
    match &d.tenant_scopes {
        Some(scopes) => scopes.clone(),
        None => d
            .scopes
            .iter()
            .filter(|scope| !scope.trim().eq_ignore_ascii_case(EXCHANGE_SCOPE))
            .cloned()
            .collect(),
    }
}

fn validate_tenants(d: &DeclaredAccount, home: &str) -> Result<(), String> {
    let Some(tenants) = &d.tenants else {
        if d.tenant_scopes.is_some() || d.tenants_expire_in_days.is_some() {
            return Err("tenant_scopes and tenants_expire_in_days need tenants".into());
        }
        return Ok(());
    };
    match tenants {
        DeclaredTenants::Every(word) if word != "all" => {
            return Err("tenants is `all` or a list of tenant ids".into());
        }
        DeclaredTenants::Every(_) => {}
        DeclaredTenants::Listed(ids) => {
            let mut seen = BTreeSet::new();
            for id in ids {
                canonical_uuid(id).map_err(|_| "tenants entries must be canonical tenant UUIDs")?;
                if id == home || !seen.insert(id.as_str()) {
                    return Err("tenants must be other tenants, each named once".into());
                }
            }
            if ids.is_empty() {
                return Err("tenants must name at least one tenant".into());
            }
        }
    }
    if !d
        .scopes
        .iter()
        .any(|scope| scope.trim().eq_ignore_ascii_case(EXCHANGE_SCOPE))
    {
        return Err(format!(
            "an account with tenants needs the scope {EXCHANGE_SCOPE}"
        ));
    }
    let scopes = membership_scopes(d);
    if scopes.is_empty()
        || scopes
            .iter()
            .any(|scope| scope.trim().eq_ignore_ascii_case(EXCHANGE_SCOPE))
    {
        return Err(
            "tenant_scopes must be a non-empty scope list without the exchange scope".into(),
        );
    }
    checked_scopes(&scopes, &d.scopes)?;
    if d.tenants_expire_in_days
        .is_some_and(|days| !(1..=365).contains(&days))
    {
        return Err("tenants_expire_in_days must be between 1 and 365".into());
    }
    Ok(())
}

/// What to do about one declared tenant (or the every-tenant declaration).
#[derive(Debug, Clone, PartialEq, Serialize)]
struct TenantStep {
    /// A tenant id, or `all`.
    tenant: String,
    action: &'static str,
}

fn membership_action(
    live: &[user_pb::ServiceAccountTenantMembership],
    account: &str,
    project: &str,
    scopes: &[String],
    now: i64,
) -> &'static str {
    let held = live.iter().find(|m| {
        !account.is_empty()
            && m.user_id == account
            && m.target_project_id == project
            && m.status == "ACTIVE"
    });
    let Some(held) = held else {
        return "add";
    };
    let same_scopes = serde_json::from_str::<Vec<String>>(&held.approved_scopes_json)
        .is_ok_and(|held| sorted_scopes(&held) == sorted_scopes(scopes));
    let lasts = held
        .expires_at
        .as_ref()
        .is_some_and(|at| at.seconds > now + MEMBERSHIP_RENEW_SECS);
    if same_scopes && lasts {
        "unchanged"
    } else {
        "replace"
    }
}

/// The memberships of one target tenant, or with an empty `target` the
/// every-tenant declarations.
async fn load_memberships(
    auth: &mut AuthnServiceClient<Channel>,
    target: &str,
    tenant: &str,
) -> Result<Vec<user_pb::ServiceAccountTenantMembership>, String> {
    let mut token = String::new();
    let mut memberships = Vec::new();
    for _ in 0..MAX_PAGES {
        let page = auth
            .list_service_account_tenant_memberships(req(
                authn_pb::ListServiceAccountTenantMembershipsRequest {
                    target_tenant_id: target.into(),
                    every_tenant: target.is_empty(),
                    page_size: 200,
                    page_token: token,
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list tenant memberships", s))?
            .into_inner();
        memberships.extend(page.memberships);
        token = page.next_page_token;
        if token.is_empty() {
            return Ok(memberships);
        }
    }
    Err("membership inventory exceeded the bounded page limit".into())
}

async fn plan_tenants(
    auth: &mut AuthnServiceClient<Channel>,
    d: &DeclaredAccount,
    tenant: &str,
) -> Result<Vec<TenantStep>, String> {
    let targets: Vec<(String, &str)> = match &d.tenants {
        None => return Ok(Vec::new()),
        Some(DeclaredTenants::Every(_)) => vec![("all".to_string(), "")],
        Some(DeclaredTenants::Listed(ids)) => {
            ids.iter().map(|id| (id.clone(), id.as_str())).collect()
        }
    };
    let scopes = membership_scopes(d);
    let mut steps = Vec::new();
    for (name, target) in targets {
        let live = load_memberships(auth, target, tenant).await?;
        steps.push(TenantStep {
            action: membership_action(&live, &d.account, &d.project, &scopes, unix_now()),
            tenant: name,
        });
    }
    Ok(steps)
}

/// Approve what [`plan_tenants`] found missing or out of date.
async fn apply_tenants(
    auth: &mut AuthnServiceClient<Channel>,
    d: &DeclaredAccount,
    steps: &[TenantStep],
    tenant: &str,
    reason: &str,
) -> Result<Vec<Value>, String> {
    let mut results = Vec::new();
    for step in steps.iter().filter(|step| step.action != "unchanged") {
        let every = step.tenant == "all";
        let days = d.tenants_expire_in_days.unwrap_or(DEFAULT_MEMBERSHIP_DAYS);
        let expires_at = prost_types::Timestamp {
            // A minute inside the server's one-year limit.
            seconds: unix_now() + days as i64 * 86_400 - 60,
            nanos: 0,
        };
        let response = auth
            .create_service_account_tenant_membership(req(
                authn_pb::CreateServiceAccountTenantMembershipRequest {
                    target_tenant_id: if every {
                        String::new()
                    } else {
                        step.tenant.clone()
                    },
                    every_tenant: every,
                    user_id: d.account.clone(),
                    home_tenant_id: tenant.into(),
                    target_project_id: d.project.clone(),
                    approved_scopes: checked_scopes(&membership_scopes(d), &d.scopes)?,
                    reason: reason.into(),
                    expires_at: Some(expires_at),
                    replace_active: step.action == "replace",
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("approve tenant membership", s))?
            .into_inner();
        results.push(json!({
            "tenant": step.tenant,
            "tenants_applied": response.tenants_applied,
            "tenants_skipped": response.tenants_skipped,
        }));
    }
    Ok(results)
}

fn validate_declarations(file: &IdentityFile, tenant: &str, base: &Path) -> Result<(), String> {
    bounded_field(tenant, 120, "tenant", false)?;
    if !file.tenant.is_empty() && file.tenant != tenant {
        return Err("declaration tenant differs from target tenant".into());
    }
    if file.service_accounts.is_empty() || file.service_accounts.len() > MAX_ACCOUNTS {
        return Err("declare between 1 and 128 service accounts".into());
    }
    let (mut accounts, mut identities, mut usernames, mut emails, mut outputs) = (
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
    );
    for d in &file.service_accounts {
        bounded_field(&d.identity, 512, "identity", false)?;
        bounded_field(&d.project, 120, "project", true)?;
        bounded_field(&d.reason, 2048, "reason", true)?;
        checked_scopes(&[], &d.scopes)?;
        if !identities.insert(d.identity.as_str()) {
            return Err("duplicate service identity declaration".into());
        }
        if !d.account.is_empty() {
            canonical_uuid(&d.account)?;
            if !accounts.insert(d.account.as_str()) {
                return Err("duplicate account declaration".into());
            }
        } else if d.provision.is_none() {
            return Err("account UUID or explicit provision block is required".into());
        }
        if let Some(p) = &d.provision {
            bounded_field(&p.username, 150, "username", false)?;
            bounded_field(&p.email, 255, "email", false)?;
            p.password_ref.validate()?;
            if !usernames.insert(p.username.to_ascii_lowercase())
                || !emails.insert(p.email.to_ascii_lowercase())
            {
                return Err("duplicate normalized account username or email".into());
            }
        }
        for role in d.roles.iter().flatten() {
            bounded_field(role, 150, "role", false)?;
        }
        let mut selectors = BTreeSet::new();
        for b in d.cert_bindings.iter().flatten() {
            if !SELECTOR_KINDS.contains(&b.selector_kind.as_str()) {
                return Err("selector_kind must be SPIFFE_URI, DNS_SAN, SUBJECT_CN or \
                            FINGERPRINT_SHA256"
                    .into());
            }
            bounded_field(&b.selector_value, 512, "selector_value", false)?;
            if !b.scopes.is_empty() {
                checked_scopes(&b.scopes, &d.scopes)?;
            }
            if !selectors.insert((b.selector_kind.as_str(), b.selector_value.as_str())) {
                return Err("duplicate certificate binding declaration".into());
            }
        }
        validate_tenants(d, tenant)?;
        if d.api_keys.len() > MAX_KEYS {
            return Err("at most 32 keys may be declared per account".into());
        }
        let mut names = BTreeSet::new();
        for k in &d.api_keys {
            bounded_field(&k.name, 150, "key name", false)?;
            checked_scopes(&k.scopes, &d.scopes)?;
            if !names.insert(k.name.to_ascii_lowercase()) {
                return Err("duplicate normalized key name".into());
            }
            if !k.rotate_from.is_empty() {
                bounded_field(&k.rotate_from, 20, "rotation source", false)?;
            }
            if k.overlap_seconds > MAX_OVERLAP_SECS
                || (k.overlap_seconds != 0 && k.rotate_from.is_empty())
            {
                return Err("overlap_seconds needs rotate_from and is at most 604800".into());
            }
            let path = output_path(base, &k.secret_output)?;
            if !outputs.insert(path) {
                return Err("duplicate secret output path".into());
            }
        }
    }
    Ok(())
}

fn live_grant(g: &user_pb::ServiceAccountGrant, tenant: &str) -> Result<LiveGrant, String> {
    canonical_uuid(&g.user_id)?;
    if g.tenant_id != tenant || g.revision < 1 || !matches!(g.status.as_str(), "ACTIVE" | "REVOKED")
    {
        return Err("live grant has foreign or malformed authority fields".into());
    }
    bounded_field(&g.service_identity, 512, "stored identity", false)?;
    let scopes: Vec<String> = serde_json::from_str(&g.approved_scopes_json)
        .map_err(|_| "stored approved_scopes_json must be an array of strings")?;
    let scopes = checked_scopes(&[], &scopes)?;
    Ok(LiveGrant {
        account: g.user_id.clone(),
        identity: g.service_identity.clone(),
        project: g.project_id.clone(),
        scopes,
        active: g.status == "ACTIVE",
        revision: g.revision,
    })
}

fn req<T>(body: T, tenant: &str) -> Result<Request<T>, String> {
    let mut r = super::authz_cli::with_metadata(body);
    r.metadata_mut().insert(
        "x-tenant-id",
        tenant.parse().map_err(|_| "tenant is invalid metadata")?,
    );
    r.set_timeout(Duration::from_secs(30));
    Ok(r)
}

/// One bounded single line of a typed refusal field.
fn refusal_text(value: &str, limit: usize) -> String {
    value
        .chars()
        .filter(|c| !c.is_control())
        .take(limit)
        .collect::<String>()
        .trim()
        .to_string()
}

/// What the broker's typed detail says is wrong: its field violations, what the
/// caller is missing, and the fix hint. These are structured fields the broker
/// writes for the caller, so `UDB_VALIDATION_FAILED` alone is never the whole
/// message.
fn typed_refusal_explanation(detail: &udb::proto::ErrorDetail) -> String {
    const MAX_ITEMS: usize = 8;
    let mut parts: Vec<String> = detail
        .field_violations
        .iter()
        .take(MAX_ITEMS)
        .map(|violation| {
            format!(
                "{}: {}",
                refusal_text(&violation.field, 128),
                refusal_text(&violation.description, 256)
            )
        })
        .collect();
    let mut missing: Vec<_> = detail.missing.iter().collect();
    missing.sort();
    parts.extend(missing.into_iter().take(MAX_ITEMS).map(|(key, value)| {
        format!(
            "missing {}: {}",
            refusal_text(key, 64),
            refusal_text(value, 256)
        )
    }));
    let hint = refusal_text(&detail.fix_hint, 256);
    if !hint.is_empty() {
        parts.push(hint);
    }
    parts.join("; ")
}

fn rpc_error(op: &str, status: Status) -> String {
    // Do not echo the free-form status message from a credential-bearing request.
    // Retain the stable typed reason, needed to distinguish a grant owned by
    // another account from a retryable transport failure, and the broker's typed
    // explanation of the refusal.
    let detail = status
        .metadata()
        .get_bin("udb-error-detail-bin")
        .and_then(|raw| raw.to_bytes().ok())
        .and_then(|raw| udb::proto::ErrorDetail::decode(raw.as_ref()).ok());
    let reason = detail
        .as_ref()
        .map(|detail| detail.reason.as_str())
        .filter(|reason| {
            reason.starts_with("UDB_")
                && reason.len() <= 128
                && reason
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        })
        .map(|reason| format!(", {reason}"))
        .unwrap_or_default();
    let explanation = detail
        .as_ref()
        .map(typed_refusal_explanation)
        .filter(|text| !text.is_empty())
        .map(|text| format!(": {text}"))
        .unwrap_or_default();
    format!(
        "{op} failed ({:?}{reason}){explanation}; no later steps were applied",
        status.code(),
    )
}

fn context(tenant: &str, project: &str) -> common::RequestContext {
    common::RequestContext {
        tenant: Some(common::TenantContext {
            tenant_id: tenant.into(),
            project_id: project.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn load_grants(
    client: &mut AuthnServiceClient<Channel>,
    tenant: &str,
) -> Result<Vec<LiveGrant>, String> {
    let mut token = String::new();
    let (mut seen_tokens, mut accounts, mut identities) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    let mut live = vec![];
    for _ in 0..MAX_PAGES {
        if !seen_tokens.insert(token.clone()) {
            return Err("grant pagination repeated a token".into());
        }
        let page = client
            .list_service_account_grants(req(
                authn_pb::ListServiceAccountGrantsRequest {
                    tenant_id: tenant.into(),
                    page_size: 200,
                    page_token: token,
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list grants", s))?
            .into_inner();
        for g in page.grants {
            let g = live_grant(&g, tenant)?;
            if !accounts.insert(g.account.clone()) || !identities.insert(g.identity.clone()) {
                return Err("live grant inventory contains duplicate ownership".into());
            }
            live.push(g);
        }
        token = page.next_page_token;
        if token.is_empty() {
            return Ok(live);
        }
    }
    Err("grant inventory exceeded the bounded page limit".into())
}

fn verify_user(u: &user_pb::User, d: &DeclaredAccount, tenant: &str) -> Result<(), String> {
    canonical_uuid(&u.user_id)?;
    if u.tenant_id != tenant
        || u.project_id != d.project
        || u.account_kind != user_pb::AccountKind::ServiceAccount as i32
        || (!d.account.is_empty() && d.account != u.user_id)
    {
        return Err("account is not the declared tenant/project SERVICE_ACCOUNT".into());
    }
    if let Some(p) = &d.provision {
        if !u.username.eq_ignore_ascii_case(&p.username) || !u.email.eq_ignore_ascii_case(&p.email)
        {
            return Err(
                "existing account does not match the explicit provisioning declaration".into(),
            );
        }
    }
    if u.status != user_pb::UserStatus::Active as i32 {
        let attributes: BTreeMap<String, String> = serde_json::from_str(&u.profile_attributes_json)
            .map_err(|_| "malformed service account profile attributes")?;
        let managed = attributes.get("udb.identity.managed").map(String::as_str) == Some("v1");
        if d.provision.is_none()
            || !managed
            || u.status != user_pb::UserStatus::PendingVerification as i32
        {
            return Err("existing service account is not ACTIVE; no implicit reactivation".into());
        }
    }
    Ok(())
}

async fn load_user(
    client: &mut AuthnServiceClient<Channel>,
    d: &DeclaredAccount,
    tenant: &str,
) -> Result<Option<user_pb::User>, String> {
    let r = authn_pb::GetUserRequest {
        user_id: d.account.clone(),
        username: if d.account.is_empty() {
            d.provision
                .as_ref()
                .map(|p| p.username.clone())
                .unwrap_or_default()
        } else {
            String::new()
        },
        ..Default::default()
    };
    match client.get_user(req(r, tenant)?).await {
        Ok(r) => {
            let u = r.into_inner().user.ok_or("GetUser returned no account")?;
            verify_user(&u, d, tenant)?;
            Ok(Some(u))
        }
        Err(s) if s.code() == Code::NotFound && d.account.is_empty() => Ok(None),
        Err(s) => Err(rpc_error("get declared account", s)),
    }
}

async fn load_keys(
    client: &mut ApiKeyServiceClient<Channel>,
    account: &str,
    tenant: &str,
    project: &str,
) -> Result<Vec<key_entity::ApiKey>, String> {
    let mut keys = vec![];
    let (mut ids, mut active_names) = (BTreeSet::new(), BTreeSet::new());
    for page_no in 1..=MAX_PAGES {
        let r = client
            .list_api_keys(req(
                key_pb::ListApiKeysRequest {
                    owner_id: account.into(),
                    owner_type: key_entity::ApiKeyOwnerType::ServiceAccount as i32,
                    page: Some(common::PageRequest {
                        page: page_no as i32,
                        page_size: 100,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list account keys", s))?
            .into_inner();
        for k in r.keys {
            if k.owner_id != account
                || k.tenant_id != tenant
                || k.project_id != project
                || k.owner_type != key_entity::ApiKeyOwnerType::ServiceAccount as i32
                || !ids.insert(k.key_id.clone())
                || !matches!(k.status, 1..=3)
            {
                return Err(
                    "key inventory contains duplicate, foreign or malformed ownership".into(),
                );
            }
            let scopes: Vec<String> = serde_json::from_str(&k.scopes_json)
                .map_err(|_| "stored key scopes must be an array of strings")?;
            checked_scopes(&[], &scopes)?;
            if k.status == key_entity::ApiKeyStatus::Active as i32
                && !rotated_out(&k)
                && !active_names.insert(k.name.to_ascii_lowercase())
            {
                return Err("multiple ACTIVE keys have the same normalized name".into());
            }
            keys.push(k);
        }
        let page = r.page.ok_or("ListApiKeys returned no pagination receipt")?;
        if page.page != page_no as i32 || page.total_items < 0 {
            return Err("malformed key pagination receipt".into());
        }
        if !page.has_next {
            return Ok(keys);
        }
    }
    Err("key inventory exceeded the bounded page limit".into())
}

/// Whether the key was rotated with an overlap and is only running out.
fn rotated_out(key: &key_entity::ApiKey) -> bool {
    serde_json::from_str::<Value>(&key.metadata_json)
        .ok()
        .is_some_and(|metadata| metadata.get("rotated_to").is_some())
}

fn read_private(path: &Path, limit: u64) -> Result<String, String> {
    super::private_file::check(path)?;
    if fs::metadata(path)
        .map_err(|_| "protected file metadata unavailable")?
        .len()
        > limit
    {
        return Err("protected file exceeds its size limit".into());
    }
    fs::read_to_string(path).map_err(|_| "protected file could not be read".into())
}

fn output_path(base: &Path, raw: &str) -> Result<PathBuf, String> {
    bounded_field(raw, 4096, "secret_output", false)?;
    let path = base.join(raw);
    let parent = path
        .parent()
        .ok_or("secret output requires a parent directory")?;
    let parent = fs::canonicalize(parent)
        .map_err(|_| "secret output parent directory must already exist")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(&parent)
            .map_err(|_| "output directory unavailable")?
            .permissions()
            .mode()
            & 0o077
            != 0
        {
            return Err("secret output directory must have owner-only permissions".into());
        }
    }
    Ok(parent.join(path.file_name().ok_or("secret output needs a filename")?))
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct KeyReceipt {
    schema: u32,
    tenant: String,
    project: String,
    account: String,
    name: String,
    key_id: String,
    previous_key_id: String,
}

impl KeyReceipt {
    fn matches(&self, d: &DeclaredKey, account: &str, tenant: &str, project: &str) -> bool {
        self.schema == 1
            && self.tenant == tenant
            && self.project == project
            && self.account == account
            && self.name == d.name
            && self.previous_key_id == d.rotate_from
    }
}

// Never overwrite an operator file, never expose a partly written secret.
use super::private_file::publish as publish_private;

#[derive(Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum KeyStep {
    Unchanged { key_id: String },
    ReviewScopes { key_id: String },
    Create,
    Rotate { from: String },
}

async fn verify_secret(
    client: &mut ApiKeyServiceClient<Channel>,
    secret: &Secret,
    key: &key_entity::ApiKey,
    tenant: &str,
) -> Result<(), String> {
    if !secret.0.starts_with(&format!("{}.", key.key_id)) {
        return Err("saved secret is not bound to the returned key prefix".into());
    }
    let r = client
        .validate_api_key(req(
            key_pb::ValidateApiKeyRequest {
                plain_key: secret.0.clone(),
                endpoint: "udb.identity.preflight".into(),
                ..Default::default()
            },
            tenant,
        )?)
        .await
        .map_err(|s| rpc_error("validate saved key binding", s))?
        .into_inner();
    let scopes: Vec<String> =
        serde_json::from_str(&key.scopes_json).map_err(|_| "malformed key scope receipt")?;
    if !r.valid
        || r.rate_limited
        || r.key_id != key.key_id
        || r.owner_id != key.owner_id
        || r.owner_type != key.owner_type
        || sorted_scopes(&r.scopes) != sorted_scopes(&scopes)
    {
        return Err("saved secret failed the server's current owner/scope validation".into());
    }
    Ok(())
}

async fn plan_key(
    client: &mut ApiKeyServiceClient<Channel>,
    k: &DeclaredKey,
    account: &str,
    tenant: &str,
    project: &str,
    grant_scopes: &[String],
    current_grant: Option<&LiveGrant>,
    keys: &[key_entity::ApiKey],
    base: &Path,
) -> Result<KeyStep, String> {
    let out = output_path(base, &k.secret_output)?;
    let receipt_path = sidecar(&out, ".udb-receipt.json");
    let intent_path = sidecar(&out, ".udb-intent.json");
    if receipt_path
        .try_exists()
        .map_err(|_| "cannot inspect output receipt")?
    {
        let receipt: KeyReceipt = serde_json::from_str(&read_private(&receipt_path, 16384)?)
            .map_err(|_| "invalid output receipt")?;
        if !receipt.matches(k, account, tenant, project) {
            return Err("output receipt belongs to another declaration or owner".into());
        }
        let key = keys
            .iter()
            .find(|key| {
                key.key_id == receipt.key_id
                    && key.status == key_entity::ApiKeyStatus::Active as i32
            })
            .ok_or("receipt does not identify a current ACTIVE server key")?;
        if key.name != k.name {
            return Err("server key name differs from the saved output binding".into());
        }
        if rotated_out(key) {
            return Err(
                "the saved key was rotated outside this file; declare rotate_from with a new \
                 secret_output, or move the old output away"
                    .into(),
            );
        }
        let secret = Secret(
            read_private(&out, 4096)?
                .trim_end_matches(['\r', '\n'])
                .into(),
        );
        if !secret.0.starts_with(&format!("{}.", key.key_id)) {
            return Err("saved secret is not bound to the returned key prefix".into());
        }
        let current_grant = current_grant
            .filter(|grant| grant.active)
            .ok_or("saved key requires the current ACTIVE account grant")?;
        let metadata: Value = serde_json::from_str(&key.metadata_json)
            .map_err(|_| "saved key has malformed grant metadata")?;
        let reviewed_revision = metadata
            .get("grant_revision")
            .and_then(Value::as_i64)
            .filter(|revision| *revision > 0 && *revision <= current_grant.revision)
            .ok_or("saved key has invalid grant revision metadata")?;
        let stale_grant = reviewed_revision < current_grant.revision;
        if !stale_grant {
            verify_secret(client, &secret, key, tenant).await?;
        }
        let wanted = checked_scopes(&k.scopes, grant_scopes)?;
        let actual: Vec<String> =
            serde_json::from_str(&key.scopes_json).map_err(|_| "invalid key scopes")?;
        // A stale key cannot currently authenticate. An explicit desired-scope
        // declaration may re-review it only through verified operator authority
        // and the native UpdateApiKey gate; validate the saved secret afterward.
        return Ok(
            if !stale_grant && sorted_scopes(&wanted) == sorted_scopes(&actual) {
                KeyStep::Unchanged {
                    key_id: key.key_id.clone(),
                }
            } else {
                KeyStep::ReviewScopes {
                    key_id: key.key_id.clone(),
                }
            },
        );
    }
    if intent_path
        .try_exists()
        .map_err(|_| "cannot inspect pending output intent")?
    {
        return Err(
            "one-time key outcome is pending; explicit operator recovery is required".into(),
        );
    }
    if out
        .try_exists()
        .map_err(|_| "cannot inspect secret output")?
        || fs::symlink_metadata(&out).is_ok()
    {
        return Err(
            "secret output already exists without a completed binding; nothing was changed".into(),
        );
    }
    let active = keys.iter().find(|key| {
        key.status == key_entity::ApiKeyStatus::Active as i32
            && !rotated_out(key)
            && key.name.eq_ignore_ascii_case(&k.name)
    });
    if k.rotate_from.is_empty() {
        if active.is_some() {
            return Err("existing ACTIVE key requires its protected output receipt; it will not be replaced implicitly".into());
        }
        Ok(KeyStep::Create)
    } else {
        let old = active
            .ok_or("rotation requires an existing ACTIVE key with the exact declared name")?;
        if old.key_id != k.rotate_from {
            return Err("rotation source is not the current declared owner's key".into());
        }
        let current: Vec<String> =
            serde_json::from_str(&old.scopes_json).map_err(|_| "invalid rotation source scopes")?;
        if sorted_scopes(&current) != sorted_scopes(&checked_scopes(&k.scopes, grant_scopes)?) {
            return Err(
                "review the existing key's scopes before requesting an explicit rotation".into(),
            );
        }
        Ok(KeyStep::Rotate {
            from: old.key_id.clone(),
        })
    }
}

/// What happens to one role assignment of an account.
#[derive(Debug, Clone, PartialEq, Serialize)]
struct RoleStep {
    role_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    user_role_id: String,
    action: &'static str,
}

/// `wanted` against the account's `live` `(user_role_id, role_id)` assignments.
/// Additive: an undeclared assignment is only revoked when `remove` is set.
fn plan_roles(wanted: &[String], live: &[(String, String)], remove: bool) -> Vec<RoleStep> {
    let mut steps: Vec<RoleStep> = wanted
        .iter()
        .map(|role| RoleStep {
            role_id: role.clone(),
            user_role_id: String::new(),
            action: if live.iter().any(|(_, held)| held == role) {
                "unchanged"
            } else {
                "add"
            },
        })
        .collect();
    steps.extend(live.iter().filter(|(_, held)| !wanted.contains(held)).map(
        |(user_role_id, role)| RoleStep {
            role_id: role.clone(),
            user_role_id: user_role_id.clone(),
            action: if remove { "remove" } else { "kept_undeclared" },
        },
    ));
    steps
}

#[derive(Debug, Clone, PartialEq, Serialize)]
struct BindingStep {
    selector_kind: String,
    selector_value: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    binding_id: String,
    #[serde(skip)]
    scopes: Vec<String>,
    action: &'static str,
}

/// The declared certificate bindings against the account's live ones. A binding
/// reviewed at another grant revision, or with other scopes, no longer matches
/// the declaration; it is re-issued only when `remove` is set, because that
/// revokes the old one.
fn plan_bindings(
    declared: &[DeclaredBinding],
    live: &[user_pb::CertificateBinding],
    account: &str,
    revision: Option<i64>,
    remove: bool,
) -> Vec<BindingStep> {
    let mine: Vec<_> = live
        .iter()
        .filter(|b| b.user_id == account && b.status == "ACTIVE")
        .collect();
    let mut steps: Vec<BindingStep> = declared
        .iter()
        .map(|d| {
            let held = mine.iter().find(|b| {
                b.selector_kind == d.selector_kind && b.selector_value == d.selector_value
            });
            let action = match held {
                None => "add",
                Some(b) => {
                    let stale = revision.is_some_and(|revision| revision != b.grant_revision);
                    let other_scopes = !d.scopes.is_empty()
                        && serde_json::from_str::<Vec<String>>(&b.scope_subset_json)
                            .map_or(true, |held| {
                                sorted_scopes(&held) != sorted_scopes(&d.scopes)
                            });
                    match (stale || other_scopes, remove) {
                        (false, _) => "unchanged",
                        (true, true) => "reissue",
                        (true, false) => "stale",
                    }
                }
            };
            BindingStep {
                selector_kind: d.selector_kind.clone(),
                selector_value: d.selector_value.clone(),
                binding_id: held.map(|b| b.binding_id.clone()).unwrap_or_default(),
                scopes: d.scopes.clone(),
                action,
            }
        })
        .collect();
    steps.extend(
        mine.iter()
            .filter(|b| {
                !declared.iter().any(|d| {
                    b.selector_kind == d.selector_kind && b.selector_value == d.selector_value
                })
            })
            .map(|b| BindingStep {
                selector_kind: b.selector_kind.clone(),
                selector_value: b.selector_value.clone(),
                binding_id: b.binding_id.clone(),
                scopes: Vec::new(),
                action: if remove { "remove" } else { "kept_undeclared" },
            }),
    );
    steps
}

/// The role id a declared role (an id, a code or a name) stands for.
async fn role_id(
    client: &mut AuthzServiceClient<Channel>,
    declared: &str,
    tenant: &str,
) -> Result<String, String> {
    if canonical_uuid(declared).is_ok() {
        return Ok(declared.to_string());
    }
    let mut matches = BTreeSet::new();
    for page_no in 1..=MAX_PAGES {
        let response = client
            .list_roles(req(
                authz_pb::ListRolesRequest {
                    active_only: true,
                    page: Some(common::PageRequest {
                        page: page_no as i32,
                        page_size: 100,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list roles", s))?
            .into_inner();
        matches.extend(
            response
                .roles
                .iter()
                .filter(|r| r.role_code == declared || r.name == declared)
                .map(|r| r.role_id.clone()),
        );
        if !response.page.is_some_and(|page| page.has_next) {
            break;
        }
    }
    match matches.len() {
        1 => Ok(matches.into_iter().next().unwrap_or_default()),
        0 => Err(format!("declared role '{declared}' does not exist")),
        _ => Err(format!(
            "declared role '{declared}' names more than one role; use its id"
        )),
    }
}

/// The account's active role assignments as `(user_role_id, role_id)`.
async fn load_roles(
    client: &mut AuthzServiceClient<Channel>,
    account: &str,
    tenant: &str,
) -> Result<Vec<(String, String)>, String> {
    let mut assignments = Vec::new();
    let mut page_token = String::new();
    for _ in 0..MAX_PAGES {
        let page = client
            .list_user_roles(req(
                authz_pb::ListUserRolesRequest {
                    user_id: account.into(),
                    active_only: true,
                    page_size: 200,
                    page_token,
                    ..Default::default()
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list role assignments", s))?
            .into_inner();
        assignments.extend(
            page.user_roles
                .into_iter()
                .map(|r| (r.user_role_id, r.role_id)),
        );
        if page.next_page_token.is_empty() {
            return Ok(assignments);
        }
        page_token = page.next_page_token;
    }
    Err("role assignments exceeded the bounded page limit".into())
}

struct AccountPlan {
    declared: DeclaredAccount,
    user: Option<user_pb::User>,
    password: Option<Secret>,
    steps: Vec<IdentityStep>,
    keys: Vec<KeyStep>,
    /// Every key the account holds now, declared or not.
    live_keys: Vec<key_entity::ApiKey>,
    /// Declared roles as ids, and the assignments held now.
    role_ids: Vec<String>,
    live_roles: Vec<(String, String)>,
}

/// The operator bearer the native requests carry (`with_metadata` attaches it).
fn operator_bearer() -> Result<String, String> {
    let token = super::saved_login::bearer()
        .ok_or("not signed in: run `udb login`, or set UDB_AUTH_TOKEN")?;
    if token.trim().is_empty() || token.chars().any(char::is_control) || !token.is_ascii() {
        return Err("verified bearer reference is malformed".into());
    }
    Ok(token)
}

async fn connect_native_auth() -> Result<Channel, String> {
    super::broker_connect::connect_with_timeout(
        &super::broker_connect::auth_target(),
        Duration::from_secs(30),
    )
    .await
    .map_err(|err| format!("native auth service: {err}"))
}

/// `udb auth service-account create`: CreateUser as a SERVICE_ACCOUNT, then
/// ChangeUserStatus to ACTIVE. A new account starts PENDING_VERIFICATION and a
/// service account has no channel to verify through, so a grant could never be
/// created for it otherwise. Marked as UDB-managed, like `udb identity apply`
/// accounts, so a later `identity apply` can adopt it.
pub(super) async fn service_account_create(
    tenant: &str,
    username: &str,
    email: &str,
    password_env: &str,
    password_file: &str,
    project: &str,
    reason: &str,
) -> Result<Value, String> {
    bounded_field(tenant, 120, "tenant", false)?;
    bounded_field(username, 150, "username", false)?;
    bounded_field(email, 255, "email", false)?;
    bounded_field(project, 120, "project", true)?;
    bounded_field(reason, 2048, "reason", true)?;
    operator_bearer()?;
    let base = std::env::current_dir().map_err(|_| "working directory is unavailable")?;
    let password = SecretRef {
        env: password_env.trim().to_string(),
        file: password_file.trim().to_string(),
        generate: false,
    }
    .resolve(&base)
    .map_err(|err| format!("{err} (pass --password-env or --password-file)"))?;
    let reason = if reason.is_empty() {
        "udb auth service-account create"
    } else {
        reason
    };
    let mut auth = AuthnServiceClient::new(connect_native_auth().await?);
    let user = auth
        .create_user(req(
            authn_pb::CreateUserRequest {
                username: username.to_string(),
                email: email.to_string(),
                password: password.0,
                tenant_id: tenant.to_string(),
                project_id: project.to_string(),
                account_kind: user_pb::AccountKind::ServiceAccount as i32,
                profile_attributes: BTreeMap::from([(
                    "udb.identity.managed".to_string(),
                    "v1".to_string(),
                )])
                .into_iter()
                .collect(),
                context: Some(context(tenant, project)),
                ..Default::default()
            },
            tenant,
        )?)
        .await
        .map_err(|s| rpc_error("create service account", s))?
        .into_inner()
        .user
        .ok_or("CreateUser returned no account")?;
    let user = activate_pending_service_account(&mut auth, user, tenant, reason)
        .await
        .map_err(|err| {
            format!(
                "{err}; the account exists but is not ACTIVE: run `udb auth service-account \
                 activate --tenant {tenant} --user <user_id>` once the cause is fixed \
                 (`udb auth principal list` shows the user_id)"
            )
        })?;
    Ok(service_account_json(&user, true, true))
}

/// `udb auth service-account activate`: an operator's explicit activation of an
/// existing service account. A person proves their own address, and a suspended
/// or locked account is not reactivated here.
pub(super) async fn service_account_activate(
    tenant: &str,
    user_id: &str,
    reason: &str,
) -> Result<Value, String> {
    bounded_field(tenant, 120, "tenant", false)?;
    canonical_uuid(user_id)?;
    bounded_field(reason, 2048, "reason", true)?;
    operator_bearer()?;
    let reason = if reason.is_empty() {
        "udb auth service-account activate"
    } else {
        reason
    };
    let mut auth = AuthnServiceClient::new(connect_native_auth().await?);
    let user = auth
        .get_user(req(
            authn_pb::GetUserRequest {
                user_id: user_id.to_string(),
                ..Default::default()
            },
            tenant,
        )?)
        .await
        .map_err(|s| rpc_error("get service account", s))?
        .into_inner()
        .user
        .ok_or("GetUser returned no account")?;
    if user.status == user_pb::UserStatus::Active as i32 {
        verify_service_account_activation(&user, tenant)?;
        return Ok(service_account_json(&user, false, false));
    }
    let user = activate_pending_service_account(&mut auth, user, tenant, reason).await?;
    Ok(service_account_json(&user, false, true))
}

/// `udb auth service-account set-password`: set an existing service account's password
/// through SetServiceAccountPassword, read from an env var or a file, never the command
/// line. The broker refuses a person and revokes the account's sessions.
pub(super) async fn service_account_set_password(
    tenant: &str,
    user_id: &str,
    password_env: &str,
    password_file: &str,
    reason: &str,
) -> Result<Value, String> {
    bounded_field(tenant, 120, "tenant", false)?;
    canonical_uuid(user_id)?;
    bounded_field(reason, 2048, "reason", false)?;
    operator_bearer()?;
    let base = std::env::current_dir().map_err(|_| "working directory is unavailable")?;
    let password = SecretRef {
        env: password_env.trim().to_string(),
        file: password_file.trim().to_string(),
        generate: false,
    }
    .resolve(&base)
    .map_err(|err| format!("{err} (pass --password-env or --password-file)"))?;
    let mut auth = AuthnServiceClient::new(connect_native_auth().await?);
    let response = auth
        .set_service_account_password(req(
            authn_pb::SetServiceAccountPasswordRequest {
                tenant_id: tenant.to_string(),
                user_id: user_id.to_string(),
                new_password: password.0,
                reason: reason.to_string(),
            },
            tenant,
        )?)
        .await
        .map_err(|s| rpc_error("set service account password", s))?
        .into_inner();
    Ok(serde_json::json!({
        "user_id": response.user_id,
        "password_set": true,
        "revoked_sessions": response.revoked_sessions,
    }))
}

/// Refuse anything but this tenant's SERVICE_ACCOUNT. Activating a person would
/// bypass their channel verification.
fn verify_service_account_activation(user: &user_pb::User, tenant: &str) -> Result<(), String> {
    canonical_uuid(&user.user_id)?;
    if user.tenant_id != tenant || user.account_kind != user_pb::AccountKind::ServiceAccount as i32
    {
        return Err("account is not a SERVICE_ACCOUNT of the target tenant".into());
    }
    Ok(())
}

async fn activate_pending_service_account(
    client: &mut AuthnServiceClient<Channel>,
    user: user_pb::User,
    tenant: &str,
    reason: &str,
) -> Result<user_pb::User, String> {
    verify_service_account_activation(&user, tenant)?;
    if user.status != user_pb::UserStatus::PendingVerification as i32 {
        return Err("service account is not PENDING_VERIFICATION; no implicit reactivation".into());
    }
    let project = user.project_id.clone();
    let activated = client
        .change_user_status(req(
            authn_pb::ChangeUserStatusRequest {
                user_id: user.user_id.clone(),
                new_status: user_pb::UserStatus::Active as i32,
                reason: reason.to_string(),
                context: Some(context(tenant, &project)),
            },
            tenant,
        )?)
        .await
        .map_err(|s| rpc_error("activate service account", s))?
        .into_inner()
        .user
        .ok_or("activation returned no account")?;
    verify_service_account_activation(&activated, tenant)?;
    if activated.status != user_pb::UserStatus::Active as i32 {
        return Err("server did not activate the service account".into());
    }
    Ok(activated)
}

fn service_account_json(user: &user_pb::User, created: bool, activated: bool) -> Value {
    json!({
        "user_id": user.user_id,
        "username": user.username,
        "email": user.email,
        "tenant_id": user.tenant_id,
        "project_id": user.project_id,
        "account_kind": "SERVICE_ACCOUNT",
        "status": "ACTIVE",
        "created": created,
        "activated": activated,
        "next": format!(
            "udb auth grant create --tenant {} --user {} --identity <svc-id> --scope <s>",
            user.tenant_id, user.user_id
        ),
    })
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |now| now.as_secs() as i64)
}

/// The credentials that work now under `grant` and stop when `declared` is
/// applied, the rule the server follows: a credential survives a grant change
/// that keeps the identity and project and still approves its scopes. A key the
/// declaration names is reviewed again by the apply, so it is not listed.
fn credentials_that_would_stop(
    grant: &LiveGrant,
    declared: &DeclaredAccount,
    keys: &[key_entity::ApiKey],
    bindings: &[user_pb::CertificateBinding],
    now: i64,
) -> Vec<Value> {
    let same_subject = grant.identity == declared.identity && grant.project == declared.project;
    if same_subject && sorted_scopes(&grant.scopes) == sorted_scopes(&declared.scopes) {
        return Vec::new();
    }
    let reason = |scopes_json: &str| -> Option<String> {
        if !same_subject {
            return Some("the service identity or project changes".into());
        }
        let Ok(scopes) = serde_json::from_str::<Vec<String>>(scopes_json) else {
            return Some("its stored scopes are unreadable".into());
        };
        let lost: Vec<_> = scopes
            .iter()
            .filter(|scope| {
                !declared
                    .scopes
                    .iter()
                    .any(|kept| kept.trim().eq_ignore_ascii_case(scope.trim()))
            })
            .map(|scope| scope.trim())
            .collect();
        (!lost.is_empty()).then(|| format!("loses {}", lost.join(", ")))
    };
    let current = |until: &Option<prost_types::Timestamp>| {
        until.as_ref().is_none_or(|until| until.seconds > now)
    };
    let reviewed_now = |key: &key_entity::ApiKey| {
        serde_json::from_str::<Value>(&key.metadata_json)
            .ok()
            .and_then(|metadata| metadata.get("grant_revision")?.as_i64())
            == Some(grant.revision)
    };
    let keys = keys
        .iter()
        .filter(|key| {
            key.status == key_entity::ApiKeyStatus::Active as i32
                && current(&key.expires_at)
                && reviewed_now(key)
                && !declared.api_keys.iter().any(|named| {
                    named.name.eq_ignore_ascii_case(&key.name)
                        || (!named.rotate_from.is_empty() && named.rotate_from == key.key_id)
                })
        })
        .filter_map(|key| {
            let reason = reason(&key.scopes_json)?;
            Some(
                json!({"kind":"api_key","account":grant.account,"name":key.name,
                "key_id":key.key_id,"reason":reason}),
            )
        });
    let bindings = bindings
        .iter()
        .filter(|binding| {
            binding.user_id == grant.account
                && binding.status == "ACTIVE"
                && binding.grant_revision == grant.revision
                && current(&binding.not_after)
        })
        .filter_map(|binding| {
            let reason = reason(&binding.scope_subset_json)?;
            Some(json!({"kind":"certificate_binding","account":grant.account,
                "binding_id":binding.binding_id,"selector_kind":binding.selector_kind,
                "selector_value":binding.selector_value,"reason":reason}))
        });
    keys.chain(bindings).collect()
}

/// Every certificate binding of the tenant.
async fn load_bindings(
    client: &mut AuthnServiceClient<Channel>,
    tenant: &str,
) -> Result<Vec<user_pb::CertificateBinding>, String> {
    let mut bindings = Vec::new();
    let mut page_token = String::new();
    loop {
        let page = client
            .list_certificate_bindings(req(
                authn_pb::ListCertificateBindingsRequest {
                    tenant_id: tenant.to_string(),
                    page_size: 200,
                    page_token,
                },
                tenant,
            )?)
            .await
            .map_err(|s| rpc_error("list certificate bindings", s))?
            .into_inner();
        bindings.extend(page.bindings);
        if page.next_page_token.is_empty() {
            return Ok(bindings);
        }
        page_token = page.next_page_token;
    }
}

/// The live certificate bindings of the accounts in `revisions` that were
/// reviewed at another grant revision, and so do not resolve.
fn stopped_bindings<'a>(
    bindings: &'a [user_pb::CertificateBinding],
    revisions: &BTreeMap<String, i64>,
    now: i64,
) -> Vec<&'a user_pb::CertificateBinding> {
    bindings
        .iter()
        .filter(|binding| {
            binding.status == "ACTIVE"
                && binding
                    .not_after
                    .as_ref()
                    .is_none_or(|until| until.seconds > now)
                && revisions
                    .get(&binding.user_id)
                    .is_some_and(|revision| *revision != binding.grant_revision)
        })
        .collect()
}

pub(super) async fn identity_command(
    apply: bool,
    file: &str,
    tenant: &str,
    allow_transfer: bool,
    allow_binding_removal: bool,
) -> Result<Value, String> {
    if file.trim().is_empty() {
        return Err("provide -f <identities.yaml>".into());
    }
    let raw = fs::read_to_string(file).map_err(|_| "identity declaration is unavailable")?;
    if raw.len() > 2 * 1024 * 1024 {
        return Err("identity declaration exceeds the bounded size limit".into());
    }
    let parsed: IdentityFile = if file.ends_with(".json") {
        serde_json::from_str(&raw).map_err(|_| "invalid identity declaration")?
    } else {
        serde_yaml::from_str(&raw).map_err(|_| "invalid identity declaration")?
    };
    let tenant = [tenant, &parsed.tenant]
        .into_iter()
        .find(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| std::env::var("UDB_TENANT_ID").ok())
        .ok_or("target tenant is required")?;
    let base = fs::canonicalize(
        Path::new(file)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )
    .map_err(|_| "declaration directory is unavailable")?;
    validate_declarations(&parsed, &tenant, &base)?;
    let token = operator_bearer()?;
    let channel = connect_native_auth().await?;
    let mut auth = AuthnServiceClient::new(channel.clone());
    let mut authz = AuthzServiceClient::new(channel.clone());
    let mut key_client = ApiKeyServiceClient::new(channel);
    let principal = auth
        .authenticate(req(
            authn_pb::AuthnRequest {
                bearer_token: token,
                ..Default::default()
            },
            &tenant,
        )?)
        .await
        .map_err(|s| rpc_error("verify operator", s))?
        .into_inner()
        .principal
        .ok_or("Authenticate returned no verified principal")?;
    if principal.subject.is_empty()
        || (!principal.tenant_id.is_empty() && principal.tenant_id != tenant)
    {
        return Err("verified operator tenant differs from the declaration".into());
    }
    if !principal.project_id.is_empty()
        && parsed
            .service_accounts
            .iter()
            .any(|d| d.project != principal.project_id)
    {
        return Err("verified operator project differs from a declaration".into());
    }
    let live = load_grants(&mut auth, &tenant).await?;
    let mut plans = vec![];
    let mut actual_accounts = BTreeSet::new();
    for mut d in parsed.service_accounts {
        let user = load_user(&mut auth, &d, &tenant).await?;
        if let Some(u) = &user {
            d.account = u.user_id.clone();
            if !actual_accounts.insert(d.account.clone()) {
                return Err("declarations resolve to the same server account".into());
            }
        }
        let steps = plan_identity(&d, &live, allow_transfer);
        let password = if user.is_none() {
            let reference = &d
                .provision
                .as_ref()
                .ok_or("missing explicit account provisioning")?
                .password_ref;
            // A diff creates no file.
            if !apply && reference.pending(&base) {
                None
            } else {
                Some(reference.resolve(&base)?)
            }
        } else {
            None
        };
        let keys = if let Some(u) = &user {
            load_keys(&mut key_client, &u.user_id, &tenant, &d.project).await?
        } else {
            vec![]
        };
        let mut key_steps = vec![];
        for k in &d.api_keys {
            key_steps.push(
                plan_key(
                    &mut key_client,
                    k,
                    &d.account,
                    &tenant,
                    &d.project,
                    &d.scopes,
                    live.iter().find(|grant| grant.account == d.account),
                    &keys,
                    &base,
                )
                .await?,
            );
        }
        let mut role_ids = Vec::new();
        for role in d.roles.iter().flatten() {
            role_ids.push(role_id(&mut authz, role, &tenant).await?);
        }
        let live_roles = match &user {
            Some(u) if d.roles.is_some() => load_roles(&mut authz, &u.user_id, &tenant).await?,
            _ => Vec::new(),
        };
        plans.push(AccountPlan {
            role_ids,
            live_roles,
            declared: d,
            user,
            password,
            steps,
            keys: key_steps,
            live_keys: keys,
        });
    }
    let refused = plans
        .iter()
        .flat_map(|p| &p.steps)
        .filter(|s| matches!(s, IdentityStep::Refused { .. }))
        .count();
    let report: Vec<Value> = plans.iter().map(|p| json!({ "account": p.declared.account, "identity": p.declared.identity,
        "account_action": match &p.user { None => "create", Some(u) if u.status != user_pb::UserStatus::Active as i32 => "activate_owned_pending", _ => "unchanged" },
        "steps": p.steps, "api_keys": p.declared.api_keys.iter().zip(&p.keys).map(|(k,s)| json!({"name":k.name,"step":s})).collect::<Vec<_>>() })).collect();
    let mut report = report;
    for (entry, p) in report.iter_mut().zip(&plans) {
        if p.declared.tenants.is_some() {
            entry["tenants"] = json!(plan_tenants(&mut auth, &p.declared, &tenant).await?);
        }
    }
    let planned_bindings = load_bindings(&mut auth, &tenant).await?;
    for (entry, p) in report.iter_mut().zip(&plans) {
        if p.declared.roles.is_some() {
            entry["roles"] = json!(plan_roles(
                &p.role_ids,
                &p.live_roles,
                allow_binding_removal
            ));
        }
        if let Some(declared) = &p.declared.cert_bindings {
            let revision = live
                .iter()
                .find(|g| g.active && g.account == p.declared.account)
                .map(|g| g.revision);
            entry["cert_bindings"] = json!(plan_bindings(
                declared,
                &planned_bindings,
                &p.declared.account,
                revision,
                allow_binding_removal
            ));
        }
    }
    if apply && refused != 0 {
        return Err("UDB_GRANT_OWNED_BY_OTHER or revoked grant: reconciliation refused before any mutation; run identity diff".into());
    }
    let mut results = vec![];
    // The grant revision every binding must have been reviewed at.
    let mut revisions: BTreeMap<String, i64> = plans
        .iter()
        .filter_map(|p| {
            let grant = live
                .iter()
                .find(|g| g.active && g.account == p.declared.account)?;
            Some((grant.account.clone(), grant.revision))
        })
        .collect();
    if apply {
        for p in &mut plans {
            let d = &mut p.declared;
            let reason = if d.reason.is_empty() {
                "udb identity apply"
            } else {
                &d.reason
            };
            let mut user = match p.user.take() {
                Some(u) => u,
                None => {
                    let declared = d.provision.as_ref().ok_or("missing account declaration")?;
                    auth.create_user(req(
                        authn_pb::CreateUserRequest {
                            username: declared.username.clone(),
                            email: declared.email.clone(),
                            password: p.password.take().ok_or("missing password reference")?.0,
                            tenant_id: tenant.clone(),
                            project_id: d.project.clone(),
                            account_kind: user_pb::AccountKind::ServiceAccount as i32,
                            profile_attributes: BTreeMap::from([(
                                "udb.identity.managed".into(),
                                "v1".into(),
                            )])
                            .into_iter()
                            .collect(),
                            context: Some(context(&tenant, &d.project)),
                            ..Default::default()
                        },
                        &tenant,
                    )?)
                    .await
                    .map_err(|s| rpc_error("create service account", s))?
                    .into_inner()
                    .user
                    .ok_or("CreateUser returned no account")?
                }
            };
            verify_user(&user, d, &tenant)?;
            d.account = user.user_id.clone();
            if user.status != user_pb::UserStatus::Active as i32 {
                user = auth
                    .change_user_status(req(
                        authn_pb::ChangeUserStatusRequest {
                            user_id: d.account.clone(),
                            new_status: user_pb::UserStatus::Active as i32,
                            reason: reason.into(),
                            context: Some(context(&tenant, &d.project)),
                        },
                        &tenant,
                    )?)
                    .await
                    .map_err(|s| rpc_error("activate owned service account", s))?
                    .into_inner()
                    .user
                    .ok_or("activation returned no account")?;
                verify_user(&user, d, &tenant)?;
                if user.status != user_pb::UserStatus::Active as i32 {
                    return Err("server did not activate the declared account".into());
                }
            }
            let mut revision = 0;
            let mut grant_changed = false;
            let mut messages = Vec::new();
            for s in &p.steps {
                let grant = match s {
                    IdentityStep::Unchanged | IdentityStep::Refused { .. } => continue,
                    IdentityStep::Create => {
                        auth.create_service_account_grant(req(
                            authn_pb::CreateServiceAccountGrantRequest {
                                tenant_id: tenant.clone(),
                                user_id: d.account.clone(),
                                service_identity: d.identity.clone(),
                                project_id: d.project.clone(),
                                approved_scopes: checked_scopes(&[], &d.scopes)?,
                                reason: reason.into(),
                            },
                            &tenant,
                        )?)
                        .await
                        .map_err(|s| rpc_error("create grant", s))?
                        .into_inner()
                        .grant
                    }
                    IdentityStep::Transfer {
                        from,
                        expected_revision,
                    } => {
                        auth.transfer_service_account_grant(req(
                            authn_pb::TransferServiceAccountGrantRequest {
                                tenant_id: tenant.clone(),
                                from_user_id: from.clone(),
                                to_user_id: d.account.clone(),
                                expected_revision: *expected_revision,
                                reason: reason.into(),
                            },
                            &tenant,
                        )?)
                        .await
                        .map_err(|s| rpc_error("explicit grant transfer", s))?
                        .into_inner()
                        .grant
                    }
                    IdentityStep::RotateIdentity { expected_revision } => {
                        let response = auth
                            .rotate_service_account_identity(req(
                                authn_pb::RotateServiceAccountIdentityRequest {
                                    tenant_id: tenant.clone(),
                                    user_id: d.account.clone(),
                                    new_service_identity: d.identity.clone(),
                                    expected_revision: revision.max(*expected_revision),
                                    reason: reason.into(),
                                },
                                &tenant,
                            )?)
                            .await
                            .map_err(|s| rpc_error("rotate grant identity", s))?
                            .into_inner();
                        messages.push(response.message);
                        response.grant
                    }
                    IdentityStep::ReplaceScopes { expected_revision } => {
                        let response = auth
                            .replace_service_account_grant(req(
                                authn_pb::ReplaceServiceAccountGrantRequest {
                                    tenant_id: tenant.clone(),
                                    user_id: d.account.clone(),
                                    approved_scopes: checked_scopes(&[], &d.scopes)?,
                                    project_id: d.project.clone(),
                                    expected_revision: revision.max(*expected_revision),
                                    reason: reason.into(),
                                },
                                &tenant,
                            )?)
                            .await
                            .map_err(|s| rpc_error("review grant scopes", s))?
                            .into_inner();
                        messages.push(response.message);
                        response.grant
                    }
                }
                .ok_or("grant mutation returned no durable grant")?;
                let grant = live_grant(&grant, &tenant)?;
                if grant.account != d.account || !grant.active {
                    return Err("grant mutation returned mismatched authority".into());
                }
                revision = grant.revision;
                grant_changed = true;
            }
            let final_grant = auth
                .get_service_account_grant(req(
                    authn_pb::GetServiceAccountGrantRequest {
                        tenant_id: tenant.clone(),
                        user_id: d.account.clone(),
                    },
                    &tenant,
                )?)
                .await
                .map_err(|s| rpc_error("verify final grant", s))?
                .into_inner()
                .grant
                .ok_or("grant read returned no record")?;
            let final_grant = live_grant(&final_grant, &tenant)?;
            if !final_grant.active
                || final_grant.account != d.account
                || final_grant.identity != d.identity
                || final_grant.project != d.project
                || sorted_scopes(&final_grant.scopes) != sorted_scopes(&d.scopes)
            {
                return Err("current durable grant differs from the applied declaration".into());
            }
            revision = final_grant.revision;
            for (k, s) in d.api_keys.iter().zip(&p.keys) {
                let scopes = checked_scopes(&k.scopes, &d.scopes)?;
                match s {
                    KeyStep::Unchanged { .. } | KeyStep::ReviewScopes { .. } => {
                        let id = match s {
                            KeyStep::Unchanged { key_id } | KeyStep::ReviewScopes { key_id } => {
                                key_id
                            }
                            _ => unreachable!(),
                        };
                        // A changed grant revision also needs explicit key re-review.
                        if !matches!(s, KeyStep::Unchanged { .. }) || grant_changed {
                            let key = key_client
                                .update_api_key(req(
                                    key_pb::UpdateApiKeyRequest {
                                        key_id: id.clone(),
                                        scopes,
                                        context: Some(context(&tenant, &d.project)),
                                        update_mask: Some(prost_types::FieldMask {
                                            paths: vec!["scopes".into()],
                                        }),
                                        ..Default::default()
                                    },
                                    &tenant,
                                )?)
                                .await
                                .map_err(|s| rpc_error("review key scopes", s))?
                                .into_inner()
                                .key
                                .ok_or("key update returned no key")?;
                            if key.owner_id != d.account
                                || key.tenant_id != tenant
                                || key.project_id != d.project
                            {
                                return Err("key update returned mismatched authority".into());
                            }
                            let out = output_path(&base, &k.secret_output)?;
                            let saved = Secret(
                                read_private(&out, 4096)?
                                    .trim_end_matches(['\r', '\n'])
                                    .into(),
                            );
                            verify_secret(&mut key_client, &saved, &key, &tenant).await?;
                        }
                    }
                    KeyStep::Create | KeyStep::Rotate { .. } => {
                        let out = output_path(&base, &k.secret_output)?;
                        let intent = json!({"schema":1,"tenant":tenant,"project":d.project,"account":d.account,"name":k.name,"previous_key_id":k.rotate_from});
                        publish_private(
                            &sidecar(&out, ".udb-intent.json"),
                            &serde_json::to_vec(&intent)
                                .map_err(|_| "cannot encode pending intent")?,
                        )?;
                        let (key, secret) = match s {
                            KeyStep::Create => {
                                let r = key_client
                                    .create_api_key(req(
                                        key_pb::CreateApiKeyRequest {
                                            name: k.name.clone(),
                                            owner_type: key_entity::ApiKeyOwnerType::ServiceAccount
                                                as i32,
                                            owner_id: d.account.clone(),
                                            scopes,
                                            context: Some(context(&tenant, &d.project)),
                                            ..Default::default()
                                        },
                                        &tenant,
                                    )?)
                                    .await
                                    .map_err(|s| {
                                        rpc_error("create key (pending intent retained)", s)
                                    })?
                                    .into_inner();
                                (
                                    r.key.ok_or(
                                        "key creation returned no record; pending intent retained",
                                    )?,
                                    Secret(r.plain_key),
                                )
                            }
                            KeyStep::Rotate { from } => {
                                let r = key_client
                                    .rotate_api_key(req(
                                        key_pb::RotateApiKeyRequest {
                                            key_id: from.clone(),
                                            rotation_reason: reason.into(),
                                            context: Some(context(&tenant, &d.project)),
                                            overlap_seconds: i64::from(k.overlap_seconds),
                                        },
                                        &tenant,
                                    )?)
                                    .await
                                    .map_err(|s| {
                                        rpc_error("rotate key (pending intent retained)", s)
                                    })?
                                    .into_inner();
                                if r.previous_key_id != *from {
                                    return Err("rotation returned the wrong predecessor; pending intent retained".into());
                                }
                                (
                                    r.key.ok_or(
                                        "rotation returned no record; pending intent retained",
                                    )?,
                                    Secret(r.plain_key),
                                )
                            }
                            _ => unreachable!(),
                        };
                        if key.owner_id != d.account
                            || key.tenant_id != tenant
                            || key.project_id != d.project
                            || key.name != k.name
                            || key.status != key_entity::ApiKeyStatus::Active as i32
                        {
                            return Err(
                                "minted key has mismatched authority; pending intent retained"
                                    .into(),
                            );
                        }
                        verify_secret(&mut key_client, &secret, &key, &tenant).await?;
                        publish_private(&out, secret.0.as_bytes())?;
                        let receipt = KeyReceipt {
                            schema: 1,
                            tenant: tenant.clone(),
                            project: d.project.clone(),
                            account: d.account.clone(),
                            name: k.name.clone(),
                            key_id: key.key_id,
                            previous_key_id: k.rotate_from.clone(),
                        };
                        publish_private(
                            &sidecar(&out, ".udb-receipt.json"),
                            &serde_json::to_vec(&receipt)
                                .map_err(|_| "cannot encode completion receipt")?,
                        )?;
                    }
                }
            }
            if d.roles.is_some() {
                for step in plan_roles(&p.role_ids, &p.live_roles, allow_binding_removal) {
                    match step.action {
                        "add" => {
                            authz
                                .assign_role(req(
                                    authz_pb::AssignRoleRequest {
                                        user_id: d.account.clone(),
                                        role_id: step.role_id,
                                        tenant_id: tenant.clone(),
                                        project_id: d.project.clone(),
                                        ..Default::default()
                                    },
                                    &tenant,
                                )?)
                                .await
                                .map_err(|s| rpc_error("assign declared role", s))?;
                        }
                        "remove" => {
                            authz
                                .revoke_role(req(
                                    authz_pb::RevokeRoleRequest {
                                        user_id: d.account.clone(),
                                        user_role_id: step.user_role_id,
                                        reason: reason.into(),
                                        ..Default::default()
                                    },
                                    &tenant,
                                )?)
                                .await
                                .map_err(|s| rpc_error("revoke undeclared role", s))?;
                        }
                        _ => {}
                    }
                }
            }
            if let Some(declared) = &d.cert_bindings {
                // Read after the grant changes: they decide what is stale.
                let current = load_bindings(&mut auth, &tenant).await?;
                for step in plan_bindings(
                    declared,
                    &current,
                    &d.account,
                    Some(revision),
                    allow_binding_removal,
                ) {
                    if matches!(step.action, "remove" | "reissue") {
                        auth.revoke_certificate_binding(req(
                            authn_pb::RevokeCertificateBindingRequest {
                                tenant_id: tenant.clone(),
                                binding_id: step.binding_id.clone(),
                                reason: reason.into(),
                            },
                            &tenant,
                        )?)
                        .await
                        .map_err(|s| rpc_error("revoke certificate binding", s))?;
                    }
                    if matches!(step.action, "add" | "reissue") {
                        auth.create_certificate_binding(req(
                            authn_pb::CreateCertificateBindingRequest {
                                tenant_id: tenant.clone(),
                                user_id: d.account.clone(),
                                selector_kind: step.selector_kind,
                                selector_value: step.selector_value,
                                scope_subset: step.scopes,
                                reason: reason.into(),
                                ..Default::default()
                            },
                            &tenant,
                        )?)
                        .await
                        .map_err(|s| rpc_error("create certificate binding", s))?;
                    }
                }
            }
            // Planned again now that the account exists.
            let tenant_steps = plan_tenants(&mut auth, d, &tenant).await?;
            let approved = apply_tenants(&mut auth, d, &tenant_steps, &tenant, reason).await?;
            revisions.insert(d.account.clone(), revision);
            // The server names every credential a grant change stopped. The API
            // keys declared here were reviewed again just above.
            results.push(json!({"account":d.account,"identity":d.identity,"revision":revision,"messages":messages,"tenants":approved}));
        }
    }
    let bindings = load_bindings(&mut auth, &tenant).await?;
    let now = unix_now();
    let stopped = stopped_bindings(&bindings, &revisions, now);
    // After an apply the credentials have already stopped; the messages above
    // and `stopped_certificate_bindings` name them.
    let will_stop: Vec<Value> = if apply {
        Vec::new()
    } else {
        plans
            .iter()
            .filter(|p| {
                !p.steps
                    .iter()
                    .any(|step| matches!(step, IdentityStep::Refused { .. }))
            })
            .filter_map(|p| {
                let grant = live
                    .iter()
                    .find(|g| g.active && g.account == p.declared.account)?;
                Some(credentials_that_would_stop(
                    grant,
                    &p.declared,
                    &p.live_keys,
                    &bindings,
                    now,
                ))
            })
            .flatten()
            .collect()
    };
    for credential in &will_stop {
        eprintln!(
            "WARNING: apply will stop {} {} of account {}: {}.",
            credential["kind"].as_str().unwrap_or_default(),
            credential["name"]
                .as_str()
                .or(credential["selector_value"].as_str())
                .unwrap_or_default(),
            credential["account"].as_str().unwrap_or_default(),
            credential["reason"].as_str().unwrap_or_default(),
        );
    }
    for binding in &stopped {
        eprintln!(
            "WARNING: certificate binding {} '{}' of account {} no longer works: it was reviewed \
             at grant revision {} and the grant is at {}. Re-issue it: udb auth cert-binding \
             revoke, then create.",
            binding.selector_kind,
            binding.selector_value,
            binding.user_id,
            binding.grant_revision,
            revisions[&binding.user_id],
        );
    }
    let declared: BTreeSet<_> = plans.iter().map(|p| p.declared.account.as_str()).collect();
    Ok(
        json!({"tenant_id":tenant,"applied":apply,"plan":report,"refused":refused,"results":results,
        "will_stop":will_stop,
        "stopped_certificate_bindings":stopped.iter().map(|b|json!({"binding_id":b.binding_id,"account":b.user_id,"selector_kind":b.selector_kind,"selector_value":b.selector_value,"reviewed_revision":b.grant_revision})).collect::<Vec<_>>(),
        "undeclared_active_grants":live.iter().filter(|g|g.active && !declared.contains(g.account.as_str())).map(|g|json!({"account":g.account,"identity":g.identity})).collect::<Vec<_>>() }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_names_the_credentials_an_apply_would_stop() {
        let grant = LiveGrant {
            account: "acc".into(),
            identity: "spiffe://a/x".into(),
            project: String::new(),
            scopes: vec!["udb:read".into(), "udb:write".into()],
            active: true,
            revision: 3,
        };
        let key = |name: &str, scopes: &str, revision: i64| key_entity::ApiKey {
            key_id: format!("id-{name}"),
            name: name.into(),
            status: key_entity::ApiKeyStatus::Active as i32,
            scopes_json: scopes.into(),
            metadata_json: json!({"grant_revision": revision}).to_string(),
            ..Default::default()
        };
        let keys = [
            key("reader", r#"["udb:read"]"#, 3),
            key("writer", r#"["udb:read","udb:write"]"#, 3),
            // Already stopped by an earlier change: nothing left to stop.
            key("old", r#"["udb:write"]"#, 2),
        ];
        let binding = |scopes: &str| user_pb::CertificateBinding {
            binding_id: "b1".into(),
            user_id: "acc".into(),
            status: "ACTIVE".into(),
            grant_revision: 3,
            scope_subset_json: scopes.into(),
            ..Default::default()
        };
        let ids = |declared: &DeclaredAccount, bindings: &[user_pb::CertificateBinding]| {
            credentials_that_would_stop(&grant, declared, &keys, bindings, 100)
                .iter()
                .map(|c| {
                    c["name"]
                        .as_str()
                        .or(c["binding_id"].as_str())
                        .unwrap_or_default()
                        .to_string()
                })
                .collect::<Vec<_>>()
        };
        let writes = [binding(r#"["udb:write"]"#)];
        // No change, or only more scopes: nothing stops.
        let same = declared("acc", "spiffe://a/x", &["udb:write", "udb:read"]);
        assert!(ids(&same, &writes).is_empty());
        let wider = declared("acc", "spiffe://a/x", &["udb:read", "udb:write", "udb:x"]);
        assert!(ids(&wider, &writes).is_empty());
        // Dropping udb:write stops what uses it. A binding without scopes of its
        // own follows the grant.
        let narrower = declared("acc", "spiffe://a/x", &["udb:read"]);
        assert_eq!(ids(&narrower, &writes), ["writer", "b1"]);
        assert_eq!(ids(&narrower, &[binding("[]")]), ["writer"]);
        // A new identity stops everything reviewed under the old one.
        let renamed = declared("acc", "spiffe://a/y", &["udb:read", "udb:write"]);
        assert_eq!(ids(&renamed, &writes), ["reader", "writer", "b1"]);
    }

    fn declared(account: &str, identity: &str, scopes: &[&str]) -> DeclaredAccount {
        DeclaredAccount {
            account: account.into(),
            identity: identity.into(),
            project: String::new(),
            scopes: scopes.iter().map(|s| s.to_string()).collect(),
            reason: String::new(),
            provision: None,
            api_keys: vec![],
            roles: None,
            cert_bindings: None,
            tenants: None,
            tenant_scopes: None,
            tenants_expire_in_days: None,
        }
    }

    fn grant(account: &str, identity: &str, scopes: &[&str], revision: i64) -> LiveGrant {
        LiveGrant {
            account: account.into(),
            identity: identity.into(),
            project: String::new(),
            scopes: scopes.iter().map(|s| s.to_string()).collect(),
            active: true,
            revision,
        }
    }

    #[test]
    fn tenants_are_declared_as_all_or_a_list_and_need_the_exchange_scope() {
        let home = "11111111-1111-1111-1111-111111111111";
        let mut d = declared("", "svc-a", &["udb:read", EXCHANGE_SCOPE]);
        d.tenants = serde_yaml::from_str("all").expect("all");
        assert!(validate_tenants(&d, home).is_ok());
        assert_eq!(membership_scopes(&d), vec!["udb:read".to_string()]);
        d.tenants = serde_yaml::from_str("some").expect("word");
        assert!(validate_tenants(&d, home).is_err());
        d.tenants = Some(DeclaredTenants::Listed(vec![home.to_string()]));
        assert!(validate_tenants(&d, home).is_err(), "its own tenant");
        d.tenants = serde_yaml::from_str("[22222222-2222-2222-2222-222222222222]").expect("list");
        assert!(validate_tenants(&d, home).is_ok());
        d.scopes = vec!["udb:read".into()];
        assert!(validate_tenants(&d, home).is_err(), "no exchange scope");
    }

    #[test]
    fn a_standing_membership_is_left_until_it_differs_or_nears_its_end() {
        let scopes = vec!["udb:read".to_string()];
        let held = |scopes_json: &str, expires: i64| {
            vec![user_pb::ServiceAccountTenantMembership {
                user_id: "u".into(),
                status: "ACTIVE".into(),
                approved_scopes_json: scopes_json.into(),
                expires_at: Some(prost_types::Timestamp {
                    seconds: expires,
                    nanos: 0,
                }),
                ..Default::default()
            }]
        };
        let far = MEMBERSHIP_RENEW_SECS * 3;
        assert_eq!(membership_action(&[], "u", "", &scopes, 0), "add");
        let same = held("[\"udb:read\"]", far);
        assert_eq!(membership_action(&same, "u", "", &scopes, 0), "unchanged");
        assert_eq!(
            membership_action(&same, "u", "", &scopes, far - 1),
            "replace"
        );
        let other = held("[\"udb:write\"]", far);
        assert_eq!(membership_action(&other, "u", "", &scopes, 0), "replace");
    }

    #[test]
    fn matching_grant_is_unchanged() {
        let live = [grant(
            "a",
            "billing",
            &["udb:data:read", "udb:data:write"],
            3,
        )];
        assert_eq!(
            plan_identity(
                &declared(
                    "a",
                    "billing",
                    &["udb:data:write", "udb:data:read", "udb:data:read"]
                ),
                &live,
                false
            ),
            vec![IdentityStep::Unchanged]
        );
    }

    #[test]
    fn identity_held_by_another_account_needs_allow_transfer() {
        let live = [grant("prod", "billing", &["udb:data:read"], 7)];
        assert!(
            matches!(&plan_identity(&declared("dev", "billing", &["udb:data:read"]), &live, false)[..], [IdentityStep::Refused { reason, .. }] if reason == "UDB_GRANT_OWNED_BY_OTHER")
        );
        assert_eq!(
            plan_identity(&declared("dev", "billing", &["udb:data:read"]), &live, true),
            vec![IdentityStep::Transfer {
                from: "prod".into(),
                expected_revision: 7
            }]
        );
    }

    #[test]
    fn create_rotate_and_replace() {
        assert_eq!(
            plan_identity(&declared("n", "new", &["udb:data:read"]), &[], false),
            vec![IdentityStep::Create]
        );
        assert_eq!(
            plan_identity(
                &declared("a", "new", &["udb:data:write"]),
                &[grant("a", "old", &["udb:data:read"], 2)],
                false
            ),
            vec![
                IdentityStep::RotateIdentity {
                    expected_revision: 2
                },
                IdentityStep::ReplaceScopes {
                    expected_revision: 2
                }
            ]
        );
    }

    #[test]
    fn malformed_live_scopes_are_refused_instead_of_becoming_empty() {
        for scopes in ["null", "{}", "[1]", "not json", "[]", "[\"udb:admin\"]"] {
            let g = user_pb::ServiceAccountGrant {
                user_id: "10000000-0000-0000-0000-000000000001".into(),
                tenant_id: "tenant".into(),
                service_identity: "billing".into(),
                status: "ACTIVE".into(),
                revision: 1,
                approved_scopes_json: scopes.into(),
                ..Default::default()
            };
            assert!(
                live_grant(&g, "tenant").is_err(),
                "malformed scopes must not become a mutation plan: {scopes}"
            );
        }
    }

    #[test]
    fn declaration_rejects_foreign_duplicate_and_plaintext_secret_fields() {
        let account = "10000000-0000-0000-0000-000000000001";
        let d = declared(account, "billing", &["data:read"]);
        let file = IdentityFile {
            tenant: "tenant-a".into(),
            service_accounts: vec![d.clone()],
        };
        assert!(validate_declarations(&file, "tenant-b", Path::new(".")).is_err());
        let duplicate = IdentityFile {
            tenant: "tenant-a".into(),
            service_accounts: vec![d.clone(), d],
        };
        assert!(validate_declarations(&duplicate, "tenant-a", Path::new(".")).is_err());
        assert!(serde_json::from_value::<IdentityFile>(json!({"tenant":"tenant-a","service_accounts":[{"identity":"billing","scopes":["data:read"],"provision":{"username":"billing","email":"billing@example.invalid","password":"plaintext"}}]})).is_err());
    }

    #[test]
    fn receipt_is_not_authority_for_another_owner_or_rotation() {
        let k = DeclaredKey {
            name: "runtime".into(),
            scopes: vec!["data:read".into()],
            secret_output: "key".into(),
            rotate_from: "old".into(),
            overlap_seconds: 0,
        };
        let r = KeyReceipt {
            schema: 1,
            tenant: "tenant".into(),
            project: "project".into(),
            account: "account".into(),
            name: "runtime".into(),
            key_id: "new".into(),
            previous_key_id: "old".into(),
        };
        assert!(r.matches(&k, "account", "tenant", "project"));
        assert!(!r.matches(&k, "another", "tenant", "project"));
        assert!(!r.matches(&k, "account", "foreign", "project"));
        let changed = DeclaredKey {
            rotate_from: "different".into(),
            ..k
        };
        assert!(!r.matches(&changed, "account", "tenant", "project"));
    }

    #[test]
    fn typed_refusal_is_retained_without_server_credential_text() {
        let mut status = Status::unknown("credential-that-must-not-be-printed");
        let detail = udb::proto::ErrorDetail {
            reason: "UDB_GRANT_OWNED_BY_OTHER".into(),
            ..Default::default()
        };
        status.metadata_mut().insert_bin(
            "udb-error-detail-bin",
            tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
        );
        let error = rpc_error("create grant", status);
        assert!(error.contains("UDB_GRANT_OWNED_BY_OTHER"));
        assert!(!error.contains("credential-that-must-not-be-printed"));
        let mut status = Status::unknown("another secret");
        let detail = udb::proto::ErrorDetail {
            reason: "UDB_SECRET\nunsafe".into(),
            ..Default::default()
        };
        status.metadata_mut().insert_bin(
            "udb-error-detail-bin",
            tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
        );
        assert!(!rpc_error("create grant", status).contains("unsafe"));
    }

    /// Every native RPC carries a request context of the CLI's own (an older
    /// broker refuses one without). `load_grants` and every other
    /// reconciliation step build their requests here.
    #[test]
    fn identity_requests_carry_a_request_context_and_the_tenant() {
        let first = req((), "tenant-a").expect("request");
        let second = req((), "tenant-a").expect("request");
        let id = |request: &Request<()>| {
            request
                .metadata()
                .get("x-correlation-id")
                .expect("a correlation id on every request")
                .to_str()
                .expect("ascii")
                .to_string()
        };
        assert!(id(&first).starts_with("udb-cli-"));
        assert_ne!(id(&first), id(&second), "one id per request");
        assert_eq!(
            first
                .metadata()
                .get("x-tenant-id")
                .unwrap()
                .to_str()
                .unwrap(),
            "tenant-a"
        );
    }

    /// The exact refusal the consumer saw as a bare `UDB_VALIDATION_FAILED`.
    #[test]
    fn validation_refusal_prints_the_field_violation() {
        let detail = udb::proto::ErrorDetail {
            reason: "UDB_VALIDATION_FAILED".into(),
            field_violations: vec![udb::proto::ErrorFieldViolation {
                field: "request_context".into(),
                description: "must include x-correlation-id, x-request-id, or traceparent".into(),
            }],
            ..Default::default()
        };
        let mut status = Status::unknown("free-form server text");
        status.metadata_mut().insert_bin(
            "udb-error-detail-bin",
            tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
        );
        let error = rpc_error("list grants", status);
        assert!(error.contains("UDB_VALIDATION_FAILED"), "{error}");
        assert!(
            error.contains("request_context: must include x-correlation-id"),
            "{error}"
        );
        assert!(!error.contains("free-form server text"), "{error}");
    }

    #[test]
    fn refusal_prints_what_is_missing_and_the_hint_on_one_bounded_line() {
        let detail = udb::proto::ErrorDetail {
            reason: "UDB_SCOPE_MISSING".into(),
            missing: [("scope".to_string(), "udb:authn:admin\r\nforged".to_string())]
                .into_iter()
                .collect(),
            fix_hint: "Add the scope to the grant.".into(),
            ..Default::default()
        };
        let mut status = Status::unknown("denied");
        status.metadata_mut().insert_bin(
            "udb-error-detail-bin",
            tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
        );
        let error = rpc_error("create grant", status);
        assert!(
            error.contains("missing scope: udb:authn:adminforged"),
            "{error}"
        );
        assert!(error.contains("Add the scope to the grant."), "{error}");
        assert!(!error.contains('\n') && !error.contains('\r'), "{error}");
    }

    fn account(kind: user_pb::AccountKind, tenant: &str) -> user_pb::User {
        user_pb::User {
            user_id: "5f0c7a7e-2f6b-4f7e-9d5a-0d3f6f3f1a11".into(),
            tenant_id: tenant.into(),
            account_kind: kind as i32,
            status: user_pb::UserStatus::PendingVerification as i32,
            ..Default::default()
        }
    }

    #[test]
    fn activation_applies_only_to_a_service_account_of_the_tenant() {
        let service = account(user_pb::AccountKind::ServiceAccount, "tenant-a");
        assert!(verify_service_account_activation(&service, "tenant-a").is_ok());
        assert!(
            verify_service_account_activation(&service, "tenant-b").is_err(),
            "another tenant's account is refused"
        );
        let person = account(user_pb::AccountKind::Person, "tenant-a");
        assert!(
            verify_service_account_activation(&person, "tenant-a").is_err(),
            "a person keeps their channel verification"
        );
    }

    #[cfg(unix)]
    #[test]
    fn private_publication_is_exclusive_and_refuses_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let directory =
            std::env::temp_dir().join(format!("udb-identity-file-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        let path = output_path(&directory, "owned.key").unwrap();
        publish_private(&path, b"one-time-test-value").unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(publish_private(&path, b"replacement").is_err());
        assert_eq!(read_private(&path, 4096).unwrap(), "one-time-test-value");
        let link = directory.join("link.key");
        symlink(&path, &link).unwrap();
        assert!(read_private(&link, 4096).is_err());
        assert!(publish_private(&link, b"replacement").is_err());
        fs::remove_file(link).unwrap();
        fs::remove_file(path).unwrap();
        fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn roles_and_bindings_are_additive_unless_removal_is_asked_for() {
        let text = |value: &str| value.to_string();
        let held = vec![(text("a1"), text("r1")), (text("a2"), text("r2"))];
        let wanted = vec![text("r1"), text("r3")];
        let actions = |remove| -> Vec<(String, &'static str)> {
            plan_roles(&wanted, &held, remove)
                .into_iter()
                .map(|step| (step.role_id, step.action))
                .collect()
        };
        assert_eq!(
            actions(false),
            vec![
                (text("r1"), "unchanged"),
                (text("r3"), "add"),
                (text("r2"), "kept_undeclared")
            ]
        );
        assert_eq!(actions(true)[2], (text("r2"), "remove"));

        let live = |value: &str, revision| user_pb::CertificateBinding {
            binding_id: format!("id-{value}"),
            user_id: text("acc"),
            selector_kind: text("DNS_SAN"),
            selector_value: text(value),
            status: text("ACTIVE"),
            grant_revision: revision,
            ..Default::default()
        };
        let declared = |value: &str| DeclaredBinding {
            selector_kind: text("DNS_SAN"),
            selector_value: text(value),
            scopes: Vec::new(),
        };
        let current = [live("same", 2), live("old", 1), live("extra", 2)];
        let wanted = [declared("same"), declared("old"), declared("new")];
        let actions = |remove| -> Vec<&'static str> {
            plan_bindings(&wanted, &current, "acc", Some(2), remove)
                .iter()
                .map(|step| step.action)
                .collect()
        };
        assert_eq!(
            actions(false),
            vec!["unchanged", "stale", "add", "kept_undeclared"]
        );
        assert_eq!(actions(true), vec!["unchanged", "reissue", "add", "remove"]);
    }

    #[test]
    fn a_generated_password_is_written_once_and_satisfies_the_policy() {
        let dir = std::env::temp_dir().join(format!("udb-secret-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).expect("mkdir");
        let reference: SecretRef =
            serde_yaml::from_str("{file: svc.password, generate: true}").expect("parse");
        assert!(reference.pending(&dir));
        let first = reference.resolve(&dir).expect("generate").expose();
        assert!(!reference.pending(&dir));
        assert_eq!(reference.resolve(&dir).expect("reuse").expose(), first);
        let from_env: SecretRef =
            serde_yaml::from_str("{env: PASSWORD, generate: true}").expect("parse");
        assert!(from_env.validate().is_err());
        let _ = fs::remove_dir_all(dir);
    }
}
