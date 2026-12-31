//! Real Casbin-driven authorization.
//!
//! The [`AuthzSnapshot`] is enforced through an actual [`casbin::Enforcer`]
//! running an advanced **PERM** model (request / policy / role / effect /
//! matchers): RBAC with tenant domains and glob resource/action matching via
//! the registered `udbMatch` function (see [`udb_match`]). Deny override is enforced before Casbin because Rust Casbin's
//! built-in effector does not reliably apply the combined deny/allow expression
//! when deny lines are loaded into the enforcer (verified: doing so lets a broad
//! allow win over an explicit deny). Only Allow lines enter the enforcer; an
//! explicit matched Deny short-circuits in Rust beforehand.
//!
//! ABAC gates that the Casbin RBAC matcher does not express — required scopes,
//! attribute conditions, ReBAC relationship tuples, and purpose — pre-filter
//! which policies enter the enforcer. Casbin then drives subject/role/resource/
//! action/domain matching and the allow/deny effect.
//!
//! ## Operator-configurable model
//! The Casbin model is NOT hardcoded: an operator may supply their own
//! `model.conf` via `UDB_AUTHZ_CASBIN_MODEL_PATH` (file) or `UDB_AUTHZ_CASBIN_MODEL`
//! (inline text); absent both, the embedded [`CASBIN_MODEL`] default is used.
//! Any Casbin matcher / effect / role-definition and any built-in function
//! (`keyMatch`, `keyMatch2/3/4`, `regexMatch`, `globMatch`, `ipMatch`, plus
//! UDB's `udbMatch`) are honored. The **request/policy token contract** the loader maps UDB rows onto
//! is fixed: requests are `r = sub, dom, obj, act`; DB-derived policy lines are
//! `p = sub, dom, obj, act, eft`; the role grouping is `g = _, _`
//! (subject → role). Custom models must keep this token shape; everything else
//! (matchers, effect, functions) is free. [`validate_casbin_model`] parse-checks
//! the configured model at startup so a malformed override fails fast.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use casbin::function_map::OperatorFunction;
use casbin::rhai::Dynamic;
use casbin::{CoreApi, DefaultModel, Enforcer, MemoryAdapter, MgmtApi};
use sha2::{Digest, Sha256};

use super::{AuthzPolicy, AuthzQuery, AuthzSnapshot, Decision, Effect, conditions_match, wildcard};

/// For a denial with no matching allow: the same-tenant allow rule that comes
/// closest to matching, and the attributes it fails on (action, object,
/// purpose, project, scopes, subject/role, conditions, relationship).
/// Only rules of the caller's own tenant are considered. Selector expectations
/// and failed attribute names are safe to report; condition values and other
/// identities are omitted. A denial never describes another tenant's policy.
fn closest_allow_miss(
    snapshot: &AuthzSnapshot,
    roles: &[String],
    req: &AuthzQuery<'_>,
) -> Option<(String, BTreeMap<String, String>)> {
    let principal = req.principal;
    let selectors = req.resource.selectors();
    let mut best: Option<(&AuthzPolicy, Vec<String>, BTreeMap<String, String>)> = None;
    for policy in snapshot.policies.iter().filter(|p| {
        p.enabled
            && p.effect == Effect::Allow
            && super::domain_match(&p.tenant, &principal.tenant_id)
    }) {
        let mut misses = Vec::new();
        let mut missing = BTreeMap::new();
        if !super::pattern_match(&policy.action, req.action) {
            misses.push("action".to_string());
            missing.insert("action".to_string(), policy.action.clone());
        }
        if !super::resource_match(&policy.resource, &selectors) {
            misses.push("object".to_string());
            missing.insert("object".to_string(), policy.resource.clone());
        }
        if !wildcard(&policy.purpose, req.purpose) {
            misses.push(format!(
                "purpose (the rule allows '{}', the request sent '{}')",
                policy.purpose, req.purpose
            ));
            missing.insert("purpose".to_string(), policy.purpose.clone());
        }
        if !super::domain_match(&policy.project, &principal.project_id) {
            misses.push(if principal.project_id.trim().is_empty() {
                format!(
                    "project (the rule is bound to project '{}', the request named no project)",
                    policy.project.trim()
                )
            } else {
                format!(
                    "project (the rule is bound to project '{}', the request is in '{}')",
                    policy.project.trim(),
                    principal.project_id
                )
            });
            missing.insert("project".to_string(), policy.project.clone());
        }
        let missing_scopes: Vec<&str> = policy
            .required_scopes
            .iter()
            .filter(|scope| !principal.has_scope(scope))
            .map(String::as_str)
            .collect();
        if !missing_scopes.is_empty() {
            misses.push(format!("scopes (missing {})", missing_scopes.join(", ")));
            missing.insert("scope".to_string(), missing_scopes.join(", "));
        }
        if !super::subject_match(&policy.subject, &principal.identities())
            || !super::role_match(&policy.role, roles)
        {
            misses.push(
                "subject/role (bind this principal to the rule's role or subject)".to_string(),
            );
            missing.insert(
                "identity".to_string(),
                "subject or role binding".to_string(),
            );
        }
        if !conditions_match(&policy.conditions, req.attributes) {
            misses.push("attribute conditions".to_string());
            let attributes: Vec<&str> = policy
                .conditions
                .iter()
                .filter(|(key, want)| req.attributes.get(*key) != Some(*want))
                .map(|(key, _)| key.as_str())
                .collect();
            missing.insert("attributes".to_string(), attributes.join(", "));
        }
        if !policy.relationship.is_empty()
            && !snapshot.has_tuple(principal, &policy.relationship, &req.resource.resource_name)
        {
            misses.push("relationship tuple".to_string());
            missing.insert("relationship".to_string(), policy.relationship.clone());
        }
        if misses.is_empty() {
            continue;
        }
        // Fewest failed attributes first; among equals the rule that names the
        // request most specifically. Without the specificity step the seeded
        // `organization_owner` rule (`*` everywhere, id 00000000-…-0a0002, the
        // lowest id) won every tie and hid the rule the caller was asking about,
        // e.g. a subject-bound rule that failed only on its project.
        if best.as_ref().is_none_or(|(current_policy, current, _)| {
            (
                misses.len(),
                std::cmp::Reverse(rule_specificity(policy)),
                std::cmp::Reverse(policy.priority),
                &policy.id,
            ) < (
                current.len(),
                std::cmp::Reverse(rule_specificity(current_policy)),
                std::cmp::Reverse(current_policy.priority),
                &current_policy.id,
            )
        }) {
            best = Some((policy, misses, missing));
        }
    }
    best.map(|(policy, misses, mut missing)| {
        missing.insert("candidate_rule".to_string(), policy.id.clone());
        let reason = format!(
            "the closest rule in this tenant ({}) fails on: {}",
            if policy.id.is_empty() {
                "unnamed"
            } else {
                policy.id.as_str()
            },
            misses.join("; ")
        );
        (reason, missing)
    })
}

/// How many selectors a rule names (not empty, not `*`): tenant, project,
/// subject, role, action, resource and purpose. Ranks equally-close denial
/// candidates so a rule written for this request outranks a catch-all.
fn rule_specificity(policy: &AuthzPolicy) -> usize {
    [
        policy.tenant.as_str(),
        policy.project.as_str(),
        policy.subject.as_str(),
        policy.role.as_str(),
        policy.action.as_str(),
        policy.resource.as_str(),
        policy.purpose.as_str(),
    ]
    .into_iter()
    .map(str::trim)
    .filter(|value| !value.is_empty() && *value != "*")
    .count()
}

/// The Casbin PERM model. RBAC-with-domains request + policy, a `g` role
/// grouping, allow effect, and `udbMatch` glob matching for resources and
/// actions. Explicit deny is checked before enforcement. `p.sub == "*"`
/// (wildcard subject) and empty/`*` domains are honored in the matcher so
/// legacy broad policies keep working.
pub(crate) const CASBIN_MODEL: &str = r#"[request_definition]
r = sub, dom, obj, act

[policy_definition]
p = sub, dom, obj, act, eft

[role_definition]
g = _, _

[policy_effect]
e = some(where (p_eft == allow)) && !some(where (p_eft == deny))

[matchers]
m = (p.sub == "*" || r.sub == p.sub || g(r.sub, p.sub)) && (p.dom == "*" || p.dom == "" || r.dom == p.dom) && (p.obj == "*" || udbMatch(r.obj, p.obj)) && (p.act == "*" || r.act == p.act || udbMatch(r.act, p.act))
"#;

/// Name of the UDB object/action matcher registered on every enforcer.
const UDB_MATCH_FN: &str = "udbMatch";

/// The object/action matcher the default model uses (`udbMatch`). It applies
/// the SAME rule as the explicit-deny path (`pattern_match`): exact, `*`, or a
/// `prefix.*` package glob that matches `prefix` and `prefix.<anything>` only, or a
/// path pattern such as `env/prod/*`.
/// `keyMatch2` treated the policy as an unescaped regex, so an allow on
/// `acme.hr.v1.*` also granted `acme.hr.v10.Secret` and every `.` matched any
/// character, while the same text as a deny did not.
pub(crate) fn udb_match(value: &str, pattern: &str) -> bool {
    super::pattern_match(pattern, value)
}

/// Empty selector → Casbin wildcard token.
fn slot(value: &str) -> String {
    slot_ref(value).to_string()
}

fn slot_ref(value: &str) -> &str {
    if value.trim().is_empty() { "*" } else { value }
}

/// Equivalent object requests must not repeat an entire Casbin policy scan.
/// Keep the same trimmed selector values and empty-resource wildcard used by
/// enforcement; only duplicate alternatives are removed.
fn decision_resource_selectors(req: &AuthzQuery<'_>) -> Vec<String> {
    let mut selectors = Vec::new();
    for selector in req.resource.selectors().into_iter().map(str::trim) {
        if !selector.is_empty() && !selectors.iter().any(|s| s == selector) {
            selectors.push(selector.to_string());
        }
    }
    if selectors.is_empty() {
        selectors.push("*".to_string());
    }
    selectors
}

/// For the exact embedded model, these independent matcher terms cannot become
/// true through any subject or role candidate. Exclude only such Allow rows
/// from the enforcer, using the model's raw domain slots and its registered
/// object/action matcher. Custom model matchers are never pre-filtered here.
fn default_model_candidate(
    policy: &AuthzPolicy,
    req: &AuthzQuery<'_>,
    selectors: &[String],
) -> bool {
    let domain = slot_ref(&policy.tenant);
    let action = slot_ref(&policy.action);
    let object = slot_ref(&policy.resource);
    (domain == "*" || domain == "" || domain == slot_ref(&req.principal.tenant_id))
        && (action == "*" || action == req.action || udb_match(req.action, action))
        && selectors
            .iter()
            .any(|selector| object == "*" || udb_match(selector, object))
}

/// Resolve precedence once: an operator-supplied file
/// (`UDB_AUTHZ_CASBIN_MODEL_PATH`) wins, then inline text
/// (`UDB_AUTHZ_CASBIN_MODEL`), else the embedded [`CASBIN_MODEL`] default. An
/// unreadable path is logged and falls through to the next source.
fn resolve_casbin_model_text_once() -> Arc<str> {
    if let Ok(path) = std::env::var("UDB_AUTHZ_CASBIN_MODEL_PATH") {
        let path = path.trim();
        if !path.is_empty() {
            match std::fs::read_to_string(path) {
                Ok(text) => return Arc::from(text.as_str()),
                Err(err) => tracing::error!(
                    %err,
                    path,
                    "UDB_AUTHZ_CASBIN_MODEL_PATH unreadable; falling back to inline/default authz model"
                ),
            }
        }
    }
    match std::env::var("UDB_AUTHZ_CASBIN_MODEL") {
        Ok(text) if !text.trim().is_empty() => Arc::from(text.as_str()),
        _ => Arc::from(CASBIN_MODEL),
    }
}

/// Process-wide model-text cache (item 17): the env vars are consulted once and
/// the selected model file, if any, is read once. The hot decision path only
/// clones the cached `Arc<str>`; it performs no env or filesystem access.
fn cached_casbin_model_text() -> Arc<str> {
    static CACHE: OnceLock<Arc<str>> = OnceLock::new();
    CACHE.get_or_init(resolve_casbin_model_text_once).clone()
}

/// Parsed-model cache keyed by model-text content hash. Parsing a `DefaultModel`
/// is not free; the configured model rarely changes, so cache it rather than
/// reparse per decision. `DefaultModel` is `Clone`.
fn model_cache() -> &'static tokio::sync::Mutex<HashMap<String, DefaultModel>> {
    static CACHE: OnceLock<tokio::sync::Mutex<HashMap<String, DefaultModel>>> = OnceLock::new();
    CACHE.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
}

fn model_text_hash(model_text: &str) -> String {
    format!("{:x}", Sha256::digest(model_text.as_bytes()))
}

async fn load_model(model_text: &str) -> Result<DefaultModel, String> {
    let key = model_text_hash(model_text);
    if let Some(model) = model_cache().lock().await.get(&key).cloned() {
        return Ok(model);
    }
    let model = DefaultModel::from_str(model_text)
        .await
        .map_err(|err| format!("model parse: {err}"))?;
    let mut cache = model_cache().lock().await;
    Ok(cache.entry(key).or_insert(model).clone())
}

/// Parse-check the operator-configured Casbin model so a malformed custom model
/// fails at startup instead of denying every request at runtime. Call this from
/// the service startup lifecycle.
pub(crate) async fn validate_casbin_model() -> Result<(), String> {
    let text = cached_casbin_model_text();
    DefaultModel::from_str(&text)
        .await
        .map(|_| ())
        .map_err(|err| format!("invalid UDB authz Casbin model: {err}"))
}

/// How many candidate policies belong to the caller's tenant (or to every
/// tenant): the count the audit keeps. Other tenants' candidates never decide
/// a request here and are not counted.
fn tenant_candidates(applicable: &[&AuthzPolicy], req: &AuthzQuery<'_>) -> usize {
    applicable
        .iter()
        .filter(|policy| {
            let domain = slot_ref(&policy.tenant);
            domain == "*" || domain.is_empty() || domain == slot_ref(&req.principal.tenant_id)
        })
        .count()
}

impl AuthzSnapshot {
    /// Authorize `req` through a real Casbin enforcer built from this snapshot.
    /// This is the production decision path for the native `AuthzService`.
    pub(crate) async fn casbin_authorize(&self, req: &AuthzQuery<'_>) -> Decision {
        use tracing::Instrument as _;
        // The Casbin model is operator-configurable but env/file resolution is
        // NOT per-decision (item 17): the text comes from a process-wide cache
        // (env read once; file read once), and parsed models are cached by
        // content hash.
        let model_text = cached_casbin_model_text();
        // Phase 10: a light span at the authz decision boundary. Joins the inbound
        // trace (extracted by `TraceExtractLayer`); the `trace_id` field carries
        // the current trace so the decision is greppable in the trace backend.
        let trace_id = crate::runtime::otel::current_trace_context().trace_id;
        let span = tracing::info_span!("authz.casbin_authorize", trace_id = %trace_id);
        self.casbin_authorize_with_model(&model_text, req)
            .instrument(span)
            .await
    }

    /// Decision core shared by the configurable [`casbin_authorize`] entry point
    /// and by tests that pin an explicit model.
    pub(crate) async fn casbin_authorize_with_model(
        &self,
        model_text: &str,
        req: &AuthzQuery<'_>,
    ) -> Decision {
        let decision_id = self.decision_id(req);

        // Dev-only default-allow applies while no operator has written a policy.
        // UDB seeds its own organization_owner rule into every policy table, so
        // "no rows at all" never held on a real broker and the switch did nothing;
        // that rule is not an operator policy. Off, nothing changes: the owner rule
        // still evaluates below like any other.
        if self.default_allow_applies(&req.principal.tenant_id) {
            return Decision {
                decision_id,
                allowed: true,
                effect: Effect::Allow,
                deny_reason: String::new(),
                policy_version: self.version.clone(),
                relationship_version: self.relationship_version.clone(),
                audit_required: false,
                ..Default::default()
            };
        }
        if self.policies.is_empty() {
            let allowed = self.default_allow;
            return Decision {
                decision_id,
                allowed,
                effect: if allowed { Effect::Allow } else { Effect::Deny },
                deny_reason: if allowed {
                    String::new()
                } else {
                    // Actionable hint: the live decision engine reads the PG-warmed
                    // Casbin snapshot sourced from the `udb_authz.policy_rules`
                    // governance table, so configure authorization through the
                    // AuthzService (CreatePolicyRule / PutAuthzPolicy) — or flip the
                    // dev escape hatch for local bootstrap.
                    "no authz policy (default deny); declare a role-gated ALLOW policy for \
                     this tenant and apply it with `udb policy apply -f <policies.yaml> \
                     --tenant <tenant-uuid>` (or AuthzService PutAuthzPolicy), then bind \
                     principals to the role — or set UDB_ABAC_DEFAULT_ALLOW=true for local \
                     bootstrap (works only until an operator writes the first policy)"
                        .to_string()
                },
                policy_version: self.version.clone(),
                relationship_version: self.relationship_version.clone(),
                audit_required: !allowed,
                ..Default::default()
            };
        }

        let principal = req.principal;
        let roles = self.effective_roles(principal);

        // ABAC pre-filter: keep only policies whose purpose / attribute conditions
        // / ReBAC relationship / required-scope gates the request satisfies. Scopes
        // refine an Allow only (a Deny still applies — never fail-open).
        let applicable: Vec<&AuthzPolicy> = self
            .policies
            .iter()
            .filter(|p| {
                p.enabled
                    // Project domain: the request token contract (`r = sub, dom,
                    // obj, act`) has no project slot, so project scoping is
                    // enforced here — a policy bound to project P never enters
                    // the enforcer for a request in project Q. Empty/`*` policy
                    // project = every project (same rule explicit denies use in
                    // `policy_matches`).
                    && wildcard(&p.project, &principal.project_id)
                    && wildcard(&p.purpose, req.purpose)
                    && conditions_match(&p.conditions, req.attributes)
                    && (p.relationship.is_empty()
                        || self.has_tuple(principal, &p.relationship, &req.resource.resource_name))
                    && match p.effect {
                        Effect::Allow => p.required_scopes.iter().all(|s| principal.has_scope(s)),
                        Effect::Deny => true,
                    }
            })
            .collect();

        let deny_matches: Vec<&AuthzPolicy> = applicable
            .iter()
            .copied()
            .filter(|p| p.effect == Effect::Deny && self.policy_matches(p, &roles, req))
            .collect();
        if let Some(policy) = deny_matches.first() {
            let evaluated_policies = tenant_candidates(&applicable, req);
            return Decision {
                decision_id,
                allowed: false,
                effect: Effect::Deny,
                deny_reason: format!("{}{}", super::EXPLICIT_DENY_REASON_PREFIX, policy.id),
                missing: BTreeMap::from([
                    ("candidate_rule".to_string(), policy.id.clone()),
                    ("effect".to_string(), "deny".to_string()),
                ]),
                matched_policy_ids: deny_matches.iter().map(|p| p.id.clone()).collect(),
                evaluated_policies,
                required_scopes: policy.required_scopes.clone(),
                policy_version: self.version.clone(),
                relationship_version: self.relationship_version.clone(),
                cache_ttl_seconds: 0,
                audit_required: true,
                via_role: false,
            };
        }

        let model = match load_model(model_text).await {
            Ok(model) => model,
            Err(err) => return self.casbin_error(decision_id, &err),
        };
        let selectors = decision_resource_selectors(req);
        let enforcement_policies: Vec<&AuthzPolicy> = applicable
            .iter()
            .copied()
            .filter(|policy| {
                policy.effect == Effect::Allow
                    && (model_text != CASBIN_MODEL
                        || default_model_candidate(policy, req, &selectors))
            })
            .collect();
        let enforcer = if model_text == CASBIN_MODEL && enforcement_policies.is_empty() {
            // A zero-policy Casbin enforcer still evaluates its matcher with
            // empty policy slots. The default matcher could then grant an empty
            // request identity. No applicable Allow must stay default-deny.
            None
        } else {
            match cached_enforcer(model, model_text, &enforcement_policies).await {
                Ok(enforcer) => Some(enforcer),
                Err(err) => return self.casbin_error(decision_id, &err),
            }
        };

        // Keep the original ABAC-applicable set for diagnostics and granting
        // policy attribution. Only the enforcer's provably irrelevant default-
        // model rows were removed. One shared enforcement tail yields between
        // synchronous Casbin calls so unrelated requests and timers can run.
        self.enforce_decision(decision_id, enforcer.as_deref(), &applicable, &roles, req)
            .await
    }

    /// Casbin enforce + `Decision` construction over a *pre-built*
    /// enforcer. This is the single, shared enforce tail: subject/identity/role
    /// candidate expansion, per-selector enforce, granting-policy resolution and
    /// `Decision` assembly. [`casbin_authorize_with_model`] is its only caller in
    /// the default path; factoring it out keeps the enforce logic in ONE place so
    /// no second authorization path can drift from (or fail open relative to) it.
    ///
    /// Fail-closed: `enforce()` errors collapse to `false` (deny) per candidate;
    /// a request that matches no Allow line denies with the Casbin PERM reason.
    async fn enforce_decision(
        &self,
        decision_id: String,
        enforcer: Option<&Enforcer>,
        applicable: &[&AuthzPolicy],
        roles: &[String],
        req: &AuthzQuery<'_>,
    ) -> Decision {
        let principal = req.principal;
        let subject = if principal.subject.trim().is_empty() {
            principal.principal_id.clone()
        } else {
            principal.subject.clone()
        };
        // Candidate request subjects (item 16): the cached enforcer is shared
        // across principals, so the per-principal `subject → role` /
        // `subject → identity` grouping links are no longer baked into it.
        // Enforce every verified identity directly. The cached enforcer is
        // deliberately principal-free and therefore carries no subject links;
        // exact subject/service-identity policies are matched by
        // `r.sub == p.sub`, while `g(r.sub, p.sub)` remains available to an
        // operator model that supplies role-manager relationships.
        let identities = principal.identities();
        let mut request_subjects: Vec<String> = vec![subject.clone()];
        for id in &identities {
            let id = id.trim();
            if !id.is_empty() && !request_subjects.iter().any(|s| s == id) {
                request_subjects.push(id.to_string());
            }
        }
        for role in roles {
            let role = role.trim();
            if !role.is_empty() && !request_subjects.iter().any(|s| s == role) {
                request_subjects.push(role.to_string());
            }
        }

        let dom = slot(&principal.tenant_id);
        // Match AuthzSnapshot::resource_match, which tests the policy resource
        // pattern against EVERY selector (resource_name, message_type, table,
        // resource_type) and matches if any does. Enforce once per non-empty
        // selector and allow if any enforce() succeeds, so the two engines agree
        // (the prior single-`obj` check could deny a request the snapshot engine
        // would allow via a different selector).
        let selectors = decision_resource_selectors(req);
        let mut allowed = false;
        'subjects: for sub in &request_subjects {
            for obj in &selectors {
                let granted = enforcer.is_some_and(|enforcer| {
                    enforcer
                        .enforce((
                            sub.clone(),
                            dom.clone(),
                            obj.clone(),
                            req.action.to_string(),
                        ))
                        .unwrap_or(false)
                });
                // Casbin's matcher evaluation is synchronous. An .await on an
                // uncontended cache lock does not necessarily yield, so provide
                // an explicit scheduling boundary between actual evaluations.
                tokio::task::yield_now().await;
                if granted {
                    allowed = true;
                    break 'subjects;
                }
            }
        }

        // Resolve the actual granting policy once: the highest-priority
        // applicable Allow whose full selector set matches the request. Both
        // required_scopes and the ROLE_POLICY audit classification derive from
        // it (not an arbitrary `applicable.first()`).
        let grantors: Vec<&AuthzPolicy> = if allowed {
            let mut grantors: Vec<&AuthzPolicy> = applicable
                .iter()
                .copied()
                .filter(|p| p.effect == Effect::Allow && self.policy_matches(p, roles, req))
                .collect();
            grantors.sort_by_key(|p| std::cmp::Reverse(p.priority));
            grantors
        } else {
            Vec::new()
        };
        let granting: Option<&AuthzPolicy> = grantors.first().copied();
        let evaluated_policies = tenant_candidates(applicable, req);

        let closest = if allowed {
            None
        } else {
            closest_allow_miss(self, roles, req)
        };
        let missing = if allowed {
            BTreeMap::new()
        } else {
            closest
                .as_ref()
                .map(|(_, missing)| missing.clone())
                .unwrap_or_else(|| {
                    BTreeMap::from([("tenant".to_string(), principal.tenant_id.clone())])
                })
        };
        Decision {
            decision_id,
            allowed,
            effect: if allowed { Effect::Allow } else { Effect::Deny },
            deny_reason: if allowed {
                String::new()
            } else {
                // W5 (consumer tip 2): name the evaluated tuple and the miss
                // class so a denial is diagnosable from the error alone.
                // Anti-enumeration-safe: echoes only the caller's own request
                // (their action/resource/tenant) plus counts — never another
                // principal's policies.
                //
                // The number of candidate policies evaluated is NOT in the
                // message: it read as the cause ("1016 candidate policies")
                // when the cause was elsewhere. It stays in
                // `matched_policy_ids` for audit.
                {
                    let target = selectors.join("|");
                    let base = if evaluated_policies == 0 {
                        format!(
                            "denied by Casbin PERM model: no policy allows action '{action}' on '{target}' \
                             for this caller in tenant '{tenant}'. A rule matches only when its action is \
                             exactly '{action}' (the RPC method name, or the typed store RPC's dotted token, \
                             never a data.* alias), its tenant is this tenant UUID and its resource matches",
                            action = req.action,
                            tenant = principal.tenant_id,
                        )
                    } else {
                        format!(
                            "denied by Casbin PERM model: no allow rule grants action '{}' on '{}' to this \
                             caller's identities or roles in tenant '{}'",
                            req.action, target, principal.tenant_id,
                        )
                    };
                    let base = match &closest {
                        Some((miss, _)) => format!("{base}. Diagnosis: {miss}"),
                        None => base,
                    };
                    let resource = if req.resource.resource_name.trim().is_empty() {
                        selectors.first().cloned().unwrap_or_default()
                    } else {
                        req.resource.resource_name.clone()
                    };
                    format!(
                        "{base}. {}. {}",
                        super::grant_command_hint(
                            &principal.tenant_id,
                            super::Grantee::for_principal(principal, roles),
                            req.action,
                            &resource,
                        ),
                        explain_hint(principal, roles, req.action, &resource)
                    )
                }
            },
            missing,
            // The policies that matched, granting first. The candidates Casbin
            // evaluated are only counted: listing them made every audit row
            // as large as the policy set and named other tenants' rules.
            matched_policy_ids: grantors.iter().map(|p| p.id.clone()).collect(),
            evaluated_policies,
            required_scopes: granting
                .map(|p| p.required_scopes.clone())
                .unwrap_or_default(),
            policy_version: self.version.clone(),
            relationship_version: self.relationship_version.clone(),
            cache_ttl_seconds: 0,
            audit_required: !allowed,
            via_role: granting.map(|p| !p.role.trim().is_empty()).unwrap_or(false),
        }
    }

    /// Fail closed on a Casbin engine error.
    fn casbin_error(&self, decision_id: String, reason: &str) -> Decision {
        Decision {
            decision_id,
            allowed: false,
            effect: Effect::Deny,
            deny_reason: format!("{}{reason}", super::ENGINE_ERROR_REASON_PREFIX),
            policy_version: self.version.clone(),
            audit_required: true,
            ..Default::default()
        }
    }
}

/// The caller's own roles and the command that explains its denial. Nothing
/// about another principal or rule.
fn explain_hint(
    principal: &super::Principal,
    roles: &[String],
    action: &str,
    resource: &str,
) -> String {
    let mut own: Vec<&str> = roles
        .iter()
        .map(|role| role.trim())
        .filter(|role| !role.is_empty())
        .collect();
    own.sort_unstable();
    own.dedup();
    let own = if own.is_empty() {
        "none".to_string()
    } else {
        own.join(", ")
    };
    // The caller's identity, never a role: `explain` takes a subject.
    let subject = match super::Grantee::for_principal(principal, &[]) {
        super::Grantee::Role(who) | super::Grantee::Subject(who) => who,
    };
    format!(
        "Your roles: {own}. To see why, run `udb authz explain '{subject}' '{action}' \
         '{resource}' --tenant {}`",
        principal.tenant_id
    )
}

/// Upper bound on cached enforcers (item 16): `UDB_AUTHZ_ENFORCER_CACHE_CAP`
/// (default 1024), read once at first use. Eviction past the cap removes ONLY
/// the least-recently-used entry — never the whole cache — so a burst of
/// distinct policy sets cannot evict every hot enforcer at once.
fn enforcer_cache_cap() -> usize {
    crate::runtime::config::authz_enforcer_cache_cap()
}

/// Bound uninterrupted policy loading for operator models and cold caches.
const POLICY_LOAD_YIELD_INTERVAL: usize = 64;

/// Minimal bounded LRU. `tick` is a monotonic use counter: lookups and inserts
/// stamp the entry, and a capacity-exceeding insert evicts the smallest stamp.
/// Eviction is O(cap) (the cap defaults to 1024) and runs only on a cache
/// miss at capacity, which builds an enforcer anyway (far costlier).
/// Generic over the value so the eviction logic is unit-testable without
/// constructing real `Enforcer`s.
struct LruCache<V> {
    map: HashMap<String, (V, u64)>,
    tick: u64,
    cap: usize,
}

impl<V: Clone> LruCache<V> {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            tick: 0,
            cap: cap.max(1),
        }
    }

    fn get(&mut self, key: &str) -> Option<V> {
        self.tick += 1;
        let tick = self.tick;
        self.map.get_mut(key).map(|entry| {
            entry.1 = tick;
            entry.0.clone()
        })
    }

    fn insert(&mut self, key: String, value: V) {
        self.tick += 1;
        let tick = self.tick;
        if !self.map.contains_key(&key) && self.map.len() >= self.cap {
            if let Some(oldest) = self
                .map
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| k.clone())
            {
                self.map.remove(&oldest);
            }
        }
        let entry = self.map.entry(key).or_insert((value.clone(), tick));
        *entry = (value, tick);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }
}

fn enforcer_cache() -> &'static tokio::sync::Mutex<LruCache<Arc<Enforcer>>> {
    static CACHE: OnceLock<tokio::sync::Mutex<LruCache<Arc<Enforcer>>>> = OnceLock::new();
    CACHE.get_or_init(|| tokio::sync::Mutex::new(LruCache::new(enforcer_cache_cap())))
}

/// Test-only visibility into cache effectiveness: monotonic hit counter, so a
/// test can assert a delta without being perturbed by concurrent tests (they
/// only ever increase it).
#[cfg(test)]
static ENFORCER_CACHE_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

async fn cached_enforcer(
    model: DefaultModel,
    model_text: &str,
    applicable: &[&AuthzPolicy],
) -> Result<Arc<Enforcer>, String> {
    // Key = (model hash, Allow-policy set) ONLY (item 16): no principal
    // subject/role/identity input, so one enforcer serves every principal
    // whose ABAC pre-filter yields the same applicable set. The per-principal
    // grouping is supplied at enforce time as candidate `r.sub` tokens. The
    // model hash keeps a model swap from reusing a stale enforcer.
    let key = casbin_policy_set_hash(model_text, applicable);
    if let Some(enforcer) = enforcer_cache().lock().await.get(&key) {
        #[cfg(test)]
        ENFORCER_CACHE_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(enforcer);
    }

    let mut enforcer = Enforcer::new(model, MemoryAdapter::default())
        .await
        .map_err(|err| format!("enforcer init: {err}"))?;
    enforcer.add_function(
        UDB_MATCH_FN,
        OperatorFunction::Arg2(|value: Dynamic, pattern: Dynamic| {
            udb_match(&value.to_string(), &pattern.to_string()).into()
        }),
    );
    for (index, p) in applicable
        .iter()
        .filter(|p| p.effect == Effect::Allow)
        .enumerate()
    {
        let sub = if !p.role.trim().is_empty() {
            p.role.clone()
        } else {
            slot(&p.subject)
        };
        let rule = vec![
            sub,
            slot(&p.tenant),
            slot(&p.resource),
            slot(&p.action),
            p.effect.as_str().to_string(),
        ];
        enforcer
            .add_policy(rule)
            .await
            .map_err(|err| format!("policy load: {err}"))?;
        if (index + 1) % POLICY_LOAD_YIELD_INTERVAL == 0 {
            tokio::task::yield_now().await;
        }
    }

    let enforcer = Arc::new(enforcer);
    let mut cache = enforcer_cache().lock().await;
    // A racing builder may have inserted while we built: serve theirs so all
    // callers share one instance.
    if let Some(existing) = cache.get(&key) {
        return Ok(existing);
    }
    cache.insert(key, enforcer.clone());
    Ok(enforcer)
}

fn casbin_policy_set_hash(model_text: &str, applicable: &[&AuthzPolicy]) -> String {
    let mut parts = vec![format!("m|{}", model_text_hash(model_text))];
    for p in applicable.iter().filter(|p| p.effect == Effect::Allow) {
        parts.push(format!(
            "p|{}|{}|{}|{}|{}|{}",
            p.id,
            p.priority,
            if p.role.trim().is_empty() {
                slot(&p.subject)
            } else {
                p.role.clone()
            },
            slot(&p.tenant),
            slot(&p.resource),
            slot(&p.action)
        ));
    }
    parts.sort();

    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn udb_match_treats_dots_literally_and_globs_on_package_boundaries() {
        assert!(udb_match("acme.hr.v1.Employee", "acme.hr.v1.*"));
        assert!(udb_match("acme.hr.v1", "acme.hr.v1.*"));
        assert!(
            !udb_match("acme.hr.v10.Secret", "acme.hr.v1.*"),
            "a package glob must not spill into a sibling package"
        );
        assert!(
            !udb_match("udbXcdcXorders", "udb.cdc.orders"),
            "a dot must match only a dot"
        );
        assert!(udb_match("udb.cdc.orders", "udb.cdc.orders"));
        for (value, pattern, wanted) in [
            ("/api/items/7", "/api/items/*", true),
            ("/api/items/7/parts", "/api/items/*", true),
            ("/api/items", "/api/items/*", false),
            ("/api/items-old/7", "/api/items/*", false),
            ("/api/items/7/parts", "/api/items/:id/parts", true),
            ("/api/items/7/8/parts", "/api/items/:id/parts", false),
            ("/api/items//parts", "/api/items/:id/parts", false),
            ("env/a/b/pg/DSN", "env/*/pg/DSN", true),
            ("env/a/b/pg/DSN2", "env/*/pg/DSN", false),
            // Only `*` and `:name` are special: a dot is a dot.
            ("env/prod-eu/X", "env/prod.eu/*", false),
            ("env/prod.eu/X", "env/prod.eu/*", true),
            ("env/aaa", "env/a+", false),
        ] {
            assert_eq!(udb_match(value, pattern), wanted, "{value} {pattern}");
        }
    }

    #[test]
    fn explicit_deny_is_distinguishable_from_default_deny() {
        let explicit = Decision {
            deny_reason: format!("{}p-1", crate::runtime::authz::EXPLICIT_DENY_REASON_PREFIX),
            matched_policy_ids: vec!["p-1".to_string()],
            ..Decision::default()
        };
        assert!(explicit.is_explicit_deny());
        let default_deny = Decision {
            deny_reason: "denied by Casbin PERM model: no allow rule grants action 'Select'"
                .to_string(),
            matched_policy_ids: vec!["a".into(), "b".into(), "c".into()],
            ..Decision::default()
        };
        assert!(
            !default_deny.is_explicit_deny(),
            "evaluated candidates are not a matched deny"
        );
    }

    #[test]
    fn generic_message_resource_type_is_not_a_selector() {
        let resource = ResourceRef::message("acme.billing.v1.Invoice");
        assert!(!resource.selectors().contains(&"message"));
        assert!(resource.selectors().contains(&"acme.billing.v1.Invoice"));
    }
    use crate::runtime::authz::{Principal, ResourceRef, RoleBinding};
    use std::collections::BTreeMap;

    fn query<'a>(
        principal: &'a Principal,
        resource: &'a ResourceRef,
        action: &'a str,
        attrs: &'a BTreeMap<String, String>,
    ) -> AuthzQuery<'a> {
        AuthzQuery {
            principal,
            resource,
            action,
            purpose: "",
            attributes: attrs,
        }
    }

    #[tokio::test]
    async fn casbin_rbac_role_grants_via_binding_and_default_denies() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        // A reader role may select invoices in tenant acme.
        snap.policies.push(AuthzPolicy {
            id: "p1".to_string(),
            effect: Effect::Allow,
            tenant: "acme".to_string(),
            role: "reader".to_string(),
            action: "data.select".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        snap.role_bindings.push(RoleBinding {
            subject: "alice".to_string(),
            role: "reader".to_string(),
            tenant: "acme".to_string(),
            project: String::new(),
        });
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("invoice");

        let alice = Principal {
            subject: "alice".to_string(),
            tenant_id: "acme".to_string(),
            ..Default::default()
        };
        let allow = snap
            .casbin_authorize(&query(&alice, &resource, "data.select", &attrs))
            .await;
        assert!(
            allow.allowed,
            "role-bound principal must be allowed by Casbin"
        );

        // A different action is denied (default deny / deny-override).
        let deny = snap
            .casbin_authorize(&query(&alice, &resource, "data.delete", &attrs))
            .await;
        assert!(!deny.allowed);

        // An unbound principal is denied.
        let bob = Principal {
            subject: "bob".to_string(),
            tenant_id: "acme".to_string(),
            ..Default::default()
        };
        let bob_deny = snap
            .casbin_authorize(&query(&bob, &resource, "data.select", &attrs))
            .await;
        assert!(!bob_deny.allowed);
    }

    #[tokio::test]
    async fn casbin_direct_service_identity_policy_allows_service_account() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        snap.policies.push(AuthzPolicy {
            id: "authn-upsert".to_string(),
            effect: Effect::Allow,
            subject: "ambucore.authn".to_string(),
            tenant: "tenant-1".to_string(),
            project: "billing".to_string(),
            action: "Upsert".to_string(),
            resource: "acme.authn.entity.v1.User".to_string(),
            required_scopes: vec!["udb:write".to_string()],
            ..Default::default()
        });

        // A service-account token has a concrete user subject. Authorization
        // must still evaluate the verified service identity carried beside it.
        let service_account = Principal {
            principal_id: "user-uuid".to_string(),
            subject: "user-uuid".to_string(),
            user_id: "user-uuid".to_string(),
            service_identity: "ambucore.authn".to_string(),
            tenant_id: "tenant-1".to_string(),
            project_id: "billing".to_string(),
            scopes: vec!["udb:write".to_string()],
            ..Default::default()
        };
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("acme.authn.entity.v1.User");

        let decision = snap
            .casbin_authorize(&query(&service_account, &resource, "Upsert", &attrs))
            .await;
        assert!(
            decision.allowed,
            "an exact service-identity policy must authorize its service account: {}",
            decision.deny_reason
        );
        assert_eq!(decision.matched_policy_ids, vec!["authn-upsert"]);

        let other_service = Principal {
            service_identity: "ambucore.partner".to_string(),
            ..service_account
        };
        assert!(
            !snap
                .casbin_authorize(&query(&other_service, &resource, "Upsert", &attrs))
                .await
                .allowed,
            "an unrelated service identity must remain denied"
        );
    }

    #[tokio::test]
    async fn casbin_allow_honors_policy_project_scope() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        snap.policies.push(AuthzPolicy {
            id: "billing-only".to_string(),
            effect: Effect::Allow,
            subject: "svc".to_string(),
            tenant: "tenant-1".to_string(),
            project: "billing".to_string(),
            action: "Select".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        snap.policies.push(AuthzPolicy {
            id: "all-projects".to_string(),
            effect: Effect::Allow,
            subject: "svc".to_string(),
            tenant: "tenant-1".to_string(),
            action: "Select".to_string(),
            resource: "ledger".to_string(),
            ..Default::default()
        });
        let attrs = BTreeMap::new();
        let invoice = ResourceRef::message("invoice");
        let ledger = ResourceRef::message("ledger");
        let in_project = |project: &str| Principal {
            subject: "svc".to_string(),
            tenant_id: "tenant-1".to_string(),
            project_id: project.to_string(),
            ..Default::default()
        };

        let billing = in_project("billing");
        assert!(
            snap.casbin_authorize(&query(&billing, &invoice, "Select", &attrs))
                .await
                .allowed,
            "a project-bound allow grants inside its project"
        );
        let hr = in_project("hr");
        let cross = snap
            .casbin_authorize(&query(&hr, &invoice, "Select", &attrs))
            .await;
        assert!(
            !cross.allowed,
            "a project-bound allow must not grant in another project"
        );
        assert!(
            !cross
                .matched_policy_ids
                .contains(&"billing-only".to_string()),
            "the foreign-project policy must not even enter the enforcer"
        );
        // Empty policy project = every project.
        assert!(
            snap.casbin_authorize(&query(&hr, &ledger, "Select", &attrs))
                .await
                .allowed,
            "an all-projects allow grants in any project"
        );
    }

    /// The reported shape: a tenant-domain rule written by PutAuthzPolicy for a
    /// service account's user id (role "", purpose set, no scopes, bound to a
    /// project), next to the seeded organization_owner rule. The service
    /// account acts in that tenant through a membership-exchanged token, so its
    /// verified tenant is the rule's tenant (its home tenant is elsewhere).
    #[tokio::test]
    async fn service_account_tenant_rule_matches_and_its_project_miss_is_diagnosed() {
        const TENANT: &str = "3f1c7a52-9d0e-4f7b-8c55-1a2b3c4d5e6f";
        const SA_USER: &str = "b6e0d1c2-7a3b-4c5d-9e8f-001122334455";
        let snap = AuthzSnapshot {
            version: "v1".to_string(),
            policies: vec![
                system_owner_rule(),
                AuthzPolicy {
                    id: "c41d9e7a-0000-4000-8000-00000000beef".to_string(),
                    effect: Effect::Allow,
                    tenant: TENANT.to_string(),
                    project: "meddesk".to_string(),
                    subject: SA_USER.to_string(),
                    role: String::new(),
                    action: "seed-persona".to_string(),
                    resource: "list:roots".to_string(),
                    purpose: "meddesk.persona".to_string(),
                    // `required_scopes: ""` in attributes_json decodes to no scope.
                    required_scopes: Vec::new(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("list:roots");
        let membership_principal = Principal {
            principal_id: SA_USER.to_string(),
            subject: SA_USER.to_string(),
            user_id: SA_USER.to_string(),
            service_identity: "meddesk.seeder".to_string(),
            tenant_id: TENANT.to_string(),
            project_id: "meddesk".to_string(),
            scopes: vec!["udb:authz:check-access".to_string()],
            ..Default::default()
        };
        fn seed_persona<'a>(
            principal: &'a Principal,
            resource: &'a ResourceRef,
            attrs: &'a BTreeMap<String, String>,
        ) -> AuthzQuery<'a> {
            AuthzQuery {
                principal,
                resource,
                action: "seed-persona",
                purpose: "meddesk.persona",
                attributes: attrs,
            }
        }
        let allowed = snap
            .casbin_authorize(&seed_persona(&membership_principal, &resource, &attrs))
            .await;
        assert!(
            allowed.allowed,
            "the service account's own tenant rule must match: {}",
            allowed.deny_reason
        );
        assert!(!allowed.via_role, "a subject rule, not a role grant");

        // The same question without a project (what `udb authz explain`
        // asked before it sent one): the diagnosis must name the service
        // account's rule and its project, not the catch-all owner rule.
        let no_project = Principal {
            project_id: String::new(),
            ..membership_principal.clone()
        };
        let denied = snap
            .casbin_authorize(&seed_persona(&no_project, &resource, &attrs))
            .await;
        assert!(!denied.allowed);
        assert_eq!(
            denied.missing.get("candidate_rule").map(String::as_str),
            Some("c41d9e7a-0000-4000-8000-00000000beef"),
            "{}",
            denied.deny_reason
        );
        assert_eq!(
            denied.missing.get("project").map(String::as_str),
            Some("meddesk")
        );
        assert!(
            denied
                .deny_reason
                .contains("bound to project 'meddesk', the request named no project"),
            "{}",
            denied.deny_reason
        );

        // Another caller evaluated in place of the service account (a
        // non-admin CheckAccess is answered for the caller): the rule fails
        // only on subject, and it, not the owner rule, is the one named.
        let other_caller = Principal {
            principal_id: "a-human".to_string(),
            subject: "a-human".to_string(),
            user_id: "a-human".to_string(),
            service_identity: String::new(),
            ..membership_principal.clone()
        };
        let other = snap
            .casbin_authorize(&seed_persona(&other_caller, &resource, &attrs))
            .await;
        assert!(!other.allowed);
        assert_eq!(
            other.missing.get("candidate_rule").map(String::as_str),
            Some("c41d9e7a-0000-4000-8000-00000000beef")
        );
        assert_eq!(
            other.missing.get("identity").map(String::as_str),
            Some("subject or role binding")
        );
    }

    #[test]
    fn rule_specificity_ranks_a_named_rule_above_the_catch_all() {
        assert_eq!(rule_specificity(&system_owner_rule()), 1);
        let named = AuthzPolicy {
            tenant: "t".to_string(),
            project: "p".to_string(),
            subject: "s".to_string(),
            action: "a".to_string(),
            resource: "*".to_string(),
            purpose: " ".to_string(),
            ..Default::default()
        };
        assert_eq!(rule_specificity(&named), 4);
    }

    #[tokio::test]
    async fn casbin_explicit_deny_overrides_allow() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        snap.policies.push(AuthzPolicy {
            id: "allow".to_string(),
            effect: Effect::Allow,
            subject: "*".to_string(),
            action: "*".to_string(),
            resource: "*".to_string(),
            ..Default::default()
        });
        snap.policies.push(AuthzPolicy {
            id: "deny".to_string(),
            effect: Effect::Deny,
            subject: "carol".to_string(),
            action: "data.delete".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("invoice");
        let carol = Principal {
            subject: "carol".to_string(),
            ..Default::default()
        };
        let decision = snap
            .casbin_authorize(&query(&carol, &resource, "data.delete", &attrs))
            .await;
        assert!(
            !decision.allowed,
            "explicit deny must override the broad allow"
        );
    }

    fn system_owner_rule() -> AuthzPolicy {
        AuthzPolicy {
            id: crate::runtime::service::auth_service::SYSTEM_ORG_OWNER_POLICY_ID.to_string(),
            enabled: true,
            effect: Effect::Allow,
            tenant: "*".to_string(),
            role: crate::runtime::service::auth_service::ORG_OWNER_ROLE_CODE.to_string(),
            action: "*".to_string(),
            resource: "*".to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn default_allow_ignores_the_seeded_owner_rule_and_ends_at_the_first_operator_policy() {
        // Every broker seeds the organization_owner rule, so a switch that needed
        // zero rows never applied. It now applies until an operator writes one.
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("acme.billing.v1.Product");
        let caller = Principal {
            subject: "dev-caller".to_string(),
            tenant_id: "acme".to_string(),
            ..Default::default()
        };

        let mut dev = AuthzSnapshot::default();
        dev.policies.push(system_owner_rule());
        dev.default_allow = true;
        assert!(
            dev.casbin_authorize(&query(&caller, &resource, "Delete", &attrs))
                .await
                .allowed,
            "default-allow must apply while only UDB's own rule exists"
        );

        // Off, the seeded rule is evaluated as before: a non-owner is denied.
        let mut deny = dev.clone();
        deny.default_allow = false;
        assert!(
            !deny
                .casbin_authorize(&query(&caller, &resource, "Delete", &attrs))
                .await
                .allowed
        );

        // The first operator policy ends the bypass: an action it does not grant is denied.
        let mut configured = dev.clone();
        configured.policies.push(AuthzPolicy {
            id: "operator-1".to_string(),
            enabled: true,
            effect: Effect::Allow,
            tenant: "acme".to_string(),
            subject: "dev-caller".to_string(),
            action: "Select".to_string(),
            resource: "*".to_string(),
            ..Default::default()
        });
        assert!(
            !configured
                .casbin_authorize(&query(&caller, &resource, "Delete", &attrs))
                .await
                .allowed
        );
    }

    #[tokio::test]
    async fn per_tenant_default_allow_ends_only_for_the_tenant_with_a_rule() {
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("acme.billing.v1.Product");
        let caller = |tenant: &str| Principal {
            subject: "dev-caller".to_string(),
            tenant_id: tenant.to_string(),
            ..Default::default()
        };
        let rule = |tenant: &str| AuthzPolicy {
            id: format!("operator-{tenant}"),
            enabled: true,
            effect: Effect::Allow,
            tenant: tenant.to_string(),
            subject: "dev-caller".to_string(),
            action: "Select".to_string(),
            resource: "*".to_string(),
            ..Default::default()
        };
        let mut snapshot = AuthzSnapshot {
            default_allow: true,
            default_allow_per_tenant: true,
            ..AuthzSnapshot::default()
        };
        snapshot.policies.push(system_owner_rule());
        snapshot.policies.push(rule("acme"));
        let allowed = async |snapshot: &AuthzSnapshot, tenant: &str| {
            snapshot
                .casbin_authorize(&query(&caller(tenant), &resource, "Delete", &attrs))
                .await
                .allowed
        };
        assert!(
            !allowed(&snapshot, "acme").await,
            "acme has a rule, so only its rules answer"
        );
        assert!(
            allowed(&snapshot, "globex").await,
            "no rule governs globex yet"
        );
        assert!(
            !allowed(&snapshot, "").await,
            "a caller without a tenant is not waved through"
        );
        // `true` keeps its meaning: the first rule of any tenant ends it everywhere.
        let mut everywhere = snapshot.clone();
        everywhere.default_allow_per_tenant = false;
        assert!(!allowed(&everywhere, "globex").await);
        // A rule for every tenant governs globex too.
        snapshot.policies.push(rule("*"));
        assert!(!allowed(&snapshot, "globex").await);
    }

    #[tokio::test]
    async fn default_casbin_model_validates() {
        validate_casbin_model()
            .await
            .expect("embedded default model must parse");
    }

    #[tokio::test]
    async fn operator_supplied_model_overrides_default_matcher() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        // An Allow policy scoped to a specific subject; the default model denies
        // any other subject (no role link, subject mismatch).
        snap.policies.push(AuthzPolicy {
            id: "p1".to_string(),
            effect: Effect::Allow,
            subject: "specific-user".to_string(),
            tenant: "acme".to_string(),
            action: "data.select".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("invoice");
        let stranger = Principal {
            subject: "stranger".to_string(),
            tenant_id: "acme".to_string(),
            ..Default::default()
        };

        // Baseline: the embedded default model denies the subject mismatch.
        let default_decision = snap
            .casbin_authorize(&query(&stranger, &resource, "data.select", &attrs))
            .await;
        assert!(
            !default_decision.allowed,
            "default PERM model must deny a subject/role mismatch"
        );

        // An operator-supplied model whose matcher ignores subject/obj/act must
        // change the outcome — proving the model is honored, not hardcoded.
        let permissive = r#"[request_definition]
r = sub, dom, obj, act

[policy_definition]
p = sub, dom, obj, act, eft

[role_definition]
g = _, _

[policy_effect]
e = some(where (p_eft == allow)) && !some(where (p_eft == deny))

[matchers]
m = (p.dom == "*" || r.dom == p.dom)
"#;
        let custom_decision = snap
            .casbin_authorize_with_model(
                permissive,
                &query(&stranger, &resource, "data.select", &attrs),
            )
            .await;
        assert!(
            custom_decision.allowed,
            "operator-supplied model must override the default matcher"
        );
    }

    /// Item 16: the enforcer cache key excludes the principal, so >256 distinct
    /// principals under one policy set share ONE cached enforcer (cache hits),
    /// instead of 256+ per-principal entries triggering a clear-all.
    #[tokio::test]
    async fn enforcer_cache_shared_across_many_principals() {
        let mut snap = AuthzSnapshot::default();
        snap.version = "v1".to_string();
        snap.policies.push(AuthzPolicy {
            id: "shared".to_string(),
            effect: Effect::Allow,
            tenant: "acme".to_string(),
            role: "reader".to_string(),
            action: "data.select".to_string(),
            resource: "invoice".to_string(),
            ..Default::default()
        });
        let attrs = BTreeMap::new();
        let resource = ResourceRef::message("invoice");

        // The cache key is principal-free: identical for any two principals
        // with the same applicable policy set.
        let key = casbin_policy_set_hash(CASBIN_MODEL, &[&snap.policies[0]]);
        assert_eq!(
            key,
            casbin_policy_set_hash(CASBIN_MODEL, &[&snap.policies[0]]),
            "policy-set hash must be deterministic and principal-free"
        );

        let hits_before = ENFORCER_CACHE_HITS.load(std::sync::atomic::Ordering::Relaxed);
        for i in 0..300 {
            let principal = Principal {
                subject: format!("user-{i}"),
                tenant_id: "acme".to_string(),
                roles: vec!["reader".to_string()],
                ..Default::default()
            };
            let decision = snap
                .casbin_authorize(&query(&principal, &resource, "data.select", &attrs))
                .await;
            assert!(decision.allowed, "principal user-{i} must be allowed");
        }
        let hits_after = ENFORCER_CACHE_HITS.load(std::sync::atomic::Ordering::Relaxed);
        // 300 distinct principals share one enforcer: at most the first call
        // builds it, every later call is a hit. (The counter is monotonic, so
        // concurrent tests can only increase the delta.)
        assert!(
            hits_after - hits_before >= 299,
            "expected >=299 enforcer cache hits for 300 principals, got {}",
            hits_after - hits_before
        );
    }

    /// Item 16: capacity overflow evicts ONLY the least-recently-used entry —
    /// recently used keys survive; no code path clears the whole cache.
    #[test]
    fn lru_eviction_is_bounded_and_oldest_only() {
        let mut lru: LruCache<u32> = LruCache::new(4);
        for i in 0..4u32 {
            lru.insert(format!("k{i}"), i);
        }
        // Touch k0 so k1 becomes the least-recently-used entry.
        assert_eq!(lru.get("k0"), Some(0));
        lru.insert("k4".to_string(), 4);
        assert_eq!(lru.len(), 4, "insert past cap must stay bounded");
        assert!(lru.get("k1").is_none(), "only the LRU entry is evicted");
        for key in ["k0", "k2", "k3", "k4"] {
            assert!(lru.get(key).is_some(), "{key} must survive eviction");
        }

        // Many distinct keys never clear the cache wholesale: the most recent
        // `cap` keys are always present.
        let mut lru: LruCache<u32> = LruCache::new(256);
        for i in 0..300u32 {
            lru.insert(format!("p{i}"), i);
        }
        assert_eq!(lru.len(), 256);
        for i in 44..300u32 {
            assert!(
                lru.get(&format!("p{i}")).is_some(),
                "recent key p{i} must not be dropped by older inserts"
            );
        }
    }

    /// The enforcer cache cap is a setting with a 1024 default, not a
    /// hardcoded 256.
    #[test]
    fn enforcer_cache_cap_is_a_setting() {
        let cap = enforcer_cache_cap();
        if std::env::var(crate::runtime::config::AUTHZ_ENFORCER_CACHE_CAP_ENV).is_err() {
            assert_eq!(
                cap,
                crate::runtime::config::DEFAULT_AUTHZ_ENFORCER_CACHE_CAP
            );
        }
        assert!(cap >= 16);
    }

    /// Item 17: the steady-state decision path serves the SAME cached model
    /// text allocation — no per-decision env read or file re-read.
    #[tokio::test]
    async fn model_text_resolved_once_per_process() {
        let first = cached_casbin_model_text();
        let second = cached_casbin_model_text();
        assert!(
            Arc::ptr_eq(&first, &second),
            "cached model text must be the same allocation across decisions"
        );
    }

    #[tokio::test]
    async fn casbin_default_candidates_preserve_raw_domains_and_path_matchers() {
        let attrs = BTreeMap::new();
        for (policy_tenant, request_tenant, expected) in [
            ("tenant-a", "tenant-a", true),
            (" tenant-a ", "tenant-a", false),
            ("tenant-a", " tenant-a ", false),
            (" tenant-a ", " tenant-a ", true),
            (" * ", "tenant-a", false),
            ("", "tenant-a", true),
            (" \t", "tenant-a", true),
        ] {
            let snap = AuthzSnapshot {
                policies: vec![AuthzPolicy {
                    id: "path-rule".to_string(),
                    tenant: policy_tenant.to_string(),
                    subject: "reader".to_string(),
                    resource: "/api/items/:id".to_string(),
                    action: "/ops/:action".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let principal = Principal {
                subject: "reader".to_string(),
                tenant_id: request_tenant.to_string(),
                ..Default::default()
            };
            let resource = ResourceRef::message("/api/items/7");
            let decision = snap
                .casbin_authorize_with_model(
                    CASBIN_MODEL,
                    &query(&principal, &resource, "/ops/read", &attrs),
                )
                .await;
            assert_eq!(
                decision.allowed, expected,
                "raw Casbin domain slots and path-style udbMatch must retain their semantics"
            );
        }
        let snap = AuthzSnapshot {
            policies: vec![AuthzPolicy {
                id: "empty-object".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(
            snap.casbin_authorize_with_model(
                CASBIN_MODEL,
                &query(
                    &Principal::default(),
                    &ResourceRef::default(),
                    "Select",
                    &attrs
                ),
            )
            .await
            .allowed,
            "empty resource selectors must retain their wildcard request slot"
        );
    }

    #[tokio::test]
    async fn casbin_custom_model_retains_unmatched_domain_action_and_object() {
        let snap = AuthzSnapshot {
            policies: vec![AuthzPolicy {
                id: "operator-rule".to_string(),
                subject: "configured-user".to_string(),
                tenant: "configured-tenant".to_string(),
                action: "Select".to_string(),
                resource: "configured.entity.v1.Invoice".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let principal = Principal {
            subject: "other-user".to_string(),
            tenant_id: "other-tenant".to_string(),
            ..Default::default()
        };
        let resource = ResourceRef::message("other.entity.v1.Item");
        let attrs = BTreeMap::new();
        let req = query(&principal, &resource, "Delete", &attrs);
        assert!(
            !snap
                .casbin_authorize_with_model(CASBIN_MODEL, &req)
                .await
                .allowed
        );
        let custom = CASBIN_MODEL.replace(
            CASBIN_MODEL
                .lines()
                .find(|line| line.starts_with("m = "))
                .unwrap(),
            "m = true",
        );
        assert!(
            snap.casbin_authorize_with_model(&custom, &req)
                .await
                .allowed,
            "operator models must retain every ABAC-applicable Allow row even when default domain/action/object terms do not match"
        );
    }

    #[tokio::test]
    async fn casbin_empty_default_candidate_set_cannot_grant_empty_identity() {
        let attrs = BTreeMap::new();
        let principal = Principal {
            tenant_id: "tenant-a".to_string(),
            ..Default::default()
        };
        let resource = ResourceRef::message("app.entity.v1.Item");
        for (tenant, action, object) in [
            ("tenant-b", "Select", "app.entity.v1.Item"),
            ("tenant-a", "Delete", "app.entity.v1.Item"),
            ("tenant-a", "Select", "other.entity.v1.Item"),
        ] {
            let snap = AuthzSnapshot {
                policies: vec![AuthzPolicy {
                    id: "nonmatching-allow".to_string(),
                    tenant: tenant.to_string(),
                    action: action.to_string(),
                    resource: object.to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let decision = snap
                .casbin_authorize_with_model(
                    CASBIN_MODEL,
                    &query(&principal, &resource, "Select", &attrs),
                )
                .await;
            assert!(
                !decision.allowed,
                "an empty default candidate set must deny even when the request has an empty identity"
            );
            assert!(
                decision.matched_policy_ids.is_empty(),
                "a candidate that did not match is never listed"
            );
            let own_tenant = usize::from(tenant == "tenant-a");
            assert_eq!(
                decision.evaluated_policies, own_tenant,
                "another tenant's candidate is not counted"
            );
            assert!(decision.audit_required);
        }
    }

    /// Two tenants with the same rule set: a decision in one lists only the
    /// granting rule of that tenant, counts only that tenant's candidates, and
    /// its size does not grow with the other tenant's rules.
    #[tokio::test]
    async fn a_decision_lists_its_granting_rule_and_never_another_tenants_rules() {
        let rules = |tenant: &str| -> Vec<AuthzPolicy> {
            (0..50)
                .map(|index| AuthzPolicy {
                    id: format!("{tenant}-route-{index}"),
                    tenant: tenant.to_string(),
                    role: "doctor".to_string(),
                    action: "call".to_string(),
                    resource: format!("route:{index}"),
                    priority: if index == 7 { 5 } else { 0 },
                    ..Default::default()
                })
                .collect()
        };
        let mut policies = rules("tenant-a");
        policies.extend(rules("tenant-b"));
        policies.push(AuthzPolicy {
            id: "tenant-a-route-any".to_string(),
            tenant: "tenant-a".to_string(),
            role: "doctor".to_string(),
            action: "call".to_string(),
            resource: "*".to_string(),
            ..Default::default()
        });
        let snap = AuthzSnapshot {
            policies,
            ..Default::default()
        };
        let principal = Principal {
            subject: "dr-a".to_string(),
            tenant_id: "tenant-a".to_string(),
            roles: vec!["doctor".to_string()],
            ..Default::default()
        };
        let attrs = BTreeMap::new();
        let route = ResourceRef::message("route:7");
        let allow = snap
            .casbin_authorize_with_model(CASBIN_MODEL, &query(&principal, &route, "call", &attrs))
            .await;
        assert!(allow.allowed, "{}", allow.deny_reason);
        assert_eq!(
            allow.matched_policy_ids,
            vec!["tenant-a-route-7", "tenant-a-route-any"],
            "the granting rule (highest priority) first, then the other matching rule"
        );
        assert!(
            allow
                .matched_policy_ids
                .iter()
                .all(|id| id.starts_with("tenant-a-")),
            "no other tenant's rule id"
        );
        assert!(allow.evaluated_policies <= 51);

        let elsewhere = Principal {
            tenant_id: "tenant-c".to_string(),
            ..principal.clone()
        };
        let denied = snap
            .casbin_authorize_with_model(CASBIN_MODEL, &query(&elsewhere, &route, "call", &attrs))
            .await;
        assert!(!denied.allowed, "another tenant's rules never decide");
        assert!(denied.matched_policy_ids.is_empty());
        assert_eq!(denied.evaluated_policies, 0);
    }

    #[tokio::test]
    async fn casbin_candidate_reduction_preserves_scope_deny_and_diagnostics() {
        let mut snap = AuthzSnapshot {
            policies: vec![
                AuthzPolicy {
                    id: "scoped-allow".to_string(),
                    tenant: "tenant-a".to_string(),
                    role: "reader".to_string(),
                    action: "Select".to_string(),
                    resource: "app.entity.v1.*".to_string(),
                    required_scopes: vec!["udb:read".to_string()],
                    ..Default::default()
                },
                AuthzPolicy {
                    id: "other-object".to_string(),
                    tenant: "tenant-a".to_string(),
                    action: "Delete".to_string(),
                    resource: "other.entity.v1.Item".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut principal = Principal {
            subject: "alice".to_string(),
            tenant_id: "tenant-a".to_string(),
            roles: vec!["reader".to_string()],
            ..Default::default()
        };
        let resource = ResourceRef::message("app.entity.v1.Item");
        let attrs = BTreeMap::new();
        let missing_scope = snap
            .casbin_authorize_with_model(
                CASBIN_MODEL,
                &query(&principal, &resource, "Select", &attrs),
            )
            .await;
        assert!(!missing_scope.allowed);
        assert_eq!(
            missing_scope
                .missing
                .get("candidate_rule")
                .map(String::as_str),
            Some("scoped-allow")
        );
        assert_eq!(
            missing_scope.missing.get("scope").map(String::as_str),
            Some("udb:read")
        );
        principal.scopes.push("udb:read".to_string());
        let allow = snap
            .casbin_authorize_with_model(
                CASBIN_MODEL,
                &query(&principal, &resource, "Select", &attrs),
            )
            .await;
        assert!(allow.allowed);
        assert_eq!(allow.required_scopes, vec!["udb:read"]);
        assert!(allow.via_role);
        assert_eq!(
            allow.matched_policy_ids,
            vec!["scoped-allow"],
            "only the policy that matched, never the other candidates"
        );
        assert_eq!(allow.evaluated_policies, 2);
        snap.policies.push(AuthzPolicy {
            id: "explicit-deny".to_string(),
            effect: Effect::Deny,
            tenant: "tenant-a".to_string(),
            subject: "alice".to_string(),
            resource: "app.entity.v1.*".to_string(),
            action: "Select".to_string(),
            required_scopes: vec!["scope-the-caller-does-not-have".to_string()],
            ..Default::default()
        });
        let deny = snap
            .casbin_authorize_with_model(
                CASBIN_MODEL,
                &query(&principal, &resource, "Select", &attrs),
            )
            .await;
        assert!(!deny.allowed);
        assert!(deny.is_explicit_deny());
        assert_eq!(deny.matched_policy_ids, vec!["explicit-deny"]);
    }

    // BEGIN ISSUE40_CI_REPRO
    /// Drive the real decision entry point at the reported catalog/policy/burst
    /// sizes on one executor worker. This isolates scheduling under CPU pressure;
    /// it does not claim to reproduce the reporter's hypervisor CPU-steal cause.
    /// The block uses only pre-fix APIs so CI can transplant it unchanged onto
    /// the actual previous source and require the same heartbeat assertion RED.
    #[tokio::test(flavor = "current_thread")]
    async fn casbin_issue40_policy_load_preserves_three_second_deadline_and_timer() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        const POLICY_COUNT: usize = 1482;
        const RESOURCE_COUNT: usize = 257;
        const IDENTITY_COUNT: usize = 22;
        const BURST_SIZE: usize = 96;
        const REQUEST_DEADLINE: Duration = Duration::from_secs(3);
        const TIMER_INTERVAL: Duration = Duration::from_millis(10);
        const MAX_TIMER_GAP: Duration = Duration::from_millis(500);

        let mut snapshot = AuthzSnapshot {
            version: "issue40-scheduling-fixture".to_string(),
            ..Default::default()
        };
        for index in 0..POLICY_COUNT {
            snapshot.policies.push(AuthzPolicy {
                id: format!("issue40-policy-{index}"),
                tenant: "issue40-tenant".to_string(),
                project: "issue40-project".to_string(),
                role: format!("issue40-reader-{}", index % IDENTITY_COUNT),
                action: ["Select", "Upsert", "Update", "Delete"][(index / RESOURCE_COUNT) % 4]
                    .to_string(),
                resource: format!("issue40.entity.v1.Table{}", index % RESOURCE_COUNT),
                required_scopes: vec!["udb:read".to_string()],
                ..Default::default()
            });
        }
        for index in 0..IDENTITY_COUNT {
            snapshot.role_bindings.push(RoleBinding {
                subject: format!("issue40-service-{index}"),
                role: format!("issue40-reader-{index}"),
                tenant: "issue40-tenant".to_string(),
                project: "issue40-project".to_string(),
            });
        }
        let snapshot = Arc::new(snapshot);
        let principal_for = |index: usize| Principal {
            principal_id: format!("issue40-user-{}", index % IDENTITY_COUNT),
            subject: format!("issue40-user-{}", index % IDENTITY_COUNT),
            user_id: format!("issue40-user-{}", index % IDENTITY_COUNT),
            service_identity: format!("issue40-service-{}", index % IDENTITY_COUNT),
            tenant_id: "issue40-tenant".to_string(),
            project_id: "issue40-project".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..Default::default()
        };
        let warm_principal = principal_for(0);
        let warm_resource = ResourceRef::message("issue40.entity.v1.Table0");
        let warm_attrs = BTreeMap::new();
        assert!(
            snapshot
                .casbin_authorize_with_model(
                    CASBIN_MODEL,
                    &query(&warm_principal, &warm_resource, "Select", &warm_attrs),
                )
                .await
                .allowed,
            "the full reported-size policy fixture must allow its warmup query"
        );

        let stop = Arc::new(AtomicBool::new(false));
        let heartbeat_stop = stop.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let heartbeat = tokio::spawn(async move {
            let mut previous = Instant::now();
            let mut max_gap = Duration::ZERO;
            ready_tx.send(()).unwrap();
            loop {
                tokio::time::sleep(TIMER_INTERVAL).await;
                let now = Instant::now();
                max_gap = max_gap.max(now.duration_since(previous));
                previous = now;
                if heartbeat_stop.load(Ordering::Acquire) {
                    return max_gap;
                }
            }
        });
        ready_rx.await.unwrap();
        let burst_started = Instant::now();
        let mut requests = tokio::task::JoinSet::new();
        for index in 0..BURST_SIZE {
            let snapshot = snapshot.clone();
            let principal = principal_for(index);
            requests.spawn(async move {
                let resource = ResourceRef::message(format!("issue40.entity.v1.Table{index}"));
                let attrs = BTreeMap::new();
                let decision = tokio::time::timeout(
                    REQUEST_DEADLINE,
                    snapshot.casbin_authorize_with_model(
                        CASBIN_MODEL,
                        &query(&principal, &resource, "Select", &attrs),
                    ),
                )
                .await;
                (
                    decision.is_ok_and(|decision| decision.allowed),
                    burst_started.elapsed(),
                )
            });
        }
        let mut allowed = 0;
        let mut completed = 0;
        let mut max_completion = Duration::ZERO;
        while let Some(result) = requests.join_next().await {
            let (granted, completion) =
                result.expect("authorization task must complete without panicking");
            completed += 1;
            allowed += usize::from(granted);
            max_completion = max_completion.max(completion);
        }
        stop.store(true, Ordering::Release);
        let max_gap = heartbeat.await.unwrap();
        println!(
            "issue40 scheduling policies={POLICY_COUNT} resources={RESOURCE_COUNT} identities={IDENTITY_COUNT} completed={completed} allowed={allowed} burst_ms={} max_timer_gap_ms={}",
            max_completion.as_millis(),
            max_gap.as_millis(),
        );
        assert!(
            max_gap <= MAX_TIMER_GAP,
            "issue40: authorization burst must not starve the runtime timer; maximum gap {:?}",
            max_gap
        );
        assert_eq!(completed, BURST_SIZE);
        assert_eq!(
            allowed, BURST_SIZE,
            "all scoped authorization requests must actually be allowed"
        );
        assert!(
            max_completion <= REQUEST_DEADLINE,
            "issue40: authorization burst must finish within the existing three-second deadline; maximum completion {:?}",
            max_completion
        );
    }
    // END ISSUE40_CI_REPRO
}
