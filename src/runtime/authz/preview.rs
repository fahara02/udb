//! What a policy change would decide differently, before it is applied.
//!
//! Every caller, resource, action and request context the current or the
//! planned rules name, and a changed rule can reach, is put to the same Casbin decision path the broker
//! serves ([`AuthzSnapshot::casbin_authorize`]) against both rule sets, and
//! the answers that differ are reported. Nothing here matches a rule itself.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    AuthzPolicy, AuthzQuery, AuthzSnapshot, ENGINE_ERROR_REASON_PREFIX, Principal,
    RelationshipTuple, ResourceRef, pattern_match,
};

/// The most combinations one preview evaluates.
pub const DECISION_PREVIEW_EVALUATION_LIMIT: usize = 20_000;
/// The most changed decisions one preview lists.
pub const DECISION_PREVIEW_LIST_LIMIT: usize = 500;

/// One question whose answer changes.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct DecisionCase {
    /// Who asks, in words.
    pub caller: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub subject: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub role: String,
    pub resource: String,
    pub action: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub project: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub purpose: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub conditions: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub relationship: String,
}

/// The decisions that differ between two rule sets.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct DecisionPreview {
    pub allow_to_deny: Vec<DecisionCase>,
    pub deny_to_allow: Vec<DecisionCase>,
    /// Every combination the two rule sets name that a changed rule can reach.
    pub combinations: usize,
    pub evaluated: usize,
    /// Combinations past the evaluation limit: nothing is known about them.
    pub not_evaluated: usize,
    /// Changes found but left out of the two lists by the listing limit.
    pub changes_not_listed: usize,
    /// Evaluations the policy engine could not answer (counted as a denial).
    pub engine_errors: usize,
    /// The rules were evaluated as by a broker that runs with default-allow.
    pub default_allow_assumed: bool,
    pub notes: Vec<String>,
}

/// `(project, purpose, conditions, required scopes, relationship)`.
type RequestContext = (String, String, Vec<(String, String)>, Vec<String>, String);

/// Empty and `*` both mean "any".
fn named(value: &str) -> String {
    let value = value.trim();
    if value == "*" {
        String::new()
    } else {
        value.to_string()
    }
}

fn or_any(value: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        "*".to_string()
    } else {
        value.to_string()
    }
}

fn caller_label(subject: &str, role: &str) -> String {
    match (subject.is_empty(), role.is_empty()) {
        (false, false) => format!("subject {subject} holding role {role}"),
        (false, true) => format!("subject {subject}"),
        (true, false) => format!("role {role}"),
        (true, true) => "any other caller".to_string(),
    }
}

/// Compare what `current` and `planned` decide for callers of `tenant`.
pub(crate) async fn preview_decision_changes(
    tenant: &str,
    current: &AuthzSnapshot,
    planned: &AuthzSnapshot,
) -> DecisionPreview {
    preview_with_limits(
        tenant,
        current,
        planned,
        DECISION_PREVIEW_EVALUATION_LIMIT,
        DECISION_PREVIEW_LIST_LIMIT,
    )
    .await
}

async fn preview_with_limits(
    tenant: &str,
    current: &AuthzSnapshot,
    planned: &AuthzSnapshot,
    evaluation_limit: usize,
    list_limit: usize,
) -> DecisionPreview {
    // The first entry of each set stands for what no rule names.
    let mut callers = BTreeSet::from([(String::new(), String::new())]);
    let mut resources = BTreeSet::from(["*".to_string()]);
    let mut actions = BTreeSet::from(["*".to_string()]);
    let mut contexts: BTreeSet<RequestContext> = BTreeSet::from([RequestContext::default()]);
    for policy in current.policies.iter().chain(&planned.policies) {
        callers.insert((named(&policy.subject), named(&policy.role)));
        resources.insert(or_any(&policy.resource));
        actions.insert(or_any(&policy.action));
        let mut scopes = policy.required_scopes.clone();
        scopes.sort();
        scopes.dedup();
        contexts.insert((
            named(&policy.project),
            named(&policy.purpose),
            policy
                .conditions
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            scopes,
            policy.relationship.trim().to_string(),
        ));
    }

    let principal_id = |subject: &str, role: &str| {
        if subject.is_empty() {
            format!("({})", caller_label(subject, role))
        } else {
            subject.to_string()
        }
    };
    // A question no changed rule can reach has the same answer in both sets,
    // unless default-allow itself starts or ends.
    let everything = current.default_allow_applies(tenant) != planned.default_allow_applies(tenant);
    let changed: Vec<&AuthzPolicy> = current
        .policies
        .iter()
        .filter(|policy| !planned.policies.contains(policy))
        .chain(
            planned
                .policies
                .iter()
                .filter(|policy| !current.policies.contains(policy)),
        )
        .collect();
    let mut questions: Vec<(&(String, String), &String, &String)> = Vec::new();
    for caller in &callers {
        let reaching: Vec<&&AuthzPolicy> = changed
            .iter()
            .filter(|policy| {
                let (subject, role) = (named(&policy.subject), named(&policy.role));
                (subject.is_empty() || subject == caller.0) && (role.is_empty() || role == caller.1)
            })
            .collect();
        for resource in &resources {
            for action in &actions {
                if everything
                    || reaching.iter().any(|policy| {
                        pattern_match(&policy.resource, resource)
                            && pattern_match(&policy.action, action)
                    })
                {
                    questions.push((caller, resource, action));
                }
            }
        }
    }
    let combinations = questions.len().saturating_mul(contexts.len());
    let mut preview = DecisionPreview {
        combinations,
        default_allow_assumed: current.default_allow || planned.default_allow,
        notes: vec![
            "resource '*' and action '*' stand for any resource or action no rule names; \
             'any other caller' holds no subject or role a rule names"
                .to_string(),
            "role bindings are not applied: a subject is evaluated only with the role a rule \
             pairs it with, so what it also holds through a binding is shown under that role"
                .to_string(),
        ],
        ..Default::default()
    };

    'contexts: for (project, purpose, conditions, scopes, relationship) in &contexts {
        let attributes: BTreeMap<String, String> = conditions.iter().cloned().collect();
        // A rule that needs a relationship is judged as for a caller who has it.
        let (mut before, mut after) = (current.clone(), planned.clone());
        if !relationship.is_empty() {
            for (subject, role) in &callers {
                for resource in &resources {
                    let tuple = RelationshipTuple {
                        subject: principal_id(subject, role),
                        relation: relationship.clone(),
                        object: resource.clone(),
                        ..Default::default()
                    };
                    before.tuples.push(tuple.clone());
                    after.tuples.push(tuple);
                }
            }
        }
        for ((subject, role), resource, action) in &questions {
            if preview.evaluated >= evaluation_limit {
                break 'contexts;
            }
            preview.evaluated += 1;
            let id = principal_id(subject, role);
            let principal = Principal {
                principal_id: id.clone(),
                subject: id,
                service_identity: subject.clone(),
                tenant_id: tenant.to_string(),
                project_id: project.clone(),
                scopes: scopes.clone(),
                roles: Some(role.clone())
                    .filter(|role| !role.is_empty())
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
            let target = ResourceRef::message(resource.as_str());
            let query = AuthzQuery {
                principal: &principal,
                resource: &target,
                action: action.as_str(),
                purpose: purpose.as_str(),
                attributes: &attributes,
            };
            let was = before.casbin_authorize(&query).await;
            let will = after.casbin_authorize(&query).await;
            preview.engine_errors += [&was, &will]
                .iter()
                .filter(|d| d.deny_reason.starts_with(ENGINE_ERROR_REASON_PREFIX))
                .count();
            if was.allowed == will.allowed {
                continue;
            }
            if preview.allow_to_deny.len() + preview.deny_to_allow.len() >= list_limit {
                preview.changes_not_listed += 1;
                continue;
            }
            let case = DecisionCase {
                caller: caller_label(subject, role),
                subject: subject.clone(),
                role: role.clone(),
                resource: (*resource).clone(),
                action: (*action).clone(),
                project: project.clone(),
                purpose: purpose.clone(),
                conditions: attributes.clone(),
                scopes: scopes.clone(),
                relationship: relationship.clone(),
            };
            if was.allowed {
                preview.allow_to_deny.push(case);
            } else {
                preview.deny_to_allow.push(case);
            }
        }
    }

    preview.not_evaluated = preview.combinations - preview.evaluated;
    if preview.not_evaluated > 0 {
        preview.notes.push(format!(
            "{} of {} combinations were NOT evaluated (limit {evaluation_limit}); compare a \
             smaller change to see them",
            preview.not_evaluated, preview.combinations
        ));
    }
    if preview.changes_not_listed > 0 {
        preview.notes.push(format!(
            "{} further changed decision(s) are not listed (limit {list_limit})",
            preview.changes_not_listed
        ));
    }
    preview
}

/// A warning when applying `planned` in place of `current` ends default-allow
/// for `tenant`. `setting` is `UDB_ABAC_DEFAULT_ALLOW` as seen here (`None`
/// when unset, which says nothing about the broker's own environment).
/// `other_tenant_rules`: another tenant already has an operator rule, which
/// ends default-allow everywhere unless the setting is `per-tenant`.
pub(crate) fn default_allow_end_warning(
    tenant: &str,
    current: &[AuthzPolicy],
    planned: &[AuthzPolicy],
    other_tenant_rules: bool,
    setting: Option<&str>,
) -> Option<String> {
    let per_tenant = setting.is_some_and(crate::runtime::security::is_per_tenant_default_allow);
    let on = per_tenant
        || setting.is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        });
    if setting.is_some() && !on {
        return None;
    }
    let applies = |policies: &[AuthzPolicy]| {
        AuthzSnapshot {
            policies: policies.to_vec(),
            default_allow: true,
            default_allow_per_tenant: per_tenant,
            ..Default::default()
        }
        .default_allow_applies(tenant)
            && (per_tenant || !other_tenant_rules)
    };
    if !applies(current) || applies(planned) {
        return None;
    }
    let scope = if per_tenant {
        format!("tenant {tenant}")
    } else {
        "EVERY tenant".to_string()
    };
    Some(if on {
        format!(
            "applying this file ENDS default-allow for {scope}: no operator rule exists now, so \
             every call is allowed, and once these rules are stored every call they do not grant \
             is denied. Check that the file grants everything each service and user needs"
        )
    } else {
        "these would be the first policy rules. UDB_ABAC_DEFAULT_ALLOW is not set here, and a \
         broker without it denies every call until rules grant it. If your broker runs WITH it, \
         everything is allowed now and applying this file ends that: every call the rules do not \
         grant is then denied"
            .to_string()
    })
}

#[cfg(test)]
mod tests {
    use super::super::Effect;
    use super::*;

    fn rule(id: &str, effect: Effect, role: &str, action: &str, resource: &str) -> AuthzPolicy {
        AuthzPolicy {
            id: id.to_string(),
            effect,
            tenant: "acme".to_string(),
            role: role.to_string(),
            action: action.to_string(),
            resource: resource.to_string(),
            ..Default::default()
        }
    }

    fn snapshot(policies: Vec<AuthzPolicy>) -> AuthzSnapshot {
        AuthzSnapshot {
            policies,
            ..Default::default()
        }
    }

    fn has(cases: &[DecisionCase], role: &str, action: &str, resource: &str) -> bool {
        cases
            .iter()
            .any(|c| c.role == role && c.action == action && c.resource == resource)
    }

    #[tokio::test]
    async fn preview_lists_both_directions_and_nothing_for_an_unchanged_set() {
        let current = snapshot(vec![
            rule("r", Effect::Allow, "app", "Select", "acme.v1.Note"),
            rule("w", Effect::Allow, "app", "Delete", "acme.v1.Note"),
        ]);
        let planned = snapshot(vec![
            rule("r", Effect::Allow, "app", "Select", "acme.v1.Note"),
            rule("u", Effect::Allow, "app", "Upsert", "acme.v1.Note"),
        ]);
        let preview = preview_decision_changes("acme", &current, &planned).await;
        assert!(has(&preview.allow_to_deny, "app", "Delete", "acme.v1.Note"));
        assert!(has(&preview.deny_to_allow, "app", "Upsert", "acme.v1.Note"));
        assert!(!has(
            &preview.allow_to_deny,
            "app",
            "Select",
            "acme.v1.Note"
        ));
        assert_eq!(preview.not_evaluated, 0);
        assert_eq!(preview.engine_errors, 0);

        let same = preview_decision_changes("acme", &current, &current).await;
        assert!(same.allow_to_deny.is_empty() && same.deny_to_allow.is_empty());
        assert_eq!(same.combinations, 0, "no rule changed, so nothing is asked");
    }

    #[tokio::test]
    async fn preview_uses_the_engine_for_deny_override_and_default_allow() {
        let allow = rule("a", Effect::Allow, "app", "Select", "*");
        let deny = rule("d", Effect::Deny, "app", "Select", "acme.v1.Secret");
        let preview = preview_decision_changes(
            "acme",
            &snapshot(vec![allow.clone()]),
            &snapshot(vec![allow.clone(), deny]),
        )
        .await;
        assert!(has(
            &preview.allow_to_deny,
            "app",
            "Select",
            "acme.v1.Secret"
        ));
        assert!(preview.deny_to_allow.is_empty());

        let open = AuthzSnapshot {
            default_allow: true,
            ..Default::default()
        };
        let closed = AuthzSnapshot {
            policies: vec![allow],
            default_allow: true,
            ..Default::default()
        };
        let preview = preview_decision_changes("acme", &open, &closed).await;
        assert!(has(&preview.allow_to_deny, "", "*", "*"));
        assert!(preview.default_allow_assumed);
    }

    #[tokio::test]
    async fn preview_says_how_many_it_left_out() {
        let current = snapshot(vec![rule("r", Effect::Allow, "app", "Select", "a.B")]);
        let planned = snapshot(Vec::new());
        let preview = preview_with_limits("acme", &current, &planned, 0, 0).await;
        assert_eq!(preview.evaluated, 0);
        assert!(preview.combinations > 0);
        assert_eq!(preview.not_evaluated, preview.combinations);
        assert!(preview.notes.iter().any(|n| n.contains("NOT evaluated")));

        let preview = preview_with_limits("acme", &current, &planned, 1_000, 0).await;
        assert!(preview.changes_not_listed > 0);
        assert!(preview.allow_to_deny.is_empty());
        assert!(preview.notes.iter().any(|n| n.contains("not listed")));
    }

    #[test]
    fn first_rules_end_default_allow_and_later_ones_do_not() {
        let new = vec![rule("a", Effect::Allow, "app", "Select", "*")];
        let warn = |current: &[AuthzPolicy], other, setting| {
            default_allow_end_warning("acme", current, &new, other, setting)
        };
        assert!(
            warn(&[], false, Some("true"))
                .expect("first rule")
                .contains("ENDS default-allow for EVERY tenant")
        );
        assert!(
            warn(&[], true, Some("per-tenant"))
                .expect("first rule of this tenant")
                .contains("tenant acme")
        );
        assert!(
            warn(&[], false, None)
                .expect("unknown setting")
                .contains("first")
        );
        // Already ended, or never on: nothing to warn about.
        assert!(warn(&new, false, Some("true")).is_none());
        assert!(warn(&[], true, Some("true")).is_none());
        assert!(warn(&[], false, Some("false")).is_none());
        assert!(default_allow_end_warning("acme", &[], &[], false, Some("true")).is_none());
    }
}
