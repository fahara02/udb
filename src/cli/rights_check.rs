//! `udb check --method/--table`: whether a declared account may call a native
//! method or use a table, from the files alone, and which piece is missing.

use serde::Serialize;
use udb::runtime::authz::{AuthzPolicy, Principal, ResourceRef, policies_allow_statically};

/// Scopes that open every native method.
const ADMIN_SCOPES: &[&str] = &["*", "udb:*", "udb:admin"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Need {
    /// The method path, or `<message> <action>`.
    need: String,
    allowed: bool,
    /// `unknown`, `credential`, `scope` or `policy`; empty when allowed.
    missing: &'static str,
    /// What to add, and where.
    fix: String,
}

impl Need {
    fn allowed(need: String) -> Self {
        Self {
            need,
            allowed: true,
            missing: "",
            fix: String::new(),
        }
    }

    fn missing(need: String, missing: &'static str, fix: String) -> Self {
        Self {
            need,
            allowed: false,
            missing,
            fix,
        }
    }
}

/// Whether the service account may call the native method `name`.
fn method_need(name: &str, account: &Principal) -> Need {
    let found = udb::runtime::service::describe_rpc_admission(name, "SERVICE_ACCOUNT");
    let rpc = match found.as_slice() {
        [rpc] => rpc,
        [] => {
            return Need::missing(
                name.to_string(),
                "unknown",
                "no native method has this name; `udb native list` shows them".to_string(),
            );
        }
        several => {
            let names: Vec<&str> = several.iter().map(|rpc| rpc.rpc.as_str()).collect();
            return Need::missing(
                name.to_string(),
                "unknown",
                format!(
                    "several methods have this name, give one: {}",
                    names.join(", ")
                ),
            );
        }
    };
    if rpc.credential_admitted == Some(false) {
        return Need::missing(
            rpc.rpc.clone(),
            "credential",
            format!(
                "a service account may never call it, whatever its scopes: it takes {}",
                rpc.allowed_credential_types.join(", ")
            ),
        );
    }
    let holds = |scope: &str| account.scopes.iter().any(|held| held == scope);
    if rpc.scopes.is_empty()
        || rpc.scopes.iter().any(|scope| holds(scope))
        || ADMIN_SCOPES.iter().any(|scope| holds(scope))
    {
        return Need::allowed(rpc.rpc.clone());
    }
    Need::missing(
        rpc.rpc.clone(),
        "scope",
        format!(
            "add the scope {} to this account in the identities file, then `udb identity apply`",
            rpc.scopes.join(" or ")
        ),
    )
}

/// Whether the rules let the account do `<message>:<Action>[,<Action>]`.
fn table_needs(
    text: &str,
    messages: &[String],
    policies: &[AuthzPolicy],
    account: &Principal,
    purpose: &str,
) -> Vec<Need> {
    let (name, actions) = text.rsplit_once(':').unwrap_or((text, "Select"));
    let found: Vec<&String> = messages
        .iter()
        .filter(|message| message.as_str() == name || message.rsplit('.').next() == Some(name))
        .collect();
    let [message] = found.as_slice() else {
        let fix = if found.is_empty() {
            "no table is made from this message".to_string()
        } else {
            "several messages have this name: give it with its package".to_string()
        };
        return vec![Need::missing(name.to_string(), "unknown", fix)];
    };
    actions
        .split(',')
        .map(str::trim)
        .filter(|action| !action.is_empty())
        .map(|action| {
            let need = format!("{message} {action}");
            if policies_allow_statically(
                policies,
                account,
                &ResourceRef::message(message.as_str()),
                action,
                Some(purpose),
            ) {
                return Need::allowed(need);
            }
            let who = match account.roles.first() {
                Some(role) => format!("role: \"{role}\""),
                None => format!("subject: \"{}\"", account.service_identity),
            };
            Need::missing(
                need,
                "policy",
                format!(
                    "no rule allows it for sure (purpose: {purpose}). Add to the policy file, then `udb policy apply`: \
                     {{effect: allow, tenant: \"{}\", {who}, resource: \"{message}\", action: \
                     {action}}}",
                    account.tenant_id
                ),
            )
        })
        .collect()
}

pub(super) fn check(
    methods: &[String],
    tables: &[String],
    messages: &[String],
    policies: &[AuthzPolicy],
    account: &Principal,
    purpose: &str,
) -> Vec<Need> {
    // A rule bound to a purpose must not count when the caller's is not known.
    let purpose = match purpose.trim() {
        "" => "(no --purpose given)",
        purpose => purpose,
    };
    methods
        .iter()
        .map(|name| method_need(name, account))
        .chain(
            tables
                .iter()
                .flat_map(|text| table_needs(text, messages, policies, account, purpose)),
        )
        .collect()
}

pub(super) fn all_allowed(needs: &[Need]) -> bool {
    needs.iter().all(|need| need.allowed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account() -> Principal {
        Principal {
            principal_id: "a-1".to_string(),
            subject: "a-1".to_string(),
            service_identity: "svc-billing".to_string(),
            tenant_id: "t-1".to_string(),
            scopes: vec!["udb:vault:get-secret".to_string()],
            ..Principal::default()
        }
    }

    #[test]
    fn a_method_names_the_missing_piece() {
        let need = |name: &str| method_need(name, &account());
        assert!(need("VaultService/GetSecret").allowed);
        let put = need("VaultService/PutSecret");
        assert_eq!((put.allowed, put.missing), (false, "scope"));
        assert!(put.fix.contains("udb:vault:put-secret"), "{}", put.fix);
        assert_eq!(need("AuthzService/CreatePolicyRule").missing, "credential");
        assert_eq!(need("VaultService/NoSuchCall").missing, "unknown");
    }

    #[test]
    fn a_table_names_the_rule_to_add() {
        let messages = [
            "acme.v1.Invoice".to_string(),
            "acme.v1.Payment".to_string(),
            "other.v1.Payment".to_string(),
        ];
        let rules = [AuthzPolicy {
            subject: "svc-billing".to_string(),
            tenant: "t-1".to_string(),
            resource: "acme.v1.Invoice".to_string(),
            action: "Select".to_string(),
            enabled: true,
            ..Default::default()
        }];
        let needs = |text: &str| table_needs(text, &messages, &rules, &account(), "billing");
        let invoice = needs("Invoice:Select,Upsert");
        assert!(invoice[0].allowed, "{invoice:?}");
        assert_eq!(invoice[1].missing, "policy");
        assert!(
            invoice[1].fix.contains("subject: \"svc-billing\"")
                && invoice[1].fix.contains("action: Upsert"),
            "{invoice:?}"
        );
        assert_eq!(needs("Payment")[0].missing, "unknown");
        assert_eq!(needs("Nothing:Select")[0].missing, "unknown");
    }
}
