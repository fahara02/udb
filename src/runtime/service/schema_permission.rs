//! The permission that covers the schema of ONE project and nothing else.
//!
//! `udb:schema:migrate:<project>` stages, activates, rolls back, plans and applies
//! that project's schema; `udb:schema:approve:<project>` approves a migration plan
//! that needs approval. A pipeline can hold the first and a person the second.
//!
//! Three things keep it that narrow:
//!
//! - it is matched literally: `udb:admin`, `udb:*` and `*` never imply it;
//! - only a platform admin can hand it out ([`is_schema_permission_scope`] is
//!   checked where grants, memberships and role scopes are approved), because a
//!   project's schema is shared by every tenant of the project;
//! - what the holder stages is confined to the project ([`confine_candidate`]).
//!   DDL runs with the broker's own database rights, so SQL text, extensions,
//!   UDB's own tables and tables that belong to nobody's catalog stay with the
//!   platform admin.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use tonic::Status;

use super::handlers_catalog::resolve_catalog_mutation_project;
use super::{require_admin_scope, require_server_operator, service_policy_denied};
use crate::generation::CatalogManifest;
use crate::security::SecurityContext;

const MIGRATE: &str = "udb:schema:migrate:";
const APPROVE: &str = "udb:schema:approve:";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaRight {
    /// Read the project's catalogs and migration runs.
    Read,
    Migrate,
    Approve,
}

/// The project a schema call is for, and whether the caller holds only the
/// project's schema permission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SchemaTarget {
    pub project_id: String,
    pub project_only: bool,
}

/// Whether `scope` is one of the two permissions of this module. They reach every
/// tenant of the project, so only a platform admin may hand them out.
pub(crate) fn is_schema_permission_scope(scope: &str) -> bool {
    let lower = scope.trim().to_ascii_lowercase();
    lower.starts_with(MIGRATE) || lower.starts_with(APPROVE)
}

fn holds(security: &SecurityContext, right: SchemaRight, project_id: &str) -> bool {
    let named = |prefix: &str| {
        security
            .scopes
            .iter()
            .any(|scope| scope.trim().strip_prefix(prefix) == Some(project_id))
    };
    match right {
        SchemaRight::Read => named(MIGRATE) || named(APPROVE),
        SchemaRight::Migrate => named(MIGRATE),
        SchemaRight::Approve => named(APPROVE),
    }
}

/// Resolve the project of a schema call and check that the caller may make it:
/// with this project's own permission, else with the administrator's right the
/// call took before.
pub(crate) fn authorize_schema_call(
    security: &SecurityContext,
    requested_project_id: &str,
    operation: &'static str,
    right: SchemaRight,
) -> Result<SchemaTarget, Status> {
    let project = resolve_catalog_mutation_project(security, requested_project_id, operation);
    if let Ok(project_id) = &project
        && holds(security, right, project_id)
    {
        return Ok(SchemaTarget {
            project_id: project_id.clone(),
            project_only: true,
        });
    }
    match right {
        SchemaRight::Read => require_admin_scope(security)?,
        SchemaRight::Migrate | SchemaRight::Approve => {
            require_server_operator(security, operation)?
        }
    }
    Ok(SchemaTarget {
        project_id: project?,
        project_only: false,
    })
}

/// SQL a manifest carries as whole statements or bodies.
const STATEMENT_KEYS: [&str; 4] = [
    "materialized_views",
    "sql_artifacts",
    "triggers",
    "backfill_sql",
];

/// Text that never becomes SQL, or is always written as a quoted literal.
const TEXT_KEYS: [&str; 14] = [
    "checksum_sha256",
    "comment",
    "generator_version",
    "language_classes",
    "language_options",
    "payload_schema_json",
    "php_class",
    "php_class_prefix",
    "php_metadata_class",
    "php_metadata_namespace",
    "php_namespace",
    "source_file",
    "validation_errors",
    "warnings",
];

/// Fields rendered into DDL as an expression or a type.
const EXPRESSION_KEYS: [&str; 8] = [
    "check_constraint",
    "default_value",
    "expression",
    "generated_expr",
    "sql_type",
    "using_expression",
    "where_clause",
    "with_check",
];

/// Words that may stand before an opening parenthesis: SQL keywords, types with a
/// length, and functions that only compute a value from their arguments.
const CALLABLE: &[&str] = &[
    // Keywords.
    "all",
    "always",
    "and",
    "any",
    "array",
    "as",
    "between",
    "by",
    "case",
    "cast",
    "check",
    "default",
    "else",
    "identity",
    "ilike",
    "in",
    "is",
    "like",
    "not",
    "or",
    "some",
    "then",
    "using",
    "when",
    // Types.
    "bit",
    "bpchar",
    "char",
    "character",
    "decimal",
    "float",
    "geography",
    "geometry",
    "halfvec",
    "interval",
    "numeric",
    "sparsevec",
    "time",
    "timestamp",
    "timestamptz",
    "timetz",
    "varbit",
    "varchar",
    "varying",
    "vector",
    // Functions.
    "abs",
    "array_length",
    "array_position",
    "btrim",
    "cardinality",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "coalesce",
    "concat",
    "current_setting",
    "current_time",
    "current_timestamp",
    "date_part",
    "date_trunc",
    "extract",
    "floor",
    "gen_random_uuid",
    "greatest",
    "isfinite",
    "jsonb_array_length",
    "jsonb_build_array",
    "jsonb_build_object",
    "jsonb_typeof",
    "json_typeof",
    "least",
    "left",
    "length",
    "localtimestamp",
    "lower",
    "ltrim",
    "make_date",
    "make_interval",
    "md5",
    "mod",
    "now",
    "nullif",
    "num_nonnulls",
    "num_nulls",
    "octet_length",
    "position",
    "replace",
    "right",
    "round",
    "rtrim",
    "setweight",
    "split_part",
    "starts_with",
    "strpos",
    "substr",
    "substring",
    "timezone",
    "to_tsvector",
    "trim",
    "trunc",
    "upper",
    "uuid_generate_v4",
    "uuidv7",
];

/// Why `sql` is more than an expression over the row, or `None`.
///
/// A deliberately small reader: whatever it does not understand is refused, and a
/// platform admin can still stage it.
fn beyond_a_row_expression(key: &str, sql: &str) -> Option<String> {
    if let Err(reason) = crate::generation::manifest::validate_sql_fragment(sql) {
        return Some(reason.to_string());
    }
    // Blank the string literals; keep the shape of everything else.
    let mut text = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        // Either could hide a quote, and with it a call, from this reader.
        if ch == '$' {
            return Some("a dollar sign outside a string literal".to_string());
        }
        if ch == '"' {
            text.push(ch);
            for inner in chars.by_ref() {
                text.push(inner);
                match inner {
                    '\'' => return Some("a quote inside a quoted name".to_string()),
                    '"' => break,
                    _ => {}
                }
            }
            continue;
        }
        if ch != '\'' {
            text.push(ch);
            continue;
        }
        // E'...' and U&'...' end by other rules than a plain literal.
        if text
            .chars()
            .next_back()
            .is_some_and(|last| last.is_alphanumeric() || last == '_' || last == '&')
        {
            return Some("a string literal with a prefix".to_string());
        }
        while let Some(inner) = chars.next() {
            if inner == '\'' {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                } else {
                    break;
                }
            }
        }
        text.push_str("' '");
    }
    let mut depth = 0i32;
    for (at, ch) in text.char_indices() {
        match ch {
            ')' => depth -= 1,
            ',' if depth == 0 && EXPRESSION_KEYS.contains(&key) => {
                return Some("a list where one expression belongs".to_string());
            }
            '(' => {
                depth += 1;
                let inside = text[at + 1..].trim_start().to_ascii_lowercase();
                if ["select", "with", "table", "values"].iter().any(|word| {
                    inside.strip_prefix(word).is_some_and(|rest| {
                        !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_')
                    })
                }) {
                    return Some("a query".to_string());
                }
                let before = text[..at].trim_end();
                if before.ends_with('"') {
                    return Some("a call of a quoted function name".to_string());
                }
                let start = before
                    .rfind(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.' || c == '$'))
                    .map_or(0, |last| {
                        last + before[last..].chars().next().map_or(1, char::len_utf8)
                    });
                let name = before[start..].to_ascii_lowercase();
                let plain = name.strip_prefix("pg_catalog.").unwrap_or(&name);
                if !plain.is_empty() && !CALLABLE.contains(&plain) {
                    return Some(format!("a call of {name}()"));
                }
            }
            _ => {}
        }
    }
    None
}

/// Every string under `value` with the key it stands at.
fn strings<'a>(key: &'a str, value: &'a Value, out: &mut Vec<(&'a str, &'a str)>) {
    match value {
        Value::String(text) if !text.trim().is_empty() => out.push((key, text)),
        Value::Array(items) => items.iter().for_each(|item| strings(key, item, out)),
        Value::Object(map) => map
            .iter()
            .filter(|(key, _)| !TEXT_KEYS.contains(&key.as_str()))
            .for_each(|(key, item)| strings(key, item, out)),
        _ => {}
    }
}

/// Every value at one of the [`STATEMENT_KEYS`] that is not empty.
fn statements<'a>(value: &'a Value, out: &mut Vec<(&'a str, &'a Value)>) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| statements(item, out)),
        Value::Object(map) => {
            for (key, item) in map {
                if STATEMENT_KEYS.contains(&key.as_str()) {
                    match item {
                        Value::Array(items) => {
                            out.extend(items.iter().map(|item| (key.as_str(), item)))
                        }
                        Value::String(text) if text.trim().is_empty() => {}
                        Value::Null => {}
                        other => out.push((key, other)),
                    }
                } else {
                    statements(item, out);
                }
            }
        }
        _ => {}
    }
}

fn is_reserved_schema(schema: &str) -> bool {
    let schema = schema.trim().to_ascii_lowercase();
    schema.is_empty()
        || schema.starts_with("udb_")
        || schema.starts_with("pg_")
        || schema == "information_schema"
}

/// Refuse a candidate schema that reaches past the project's own tables, compared
/// with the project's `active` one. Whatever the active catalog already holds was
/// accepted before and may stay.
///
/// Returns the relations the project does not have yet, which must not exist in the
/// database either: such a table belongs to somebody else.
pub(crate) fn confine_candidate(
    candidate: &CatalogManifest,
    active: Option<&CatalogManifest>,
    native: &CatalogManifest,
) -> Result<Vec<(String, String)>, String> {
    let empty = CatalogManifest::default();
    let active = active.unwrap_or(&empty);
    let by_relation =
        |manifest: &CatalogManifest| -> Result<BTreeMap<(String, String), Value>, String> {
            let mut out = BTreeMap::new();
            for table in &manifest.tables {
                let value = serde_json::to_value(table).map_err(|err| err.to_string())?;
                if out
                    .insert((table.schema.clone(), table.table.clone()), value)
                    .is_some()
                {
                    return Err(format!(
                        "{}.{} is declared twice",
                        table.schema, table.table
                    ));
                }
            }
            Ok(out)
        };
    let (wanted, held, built_in) = (
        by_relation(candidate)?,
        by_relation(active)?,
        by_relation(native)?,
    );

    for (schema, table) in held.keys() {
        let relation = (schema.clone(), table.clone());
        if (is_reserved_schema(schema) || built_in.contains_key(&relation))
            && !wanted.contains_key(&relation)
        {
            return Err(format!(
                "it leaves out {schema}.{table}, a table of UDB itself"
            ));
        }
    }
    let mut fresh = Vec::new();
    for (relation, table) in &wanted {
        let (schema, name) = relation;
        if held.get(relation) == Some(table) {
            continue;
        }
        if is_reserved_schema(schema) || built_in.contains_key(relation) {
            if built_in.get(relation) == Some(table) {
                continue;
            }
            return Err(format!(
                "it changes {schema}.{name}, which belongs to UDB itself"
            ));
        }
        if !held.contains_key(relation) {
            fresh.push(relation.clone());
        }
        let text = |key: &str| {
            table
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string()
        };
        let previous = text("previous_table_name");
        if !previous.is_empty() && !held.contains_key(&(schema.clone(), previous.clone())) {
            return Err(format!(
                "{schema}.{name} takes over {schema}.{previous}, which is not a table of this project"
            ));
        }
        for key in table
            .get("foreign_keys")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let part = |name: &str| {
                key.get(name)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            };
            let (ref_schema, ref_table) = (part("ref_schema"), part("ref_table"));
            let ref_schema = if ref_schema.is_empty() {
                schema.clone()
            } else {
                ref_schema
            };
            if !ref_table.is_empty()
                && !wanted.contains_key(&(ref_schema.clone(), ref_table.clone()))
            {
                return Err(format!(
                    "{schema}.{name} refers to {ref_schema}.{ref_table}, which is not a table of this project"
                ));
            }
        }
        if table
            .get("extensions")
            .and_then(Value::as_array)
            .is_some_and(|wanted| {
                let before = held
                    .get(relation)
                    .and_then(|table| table.get("extensions"))
                    .and_then(Value::as_array);
                wanted
                    .iter()
                    .any(|item| !before.is_some_and(|before| before.contains(item)))
            })
        {
            return Err(format!("{schema}.{name} installs a database extension"));
        }
        let mut before = Vec::new();
        if let Some(table) = held.get(relation) {
            strings("", table, &mut before);
        }
        let before: BTreeSet<(&str, &str)> = before.into_iter().collect();
        let mut now = Vec::new();
        strings("", table, &mut now);
        for (key, sql) in now {
            // Statements have their own, stricter rule below.
            if before.contains(&(key, sql)) || STATEMENT_KEYS.contains(&key) {
                continue;
            }
            if let Some(what) = beyond_a_row_expression(key, sql) {
                return Err(format!("{key} of {schema}.{name} contains {what}"));
            }
        }
    }

    let to_value =
        |manifest: &CatalogManifest| serde_json::to_value(manifest).map_err(|err| err.to_string());
    let (candidate_json, active_json, native_json) =
        (to_value(candidate)?, to_value(active)?, to_value(native)?);
    let (mut known, mut asked) = (Vec::new(), Vec::new());
    statements(&active_json, &mut known);
    statements(&native_json, &mut known);
    statements(&candidate_json, &mut asked);
    if let Some((key, _)) = asked.iter().find(|item| !known.contains(item)) {
        return Err(format!("it adds or changes SQL of its own ({key})"));
    }
    for part in ["stores", "projections"] {
        let list = |json: &Value| {
            json.get(part)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        let (known, native) = (list(&active_json), list(&native_json));
        for item in list(&candidate_json) {
            if known.contains(&item) || native.contains(&item) {
                continue;
            }
            let text = |key: &str| {
                item.get(key)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            };
            let address = (text("dsn"), text("dsn_env_key"));
            if address != (String::new(), String::new())
                && !known.iter().any(|known| {
                    let text = |key: &str| {
                        known
                            .get(key)
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .trim()
                            .to_string()
                    };
                    (text("dsn"), text("dsn_env_key")) == address
                })
            {
                return Err("it names another server to store data on".to_string());
            }
            if is_reserved_schema(&text("owner_schema")) && !text("owner_schema").is_empty() {
                return Err("it changes where UDB keeps data of its own".to_string());
            }
            let mut found = Vec::new();
            strings("", &item, &mut found);
            for (key, text) in found {
                if let Some(what) = beyond_a_row_expression(key, text) {
                    return Err(format!("{key} in {part} contains {what}"));
                }
            }
        }
    }
    Ok(fresh)
}

/// [`confine_candidate`] as the refusal a caller sees.
pub(crate) fn beyond_the_project(operation: &'static str, project_id: &str, what: &str) -> Status {
    service_policy_denied(
        operation,
        "schema_permission_limited_to_project",
        format!(
            "{MIGRATE}{project_id} covers this project's own tables only, and this schema goes \
             further: {what}. A platform admin can stage it"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::manifest::{
        ManifestCheck, ManifestColumn, ManifestExtension, ManifestForeignKey, ManifestPolicy,
        ManifestSqlArtifact, ManifestTable,
    };

    fn caller(project: &str, scopes: &[&str]) -> SecurityContext {
        SecurityContext {
            tenant_id: "acme".to_string(),
            project_id: project.to_string(),
            scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
            ..Default::default()
        }
    }

    fn table(schema: &str, name: &str) -> ManifestTable {
        ManifestTable {
            schema: schema.to_string(),
            table: name.to_string(),
            message_name: name.to_string(),
            columns: vec![ManifestColumn {
                column_name: "id".to_string(),
                sql_type: "UUID".to_string(),
                default_value: "gen_random_uuid()".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn manifest(tables: Vec<ManifestTable>) -> CatalogManifest {
        CatalogManifest {
            tables,
            ..Default::default()
        }
    }

    #[test]
    fn the_permission_names_one_project_and_nothing_implies_it() {
        let allowed = |project: &str, asked: &str, right, scopes: &[&str]| {
            authorize_schema_call(&caller(project, scopes), asked, "StageCatalog", right)
                .is_ok_and(|target| target.project_only)
        };
        let own = ["udb:schema:migrate:shop"];
        assert!(allowed("shop", "", SchemaRight::Migrate, &own));
        assert!(allowed("shop", "shop", SchemaRight::Read, &own));
        assert!(!allowed("shop", "", SchemaRight::Approve, &own));
        assert!(!allowed("shop", "other", SchemaRight::Migrate, &own));
        assert!(!allowed("other", "", SchemaRight::Migrate, &own));
        assert!(!allowed(
            "shop",
            "",
            SchemaRight::Migrate,
            &["udb:schema:approve:shop"]
        ));
        assert!(allowed(
            "shop",
            "",
            SchemaRight::Approve,
            &["udb:schema:approve:shop"]
        ));
        for broad in [
            "udb:*",
            "*",
            "udb:admin",
            "udb:schema:migrate:",
            "udb:schema:migrate:*",
            "udb:schema:migrate:shop2",
        ] {
            assert!(
                !allowed("shop", "", SchemaRight::Migrate, &[broad]),
                "{broad}"
            );
        }
    }

    #[test]
    fn an_administrator_keeps_the_rights_they_had() {
        let platform = caller("shop", &["udb:admin", "udb:platform_admin"]);
        let target =
            authorize_schema_call(&platform, "other", "StageCatalog", SchemaRight::Migrate)
                .expect("a platform admin");
        assert_eq!(
            (target.project_id.as_str(), target.project_only),
            ("other", false)
        );
        let admin = caller("shop", &["udb:admin"]);
        assert!(authorize_schema_call(&admin, "", "GetCatalogVersions", SchemaRight::Read).is_ok());
        assert!(
            authorize_schema_call(
                &caller("shop", &["udb:read"]),
                "",
                "GetCatalogVersions",
                SchemaRight::Read
            )
            .is_err()
        );
    }

    #[test]
    fn a_projects_own_tables_pass() {
        let mut order = table("shop", "orders");
        order.checks = vec![ManifestCheck {
            name: "amount".to_string(),
            expression: "amount >= 0 AND currency IN ('usd (cash)', 'eur')".to_string(),
        }];
        order.rls_policies = vec![ManifestPolicy {
            name: "tenant".to_string(),
            command: "SELECT".to_string(),
            using_expression:
                "tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid"
                    .to_string(),
            ..Default::default()
        }];
        order.columns.push(ManifestColumn {
            column_name: "amount".to_string(),
            sql_type: "NUMERIC(10, 2)".to_string(),
            comment: "gross (with tax)".to_string(),
            ..Default::default()
        });
        order.foreign_keys = vec![ManifestForeignKey {
            ref_schema: "shop".to_string(),
            ref_table: "customers".to_string(),
            ..Default::default()
        }];
        let active = manifest(vec![table("shop", "customers")]);
        let candidate = manifest(vec![table("shop", "customers"), order]);
        assert_eq!(
            confine_candidate(&candidate, Some(&active), &CatalogManifest::default()),
            Ok(vec![("shop".to_string(), "orders".to_string())])
        );
        // Taking a table out again is the project's business.
        assert_eq!(
            confine_candidate(&active, Some(&candidate), &CatalogManifest::default()),
            Ok(Vec::new())
        );
    }

    #[test]
    fn whatever_reaches_past_the_project_is_refused() {
        let native = manifest(vec![table("udb_authn", "users")]);
        let active = manifest(vec![table("shop", "orders"), table("udb_authn", "users")]);
        let refused = |change: &dyn Fn(&mut CatalogManifest), want: &str| {
            let mut candidate = active.clone();
            change(&mut candidate);
            let err = confine_candidate(&candidate, Some(&active), &native).expect_err(want);
            assert!(err.contains(want), "{err:?} does not mention {want:?}");
        };
        refused(&|m| drop(m.tables.pop()), "leaves out udb_authn.users");
        refused(&|m| m.tables[1].enable_rls = true, "belongs to UDB itself");
        refused(
            &|m| m.tables.push(table("pg_catalog", "x")),
            "belongs to UDB itself",
        );
        refused(
            &|m| m.tables.push(table("shop", "orders")),
            "declared twice",
        );
        refused(
            &|m| m.tables[0].previous_table_name = "legacy".to_string(),
            "takes over shop.legacy",
        );
        refused(
            &|m| {
                m.tables[0].foreign_keys = vec![ManifestForeignKey {
                    ref_schema: "billing".to_string(),
                    ref_table: "invoices".to_string(),
                    ..Default::default()
                }]
            },
            "refers to billing.invoices",
        );
        refused(
            &|m| {
                m.tables[0].extensions = vec![ManifestExtension {
                    name: "dblink".to_string(),
                    ..Default::default()
                }]
            },
            "extension",
        );
        refused(
            &|m| {
                m.tables[0].sql_artifacts = vec![ManifestSqlArtifact {
                    name: "x".to_string(),
                    sql: "GRANT ALL ON SCHEMA billing TO PUBLIC".to_string(),
                    ..Default::default()
                }]
            },
            "sql_artifacts",
        );
        refused(
            &|m| {
                m.tables[0].columns[0].backfill_sql =
                    "UPDATE billing.invoices SET paid = true".to_string()
            },
            "backfill_sql",
        );
        for (sql, want) in [
            ("pg_read_file('/etc/passwd')", "pg_read_file()"),
            ("public . leak ('x')", "a call of"),
            ("\"pg_sleep\"(5)", "quoted function name"),
            ("(SELECT secret FROM udb_authn.users)", "a query"),
            ("0; DROP TABLE x", "separator"),
            ("E'\\'' || pg_sleep(1) || '", "prefix"),
            ("E'a'", "prefix"),
            ("'a", "unterminated"),
            ("$a$'$a$ || pg_sleep(1) || $a$'$a$", "a dollar sign"),
            ("\"'\" || pg_sleep(1) || \"'\"", "a quote inside"),
            ("0, ADD COLUMN y text", "a list"),
        ] {
            refused(
                &|m| m.tables[0].columns[0].default_value = sql.to_string(),
                want,
            );
        }
        // What an administrator put there before is not judged again.
        let mut kept = active.clone();
        kept.tables[0].columns[0].default_value = "shop.next_number()".to_string();
        let mut candidate = kept.clone();
        candidate.tables[0].comment = "Orders (all of them)".to_string();
        assert_eq!(
            confine_candidate(&candidate, Some(&kept), &native),
            Ok(Vec::new())
        );
    }

    #[test]
    fn the_schema_of_a_real_project_stays_within_the_permission() {
        // The built-in services use every feature of the generator; moved to a
        // schema of their own they stand for a project's tables.
        let native = crate::runtime::native_catalog::native_manifest();
        let mut project = manifest(native.tables.clone());
        for table in &mut project.tables {
            table.schema = table.schema.replacen("udb_", "shop_", 1);
            for key in &mut table.foreign_keys {
                key.ref_schema = key.ref_schema.replacen("udb_", "shop_", 1);
            }
            table.extensions.clear();
            table.materialized_views.clear();
            table.triggers.clear();
            table.sql_artifacts.clear();
            for column in &mut table.columns {
                column.backfill_sql.clear();
            }
        }
        let fresh = confine_candidate(&project, None, native).expect("ordinary tables");
        assert_eq!(fresh.len(), project.tables.len());
    }
}
