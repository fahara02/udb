//! `udb db prepare-sql`: the statements a database administrator runs once,
//! before the first start. The broker's role is a plain owner (no superuser, no
//! BYPASSRLS); what only an administrator may do is done here. It prints SQL
//! and connects to nothing.

use std::collections::BTreeMap;

use super::*;

const DEFAULT_ROLE: &str = "udb_broker";
const DEFAULT_DATABASE: &str = "udb";

/// The SQL for the manifest the protos under `proto` produce.
pub(super) fn prepare_sql(proto: &str, role: &str, database: &str) -> Result<String, String> {
    let proto = match proto.trim() {
        "" => env::var("UDB_PROTO_ROOT")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "proto".to_string()),
        proto => proto.to_string(),
    };
    let namespace = env::var("UDB_PROTO_NAMESPACE").unwrap_or_default();
    let manifest = build_effective_manifest(&resolve_existing_project_path(&proto), &namespace)
        .map_err(|err| format!("cannot read the protos under {proto}: {err}"))?;
    render(
        &declared_extensions(&manifest),
        or_default(role, DEFAULT_ROLE),
        or_default(database, DEFAULT_DATABASE),
    )
}

fn or_default<'a>(value: &'a str, default: &'a str) -> &'a str {
    match value.trim() {
        "" => default,
        value => value,
    }
}

/// Every extension a table declares, as `name -> schema`.
fn declared_extensions(manifest: &CatalogManifest) -> BTreeMap<String, String> {
    manifest
        .tables
        .iter()
        .flat_map(|table| &table.extensions)
        .filter(|extension| !extension.name.trim().is_empty())
        .map(|extension| {
            let schema = match extension.schema.trim() {
                "" => "public",
                schema => schema,
            };
            (extension.name.trim().to_string(), schema.to_string())
        })
        .collect()
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn render(
    extensions: &BTreeMap<String, String>,
    role: &str,
    database: &str,
) -> Result<String, String> {
    // The names go into psql meta-commands too, where quoting is not enough.
    for (what, name) in [("--role", role), ("--database", database)] {
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(format!("{what} may hold letters, digits, '_' and '-' only"));
        }
    }
    let role = quoted(role);
    let database = quoted(database);
    let mut sql = format!(
        "-- Run once as a database administrator, before the first start:\n\
         --   psql -v ON_ERROR_STOP=1 -v password='<choose one>' -f prepare.sql\n\
         -- The broker then connects as {role}. Never give that role SUPERUSER or\n\
         -- BYPASSRLS: either one turns tenant isolation in the database off.\n\
         CREATE ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS NOREPLICATION PASSWORD :'password';\n\
         CREATE DATABASE {database} OWNER {role};\n\
         \\connect {database}\n"
    );
    for (name, schema) in extensions {
        if schema != "public" {
            sql.push_str(&format!(
                "CREATE SCHEMA IF NOT EXISTS {};\n",
                quoted(schema)
            ));
        }
        sql.push_str(&format!(
            "CREATE EXTENSION IF NOT EXISTS {} SCHEMA {};\n",
            quoted(name),
            quoted(schema)
        ));
        if schema != "public" {
            let schema = quoted(schema);
            sql.push_str(&format!(
                "GRANT USAGE, CREATE ON SCHEMA {schema} TO {role};\n\
                 GRANT ALL ON ALL TABLES IN SCHEMA {schema} TO {role};\n\
                 GRANT EXECUTE ON ALL ROUTINES IN SCHEMA {schema} TO {role};\n"
            ));
        }
    }
    sql.push_str(&format!(
        "-- Only for Vault dynamic database credentials (PostgreSQL 15 or later):\n\
         -- ALTER ROLE {role} CREATEROLE;\n\
         -- GRANT SET ON PARAMETER app.current_tenant_id, app.current_project_id TO {role};\n"
    ));
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use super::{BTreeMap, render};

    #[test]
    fn the_broker_role_is_a_plain_owner_and_extensions_are_created() {
        let extensions = BTreeMap::from([
            ("pg_partman".to_string(), "partman".to_string()),
            ("vector".to_string(), "public".to_string()),
        ]);
        let sql = render(&extensions, "broker", "app").expect("render");
        assert!(sql.contains(
            "CREATE ROLE \"broker\" LOGIN NOSUPERUSER NOBYPASSRLS NOREPLICATION PASSWORD :'password';"
        ));
        assert!(sql.contains("CREATE DATABASE \"app\" OWNER \"broker\";\n\\connect \"app\"\n"));
        assert!(sql.contains("CREATE SCHEMA IF NOT EXISTS \"partman\";"));
        assert!(sql.contains("CREATE EXTENSION IF NOT EXISTS \"pg_partman\" SCHEMA \"partman\";"));
        assert!(sql.contains("CREATE EXTENSION IF NOT EXISTS \"vector\" SCHEMA \"public\";"));
        assert!(!sql.contains("ON SCHEMA \"public\""));
        assert!(render(&extensions, "broker\n\\! id", "app").is_err());
    }
}
