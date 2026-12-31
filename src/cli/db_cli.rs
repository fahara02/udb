//! `udb db backup-drill` and `udb db check-isolation` run the checks in
//! `udb::migration`. `udb db prepare-sql`: the statements a database administrator
//! runs once, before the first start. The broker's role is a plain owner (no superuser, no
//! BYPASSRLS); what only an administrator may do is done here. It prints SQL
//! and connects to nothing.

use std::collections::BTreeMap;

use udb::migration::backup_drill::{BackupDrillOptions, backup_drill};
use udb::migration::tenant_isolation::{IsolationOptions, check_tenant_isolation};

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

/// `--dsn`, or the database the broker itself is configured for.
fn database_dsn(flag: &str) -> Option<String> {
    match flag.trim() {
        "" => ["UDB_PG_DSN", "DATABASE_URL"]
            .into_iter()
            .find_map(|name| env::var(name).ok().filter(|value| !value.trim().is_empty())),
        dsn => Some(dsn.to_string()),
    }
}

/// `udb db backup-drill`: exit 0 the backup restores, 1 it does not, 2 inputs missing.
pub(super) async fn run_backup_drill(mut options: BackupDrillOptions, json: bool) -> i32 {
    let Some(source) = database_dsn(&options.source_dsn) else {
        eprintln!(
            "udb db backup-drill: pass --dsn <dsn> of the database to back up, or set UDB_PG_DSN"
        );
        return 2;
    };
    options.source_dsn = source;
    if options.target_server_dsn.trim().is_empty() {
        eprintln!(
            "udb db backup-drill: pass --target-server <dsn>: the server to restore on, as a role \
             that may create databases. The drill creates a new database there and drops it"
        );
        return 2;
    }
    let report = backup_drill(&options).await;
    if json {
        output_json(&report, "backup drill report");
    } else {
        println!("{}", report.render_text());
    }
    i32::from(!report.ok)
}

/// The manifest that says which columns hold the tenant: the protos under
/// `--proto` (or the default root), else only UDB's own tables.
fn isolation_manifest(proto: &str) -> Result<CatalogManifest, String> {
    let named = pick_proto(proto);
    let root = resolve_existing_project_path(named.as_deref().unwrap_or("proto"));
    if named.is_none() && !root.is_dir() {
        eprintln!(
            "udb db check-isolation: no protos found (pass --proto <dir>); tables of the \
             project are recognised by a tenant_id column only"
        );
        return Ok(udb::runtime::native_catalog::native_manifest().clone());
    }
    let namespace = env::var("UDB_PROTO_NAMESPACE").unwrap_or_default();
    build_effective_manifest(&root, &namespace)
        .map_err(|err| format!("cannot read the protos under {}: {err}", root.display()))
}

fn pick_proto(flag: &str) -> Option<String> {
    match flag.trim() {
        "" => env::var("UDB_PROTO_ROOT")
            .ok()
            .filter(|value| !value.trim().is_empty()),
        proto => Some(proto.to_string()),
    }
}

/// `udb db check-isolation`: exit 0 isolated, 1 a table leaks, 2 the check did not run
/// or could check nothing.
pub(super) async fn run_check_isolation(
    mut options: IsolationOptions,
    proto: &str,
    json: bool,
) -> i32 {
    if options.blind_max_mb < 0 {
        eprintln!("udb db check-isolation: --blind-max-mb takes a number of megabytes, 0 or more");
        return 2;
    }
    let Some(dsn) = database_dsn(&options.dsn) else {
        eprintln!(
            "udb db check-isolation: pass --dsn <dsn> of the role to check, or set UDB_PG_DSN"
        );
        return 2;
    };
    options.dsn = dsn;
    let report = match isolation_manifest(proto) {
        Ok(manifest) => check_tenant_isolation(&options, &manifest).await,
        Err(err) => Err(err),
    };
    match report {
        Ok(report) => {
            if json {
                output_json(&report, "tenant isolation report");
            } else {
                println!("{}", report.render_text());
            }
            report.exit_code()
        }
        Err(err) => {
            eprintln!("udb db check-isolation: {err}");
            2
        }
    }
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
