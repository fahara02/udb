//! `udb db check-isolation`: prove on a live database that one tenant cannot read,
//! change or delete another tenant's rows.
//!
//! It checks the database, not a broker: row security is what holds when a query
//! forgets its tenant filter, and only a database connection can try a write and
//! take it back. Every probe runs in one transaction that is rolled back.
//!
//! For each tenant-scoped table it first finds a tenant B with rows that the role
//! sees as tenant B (without that, a "no rows" answer proves nothing), then acts
//! as tenant A against them: read, update and delete. Where a table has its own
//! UPDATE or DELETE policy it also writes without a WHERE clause, because
//! PostgreSQL applies the read policy only to a statement that reads a column.
//!
//! Connect as the role the application's queries run as. A superuser or a
//! `BYPASSRLS` role is filtered by no policy, so it is refused.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Connection, PgConnection, Row};

use crate::generation::sql::{resolve_tenant_column_ref, table_requires_tenant_column};
use crate::generation::{CatalogManifest, ManifestTable};

/// Candidate `(tenant, project)` pairs kept from all tables.
const MAX_CANDIDATES: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsolationOptions {
    pub dsn: String,
    /// The tenant whose rows are attacked. Empty: found in each table.
    pub tenant_b: String,
    pub project_b: String,
    /// The largest table, in megabytes, written without a WHERE clause.
    pub blind_max_mb: i64,
}

impl Default for IsolationOptions {
    fn default() -> Self {
        Self {
            dsn: String::new(),
            tenant_b: String::new(),
            project_b: String::new(),
            blind_max_mb: 64,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct IsolationLeak {
    pub table: String,
    /// `read`, `update`, `delete`, `update without WHERE`, `delete without WHERE`.
    pub operations: Vec<String>,
    pub why: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct IsolationUnchecked {
    pub table: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct IsolationReport {
    pub role: String,
    /// Tables on which every probe ran.
    pub checked: Vec<String>,
    pub leaks: Vec<IsolationLeak>,
    pub unchecked: Vec<IsolationUnchecked>,
}

impl IsolationReport {
    /// 0 isolated, 1 a table leaks, 2 nothing could be checked.
    pub fn exit_code(&self) -> i32 {
        if !self.leaks.is_empty() {
            1
        } else if self.checked.is_empty() {
            2
        } else {
            0
        }
    }

    pub fn render_text(&self) -> String {
        let mut out = String::new();
        for leak in &self.leaks {
            out.push_str(&format!(
                "LEAK {}: another tenant can {} its rows. {}\n",
                leak.table,
                leak.operations.join(", "),
                leak.why
            ));
        }
        for table in &self.unchecked {
            out.push_str(&format!("not checked {}: {}\n", table.table, table.reason));
        }
        out.push_str(&format!(
            "tenant isolation as role {}: {} table(s) checked, {} leak(s), {} not checked",
            self.role,
            self.checked.len(),
            self.leaks.len(),
            self.unchecked.len()
        ));
        out
    }

    fn skip(&mut self, table: &str, reason: impl Into<String>) {
        self.unchecked.push(IsolationUnchecked {
            table: table.to_string(),
            reason: reason.into(),
        });
    }
}

/// Why a role cannot be used for the check, when it cannot.
pub fn role_refusal(
    role: &str,
    superuser: bool,
    bypass_rls: bool,
    platform_admin: bool,
) -> Option<String> {
    if superuser || bypass_rls {
        let what = if superuser {
            "a superuser"
        } else {
            "BYPASSRLS"
        };
        return Some(format!(
            "role {role} is {what}: PostgreSQL applies no row security to it, so it would see \
             every tenant whatever the policies say and the check would mean nothing. Connect \
             as the ordinary role the broker or the application uses (NOSUPERUSER NOBYPASSRLS)"
        ));
    }
    platform_admin.then(|| {
        format!(
            "sessions of role {role} start with app.platform_admin = 'true', so every tenant \
             query sees every tenant. Remove it with ALTER ROLE ... RESET app.platform_admin \
             (and ALTER DATABASE ... RESET app.platform_admin), then run the check again"
        )
    })
}

/// One table of the database that holds tenant rows.
struct Target {
    name: String,
    relation: String,
    tenant: String,
    tenant_type: String,
    project: Option<String>,
    write_policy: bool,
    row_security: bool,
    forced: bool,
    own: bool,
}

type Tenant = (String, String);

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

async fn batch(connection: &mut PgConnection, sql: &str) -> Result<(), String> {
    sqlx::raw_sql(sql)
        .execute(connection)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

async fn savepoint(connection: &mut PgConnection) -> Result<(), String> {
    batch(connection, "SAVEPOINT udb_probe").await
}

async fn undo(connection: &mut PgConnection) -> Result<(), String> {
    batch(
        connection,
        "ROLLBACK TO SAVEPOINT udb_probe; RELEASE SAVEPOINT udb_probe",
    )
    .await
}

async fn act_as(
    connection: &mut PgConnection,
    tenant: &str,
    project: &str,
    platform_admin: bool,
) -> Result<(), String> {
    sqlx::query(
        "SELECT set_config('app.current_tenant_id', $1, true), \
                set_config('app.current_project_id', $2, true), \
                set_config('app.platform_admin', $3, true)",
    )
    .bind(tenant)
    .bind(project)
    .bind(if platform_admin { "true" } else { "false" })
    .execute(connection)
    .await
    .map(|_| ())
    .map_err(|err| err.to_string())
}

fn sql_state(err: &sqlx::Error) -> String {
    err.as_database_error()
        .and_then(|err| err.code().map(|code| code.into_owned()))
        .unwrap_or_default()
}

/// What a refused or failed write says about another tenant's rows.
#[derive(Debug, PartialEq, Eq)]
enum WriteError {
    /// The role may not run the statement at all.
    NoPrivilege,
    /// The row was reached; only its new version was refused.
    CheckRefused,
    /// A foreign key refused it, which happens only to a row that was reached.
    Referenced,
    Other,
}

fn write_error(state: &str, message: &str) -> WriteError {
    match state {
        "42501" if message.contains("row-level security") => WriteError::CheckRefused,
        "42501" => WriteError::NoPrivilege,
        "23503" => WriteError::Referenced,
        _ => WriteError::Other,
    }
}

async fn discover(connection: &mut PgConnection, target: &Target) -> Result<Vec<Tenant>, String> {
    let project = target
        .project
        .as_ref()
        .map_or_else(|| "''".to_string(), |column| format!("{column}::text"));
    let mut found: Vec<Tenant> = Vec::new();
    savepoint(connection).await?;
    act_as(connection, "", "", true).await?;
    for _ in 0..2 {
        let not = found
            .first()
            .map(|tenant| tenant.0.clone())
            .unwrap_or_default();
        let row: Result<Option<(String, Option<String>)>, sqlx::Error> = sqlx::query_as(&format!(
            "SELECT {tenant}::text, {project} FROM {relation} \
              WHERE {tenant}::text NOT IN ('', $1, $2) LIMIT 1",
            tenant = target.tenant,
            relation = target.relation,
        ))
        .bind(crate::broker::SHARED_TENANT_MARKER)
        .bind(&not)
        .fetch_optional(&mut *connection)
        .await;
        match row {
            Ok(Some((tenant, project))) => found.push((tenant, project.unwrap_or_default())),
            _ => break,
        }
    }
    undo(connection).await?;
    Ok(found)
}

/// Whether the role, acting as `tenant`, sees rows of `tenant`.
async fn sees_own_rows(
    connection: &mut PgConnection,
    target: &Target,
    tenant: &Tenant,
) -> Result<bool, String> {
    savepoint(connection).await?;
    act_as(connection, &tenant.0, &tenant.1, false).await?;
    let seen = count_rows(connection, target, &tenant.0).await;
    undo(connection).await?;
    Ok(seen.is_ok_and(|rows| rows > 0))
}

/// The rows of `tenant` the current context sees.
async fn count_rows(
    connection: &mut PgConnection,
    target: &Target,
    tenant: &str,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {} WHERE {} = $1::text::{}",
        target.relation, target.tenant, target.tenant_type
    ))
    .bind(tenant)
    .fetch_one(connection)
    .await
}

/// Act as `a` against the rows of `b`. Returns the operations that reached them
/// and what could not be tried.
async fn probe(
    connection: &mut PgConnection,
    target: &Target,
    a: &str,
    b: &Tenant,
    blind_max_mb: i64,
) -> Result<(Vec<&'static str>, Vec<String>), String> {
    let Target {
        relation,
        tenant,
        tenant_type,
        ..
    } = target;
    let mut reached = Vec::new();
    let mut untried = Vec::new();
    let is_b = format!("{tenant} = $1::text::{tenant_type}");
    let one_row =
        format!("ctid = ANY (ARRAY(SELECT ctid FROM {relation} WHERE {is_b} LIMIT 1)) AND {is_b}");

    savepoint(connection).await?;
    act_as(connection, a, &b.1, false).await?;
    let read: Result<bool, sqlx::Error> = sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM {relation} WHERE {is_b})"
    ))
    .bind(&b.0)
    .fetch_one(&mut *connection)
    .await;
    match read {
        Ok(true) => reached.push("read"),
        Ok(false) => {}
        Err(err) if sql_state(&err) == "42501" => {}
        Err(err) => untried.push(format!("read (SQLSTATE {})", sql_state(&err))),
    }
    undo(connection).await?;

    // The same value first; when only the new row is refused, a move to tenant A.
    for value in [b.0.as_str(), a] {
        savepoint(connection).await?;
        act_as(connection, a, &b.1, false).await?;
        let updated = sqlx::query(&format!(
            "UPDATE {relation} SET {tenant} = $2::text::{tenant_type} WHERE {one_row}"
        ))
        .bind(&b.0)
        .bind(value)
        .execute(&mut *connection)
        .await;
        let retry = match updated {
            Ok(done) => {
                if done.rows_affected() > 0 {
                    reached.push("update");
                }
                false
            }
            Err(err) => match write_error(&sql_state(&err), &err.to_string()) {
                WriteError::CheckRefused => true,
                WriteError::NoPrivilege => false,
                _ => {
                    untried.push(format!("update (SQLSTATE {})", sql_state(&err)));
                    false
                }
            },
        };
        undo(connection).await?;
        if !retry {
            break;
        }
    }

    savepoint(connection).await?;
    act_as(connection, a, &b.1, false).await?;
    let deleted = sqlx::query(&format!("DELETE FROM {relation} WHERE {one_row}"))
        .bind(&b.0)
        .execute(&mut *connection)
        .await;
    match deleted {
        Ok(done) if done.rows_affected() > 0 => reached.push("delete"),
        Ok(_) => {}
        Err(err) => match write_error(&sql_state(&err), &err.to_string()) {
            WriteError::Referenced => reached.push("delete"),
            WriteError::NoPrivilege | WriteError::CheckRefused => {}
            WriteError::Other => untried.push(format!("delete (SQLSTATE {})", sql_state(&err))),
        },
    }
    undo(connection).await?;

    if !target.write_policy {
        return Ok((reached, untried));
    }
    let bytes: i64 = sqlx::query_scalar(
        "SELECT (pg_relation_size(to_regclass($1)) + COALESCE(\
             (SELECT sum(pg_relation_size(relid)) FROM pg_partition_tree(to_regclass($1))), 0))::bigint",
    )
    .bind(relation)
    .fetch_one(&mut *connection)
    .await
    .map_err(|err| format!("read the size of {}: {err}", target.name))?;
    if bytes > blind_max_mb.saturating_mul(1 << 20) {
        untried.push(format!(
            "writes without WHERE (larger than --blind-max-mb {blind_max_mb})"
        ));
        return Ok((reached, untried));
    }
    for (operation, statement) in [
        (
            "update without WHERE",
            format!("UPDATE {relation} SET {tenant} = $1::text::{tenant_type}"),
        ),
        ("delete without WHERE", format!("DELETE FROM {relation}")),
    ] {
        savepoint(connection).await?;
        act_as(connection, &b.0, &b.1, false).await?;
        let before = count_rows(connection, target, &b.0).await;
        act_as(connection, a, &b.1, false).await?;
        let mut write = sqlx::query(&statement);
        if statement.contains("$1") {
            write = write.bind(a);
        }
        match write.execute(&mut *connection).await {
            Ok(_) => {
                act_as(connection, &b.0, &b.1, false).await?;
                match (before, count_rows(connection, target, &b.0).await) {
                    (Ok(before), Ok(after)) if after < before => reached.push(operation),
                    (Ok(_), Ok(_)) => {}
                    _ => untried.push(format!("{operation} (the rows could not be counted)")),
                }
            }
            Err(err) => match write_error(&sql_state(&err), &err.to_string()) {
                WriteError::NoPrivilege | WriteError::CheckRefused => {}
                _ => untried.push(format!("{operation} (SQLSTATE {})", sql_state(&err))),
            },
        }
        undo(connection).await?;
    }
    Ok((reached, untried))
}

/// The tenant-scoped tables of the database: those `manifest` declares, their
/// partitions, and any other table with a `tenant_id` column.
async fn targets(
    connection: &mut PgConnection,
    manifest: &CatalogManifest,
    report: &mut IsolationReport,
) -> Result<Vec<Target>, String> {
    struct Found {
        schema: String,
        name: String,
        root_schema: String,
        root_name: String,
        row_security: bool,
        forced: bool,
        active: bool,
        write_policy: bool,
        tenant_policy: bool,
        columns: Vec<String>,
        types: Vec<String>,
    }
    let rows = sqlx::query(
        "SELECT n.nspname::text AS schema, c.relname::text AS name, \
                COALESCE(rn.nspname, n.nspname)::text AS root_schema, \
                COALESCE(r.relname, c.relname)::text AS root_name, \
                c.relrowsecurity AS row_security, c.relforcerowsecurity AS forced, \
                row_security_active(c.oid) AS active, \
                EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid \
                         AND p.polcmd IN ('w', 'd')) AS write_policy, \
                EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid \
                         AND pg_get_expr(p.polqual, p.polrelid) LIKE '%app.current_tenant_id%') \
                    AS tenant_policy, \
                ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = c.oid \
                       AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum) AS columns, \
                ARRAY(SELECT format_type(a.atttypid, NULL) FROM pg_attribute a \
                       WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
                       ORDER BY a.attnum) AS types \
           FROM pg_class c \
           JOIN pg_namespace n ON n.oid = c.relnamespace \
           LEFT JOIN pg_class r ON r.oid = pg_partition_root(c.oid) \
           LEFT JOIN pg_namespace rn ON rn.oid = r.relnamespace \
          WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't' \
            AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' \
            AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass \
                             AND d.objid = c.oid AND d.deptype = 'e') \
          ORDER BY 1, 2",
    )
    .fetch_all(connection)
    .await
    .map_err(|err| format!("list the tables: {err}"))?;
    let tables = rows
        .into_iter()
        .map(|row| -> Result<Found, sqlx::Error> {
            Ok(Found {
                schema: row.try_get("schema")?,
                name: row.try_get("name")?,
                root_schema: row.try_get("root_schema")?,
                root_name: row.try_get("root_name")?,
                row_security: row.try_get("row_security")?,
                forced: row.try_get("forced")?,
                active: row.try_get("active")?,
                write_policy: row.try_get("write_policy")?,
                tenant_policy: row.try_get("tenant_policy")?,
                columns: row.try_get("columns")?,
                types: row.try_get("types")?,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("list the tables: {err}"))?;

    let declared: BTreeMap<(&str, &str), &ManifestTable> = manifest
        .tables
        .iter()
        .map(|table| ((table.schema.as_str(), table.table.as_str()), table))
        .collect();
    let mut present = BTreeSet::new();
    let mut targets = Vec::new();
    for found in tables {
        present.insert((found.schema.clone(), found.name.clone()));
        let name = format!("{}.{}", found.schema, found.name);
        let table = declared
            .get(&(found.schema.as_str(), found.name.as_str()))
            .or_else(|| declared.get(&(found.root_schema.as_str(), found.root_name.as_str())))
            .copied();
        let position = |column: &str| found.columns.iter().position(|name| name == column);
        let (tenant, project) = match table {
            Some(table) if crate::broker::is_global_table(table) => continue,
            Some(table) => match resolve_tenant_column_ref(table) {
                Some(column) => (
                    position(&column.column_name),
                    crate::generation::sql::resolve_project_column(table).and_then(position),
                ),
                None => {
                    if table_requires_tenant_column(table) {
                        report.skip(&name, "it declares row security but no tenant column");
                    }
                    continue;
                }
            },
            None => (position("tenant_id"), position("project_id")),
        };
        let Some(tenant) = tenant else {
            if table.is_some() {
                report.skip(&name, "its declared tenant column is not in the database");
            } else if found.tenant_policy {
                report.skip(
                    &name,
                    "a policy reads app.current_tenant_id, but no proto names its tenant column",
                );
            }
            continue;
        };
        targets.push(Target {
            relation: format!("{}.{}", quoted(&found.schema), quoted(&found.name)),
            tenant: quoted(&found.columns[tenant]),
            tenant_type: found.types[tenant].clone(),
            project: project.map(|at| quoted(&found.columns[at])),
            write_policy: found.write_policy,
            row_security: found.active,
            forced: found.row_security && found.forced,
            own: found.schema == "udb" || found.schema.starts_with("udb_"),
            name,
        });
    }
    for table in &manifest.tables {
        if resolve_tenant_column_ref(table).is_some()
            && !present.contains(&(table.schema.clone(), table.table.clone()))
        {
            report.skip(
                &format!("{}.{}", table.schema, table.table),
                "a proto declares it, but it is not in this database",
            );
        }
    }
    Ok(targets)
}

/// Check every tenant-scoped table. `Err` when the check cannot run at all: no
/// connection, or a role that row security does not apply to.
pub async fn check_tenant_isolation(
    options: &IsolationOptions,
    manifest: &CatalogManifest,
) -> Result<IsolationReport, String> {
    let mut connection = PgConnection::connect(&options.dsn)
        .await
        .map_err(|err| format!("connect to PostgreSQL: {err}"))?;
    let (role, superuser, bypass, platform_admin): (String, bool, bool, bool) = sqlx::query_as(
        "SELECT rolname::text, rolsuper, rolbypassrls, \
                COALESCE(current_setting('app.platform_admin', true), '') = 'true' \
           FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(&mut connection)
    .await
    .map_err(|err| format!("read the role: {err}"))?;
    if let Some(refusal) = role_refusal(&role, superuser, bypass, platform_admin) {
        return Err(refusal);
    }
    let mut report = IsolationReport {
        role,
        ..IsolationReport::default()
    };

    // Everything below is rolled back, also when the connection just drops.
    batch(
        &mut connection,
        "BEGIN; SET LOCAL row_security = on; SET LOCAL lock_timeout = '5s'; \
         SET LOCAL statement_timeout = '60s'",
    )
    .await?;
    let targets = targets(&mut connection, manifest, &mut report).await?;
    let mut own_tenants = Vec::new();
    let mut candidates: Vec<Tenant> = Vec::new();
    for target in &targets {
        let found = discover(&mut connection, target).await?;
        for tenant in &found {
            if candidates.len() < MAX_CANDIDATES && !candidates.contains(tenant) {
                candidates.push(tenant.clone());
            }
        }
        own_tenants.push(found);
    }

    for (target, found) in targets.iter().zip(own_tenants) {
        // UDB's own tables that do not force row security do not restrict their owner.
        if target.own && !target.row_security && !target.forced {
            report.skip(
                &target.name,
                "UDB's own table without forced row security: the broker filters it in its own \
                 queries, the database does not restrict this role",
            );
            continue;
        }
        let order: Vec<Tenant> = if options.tenant_b.trim().is_empty() {
            found.iter().chain(&candidates).cloned().collect()
        } else {
            vec![(
                options.tenant_b.trim().to_string(),
                options.project_b.trim().to_string(),
            )]
        };
        let mut b = None;
        for tenant in order {
            if sees_own_rows(&mut connection, target, &tenant).await? {
                b = Some(tenant);
                break;
            }
        }
        let Some(b) = b else {
            report.skip(
                &target.name,
                "no tenant's rows are visible as that tenant: the table is empty, the role may \
                 not read it, or no tenant of it was found (name one with --tenant-b and --project-b)",
            );
            continue;
        };
        let a = candidates
            .iter()
            .map(|tenant| tenant.0.as_str())
            .find(|tenant| *tenant != b.0)
            .map(str::to_string)
            .unwrap_or_else(|| {
                if matches!(
                    target.tenant_type.as_str(),
                    "smallint" | "integer" | "bigint" | "numeric"
                ) {
                    "-1".to_string()
                } else {
                    uuid::Uuid::new_v4().to_string()
                }
            });
        let (reached, untried) =
            probe(&mut connection, target, &a, &b, options.blind_max_mb).await?;
        if !reached.is_empty() {
            let why = if !target.row_security {
                "Row security does not apply to this role on it: enable it, and force it when \
                 the role owns the table."
            } else {
                "A policy lets these statements through: compare them with app.current_tenant_id."
            };
            report.leaks.push(IsolationLeak {
                table: target.name.clone(),
                operations: reached.iter().map(|op| op.to_string()).collect(),
                why: why.to_string(),
            });
        }
        if untried.is_empty() {
            report.checked.push(target.name.clone());
        } else {
            report.skip(&target.name, format!("not tried: {}", untried.join(", ")));
        }
    }
    batch(&mut connection, "ROLLBACK").await?;
    let _ = connection.close().await;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::{WriteError, write_error};

    #[test]
    fn a_refused_write_is_read_for_what_it_reached() {
        let check = "new row violates row-level security policy for table \"t\"";
        assert_eq!(write_error("42501", check), WriteError::CheckRefused);
        assert_eq!(
            write_error("42501", "permission denied for table t"),
            WriteError::NoPrivilege
        );
        assert_eq!(write_error("23503", ""), WriteError::Referenced);
        assert_eq!(write_error("55P03", ""), WriteError::Other);
    }
}
