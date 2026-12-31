//! `udb db backup-drill`: prove that a backup of a database can be restored.
//!
//! It dumps the source with `pg_dump`, restores the dump with `pg_restore` into a
//! database it creates for this run, and compares every table: row count and an
//! order-independent checksum of the rows. The source is read in one
//! `REPEATABLE READ READ ONLY` transaction whose snapshot `pg_dump` shares, so a
//! database that keeps changing still compares exactly. The source is never
//! written, an existing database is never restored into, and only what the run
//! itself created is removed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

use sqlx::{Connection, PgConnection};

use super::pg_target::PgTarget;

/// The comment on a database a drill created, for an operator who finds one left
/// behind by a killed process.
const DRILL_MARKER: &str = "udb backup drill, safe to drop";

/// Settings that decide how a row prints, the same on both sides.
const ROW_TEXT_SETTINGS: &str = "SET LOCAL search_path = pg_catalog; \
     SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY'; \
     SET LOCAL intervalstyle = 'postgres'; SET LOCAL extra_float_digits = 1; \
     SET LOCAL bytea_output = 'hex'; SET LOCAL lc_monetary = 'C'; \
     SET LOCAL statement_timeout = 0; SET LOCAL idle_in_transaction_session_timeout = 0; \
     SET LOCAL row_security = off";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupDrillOptions {
    /// The database to back up. Only read.
    pub source_dsn: String,
    /// A database on the server to restore on, as a role that may create databases.
    pub target_server_dsn: String,
    /// The database to create. Empty: a new name.
    pub database: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DrillStep {
    pub step: &'static str,
    pub seconds: f64,
}

/// Rows of one table: how many, and the sum of their hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSum {
    pub table: String,
    pub rows: i64,
    pub checksum: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TableCheck {
    pub table: String,
    /// `None`: the table is not on that side.
    pub source_rows: Option<i64>,
    pub restored_rows: Option<i64>,
    pub source_checksum: String,
    pub restored_checksum: String,
    pub matches: bool,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BackupDrillReport {
    /// Whether the backup restored and every table compared equal.
    pub ok: bool,
    pub drill_database: String,
    pub backup_bytes: u64,
    pub steps: Vec<DrillStep>,
    pub tables: Vec<TableCheck>,
    /// Tables that belong to an extension: the dump does not carry all their rows.
    pub skipped: Vec<String>,
    pub problems: Vec<String>,
}

impl BackupDrillReport {
    pub fn render_text(&self) -> String {
        let mut out = String::new();
        for step in &self.steps {
            out.push_str(&format!("{:<20} {:>9.2} s\n", step.step, step.seconds));
        }
        let differing = self.tables.iter().filter(|table| !table.matches).count();
        for table in self.tables.iter().filter(|table| !table.matches) {
            let rows = |rows: Option<i64>| rows.map_or_else(|| "-".to_string(), |r| r.to_string());
            out.push_str(&format!(
                "DIFFERS {}: {} row(s) in the source, {} restored\n",
                table.table,
                rows(table.source_rows),
                rows(table.restored_rows)
            ));
        }
        for table in &self.skipped {
            out.push_str(&format!(
                "not compared (belongs to an extension): {table}\n"
            ));
        }
        for problem in &self.problems {
            out.push_str(&format!("problem: {problem}\n"));
        }
        out.push_str(&format!(
            "backup drill {}: {} table(s) compared, {differing} differ, backup {} byte(s)",
            if self.ok { "PASSED" } else { "FAILED" },
            self.tables.len(),
            self.backup_bytes
        ));
        out
    }
}

/// Every table of either side, compared.
pub fn compare_tables(source: &[TableSum], restored: &[TableSum]) -> Vec<TableCheck> {
    let by_name = |sums: &'_ [TableSum]| -> BTreeMap<String, (i64, String)> {
        sums.iter()
            .map(|sum| (sum.table.clone(), (sum.rows, sum.checksum.clone())))
            .collect()
    };
    let source = by_name(source);
    let restored = by_name(restored);
    source
        .keys()
        .chain(restored.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|table| {
            let before = source.get(table);
            let after = restored.get(table);
            TableCheck {
                table: table.clone(),
                source_rows: before.map(|(rows, _)| *rows),
                restored_rows: after.map(|(rows, _)| *rows),
                source_checksum: before.map(|(_, sum)| sum.clone()).unwrap_or_default(),
                restored_checksum: after.map(|(_, sum)| sum.clone()).unwrap_or_default(),
                matches: before == after,
            }
        })
        .collect()
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

async fn connect(dsn: &str, what: &str) -> Result<PgConnection, String> {
    PgConnection::connect(dsn)
        .await
        .map_err(|err| format!("connect to the {what}: {err}"))
}

async fn batch(connection: &mut PgConnection, sql: &str) -> Result<(), String> {
    sqlx::raw_sql(sql)
        .execute(connection)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// Row count and checksum of every table, in the transaction `connection` holds.
/// Returns the sums and the tables that belong to an extension.
async fn table_sums(
    connection: &mut PgConnection,
    what: &str,
) -> Result<(Vec<TableSum>, Vec<String>), String> {
    let tables: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT n.nspname::text, c.relname::text, \
                EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                         WHERE d.classid = 'pg_catalog.pg_class'::regclass \
                           AND d.objid = c.oid AND d.deptype = 'e') \
           FROM pg_catalog.pg_class c \
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
          WHERE c.relkind = 'r' AND c.relpersistence <> 't' \
            AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' \
          ORDER BY 1, 2",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|err| format!("list the tables of the {what}: {err}"))?;
    let mut sums = Vec::new();
    let mut skipped = Vec::new();
    for (schema, table, extension) in tables {
        let name = format!("{schema}.{table}");
        if extension {
            skipped.push(name);
            continue;
        }
        let sql = format!(
            "SELECT count(*)::bigint, \
                    COALESCE(sum(('x' || substr(h, 1, 16))::bit(64)::bigint::numeric), 0)::text, \
                    COALESCE(sum(('x' || substr(h, 17, 16))::bit(64)::bigint::numeric), 0)::text \
               FROM (SELECT md5(udb_row::text) AS h FROM ONLY {}.{} AS udb_row) AS udb_rows",
            quoted(&schema),
            quoted(&table)
        );
        let (rows, high, low): (i64, String, String) = sqlx::query_as(&sql)
            .fetch_one(&mut *connection)
            .await
            .map_err(|err| {
                format!(
                    "read {name} of the {what}: {err}. The role must read every row: a \
                     superuser, or a role with BYPASSRLS and pg_read_all_data"
                )
            })?;
        sums.push(TableSum {
            table: name,
            rows,
            checksum: format!("{high}:{low}"),
        });
    }
    Ok((sums, skipped))
}

/// Run a PostgreSQL client program; the error carries what it printed.
async fn run_program(command: std::process::Command, program: &str) -> Result<(), String> {
    let output = tokio::process::Command::from(command)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|err| {
            format!(
                "run {program}: {err}. Install the PostgreSQL client tools of the server's version"
            )
        })?;
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "{program} failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    ))
}

/// What a run has created, so that it removes that and nothing else.
struct Created {
    database: bool,
    directory: PathBuf,
}

async fn exists(admin: &mut PgConnection, database: &str) -> Result<bool, String> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
        .bind(database)
        .fetch_one(admin)
        .await
        .map_err(|err| format!("look up the database {database}: {err}"))
}

fn timed(report: &mut BackupDrillReport, step: &'static str, started: Instant) {
    report.steps.push(DrillStep {
        step,
        seconds: started.elapsed().as_secs_f64(),
    });
}

fn private_directory(path: &Path) -> Result<(), String> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .map_err(|err| format!("create the directory {}: {err}", path.display()))
}

async fn drill(
    options: &BackupDrillOptions,
    report: &mut BackupDrillReport,
    created: &mut Created,
) -> Result<(), String> {
    let source = PgTarget::parse(&options.source_dsn)?;
    let server = PgTarget::parse(&options.target_server_dsn)?;
    let name = report.drill_database.clone();
    let mut admin = connect(&options.target_server_dsn, "target server").await?;
    if exists(&mut admin, &name).await? {
        return Err(format!(
            "the database {name} already exists on the target server and is not touched. Name \
             another one with --database, or leave --database out"
        ));
    }

    // One snapshot for the dump and for the sums it is compared with.
    let started = Instant::now();
    let mut reader = connect(&options.source_dsn, "source").await?;
    batch(
        &mut reader,
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
    )
    .await?;
    batch(&mut reader, ROW_TEXT_SETTINGS).await?;
    let (database, snapshot): (String, String) =
        sqlx::query_as("SELECT current_database()::text, pg_export_snapshot()")
            .fetch_one(&mut reader)
            .await
            .map_err(|err| format!("take a snapshot of the source: {err}"))?;
    private_directory(&created.directory)?;
    let file = created.directory.join("backup.dump");
    let mut dump = source.command("pg_dump");
    dump.args(["--format", "custom", "--dbname", &database])
        .arg(format!("--snapshot={snapshot}"))
        .arg("--file")
        .arg(&file);
    run_program(dump, "pg_dump").await?;
    report.backup_bytes = std::fs::metadata(&file).map(|meta| meta.len()).unwrap_or(0);
    timed(report, "backup", started);

    let started = Instant::now();
    let (before, skipped) = table_sums(&mut reader, "source").await?;
    report.skipped = skipped;
    batch(&mut reader, "ROLLBACK").await?;
    let _ = reader.close().await;
    timed(report, "checksum source", started);

    let started = Instant::now();
    created.database = true;
    if let Err(err) = batch(
        &mut admin,
        &format!("CREATE DATABASE {} TEMPLATE template0", quoted(&name)),
    )
    .await
    {
        created.database = false;
        return Err(format!("create the database {name}: {err}"));
    }
    batch(
        &mut admin,
        &format!("COMMENT ON DATABASE {} IS '{DRILL_MARKER}'", quoted(&name)),
    )
    .await?;
    let mut restore = server.command("pg_restore");
    restore
        .args([
            "--no-owner",
            "--no-privileges",
            "--exit-on-error",
            "--dbname",
            &name,
        ])
        .arg(&file);
    run_program(restore, "pg_restore").await?;
    timed(report, "restore", started);

    let started = Instant::now();
    let mut restored = connect(
        &PgTarget::dsn_for(&options.target_server_dsn, &name),
        "restored database",
    )
    .await?;
    batch(
        &mut restored,
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
    )
    .await?;
    batch(&mut restored, ROW_TEXT_SETTINGS).await?;
    let (after, _) = table_sums(&mut restored, "restored database").await?;
    batch(&mut restored, "ROLLBACK").await?;
    let _ = restored.close().await;
    timed(report, "checksum restored", started);
    report.tables = compare_tables(&before, &after);
    Ok(())
}

/// Back up, restore, compare and clean up. Every failure is in the report.
pub async fn backup_drill(options: &BackupDrillOptions) -> BackupDrillReport {
    let run = uuid::Uuid::new_v4().simple().to_string();
    let database = match options.database.trim() {
        "" => format!("udb_drill_{}", &run[..12]),
        name => name.to_string(),
    };
    let mut report = BackupDrillReport {
        drill_database: database,
        ..BackupDrillReport::default()
    };
    let mut created = Created {
        database: false,
        directory: std::env::temp_dir().join(format!("udb-drill-{run}")),
    };
    let outcome = {
        let work = drill(options, &mut report, &mut created);
        tokio::select! {
            outcome = work => outcome,
            _ = tokio::signal::ctrl_c() => Err("interrupted".to_string()),
        }
    };
    if let Err(problem) = outcome {
        report.problems.push(problem);
    }

    let started = Instant::now();
    if created.database {
        let name = quoted(&report.drill_database);
        let dropped = async {
            let mut admin = connect(&options.target_server_dsn, "target server").await?;
            batch(
                &mut admin,
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
            )
            .await
        }
        .await;
        if let Err(err) = dropped {
            report
                .problems
                .push(format!("drop the database {name} by hand: {err}"));
        }
    }
    if created.directory.exists()
        && let Err(err) = std::fs::remove_dir_all(&created.directory)
    {
        report.problems.push(format!(
            "remove the backup in {} by hand: {err}",
            created.directory.display()
        ));
    }
    timed(&mut report, "clean up", started);
    report.ok = report.problems.is_empty() && report.tables.iter().all(|table| table.matches);
    report
}
