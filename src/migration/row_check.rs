//! Do the rows a database already holds allow a schema change?
//!
//! A foreign key, a required column, a unique rule, a check or a type change can be valid in
//! the protos and still fail on existing rows. PostgreSQL finds that out in the middle of an
//! apply, after other files were committed. This looks first, and changes nothing.
//!
//! A finding is only a [`RowProblem`] when PostgreSQL would refuse the change. What could not
//! be decided is a note, never a refusal. Values are never read into a message.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Connection, PgConnection, Row};

use super::diff::{ChangeKind, ChangeOperation, check_name};
use crate::generation::manifest::canonical_column_default;
use crate::generation::sql::{
    derive_fk_name, derive_index_name, is_partitioned, needs_backfill, qi,
};
use crate::generation::{CatalogManifest, ManifestColumn, ManifestTable};
use crate::runtime::system_scope;

/// Rows that make one part of the change fail.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RowProblem {
    pub table: String,
    pub rule: String,
    pub rows: i64,
}

impl std::fmt::Display for RowProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {} row(s) break {}",
            self.table, self.rows, self.rule
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct RowCheckReport {
    pub checked: usize,
    pub problems: Vec<RowProblem>,
    /// What could not be decided, and why.
    pub notes: Vec<String>,
}

impl RowCheckReport {
    /// The refusal text, or `None` when the rows allow the change.
    pub fn refusal(&self) -> Option<String> {
        (!self.problems.is_empty()).then(|| {
            format!(
                "existing rows do not allow this schema change, and nothing was changed: {}. \
                 Correct those rows, then run the same change again.",
                self.problems
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        })
    }
}

/// One count to take: how many rows break `rule`.
struct Probe {
    rule: String,
    sql: String,
    /// A second table whose rows the count reads.
    parent: Option<String>,
}

/// What the database holds now, read once.
struct Live {
    /// `schema.table` to its columns and their types.
    columns: BTreeMap<(String, String), BTreeMap<String, String>>,
    /// Constraint names by table.
    constraints: BTreeSet<(String, String, String)>,
    /// Partition key columns of partitioned tables.
    partition_keys: BTreeMap<(String, String), BTreeSet<String>>,
}

impl Live {
    async fn read(connection: &mut PgConnection) -> Result<Self, sqlx::Error> {
        let mut live = Self {
            columns: BTreeMap::new(),
            constraints: BTreeSet::new(),
            partition_keys: BTreeMap::new(),
        };
        for row in sqlx::query(
            "SELECT n.nspname::text, c.relname::text, a.attname::text, \
                    format_type(a.atttypid, a.atttypmod), \
                    COALESCE(a.attnum = ANY(p.partattrs::int2[]), FALSE) \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
             LEFT JOIN pg_partitioned_table p ON p.partrelid = c.oid \
             WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema')",
        )
        .fetch_all(&mut *connection)
        .await?
        {
            let key = (row.try_get(0)?, row.try_get(1)?);
            let column: String = row.try_get(2)?;
            if row.try_get(4)? {
                live.partition_keys
                    .entry(key.clone())
                    .or_default()
                    .insert(column.clone());
            }
            live.columns
                .entry(key)
                .or_default()
                .insert(column, row.try_get(3)?);
        }
        for row in sqlx::query(
            "SELECT n.nspname::text, c.relname::text, k.conname::text FROM pg_constraint k \
             JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace",
        )
        .fetch_all(&mut *connection)
        .await?
        {
            live.constraints
                .insert((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?));
        }
        Ok(live)
    }

    fn table(&self, schema: &str, table: &str) -> Option<&BTreeMap<String, String>> {
        self.columns.get(&(schema.to_string(), table.to_string()))
    }
}

/// The table's rows as they will be once the change has added, renamed and filled columns.
fn future_rows(table: &ManifestTable, live: &BTreeMap<String, String>) -> String {
    let missing = |column: &&ManifestColumn| !live.contains_key(&column.column_name);
    let mut added = Vec::new();
    for column in table.columns.iter().filter(missing) {
        let previous = column.previous_column_name.trim();
        let value = if live.contains_key(previous) {
            qi(previous)
        } else if column.default_value.trim().is_empty() {
            format!("NULL::{}", column.sql_type)
        } else {
            format!(
                "({})::{}",
                canonical_column_default(&column.sql_type, &column.default_value),
                column.sql_type
            )
        };
        if !needs_backfill(column) || live.contains_key(previous) {
            added.push(format!("{value} AS {}", qi(&column.column_name)));
        }
    }
    let relation = format!("{}.{}", qi(&table.schema), qi(&table.table));
    let mut rows = if added.is_empty() {
        relation
    } else {
        format!(
            "(SELECT held.*, {} FROM {relation} held) held",
            added.join(", ")
        )
    };
    // Backfills run one after another, each seeing the columns before it.
    for column in table.columns.iter().filter(missing).filter(|column| {
        needs_backfill(column) && !live.contains_key(column.previous_column_name.trim())
    }) {
        rows = format!(
            "(SELECT held.*, ({}) AS {} FROM {rows}) held",
            column.backfill_sql,
            qi(&column.column_name)
        );
    }
    rows
}

fn count_where(rows: &str, condition: &str) -> String {
    format!("SELECT count(*) FROM {rows} WHERE {condition}")
}

fn duplicates(rows: &str, columns: &[String], filter: &str) -> String {
    let list = columns.iter().map(|c| qi(c)).collect::<Vec<_>>().join(", ");
    let mut conditions = columns
        .iter()
        .map(|column| format!("{} IS NOT NULL", qi(column)))
        .collect::<Vec<_>>();
    if !filter.trim().is_empty() {
        conditions.push(format!("({filter})"));
    }
    format!(
        "SELECT COALESCE(sum(same), 0)::bigint FROM (SELECT count(*) AS same FROM {rows} \
         WHERE {} GROUP BY {list} HAVING count(*) > 1) repeated",
        conditions.join(" AND ")
    )
}

/// Every foreign key the database lacks, whether the protos are new or it was lost.
fn foreign_key_probes(
    manifest: &CatalogManifest,
    table: &ManifestTable,
    live: &Live,
) -> Vec<Probe> {
    let Some(columns) = live.table(&table.schema, &table.table) else {
        return Vec::new();
    };
    let mut probes = Vec::new();
    for key in &table.foreign_keys {
        let name = derive_fk_name(&table.table, key);
        let at = (table.schema.clone(), table.table.clone(), name.clone());
        let parent = (key.ref_schema.clone(), key.ref_table.clone());
        // Not added at all, or added without looking at the rows.
        let skipped = live
            .partition_keys
            .get(&parent)
            .is_some_and(|keys| keys.iter().any(|k| !key.ref_columns.contains(k)))
            || manifest
                .table(&key.ref_schema, &key.ref_table)
                .is_some_and(|parent| {
                    is_partitioned(parent) && !key.ref_columns.contains(&parent.partition_column)
                });
        if live.constraints.contains(&at)
            || skipped
            || key.not_valid && !is_partitioned(table)
            || key.columns.len() != key.ref_columns.len()
        {
            continue;
        }
        let rows = future_rows(table, columns);
        let filled = key
            .columns
            .iter()
            .map(|column| format!("child.{} IS NOT NULL", qi(column)))
            .collect::<Vec<_>>()
            .join(" AND ");
        let has_parent = live
            .table(&key.ref_schema, &key.ref_table)
            .filter(|parent| key.ref_columns.iter().all(|c| parent.contains_key(c)));
        // A parent table that is still to be created has no rows.
        let orphan = has_parent.map_or(String::new(), |_| {
            let same = key
                .columns
                .iter()
                .zip(&key.ref_columns)
                .map(|(from, to)| format!("parent.{} = child.{}", qi(to), qi(from)))
                .collect::<Vec<_>>()
                .join(" AND ");
            format!(
                " AND NOT EXISTS (SELECT 1 FROM {}.{} parent WHERE {same})",
                qi(&key.ref_schema),
                qi(&key.ref_table)
            )
        });
        probes.push(Probe {
            rule: format!(
                "foreign key {name} ({} -> {}.{}): the row it points to is missing",
                key.columns.join(", "),
                key.ref_schema,
                key.ref_table
            ),
            sql: format!(
                "SELECT count(*) FROM (SELECT * FROM {rows}) child WHERE {filled}{orphan}"
            ),
            parent: has_parent.map(|_| format!("{}.{}", qi(&key.ref_schema), qi(&key.ref_table))),
        });
    }
    probes
}

fn change_probe(
    change: &ChangeOperation,
    table: &ManifestTable,
    live: &BTreeMap<String, String>,
) -> Option<Probe> {
    let column = table
        .columns
        .iter()
        .find(|column| column.column_name == change.column);
    let rows = future_rows(table, live);
    match change.kind {
        ChangeKind::AddColumn | ChangeKind::SetNotNull => {
            let column = column?;
            let filled_by_change = change.kind == ChangeKind::SetNotNull
                && !(column.default_value.trim().is_empty()
                    && column.backfill_sql.trim().is_empty());
            if !column.not_null || column.generated || column.is_identity || filled_by_change {
                return None;
            }
            Some(Probe {
                rule: format!(
                    "required column {}: it would be empty; declare `default_value` or `backfill_sql`",
                    column.column_name
                ),
                sql: count_where(&rows, &format!("{} IS NULL", qi(&column.column_name))),
                parent: None,
            })
        }
        ChangeKind::AddUnique if !is_partitioned(table) => Some(Probe {
            rule: format!("unique column {}: its value is repeated", change.column),
            sql: duplicates(&rows, std::slice::from_ref(&column?.column_name), ""),
            parent: None,
        }),
        ChangeKind::CreateIndex if !is_partitioned(table) => {
            let index = table
                .indexes
                .iter()
                .find(|index| derive_index_name(table, index) == change.object_name)?;
            let plain = index.columns.iter().all(|name| {
                table
                    .columns
                    .iter()
                    .any(|column| column.column_name == *name)
            });
            (index.unique && plain && !index.columns.is_empty()).then(|| Probe {
                rule: format!(
                    "unique index {} ({}): the same values are repeated",
                    change.object_name,
                    index.columns.join(", ")
                ),
                sql: duplicates(&rows, &index.columns, &index.where_clause),
                parent: None,
            })
        }
        ChangeKind::AddCheck => {
            let check = table
                .checks
                .iter()
                .find(|check| check_name(check) == change.object_name)?;
            Some(Probe {
                rule: format!("check {}", change.object_name),
                sql: count_where(&rows, &format!("NOT ({})", check.expression)),
                parent: None,
            })
        }
        // An assignment to a shorter text type fails, where an explicit cast would cut the value.
        ChangeKind::ChangeColumnType => {
            let column = column?;
            let from = live.get(&column.column_name)?.to_ascii_lowercase();
            let limit = text_limit(&column.sql_type)?;
            let is_text = from == "text" || from.starts_with("character varying");
            (is_text && column.using_expression.trim().is_empty()).then(|| Probe {
                rule: format!(
                    "type {} of column {}: the text is longer",
                    column.sql_type, column.column_name
                ),
                // Trailing spaces over the limit are cut without an error.
                sql: count_where(
                    &format!("{}.{}", qi(&table.schema), qi(&table.table)),
                    &format!(
                        "char_length(rtrim({}, ' ')) > {limit}",
                        qi(&column.column_name)
                    ),
                ),
                parent: None,
            })
        }
        _ => None,
    }
}

/// `n` of `VARCHAR(n)` or `CHARACTER VARYING(n)`.
fn text_limit(sql_type: &str) -> Option<u32> {
    let lower = sql_type.trim().to_ascii_lowercase();
    let rest = lower
        .strip_prefix("character varying")
        .or_else(|| lower.strip_prefix("varchar"))?;
    rest.trim()
        .strip_prefix('(')?
        .strip_suffix(')')?
        .trim()
        .parse()
        .ok()
}

/// Take the count again for a role that row-level security filters: only when the
/// policies of every table it reads show such a role all rows. `Err` says why not.
async fn count_through_policies(
    connection: &mut PgConnection,
    relation: &str,
    probe: &Probe,
) -> Result<i64, String> {
    let hidden = |_| "row-level security hides rows of it from this role".to_string();
    for setting in [
        "SET LOCAL row_security = on",
        "SET LOCAL app.platform_admin = 'true'",
    ] {
        sqlx::query(setting)
            .execute(&mut *connection)
            .await
            .map_err(|_| "the check could not set up its transaction".to_string())?;
    }
    for table in std::iter::once(relation).chain(probe.parent.as_deref()) {
        system_scope::ensure_rows_visible(
            &mut *connection,
            table,
            system_scope::Access::Read,
            &[system_scope::PLATFORM_ADMIN_SETTING],
        )
        .await
        .map_err(hidden)?;
    }
    sqlx::query_scalar::<_, i64>(&probe.sql)
        .fetch_one(&mut *connection)
        .await
        .map_err(|err| {
            let code = err
                .as_database_error()
                .and_then(|err| err.code().map(|code| code.to_string()));
            format!("SQLSTATE {}", code.unwrap_or_default())
        })
}

/// When a table's own SQL (`sql_artifacts`) runs, seen from the new rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnSql {
    /// A start runs it first: it may correct the rows, so a broken rule is only a note.
    MayRunFirst,
    /// A reviewed change adds the rules first: nothing corrects the rows in time.
    RunsAfterRules,
}

/// Look at the rows `changes` would meet. Read only; an error means the check itself could
/// not run, not that the rows are wrong.
pub async fn check_existing_rows(
    connection: &mut PgConnection,
    manifest: &CatalogManifest,
    changes: &[ChangeOperation],
    own_sql: OwnSql,
) -> Result<RowCheckReport, sqlx::Error> {
    let mut tx = connection.begin().await?;
    // With row security on, a policy would hide rows; off makes that an error, so a note.
    for setting in ["SET TRANSACTION READ ONLY", "SET LOCAL row_security = off"] {
        sqlx::query(setting).execute(&mut *tx).await?;
    }
    let live = Live::read(&mut tx).await?;
    let mut report = RowCheckReport::default();
    for table in &manifest.tables {
        let Some(columns) = live.table(&table.schema, &table.table) else {
            continue;
        };
        let mut probes = foreign_key_probes(manifest, table, &live);
        probes.extend(
            changes
                .iter()
                .filter(|change| change.schema == table.schema && change.table == table.table)
                .filter_map(|change| change_probe(change, table, columns)),
        );
        for probe in probes {
            let name = format!("{}.{}", table.schema, table.table);
            let mut attempt = tx.begin().await?;
            let counted = sqlx::query_scalar::<_, i64>(&probe.sql)
                .fetch_one(&mut *attempt)
                .await;
            attempt.rollback().await?;
            // 42501: a policy filters this role.
            let filtered = matches!(&counted, Err(sqlx::Error::Database(err))
                if err.code().as_deref() == Some("42501"));
            let counted = if filtered {
                let relation = format!("{}.{}", qi(&table.schema), qi(&table.table));
                let mut attempt = tx.begin().await?;
                let again = count_through_policies(&mut attempt, &relation, &probe).await;
                attempt.rollback().await?;
                match again {
                    Ok(rows) => Ok(rows),
                    Err(why) => {
                        report
                            .notes
                            .push(format!("{name}: {} was not checked ({why})", probe.rule));
                        continue;
                    }
                }
            } else {
                counted
            };
            match counted {
                Ok(0) => report.checked += 1,
                // The project's own SQL may correct rows before the rule is added.
                Ok(rows) if own_sql == OwnSql::MayRunFirst && !table.sql_artifacts.is_empty() => report.notes.push(format!(
                    "{name}: {rows} row(s) now break {}; the table's own SQL artifacts may correct them",
                    probe.rule
                )),
                Ok(rows) => {
                    report.checked += 1;
                    report.problems.push(RowProblem {
                        table: name,
                        rule: probe.rule,
                        rows,
                    });
                }
                // The message of a database error can quote a value: its code is enough.
                Err(sqlx::Error::Database(err)) => report.notes.push(format!(
                    "{name}: {} was not checked (SQLSTATE {})",
                    probe.rule,
                    err.code().unwrap_or_default()
                )),
                Err(err) => return Err(err),
            }
        }
    }
    tx.rollback().await?;
    Ok(report)
}
