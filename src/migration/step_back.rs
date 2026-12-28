//! `udb upgrade step-back`: let an older broker start on a database a newer one
//! has migrated, without restoring a backup.
//!
//! A start compares its own schema with the last one recorded in the manifest
//! ledger. An older broker reads the newer schema's tables and columns as things
//! to drop and refuses (`blocked_schema_change`). When the newer schema only
//! ADDED things, nothing has to be dropped: recording the older schema as the
//! current one again is enough. The added tables and columns stay, with their
//! data, and the next start of the newer broker finds them.
//!
//! No table or row outside the ledger is touched. A newer schema that did more
//! than add is refused, because the older broker would misread or reject rows.

use crate::generation::CatalogManifest;
use crate::generation::manifest::{ManifestColumn, ManifestTable};
use crate::migration::diff::ChangeKind;
use crate::runtime::DataBrokerRuntime;
use std::collections::BTreeSet;

/// One recorded schema, newest first in [`StepBackReport::recorded`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct RecordedSchema {
    pub checksum: String,
    pub applied_at: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct StepBackReport {
    /// The schema a start is compared with now.
    pub current: String,
    /// The schema that becomes, or became, the current one.
    pub target: String,
    /// What the current schema has and the target does not. It stays.
    pub kept: Vec<String>,
    /// Why the step back is refused. Empty = it is safe.
    pub blockers: Vec<String>,
    pub applied: bool,
    pub recorded: Vec<RecordedSchema>,
}

fn find<'a>(manifest: &'a CatalogManifest, schema: &str, table: &str) -> Option<&'a ManifestTable> {
    manifest
        .tables
        .iter()
        .find(|t| t.schema == schema && t.table == table)
}

fn column<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestColumn> {
    table.columns.iter().find(|c| c.column_name == name)
}

/// Whether a writer that does not know the column can still insert a row.
fn fills_itself(column: &ManifestColumn) -> bool {
    !column.not_null
        || !column.default_value.trim().is_empty()
        || column.auto_increment
        || column.is_identity
        || column.generated
}

/// Whether the current row policies of one of UDB's own tables leave the older
/// broker what it could read and write: they are the built-in ones, and the table
/// does not newly force them on its owner.
fn own_policies_admit_the_older_broker(
    older: &CatalogManifest,
    current: &CatalogManifest,
    change: &crate::migration::diff::ChangeOperation,
) -> bool {
    let (Some(before), Some(now)) = (
        find(older, &change.schema, &change.table),
        find(current, &change.schema, &change.table),
    ) else {
        return false;
    };
    crate::migration::diff::built_in_table(now)
        .is_some_and(|built_in| built_in.rls_policies == now.rls_policies)
        && (before.force_rls || !now.force_rls)
}

/// `(kept, blockers)` for going back from `current` to `older`.
pub fn compare(older: &CatalogManifest, current: &CatalogManifest) -> (Vec<String>, Vec<String>) {
    let mut kept = Vec::new();
    let mut blockers = Vec::new();
    for change in crate::migration::plan::canonical_change_set(Some(older), current) {
        let name = [&change.schema, &change.table, &change.column]
            .into_iter()
            .filter(|part| !part.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join(".");
        let label = format!("{:?} {name}", change.kind);
        // A table the older broker does not know: it never reads or writes it.
        if !change.table.is_empty()
            && find(current, &change.schema, &change.table).is_some()
            && find(older, &change.schema, &change.table).is_none()
        {
            if change.kind == ChangeKind::CreateTable {
                kept.push(label);
            }
            continue;
        }
        let new_column = (!change.column.is_empty())
            .then(|| {
                let older_table = find(older, &change.schema, &change.table)?;
                let current_table = find(current, &change.schema, &change.table)?;
                column(older_table, &change.column)
                    .is_none()
                    .then(|| column(current_table, &change.column))
                    .flatten()
            })
            .flatten();
        match (&change.kind, new_column) {
            (ChangeKind::AddColumn, Some(added)) if fills_itself(added) => kept.push(label),
            (ChangeKind::AddColumn, _) => blockers.push(format!(
                "{label}: it is required and has no default, so the older broker could not insert a row"
            )),
            // A rename arrives with the new name; the older broker reads the old one.
            (ChangeKind::RenameColumn, _) => blockers.push(format!("{label}: the column was renamed")),
            // A default, check or reference on a column the older broker never writes.
            (_, Some(added)) if !added.not_null => kept.push(label),
            // UDB's own row policies: the older broker owns these tables, so only a
            // forced policy reaches it, and a release never narrows one it had.
            (ChangeKind::CreatePolicy | ChangeKind::DropPolicy | ChangeKind::EnableRls, _)
                if own_policies_admit_the_older_broker(older, current, &change) =>
            {
                kept.push(label)
            }
            // New indexes are judged below, by their columns.
            (
                ChangeKind::AddSchema
                | ChangeKind::CreateExtension
                | ChangeKind::CreateEnum
                | ChangeKind::CreateIndex
                | ChangeKind::HintWarning,
                _,
            ) => kept.push(label),
            _ => blockers.push(format!("{label}: more than an addition")),
        }
    }
    for table in &current.tables {
        let Some(older_table) = find(older, &table.schema, &table.table) else {
            continue;
        };
        for index in table.indexes.iter().filter(|index| index.unique) {
            let known = older_table
                .indexes
                .iter()
                .any(|old| old.unique && old.columns == index.columns);
            // NULLs never collide, and the older broker leaves a new column NULL.
            let stays_null = index.columns.iter().any(|name| {
                column(older_table, name).is_none()
                    && column(table, name).is_some_and(|c| !c.not_null)
            });
            if !known && !stays_null {
                blockers.push(format!(
                    "CreateIndex {}.{} ({}): a new unique index could refuse the older broker's rows",
                    table.schema,
                    table.table,
                    index.columns.join(", ")
                ));
            }
        }
    }
    let unique: BTreeSet<String> = blockers.into_iter().collect();
    (kept, unique.into_iter().collect())
}

/// Compare the last recorded schema with an earlier one (`to`, a checksum or
/// its first characters; default: the one before), and with `apply` make that
/// one current again when nothing blocks it.
pub async fn step_back(
    runtime: &DataBrokerRuntime,
    to: &str,
    apply: bool,
) -> Result<StepBackReport, String> {
    let recorded: Vec<RecordedSchema> = runtime
        .list_recorded_manifests(20)
        .await
        .map_err(|err| err.message().to_string())?
        .into_iter()
        .map(|(checksum, applied_at)| RecordedSchema {
            checksum,
            applied_at,
        })
        .collect();
    let Some(current) = recorded.first().cloned() else {
        return Err("no broker has recorded a schema in this database".to_string());
    };
    let wanted = to.trim().trim_start_matches("sha256:");
    let matches: Vec<&RecordedSchema> = recorded
        .iter()
        .skip(1)
        .filter(|entry| {
            wanted.is_empty()
                || entry
                    .checksum
                    .trim_start_matches("sha256:")
                    .starts_with(wanted)
        })
        .collect();
    let target = match (wanted.is_empty(), matches.as_slice()) {
        (_, []) => {
            return Err(if wanted.is_empty() {
                "only one schema is recorded, so there is nothing to step back to".to_string()
            } else {
                format!("no earlier recorded schema starts with '{wanted}'")
            });
        }
        (true, [previous, ..]) | (false, [previous]) => (*previous).clone(),
        (false, _) => {
            return Err(format!(
                "more than one recorded schema starts with '{wanted}'"
            ));
        }
    };
    let load = async |checksum: &str| -> Result<CatalogManifest, String> {
        runtime
            .load_manifest_by_checksum(checksum)
            .await
            .map_err(|err| err.message().to_string())?
            .ok_or_else(|| format!("the recorded schema {checksum} is gone"))
    };
    let older = load(&target.checksum).await?;
    let (kept, blockers) = compare(&older, &load(&current.checksum).await?);
    let applied = apply && blockers.is_empty();
    if applied {
        // Fails when a broker recorded another schema in the meantime.
        runtime
            .save_manifest_if_latest(&older, Some(&current.checksum))
            .await
            .map_err(|err| err.message().to_string())?;
    }
    Ok(StepBackReport {
        current: current.checksum,
        target: target.checksum,
        kept,
        blockers,
        applied,
        recorded,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::manifest::ManifestIndex;

    fn col(name: &str, not_null: bool, default_value: &str) -> ManifestColumn {
        ManifestColumn {
            column_name: name.to_string(),
            field_name: name.to_string(),
            sql_type: "TEXT".to_string(),
            not_null,
            default_value: default_value.to_string(),
            ..ManifestColumn::default()
        }
    }

    fn manifest(tables: Vec<(&str, Vec<ManifestColumn>, Vec<ManifestIndex>)>) -> CatalogManifest {
        CatalogManifest {
            // Equal checksums mean equal schemas, and nothing is compared then.
            checksum_sha256: format!("{tables:?}"),
            tables: tables
                .into_iter()
                .map(|(name, mut columns, indexes)| {
                    for (at, column) in columns.iter_mut().enumerate() {
                        column.field_number = at as i32 + 1;
                    }
                    ManifestTable {
                        schema: "udb_authn".to_string(),
                        table: name.to_string(),
                        checksum_sha256: format!("{name}{columns:?}{indexes:?}"),
                        columns,
                        indexes,
                        ..ManifestTable::default()
                    }
                })
                .collect(),
            ..CatalogManifest::default()
        }
    }

    fn unique(columns: &[&str]) -> Vec<ManifestIndex> {
        vec![ManifestIndex {
            name: format!("uq_{}", columns.join("_")),
            columns: columns.iter().map(|c| c.to_string()).collect(),
            unique: true,
            ..ManifestIndex::default()
        }]
    }

    #[test]
    fn a_schema_that_only_added_things_can_be_stepped_back_from() {
        let older = manifest(vec![("users", vec![col("id", true, "")], vec![])]);
        let current = manifest(vec![
            (
                "users",
                vec![
                    col("id", true, ""),
                    col("sms_at", false, ""),
                    col("enabled", true, "false"),
                ],
                unique(&["sms_at"]),
            ),
            ("devices", vec![col("id", true, "")], unique(&["id"])),
        ]);
        let (kept, blockers) = compare(&older, &current);
        assert!(blockers.is_empty(), "{blockers:?}");
        for part in ["users.sms_at", "users.enabled", "devices"] {
            assert!(kept.iter().any(|k| k.contains(part)), "{part}: {kept:?}");
        }
    }

    #[test]
    fn a_schema_that_did_more_than_add_is_refused() {
        let older = manifest(vec![(
            "users",
            vec![col("id", true, ""), col("name", false, "")],
            vec![],
        )]);
        let mut retyped = col("name", false, "");
        retyped.sql_type = "INTEGER".to_string();
        for (what, columns, indexes) in [
            (
                "a required column without a default",
                vec![
                    col("id", true, ""),
                    col("name", false, ""),
                    col("code", true, ""),
                ],
                vec![],
            ),
            ("a dropped column", vec![col("id", true, "")], vec![]),
            ("another type", vec![col("id", true, ""), retyped], vec![]),
            (
                "a column that became required",
                vec![col("id", true, ""), col("name", true, "")],
                vec![],
            ),
            (
                "a unique index on a known column",
                vec![col("id", true, ""), col("name", false, "")],
                unique(&["name"]),
            ),
        ] {
            let (_, blockers) = compare(&older, &manifest(vec![("users", columns, indexes)]));
            assert!(!blockers.is_empty(), "{what} must block the step back");
        }
    }
}
