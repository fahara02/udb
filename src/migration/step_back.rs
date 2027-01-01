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
    /// The release that recorded it; empty when a release before 0.6.33 did.
    pub first_broker_version: String,
    /// The release that last started on it; empty as above.
    pub broker_version: String,
}

/// Why no schema may be picked without `--to`, if so. The one before the current
/// belongs to the release before the running one only when the running one brought
/// the current one. Otherwise that release uses the current schema too, and going
/// back would pass it by.
fn no_default_target(recorded: &[RecordedSchema]) -> Option<String> {
    let current = recorded.first()?;
    let choices = recorded
        .iter()
        .skip(1)
        .map(|entry| {
            format!(
                "{} ({}, applied {})",
                entry.checksum,
                if entry.first_broker_version.is_empty() {
                    "release not recorded".to_string()
                } else {
                    format!("recorded by {}", entry.first_broker_version)
                },
                entry.applied_at
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    if current.first_broker_version.is_empty() {
        return Some(format!(
            "the ledger does not say which release recorded the current schema, so the release \
             you go back to may use it too, and then there is nothing to step back. If it uses an \
             earlier one, name that with --to: {choices}"
        ));
    }
    (current.first_broker_version != current.broker_version).then(|| {
        format!(
            "nothing to step back: release {} brought no schema of its own, it runs on the one \
             {} recorded. Start {} or a later release as it is. For an older one name its schema \
             with --to: {choices}",
            current.broker_version, current.first_broker_version, current.first_broker_version
        )
    })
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

/// What changing a database to another schema does to the broker that runs on the
/// recorded one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct OlderBrokerImpact {
    /// The release that last started on the recorded schema; empty when the ledger
    /// does not name it.
    pub older_version: String,
    /// Why `udb upgrade step-back` will refuse to go back, so only a restore of a
    /// backup can. Empty = a step back is enough.
    pub restore_only: Vec<String>,
}

impl OlderBrokerImpact {
    pub fn needs_restore(&self) -> bool {
        !self.restore_only.is_empty()
    }

    /// The warning before `step` (what is about to run).
    pub fn warning(&self, step: &str) -> String {
        let version = self.older_version.as_str();
        let broker = if version.is_empty() {
            "the broker that last started on this database (the ledger does not name its \
             release), with the protos it has,"
                .to_string()
        } else {
            format!("udb {version} with the protos it last started with")
        };
        let head = format!(
            "WARNING: {step} changes the database so that {broker} no longer starts on it."
        );
        if self.needs_restore() {
            format!(
                "{head} `udb upgrade step-back` cannot undo this, because of: {}. The only way \
                 back is to restore a database backup taken before this step, and what was \
                 written since is lost. Take one now (docs/backup.md).",
                self.restore_only.join("; ")
            )
        } else {
            let older = if version.is_empty() {
                String::new()
            } else {
                format!(" --older-version {version}")
            };
            format!(
                "{head} Way back without a restore: stop every newer broker, run `udb upgrade \
                 step-back{older} --yes`, then start the older one."
            )
        }
    }
}

/// The effect on a broker of release `older_version` of going from the recorded
/// schema to `target`, judged by the same comparison as a step back ([`compare`]).
/// `None` when the two are the same schema. `rederives_plans`: that release is
/// before 0.6.32 or unknown, and the change goes through a reviewed transition.
pub fn older_broker_impact(
    older_version: &str,
    recorded: &CatalogManifest,
    target: &CatalogManifest,
    rederives_plans: bool,
) -> Option<OlderBrokerImpact> {
    let (kept, mut restore_only) = compare(recorded, target);
    if kept.is_empty() && restore_only.is_empty() {
        return None;
    }
    if rederives_plans {
        restore_only.push(
            "a reviewed catalog transition, which a broker before 0.6.32 (or of an unrecorded \
             release) checks again at every start and may refuse"
                .to_string(),
        );
    }
    Some(OlderBrokerImpact {
        older_version: older_version.to_string(),
        restore_only,
    })
}

/// Compare the last recorded schema with an earlier one (`to`, a checksum or
/// its first characters; default: the one before, when the running release brought
/// the current one), and with `apply` make that
/// one current again when nothing blocks it. `rederives_plans`: the older broker is
/// before 0.6.32, or unknown.
pub async fn step_back(
    runtime: &DataBrokerRuntime,
    to: &str,
    apply: bool,
    rederives_plans: bool,
) -> Result<StepBackReport, String> {
    let recorded: Vec<RecordedSchema> = runtime
        .list_recorded_manifests(20)
        .await
        .map_err(|err| err.message().to_string())?
        .into_iter()
        .map(
            |(checksum, applied_at, first_broker_version, broker_version)| RecordedSchema {
                checksum,
                applied_at,
                first_broker_version,
                broker_version,
            },
        )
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
    if wanted.is_empty()
        && !matches.is_empty()
        && let Some(reason) = no_default_target(&recorded)
    {
        return Err(reason);
    }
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
    let (kept, mut blockers) = compare(&older, &load(&current.checksum).await?);
    if rederives_plans {
        blockers.extend(
            runtime
                .reviewed_transitions_since_schema(&target.checksum)
                .await
                .map_err(|err| err.message().to_string())?
                .into_iter()
                .map(|run| {
                    format!(
                        "reviewed catalog transition {run}: a broker before 0.6.32 checks its plan \
                         again at every start and may refuse it; if the older broker is 0.6.32 or \
                         newer, say so with --older-version"
                    )
                }),
        );
    }
    blockers.extend(
        runtime
            .catalogs_without_baseline()
            .await
            .map_err(|err| err.message().to_string())?
            .into_iter()
            .map(|catalog| {
                format!(
                    "{catalog}, which is gone: a broker before 0.6.33 does not start without \
                     it; restore that row of udb_catalog_versions from a backup"
                )
            }),
    );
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
    use crate::migration::diff::{ChangeSafety, diff_manifests};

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
    fn the_older_broker_warning_names_the_way_back() {
        let older = manifest(vec![("users", vec![col("id", true, "")], vec![])]);
        let added = manifest(vec![(
            "users",
            vec![col("id", true, ""), col("note", false, "")],
            vec![],
        )]);
        assert_eq!(older_broker_impact("0.6.33", &older, &older, false), None);
        let step = older_broker_impact("0.6.33", &older, &added, false).expect("an addition");
        assert!(!step.needs_restore());
        let text = step.warning("the transition");
        assert!(
            text.contains("udb 0.6.33") && text.contains("step-back --older-version 0.6.33"),
            "{text}"
        );
        let restore = older_broker_impact("0.6.33", &added, &older, false).expect("a removal");
        assert!(restore.needs_restore());
        assert!(
            restore
                .warning("the transition")
                .contains("restore a database backup")
        );
        // A release that checks stored plans again cannot be stepped back to.
        let old = older_broker_impact("0.6.31", &older, &added, true).expect("an addition");
        assert!(old.needs_restore());
    }

    #[test]
    fn no_schema_is_picked_for_a_release_that_brought_none() {
        let entry = |checksum: &str, first: &str, last: &str| RecordedSchema {
            checksum: checksum.to_string(),
            applied_at: "2026-12-28".to_string(),
            first_broker_version: first.to_string(),
            broker_version: last.to_string(),
        };
        let older = entry("aa", "", "");
        // The running release brought the current schema: the one before is meant.
        assert_eq!(
            no_default_target(&[entry("bb", "0.6.33", "0.6.33"), older.clone()]),
            None
        );
        let same = no_default_target(&[entry("bb", "0.6.33", "0.6.34"), older.clone()])
            .expect("0.6.34 runs on 0.6.33's schema");
        assert!(
            same.contains("nothing to step back") && same.contains("Start 0.6.33"),
            "{same}"
        );
        let unknown = no_default_target(&[entry("bb", "", "0.6.33"), older])
            .expect("who recorded it is unknown");
        assert!(unknown.contains("--to: aa"), "{unknown}");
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

    /// An upgrade that changes a policy of UDB's own table needs no approved plan; the
    /// same change on a project's table, or to anything but the built-in policy, does.
    #[test]
    fn only_a_built_in_policy_of_an_own_table_replaces_an_older_one_without_review() {
        let built_in = crate::runtime::native_catalog::native_manifest()
            .table("udb_authn", "users")
            .expect("own users table")
            .clone();
        // Equal checksums mean equal tables, and nothing is compared then.
        let one = |table: &ManifestTable| {
            let checksum = format!("{table:?}");
            CatalogManifest {
                checksum_sha256: checksum.clone(),
                tables: vec![ManifestTable {
                    checksum_sha256: checksum,
                    ..table.clone()
                }],
                ..CatalogManifest::default()
            }
        };
        let mut older = built_in.clone();
        assert!(built_in.enable_rls && !built_in.rls_policies.is_empty());
        older.rls_policies[0].using_expression = "tenant_id = 'older'".to_string();
        let drop_safety = |old: &ManifestTable, new: &ManifestTable| {
            let old = one(old);
            let new = one(new);
            let changes = diff_manifests(Some(&old), &new);
            let drops = changes
                .iter()
                .filter(|change| change.kind == ChangeKind::DropPolicy)
                .map(|change| change.safety.clone())
                .collect::<Vec<_>>();
            assert_eq!(drops.len(), 1, "{changes:?}");
            // A change that needs no review must not say that it does.
            for change in &changes {
                assert!(
                    change.safety != ChangeSafety::SafeAuto || change.blocked_reason.is_empty(),
                    "{change:?}"
                );
            }
            drops[0].clone()
        };
        assert_eq!(drop_safety(&older, &built_in), ChangeSafety::SafeAuto);
        // Also under another name, as when a release names its policies anew.
        let mut renamed = older.clone();
        renamed.rls_policies[0].name = "older_name".to_string();
        assert_eq!(drop_safety(&renamed, &built_in), ChangeSafety::SafeAuto);
        // Not the built-in policy.
        assert_eq!(drop_safety(&built_in, &older), ChangeSafety::RequiresReview);
        let enable_safety = |new: &ManifestTable| {
            let mut off = new.clone();
            off.enable_rls = false;
            let off = one(&off);
            let on = one(new);
            diff_manifests(Some(&off), &on)
                .into_iter()
                .find(|change| change.kind == ChangeKind::EnableRls)
                .expect("row security is enabled")
                .safety
        };
        assert_eq!(enable_safety(&built_in), ChangeSafety::SafeAuto);
        assert_eq!(enable_safety(&older), ChangeSafety::RequiresReview);
        // Dropped, not replaced.
        let mut without = built_in.clone();
        without.rls_policies.remove(0);
        assert_eq!(drop_safety(&older, &without), ChangeSafety::RequiresReview);
        // A project's table that borrows the name.
        let foreign = |table: &ManifestTable| ManifestTable {
            proto_package: "acme.v1".to_string(),
            ..table.clone()
        };
        assert_eq!(
            drop_safety(&foreign(&older), &foreign(&built_in)),
            ChangeSafety::RequiresReview
        );

        // The older broker owns the table and may run on the newer policies, unless they
        // are newly forced on the owner.
        let (kept, blockers) = compare(&one(&older), &one(&built_in));
        assert!(blockers.is_empty() && !kept.is_empty(), "{blockers:?}");
        let mut forced = built_in.clone();
        forced.force_rls = true;
        assert!(!compare(&one(&older), &one(&forced)).1.is_empty());
        assert!(
            !compare(&one(&foreign(&older)), &one(&foreign(&built_in)))
                .1
                .is_empty()
        );
    }
}
