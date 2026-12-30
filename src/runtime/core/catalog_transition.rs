//! Immutable candidate planning and native evidence for explicitly reviewed catalogs.
//! Ordinary backward compatibility never consumes this authority implicitly.
use super::catalog_admin::*;
use super::*;
use crate::migration::diff::{ChangeKind, ChangeOperation, ChangeSafety};
use crate::runtime::system::SystemCatalogConfig;

/// Reviewed catalog transitions, one per migration run they reviewed; a run
/// it names cannot be deleted (the cleanup service keeps such runs).
pub(crate) const TRANSITIONS_TABLE: &str = "udb_catalog_reviewed_transitions";
const TARGET_REBINDS_TABLE: &str = "udb_catalog_reviewed_target_rebinds";
const MAX_TRANSACTIONAL_ARTIFACT_BYTES: usize = 1024 * 1024;

#[derive(Debug, PartialEq)]
struct ReviewedIndexShape {
    valid: bool,
    ready: bool,
    live: bool,
    unique_index: bool,
    immediate: bool,
    method: String,
    key_width: i32,
    total_width: i32,
    keys: Vec<String>,
    include_columns: Vec<String>,
    predicate: String,
    /// Key positions that hold an expression, and PostgreSQL's own text of them.
    expression_positions: Vec<i32>,
    expressions: String,
    key_options: String,
    operator_classes: String,
    collations: String,
    parameters: Vec<String>,
    nulls_not_distinct: bool,
}

impl ReviewedIndexShape {
    fn matches_ordinary_constraint(&self, expected: &Self) -> bool {
        // Column UNIQUE/PRIMARY KEY annotations do not bind index storage
        // tuning. Preserve every enforcement/key semantic while allowing
        // fillfactor/deduplication choices on an otherwise equivalent index.
        self.valid == expected.valid
            && self.ready == expected.ready
            && self.live == expected.live
            && self.unique_index == expected.unique_index
            && self.immediate == expected.immediate
            && self.method == expected.method
            && self.key_width == expected.key_width
            && self.total_width == expected.total_width
            && self.keys == expected.keys
            && self.include_columns == expected.include_columns
            && self.predicate == expected.predicate
            && self.expression_positions == expected.expression_positions
            && self.expressions == expected.expressions
            && self.key_options == expected.key_options
            && self.operator_classes == expected.operator_classes
            && self.collations == expected.collations
            && self.nulls_not_distinct == expected.nulls_not_distinct
    }
}

impl<'row> sqlx::FromRow<'row, sqlx::postgres::PgRow> for ReviewedIndexShape {
    fn from_row(row: &'row sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row;
        Ok(Self {
            valid: row.try_get("valid")?,
            ready: row.try_get("ready")?,
            live: row.try_get("live")?,
            unique_index: row.try_get("unique_index")?,
            immediate: row.try_get("immediate")?,
            method: row.try_get("method")?,
            key_width: row.try_get("key_width")?,
            total_width: row.try_get("total_width")?,
            keys: row.try_get("keys")?,
            include_columns: row.try_get("include_columns")?,
            predicate: row.try_get("predicate")?,
            expression_positions: row.try_get("expression_positions")?,
            // A restored index can print the same expression differently.
            expressions: crate::generation::manifest::canonical_check_expression(
                row.try_get("expressions")?,
            ),
            key_options: row.try_get("key_options")?,
            operator_classes: row.try_get("operator_classes")?,
            collations: row.try_get("collations")?,
            parameters: row.try_get("parameters")?,
            nulls_not_distinct: row.try_get("nulls_not_distinct")?,
        })
    }
}

/// Callers must supply the authenticated tenant and canonical verified subject.
/// The target is immutable before staging; its outer integrity is distinct from
/// the manifest's inner semantic checksum and the catalog's raw request selector.
#[derive(Debug, Clone)]
pub struct ReviewedCatalogPlanRequest {
    pub tenant_id: String,
    pub candidate_manifest_json: Vec<u8>,
    pub expected_active_catalog_id: String,
    pub expected_active_manifest_integrity_sha256: String,
    pub idempotency_key: String,
    pub actor: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct ReviewedCatalogPlan {
    tenant_id: String,
    project_id: String,
    expected_active_catalog_id: Uuid,
    expected_active_catalog_version: String,
    expected_active_manifest_integrity_sha256: String,
    target_manifest_integrity_sha256: String,
    target_schema_checksum_sha256: String,
    target_manifest: CatalogManifest,
    changes: Vec<ChangeOperation>,
    artifacts: Vec<GeneratedArtifact>,
    operations_hash: String,
    reviewed_operation_fingerprints: Vec<String>,
    target_instance: String,
    target_provenance_sha256: String,
    planned_by: String,
    request_fingerprint: String,
}

fn relation() -> String {
    let config = SystemCatalogConfig::default();
    format!(
        "{}.{}",
        qi_runtime(&config.cdc.system_schema),
        qi_runtime(TRANSITIONS_TABLE)
    )
}

fn rebind_relation() -> String {
    let config = SystemCatalogConfig::default();
    format!(
        "{}.{}",
        qi_runtime(&config.cdc.system_schema),
        qi_runtime(TARGET_REBINDS_TABLE)
    )
}

/// The refusal for a completed transition whose routed target no longer matches, naming the
/// command that proves a copied or different database and moves the transition to it.
fn target_moved(id: Uuid, what: &str) -> tonic::Status {
    refusal(
        "reviewed_target_authority_changed",
        format!(
            "{what}: the transition is bound to the database's UDB identity \
             (udb_system.udb_database_identity) and its routing, and this database answers \
             with another identity or the routing changed. A recreated container or a restore \
             of the same data keeps the identity and passes; a copy made before the identity \
             existed, or a different database, does not. If this database holds the \
             transition's data, prove it and move the transition to it with `udb catalog \
             rebind-target --run {id} --actor <who> --reason <why>`"
        ),
    )
}

/// The `reason` recorded when a binding an earlier release made to the server's address is
/// moved to the database identity.
const IDENTITY_UPGRADE_REASON: &str =
    "identity upgrade: bind to the database identity instead of the server address";

fn refusal(code: &'static str, message: impl Into<String>) -> tonic::Status {
    catalog_admin_schema_status("reviewed_catalog_transition", code, message)
}

pub(super) fn require_reviewed_identity(tenant: &str, actor: &str) -> Result<(), tonic::Status> {
    if tenant.trim().is_empty() || actor.trim().is_empty() {
        return Err(refusal(
            "reviewed_verified_identity_required",
            "reviewed transitions require an authenticated tenant and canonical verified subject",
        ));
    }
    Ok(())
}

fn change_hash(changes: &[ChangeOperation]) -> String {
    let mut hash = Sha256::new();
    for change in changes {
        hash.update(change.fingerprint.as_bytes());
        hash.update(b"\0");
    }
    format!("sha256:{:x}", hash.finalize())
}

fn plan_integrity(plan: &ReviewedCatalogPlan) -> Result<String, tonic::Status> {
    let raw = serde_json::to_vec(plan)
        .map_err(|err| catalog_admin_internal_status("reviewed_plan_encode", err.to_string()))?;
    Ok(catalog_request_fingerprint(&[
        b"REVIEWED_CATALOG_PLAN_V1",
        &raw,
    ]))
}

fn validate_candidate(project: &str, manifest: &CatalogManifest) -> Result<String, tonic::Status> {
    let expected = crate::generation::manifest::catalog_checksum_sha256(manifest)
        .map_err(|err| refusal("reviewed_target_invalid", err.to_string()))?;
    let lint = crate::generation::lint_catalog(manifest);
    if manifest.checksum_sha256.trim() != expected
        || !manifest.validation_errors.is_empty()
        || lint
            .items
            .iter()
            .any(|item| matches!(item.severity, crate::generation::LintSeverity::Error))
    {
        return Err(refusal(
            "reviewed_target_invalid",
            "candidate failed canonical checksum or catalog validation",
        ));
    }
    catalog_manifest_integrity_sha256("reviewed_catalog_transition", project, manifest)
}

fn foreign_key_action(action: &str) -> Result<&'static str, tonic::Status> {
    match action.trim().to_ascii_uppercase().as_str() {
        "" | "NO ACTION" => Ok("a"),
        "RESTRICT" => Ok("r"),
        "CASCADE" => Ok("c"),
        "SET NULL" => Ok("n"),
        "SET DEFAULT" => Ok("d"),
        _ => Err(refusal(
            "reviewed_foreign_key_action_unsupported",
            "foreign key action lacks exact native reviewed proof",
        )),
    }
}

/// Why a reviewed transition refuses a table-security change: it names every
/// changed security field with its old and new value, and the path that does
/// apply it. Only `retention_class` (catalog compliance metadata, no DDL) is
/// recorded by a reviewed transition; the other fields (isolation, encryption,
/// audit, PII, residency) have no native applied proof, so recording them here
/// would claim enforcement that never ran.
fn security_change_refusal(
    schema: &str,
    table: &str,
    old: &crate::generation::manifest::ManifestTableSecurity,
    new: &crate::generation::manifest::ManifestTableSecurity,
) -> String {
    let to_map =
        |security: &crate::generation::manifest::ManifestTableSecurity| match serde_json::to_value(
            security,
        ) {
            Ok(serde_json::Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        };
    let (old, new) = (to_map(old), to_map(new));
    let mut changed: Vec<String> = new
        .iter()
        .filter(|(key, value)| old.get(*key) != Some(*value))
        .map(|(key, value)| {
            format!(
                "{key} {} -> {value}",
                old.get(key).cloned().unwrap_or(serde_json::Value::Null)
            )
        })
        .collect();
    changed.extend(
        old.iter()
            .filter(|(key, _)| !new.contains_key(*key))
            .map(|(key, value)| format!("{key} {value} -> (unset)")),
    );
    format!(
        "only retention changes are applied in a reviewed catalog transition; table \
         {schema}.{table} also changes {}. Those need the startup migration path (deploy the \
         protos with an approved plan from `udb plan --emit-approval-plan <path>`), or revert \
         them in the candidate and transition the retention change alone",
        changed.join(", ")
    )
}

/// A bare SQL identifier: a letter or underscore, then letters, digits or
/// underscores. Nothing that could close or extend the DDL it is written into.
fn is_sql_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    value.len() <= 63
        && matches!(chars.next(), Some(first) if first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

/// `name` or `schema.name`, each part a bare SQL identifier.
/// Whether an index key is one complete SQL expression, such as
/// `(attributes->>'kind')` or `lower(email)`. It is written into the DDL as given, so
/// it may not close the key list, add a key or start another statement.
fn is_index_expression(value: &str) -> bool {
    let (mut depth, mut in_literal, mut in_name, mut calls) = (0_i32, false, false, false);
    let mut previous = ' ';
    for ch in value.trim().chars() {
        match ch {
            '\'' if !in_name => in_literal = !in_literal,
            '"' if !in_literal => in_name = !in_name,
            // A backslash could hide the end of an E'' literal.
            '\\' => return false,
            _ if in_literal || in_name => {}
            '(' => {
                calls = true;
                depth += 1;
            }
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            ',' if depth == 0 => return false,
            ';' | '$' => return false,
            '-' if previous == '-' => return false,
            '*' if previous == '/' => return false,
            _ => {}
        }
        previous = ch;
    }
    calls && depth == 0 && !in_literal && !in_name
}

fn is_qualified_sql_identifier(value: &str) -> bool {
    let mut parts = value.split('.');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(name), None, None) => is_sql_identifier(name),
        (Some(schema), Some(name), None) => is_sql_identifier(schema) && is_sql_identifier(name),
        _ => false,
    }
}

fn allowed_changes(
    base: &CatalogManifest,
    target: &CatalogManifest,
    changes: &[ChangeOperation],
) -> Result<(), tonic::Status> {
    for change in changes {
        if change.safety == ChangeSafety::Blocked || change.data_destructive {
            return Err(refusal(
                "reviewed_transition_blocked",
                format!(
                    "{:?} on {}.{}{} is {} and cannot use reviewed catalog activation{}",
                    change.kind,
                    change.schema,
                    change.table,
                    if change.column.is_empty() {
                        String::new()
                    } else {
                        format!(".{}", change.column)
                    },
                    if change.data_destructive {
                        "data-destructive"
                    } else {
                        "blocked"
                    },
                    if change.blocked_reason.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", change.blocked_reason)
                    },
                ) + if change.kind == ChangeKind::ChangeColumnType {
                    "; only a lossless widening with no using_expression can use it (VARCHAR(n) \
                     to a longer VARCHAR or TEXT, SMALLINT to INTEGER to BIGINT, REAL to DOUBLE \
                     PRECISION, NUMERIC(p,s) to a NUMERIC with no fewer integral or fractional \
                     digits)"
                } else {
                    ""
                },
            ));
        }
        // These operations have native transactional SQL and observable target
        // verification. New backend/nontransactional capabilities need their own
        // durable application proof rather than a catalog-only approval bypass.
        // `ChangeColumnType` reaches this list only as a lossless widening: the
        // data-destructive check above refuses every other type change, and the
        // complete-shape check after apply proves the new type on the live table.
        // Row security may become stricter here, never weaker: turning it off, or its
        // FORCE, is not in the list.
        let forces_row_security = change.kind == ChangeKind::SetForceRls
            && target
                .table(&change.schema, &change.table)
                .is_some_and(|table| table.force_rls);
        // The declared retention is catalog data: the cleanup reads it, and its SQL only
        // tells pg_partman, where that is installed. Other partition options stay out.
        let changes_retention = change.kind == ChangeKind::AttachPartition
            && match (
                base.table(&change.schema, &change.table),
                target.table(&change.schema, &change.table),
            ) {
                (Some(old), Some(new)) => {
                    old.partition_strategy == new.partition_strategy
                        && old.partition_column == new.partition_column
                        && old.partition_interval == new.partition_interval
                        && old.partition_premake == new.partition_premake
                        && old.partition_default == new.partition_default
                }
                _ => false,
            };
        if !matches!(
            change.kind,
            ChangeKind::HintWarning
                | ChangeKind::AddSchema
                | ChangeKind::CreateTable
                | ChangeKind::AddColumn
                | ChangeKind::ChangeColumnType
                | ChangeKind::SetDefault
                | ChangeKind::DropDefault
                | ChangeKind::SetNotNull
                | ChangeKind::DropNotNull
                | ChangeKind::AddUnique
                | ChangeKind::DropUnique
                | ChangeKind::AddForeignKey
                | ChangeKind::DropForeignKey
                | ChangeKind::EnableRls
                | ChangeKind::CreatePolicy
                | ChangeKind::DropPolicy
                | ChangeKind::CreateIndex
                | ChangeKind::DropIndex
                | ChangeKind::AddCheck
                | ChangeKind::DropCheck
                | ChangeKind::CreateEnum
                | ChangeKind::AlterEnumAddValue
                | ChangeKind::CreateTrigger
                | ChangeKind::DropTrigger
                | ChangeKind::ApplySqlArtifact
                | ChangeKind::CreateMaterializedView
                | ChangeKind::AlterTableSecurity
                | ChangeKind::CreateExtension
        ) && !forces_row_security
            && !changes_retention
        {
            return Err(refusal(
                "reviewed_operation_unsupported",
                format!(
                    "native reviewed proof is unavailable for {:?} on {}.{}; reviewed transitions \
                     apply only AddSchema, CreateExtension, CreateTable, AddColumn, column type \
                     widening, SetDefault, DropDefault, SetNotNull, DropNotNull, AddUnique, \
                     DropUnique, AddForeignKey, DropForeignKey, EnableRls, forcing row \
                     security, CreatePolicy, DropPolicy, CreateIndex, DropIndex, AddCheck, DropCheck, CreateEnum, \
                     AlterEnumAddValue, CreateTrigger, DropTrigger, ApplySqlArtifact, \
                     CreateMaterializedView and changes of the retention class or days",
                    change.kind, change.schema, change.table
                ),
            ));
        }
        if change.kind == ChangeKind::AlterTableSecurity {
            let old = base.table(&change.schema, &change.table).ok_or_else(|| {
                refusal(
                    "reviewed_target_invalid",
                    "security change lacks an exact prior table",
                )
            })?;
            let new = target.table(&change.schema, &change.table).ok_or_else(|| {
                refusal(
                    "reviewed_target_invalid",
                    "security change lacks an exact candidate table",
                )
            })?;
            let mut old_security = old.table_security.clone();
            let mut new_security = new.table_security.clone();
            // Retention is catalog compliance metadata, not physical DDL.
            // Other isolation/encryption changes cannot be recorded as applied
            // by the SQL renderer (which intentionally emits no SQL for them).
            old_security.retention_class.clear();
            new_security.retention_class.clear();
            old_security.retention_days = 0;
            new_security.retention_days = 0;
            if old_security != new_security {
                return Err(refusal(
                    "reviewed_security_application_unsupported",
                    security_change_refusal(
                        &change.schema,
                        &change.table,
                        &old_security,
                        &new_security,
                    ),
                ));
            }
        }
        if change.kind == ChangeKind::CreateExtension {
            // CREATE EXTENSION IF NOT EXISTS is transactional, and the applied
            // extension is proven present in its declared schema afterwards.
            let declared = target.tables.iter().any(|table| {
                table.extensions.iter().any(|extension| {
                    extension.name == change.object_name && extension.schema == change.schema
                })
            });
            if !declared || !is_sql_identifier(&change.object_name) {
                return Err(refusal(
                    "reviewed_target_invalid",
                    "new extension is absent from the immutable candidate or not a plain name",
                ));
            }
            continue;
        }
        if !matches!(change.kind, ChangeKind::HintWarning | ChangeKind::AddSchema) {
            let table = target.table(&change.schema, &change.table).ok_or_else(|| {
                refusal(
                    "reviewed_target_invalid",
                    "changed table is absent from candidate",
                )
            })?;
            // The SQL of an artifact runs inside UDB's transaction, together with its
            // receipt. One that ends the transaction itself would commit half of it.
            if matches!(
                change.kind,
                ChangeKind::CreateTable | ChangeKind::ApplySqlArtifact | ChangeKind::CreateTrigger
            ) && let Some(artifact) = table
                .sql_artifacts
                .iter()
                .find(|artifact| ends_transaction(&artifact.sql))
            {
                return Err(refusal(
                    "reviewed_artifact_unsupported",
                    format!(
                        "sql_artifact {} on {}.{} begins or ends a transaction itself; remove its \
                         BEGIN/COMMIT/ROLLBACK, UDB runs it in one",
                        artifact.name, change.schema, change.table
                    ),
                ));
            }
            if table.enable_rls
                && table.rls_policies.is_empty()
                && (crate::generation::sql::resolve_tenant_column(table).is_some()
                    || crate::generation::sql::resolve_project_column(table).is_some())
            {
                return Err(refusal(
                    "reviewed_policy_verification_unsupported",
                    "affected RLS table requires explicit policy definitions for native reviewed proof",
                ));
            }
            for foreign_key in &table.foreign_keys {
                if foreign_key.not_valid
                    || foreign_key.initially_deferred && !foreign_key.deferrable
                {
                    return Err(refusal(
                        "reviewed_foreign_key_application_incomplete",
                        "affected tables require validated and consistent foreign key enforcement",
                    ));
                }
                foreign_key_action(&foreign_key.on_update)?;
                foreign_key_action(&foreign_key.on_delete)?;
            }
            if change.kind == ChangeKind::AddForeignKey {
                if !table.foreign_keys.iter().any(|foreign_key| {
                    crate::generation::sql::derive_fk_name(&table.table, foreign_key)
                        == change.object_name
                }) {
                    return Err(refusal(
                        "reviewed_target_invalid",
                        "new foreign key is absent from the immutable candidate",
                    ));
                }
            }
            for index in table.indexes.iter().filter(|index| {
                change.kind == ChangeKind::CreateTable
                    || change.kind == ChangeKind::CreateIndex
                        && crate::generation::sql::derive_index_name(table, index)
                            == change.object_name
            }) {
                // A unique index is always generated as a btree, whatever method it
                // declares, and the comparison after apply uses that same form.
                if index.concurrent
                    // An operator class is written into the DDL as given and
                    // its resolved OID is compared after apply, so it must be
                    // a plain (optionally schema-qualified) identifier.
                    || !index.operator_class.is_empty()
                        && !is_qualified_sql_identifier(&index.operator_class)
                    || !index.index_params.is_empty()
                    || index.columns.iter().any(|name| {
                        !is_index_expression(name)
                            && !table
                                .columns
                                .iter()
                                .any(|column| column.column_name == *name)
                    })
                {
                    return Err(refusal(
                        "reviewed_index_verification_unsupported",
                        format!(
                            "index {} on {}.{} cannot be added by a reviewed change: it is built \
                             CONCURRENTLY, has storage parameters or an operator class that is \
                             not a plain name, or names neither a column nor one complete \
                             expression",
                            crate::generation::sql::derive_index_name(table, index),
                            change.schema,
                            change.table
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Whether a line of `sql` is a transaction statement of its own. `BEGIN` without a
/// semicolon opens a PL/pgSQL block and is not one.
fn ends_transaction(sql: &str) -> bool {
    sql.lines().any(|line| {
        let line = line.split("--").next().unwrap_or_default();
        let words = line
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase();
        matches!(
            words.as_str(),
            "BEGIN;"
                | "BEGIN TRANSACTION;"
                | "START TRANSACTION;"
                | "COMMIT;"
                | "COMMIT TRANSACTION;"
                | "ROLLBACK;"
        )
    })
}

/// Whether the plan holds SQL whose effect the target shape cannot show (the body of a
/// function or view). Such a plan is always executed, and its receipt is the proof.
fn has_opaque_sql(plan: &ReviewedCatalogPlan) -> bool {
    plan.changes.iter().any(|change| {
        matches!(
            change.kind,
            ChangeKind::ApplySqlArtifact | ChangeKind::CreateMaterializedView
        ) || matches!(
            change.kind,
            ChangeKind::CreateTable | ChangeKind::CreateTrigger
        ) && plan
            .target_manifest
            .table(&change.schema, &change.table)
            .is_some_and(|table| {
                !table.sql_artifacts.is_empty() || !table.materialized_views.is_empty()
            })
    })
}

impl ReviewedCatalogPlan {
    pub(super) async fn refuse_on_existing_rows(
        &self,
        held: Option<&mut sqlx::PgConnection>,
        pool: &sqlx::PgPool,
    ) -> Result<(), tonic::Status> {
        refuse_on_existing_rows(held, pool, &self.target_manifest, &self.changes).await
    }
}

/// Refuse while rows of the target database would make the change fail half way. A check
/// that cannot run is logged: the apply itself still refuses wrong rows. `held` is the
/// connection the caller already has to that database: with a pool of one, asking for
/// another would wait for itself.
async fn refuse_on_existing_rows(
    held: Option<&mut sqlx::PgConnection>,
    pool: &sqlx::PgPool,
    target: &CatalogManifest,
    changes: &[ChangeOperation],
) -> Result<(), tonic::Status> {
    let checked = async {
        use crate::migration::row_check::{OwnSql::RunsAfterRules, check_existing_rows};
        match held {
            Some(connection) => {
                check_existing_rows(connection, target, changes, RunsAfterRules).await
            }
            None => {
                let mut connection = pool.acquire().await?;
                check_existing_rows(&mut connection, target, changes, RunsAfterRules).await
            }
        }
    }
    .await;
    match checked {
        Ok(rows) => {
            for note in &rows.notes {
                tracing::warn!(note = %note, "reviewed catalog transition: existing rows");
            }
            match rows.refusal() {
                Some(message) => Err(refusal("reviewed_existing_rows", message)),
                None => Ok(()),
            }
        }
        Err(err) => {
            tracing::warn!(
                cause = %crate::runtime::executor_utils::sqlx_error_log_summary(&err),
                "reviewed catalog transition: existing rows were not checked"
            );
            Ok(())
        }
    }
}

/// The SQL of a reviewed plan. PostgreSQL adds an enum value inside a transaction, only its
/// use has to wait for the commit: each new value is its own artifact and runs first, so a
/// default or a check of the same plan can name it.
fn reviewed_artifacts(
    target: &CatalogManifest,
    changes: &[ChangeOperation],
) -> Vec<GeneratedArtifact> {
    let config = crate::generation::SqlGenerationConfig::default();
    let (values, others): (Vec<_>, Vec<_>) = changes
        .iter()
        .cloned()
        .partition(|change| change.kind == ChangeKind::AlterEnumAddValue);
    let mut artifacts: Vec<GeneratedArtifact> = values
        .iter()
        .enumerate()
        .map(|(index, change)| GeneratedArtifact {
            rel_path: format!(
                "{}/100_enum_{}_{index}.sql",
                change.schema, change.object_name
            ),
            kind: "proto_delta".to_string(),
            schema: change.schema.clone(),
            table: change.table.clone(),
            content: crate::generation::sql::render_delta_table(
                target,
                &change.schema,
                &change.table,
                &[change],
                &config,
            ),
        })
        .collect();
    artifacts.extend(crate::generation::generate_review_delta_sql(
        target, &others, &config,
    ));
    artifacts
}

/// A reviewed plan as SQL that can be read: the changes as comments, then each artifact.
fn plan_text(id: Uuid, plan: &ReviewedCatalogPlan) -> String {
    // A name or a reason may hold a line break; it must not end the comment.
    let line = |text: String| format!("-- {}\n", text.replace(['\n', '\r'], " "));
    let mut out = line(format!(
        "reviewed run {id}, project {}, operations hash {}",
        plan.project_id, plan.operations_hash
    ));
    out.push_str(&line(format!("{} change(s):", plan.changes.len())));
    for change in &plan.changes {
        let mut text = format!(
            "{:?} {}.{} {} {} [{:?}] {}",
            change.kind,
            change.schema,
            change.table,
            change.column,
            change.object_name,
            change.safety,
            change.reason
        );
        if change.kind == ChangeKind::DropPolicy {
            let kept: Vec<&str> = plan
                .target_manifest
                .table(&change.schema, &change.table)
                .into_iter()
                .flat_map(|table| &table.rls_policies)
                .map(|policy| policy.name.as_str())
                .collect();
            text.push_str(&if kept.is_empty() {
                "; the table keeps NO policy".to_string()
            } else {
                format!("; the table keeps: {}", kept.join(", "))
            });
        }
        out.push_str(&line(text.split_whitespace().collect::<Vec<_>>().join(" ")));
    }
    for artifact in &plan.artifacts {
        out.push('\n');
        out.push_str(&line(format!("file {}", artifact.rel_path)));
        out.push_str(artifact.content.trim_end());
        out.push('\n');
    }
    out
}

fn native_artifacts(run_id: Uuid, plan: &ReviewedCatalogPlan) -> Vec<GeneratedArtifact> {
    plan.artifacts
        .iter()
        .map(|artifact| {
            let mut artifact = artifact.clone();
            artifact.rel_path = format!("catalog-transition/{run_id}/{}", artifact.rel_path);
            artifact
        })
        .collect()
}

pub(super) fn reviewed_sql_artifact(
    payload: &serde_json::Value,
) -> Result<GeneratedArtifact, tonic::Status> {
    let artifact: GeneratedArtifact =
        serde_json::from_value(payload.get("artifact").cloned().ok_or_else(|| {
            refusal(
                "reviewed_artifact_invalid",
                "missing immutable generated artifact",
            )
        })?)
        .map_err(|err| refusal("reviewed_artifact_invalid", err.to_string()))?;
    if !artifact.rel_path.starts_with("catalog-transition/")
        || artifact.content.len() > MAX_TRANSACTIONAL_ARTIFACT_BYTES
        || !artifact.content.trim_end().ends_with("COMMIT;")
        || !artifact.content.contains("\nBEGIN;\n")
    {
        return Err(refusal(
            "reviewed_artifact_unsupported",
            "native reviewed artifacts must use the atomic transactional applier",
        ));
    }
    Ok(artifact)
}

impl DataBrokerRuntime {
    pub(super) async fn ensure_catalog_transition_storage(&self) -> Result<(), tonic::Status> {
        let config = SystemCatalogConfig::default();
        let rel = relation();
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {rel} (
            run_id UUID PRIMARY KEY REFERENCES {}(run_id),
            tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
            project_id TEXT NOT NULL CHECK (project_id <> ''),
            idempotency_key TEXT NOT NULL CHECK (idempotency_key <> ''),
            plan_json JSONB NOT NULL, plan_integrity_sha256 TEXT NOT NULL,
            approved_by TEXT NOT NULL DEFAULT '', approved_at TIMESTAMPTZ,
            applied_by TEXT NOT NULL DEFAULT '',
            applied_operations_hash TEXT NOT NULL DEFAULT '',
            application_evidence_sha256 TEXT NOT NULL DEFAULT '', applied_at TIMESTAMPTZ,
            staged_catalog_id UUID UNIQUE, compatibility_evidence_sha256 TEXT NOT NULL DEFAULT '',
            UNIQUE(tenant_id,project_id,idempotency_key))",
            config.migration_runs_relation()
        ))
        .execute(self.pg_pool()?)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_transition_storage", err.to_string())
        })?;
        // A completed transition moved to the database it now runs on. Rows are only added; the
        // newest one is the transition's target, and the plan keeps the one it was reviewed on.
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {} (
            rebind_id BIGSERIAL PRIMARY KEY,
            run_id UUID NOT NULL REFERENCES {rel}(run_id) ON DELETE CASCADE,
            from_provenance_sha256 TEXT NOT NULL,
            to_provenance_sha256 TEXT NOT NULL CHECK (to_provenance_sha256 <> ''),
            rebound_by TEXT NOT NULL CHECK (rebound_by <> ''),
            reason TEXT NOT NULL CHECK (reason <> ''),
            rebound_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",
            rebind_relation()
        ))
        .execute(self.pg_pool()?)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_target_rebind_storage", err.to_string())
        })?;
        // The control database's identity exists before any binding is computed on it; a
        // routed target on another database gets its own on first resolution.
        let mut connection = self.pg_pool()?.acquire().await.map_err(|err| {
            catalog_admin_internal_status("database_identity_acquire", err.to_string())
        })?;
        super::accessors::postgres_database_identity(&mut connection)
            .await
            .map_err(|err| catalog_admin_internal_status("database_identity", err.to_string()))?;
        Ok(())
    }

    /// Whether completed transition `id` is bound to `target`. A binding an earlier release made
    /// to the server's address, which still matches, is moved to the database identity in the
    /// caller's transaction, so the next address change still passes.
    async fn bound_to_target(
        &self,
        connection: &mut sqlx::PgConnection,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        target: &ProjectPostgresWriteTarget,
    ) -> Result<bool, tonic::Status> {
        let bound = self
            .bound_target_provenance(&mut *connection, id, plan)
            .await?;
        match target.binding_of(&bound) {
            Ok(super::accessors::TargetBindingMatch::Identity) => Ok(true),
            Ok(super::accessors::TargetBindingMatch::LegacyAddress) => {
                self.record_identity_upgrade(connection, id, &bound, &target.provenance_sha256)
                    .await?;
                Ok(true)
            }
            Err(super::accessors::TargetMoved) => Ok(false),
        }
    }

    async fn record_identity_upgrade(
        &self,
        connection: &mut sqlx::PgConnection,
        id: Uuid,
        from: &str,
        to: &str,
    ) -> Result<(), tonic::Status> {
        sqlx::query(&format!(
            "INSERT INTO {}(run_id,from_provenance_sha256,to_provenance_sha256,rebound_by,reason) \
             VALUES($1,$2,$3,'udb',$4)",
            rebind_relation()
        ))
        .bind(id)
        .bind(from)
        .bind(to)
        .bind(IDENTITY_UPGRADE_REASON)
        .execute(&mut *connection)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_identity_upgrade", err.to_string())
        })?;
        tracing::info!(
            run_id = %id,
            from = from,
            to = to,
            "reviewed catalog transition bound to the database identity instead of the server address"
        );
        Ok(())
    }

    /// The target a completed transition is bound to: its newest rebind, else the one its plan
    /// was reviewed on. A database that predates rebinds has no table and keeps the plan's.
    async fn bound_target_provenance(
        &self,
        connection: &mut sqlx::PgConnection,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
    ) -> Result<String, tonic::Status> {
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(rebind_relation())
            .fetch_one(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_rebind_lookup", err.to_string())
            })?;
        if !present {
            return Ok(plan.target_provenance_sha256.clone());
        }
        let rebound: Option<String> = sqlx::query_scalar(&format!(
            "SELECT to_provenance_sha256 FROM {} WHERE run_id=$1 ORDER BY rebind_id DESC LIMIT 1",
            rebind_relation()
        ))
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_rebind_load", err.to_string()))?;
        Ok(rebound.unwrap_or_else(|| plan.target_provenance_sha256.clone()))
    }

    pub(super) async fn reviewed_catalog_plan_exists(
        &self,
        id: Uuid,
    ) -> Result<bool, tonic::Status> {
        let pool = self.pg_pool()?;
        let rel = relation();
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&rel)
            .fetch_one(pool)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_storage_lookup", err.to_string())
            })?;
        if !present {
            return Ok(false);
        }
        sqlx::query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM {rel} WHERE run_id=$1)"
        ))
        .bind(id)
        .fetch_one(pool)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_plan_lookup", err.to_string()))
    }

    async fn load_reviewed_plan(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
    ) -> Result<Option<ReviewedCatalogPlan>, tonic::Status> {
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(relation())
            .fetch_one(&mut **tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_storage_lookup", err.to_string())
            })?;
        if !present {
            return Ok(None);
        }
        let row: Option<(String,String,String,String)> = sqlx::query_as(&format!(
            "SELECT plan_json::TEXT,plan_integrity_sha256,tenant_id,project_id FROM {} WHERE run_id=$1", relation()))
            .bind(id).fetch_optional(&mut **tx).await.map_err(|err|
                catalog_admin_internal_status("reviewed_plan_load", err.to_string()))?;
        row.map(|(raw, integrity, tenant, project)| {
            let plan: ReviewedCatalogPlan = serde_json::from_str(&raw)
                .map_err(|err| refusal("reviewed_plan_invalid", err.to_string()))?;
            if plan_integrity(&plan)? != integrity
                || plan.tenant_id != tenant
                || plan.project_id != project
                || validate_candidate(&project, &plan.target_manifest)?
                    != plan.target_manifest_integrity_sha256
                || plan.target_manifest.checksum_sha256 != plan.target_schema_checksum_sha256
                || change_hash(&plan.changes) != plan.operations_hash
            {
                return Err(refusal(
                    "reviewed_plan_integrity_mismatch",
                    "durable candidate plan integrity is invalid",
                ));
            }
            Ok(plan)
        })
        .transpose()
    }

    pub async fn plan_reviewed_catalog_transition(
        &self,
        project_id: &str,
        request: &ReviewedCatalogPlanRequest,
        dry_run: bool,
    ) -> Result<String, tonic::Status> {
        require_reviewed_identity(&request.tenant_id, &request.actor)?;
        let project = canonical_catalog_project_id(project_id)?;
        if request.idempotency_key.trim().is_empty() {
            return Err(catalog_admin_invalid_field(
                "idempotency_key",
                "must be non-empty",
                "candidate planning requires idempotency",
            ));
        }
        let base_id = request
            .expected_active_catalog_id
            .parse::<Uuid>()
            .map_err(|_| {
                refusal(
                    "reviewed_base_required",
                    "candidate planning requires an exact ACTIVE catalog UUID",
                )
            })?;
        let target: CatalogManifest = serde_json::from_slice(&request.candidate_manifest_json)
            .map_err(|err| refusal("reviewed_target_invalid", err.to_string()))?;
        let target_integrity = validate_candidate(&project, &target)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        self.ensure_catalog_transition_storage().await?;
        ensure_migration_payload_json_column(pool, &config.migration_op_ledger_relation()).await?;
        ensure_migration_run_provenance_columns(pool, &config.migration_runs_relation()).await?;
        let mut tx = pool
            .begin()
            .await
            .map_err(|err| catalog_admin_internal_status("reviewed_plan_begin", err.to_string()))?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,534154))")
            .bind(&project)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_project_lock", err.to_string())
            })?;
        let request_fingerprint = catalog_request_fingerprint(&[
            b"REVIEWED_PLAN_REQUEST_V1",
            request.tenant_id.as_bytes(),
            project.as_bytes(),
            base_id.as_bytes(),
            request.expected_active_manifest_integrity_sha256.as_bytes(),
            target_integrity.as_bytes(),
            request.actor.as_bytes(),
            if dry_run { b"DRY_RUN" } else { b"PREFLIGHT" },
        ]);
        let prior: Option<Uuid> = sqlx::query_scalar(&format!(
            "SELECT run_id FROM {} WHERE tenant_id=$1 AND project_id=$2 AND idempotency_key=$3",
            relation()
        ))
        .bind(&request.tenant_id)
        .bind(&project)
        .bind(request.idempotency_key.trim())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_plan_replay", err.to_string()))?;
        if let Some(id) = prior {
            let plan = self.load_reviewed_plan(&mut tx, id).await?.ok_or_else(|| {
                refusal("reviewed_plan_missing", "idempotency row has no candidate")
            })?;
            if plan.request_fingerprint != request_fingerprint {
                return Err(refusal(
                    "reviewed_plan_idempotency_conflict",
                    "candidate key already records a different exact request",
                ));
            }
            tx.commit().await.map_err(|err| {
                catalog_admin_internal_status("reviewed_plan_commit", err.to_string())
            })?;
            return Ok(id.to_string());
        }
        let active = self
            .load_active_catalog_for_project_on_connection(&project, &mut *tx)
            .await?
            .ok_or_else(|| {
                refusal(
                    "reviewed_base_missing",
                    "candidate planning requires a proven ACTIVE catalog",
                )
            })?;
        let base_integrity = catalog_manifest_integrity_sha256(
            "reviewed_catalog_transition",
            &project,
            &active.manifest,
        )?;
        if active.catalog_id != base_id.to_string()
            || base_integrity != request.expected_active_manifest_integrity_sha256
        {
            return Err(refusal(
                "reviewed_base_changed",
                "exact ACTIVE catalog UUID/integrity does not match candidate request",
            ));
        }
        let changes = crate::migration::plan::canonical_change_set(Some(&active.manifest), &target);
        allowed_changes(&active.manifest, &target, &changes)?;
        let artifacts = reviewed_artifacts(&target, &changes);
        let target_route = self
            .project_postgres_write_target_on_connection(&project, None, Some(&mut *tx))
            .await?;
        let same_pool =
            super::accessors::postgres_pools_share_connections(self.pg_pool()?, &target_route.pool);
        refuse_on_existing_rows(
            same_pool.then_some(&mut *tx),
            &target_route.pool,
            &target,
            &changes,
        )
        .await?;
        // Reject nontransactional work before any approval or physical mutation.
        for artifact in &artifacts {
            let mut check = artifact.clone();
            check.rel_path = format!("catalog-transition/check/{}", check.rel_path);
            reviewed_sql_artifact(&serde_json::json!({"artifact":check}))?;
        }
        let mut reviewed_operation_fingerprints: Vec<String> = changes
            .iter()
            .filter(|change| change.safety == ChangeSafety::RequiresReview)
            .map(|change| change.fingerprint.clone())
            .collect();
        reviewed_operation_fingerprints.sort();
        reviewed_operation_fingerprints.dedup();
        let plan = ReviewedCatalogPlan {
            tenant_id: request.tenant_id.clone(),
            project_id: project.clone(),
            expected_active_catalog_id: base_id,
            expected_active_catalog_version: active.version.clone(),
            expected_active_manifest_integrity_sha256: base_integrity,
            target_manifest_integrity_sha256: target_integrity,
            target_schema_checksum_sha256: target.checksum_sha256.clone(),
            target_manifest: target,
            operations_hash: change_hash(&changes),
            changes,
            artifacts,
            reviewed_operation_fingerprints,
            target_instance: target_route.instance,
            target_provenance_sha256: target_route.provenance_sha256,
            planned_by: request.actor.clone(),
            request_fingerprint,
        };
        let id = Uuid::new_v4();
        sqlx::query(&format!(
            "INSERT INTO {}(run_id,project_id,catalog_version,catalog_id,catalog_checksum_sha256,
            target_backend,target_instance,target_provenance_sha256,state,operations_hash)
            VALUES($1,$2,$3,$4,$5,'postgres',$6,$7,$8,$9)",
            config.migration_runs_relation()
        ))
        .bind(id)
        .bind(&project)
        .bind(&active.version)
        .bind(base_id)
        .bind(&active.checksum_sha256)
        .bind(&plan.target_instance)
        .bind(&plan.target_provenance_sha256)
        .bind(if dry_run { "DRY_RUN" } else { "PREFLIGHT" })
        .bind(&plan.operations_hash)
        .execute(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_run_insert", err.to_string()))?;
        sqlx::query(&format!("INSERT INTO {}(run_id,tenant_id,project_id,idempotency_key,plan_json,plan_integrity_sha256)
            VALUES($1,$2,$3,$4,$5::JSONB,$6)",relation()))
            .bind(id).bind(&plan.tenant_id).bind(&project).bind(request.idempotency_key.trim())
            .bind(serde_json::to_value(&plan).map_err(|err| catalog_admin_internal_status("reviewed_plan_encode",err.to_string()))?)
            .bind(plan_integrity(&plan)?).execute(&mut *tx).await.map_err(|err| catalog_admin_internal_status("reviewed_plan_insert",err.to_string()))?;
        for (index, artifact) in native_artifacts(id, &plan).into_iter().enumerate() {
            sqlx::query(&format!("INSERT INTO {}(run_id,operation_index,backend,resource_uri,operation_kind,status,payload_json)
                VALUES($1,$2,'postgres',$3,'reviewed_sql','PENDING',$4::JSONB)",config.migration_op_ledger_relation()))
                .bind(id).bind(index as i32).bind(&artifact.rel_path)
                .bind(serde_json::json!({"artifact":artifact})).execute(&mut *tx).await.map_err(|err|
                    catalog_admin_internal_status("reviewed_operation_insert",err.to_string()))?;
        }
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_plan_commit", err.to_string())
        })?;
        Ok(id.to_string())
    }

    pub async fn approve_reviewed_catalog_transition(
        &self,
        project_id: &str,
        run_id: &str,
        approval_token: &str,
        tenant_id: &str,
        actor: &str,
        expected_operations_hash: &str,
        reviewed_operation_fingerprints: &[String],
    ) -> Result<String, tonic::Status> {
        require_reviewed_identity(tenant_id, actor)?;
        validate_approval_token_for_plan(approval_token)?;
        let project = canonical_catalog_project_id(project_id)?;
        let id = parse_migration_run_id(run_id)?;
        self.ensure_catalog_transition_storage().await?;
        let config = SystemCatalogConfig::default();
        let pool = self.pg_pool()?;
        ensure_migration_runs_approved_state(
            pool,
            &config.migration_runs_relation(),
            &config.migration_runs_table,
        )
        .await?;
        let mut tx = pool.begin().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_approval_begin", err.to_string())
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,534154))")
            .bind(&project)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_project_lock", err.to_string())
            })?;
        let plan = self
            .load_reviewed_plan(&mut tx, id)
            .await?
            .ok_or_else(|| refusal("reviewed_plan_missing", "candidate plan not found"))?;
        if plan.project_id != project || plan.tenant_id != tenant_id {
            return Err(refusal(
                "reviewed_scope_mismatch",
                "candidate belongs to a different tenant/project",
            ));
        }
        let mut coverage = reviewed_operation_fingerprints.to_vec();
        coverage.sort();
        if coverage.windows(2).any(|pair| pair[0] == pair[1])
            || coverage != plan.reviewed_operation_fingerprints
            || expected_operations_hash != plan.operations_hash
        {
            return Err(refusal(
                "reviewed_operation_coverage_mismatch",
                "approval must cover the exact unique reviewed fingerprints and full operations hash",
            ));
        }
        let row: (String, String, String) = sqlx::query_as(&format!(
            "SELECT r.state,r.approval_token,t.approved_by FROM {} r JOIN {} t USING(run_id)
             WHERE r.run_id=$1 AND r.project_id=$2 FOR UPDATE",
            config.migration_runs_relation(),
            relation()
        ))
        .bind(id)
        .bind(&project)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_approval_load", err.to_string()))?;
        if !row.2.is_empty() {
            if row.2 != actor || row.1.is_empty() {
                return Err(refusal(
                    "reviewed_approval_replay_conflict",
                    "approval already belongs to another verified actor or lacks its durable token",
                ));
            }
            tx.commit().await.map_err(|err| {
                catalog_admin_internal_status("reviewed_approval_commit", err.to_string())
            })?;
            return Ok(row.1);
        }
        if row.0 != "PREFLIGHT" || !row.1.is_empty() {
            return Err(refusal(
                "reviewed_approval_state_invalid",
                "only an immutable preflight candidate can be approved",
            ));
        }
        let active = self
            .load_active_catalog_for_project_on_connection(&project, &mut *tx)
            .await?
            .ok_or_else(|| refusal("reviewed_base_changed", "ACTIVE catalog is absent"))?;
        self.validate_reviewed_plan_base(&plan, &active)?;
        sqlx::query(&format!(
            "UPDATE {} SET state='APPROVED',approval_token=$2,error='' WHERE run_id=$1",
            config.migration_runs_relation()
        ))
        .bind(id)
        .bind(approval_token.trim())
        .execute(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_approval_store", err.to_string()))?;
        sqlx::query(&format!(
            "UPDATE {} SET approved_by=$2,approved_at=NOW() WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .bind(actor)
        .execute(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_actor_store", err.to_string()))?;
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_approval_commit", err.to_string())
        })?;
        Ok(approval_token.trim().to_string())
    }

    fn validate_reviewed_plan_base(
        &self,
        plan: &ReviewedCatalogPlan,
        active: &ProjectCatalogRecord,
    ) -> Result<(), tonic::Status> {
        if active.catalog_id != plan.expected_active_catalog_id.to_string()
            || catalog_manifest_integrity_sha256(
                "reviewed_catalog_transition",
                &plan.project_id,
                &active.manifest,
            )? != plan.expected_active_manifest_integrity_sha256
        {
            return Err(refusal(
                "reviewed_base_changed",
                "exact proven ACTIVE catalog no longer matches the immutable candidate base",
            ));
        }
        let changes = crate::migration::plan::canonical_change_set(
            Some(&active.manifest),
            &plan.target_manifest,
        );
        allowed_changes(&active.manifest, &plan.target_manifest, &changes)?;
        if changes != plan.changes {
            return Err(refusal(
                "reviewed_operation_coverage_mismatch",
                "canonical base-to-target operations changed",
            ));
        }
        Ok(())
    }

    pub(super) async fn reviewed_catalog_apply_preflight(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        project: &str,
        id: Uuid,
        caller: Option<(&str, &str)>,
        active: &ProjectCatalogRecord,
        target: &ProjectPostgresWriteTarget,
    ) -> Result<Option<ReviewedCatalogPlan>, tonic::Status> {
        let Some(plan) = self.load_reviewed_plan(tx, id).await? else {
            return Ok(None);
        };
        let (tenant, actor) = caller.ok_or_else(|| {
            refusal(
                "reviewed_verified_identity_required",
                "reviewed application requires authenticated caller identity",
            )
        })?;
        require_reviewed_identity(tenant, actor)?;
        if plan.project_id != project || plan.tenant_id != tenant {
            return Err(refusal(
                "reviewed_scope_mismatch",
                "candidate belongs to another tenant/project",
            ));
        }
        self.validate_reviewed_plan_base(&plan, active)?;
        if plan.target_instance != target.instance
            || target.binding_of(&plan.target_provenance_sha256).is_err()
        {
            return Err(refusal(
                "reviewed_target_authority_changed",
                "candidate routed write target changed",
            ));
        }
        let approved: bool = sqlx::query_scalar(&format!(
            "SELECT approved_by<>'' AND approved_at IS NOT NULL FROM {} WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_approval_verify", err.to_string())
        })?;
        if !approved {
            return Err(refusal(
                "reviewed_approval_missing",
                "candidate lacks actual durable actor approval",
            ));
        }
        let operations_hash: String = sqlx::query_scalar(&format!(
            "SELECT operations_hash FROM {} WHERE run_id=$1 AND project_id=$2",
            SystemCatalogConfig::default().migration_runs_relation()
        ))
        .bind(id)
        .bind(project)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_run_hash_verify", err.to_string())
        })?;
        if operations_hash != plan.operations_hash {
            return Err(refusal(
                "reviewed_native_operations_mismatch",
                "native run operations hash differs from the immutable candidate",
            ));
        }
        Ok(Some(plan))
    }

    pub(super) async fn replay_reviewed_completed_application(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        project: &str,
        id: Uuid,
        caller: Option<(&str, &str)>,
        provided_token: &str,
        stored_token: &str,
    ) -> Result<bool, tonic::Status> {
        let Some(plan) = self.load_reviewed_plan(tx, id).await? else {
            return Ok(false);
        };
        let (tenant, actor) = caller.ok_or_else(|| {
            refusal(
                "reviewed_verified_identity_required",
                "reviewed application replay requires authenticated identity",
            )
        })?;
        require_reviewed_identity(tenant, actor)?;
        if plan.tenant_id != tenant
            || plan.project_id != project
            || !migration_approval_tokens_match(provided_token, stored_token)
        {
            return Err(refusal(
                "reviewed_apply_replay_conflict",
                "reviewed application replay has foreign scope or approval token",
            ));
        }
        let target = self
            .project_postgres_write_target_on_connection(
                project,
                Some(&plan.target_instance),
                Some(&mut **tx),
            )
            .await?;
        let difference = if self.bound_to_target(&mut **tx, id, &plan, &target).await? {
            self.reviewed_target_difference(&plan, &target.pool, &mut **tx)
                .await?
        } else {
            Some("the plan is bound to another database".to_string())
        };
        if let Some(difference) = difference {
            return Err(refusal(
                "reviewed_target_verification_failed",
                format!(
                    "completed reviewed application no longer verifies against its exact \
                     target: {difference}"
                ),
            ));
        }
        let row: (String, String, String, bool, Option<Uuid>) = sqlx::query_as(&format!(
            "SELECT t.approved_by,t.applied_operations_hash,t.application_evidence_sha256,
                t.approved_at IS NOT NULL AND t.applied_at IS NOT NULL AND r.finished_at IS NOT NULL
                AND r.operations_hash=$2 AND r.error='',t.staged_catalog_id
             FROM {} t JOIN {} r USING(run_id) WHERE t.run_id=$1",
            relation(),
            SystemCatalogConfig::default().migration_runs_relation()
        ))
        .bind(id)
        .bind(&plan.operations_hash)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_apply_replay_evidence", err.to_string())
        })?;
        if row.0.is_empty()
            || row.1 != plan.operations_hash
            || !row.3
            || self
                .reviewed_application_evidence(tx, id, &plan, &target.pool)
                .await?
                != row.2
        {
            return Err(refusal(
                "reviewed_application_evidence_mismatch",
                "completed native application evidence is absent or changed",
            ));
        }
        let active = self
            .load_active_catalog_for_project_on_connection(project, &mut **tx)
            .await?
            .ok_or_else(|| {
                refusal(
                    "reviewed_base_changed",
                    "completed application replay requires a proven ACTIVE catalog",
                )
            })?;
        let active_id = active
            .catalog_id
            .parse::<Uuid>()
            .map_err(|_| refusal("reviewed_base_changed", "ACTIVE catalog UUID is invalid"))?;
        if active_id != plan.expected_active_catalog_id && Some(active_id) != row.4 {
            return Err(refusal(
                "reviewed_base_changed",
                "completed application no longer binds the current ACTIVE base or activated target",
            ));
        }
        Ok(true)
    }

    pub(super) fn validate_reviewed_native_operations(
        &self,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        rows: &[(i64, i32, String, String, String, serde_json::Value)],
    ) -> Result<(), tonic::Status> {
        let artifacts = native_artifacts(id, plan);
        if rows.len() != artifacts.len() {
            return Err(refusal(
                "reviewed_native_operations_mismatch",
                "native operation ledger is incomplete",
            ));
        }
        for (index, (row, artifact)) in rows.iter().zip(artifacts).enumerate() {
            if row.1 != index as i32
                || row.2 != "postgres"
                || row.3 != artifact.rel_path
                || row.4 != "reviewed_sql"
                || reviewed_sql_artifact(&row.5)? != artifact
            {
                return Err(refusal(
                    "reviewed_native_operations_mismatch",
                    "native operation ledger differs from the immutable candidate",
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn reviewed_artifact_applied(
        &self,
        pool: &PgPool,
        payload: &serde_json::Value,
    ) -> Result<bool, tonic::Status> {
        let mut connection = pool.acquire().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_target_receipt_acquire", err.to_string())
        })?;
        self.reviewed_artifact_applied_on_connection(&mut connection, payload)
            .await
    }

    pub(super) async fn reviewed_artifact_applied_on_connection(
        &self,
        connection: &mut sqlx::PgConnection,
        payload: &serde_json::Value,
    ) -> Result<bool, tonic::Status> {
        let artifact = reviewed_sql_artifact(payload)?;
        let row: Option<(String, String)> =
            sqlx::query_as("SELECT checksum,state FROM public.schema_migrations WHERE filename=$1")
                .bind(&artifact.rel_path)
                .fetch_optional(&mut *connection)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_target_receipt", err.to_string())
                })?;
        match row {
            Some((checksum, state))
                if checksum == artifact_content_checksum(&artifact.content)
                    && state == "applied" =>
            {
                Ok(true)
            }
            Some(_) => Err(refusal(
                "reviewed_target_receipt_mismatch",
                "target artifact receipt does not match the immutable generated content",
            )),
            None => Ok(false),
        }
    }

    /// `None` when the target holds what the plan declares, else what differs.
    async fn reviewed_target_difference(
        &self,
        plan: &ReviewedCatalogPlan,
        pool: &PgPool,
        control_connection: &mut sqlx::PgConnection,
    ) -> Result<Option<String>, tonic::Status> {
        if super::accessors::postgres_pools_share_connections(self.pg_pool()?, pool) {
            return self
                .reviewed_target_difference_on_connection(plan, control_connection)
                .await;
        }
        let mut connection = pool.acquire().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_target_verify_acquire", err.to_string())
        })?;
        self.reviewed_target_difference_on_connection(plan, &mut connection)
            .await
    }

    async fn reviewed_target_difference_on_connection(
        &self,
        plan: &ReviewedCatalogPlan,
        connection: &mut sqlx::PgConnection,
    ) -> Result<Option<String>, tonic::Status> {
        let drift = self
            .verify_postgres_manifest_drift_on_connection(&plan.target_manifest, connection)
            .await?;
        if let Some(first) = drift.first() {
            return Ok(Some(format!(
                "{} ({} missing object(s) in all)",
                first.message,
                drift.len()
            )));
        }
        for change in plan
            .changes
            .iter()
            .filter(|change| change.kind == ChangeKind::AddSchema)
        {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname::TEXT=$1)",
            )
            .bind(&change.schema)
            .fetch_one(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_schema_verification", err.to_string())
            })?;
            if !exists {
                return Ok(Some(format!("schema {} is missing", change.schema)));
            }
        }
        for change in plan
            .changes
            .iter()
            .filter(|change| change.kind == ChangeKind::CreateExtension)
        {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_extension e
                 JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace
                 WHERE e.extname::TEXT=$1 AND ($2='' OR n.nspname::TEXT=$2))",
            )
            .bind(&change.object_name)
            .bind(&change.schema)
            .fetch_one(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_extension_verification", err.to_string())
            })?;
            if !exists {
                return Ok(Some(format!(
                    "extension {} is missing or in another schema",
                    change.object_name
                )));
            }
        }
        for change in plan.changes.iter().filter(|change| {
            matches!(
                change.kind,
                ChangeKind::AlterEnumAddValue
                    | ChangeKind::DropTrigger
                    | ChangeKind::CreateMaterializedView
            )
        }) {
            let query = match change.kind {
                ChangeKind::AlterEnumAddValue => {
                    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_enum e
                     JOIN pg_catalog.pg_type o ON o.oid=e.enumtypid
                     JOIN pg_catalog.pg_namespace n ON n.oid=o.typnamespace
                     WHERE n.nspname::TEXT=$1 AND o.typname::TEXT=$2 AND e.enumlabel::TEXT=$3)"
                }
                ChangeKind::DropTrigger => {
                    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger g
                     JOIN pg_catalog.pg_class c ON c.oid=g.tgrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                     WHERE n.nspname::TEXT=$1 AND g.tgname::TEXT=$2 AND c.relname::TEXT=$3
                     AND NOT g.tgisinternal)"
                }
                _ => {
                    "SELECT $3::TEXT IS NOT NULL AND EXISTS(SELECT 1 FROM pg_catalog.pg_class c
                     JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                     WHERE n.nspname::TEXT=$1 AND c.relname::TEXT=$2 AND c.relkind='m')"
                }
            };
            let (schema, name) = match change.kind {
                ChangeKind::CreateMaterializedView => crate::generation::sql::split_qualified_name(
                    &change.object_name,
                    &change.schema,
                ),
                _ => (change.schema.clone(), change.object_name.clone()),
            };
            let third = if change.kind == ChangeKind::AlterEnumAddValue {
                &change.column
            } else {
                &change.table
            };
            let exists: bool = sqlx::query_scalar(query)
                .bind(schema)
                .bind(name)
                .bind(third)
                .fetch_one(&mut *connection)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_object_verification", err.to_string())
                })?;
            // A changed trigger is a drop and a create of one name.
            let recreated = change.kind == ChangeKind::DropTrigger
                && plan.changes.iter().any(|next| {
                    next.kind == ChangeKind::CreateTrigger
                        && next.schema == change.schema
                        && next.table == change.table
                        && next.object_name == change.object_name
                });
            if !recreated && exists == (change.kind == ChangeKind::DropTrigger) {
                return Ok(Some(format!(
                    "{:?} {} on {}.{} is not in effect",
                    change.kind, change.object_name, change.schema, change.table
                )));
            }
        }
        let schemas: Vec<String> = plan
            .target_manifest
            .tables
            .iter()
            .map(|table| table.schema.clone())
            .collect();
        let actual_indexes: std::collections::HashSet<(String, String, String)> =
            sqlx::query_as::<_, (String, String, String)>(
                "SELECT n.nspname::TEXT,t.relname::TEXT,x.relname::TEXT FROM pg_catalog.pg_index i
                 JOIN pg_catalog.pg_class x ON x.oid=i.indexrelid JOIN pg_catalog.pg_class t ON t.oid=i.indrelid
                 JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname::TEXT=ANY($1)
                 AND i.indisvalid AND i.indisready")
                .bind(&schemas).fetch_all(&mut *connection).await.map_err(|err|
                    catalog_admin_internal_status("reviewed_scoped_index_verification", err.to_string()))?
                .into_iter().collect();
        // The canonical desired-manifest verifier covers required objects. A
        // reviewed removal must additionally prove the old named object absent.
        for change in plan
            .changes
            .iter()
            .filter(|change| matches!(change.kind, ChangeKind::DropIndex | ChangeKind::DropUnique))
        {
            // A column's own unique index is named after the column.
            let index_name = if change.kind == ChangeKind::DropUnique {
                format!("uidx_{}_{}_{}", change.schema, change.table, change.column)
            } else {
                change.object_name.clone()
            };
            let exists:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname::TEXT=$1 AND c.relname::TEXT=$2 AND c.relkind IN ('i','I'))")
                .bind(&change.schema).bind(&index_name).fetch_one(&mut *connection).await.map_err(|err| catalog_admin_internal_status("reviewed_drop_verification",err.to_string()))?;
            // A replacement can intentionally reuse the same index name. Its
            // exact desired shape is checked below, rather than demanding loss.
            let replacement = plan.changes.iter().any(|next| {
                next.kind == ChangeKind::CreateIndex
                    && next.schema == change.schema
                    && next.object_name == index_name
            });
            if exists && !replacement {
                return Ok(Some(format!(
                    "index {}.{index_name} still exists",
                    change.schema
                )));
            }
        }
        for table in &plan.target_manifest.tables {
            let affected_table = plan.changes.iter().any(|change| {
                change.kind != ChangeKind::HintWarning
                    && change.schema == table.schema
                    && change.table == table.table
            });
            let added_columns: Vec<&crate::generation::manifest::ManifestColumn> = table
                .columns
                .iter()
                .filter(|column| {
                    affected_table
                        || plan.changes.iter().any(|change| {
                            change.kind == ChangeKind::AddColumn
                                && change.schema == table.schema
                                && change.table == table.table
                                && change.column == column.column_name
                        })
                })
                .collect();
            let changed_indexes: Vec<&crate::generation::manifest::ManifestIndex> = table
                .indexes
                .iter()
                .filter(|index| {
                    let name = crate::generation::sql::derive_index_name(table, index);
                    plan.changes.iter().any(|change| {
                        change.schema == table.schema
                            && change.table == table.table
                            && (change.kind == ChangeKind::CreateTable
                                || change.kind == ChangeKind::CreateIndex
                                    && change.object_name == name)
                    })
                })
                .collect();
            if !added_columns.is_empty()
                && let Some(part) = self
                    .reviewed_table_difference(
                        connection,
                        table,
                        &added_columns,
                        affected_table,
                        &changed_indexes,
                    )
                    .await?
            {
                return Ok(Some(format!(
                    "{part} of {}.{} in the database differ from the catalog",
                    table.schema, table.table
                )));
            }
            for index in &table.indexes {
                let name = crate::generation::sql::derive_index_name(table, index);
                if !actual_indexes.contains(&(
                    table.schema.clone(),
                    table.table.clone(),
                    name.clone(),
                )) {
                    return Ok(Some(format!(
                        "index {name} of {}.{} is missing or not valid",
                        table.schema, table.table
                    )));
                }
            }
        }
        Ok(None)
    }

    async fn reviewed_table_difference(
        &self,
        connection: &mut sqlx::PgConnection,
        table: &ManifestTable,
        columns: &[&crate::generation::manifest::ManifestColumn],
        complete_shape: bool,
        indexes: &[&crate::generation::manifest::ManifestIndex],
    ) -> Result<Option<&'static str>, tonic::Status> {
        let mut tx = sqlx::Connection::begin(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_shape_begin", err.to_string())
            })?;
        // Call the concrete connection executor directly: its Send BoxFuture
        // keeps this verifier usable by tonic's Send handler futures without
        // RawSql::execute's additional generic async lifetime boundary.
        sqlx::Executor::execute(
            &mut *tx,
            sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='60s'"),
        )
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_shape_deadlines", err.to_string())
        })?;
        let live: Option<(i64, String, String, bool, bool)> = sqlx::query_as(
            "SELECT c.oid::BIGINT,c.relkind::TEXT,c.relpersistence::TEXT,c.relrowsecurity,c.relforcerowsecurity
             FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname::TEXT=$1 AND c.relname::TEXT=$2")
            .bind(&table.schema).bind(&table.table).fetch_optional(&mut *tx).await.map_err(|err|
                catalog_admin_internal_status("reviewed_relation_shape", err.to_string()))?;
        let Some((live_oid, kind, persistence, rls, force_rls)) = live else {
            return Ok(Some("the kind, persistence or row-security flags"));
        };
        if !matches!(kind.as_str(), "r" | "p")
            || complete_shape
                && (kind
                    != if table.partition_strategy.is_empty() {
                        "r"
                    } else {
                        "p"
                    }
                    || persistence != if table.unlogged { "u" } else { "p" }
                    || rls != table.enable_rls
                    || force_rls != table.force_rls)
        {
            return Ok(Some("the kind, persistence or row-security flags"));
        }
        // PostgreSQL itself canonicalizes type modifiers and SQL expressions;
        // this avoids treating CURRENT_TIMESTAMP, casts, or SQL whitespace as
        // caller-asserted equality. Temporary definitions are rolled back and
        // no candidate defaults or row-policy predicates are evaluated.
        let temp_name = format!("udb_review_{}", Uuid::new_v4().simple());
        let temp_rel = format!("pg_temp.{}", qi_runtime(&temp_name));
        let mut definitions: Vec<String> = columns
            .iter()
            .map(|column| {
                let mut expected = (**column).clone();
                // The real table-level primary key makes its columns NOT NULL.
                expected.not_null |=
                    expected.is_primary || table.primary_key.contains(&expected.column_name);
                crate::generation::sql::render_column(&expected)
            })
            .collect();
        if complete_shape {
            // Use the canonical ordinary constraint grammar on the empty TEMP
            // relation. Its backing indexes establish PostgreSQL's effective
            // default opclasses, collation and immediate NULLS DISTINCT rules.
            for column in table
                .columns
                .iter()
                .filter(|column| column.unique && !column.is_primary)
            {
                // A partitioned table's unique key also holds the partition column.
                let key = crate::generation::sql::partition_aware_unique_columns(
                    table,
                    std::slice::from_ref(&column.column_name),
                );
                definitions.push(format!(
                    "UNIQUE ({})",
                    crate::generation::sql::quote_list(&key)
                ));
            }
            if !table.primary_key.is_empty() {
                definitions.push(format!(
                    "PRIMARY KEY ({})",
                    crate::generation::sql::quote_list(
                        &crate::generation::sql::partition_aware_unique_columns(
                            table,
                            &table.primary_key,
                        )
                    )
                ));
            }
            definitions.extend(
                table
                    .checks
                    .iter()
                    .map(|check| format!("CHECK ({})", check.expression)),
            );
        }
        sqlx::query(&format!(
            "CREATE TEMP TABLE {} ({}) ON COMMIT DROP",
            qi_runtime(&temp_name),
            definitions.join(",")
        ))
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_expected_shape_parse", err.to_string())
        })?;
        let temp_oid: i64 = sqlx::query_scalar("SELECT to_regclass($1)::OID::BIGINT")
            .bind(&temp_rel)
            .fetch_one(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_expected_shape_lookup", err.to_string())
            })?;
        let shape_sql = "SELECT i.indisvalid AS valid,i.indisready AS ready,i.indislive AS live,
                i.indisunique AS unique_index,i.indimmediate AS immediate,am.amname::TEXT AS method,
                i.indnkeyatts::INTEGER AS key_width,i.indnatts::INTEGER AS total_width,
                ARRAY(SELECT a.attname::TEXT FROM unnest(i.indkey::SMALLINT[]) WITH ORDINALITY k(attnum,pos)
                    JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
                    WHERE k.pos<=i.indnkeyatts ORDER BY k.pos) AS keys,
                ARRAY(SELECT a.attname::TEXT FROM unnest(i.indkey::SMALLINT[]) WITH ORDINALITY k(attnum,pos)
                    JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
                    WHERE k.pos>i.indnkeyatts ORDER BY k.pos) AS include_columns,
                COALESCE(pg_catalog.pg_get_expr(i.indpred,i.indrelid),'') AS predicate,
                ARRAY(SELECT k.pos::INTEGER FROM unnest(i.indkey::SMALLINT[]) WITH ORDINALITY k(attnum,pos)
                    WHERE k.attnum=0 ORDER BY k.pos) AS expression_positions,
                COALESCE(pg_catalog.pg_get_expr(i.indexprs,i.indrelid),'') AS expressions,i.indoption::TEXT AS key_options,
                i.indclass::TEXT AS operator_classes,i.indcollation::TEXT AS collations,
                COALESCE(x.reloptions,ARRAY[]::TEXT[]) AS parameters,
                COALESCE((to_jsonb(i)->>'indnullsnotdistinct')::BOOLEAN,false) AS nulls_not_distinct
                FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class x ON x.oid=i.indexrelid
                JOIN pg_catalog.pg_am am ON am.oid=x.relam
                WHERE i.indrelid::BIGINT=$1 AND ($2::TEXT IS NULL OR x.relname::TEXT=$2)";
        let column_rows:Vec<(i64,String,String,bool,String,i64,String)> = sqlx::query_as(
            "SELECT a.attrelid::BIGINT,a.attname::TEXT,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnotnull,
             COALESCE(pg_catalog.pg_get_expr(d.adbin,d.adrelid),''),a.attcollation::BIGINT,
             a.attidentity::TEXT||'/'||a.attgenerated::TEXT FROM pg_catalog.pg_attribute a
             LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
             WHERE a.attrelid::BIGINT=ANY($1) AND a.attnum>0 AND NOT a.attisdropped")
            .bind(vec![live_oid,temp_oid]).fetch_all(&mut *tx).await.map_err(|err|
                catalog_admin_internal_status("reviewed_column_shape",err.to_string()))?;
        for column in columns {
            let expected = column_rows
                .iter()
                .find(|row| row.0 == temp_oid && row.1 == column.column_name);
            let actual = column_rows
                .iter()
                .find(|row| row.0 == live_oid && row.1 == column.column_name);
            let (Some(expected), Some(actual)) = (expected, actual) else {
                return Ok(Some("the columns"));
            };
            // A serial column reads its own sequence, whose name differs between the two.
            let serial = column.auto_increment
                || matches!(
                    column.sql_type.trim().to_ascii_uppercase().as_str(),
                    "SERIAL" | "BIGSERIAL" | "SMALLSERIAL" | "SERIAL2" | "SERIAL4" | "SERIAL8"
                );
            let same_default = expected.4 == actual.4
                || serial && expected.4.starts_with("nextval(") && actual.4.starts_with("nextval(");
            if !same_default
                || (
                    expected.2.as_str(),
                    expected.3,
                    expected.5,
                    expected.6.as_str(),
                ) != (actual.2.as_str(), actual.3, actual.5, actual.6.as_str())
            {
                return Ok(Some("the columns"));
            }
        }
        if complete_shape {
            let checks: Vec<(i64, String, bool)> = sqlx::query_as(
                "SELECT conrelid::BIGINT,pg_catalog.pg_get_expr(conbin,conrelid),convalidated
                 FROM pg_catalog.pg_constraint WHERE conrelid::BIGINT=ANY($1) AND contype='c'",
            )
            .bind(vec![live_oid, temp_oid])
            .fetch_all(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_check_shape", err.to_string())
            })?;
            // The live rule may have been restored from a dump, which re-parses
            // PostgreSQL's own rendering and can render the same rule differently
            // from a fresh parse of the declared one. Both sides are compared by
            // their canonical key, which absorbs PostgreSQL's rewriting only.
            let canonical = crate::generation::manifest::canonical_check_expression;
            let mut expected_checks: Vec<String> = checks
                .iter()
                .filter(|row| row.0 == temp_oid)
                .map(|row| canonical(&row.1))
                .collect();
            let mut live_checks: Vec<String> = checks
                .iter()
                .filter(|row| row.0 == live_oid && row.2)
                .map(|row| canonical(&row.1))
                .collect();
            // A rule counts once: a table built with an inline CHECK holds it under two
            // names until a migration replaces it.
            expected_checks.sort();
            expected_checks.dedup();
            live_checks.sort();
            live_checks.dedup();
            if expected_checks != live_checks
                || checks.iter().any(|row| row.0 == live_oid && !row.2)
            {
                return Ok(Some("the CHECK rules"));
            }
            // A matching key list alone is insufficient: deferred constraints,
            // alternate opclasses, INCLUDE columns and NULLS NOT DISTINCT have
            // different semantics from the canonical column UNIQUE/PRIMARY KEY.
            let constraints: Vec<(i64, String, String, bool, bool, bool, bool, bool)> = sqlx::query_as(
                "SELECT c.conrelid::BIGINT,c.contype::TEXT,COALESCE(x.relname::TEXT,''),
                 c.condeferrable,c.condeferred,COALESCE(i.indisprimary,false),c.convalidated,
                 COALESCE((to_jsonb(c)->>'conenforced')::BOOLEAN,true)
                 FROM pg_catalog.pg_constraint c
                 LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=c.conindid AND i.indrelid=c.conrelid
                 LEFT JOIN pg_catalog.pg_class x ON x.oid=i.indexrelid
                 WHERE c.conrelid::BIGINT=ANY($1) AND c.contype IN ('p','u')",
            )
            .bind(vec![live_oid, temp_oid])
            .fetch_all(&mut *tx)
            .await
            .map_err(|err| catalog_admin_internal_status("reviewed_constraint_shape", err.to_string()))?;
            // One snapshot covers every actual index; equality below also
            // requires the canonical unique flag. Avoid a separate round trip
            // for each existing index on an affected table.
            let actual_index_shapes: Vec<ReviewedIndexShape> = sqlx::query_as(shape_sql)
                .bind(live_oid)
                .bind(None::<&str>)
                .fetch_all(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_unique_column_shape", err.to_string())
                })?;
            for expected_constraint in constraints
                .iter()
                .filter(|row| row.0 == temp_oid && row.1 == "u")
            {
                let expected: ReviewedIndexShape = sqlx::query_as(shape_sql)
                    .bind(temp_oid)
                    .bind(&expected_constraint.2)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|err| {
                        catalog_admin_internal_status(
                            "reviewed_expected_unique_column_shape",
                            err.to_string(),
                        )
                    })?;
                // The SQL renderer may substitute an equivalent full unique
                // index for a column constraint. Compare its enforcement shape,
                // retaining that established behavior without accepting a
                // partial/custom/deferred index as an ordinary UNIQUE promise.
                if !actual_index_shapes
                    .iter()
                    .any(|actual| actual.matches_ordinary_constraint(&expected))
                {
                    return Ok(Some("the unique columns"));
                }
            }
            let expected_primary = constraints
                .iter()
                .find(|row| row.0 == temp_oid && row.1 == "p");
            let actual_primary = constraints
                .iter()
                .find(|row| row.0 == live_oid && row.1 == "p");
            match (expected_primary, actual_primary) {
                (None, None) => {}
                (Some(expected_constraint), Some(actual_constraint)) => {
                    if actual_constraint.3
                        || actual_constraint.4
                        || !actual_constraint.5
                        || !actual_constraint.6
                        || !actual_constraint.7
                        || actual_constraint.2.is_empty()
                    {
                        return Ok(Some("the primary key"));
                    }
                    let expected: ReviewedIndexShape = sqlx::query_as(shape_sql)
                        .bind(temp_oid)
                        .bind(&expected_constraint.2)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(|err| {
                            catalog_admin_internal_status(
                                "reviewed_expected_primary_key_shape",
                                err.to_string(),
                            )
                        })?;
                    let actual: Option<ReviewedIndexShape> = sqlx::query_as(shape_sql)
                        .bind(live_oid)
                        .bind(&actual_constraint.2)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(|err| {
                            catalog_admin_internal_status(
                                "reviewed_primary_key_shape",
                                err.to_string(),
                            )
                        })?;
                    if !actual
                        .as_ref()
                        .is_some_and(|actual| actual.matches_ordinary_constraint(&expected))
                    {
                        return Ok(Some("the primary key"));
                    }
                }
                _ => return Ok(Some("the primary key")),
            }
            // Resolve both column arrays through their own relation authority;
            // a constraint name or deparsed REFERENCES string cannot establish
            // ordered keys, actions, deferrability or effective enforcement.
            let foreign_keys:Vec<(String,Vec<String>,String,String,Vec<String>,String,String,String,bool,bool,bool,bool,bool,bool)> = sqlx::query_as(
                "SELECT c.conname::TEXT,
                 ARRAY(SELECT a.attname::TEXT FROM unnest(c.conkey) WITH ORDINALITY k(attnum,pos)
                     JOIN pg_catalog.pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum ORDER BY k.pos),
                 n.nspname::TEXT,r.relname::TEXT,
                 ARRAY(SELECT a.attname::TEXT FROM unnest(c.confkey) WITH ORDINALITY k(attnum,pos)
                     JOIN pg_catalog.pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.attnum ORDER BY k.pos),
                 c.confmatchtype::TEXT,c.confupdtype::TEXT,c.confdeltype::TEXT,
                 c.condeferrable,c.condeferred,c.convalidated,
                 COALESCE((to_jsonb(c)->>'conenforced')::BOOLEAN,true),
                 EXISTS(SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgconstraint=c.oid)
                     AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgconstraint=c.oid
                                    AND g.tgenabled NOT IN ('O','A')),
                 COALESCE((to_jsonb(c)->'confdelsetcols')='null'::JSONB,true)
                 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class r ON r.oid=c.confrelid
                 JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE c.conrelid::BIGINT=$1 AND c.contype='f'")
                .bind(live_oid).fetch_all(&mut *tx).await.map_err(|err|
                    catalog_admin_internal_status("reviewed_foreign_key_shape",err.to_string()))?;
            if foreign_keys.len() != table.foreign_keys.len() {
                return Ok(Some("the foreign keys"));
            }
            for foreign_key in &table.foreign_keys {
                let name = crate::generation::sql::derive_fk_name(&table.table, foreign_key);
                let Some(actual) = foreign_keys.iter().find(|row| row.0 == name) else {
                    return Ok(Some("the foreign keys"));
                };
                if actual.1 != foreign_key.columns
                    || actual.2 != foreign_key.ref_schema
                    || actual.3 != foreign_key.ref_table
                    || actual.4 != foreign_key.ref_columns
                    || actual.5 != "s"
                    || actual.6 != foreign_key_action(&foreign_key.on_update)?
                    || actual.7 != foreign_key_action(&foreign_key.on_delete)?
                    || actual.8 != foreign_key.deferrable
                    || actual.9 != foreign_key.initially_deferred
                    || !actual.10
                    || !actual.11
                    || !actual.12
                    || !actual.13
                {
                    return Ok(Some("the foreign keys"));
                }
            }
            if !table.partition_strategy.is_empty() {
                let key: Option<(String, Vec<String>)> = sqlx::query_as(
                    "SELECT CASE p.partstrat WHEN 'l' THEN 'LIST' WHEN 'h' THEN 'HASH' ELSE 'RANGE' END,
                     ARRAY(SELECT a.attname::TEXT FROM unnest(p.partattrs::SMALLINT[]) WITH ORDINALITY k(attnum,pos)
                         JOIN pg_catalog.pg_attribute a ON a.attrelid=p.partrelid AND a.attnum=k.attnum ORDER BY k.pos)
                     FROM pg_catalog.pg_partitioned_table p WHERE p.partrelid::BIGINT=$1",
                )
                .bind(live_oid)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_partition_shape", err.to_string())
                })?;
                let expected =
                    crate::generation::sql::normalize_partition_strategy(&table.partition_strategy);
                if !key.is_some_and(|(strategy, columns)| {
                    strategy == expected && columns == [table.partition_column.trim()]
                }) {
                    return Ok(Some("the partitioning"));
                }
            }
            // The declared trigger is created on the empty temporary table, so PostgreSQL
            // renders both definitions; the relation they are on is the only difference.
            for trigger in &table.triggers {
                let mut expected = trigger.clone();
                expected.schema = "pg_temp".to_string();
                expected.table = temp_name.clone();
                sqlx::Executor::execute(
                    &mut *tx,
                    sqlx::raw_sql(&crate::generation::sql::render_trigger(&expected)),
                )
                .await
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "reviewed_expected_trigger_parse",
                        err.to_string(),
                    )
                })?;
            }
            if !table.triggers.is_empty() {
                let triggers: Vec<(i64, String, String, String)> = sqlx::query_as(
                    "SELECT g.tgrelid::BIGINT,g.tgname::TEXT,g.tgenabled::TEXT,
                     replace(replace(pg_catalog.pg_get_triggerdef(g.oid),
                         ' ON '||quote_ident(n.nspname)||'.'||quote_ident(c.relname)||' ',' ON _ '),
                         ' ON pg_temp.'||quote_ident(c.relname)||' ',' ON _ ')
                     FROM pg_catalog.pg_trigger g JOIN pg_catalog.pg_class c ON c.oid=g.tgrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                     WHERE g.tgrelid::BIGINT=ANY($1) AND NOT g.tgisinternal",
                )
                .bind(vec![live_oid, temp_oid])
                .fetch_all(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_trigger_shape", err.to_string())
                })?;
                for trigger in &table.triggers {
                    let expected = triggers
                        .iter()
                        .find(|row| row.0 == temp_oid && row.1 == trigger.name);
                    let actual = triggers
                        .iter()
                        .find(|row| row.0 == live_oid && row.1 == trigger.name);
                    if !matches!((expected,actual),(Some(e),Some(a)) if matches!(a.2.as_str(),"O"|"A") && e.3==a.3)
                    {
                        return Ok(Some("the triggers"));
                    }
                }
            }
            for policy in &table.rls_policies {
                let command = match policy.command.trim().to_ascii_uppercase().as_str() {
                    "" | "ALL" => "ALL",
                    "SELECT" => "SELECT",
                    "INSERT" => "INSERT",
                    "UPDATE" => "UPDATE",
                    "DELETE" => "DELETE",
                    _ => {
                        return Err(refusal(
                            "reviewed_policy_invalid",
                            "candidate policy has an invalid command",
                        ));
                    }
                };
                let using = if policy.using_expression.is_empty() {
                    String::new()
                } else {
                    format!(" USING ({})", policy.using_expression)
                };
                let check = if policy.with_check.is_empty() {
                    String::new()
                } else {
                    format!(" WITH CHECK ({})", policy.with_check)
                };
                sqlx::query(&format!(
                    "CREATE POLICY {} ON {temp_rel} AS {} FOR {command}{using}{check}",
                    qi_runtime(&policy.name),
                    if policy.permissive {
                        "PERMISSIVE"
                    } else {
                        "RESTRICTIVE"
                    }
                ))
                .execute(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_expected_policy_parse", err.to_string())
                })?;
            }
            let policies:Vec<(i64,String,String,bool,bool,String,String)> = sqlx::query_as(
                "SELECT polrelid::BIGINT,polname::TEXT,polcmd::TEXT,polpermissive,polroles=ARRAY[0::OID],
                 COALESCE(pg_catalog.pg_get_expr(polqual,polrelid),''),COALESCE(pg_catalog.pg_get_expr(polwithcheck,polrelid),'')
                 FROM pg_catalog.pg_policy WHERE polrelid::BIGINT=ANY($1)")
                .bind(vec![live_oid,temp_oid]).fetch_all(&mut *tx).await.map_err(|err|
                    catalog_admin_internal_status("reviewed_row_policy_shape",err.to_string()))?;
            // An extra permissive policy changes the OR union and is not exact
            // target authority even if all expected policy names are present.
            if policies.iter().filter(|row| row.0 == live_oid).count() != table.rls_policies.len() {
                return Ok(Some("the row policies"));
            }
            for policy in &table.rls_policies {
                let expected = policies
                    .iter()
                    .find(|row| row.0 == temp_oid && row.1 == policy.name);
                let actual = policies
                    .iter()
                    .find(|row| row.0 == live_oid && row.1 == policy.name);
                if !matches!((expected,actual),(Some(e),Some(a)) if e.2==a.2 && e.3==a.3 && e.4==a.4 && e.5==a.5 && e.6==a.6)
                {
                    return Ok(Some("the row policies"));
                }
            }
        }
        // Build the canonical desired index on the parsed empty TEMP table.
        // PostgreSQL resolves predicates, key options, operator classes and
        // collations in the same database as the actual target. A matching name
        // and column list alone cannot authorize a pre-applied receipt.
        for index in indexes {
            let live_name = crate::generation::sql::derive_index_name(table, index);
            let mut expected_table = table.clone();
            expected_table.schema = "pg_temp".to_string();
            expected_table.table = temp_name.clone();
            let mut expected_index = (**index).clone();
            expected_index.name = format!("udb_review_index_{}", Uuid::new_v4().simple());
            let expected_sql =
                crate::generation::sql::render_index_in_tx(&expected_table, &expected_index);
            sqlx::Executor::execute(&mut *tx, sqlx::raw_sql(&expected_sql))
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_expected_index_parse", err.to_string())
                })?;
            let expected: ReviewedIndexShape = sqlx::query_as(shape_sql)
                .bind(temp_oid)
                .bind(&expected_index.name)
                .fetch_one(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_expected_index_shape", err.to_string())
                })?;
            let actual: Option<ReviewedIndexShape> = sqlx::query_as(shape_sql)
                .bind(live_oid)
                .bind(&live_name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status("reviewed_index_shape", err.to_string())
                })?;
            if actual.as_ref() != Some(&expected) {
                return Ok(Some("the indexes"));
            }
        }
        tx.rollback().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_expected_shape_rollback", err.to_string())
        })?;
        Ok(None)
    }

    pub(super) async fn record_verified_preapplied_catalog(
        &self,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        pool: &PgPool,
        control_connection: &mut sqlx::PgConnection,
    ) -> Result<(), tonic::Status> {
        if has_opaque_sql(plan) {
            return Ok(());
        }
        let mut target_connection =
            if super::accessors::postgres_pools_share_connections(self.pg_pool()?, pool) {
                None
            } else {
                Some(pool.acquire().await.map_err(|err| {
                    catalog_admin_internal_status("reviewed_target_ledger_acquire", err.to_string())
                })?)
            };
        let connection = match target_connection.as_mut() {
            Some(connection) => &mut **connection,
            None => control_connection,
        };
        sqlx::Executor::execute(
            &mut *connection,
            crate::control::tracker::DDL_SCHEMA_MIGRATIONS,
        )
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_target_ledger_bootstrap", err.to_string())
        })?;
        if self
            .reviewed_target_difference_on_connection(plan, connection)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let mut tx = sqlx::Connection::begin(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_native_verification_begin", err.to_string())
            })?;
        for artifact in native_artifacts(id, plan) {
            // This is an actual broker verification receipt, explicitly tagged
            // VERIFIED. It does not assert that the broker executed external DDL.
            sqlx::query("INSERT INTO public.schema_migrations(filename,checksum,state,migration_kind,proto_manifest_checksum,source_schema,source_table,operation_kind)
                VALUES($1,$2,'applied','reviewed_native_verification',$3,$4,$5,'verified_preapplied') ON CONFLICT(filename) DO NOTHING")
                .bind(&artifact.rel_path).bind(artifact_content_checksum(&artifact.content)).bind(&plan.target_schema_checksum_sha256)
                .bind(&artifact.schema).bind(&artifact.table).execute(&mut *tx).await.map_err(|err| catalog_admin_internal_status("reviewed_native_verification_store",err.to_string()))?;
        }
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_native_verification_commit", err.to_string())
        })?;
        Ok(())
    }

    pub(super) async fn complete_reviewed_catalog_application(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        pool: &PgPool,
        actor: &str,
    ) -> Result<(), tonic::Status> {
        require_reviewed_identity(&plan.tenant_id, actor)?;
        if let Some(difference) = self
            .reviewed_target_difference(plan, pool, &mut **tx)
            .await?
        {
            return Err(refusal(
                "reviewed_target_verification_failed",
                format!("native applied target does not exactly verify: {difference}"),
            ));
        }
        sqlx::query(&format!(
            "UPDATE {} SET applied_by=$2 WHERE run_id=$1 AND applied_by=''",
            relation()
        ))
        .bind(id)
        .bind(actor)
        .execute(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_application_actor", err.to_string())
        })?;
        let evidence = self
            .reviewed_application_evidence(tx, id, plan, pool)
            .await?;
        let rows = sqlx::query(&format!("UPDATE {} SET applied_operations_hash=$2,application_evidence_sha256=$3,applied_at=NOW() WHERE run_id=$1 AND approved_by<>'' AND approved_at IS NOT NULL",relation()))
            .bind(id).bind(&plan.operations_hash).bind(evidence).execute(&mut **tx).await.map_err(|err| catalog_admin_internal_status("reviewed_application_complete",err.to_string()))?;
        if rows.rows_affected() != 1 {
            return Err(refusal(
                "reviewed_approval_missing",
                "durable approved candidate disappeared before completion",
            ));
        }
        Ok(())
    }

    async fn reviewed_application_evidence(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        pool: &PgPool,
    ) -> Result<String, tonic::Status> {
        let config = SystemCatalogConfig::default();
        let phases:(i64,i64) = sqlx::query_as(&format!(
            "SELECT COUNT(*)::BIGINT,COUNT(*) FILTER(WHERE status='completed' AND phase IN ('prepare','backfill','validate','switch','cleanup'))::BIGINT FROM {} WHERE run_id=$1",
            migration_phase_ledger_relation(&config)))
            .bind(id.to_string()).fetch_one(&mut **tx).await.map_err(|err|
                catalog_admin_internal_status("reviewed_phase_evidence",err.to_string()))?;
        if phases != (5, 5) {
            return Err(refusal(
                "reviewed_application_incomplete",
                "all five native migration phases must have durable completed evidence",
            ));
        }
        let actor: String = sqlx::query_scalar(&format!(
            "SELECT applied_by FROM {} WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("reviewed_application_actor", err.to_string())
        })?;
        if actor.is_empty() {
            return Err(refusal(
                "reviewed_application_incomplete",
                "native application has no verified completing actor",
            ));
        }
        let rows:Vec<(i32,String,serde_json::Value)> = sqlx::query_as(&format!(
            "SELECT operation_index,status,payload_json FROM {} WHERE run_id=$1 ORDER BY operation_index",config.migration_op_ledger_relation()))
            .bind(id).fetch_all(&mut **tx).await.map_err(|err| catalog_admin_internal_status("reviewed_application_ledger_verify",err.to_string()))?;
        let artifacts = native_artifacts(id, plan);
        if rows.len() != artifacts.len() {
            return Err(refusal(
                "reviewed_application_incomplete",
                "native ledger is incomplete",
            ));
        }
        let mut proofs = Vec::new();
        for (index, ((position, status, payload), artifact)) in
            rows.iter().zip(&artifacts).enumerate()
        {
            if *position != index as i32
                || !matches!(status.as_str(), "APPLIED" | "VERIFIED" | "SKIPPED")
                || reviewed_sql_artifact(payload)? != *artifact
                || !if super::accessors::postgres_pools_share_connections(self.pg_pool()?, pool) {
                    self.reviewed_artifact_applied_on_connection(&mut **tx, payload)
                        .await?
                } else {
                    self.reviewed_artifact_applied(pool, payload).await?
                }
            {
                return Err(refusal(
                    "reviewed_application_incomplete",
                    "native target/application receipt is incomplete or mismatched",
                ));
            }
            proofs.push(
                serde_json::json!({"index":position,"status":status,"filename":artifact.rel_path,
                "checksum":artifact_content_checksum(&artifact.content)}),
            );
        }
        let raw = serde_json::to_vec(&proofs).map_err(|err| {
            catalog_admin_internal_status("reviewed_application_encode", err.to_string())
        })?;
        Ok(catalog_request_fingerprint(&[
            b"REVIEWED_NATIVE_APPLICATION_V1",
            id.as_bytes(),
            plan.operations_hash.as_bytes(),
            plan.target_manifest_integrity_sha256.as_bytes(),
            plan.target_provenance_sha256.as_bytes(),
            actor.as_bytes(),
            &raw,
        ]))
    }

    /// The reviewed transitions applied and staged since a schema recorded after `older` (its
    /// checksum) first came into use, as `run (project)`. A release before 0.6.32 derives their plans anew at
    /// every start and refuses what it does not know.
    pub(crate) async fn reviewed_transitions_since_schema(
        &self,
        older: &str,
    ) -> Result<Vec<String>, tonic::Status> {
        let failed = |err: sqlx::Error| {
            catalog_admin_internal_status("reviewed_transitions_since", err.to_string())
        };
        let pool = self.pg_pool()?;
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(relation())
            .fetch_one(pool)
            .await
            .map_err(failed)?;
        if !present {
            return Ok(Vec::new());
        }
        let ledger = super::catalog_sql::ledger_relation(
            &self.config.migration.ledger_schema,
            "proto_schema_versions",
        );
        sqlx::query_scalar(&format!(
            "SELECT t.run_id::TEXT || ' (project ' || t.project_id || ')' FROM {} t \
             WHERE t.staged_catalog_id IS NOT NULL AND t.applied_at >= \
                (SELECT MIN(s.generated_at) FROM {ledger} s WHERE s.applied_at > \
                    (SELECT o.applied_at FROM {ledger} o WHERE o.manifest_checksum = $1)) \
             ORDER BY t.applied_at",
            relation()
        ))
        .bind(older)
        .fetch_all(pool)
        .await
        .map_err(failed)
    }

    /// Stored catalogs whose baseline row is gone. A broker before 0.6.33 judges every
    /// one of them at its start and refuses to start on the first.
    pub(crate) async fn catalogs_without_baseline(&self) -> Result<Vec<String>, tonic::Status> {
        let failed = |err: sqlx::Error| {
            catalog_admin_internal_status("catalogs_without_baseline", err.to_string())
        };
        let pool = self.pg_pool()?;
        let versions = crate::runtime::system::SystemCatalogConfig::default()
            .catalog_versions_relation();
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&versions)
            .fetch_one(pool)
            .await
            .map_err(failed)?;
        if !present {
            return Ok(Vec::new());
        }
        sqlx::query_scalar(&format!(
            "SELECT format('the %s catalog %s (version %L) of project %L needs %s', \
                    v.status, v.catalog_id, v.version, v.project_id, \
                    v.validated_against_catalog_id) \
             FROM {versions} v \
             WHERE v.validated_against_catalog_id IS NOT NULL \
               AND v.compatibility_evidence_sha256 <> '' \
               AND NOT EXISTS (SELECT 1 FROM {versions} b \
                   WHERE b.catalog_id = v.validated_against_catalog_id \
                     AND b.project_id = v.project_id) \
             ORDER BY v.created_at"
        ))
        .fetch_all(pool)
        .await
        .map_err(failed)
    }

    /// Rewords the changes of a stored plan, as if another release had made it.
    #[cfg(test)]
    pub(crate) async fn reword_reviewed_plan(&self, run_id: &str) {
        let id = parse_migration_run_id(run_id).expect("run id");
        let mut tx = self.pg_pool().expect("pool").begin().await.expect("begin");
        let mut plan = self
            .load_reviewed_plan(&mut tx, id)
            .await
            .expect("load the plan")
            .expect("the plan");
        for change in &mut plan.changes {
            change.reason.push_str(" (in other words)");
        }
        sqlx::query(&format!(
            "UPDATE {} SET plan_json=$2::JSONB,plan_integrity_sha256=$3 WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .bind(serde_json::to_value(&plan).expect("encode"))
        .bind(plan_integrity(&plan).expect("integrity"))
        .execute(&mut *tx)
        .await
        .expect("store the reworded plan");
        tx.commit().await.expect("commit");
    }

    /// What a planned reviewed transition would do, for the person who approves it: every
    /// change with its safety class, and the exact SQL. A dropped row policy also names the
    /// policies the table keeps. Reads the stored plan, changes nothing.
    pub async fn reviewed_transition_sql(&self, run_id: &str) -> Result<String, tonic::Status> {
        let id = parse_migration_run_id(run_id)?;
        let mut tx =
            self.pg_pool()?.begin().await.map_err(|err| {
                catalog_admin_internal_status("reviewed_sql_begin", err.to_string())
            })?;
        let plan = self.load_reviewed_plan(&mut tx, id).await?.ok_or_else(|| {
            refusal(
                "reviewed_plan_missing",
                "no reviewed transition has this run",
            )
        })?;
        tx.rollback().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_sql_rollback", err.to_string())
        })?;
        Ok(plan_text(id, &plan))
    }

    /// Rebuild the receipts of a completed reviewed transition whose rows were cleared from
    /// `public.schema_migrations`. Every start re-proves the active transition from them, so
    /// without them the broker refuses to start. Each receipt is regenerated from the stored
    /// plan, and they are kept only if they reproduce the transition's stored application
    /// evidence, which commits to every filename and checksum. Otherwise nothing is written.
    /// Returns how many receipts were restored.
    pub async fn restore_reviewed_transition_receipts(
        &self,
        run_id: &str,
    ) -> Result<usize, tonic::Status> {
        let id = parse_migration_run_id(run_id)?;
        let control = self.pg_pool()?.clone();
        let mut tx = control.begin().await.map_err(|err| {
            catalog_admin_internal_status("restore_receipts_begin", err.to_string())
        })?;
        let plan = self.load_reviewed_plan(&mut tx, id).await?.ok_or_else(|| {
            refusal(
                "reviewed_plan_missing",
                "no reviewed transition has this run",
            )
        })?;
        let stored: String = sqlx::query_scalar(&format!(
            "SELECT application_evidence_sha256 FROM {} WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("restore_receipts_evidence", err.to_string())
        })?;
        if stored.is_empty() {
            return Err(refusal(
                "reviewed_application_incomplete",
                "this transition never completed its application, so it has no receipts to restore",
            ));
        }
        let target = self
            .project_postgres_write_target_on_connection(
                &plan.project_id,
                Some(&plan.target_instance),
                Some(&mut *tx),
            )
            .await?;
        if !self.bound_to_target(&mut *tx, id, &plan, &target).await? {
            return Err(target_moved(
                id,
                "the transition's routed target changed, so its receipts cannot be restored",
            ));
        }
        let artifacts = native_artifacts(id, &plan);
        let insert = |artifact: &crate::generation::sql::GeneratedArtifact| {
            sqlx::query(
                "INSERT INTO public.schema_migrations \
                 (filename, checksum, state, migration_kind, source_schema, source_table, operation_kind) \
                 VALUES ($1, $2, 'applied', $3, $4, $5, $3) ON CONFLICT (filename) DO NOTHING",
            )
            .bind(artifact.rel_path.clone())
            .bind(artifact_content_checksum(&artifact.content))
            .bind(artifact.kind.clone())
            .bind(artifact.schema.clone())
            .bind(artifact.table.clone())
        };
        let shared = super::accessors::postgres_pools_share_connections(&control, &target.pool);
        let mut restored = 0usize;
        if shared {
            for artifact in &artifacts {
                restored += insert(artifact)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| {
                        catalog_admin_internal_status("restore_receipts_write", err.to_string())
                    })?
                    .rows_affected() as usize;
            }
        } else {
            let mut target_tx = target.pool.begin().await.map_err(|err| {
                catalog_admin_internal_status("restore_receipts_target_begin", err.to_string())
            })?;
            for artifact in &artifacts {
                restored += insert(artifact)
                    .execute(&mut *target_tx)
                    .await
                    .map_err(|err| {
                        catalog_admin_internal_status("restore_receipts_write", err.to_string())
                    })?
                    .rows_affected() as usize;
            }
            target_tx.commit().await.map_err(|err| {
                catalog_admin_internal_status("restore_receipts_target_commit", err.to_string())
            })?;
        }
        let rebuilt = self
            .reviewed_application_evidence(&mut tx, id, &plan, &target.pool)
            .await;
        if !matches!(&rebuilt, Ok(evidence) if *evidence == stored) {
            if !shared {
                // Take back exactly what this call wrote on the separate target.
                let filenames: Vec<String> = artifacts
                    .iter()
                    .map(|artifact| artifact.rel_path.clone())
                    .collect();
                let _ = sqlx::query(
                    "DELETE FROM public.schema_migrations WHERE filename = ANY($1) \
                     AND migration_kind <> 'reviewed_native_verification'",
                )
                .bind(&filenames)
                .execute(&target.pool)
                .await;
            }
            return Err(match rebuilt {
                Err(status) => status,
                Ok(_) => refusal(
                    "reviewed_application_evidence_mismatch",
                    "receipts rebuilt from the stored plan do not reproduce the transition's \
                     stored evidence; nothing was written",
                ),
            });
        }
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status("restore_receipts_commit", err.to_string())
        })?;
        Ok(restored)
    }

    /// Move a completed reviewed transition to the database it now runs on. The transition is
    /// bound to its routing and the database's UDB identity, which a recreated container or a
    /// restore of the same data keeps, so this is needed only for a copy made before the
    /// identity existed or for a different database. It moves the transition only when the
    /// database proves it holds the transition: its receipts in `public.schema_migrations`
    /// reproduce the stored application evidence (the proof every start accepts, which holds
    /// after later changes moved the schema on), or, when they do not, the database still holds
    /// the reviewed schema exactly. It records who moved it, why, and from what. A binding an
    /// earlier release made to this database's unchanged address is moved to the identity
    /// without a proof. Returns the bindings it moved between, or `None` when the transition is
    /// already bound to this database.
    pub async fn rebind_reviewed_transition_target(
        &self,
        run_id: &str,
        actor: &str,
        reason: &str,
    ) -> Result<Option<(String, String)>, tonic::Status> {
        let id = parse_migration_run_id(run_id)?;
        if actor.trim().is_empty() || reason.trim().is_empty() {
            return Err(refusal(
                "reviewed_rebind_unattributed",
                "a rebind records who moved the transition and why: give --actor and --reason",
            ));
        }
        self.ensure_catalog_transition_storage().await?;
        let control = self.pg_pool()?.clone();
        let mut tx = control
            .begin()
            .await
            .map_err(|err| catalog_admin_internal_status("rebind_target_begin", err.to_string()))?;
        let plan = self.load_reviewed_plan(&mut tx, id).await?.ok_or_else(|| {
            refusal(
                "reviewed_plan_missing",
                "no reviewed transition has this run",
            )
        })?;
        let completed: bool = sqlx::query_scalar(&format!(
            "SELECT application_evidence_sha256<>'' AND applied_at IS NOT NULL FROM {} \
             WHERE run_id=$1 FOR UPDATE",
            relation()
        ))
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("rebind_target_state", err.to_string()))?;
        if !completed {
            return Err(refusal(
                "reviewed_application_incomplete",
                "this transition never completed its application; plan it again on this database",
            ));
        }
        let target = self
            .project_postgres_write_target_on_connection(
                &plan.project_id,
                Some(&plan.target_instance),
                Some(&mut *tx),
            )
            .await?;
        let bound = self.bound_target_provenance(&mut *tx, id, &plan).await?;
        match target.binding_of(&bound) {
            Ok(super::accessors::TargetBindingMatch::Identity) => return Ok(None),
            Ok(super::accessors::TargetBindingMatch::LegacyAddress) => {
                self.record_identity_upgrade(&mut *tx, id, &bound, &target.provenance_sha256)
                    .await?;
                tx.commit().await.map_err(|err| {
                    catalog_admin_internal_status("rebind_target_commit", err.to_string())
                })?;
                return Ok(Some((bound, target.provenance_sha256)));
            }
            Err(super::accessors::TargetMoved) => {}
        }
        let proof = self.rebind_proof(&mut tx, id, &plan, &target).await?;
        sqlx::query(&format!(
            "INSERT INTO {}(run_id,from_provenance_sha256,to_provenance_sha256,rebound_by,reason) \
             VALUES($1,$2,$3,$4,$5)",
            rebind_relation()
        ))
        .bind(id)
        .bind(&bound)
        .bind(&target.provenance_sha256)
        .bind(actor.trim())
        .bind(reason.trim())
        .execute(&mut *tx)
        .await
        .map_err(|err| catalog_admin_internal_status("rebind_target_write", err.to_string()))?;
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status("rebind_target_commit", err.to_string())
        })?;
        tracing::warn!(
            run_id = %id,
            from = %bound,
            to = %target.provenance_sha256,
            actor = actor.trim(),
            reason = reason.trim(),
            proof = proof,
            "reviewed catalog transition moved to the database it now runs on"
        );
        Ok(Some((bound, target.provenance_sha256)))
    }

    /// What proves `target` holds completed transition `id`: `"receipts"` when its receipts
    /// reproduce the stored application evidence, `"schema"` when they do not but the database
    /// holds the reviewed schema exactly. Otherwise the refusal says what is missing.
    async fn rebind_proof(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
        plan: &ReviewedCatalogPlan,
        target: &ProjectPostgresWriteTarget,
    ) -> Result<&'static str, tonic::Status> {
        let stored: String = sqlx::query_scalar(&format!(
            "SELECT application_evidence_sha256 FROM {} WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| catalog_admin_internal_status("rebind_target_evidence", err.to_string()))?;
        match self
            .reviewed_application_evidence(tx, id, plan, &target.pool)
            .await
        {
            Ok(evidence) if evidence == stored => return Ok("receipts"),
            Err(status) if status.code() == tonic::Code::Internal => return Err(status),
            // Missing or mismatched receipts: the reviewed schema may still prove it.
            _ => {}
        }
        if self
            .reviewed_target_difference(plan, &target.pool, &mut **tx)
            .await?
            .is_none()
        {
            return Ok("schema");
        }
        let filenames: Vec<String> = native_artifacts(id, plan)
            .into_iter()
            .map(|artifact| artifact.rel_path)
            .collect();
        let count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM public.schema_migrations WHERE filename = ANY($1)",
        )
        .bind(&filenames);
        let receipts =
            if super::accessors::postgres_pools_share_connections(self.pg_pool()?, &target.pool) {
                count.fetch_one(&mut **tx).await
            } else {
                count.fetch_one(&target.pool).await
            }
            .map_err(|err| {
                catalog_admin_internal_status("rebind_target_receipts", err.to_string())
            })?;
        Err(refusal(
            "reviewed_target_verification_failed",
            if receipts == 0 {
                format!(
                    "this database has none of the transition's receipts in \
                     public.schema_migrations and does not hold its reviewed schema, so nothing \
                     proves it holds the transition; nothing was written. Restore \
                     public.schema_migrations with the rest of the data (`udb catalog \
                     restore-receipts --run {id}` rebuilds the receipts, but only on the \
                     database the transition is bound to), or plan the change again on this \
                     database"
                )
            } else {
                "the transition's receipts on this database do not reproduce its stored \
                 application evidence, and the database does not hold its reviewed schema, so \
                 it is not the database the transition ran on; nothing was written. Plan the \
                 change again on this database"
                    .to_string()
            },
        ))
    }

    pub(super) async fn reviewed_catalog_compatibility_evidence(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        operation: &'static str,
        tenant: &str,
        project: &str,
        run_id: &str,
        staged: Option<Uuid>,
        level: &str,
        base_id: Option<Uuid>,
        base_integrity: &str,
        base_manifest: Option<&CatalogManifest>,
        target_version: &str,
        target_integrity: &str,
        target: &CatalogManifest,
        require_base: bool,
    ) -> Result<String, tonic::Status> {
        let id = parse_migration_run_id(run_id)?;
        let plan = self
            .load_reviewed_plan(tx, id)
            .await?
            .ok_or_else(|| refusal("reviewed_plan_missing", "reviewed candidate is absent"))?;
        if tenant.trim().is_empty() || plan.tenant_id != tenant || plan.project_id != project {
            return Err(refusal(
                "reviewed_scope_mismatch",
                "reviewed evidence belongs to a different tenant/project",
            ));
        }
        if level != "backward"
            || !catalog_transition_is_compatible(
                level,
                &plan.expected_active_catalog_version,
                target_version,
            )
            || target_integrity != plan.target_manifest_integrity_sha256
            || target != &plan.target_manifest
        {
            return Err(refusal(
                "reviewed_target_mismatch",
                "reviewed workflow requires backward mode and the exact immutable candidate",
            ));
        }
        if require_base {
            if base_id != Some(plan.expected_active_catalog_id)
                || base_integrity != plan.expected_active_manifest_integrity_sha256
            {
                return Err(refusal(
                    "reviewed_base_changed",
                    "ACTIVE catalog changed after candidate planning",
                ));
            }
            let base = base_manifest
                .ok_or_else(|| refusal("reviewed_base_changed", "exact catalog base is absent"))?;
            // A start re-proves transitions that were reviewed, applied and activated earlier,
            // maybe by another release. What that release allowed and how it worded a change is
            // settled: the stored plan is bound by its integrity hash, its approval and its
            // application evidence, all checked here. Deriving it anew would refuse the start
            // of every release that classifies or words one change differently.
            if operation != "catalog_provenance_upgrade" {
                allowed_changes(base, target, &plan.changes)?;
                if crate::migration::plan::canonical_change_set(Some(base), target) != plan.changes
                {
                    return Err(refusal(
                        "reviewed_operation_coverage_mismatch",
                        "this release derives other changes from the reviewed plan than the \
                         release that made it; plan the change again",
                    ));
                }
            }
        }
        let row:(String,String,String,String,Option<Uuid>,String,bool) = sqlx::query_as(&format!(
            "SELECT r.state,t.approved_by,t.applied_operations_hash,t.application_evidence_sha256,t.staged_catalog_id,
                t.compatibility_evidence_sha256,t.approved_at IS NOT NULL AND t.applied_at IS NOT NULL AND r.finished_at IS NOT NULL
                AND r.operations_hash=$3 AND r.error=''
             FROM {} t JOIN {} r USING(run_id) WHERE t.run_id=$1 AND r.project_id=$2",relation(),SystemCatalogConfig::default().migration_runs_relation()))
            .bind(id).bind(project).bind(&plan.operations_hash).fetch_one(&mut **tx).await.map_err(|err| catalog_admin_internal_status("reviewed_evidence_load",err.to_string()))?;
        if row.0 != "COMPLETED"
            || row.1.is_empty()
            || row.2 != plan.operations_hash
            || row.3.is_empty()
            || !row.6
            || (staged.is_some() && row.4 != staged)
        {
            return Err(refusal(
                "reviewed_application_incomplete",
                "reviewed transition requires actual approved COMPLETED native application and exact staged binding",
            ));
        }
        let target_route = self
            .project_postgres_write_target_on_connection(
                project,
                Some(&plan.target_instance),
                Some(&mut **tx),
            )
            .await?;
        if !self
            .bound_to_target(&mut **tx, id, &plan, &target_route)
            .await?
        {
            return Err(target_moved(id, "routed native target authority changed"));
        }
        if self
            .reviewed_application_evidence(tx, id, &plan, &target_route.pool)
            .await?
            != row.3
        {
            return Err(refusal(
                "reviewed_application_evidence_mismatch",
                "native application receipts no longer match durable completion evidence",
            ));
        }
        // Activation rechecks real target state; a formerly completed run is not
        // a license to publish after physical schema corruption or rollback.
        if operation == "rollback_catalog" {
            // Later migrations may have added to these tables, so the exact shape no longer
            // holds. Everything the earlier catalog declares must still be there.
            let missing = if super::accessors::postgres_pools_share_connections(
                self.pg_pool()?,
                &target_route.pool,
            ) {
                self.verify_postgres_manifest_drift_on_connection(&plan.target_manifest, &mut **tx)
                    .await?
            } else {
                let mut connection = target_route.pool.acquire().await.map_err(|err| {
                    catalog_admin_internal_status("reviewed_target_verify_acquire", err.to_string())
                })?;
                self.verify_postgres_manifest_drift_on_connection(
                    &plan.target_manifest,
                    &mut connection,
                )
                .await?
            };
            if !missing.is_empty() {
                return Err(refusal(
                    "reviewed_target_verification_failed",
                    format!(
                        "the database no longer holds {} object(s) this catalog declares; run \
                         `udb verify --live` with its protos to list them",
                        missing.len()
                    ),
                ));
            }
        } else if operation != "catalog_provenance_upgrade"
            && let Some(difference) = self
                .reviewed_target_difference(&plan, &target_route.pool, &mut **tx)
                .await?
        {
            return Err(refusal(
                "reviewed_target_verification_failed",
                format!("reviewed target no longer verifies: {difference}"),
            ));
        }
        let evidence = catalog_request_fingerprint(&[
            b"REVIEWED_CATALOG_COMPATIBILITY_V1",
            tenant.as_bytes(),
            project.as_bytes(),
            id.as_bytes(),
            plan.expected_active_catalog_id.as_bytes(),
            plan.expected_active_manifest_integrity_sha256.as_bytes(),
            target_version.as_bytes(),
            target_integrity.as_bytes(),
            plan.operations_hash.as_bytes(),
            row.1.as_bytes(),
            row.3.as_bytes(),
        ]);
        if staged.is_some() && row.5 != evidence {
            return Err(refusal(
                "reviewed_compatibility_evidence_mismatch",
                "staged reviewed evidence differs from canonical approval/application",
            ));
        }
        Ok(evidence)
    }

    pub(super) async fn bind_reviewed_staged_catalog(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        tenant: &str,
        project: &str,
        run_id: &str,
        catalog_id: Uuid,
        evidence: &str,
    ) -> Result<(), tonic::Status> {
        let rows = sqlx::query(&format!(
            "UPDATE {} SET staged_catalog_id=$4,compatibility_evidence_sha256=$5
            WHERE run_id=$1 AND tenant_id=$2 AND project_id=$3 AND staged_catalog_id IS NULL",
            relation()
        ))
        .bind(parse_migration_run_id(run_id)?)
        .bind(tenant)
        .bind(project)
        .bind(catalog_id)
        .bind(evidence)
        .execute(&mut **tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_stage_binding", err.to_string()))?;
        if rows.rows_affected() != 1 {
            return Err(refusal(
                "reviewed_stage_binding_conflict",
                "candidate already has a different staged catalog binding",
            ));
        }
        Ok(())
    }

    pub(super) async fn validate_reviewed_catalog_replay(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        tenant: &str,
        project: &str,
        run: &str,
        catalog_id: Uuid,
        operation: &'static str,
    ) -> Result<(), tonic::Status> {
        let target = self
            .load_catalog_record_for_project_on_connection(project, catalog_id, &mut **tx)
            .await?;
        let active = self
            .load_active_catalog_for_project_on_connection(project, &mut **tx)
            .await?
            .ok_or_else(|| {
                refusal(
                    "reviewed_base_changed",
                    "reviewed replay requires a proven ACTIVE catalog",
                )
            })?;
        if matches!(operation, "activate_catalog" | "rollback_catalog")
            && active.catalog_id != catalog_id.to_string()
        {
            return Err(refusal(
                "reviewed_base_changed",
                "replayed transition no longer identifies the project ACTIVE catalog",
            ));
        }
        self.reviewed_catalog_compatibility_evidence(
            tx,
            operation,
            tenant,
            project,
            run,
            Some(catalog_id),
            &target.compatibility_level,
            Some(
                active.catalog_id.parse().map_err(|_| {
                    refusal("reviewed_base_changed", "ACTIVE catalog UUID is invalid")
                })?,
            ),
            &active.manifest_integrity_sha256,
            Some(&active.manifest),
            &target.version,
            &target.manifest_integrity_sha256,
            &target.manifest,
            active.catalog_id != catalog_id.to_string(),
        )
        .await?;
        Ok(())
    }

    pub(super) async fn reviewed_catalog_binding(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
    ) -> Result<Option<(String, String)>, tonic::Status> {
        sqlx::query_as(&format!(
            "SELECT tenant_id,run_id::TEXT FROM {} WHERE staged_catalog_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_catalog_binding", err.to_string()))
    }

    /// The tenant reviewed run `run` belongs to, for a caller that already has the database.
    pub(super) async fn reviewed_run_tenant(&self, run: &str) -> Result<String, tonic::Status> {
        let id = parse_migration_run_id(run)?;
        self.ensure_catalog_transition_storage().await?;
        sqlx::query_scalar(&format!(
            "SELECT tenant_id FROM {} WHERE run_id=$1",
            relation()
        ))
        .bind(id)
        .fetch_optional(self.pg_pool()?)
        .await
        .map_err(|err| catalog_admin_internal_status("reviewed_run_tenant", err.to_string()))?
        .ok_or_else(|| refusal("reviewed_plan_missing", format!("no reviewed run {id}")))
    }

    pub(super) async fn require_ordinary_catalog_transition(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: Uuid,
    ) -> Result<(), tonic::Status> {
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(relation())
            .fetch_one(&mut **tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("reviewed_storage_lookup", err.to_string())
            })?;
        if present && self.reviewed_catalog_binding(tx, id).await?.is_some() {
            return Err(refusal(
                "reviewed_transition_reference_required",
                "this catalog came from a reviewed migration: name that run \
                 (reviewed_migration_run_id, or `udb catalog rollback --reviewed-run`)",
            ));
        }
        Ok(())
    }

    pub async fn get_migration_status_for_caller(
        &self,
        project_id: &str,
        run_id: &str,
        tenant_id: &str,
    ) -> Result<serde_json::Value, tonic::Status> {
        let status = self.get_migration_status(project_id, run_id).await?;
        if let Some(evidence) = status.get("reviewed_catalog_transition") {
            if tenant_id.trim().is_empty()
                || evidence.get("tenant_id").and_then(|v| v.as_str()) != Some(tenant_id)
            {
                return Err(refusal(
                    "reviewed_scope_mismatch",
                    "reviewed run belongs to another tenant",
                ));
            }
        }
        Ok(status)
    }

    pub(super) async fn reviewed_catalog_status(
        &self,
        project: &str,
        id: Uuid,
    ) -> Result<Option<serde_json::Value>, tonic::Status> {
        if !self.reviewed_catalog_plan_exists(id).await? {
            return Ok(None);
        }
        let mut tx = self.pg_pool()?.begin().await.map_err(|err| {
            catalog_admin_internal_status("reviewed_status_begin", err.to_string())
        })?;
        let plan = self
            .load_reviewed_plan(&mut tx, id)
            .await?
            .ok_or_else(|| refusal("reviewed_plan_missing", "candidate absent"))?;
        if plan.project_id != project {
            return Err(refusal(
                "reviewed_scope_mismatch",
                "candidate belongs to another project",
            ));
        }
        let row:(String,i64,String,String,String,i64) = sqlx::query_as(&format!(
            "SELECT t.approved_by,COALESCE(EXTRACT(EPOCH FROM t.approved_at)::BIGINT,0),r.state,
                t.applied_operations_hash,t.application_evidence_sha256,COALESCE(EXTRACT(EPOCH FROM t.applied_at)::BIGINT,0)
             FROM {} t JOIN {} r USING(run_id) WHERE t.run_id=$1",relation(),SystemCatalogConfig::default().migration_runs_relation()))
            .bind(id).fetch_one(&mut *tx).await.map_err(|err| catalog_admin_internal_status("reviewed_status_load",err.to_string()))?;
        Ok(Some(
            serde_json::json!({"run_id":id.to_string(),"tenant_id":plan.tenant_id,"project_id":project,
            "expected_active_catalog_id":plan.expected_active_catalog_id.to_string(),
            "expected_active_manifest_integrity_sha256":plan.expected_active_manifest_integrity_sha256,
            "target_manifest_integrity_sha256":plan.target_manifest_integrity_sha256,
            "target_schema_checksum_sha256":plan.target_schema_checksum_sha256,"operations_hash":plan.operations_hash,
            "reviewed_operation_fingerprints":plan.reviewed_operation_fingerprints,"approved_by":row.0,"approved_at_unix":row.1,
            "application_state":row.2,"applied_operations_hash":row.3,"application_evidence_sha256":row.4,"applied_at_unix":row.5}),
        ))
    }
}

#[cfg(test)]
mod refusal_message_tests {
    use super::*;
    use crate::generation::manifest::{ManifestColumn, ManifestTableSecurity};

    fn single_column_catalog(sql_type: &str) -> CatalogManifest {
        CatalogManifest {
            tables: vec![ManifestTable {
                schema: "catalogue".to_string(),
                table: "products".to_string(),
                columns: vec![ManifestColumn {
                    field_name: "form_name".to_string(),
                    column_name: "form_name".to_string(),
                    sql_type: sql_type.to_string(),
                    ..ManifestColumn::default()
                }],
                checksum_sha256: format!("table-{sql_type}"),
                ..ManifestTable::default()
            }],
            checksum_sha256: format!("catalog-{sql_type}"),
            ..CatalogManifest::default()
        }
    }

    fn reviewed_refusal(from: &str, to: &str) -> Option<String> {
        let (base, target) = (single_column_catalog(from), single_column_catalog(to));
        let changes = crate::migration::plan::canonical_change_set(Some(&base), &target);
        allowed_changes(&base, &target, &changes)
            .err()
            .map(|status| status.message().to_string())
    }

    /// A trigram search index on an existing table: the pg_trgm extension plus
    /// a plain single-column GIN `gin_trgm_ops` index. Both apply transactionally
    /// and are proven after apply (extension presence, resolved operator class).
    #[test]
    fn reviewed_activation_takes_a_trigram_index_and_its_extension() {
        use crate::generation::manifest::{ManifestExtension, ManifestIndex};
        let base = single_column_catalog("TEXT");
        let with_index = |operator_class: &str| {
            let mut target = single_column_catalog("TEXT");
            target.checksum_sha256 = format!("catalog-trgm-{operator_class}");
            let table = &mut target.tables[0];
            table.checksum_sha256 = format!("table-trgm-{operator_class}");
            table.extensions.push(ManifestExtension {
                name: "pg_trgm".to_string(),
                schema: "public".to_string(),
                ..ManifestExtension::default()
            });
            table.indexes.push(ManifestIndex {
                name: "products_form_name_trgm".to_string(),
                columns: vec!["form_name".to_string()],
                method: "GIN".to_string(),
                operator_class: operator_class.to_string(),
                ..ManifestIndex::default()
            });
            target
        };
        for operator_class in ["gin_trgm_ops", "public.gin_trgm_ops"] {
            let target = with_index(operator_class);
            let changes = crate::migration::plan::canonical_change_set(Some(&base), &target);
            assert!(
                changes
                    .iter()
                    .any(|change| change.kind == ChangeKind::CreateExtension)
            );
            assert!(
                changes
                    .iter()
                    .any(|change| change.kind == ChangeKind::CreateIndex)
            );
            assert!(
                allowed_changes(&base, &target, &changes).is_ok(),
                "{operator_class}: {:?}",
                allowed_changes(&base, &target, &changes).err()
            );
        }
        for operator_class in ["gin_trgm_ops) WITH (x", "gin trgm", "a.b.c", "1ops"] {
            let target = with_index(operator_class);
            let changes = crate::migration::plan::canonical_change_set(Some(&base), &target);
            let refused = allowed_changes(&base, &target, &changes)
                .expect_err("an operator class that is not a plain identifier is refused");
            assert!(
                refused.message().contains("operator"),
                "{operator_class}: {}",
                refused.message()
            );
        }
    }

    #[test]
    fn an_index_key_is_one_complete_expression() {
        for good in [
            "(metadata_json->>'service_identity')",
            "lower(email)",
            "(a || '; )' || b)",
            "coalesce(a, 'x''y')",
            "(\"Odd)name\" + 1)",
        ] {
            assert!(is_index_expression(good), "{good}");
        }
        for bad in [
            "email",
            "",
            "lower(email), id",
            "lower(email)) WITH (fillfactor = 10",
            "(a); DROP TABLE t; --(",
            "(a -- )\n)",
            "(a /* ) */)",
            "('a)",
            "(E'\\'' || a)",
            "($$x$$ || a)",
        ] {
            assert!(!is_index_expression(bad), "{bad}");
        }
    }

    /// A project whose ACTIVE catalog was recorded by an older UDB has to be able to
    /// take every index UDB declares for its own tables.
    #[test]
    fn a_reviewed_change_takes_every_index_of_udbs_own_tables() {
        let target = crate::runtime::native_catalog::native_manifest();
        let mut base = target.clone();
        base.checksum_sha256 = "base".to_string();
        for table in base
            .tables
            .iter_mut()
            .filter(|table| !table.indexes.is_empty())
        {
            table.indexes.clear();
            table.checksum_sha256.push_str("-base");
        }
        let changes = crate::migration::plan::canonical_change_set(Some(&base), target);
        assert!(changes.iter().any(|change| {
            change.kind == ChangeKind::CreateIndex
                && change.object_name == "idx_api_keys_service_identity"
        }));
        let refused: Vec<String> = changes
            .iter()
            .filter_map(|change| {
                allowed_changes(&base, target, std::slice::from_ref(change))
                    .err()
                    .map(|err| format!("{}: {}", change.object_name, err.message()))
            })
            .collect();
        assert!(refused.is_empty(), "{}", refused.join("\n"));
        let mut wrong = target.clone();
        let table = wrong
            .tables
            .iter_mut()
            .find(|table| table.table == "api_keys")
            .expect("own api key table");
        let index = table
            .indexes
            .iter_mut()
            .find(|index| index.name == "idx_api_keys_service_identity")
            .expect("the expression index");
        index.columns = vec!["no_such_column".to_string()];
        let refused = allowed_changes(&base, &wrong, &changes).expect_err("not a column");
        assert!(
            refused
                .message()
                .contains("idx_api_keys_service_identity on udb_authn.api_keys"),
            "{}",
            refused.message()
        );
    }

    #[test]
    fn a_plan_can_be_read_and_names_the_policies_that_stay() {
        use crate::generation::manifest::ManifestPolicy;
        let policy = |name: &str| ManifestPolicy {
            name: name.to_string(),
            command: "ALL".to_string(),
            using_expression: "form_name = 'x'".to_string(),
            permissive: true,
            ..ManifestPolicy::default()
        };
        let mut base = single_column_catalog("TEXT");
        base.tables[0].enable_rls = true;
        base.tables[0].rls_policies = vec![policy("declared"), policy("old\nDROP TABLE x;")];
        let mut target = base.clone();
        target.checksum_sha256 = "target".to_string();
        target.tables[0].checksum_sha256 = "target-table".to_string();
        target.tables[0].rls_policies.pop();
        let changes = crate::migration::plan::canonical_change_set(Some(&base), &target);
        let artifacts = reviewed_artifacts(&target, &changes);
        let plan = ReviewedCatalogPlan {
            tenant_id: String::new(),
            project_id: "shop".to_string(),
            expected_active_catalog_id: Uuid::nil(),
            expected_active_catalog_version: String::new(),
            expected_active_manifest_integrity_sha256: String::new(),
            target_manifest_integrity_sha256: String::new(),
            target_schema_checksum_sha256: String::new(),
            target_manifest: target,
            changes,
            artifacts,
            operations_hash: "hash".to_string(),
            reviewed_operation_fingerprints: Vec::new(),
            target_instance: String::new(),
            target_provenance_sha256: String::new(),
            planned_by: String::new(),
            request_fingerprint: String::new(),
        };
        let text = plan_text(Uuid::nil(), &plan);
        assert!(text.contains("the table keeps: declared"), "{text}");
        assert!(text.contains("DROP POLICY IF EXISTS"), "{text}");
        let comments = text.split("-- file ").next().expect("the changes");
        assert!(
            comments
                .lines()
                .all(|line| line.is_empty() || line.starts_with("-- ")),
            "{comments}"
        );
    }

    /// A changed `retention_days` attaches no partition. A changed interval does.
    #[test]
    fn a_reviewed_change_takes_a_new_retention_but_no_other_partition_option() {
        let mut base = single_column_catalog("TIMESTAMPTZ");
        let table = &mut base.tables[0];
        table.partition_strategy = "PARTITION_STRATEGY_RANGE_MONTH".to_string();
        table.partition_column = "form_name".to_string();
        table.partition_interval = "MONTHLY".to_string();
        table.retention_days = 2555;
        table.table_security.retention_days = 2555;
        let changed = |interval: &str| {
            let mut target = base.clone();
            target.checksum_sha256 = format!("target-{interval}");
            let table = &mut target.tables[0];
            table.checksum_sha256 = format!("target-table-{interval}");
            table.partition_interval = interval.to_string();
            table.retention_days = 30;
            table.table_security.retention_days = 30;
            target
        };
        let review = |target: &CatalogManifest| {
            let changes = crate::migration::plan::canonical_change_set(Some(&base), target);
            assert!(
                changes
                    .iter()
                    .any(|change| change.kind == ChangeKind::AttachPartition)
            );
            allowed_changes(&base, target, &changes)
        };
        review(&changed("MONTHLY")).expect("a new retention");
        let refused = review(&changed("WEEKLY")).expect_err("another interval");
        assert!(refused.message().contains("AttachPartition"));
    }

    /// The comparison after a reviewed change accepts every one of UDB's own tables as
    /// UDB itself creates them, with all their columns, rules, policies and indexes.
    #[tokio::test]
    #[ignore = "requires live Postgres with CREATE DATABASE (UDB_LIVE_NATIVE_PG_DSN)"]
    async fn every_own_table_passes_the_reviewed_comparison_live() {
        let dsn = crate::runtime::service::live_tests::support::live_pg_dsn();
        let options: sqlx::postgres::PgConnectOptions = dsn.parse().expect("dsn");
        let admin = PgPool::connect(&dsn).await.expect("connect");
        let name = format!("udb_own_tables_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&admin)
            .await
            .expect("create the database");
        let pool = PgPool::connect_with(options.database(&name))
            .await
            .expect("connect to the new database");
        for artifact in crate::generation::sql::generate_bootstrap_sql(
            crate::runtime::native_catalog::native_schemas(),
            &crate::generation::sql::SqlGenerationConfig::default(),
        )
        .expect("generate")
        {
            sqlx::Executor::execute(&pool, sqlx::raw_sql(&artifact.content))
                .await
                .unwrap_or_else(|err| panic!("{}: {err}", artifact.rel_path));
        }
        let runtime =
            DataBrokerRuntime::from_config(crate::runtime::config::UdbConfig::default()).await;
        let mut connection = pool.acquire().await.expect("acquire");
        let mut different = Vec::new();
        for table in &crate::runtime::native_catalog::native_manifest().tables {
            let columns: Vec<_> = table.columns.iter().collect();
            let indexes: Vec<_> = table.indexes.iter().collect();
            match runtime
                .reviewed_table_difference(&mut connection, table, &columns, true, &indexes)
                .await
            {
                Ok(None) => {}
                Ok(Some(part)) => {
                    different.push(format!("{}.{}: {part}", table.schema, table.table));
                }
                Err(err) => different.push(format!(
                    "{}.{}: {}",
                    table.schema,
                    table.table,
                    err.message()
                )),
            }
        }
        drop(connection);
        pool.close().await;
        sqlx::query(&format!("DROP DATABASE {name} WITH (FORCE)"))
            .execute(&admin)
            .await
            .expect("drop the database");
        assert!(different.is_empty(), "{}", different.join("\n"));
    }

    /// An upgrade that stops generating a policy leaves the ACTIVE catalog behind the
    /// tables; the reviewed path has to be able to record that. It never weakens row
    /// security itself.
    #[test]
    fn reviewed_activation_takes_policy_changes_but_not_weaker_row_security() {
        use crate::generation::manifest::ManifestPolicy;
        let catalog = |policies: &[&str], enable_rls: bool, force_rls: bool| {
            let mut catalog = single_column_catalog("TEXT");
            catalog.checksum_sha256 = format!("{policies:?}{enable_rls}{force_rls}");
            let table = &mut catalog.tables[0];
            table.checksum_sha256 = catalog.checksum_sha256.clone();
            table.enable_rls = enable_rls;
            table.force_rls = force_rls;
            table.rls_policies = policies
                .iter()
                .map(|name| ManifestPolicy {
                    name: name.to_string(),
                    command: "ALL".to_string(),
                    using_expression: "true".to_string(),
                    permissive: true,
                    ..ManifestPolicy::default()
                })
                .collect();
            catalog
        };
        let judged = |base: &CatalogManifest, target: &CatalogManifest| {
            let changes = crate::migration::plan::canonical_change_set(Some(base), target);
            assert!(!changes.is_empty());
            allowed_changes(base, target, &changes)
        };
        let two = catalog(&["own", "table_security_isolation"], true, true);
        let one = catalog(&["own"], true, true);
        judged(&two, &one).expect("a policy is removed");
        judged(&one, &two).expect("a policy is added");
        judged(&catalog(&["own"], false, false), &one).expect("row security is turned on");
        judged(&one, &catalog(&["own"], true, false)).expect_err("FORCE is turned off");
        judged(&one, &catalog(&["own"], false, false)).expect_err("row security is turned off");
    }

    #[test]
    fn reviewed_activation_takes_a_widening_and_refuses_a_narrowing() {
        for (from, to) in [
            ("VARCHAR(80)", "VARCHAR(400)"),
            ("VARCHAR(80)", "TEXT"),
            ("VARCHAR", "TEXT"),
            ("CHARACTER VARYING(80)", "VARCHAR"),
            ("SMALLINT", "INTEGER"),
            ("INTEGER", "BIGINT"),
            ("INT2", "INT8"),
            ("REAL", "DOUBLE PRECISION"),
            ("FLOAT4", "FLOAT8"),
            ("NUMERIC(10,2)", "NUMERIC(12,2)"),
            ("DECIMAL(10,2)", "NUMERIC(12,2)"),
            ("INTEGER", "NUMERIC(10)"),
            ("VARCHAR(80)[]", "TEXT[]"),
        ] {
            assert_eq!(reviewed_refusal(from, to), None, "{from} -> {to}");
        }
        for (from, to) in [
            ("VARCHAR(400)", "VARCHAR(80)"),
            ("TEXT", "VARCHAR(80)"),
            ("BIGINT", "INTEGER"),
            ("INTEGER", "SMALLINT"),
            ("DOUBLE PRECISION", "REAL"),
            ("NUMERIC(12,2)", "NUMERIC(10,2)"),
            ("NUMERIC(10,2)", "NUMERIC(10,4)"),
            ("INTEGER", "NUMERIC(5)"),
            // CHAR padding is stripped by the cast: rows survive, values change.
            ("CHAR(4)", "VARCHAR(10)"),
            ("CHAR(4)", "TEXT"),
        ] {
            let message = reviewed_refusal(from, to).expect("a narrowing is refused");
            assert!(message.contains("data-destructive"), "{message}");
            assert!(message.contains("lossless widening"), "{message}");
        }
    }

    #[test]
    fn a_non_retention_security_change_names_the_field_values_and_the_path() {
        let old = ManifestTableSecurity {
            retention_class: "evidence".to_string(),
            encryption_profile: String::new(),
            ..ManifestTableSecurity::default()
        };
        let new = ManifestTableSecurity {
            retention_class: String::new(),
            encryption_profile: "field_aead".to_string(),
            ..ManifestTableSecurity::default()
        };
        let mut old_cleared = old.clone();
        let mut new_cleared = new.clone();
        old_cleared.retention_class.clear();
        new_cleared.retention_class.clear();
        let message =
            security_change_refusal("udb_evidence", "receipts", &old_cleared, &new_cleared);
        assert!(
            message.starts_with("only retention changes are applied"),
            "{message}"
        );
        assert!(message.contains("udb_evidence.receipts"), "{message}");
        assert!(
            message.contains("encryption_profile \"\" -> \"field_aead\""),
            "{message}"
        );
        assert!(!message.contains("retention_class \""), "{message}");
        assert!(
            message.contains("udb plan --emit-approval-plan"),
            "{message}"
        );
    }
}
