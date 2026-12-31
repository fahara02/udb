use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

use crate::ast::ProtoSchema;
use crate::control::auto_alter::{LintInput, plan_repairs};
use crate::control::plan_approval::{
    ApprovalConfig, ApprovedPlan, ExportedPlan, current_unix_ms, first_differing_operation,
    plan_matches_current_diff,
};
use crate::db_ops_sync::{discover_db_ops_root, resolve_seeders_dir};
use crate::engine::{Engine, FsmState};
use crate::generation::{
    CatalogManifest, DsnGenerationConfig, GeneratedArtifact, LintItem, LintSeverity,
    SqlGenerationConfig, generate_bootstrap_sql, generate_delta_sql, generate_review_delta_sql,
    generate_unified_dsn_catalog,
};
use crate::migration::diff::{ChangeKind, ChangeOperation, ChangeSafety, diff_manifests};
use crate::provisioning::try_build_provisioning_plan;
use crate::runtime::DataBrokerRuntime;
use crate::runtime::core::AppliedArtifacts;
use crate::tracker::all_tracker_ddl_sql_for_schema;
use crate::{lint_catalog, schema_checksum};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StartupLifecycleReport {
    pub run_id: String,
    pub state: String,
    pub completed: bool,
    pub force_sync: bool,
    /// GAP 8: When true, SQL is generated but never executed. The report lists
    /// every artifact that *would* have been applied so operators can preview
    /// migrations before running against production.
    pub dry_run: bool,
    /// Files this start committed. Files an earlier start had applied are not counted.
    pub applied_sql_artifacts: usize,
    /// Their names, in commit order.
    #[serde(default)]
    pub committed_sql_files: Vec<String>,
    pub verified_tables: usize,
    pub verified_vector_collections: usize,
    pub verified_object_buckets: usize,
    pub steps: Vec<String>,
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
    /// SQL artifact bodies included when dry_run = true.
    pub dry_run_plan: Vec<String>,
    pub migration_metric_operations: Vec<MigrationMetricOperation>,
    pub pending_migration_files: i64,
    /// UDB-CAT-002: the complete STRUCTURED combined-catalog lint findings
    /// (severity, kind, schema/table/column, source file, description,
    /// remediation suggestion) — populated whenever lint produced any finding
    /// (blocking failure, force-sync bypass, or clean-with-warnings), so the
    /// startup FSM JSON is machine-readable and not only flattened lines.
    /// serde-defaulted for backward compatibility with older report consumers.
    #[serde(default)]
    pub lint_items: Vec<crate::generation::lint::LintItem>,
    #[serde(default)]
    pub lint_error_count: usize,
    #[serde(default)]
    pub lint_warning_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MigrationMetricOperation {
    pub kind: String,
    pub schema: String,
    pub safety: String,
}

impl StartupLifecycleReport {
    fn step(&mut self, state: FsmState, message: impl Into<String>) {
        self.state = state.as_str().to_string();
        self.steps
            .push(format!("{}: {}", state.as_str(), message.into()));
    }
}

fn record_change_metric_operations(
    report: &mut StartupLifecycleReport,
    changes: &[ChangeOperation],
) {
    for change in changes {
        report
            .migration_metric_operations
            .push(MigrationMetricOperation {
                kind: format!("{:?}", change.kind).to_ascii_lowercase(),
                schema: if change.schema.trim().is_empty() {
                    "default".to_string()
                } else {
                    change.schema.clone()
                },
                safety: match change.safety {
                    ChangeSafety::SafeAuto => "auto",
                    ChangeSafety::RequiresReview => "requires_review",
                    ChangeSafety::Blocked => "blocked",
                }
                .to_string(),
            });
    }
}

/// Select the PostgreSQL delta generator for the serving startup lifecycle.
///
/// `approved_via_plan` is set only after the canonical change set passes the
/// configured approval policy. Keeping this decision in one function lets the
/// lifecycle and its regression tests exercise the same authorization boundary.
fn generate_startup_delta(
    manifest: &CatalogManifest,
    changes: &[ChangeOperation],
    approved_via_plan: bool,
    dry_run: bool,
) -> Vec<GeneratedArtifact> {
    let config = SqlGenerationConfig::default();
    if approved_via_plan || dry_run {
        // Dry-run cannot execute artifacts, so it includes review work to make
        // the preview complete. A mutating run reaches this branch only after
        // the exact canonical change set passed the approval gate.
        generate_review_delta_sql(manifest, changes, &config)
    } else {
        generate_delta_sql(manifest, changes, &config)
    }
}

/// Declared changes with no renderer or executor. Recording the manifest as applied over
/// one of these would leave the database different from what the ledger says.
fn change_has_no_executor(kind: &ChangeKind) -> bool {
    matches!(
        kind,
        ChangeKind::ManualChange
            | ChangeKind::DetachPartition
            | ChangeKind::UpdateCollection
            | ChangeKind::DropCollection
            | ChangeKind::UpdateConstraint
            | ChangeKind::DropConstraint
            | ChangeKind::ChangeTableEngine
            | ChangeKind::UpdateLifecyclePolicy
            | ChangeKind::DropBucket
            | ChangeKind::UpdateStore
            | ChangeKind::DropStore
    )
}

#[cfg(test)]
mod change_executor_tests {
    use super::*;

    #[test]
    fn a_change_with_no_renderer_is_refused_at_startup() {
        for kind in [
            ChangeKind::ManualChange,
            ChangeKind::DetachPartition,
            ChangeKind::UpdateStore,
            ChangeKind::DropStore,
        ] {
            assert!(change_has_no_executor(&kind), "{kind:?}");
        }
        for kind in [
            ChangeKind::AddColumn,
            ChangeKind::AddCheck,
            ChangeKind::DropCheck,
            ChangeKind::SetForceRls,
            ChangeKind::UpdateExtension,
            ChangeKind::UpdateValidator,
            ChangeKind::ChangePrimaryKey,
            ChangeKind::ChangeColumnGeneration,
            ChangeKind::RebuildDerivedIndex,
            ChangeKind::RepartitionTable,
            ChangeKind::CreatePartition,
            ChangeKind::AttachPartition,
            ChangeKind::DropPartition,
        ] {
            assert!(!change_has_no_executor(&kind), "{kind:?}");
        }
    }
}

/// Operator assertion that a backend change UDB cannot apply itself has been
/// reconciled by hand, so startup may record the new manifest as current.
pub(crate) const ACK_MANUAL_BACKEND_RECONCILIATION_ENV: &str =
    "UDB_ACK_MANUAL_BACKEND_RECONCILIATION";

/// Whether the operator has acknowledged manual reconciliation of backend
/// changes with no executor. Deliberately opt-in and explicit: it lets the
/// manifest advance past a change UDB did not perform, so it must never be
/// implied by a broader "degraded startup" switch.
fn manual_backend_reconciliation_acknowledged() -> bool {
    matches!(
        std::env::var(ACK_MANUAL_BACKEND_RECONCILIATION_ENV)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// `udb serve` exits with this when the schema itself refuses the start: the
/// protos and the database disagree in a way only a person can resolve, so a
/// supervisor must not restart it (`RestartPreventExitStatus=78` for systemd).
/// It is `EX_CONFIG` of `sysexits.h`.
pub const SCHEMA_REFUSAL_EXIT_CODE: i32 = 78;
/// In every such refusal's message; the command line turns it into the code.
pub const SCHEMA_REFUSAL_MARKER: &str = "UDB_STARTUP_SCHEMA_REFUSED";

fn schema_refusal(message: String) -> String {
    format!("{message} [{SCHEMA_REFUSAL_MARKER}: exit {SCHEMA_REFUSAL_EXIT_CODE}]")
}

/// What an application release built from older protos lacks, when every blocked
/// change is a drop of a table or column of the project.
fn missing_from_protos(blocked: &[&ChangeOperation]) -> Option<Vec<String>> {
    let drops = !blocked.is_empty()
        && blocked.iter().all(|change| {
            matches!(change.kind, ChangeKind::DropTable | ChangeKind::DropColumn)
                && !(change.schema == "udb" || change.schema.starts_with("udb_"))
        });
    drops.then(|| {
        blocked
            .iter()
            .map(|change| {
                if change.column.is_empty() {
                    format!("table {}.{}", change.schema, change.table)
                } else {
                    format!(
                        "column {}.{}.{}",
                        change.schema, change.table, change.column
                    )
                }
            })
            .collect()
    })
}

/// The refusal of a broker whose protos are older than the database's schema:
/// which catalog is active, what the protos lack and what to run.
fn protos_behind_message(
    project: &str,
    active: Option<(&str, &str)>,
    applied_checksum: &str,
    missing: &[String],
) -> String {
    let active = match active {
        Some((catalog_id, checksum)) => format!(
            "the ACTIVE catalog of project '{project}' is {catalog_id} (schema checksum {checksum})"
        ),
        None => format!("project '{project}' has no ACTIVE catalog"),
    };
    let shown = missing
        .iter()
        .take(20)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let more = match missing.len().saturating_sub(20) {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    format!(
        "this broker's protos are older than the schema of its database: {active}, and the \
         last applied schema (checksum {applied_checksum}) has {} table(s) or column(s) these \
         protos lack: {shown}{more}. Nothing was changed and nothing will be dropped. Start the \
         application release whose protos declare them (`udb catalog status --project \
         {project}` shows the ACTIVE catalog). To start this older release and keep them, stop \
         every newer broker and run `udb upgrade step-back`. To remove them on purpose, mark \
         each with allow_drop and run `udb schema change`",
        missing.len()
    )
}

const REVIEW_REQUIRED_SQL_ARTIFACT_MARKER: &str = "UDB:sql_artifact_requires_review=true";

fn sql_artifact_requires_review(content: &str) -> bool {
    content.lines().any(|line| {
        let line = line.trim();
        line.contains(REVIEW_REQUIRED_SQL_ARTIFACT_MARKER) || line.contains("requires_review=true")
    })
}

fn review_required_sql_artifacts(artifacts: &[GeneratedArtifact]) -> Vec<String> {
    artifacts
        .iter()
        .filter(|artifact| sql_artifact_requires_review(&artifact.content))
        .map(|artifact| {
            if artifact.schema.trim().is_empty() || artifact.table.trim().is_empty() {
                artifact.rel_path.clone()
            } else {
                format!(
                    "{} ({}.{}): review-required SQL artifact",
                    artifact.rel_path, artifact.schema, artifact.table
                )
            }
        })
        .collect()
}

fn reject_review_required_sql_artifacts(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    artifacts: &[GeneratedArtifact],
) -> Result<(), String> {
    let held = review_required_sql_artifacts(artifacts);
    if held.is_empty() {
        return Ok(());
    }
    Err(fail(
        runtime,
        report,
        "review_required_sql_artifact",
        format!(
            "{} review-required bootstrap SQL artifact(s) require manual approval and were not applied: {}",
            held.len(),
            held.join("; ")
        ),
    ))
}

#[derive(Debug)]
enum ApprovalPlanFile {
    Sealed(ApprovedPlan),
    Legacy(ExportedPlan),
}

fn parse_approval_plan_file(
    raw: &str,
    require_signed_plan: bool,
) -> Result<ApprovalPlanFile, String> {
    match serde_json::from_str::<ApprovedPlan>(raw) {
        Ok(plan) if !plan.signatures.is_empty() => Ok(ApprovalPlanFile::Sealed(plan)),
        Ok(_) if require_signed_plan => Err(
            "approval policy requires a signed ApprovedPlan, but the file has no signatures"
                .to_string(),
        ),
        Err(err) if require_signed_plan => Err(format!(
            "approval policy requires a signed ApprovedPlan, but the file did not parse as one: {err}"
        )),
        _ => serde_json::from_str::<ExportedPlan>(raw)
            .map(ApprovalPlanFile::Legacy)
            .map_err(|err| format!("approved plan is not valid JSON: {err}")),
    }
}

fn approval_policy_requires_signed_plan(
    config: &ApprovalConfig,
    signing_key_env_set: bool,
) -> bool {
    signing_key_env_set || config.requires_signed_plan()
}

/// The changes that need an approved plan, by name, so the refusal says what it holds.
fn review_required_names(changes: &[ChangeOperation]) -> String {
    let names = changes
        .iter()
        .filter(|change| change.safety == ChangeSafety::RequiresReview)
        .map(|change| {
            let object = [&change.schema, &change.table, &change.column]
                .into_iter()
                .filter(|part| !part.is_empty())
                .cloned()
                .collect::<Vec<_>>()
                .join(".");
            format!("{:?} {object}", change.kind)
        })
        .collect::<Vec<_>>();
    let shown = names
        .iter()
        .take(20)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    match names.len().saturating_sub(20) {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

fn require_approved_plan_for_changes(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    manifest: &CatalogManifest,
    changes: &[ChangeOperation],
    gate_reason: &str,
    accepted_message: impl FnOnce(&str) -> String,
) -> Result<(), String> {
    let approval_plan_path = runtime
        .config()
        .migration
        .require_approval_plan
        .trim()
        .to_string();
    if approval_plan_path.is_empty() {
        return Err(fail(
            runtime,
            report,
            gate_reason,
            format!(
                "review-required migration work needs migration.require_approval_plan before it can run: {}",
                review_required_names(changes)
            ),
        ));
    }

    let raw = fs::read_to_string(&approval_plan_path).map_err(|err| {
        fail(
            runtime,
            report,
            "load_approved_plan",
            format!("cannot read approved plan {approval_plan_path}: {err}"),
        )
    })?;
    let approval_config = ApprovalConfig::from_env();
    let require_signed_plan = approval_policy_requires_signed_plan(
        &approval_config,
        std::env::var_os("UDB_APPROVAL_SIGNING_KEY").is_some(),
    );
    let approval_plan = parse_approval_plan_file(&raw, require_signed_plan).map_err(|err| {
        fail(
            runtime,
            report,
            "load_approved_plan",
            format!("approved plan {approval_plan_path} rejected: {err}"),
        )
    })?;
    let first_difference = match &approval_plan {
        ApprovalPlanFile::Legacy(approved) => first_differing_operation(approved, changes),
        ApprovalPlanFile::Sealed(_) => changes
            .first()
            .map(|change| format!("{}.{}", change.schema, change.table)),
    };
    let verdict = match approval_plan {
        ApprovalPlanFile::Sealed(sealed) => sealed
            .ready_to_apply(&approval_config, manifest, changes, current_unix_ms())
            .map_err(|err| {
                fail(
                    runtime,
                    report,
                    "approval_plan_rejected",
                    format!("sealed approval plan {approval_plan_path} rejected: {err:?}"),
                )
            })?,
        ApprovalPlanFile::Legacy(approved) => {
            if require_signed_plan {
                return Err(fail(
                    runtime,
                    report,
                    "approval_plan_rejected",
                    format!(
                        "approval policy requires signed ApprovedPlan {approval_plan_path}; unsigned ExportedPlan fallback is disabled"
                    ),
                ));
            }
            plan_matches_current_diff(&approved, manifest, changes)
        }
    };
    if !verdict.is_match() {
        // The verdict alone reports only counts/hashes, so an operator cannot
        // derive the plan `serve` will accept. Name the exact operation set serve
        // computed — reproducible with `udb plan --prior <ledger manifest>`, which
        // now shares `canonical_change_set` with this gate.
        let expected: Vec<String> = changes
            .iter()
            .map(|c| {
                format!(
                    "{:?} {:?} {}.{}.{}",
                    c.safety, c.kind, c.schema, c.table, c.column
                )
            })
            .collect();
        tracing::error!(
            target: "udb.migration",
            approval_plan = %approval_plan_path,
            verdict = ?verdict,
            expected_operation_count = expected.len(),
            expected_operations = %expected.join(" | "),
            "approval plan mismatch; regenerate with `udb plan --prior <ledger manifest>` (same canonical change set)"
        );
        let preview = if expected.len() > 30 {
            format!(
                "{}; …({} more)",
                expected[..30].join(" | "),
                expected.len() - 30
            )
        } else {
            expected.join(" | ")
        };
        return Err(fail(
            runtime,
            report,
            "approval_plan_mismatch",
            format!(
                "current diff does not match approved plan {approval_plan_path}: {verdict:?}; \
                 first differing table: {}; \
                 serve computed {} operation(s) [{preview}] — regenerate the plan with \
                 `udb plan --prior <ledger manifest>` (the CLI and serve now share one \
                 canonical change set)",
                first_difference
                    .as_deref()
                    .unwrap_or("none (only the proto checksum differs)"),
                expected.len(),
            ),
        ));
    }
    report.step(FsmState::Applying, accepted_message(&approval_plan_path));
    Ok(())
}

/// The ONE canonical migration change set the startup approval gate validates and
/// both apply phases (bootstrap SQL + schema delta) authorize from:
///
/// - `Some(prior)` with a CHANGED proto checksum → the real prior→current delta;
/// - `None` (first bootstrap) → the complete from-empty set;
/// - `Some(prior)` with an UNCHANGED checksum → empty (no migration work — a
///   `force_sync` re-run still applies idempotently under the ledger, but demands
///   no re-approval).
///
/// It delegates to [`crate::migration::plan::canonical_change_set`] — the SAME
/// function `udb plan` (`build_migration_plan`) uses — so the producer and
/// consumer of an approved plan can never disagree on the operation set. Two
/// defects made this necessary: (a) serve previously ran two independent gates
/// that diffed the plan against DIFFERENT change sets (a from-`None` artifact
/// subset vs the full prior→current diff), deadlocking upgrades; and (b) serve's
/// diff covered only `diff_manifests` (Postgres DDL) while `udb plan` also emits
/// `diff_all_backends`, so any backend delta made the producer's plan
/// un-approvable by the consumer (`CountMismatch`).
fn canonical_migration_changes(
    prior_manifest: Option<&CatalogManifest>,
    manifest: &CatalogManifest,
) -> Vec<ChangeOperation> {
    match prior_manifest {
        Some(prior) if prior.checksum_sha256 != manifest.checksum_sha256 => {
            crate::migration::plan::canonical_change_set(Some(prior), manifest)
        }
        None => crate::migration::plan::canonical_change_set(None, manifest),
        _ => Vec::new(),
    }
}

/// Run the startup migration lifecycle and POST the configured migration
/// notification webhook (completed / failed) on the way out — wiring the
/// previously dead `control::notification` surface the legacy Go service used to
/// send. Best-effort: the webhook never affects the lifecycle result (#138).
pub async fn run_startup_lifecycle(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    schemas: &[ProtoSchema],
    force_sync: bool,
    dry_run: bool,
) -> Result<StartupLifecycleReport, String> {
    let result =
        run_startup_lifecycle_core(runtime, manifest, schemas, force_sync, dry_run, false).await;
    #[cfg(feature = "http-client")]
    send_lifecycle_webhook(runtime, &result).await;
    result
}

/// Whether a start on this database would be refused by the schema lifecycle, without
/// changing anything: a dry run that also applies every refusal of a real start (blocked
/// changes, the approval plan, migration turned off, existing rows, backends the manifest
/// needs, and, when nothing is pending, the live verification). Takes no lock, writes
/// nothing and posts no webhook. `Err` is the report a failed start would give.
pub(crate) async fn check_startup_lifecycle(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    schemas: &[ProtoSchema],
    force_sync: bool,
) -> Result<StartupLifecycleReport, String> {
    run_startup_lifecycle_core(runtime, manifest, schemas, force_sync, true, true).await
}

/// The changes a start would plan from the recorded schema to these protos, from the
/// same [`canonical_migration_changes`] the start's approval gate reads.
pub(crate) async fn pending_start_changes(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    schemas: &[ProtoSchema],
) -> Result<Vec<ChangeOperation>, String> {
    let (merged, _) = crate::runtime::native_catalog::merge_native(manifest, schemas);
    let recorded = runtime
        .load_last_manifest_checksum_if_exists()
        .await
        .map_err(|err| err.message().to_string())?;
    let prior = match recorded {
        Some(checksum) => runtime
            .load_manifest_by_checksum(&checksum)
            .await
            .map_err(|err| err.message().to_string())?,
        None => None,
    };
    Ok(canonical_migration_changes(prior.as_ref(), &merged))
}

/// Best-effort migration completion webhook: builds a [`NotificationConfig`]
/// from `MigrationOptions.notification_url`/`notification_on` and POSTs the
/// completed/failed payload when the operator opted into that event (#138).
#[cfg(feature = "http-client")]
async fn send_lifecycle_webhook(
    runtime: &DataBrokerRuntime,
    result: &Result<StartupLifecycleReport, String>,
) {
    use crate::control::notification::{NotificationConfig, NotificationEvent};
    let migration = &runtime.config().migration;
    let cfg = NotificationConfig::new(
        migration.notification_url.clone(),
        &migration.notification_on,
    );
    if cfg.url.trim().is_empty() {
        return;
    }
    let payload = match result {
        Ok(report) => {
            if !cfg.wants_event(&NotificationEvent::Completed) {
                return;
            }
            cfg.completed_payload(&report.run_id)
        }
        Err(err) => {
            if !cfg.wants_event(&NotificationEvent::Failed) {
                return;
            }
            // The error may be a serialized report (carries run_id) or a plain
            // message; recover the run_id when possible.
            let run_id = serde_json::from_str::<StartupLifecycleReport>(err)
                .map(|r| r.run_id)
                .unwrap_or_else(|_| "unknown".to_string());
            cfg.failed_payload(&run_id, err, "")
        }
    };
    // The payload carries the migration error text and a webhook URL often
    // embeds its own token, so the webhook follows the outbound secret rule:
    // plaintext http:// to a non-loopback host is refused when
    // UDB_OUTBOUND_TLS_REQUIRED is on; the client has bounded timeouts and
    // follows no redirects.
    let target = webhook_log_target(&cfg.url);
    if !crate::runtime::security::outbound_delivery_enabled() {
        tracing::info!(
            webhook = %target,
            reason = crate::runtime::security::OUTBOUND_DELIVERY_OFF,
            "migration completion webhook not sent"
        );
        return;
    }
    if let Err(reason) =
        crate::runtime::transport_policy::check_secret_url(&cfg.url, "migration notification_url")
    {
        tracing::warn!(webhook = %target, %reason, "migration completion webhook not sent");
        return;
    }
    let client = match crate::runtime::security::outbound_secret_http_client_with_timeout(
        &cfg.url,
        std::time::Duration::from_secs(10),
    ) {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(webhook = %target, %error, "migration completion webhook not sent");
            return;
        }
    };
    match client.post(&cfg.url).json(&payload).send().await {
        Ok(response) if response.status().is_success() => {}
        // Redirects are not followed, so a 3xx lands here as a refusal.
        Ok(response) => tracing::warn!(
            webhook = %target,
            status = %response.status(),
            "migration completion webhook refused (best-effort)"
        ),
        Err(e) => tracing::warn!(
            webhook = %target,
            error = %e,
            "migration completion webhook POST failed (best-effort)"
        ),
    }
}

/// The scheme, host and port of a webhook URL, for logs. The path and query
/// are left out because a webhook URL often carries its token there.
#[cfg(feature = "http-client")]
fn webhook_log_target(url: &str) -> String {
    match reqwest::Url::parse(url.trim()) {
        Ok(parsed) => format!(
            "{}://{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default(),
            parsed
                .port()
                .map(|port| format!(":{port}"))
                .unwrap_or_default()
        ),
        Err(_) => "<unparseable url>".to_string(),
    }
}

#[cfg(all(test, feature = "http-client"))]
mod webhook_log_target_tests {
    use super::webhook_log_target;

    #[test]
    fn webhook_log_target_drops_the_path_and_query() {
        assert_eq!(
            webhook_log_target("https://hooks.example.test:8443/T0/B1/secret-token?key=abc"),
            "https://hooks.example.test:8443"
        );
        assert_eq!(
            webhook_log_target("http://127.0.0.1/hook"),
            "http://127.0.0.1"
        );
        assert_eq!(webhook_log_target("not a url"), "<unparseable url>");
    }
}

/// Served input schemas in UDB SYSTEM namespaces (`udb`, `udb_*`) that
/// CONFLICT with the embedded system catalog: same message identity
/// (`proto_package` + `message_name`) but a different semantic projection
/// (schema, table, sorted `(field_name, field_number, proto_type)`). This is
/// the vendored-`udb proto export` corruption class — the input silently
/// SHADOWS the embedded copy in the merge and later fails as cryptic
/// field-number reuse. Never matched on file paths, so self-hosting the UDB
/// repo's own proto tree passes. A `udb_*` table the embedded catalog does
/// not know at all is deliberately ALLOWED: the repo itself carries
/// auxiliary system-namespace tables outside the embedded core catalog
/// (e.g. the live-SDK harness's `udb_sdk_live.sdk_live_records`), and an
/// additive unknown table cannot shadow anything.
fn stale_system_schema_inputs(schemas: &[ProtoSchema]) -> Vec<String> {
    type Projection = (String, String, Vec<(String, i32, String)>);
    fn projection(schema: &ProtoSchema) -> Projection {
        let mut columns: Vec<(String, i32, String)> = schema
            .columns
            .iter()
            .map(|c| (c.field_name.clone(), c.field_number, c.proto_type.clone()))
            .collect();
        columns.sort();
        (
            schema.schema_name.clone(),
            schema.table_name.clone(),
            columns,
        )
    }
    let native: std::collections::HashMap<(String, String), Projection> =
        crate::runtime::native_catalog::native_schemas()
            .iter()
            .map(|schema| {
                (
                    (schema.proto_package.clone(), schema.message_name.clone()),
                    projection(schema),
                )
            })
            .collect();
    schemas
        .iter()
        .filter(|schema| schema.schema_name == "udb" || schema.schema_name.starts_with("udb_"))
        .filter(|schema| {
            match native.get(&(schema.proto_package.clone(), schema.message_name.clone())) {
                Some(embedded) => *embedded != projection(schema),
                // Unknown identity: additive, cannot shadow an embedded schema —
                // allowed (see doc comment; proven necessary by the repo's own
                // smoke, which serves auxiliary udb_* tables).
                None => false,
            }
        })
        .map(|schema| format!("{}.{}", schema.schema_name, schema.table_name))
        .collect()
}

/// The changes a start holds while `UDB_MIGRATE_ENABLED=false`: every change outside the
/// schemas of UDB's own system and native-service tables.
fn project_changes_held_on_start(changes: &[ChangeOperation]) -> Vec<String> {
    let owned: std::collections::HashSet<&str> = crate::runtime::native_catalog::native_schemas()
        .iter()
        .map(|schema| schema.schema_name.as_str())
        .collect();
    changes
        .iter()
        // A hint about a table changes nothing in it.
        .filter(|change| {
            change.kind != ChangeKind::HintWarning && !owned.contains(change.schema.as_str())
        })
        .map(|change| {
            let mut name = format!("{:?} {}", change.kind, change.schema);
            if !change.table.is_empty() {
                name.push('.');
                name.push_str(&change.table);
            }
            if !change.column.is_empty() {
                name.push_str(&format!("({})", change.column));
            }
            name
        })
        .collect()
}

/// Whether a start may skip a configured approval plan: no table of the project
/// changes and nothing needs review. UDB's own auto-safe table changes (an upgrade)
/// count as nothing to approve, except under a signed-plan policy, where every
/// change needs its signature.
fn plan_has_nothing_to_approve(changes: &[ChangeOperation], signed_plan_required: bool) -> bool {
    changes.is_empty()
        || (!signed_plan_required
            && changes
                .iter()
                .all(|change| change.safety == ChangeSafety::SafeAuto)
            && project_changes_held_on_start(changes).is_empty())
}

async fn run_startup_lifecycle_core(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    schemas: &[ProtoSchema],
    force_sync: bool,
    // GAP 8: dry_run=true generates all SQL but does NOT execute it; safe for
    // pre-flight review in production environments.
    dry_run: bool,
    // With `dry_run`: refuse whatever a real start would refuse, instead of only planning.
    judge: bool,
) -> Result<StartupLifecycleReport, String> {
    // Native services (auth, …) migrate through this same diff/apply engine:
    // merge their proto-derived schemas into the catalog so their tables are
    // created/altered exactly like user tables. Proto is the single source of
    // truth — there is no separate hand-written DDL path. No-op when native
    // services are disabled or the merge fails.
    // Capture the project (custom) schema count BEFORE the native
    // merge so we can report the custom-vs-native split and warn when a project
    // loaded zero custom schemas (e.g. an over-eager UDB_PROTO_NAMESPACE filter
    // silently produced a UDB-only broker).
    let custom_schema_count = schemas.len();
    // Served input declaring tables in UDB SYSTEM schemas (`udb`, `udb_*`) is
    // legal ONLY when it matches the embedded system catalog (the self-hosting
    // case: serving the UDB repo's own proto tree). A vendored `udb proto
    // export` from an OLDER release silently SHADOWS the embedded copy in the
    // merge and then fails later in cryptic ways (e.g. field-number reuse
    // between an old export's synthetic audit columns and the current system
    // protos). Detect the mismatch at intake and fail with the actual fix.
    let system_schema_tables = stale_system_schema_inputs(schemas);
    let (merged_manifest, merged_schemas) =
        crate::runtime::native_catalog::merge_native(manifest, schemas);
    let manifest: &CatalogManifest = &merged_manifest;
    let schemas: &[ProtoSchema] = &merged_schemas;

    // The progress-log prefix MUST reflect the actual run mode.
    // Only an explicit force-sync may print "udb force-sync:" — a normal serve
    // bootstrap prints "udb migrate:" so operators don't think the destructive
    // command is running.
    let mode_label = if force_sync { "force-sync" } else { "migrate" };

    let native_schema_count = merged_schemas.len().saturating_sub(custom_schema_count);
    tracing::info!(
        custom_schemas = custom_schema_count,
        native_schemas = native_schema_count,
        total_schemas = merged_schemas.len(),
        "UDB manifest loaded: {custom_schema_count} custom schema(s) + {native_schema_count} UDB-native schema(s)"
    );
    if custom_schema_count == 0 {
        tracing::warn!(
            "no custom (project) schemas were loaded — the broker will serve only \
             UDB-native tables. If you expected your project schemas, check the proto \
             root and remove/relax UDB_PROTO_NAMESPACE."
        );
    }

    let mut engine = Engine::new_auto_id();
    let mut report = StartupLifecycleReport {
        run_id: engine.run_id.clone(),
        state: engine.state.as_str().to_string(),
        force_sync,
        dry_run,
        ..StartupLifecycleReport::default()
    };

    if !system_schema_tables.is_empty() {
        let message = format!(
            "served proto input declares {} table(s) in UDB system schemas that do not match \
             this broker's embedded system catalog: {}. The broker embeds its own system \
             catalog — do NOT serve `udb proto export` output (a vendored export from another \
             UDB version shadows the embedded copy and corrupts the catalog). Remove the \
             vendored udb/** protos from the served proto root; the export exists only for \
             imports and codegen.",
            system_schema_tables.len(),
            system_schema_tables
                .iter()
                .take(5)
                .cloned()
                .collect::<Vec<_>>()
                .join(", "),
        );
        runtime.emit_drift_metric("system_schema_in_input");
        report.errors.push(message.clone());
        return Err(report_failure_json(&report, message));
    }

    transition(
        &mut engine,
        &mut report,
        FsmState::Initialising,
        "bootstrapping migration ledger",
    )?;
    if !runtime.postgres_configured() {
        let message = "PostgreSQL is required before UDB can accept gRPC traffic".to_string();
        runtime.emit_drift_metric("postgres_unavailable");
        report
            .warnings
            .extend(runtime.init_report().warnings.iter().cloned());
        report.errors.push(message.clone());
        return Err(report_failure_json(&report, message));
    }
    // GAP 33: Acquire a PostgreSQL advisory lock before any schema modification
    // to prevent concurrent UDB instances racing during startup.
    //
    // The SESSION-level pg_try_advisory_lock is taken on a dedicated connection
    // and held from ledger bootstrap through the end of artifact apply (H4), so
    // two instances can never apply SQL artifacts concurrently. It is NOT an
    // xact-level lock: holding an open transaction (with AccessExclusiveLock
    // from ALTER TABLE on schema_migrations) across the apply phase would make
    // the apply connections block on the same table and deadlock. The holder
    // connection runs autocommit statements only and then sits idle, so it
    // holds the advisory lock and nothing else. It is released with
    // pg_advisory_unlock on success and closed (not pooled) on any early
    // return, so the lock can never be stranded on a pooled backend.
    // H4: the startup advisory-lock holder connection, kept until apply ends.
    let mut startup_lock: Option<sqlx::pool::PoolConnection<sqlx::Postgres>> = None;
    // H4: while this process holds the startup lock, in-process startup DDL
    // (`runtime::system::with_startup_ddl_lock`) is already serialized and must
    // not wait on our own session lock. Dropped on every exit path.
    let mut startup_lock_mark: Option<crate::runtime::system::StartupLockHeldMark> = None;
    if dry_run {
        report.step(
            FsmState::Initialising,
            "dry-run mode — skipping ledger and system catalog bootstrap",
        );
    } else if let Some(pool) = runtime.pg_pool_clone() {
        use crate::engine::PG_ADVISORY_LOCK_KEY;
        // UDB_FRICTION §6: the startup lock below is a PostgreSQL *session-level*
        // advisory lock. Over a transaction pooler (PgBouncer / Neon `-pooler`)
        // a "session" is not pinned to one server backend, so a crashed instance
        // can strand the lock on a pooled backend → every subsequent start sees
        // "another UDB instance holds the startup advisory lock" and crash-loops
        // forever. Warn loudly when the DSN looks pooled; point at the direct
        // endpoint + the `udb admin release-lock` recovery command.
        {
            let primary = &runtime.config().primary;
            let dsn = if !primary.direct_dsn.trim().is_empty() {
                primary.direct_dsn.clone()
            } else {
                primary.pooler_dsn.clone()
            };
            if looks_like_pooled_dsn(&dsn, primary.port) {
                let warning = "PostgreSQL DSN looks like a transaction-pooled endpoint \
                     (pgbouncer / Neon `-pooler` / port 6432). The startup advisory \
                     SESSION-lock is unsafe over a transaction pooler: a crashed instance \
                     can strand the lock and cause a permanent startup crash-loop. Point \
                     the broker at a direct/session endpoint, or clear a stale lock with \
                     `udb admin release-lock` (run it against the DIRECT DSN)."
                    .to_string();
                tracing::warn!("{warning}");
                report.warnings.push(warning);
            }
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|err| fail(runtime, &mut report, "advisory_lock_conn", err.to_string()))?;
        // H3: BOTH paths poll `pg_try_advisory_lock` with a bounded deadline.
        // A concurrent replica (HA pair, rolling restart) that loses the race
        // WAITS for the holder to finish bootstrap + apply and then runs its
        // own (idempotent) lifecycle, instead of exiting and relying on an
        // orchestrator restart. `force_sync` keeps its own tunable deadline;
        // a normal start waits up to `UDB_STARTUP_LOCK_WAIT_SECS` (default
        // 600s; 0 = fail fast after one attempt, the pre-fix behaviour).
        //   - pg_advisory_lock (blocking) is not safe with PgBouncer transaction
        //     pooling because SET lock_timeout is transaction-scoped and advisory
        //     locks are session-scoped, leading to unpredictable behaviour.
        //   - A retry loop with pg_try_advisory_lock is portable across all PG
        //     versions and pooling modes.
        // NW-universal: deadline + poll interval are operator-tunable via
        // `UDB_FORCE_SYNC_LOCK_TIMEOUT_SECS` / `UDB_STARTUP_LOCK_WAIT_SECS` and
        // `UDB_FORCE_SYNC_LOCK_POLL_MS` (default 500, range 50-30_000).
        let timeout_secs = if force_sync {
            force_sync_lock_timeout_secs()
        } else {
            startup_lock_wait_secs()
        };
        let poll_ms = force_sync_lock_poll_ms();
        // We distinguish three outcomes from each poll:
        //   Ok(true)  → lock acquired, proceed
        //   Ok(false) → lock held by another session, retry after sleep
        //   Err(_)    → DB-level failure (network, auth, etc.), abort immediately
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
        let mut lock_acquired = false;
        let mut announced_wait = false;
        loop {
            match sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
                .bind(PG_ADVISORY_LOCK_KEY)
                .fetch_one(&mut *conn)
                .await
            {
                Ok(true) => {
                    lock_acquired = true;
                    if force_sync {
                        report.step(
                            FsmState::Initialising,
                            format!(
                                "force_sync: acquired advisory lock ({:#x})",
                                PG_ADVISORY_LOCK_KEY
                            ),
                        );
                    }
                    break;
                }
                Ok(false) => {
                    if std::time::Instant::now() >= deadline {
                        break;
                    }
                    if !announced_wait {
                        announced_wait = true;
                        let note = format!(
                            "startup advisory lock ({:#x}) held by another UDB instance; \
                             waiting up to {timeout_secs}s for it to finish bootstrap/apply",
                            PG_ADVISORY_LOCK_KEY
                        );
                        tracing::info!("{note}");
                        report.step(FsmState::Initialising, note);
                    }
                    // Lock held by another session — wait and retry.
                    tokio::time::sleep(std::time::Duration::from_millis(poll_ms)).await;
                }
                Err(err) => {
                    // Distinct from "lock held" — this is a real DB error.
                    let message = if force_sync {
                        format!(
                            "force_sync: database error while polling advisory lock ({:#x}): {err}",
                            PG_ADVISORY_LOCK_KEY
                        )
                    } else {
                        format!(
                            "database error acquiring startup advisory lock ({:#x}): {err}",
                            PG_ADVISORY_LOCK_KEY
                        )
                    };
                    report.errors.push(message.clone());
                    return Err(report_failure_json(&report, message));
                }
            }
        }
        if !lock_acquired {
            let message = startup_lock_timeout_message(force_sync, timeout_secs);
            report.errors.push(message.clone());
            return Err(report_failure_json(&report, message));
        }
        report.step(
            FsmState::Initialising,
            format!(
                "acquired startup advisory session-lock ({:#x})",
                PG_ADVISORY_LOCK_KEY
            ),
        );
        // Run tracker DDL and system catalog bootstrap while holding the advisory
        // lock. All three operations (DDL, system catalog, unlock) MUST run on
        // the same `conn` that acquired the lock — session-level advisory locks
        // are bound to the backend PID, so using a different pool connection for
        // the unlock produces the PostgreSQL notice:
        //   "you don't own a lock of type ExclusiveLock"
        // execute_raw_sql() pulls a separate pool connection internally, so we
        // execute the DDL directly on `conn` here instead.
        // Execute tracker DDL on the same connection that holds the advisory lock.
        // We split on ";\n" and run each statement individually since sqlx does
        // not support executing multi-statement strings on a PoolConnection directly.
        for stmt in all_tracker_ddl_sql_for_schema(&runtime.config().migration.ledger_schema)
            .split(";\n")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if let Err(err) = sqlx::query(stmt).execute(&mut *conn).await {
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(PG_ADVISORY_LOCK_KEY)
                    .execute(&mut *conn)
                    .await;
                return Err(fail(runtime, &mut report, "tracker_ddl", err.to_string()));
            }
        }
        // ensure_system_catalog also needs to run on the same connection.
        // Run each system catalog statement individually on `conn`.
        for stmt in crate::runtime::system::system_catalog_statements_public() {
            if let Err(err) = sqlx::query(&stmt).execute(&mut *conn).await {
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(PG_ADVISORY_LOCK_KEY)
                    .execute(&mut *conn)
                    .await;
                return Err(fail(
                    runtime,
                    &mut report,
                    "system_catalog_ddl",
                    err.to_string(),
                ));
            }
        }
        // H4: keep holding the session lock through SQL-artifact apply, delta
        // apply, seeding and auto-alter, so two instances can never apply
        // artifacts concurrently. The holder connection is idle (autocommit, no
        // open transaction), so it holds no table locks and cannot deadlock the
        // apply connections. `close_on_drop` makes every early return (`?`)
        // CLOSE the backend instead of returning it to the pool, which releases
        // the session lock server-side rather than stranding it on a pooled
        // connection. The success path unlocks explicitly before `Completed`.
        conn.close_on_drop();
        startup_lock = Some(conn);
        startup_lock_mark = Some(crate::runtime::system::StartupLockHeldMark::hold());
        report.step(
            FsmState::Initialising,
            format!(
                "holding startup advisory session-lock ({:#x}) through artifact apply",
                PG_ADVISORY_LOCK_KEY
            ),
        );
    }

    transition(
        &mut engine,
        &mut report,
        FsmState::LoadProtoState,
        "loaded proto AST from startup input",
    )?;
    let checksum = schema_checksum(schemas)
        .map_err(|err| fail(runtime, &mut report, "schema_checksum", err.to_string()))?;
    report.step(
        FsmState::LoadProtoState,
        format!("schema checksum {checksum}"),
    );

    transition(
        &mut engine,
        &mut report,
        FsmState::ProtoChecksumLint,
        "validating catalog checksum and annotations",
    )?;
    let lint = lint_catalog(manifest);
    // UDB-CAT-002: retain the structured findings on the report itself (every
    // outcome — blocking, bypassed, or clean-with-warnings) so the FSM JSON
    // carries machine-readable identity + remediation, not only rendered lines.
    if !lint.items.is_empty() {
        report.lint_items = lint.items.clone();
        report.lint_error_count = lint.error_count;
        report.lint_warning_count = lint.warning_count;
    }
    if !lint.passed && !force_sync {
        runtime.emit_drift_metric("catalog_lint_failed");
        // Surface EVERY individual finding (kind, FQN/schema.table, source,
        // description) — not just the aggregate counts. Without this an operator
        // running `udb serve` / `udb admin dry-run` on a merged (embedded +
        // consumer) catalog saw only "N error(s), M warning(s)" and could not
        // identify which schemas blocked startup without patching UDB or forcing
        // a run. Each pushed line is also echoed per-error via tracing by
        // report_failure_json below.
        for item in &lint.items {
            // The flattened string arrays are DERIVED from the structured
            // findings (single source of truth: `report.lint_items`); the
            // structured tracing event carries each identity/remediation field
            // separately so log pipelines need not parse the rendered line.
            let line = item.display_line();
            tracing::error!(
                severity = ?item.severity,
                kind = %item.kind,
                schema = %item.schema,
                table = %item.table,
                column = %item.column,
                source_file = %item.source_file,
                description = %item.description,
                suggestion = %item.suggestion,
                "catalog lint finding"
            );
            match item.severity {
                LintSeverity::Error => report.errors.push(line),
                _ => report.warnings.push(line),
            }
        }
        let detail = lint
            .items
            .iter()
            .filter(|item| item.severity == LintSeverity::Error)
            .map(LintItem::display_line)
            .collect::<Vec<_>>()
            .join("\n");
        let message = format!(
            "catalog lint failed with {} error(s), {} warning(s):\n{detail}",
            lint.error_count, lint.warning_count
        );
        return Err(report_failure_json(&report, message));
    }
    // GAP 34: When force_sync bypasses lint errors, record each bypassed error
    // as a warning in the lifecycle report so there is a forensic audit trail.
    if !lint.passed && force_sync {
        runtime.emit_drift_metric("catalog_lint_bypassed");
        for item in lint
            .items
            .iter()
            .filter(|i| i.severity == LintSeverity::Error)
        {
            // Medium (review): the bypass audit trail is structured too, not
            // only a flattened warning line.
            tracing::warn!(
                severity = ?item.severity,
                kind = %item.kind,
                schema = %item.schema,
                table = %item.table,
                column = %item.column,
                source_file = %item.source_file,
                description = %item.description,
                suggestion = %item.suggestion,
                "catalog lint error BYPASSED by force_sync"
            );
            report
                .warnings
                .push(format!("[force_sync bypass] {}", item.display_line()));
        }
    }
    if lint.warning_count > 0 {
        report.warnings.push(format!(
            "catalog lint emitted {} warning(s)",
            lint.warning_count
        ));
        // Surface each warning individually (not just the count) so a dry-run /
        // serve that lints clean-but-noisy still tells the operator exactly which
        // schemas/tables produced the warnings.
        for item in lint
            .items
            .iter()
            .filter(|item| item.severity == LintSeverity::Warning)
        {
            tracing::warn!(
                severity = ?item.severity,
                kind = %item.kind,
                schema = %item.schema,
                table = %item.table,
                column = %item.column,
                source_file = %item.source_file,
                description = %item.description,
                suggestion = %item.suggestion,
                "catalog lint finding"
            );
            report.warnings.push(item.display_line());
        }
    }

    transition(
        &mut engine,
        &mut report,
        FsmState::PlanProtoDiff,
        "building startup migration plan",
    )?;
    let dsn_catalog = generate_unified_dsn_catalog(schemas, &DsnGenerationConfig::default())
        .map_err(|err| fail(runtime, &mut report, "dsn_catalog", err.to_string()))?;
    let provisioning_plan = try_build_provisioning_plan(manifest, &dsn_catalog.entries)
        .map_err(|err| fail(runtime, &mut report, "provisioning_plan", err))?;
    // Resolve the explicit recovery override once per lifecycle. Its presence
    // disables fast-start so a normal serve can reject misuse fail-closed.
    let replay_prior_checksum = migration_replay_prior_checksum();

    // ── §4 fast start (opt-in: UDB_STARTUP_SKIP_IF_UNCHANGED) ──────────────────
    // When the persisted manifest checksum already equals the current one, skip
    // the ENTIRE expensive generate/apply/provision/verify suite — otherwise the
    // broker re-runs hundreds of idempotent "… already exists, skipping" steps
    // plus live drift introspection on EVERY restart (~2 min over a remote DB).
    // The cheap advisory-lock + tracker-DDL + system-catalog bootstrap above
    // already ran. Reads ONLY the checksum (no multi-MB manifest_json fetch).
    // Overrides always take the full path. Tradeoff (same as skip_unchanged_verify):
    // external schema/store drift is not re-verified — `udb admin force-sync` is
    // the escape hatch.
    if runtime.config().migration.skip_if_unchanged
        && !force_sync
        && (!dry_run || judge)
        && !runtime.config().migration.force_reseed
        && !runtime.config().migration.emergency_auto_alter
        && replay_prior_checksum.is_none()
    {
        match runtime.load_last_manifest_checksum_if_exists().await {
            Ok(Some(stored)) if stored == manifest.checksum_sha256 => {
                // Drive the FSM through its legal terminal path with skip notes.
                for (state, note) in [
                    (
                        FsmState::GenerateSql,
                        "fast start: schema checksum unchanged — skipping SQL generation",
                    ),
                    (FsmState::ChecksumLint, "fast start: skipping checksum lint"),
                    (
                        FsmState::Applying,
                        "fast start: skipping apply + backend provisioning",
                    ),
                    (
                        FsmState::Verifying,
                        "fast start: skipping live drift verification",
                    ),
                    (
                        FsmState::Completed,
                        "startup lifecycle completed (fast start; manifest checksum unchanged)",
                    ),
                ] {
                    transition(&mut engine, &mut report, state, note)?;
                }
                report.verified_tables = manifest.tables.len();
                report.completed = true;
                if !dry_run {
                    note_broker_version(runtime, &mut report, &stored, false).await;
                }
                tracing::info!(
                    schema_checksum = %stored,
                    "UDB fast start: proto manifest checksum unchanged — skipped \
                     generate/apply/provision/verify (UDB_STARTUP_SKIP_IF_UNCHANGED)"
                );
                return Ok(report);
            }
            // Changed checksum or no prior ledger row → full startup path.
            Ok(_) => {}
            Err(err) => {
                report.warnings.push(format!(
                    "fast-start checksum probe failed ({}); running full startup lifecycle",
                    err.message()
                ));
            }
        }
    }

    // ── Manifest-derived backend preflight (BEFORE SQL apply) ──────────────────
    // The manifest knows which non-Postgres backends it requires (vector
    // collections → Qdrant, object buckets → S3/MinIO). Previously a missing
    // backend was only discovered AFTER the full SQL migration pass (minutes
    // against a remote DB), and surfaced as ambiguous "drift". Check the whole
    // required set up front and fail fast with ONE consolidated error so the
    // operator fixes infra before paying the slow SQL cost.
    {
        let mut missing: Vec<String> = Vec::new();
        for action in &provisioning_plan.actions {
            match action.resource_kind.as_str() {
                "vector_collection" if !runtime.qdrant_configured() => missing.push(format!(
                    "vector collection '{}' requires Qdrant — set UDB_QDRANT_URL (or QDRANT_URL)",
                    action.resource_name
                )),
                "bucket" if !runtime.s3_configured() => missing.push(format!(
                    "object bucket '{}' requires S3/MinIO — set UDB_MINIO_ENDPOINT (or S3_ENDPOINT)",
                    action.resource_name
                )),
                _ => {}
            }
        }
        if !missing.is_empty() {
            let summary = format!(
                "manifest requires {} backend resource(s) that are not configured:\n  - {}",
                missing.len(),
                missing.join("\n  - ")
            );
            if (dry_run && !judge) || allow_degraded_backend_startup(runtime) {
                report.warnings.push(summary);
            } else {
                // category=backend_missing (NOT schema drift).
                return Err(fail(runtime, &mut report, "backend_missing", summary));
            }
        }
    }

    // Load the prior manifest here — before SQL generation — so we can skip the
    // bootstrap apply entirely when the proto checksum is unchanged.  Previously
    // this was loaded a second time after the apply block, which meant every run
    // unconditionally re-executed hundreds of idempotent CREATE TABLE/INDEX
    // statements even when nothing had changed.
    let prior_selection = if dry_run && !judge {
        load_prior_manifest_for_dry_run(runtime, manifest, &mut report, replay_prior_checksum)
            .await?
    } else {
        load_prior_manifest_for_apply(
            runtime,
            manifest,
            &mut report,
            force_sync,
            replay_prior_checksum,
        )
        .await?
    };
    let PriorManifestSelection {
        manifest: prior_manifest,
        latest_checksum: expected_latest_checksum,
    } = prior_selection;

    // Name the LEDGER SOURCE whenever a prior manifest is in play. Operators
    // with multiple DSN env vars (UDB_PG_DSN vs DATABASE_URL) have inspected
    // the WRONG database for hours because nothing said which database the
    // prior manifest was read from.
    let ledger_identity = if let Some(prior) = prior_manifest.as_ref() {
        let identity = runtime.manifest_ledger_identity().await;
        report.step(
            FsmState::PlanProtoDiff,
            format!(
                "prior manifest ledger: {identity} checksum={}",
                prior.checksum_sha256
            ),
        );
        identity
    } else {
        String::new()
    };

    // A run whose INPUT contains zero custom schemas while the prior manifest
    // still records custom tables would plan a DropTable for every previously
    // known app table. That is virtually always a misconfiguration (an
    // over-eager namespace filter or a wrong proto root), not an intentional
    // teardown — abort BEFORE planning instead of producing a drop-everything
    // plan. An operator who really means it sets UDB_ALLOW_EMPTY_CUSTOM_INPUT=1.
    if custom_schema_count == 0
        && std::env::var("UDB_ALLOW_EMPTY_CUSTOM_INPUT")
            .ok()
            .as_deref()
            != Some("1")
        && let Some(prior) = prior_manifest.as_ref()
    {
        let prior_custom: Vec<String> = prior
            .tables
            .iter()
            .filter(|t| !(t.schema == "udb" || t.schema.starts_with("udb_")))
            .map(|t| format!("{}.{}", t.schema, t.table))
            .collect();
        if !prior_custom.is_empty() {
            return Err(fail(
                runtime,
                &mut report,
                "empty_custom_input_with_prior_tables",
                schema_refusal(format!(
                    "the served proto input contains 0 custom schemas but the prior manifest \
                     ({ledger_identity}) records {} custom table(s) (e.g. {}). Planning would \
                     drop every previously-known app table. Check the proto root and \
                     UDB_PROTO_NAMESPACE; set UDB_ALLOW_EMPTY_CUSTOM_INPUT=1 only if removing \
                     all custom tables is intentional.",
                    prior_custom.len(),
                    prior_custom
                        .iter()
                        .take(5)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", "),
                )),
            ));
        }
    }

    let checksum_unchanged = prior_manifest
        .as_ref()
        .map(|p| p.checksum_sha256 == manifest.checksum_sha256)
        .unwrap_or(false);

    transition(
        &mut engine,
        &mut report,
        FsmState::GenerateSql,
        "generating bootstrap SQL artifacts",
    )?;

    // Backend capability checks are performed inline at each execution point below.
    // Non-Postgres backends (Redis keyspaces, MinIO buckets, Qdrant collections)
    // are handled by their own provisioning arms and silently skipped when inactive.

    transition(
        &mut engine,
        &mut report,
        FsmState::ChecksumLint,
        "SQL artifact checksums accepted",
    )?;

    transition(
        &mut engine,
        &mut report,
        FsmState::Applying,
        "applying SQL and backend provisioning actions",
    )?;

    // ── Single canonical migration approval (one plan, one decision) ──────────
    // Startup previously ran TWO independent approval gates in the same pass: the
    // bootstrap SQL-artifact gate (which diffed the proto catalog against `None`,
    // an artifact-only subset) and the schema-diff gate (the full prior→current
    // diff), both reading the SAME `migration.require_approval_plan` and both
    // demanding EXACT operation counts. Those counts differ, so no single plan
    // could satisfy both and any upgrade carrying both bootstrap artifacts and a
    // non-empty schema diff crash-looped. It was also an atomicity hole: bootstrap
    // SQL and backend provisioning could mutate project state before the full plan
    // ever reached its gate.
    //
    // Compute the canonical change set ONCE (from the prior manifest when one
    // exists, else from empty), reject Blocked ops, and take ONE approval decision
    // HERE — before the pre-migrate hook, bootstrap SQL, provisioning, or delta —
    // then authorize BOTH apply phases from it. The SQL executor's per-artifact
    // checksum ledger still governs what is physically (re)applied, so an
    // already-recorded artifact is skipped rather than re-approved.
    let canonical_changes = canonical_migration_changes(prior_manifest.as_ref(), manifest);
    let mut migration_authorized_via_plan = false;
    if (!dry_run || judge) && !checksum_unchanged {
        let blocked: Vec<String> = canonical_changes
            .iter()
            .filter(|c| c.safety == ChangeSafety::Blocked)
            .map(|c| {
                format!(
                    "{:?} {}.{}({}) [Blocked: {}]",
                    c.kind, c.schema, c.table, c.column, c.blocked_reason
                )
            })
            .collect();
        if !blocked.is_empty() {
            let blocked_changes: Vec<&ChangeOperation> = canonical_changes
                .iter()
                .filter(|c| c.safety == ChangeSafety::Blocked)
                .collect();
            if let Some(missing) = missing_from_protos(&blocked_changes) {
                let project = std::env::var("UDB_PROJECT_ID")
                    .ok()
                    .filter(|value| !value.trim().is_empty())
                    .unwrap_or_else(|| "default".to_string());
                let active = runtime
                    .active_project_catalog_schema_checksum(&project)
                    .await
                    .ok()
                    .flatten();
                let message = protos_behind_message(
                    &project,
                    active
                        .as_ref()
                        .map(|(id, checksum)| (id.as_str(), checksum.as_str())),
                    prior_manifest
                        .as_ref()
                        .map(|p| p.checksum_sha256.as_str())
                        .unwrap_or("<none>"),
                    &missing,
                );
                return Err(fail(
                    runtime,
                    &mut report,
                    "blocked_schema_change",
                    schema_refusal(message),
                ));
            }
            // Only drops in UDB's own tables: this broker is older than the one
            // that migrated the database. Nothing should be dropped then.
            let older_broker = canonical_changes
                .iter()
                .filter(|c| c.safety == ChangeSafety::Blocked)
                .all(|c| {
                    matches!(c.kind, ChangeKind::DropTable | ChangeKind::DropColumn)
                        && (c.schema == "udb" || c.schema.starts_with("udb_"))
                });
            let way_back = if older_broker {
                " A newer UDB version migrated this database. Do not drop anything: to start this \
                 older broker, stop every newer one and run `udb upgrade step-back` with the \
                 newer binary (0.6.30 or later)."
            } else {
                ""
            };
            return Err(fail(
                runtime,
                &mut report,
                "blocked_schema_change",
                schema_refusal(format!(
                    "{} migration change(s) are blocked and cannot be applied even with an approved plan: {}; \
                     prior manifest: {ledger_identity} checksum={}.{way_back}",
                    blocked.len(),
                    blocked.join("; "),
                    prior_manifest
                        .as_ref()
                        .map(|p| p.checksum_sha256.as_str())
                        .unwrap_or("<none>"),
                )),
            ));
        }
        let review_count = canonical_changes
            .iter()
            .filter(|c| c.safety == ChangeSafety::RequiresReview)
            .count();
        let approval_plan_configured = !runtime
            .config()
            .migration
            .require_approval_plan
            .trim()
            .is_empty();
        // UDB_MIGRATE_ENABLED=false: the project's schema changes only through an approved
        // plan. Refuse before anything of the project's is touched; UDB's own tables are
        // exempt, since the broker cannot run without them.
        if !runtime.config().migration.apply_on_start && !force_sync && !approval_plan_configured {
            let held = project_changes_held_on_start(&canonical_changes);
            if !held.is_empty() {
                return Err(fail(
                    runtime,
                    &mut report,
                    "migrate_disabled",
                    schema_refusal(format!(
                        "UDB_MIGRATE_ENABLED=false and the protos change the project's schema \
                         ({} change(s): {}). A start applies no project schema change while \
                         migration is off; nothing was applied. Review them with `udb plan`, \
                         approve the plan and point UDB_MIGRATION_APPROVAL_PLAN at it, or set \
                         UDB_MIGRATE_ENABLED=true for this start",
                        held.len(),
                        held.iter().take(10).cloned().collect::<Vec<_>>().join("; ")
                    )),
                ));
            }
        }
        // Validate once when there is review-required work OR a plan is configured
        // for an otherwise auto-safe migration (preserving the explicit-plan gate).
        // Fails closed on a missing plan for review work, or on any count / checksum
        // / operations-hash mismatch, before a single row is mutated.
        // A configured plan guards the PROJECT's schema. When the protos changed but
        // the project's tables did not (a comment, a service, or only UDB's own
        // tables after an upgrade), a leftover plan has nothing to approve, and
        // refusing would crash-loop a broker whose database is already right.
        let signed_plan_required = approval_policy_requires_signed_plan(
            &ApprovalConfig::from_env(),
            std::env::var_os("UDB_APPROVAL_SIGNING_KEY").is_some(),
        );
        if approval_plan_configured
            && plan_has_nothing_to_approve(&canonical_changes, signed_plan_required)
        {
            tracing::warn!(
                target: "udb.migration",
                approval_plan = %runtime.config().migration.require_approval_plan.trim(),
                udb_table_changes = canonical_changes.len(),
                "the protos differ from the last applied ones but change no table of the project; starting without the configured approval plan"
            );
        } else if review_count > 0 || approval_plan_configured {
            require_approved_plan_for_changes(
                runtime,
                &mut report,
                manifest,
                &canonical_changes,
                "migration_approval",
                |path| {
                    if review_count > 0 {
                        format!(
                            "approved plan {path} accepted for the canonical migration ({review_count} review-required change(s))"
                        )
                    } else {
                        format!("approved plan {path} accepted (canonical diff matches)")
                    }
                },
            )?;
            migration_authorized_via_plan = true;
        }
    }

    // Skip bootstrap SQL generation and application when the proto checksum
    // matches the last recorded run.  All the CREATE TABLE/INDEX/POLICY
    // statements are idempotent, but sending them to a cloud database (Neon,
    // Supabase, RDS) on every run wastes 5-30 s and produces noisy slow-query
    // warnings.
    //
    // force_sync and force_reseed both bypass the checksum shortcut. force_sync
    // is an operator assertion that live state may need reconciliation even when
    // the proto checksum is unchanged; the schema_migrations ledger's
    // per-artifact applied_set still protects partial-failure recovery.
    // Pre-migrate hook: execute the operator's SQL file before any migration
    // SQL is applied. A failure here aborts the run (fail-closed).
    let pre_hook = runtime
        .config()
        .migration
        .pre_migrate_sql
        .trim()
        .to_string();
    if !pre_hook.is_empty() && (!dry_run || judge) {
        match fs::read_to_string(&pre_hook) {
            Ok(_) if dry_run => {}
            Ok(sql) => {
                runtime
                    .execute_raw_sql(&sql, "pre_migrate_sql hook")
                    .await
                    .map_err(|err| {
                        fail(
                            runtime,
                            &mut report,
                            "pre_migrate_hook",
                            format!("pre-migrate hook {pre_hook} failed: {err}"),
                        )
                    })?;
                report.step(
                    FsmState::Applying,
                    format!("ran pre-migrate hook {pre_hook}"),
                );
            }
            Err(err) => {
                return Err(fail(
                    runtime,
                    &mut report,
                    "pre_migrate_hook",
                    format!("cannot read pre-migrate hook {pre_hook}: {err}"),
                ));
            }
        }
    }

    let force_reseed = runtime.config().migration.force_reseed;
    if checksum_unchanged && !force_reseed && !force_sync {
        report.step(
            FsmState::Applying,
            if dry_run {
                format!(
                    "proto checksum {} unchanged — DRY RUN would skip bootstrap SQL apply (set migration.force_reseed=true or force_sync=true to override)",
                    &manifest.checksum_sha256[..8.min(manifest.checksum_sha256.len())]
                )
            } else {
                format!(
                    "proto checksum {} unchanged — skipping bootstrap SQL apply (set migration.force_reseed=true or force_sync=true to override)",
                    &manifest.checksum_sha256[..8.min(manifest.checksum_sha256.len())]
                )
            },
        );
        report.applied_sql_artifacts = 0;
    } else {
        check_rows_before_change(
            runtime,
            &mut report,
            manifest,
            &canonical_changes,
            dry_run && !judge,
        )
        .await?;
        let sql_artifacts = generate_bootstrap_sql(schemas, &SqlGenerationConfig::default())
            .map_err(|err| fail(runtime, &mut report, "generate_sql", err.to_string()))?;
        report.pending_migration_files = if dry_run {
            sql_artifacts.len() as i64
        } else {
            0
        };
        for artifact in &sql_artifacts {
            report
                .migration_metric_operations
                .push(MigrationMetricOperation {
                    kind: if artifact.kind.trim().is_empty() {
                        "bootstrap_sql".to_string()
                    } else {
                        artifact.kind.clone()
                    },
                    schema: artifact.schema.clone(),
                    safety: if sql_artifact_requires_review(&artifact.content) {
                        "requires_review".to_string()
                    } else {
                        "auto".to_string()
                    },
                });
        }

        // GAP 8: In dry-run mode, collect artifact SQL for the plan report instead of executing.
        if dry_run {
            let held = review_required_sql_artifacts(&sql_artifacts);
            if !held.is_empty() {
                report.warnings.push(format!(
                    "{} review-required bootstrap SQL artifact(s) would be held for manual approval: {}",
                    held.len(),
                    held.join("; ")
                ));
            }
            report.step(
                FsmState::Applying,
                format!(
                    "{} artifact(s) — DRY RUN (not applied)",
                    sql_artifacts.len()
                ),
            );
            for artifact in &sql_artifacts {
                report.dry_run_plan.push(format!(
                    "-- {}: {}\n{}",
                    artifact.rel_path, artifact.schema, artifact.content
                ));
            }
        } else {
            let held = review_required_sql_artifacts(&sql_artifacts);
            // The canonical approval decision above already authorized (or
            // rejected, before any mutation) every review-required change in this
            // migration. Fail closed here ONLY when the canonical change set still
            // has PENDING review-required SQL-artifact work that the single gate
            // did not authorize. A generator marker for an artifact already
            // recorded in the ledger — unchanged since the prior manifest, or
            // re-emitted under force_sync — is neither re-approved nor re-applied
            // (`execute_sql_artifacts` skips it by content checksum).
            if !held.is_empty()
                && !migration_authorized_via_plan
                && canonical_changes.iter().any(|c| {
                    c.kind == ChangeKind::ApplySqlArtifact
                        && c.safety == ChangeSafety::RequiresReview
                })
            {
                reject_review_required_sql_artifacts(runtime, &mut report, &sql_artifacts)?;
            }
            // Open a durable run record BEFORE applying, and close it either way.
            // A run that applied hundreds of artifacts and then failed used to
            // leave `udb_migration_runs` empty — no record of what an upgrade did
            // to the database, which is exactly when forensics matter.
            let audit_run = open_migration_run(runtime, &manifest.checksum_sha256).await;
            let applied =
                apply_and_count(runtime, &mut report, &sql_artifacts, true, mode_label).await;
            if let Some((sink, run_id)) = audit_run.as_ref() {
                let (state, detail) = match &applied {
                    Ok(()) => ("COMPLETED", String::new()),
                    Err(err) => ("ERROR", err.clone()),
                };
                if let Err(err) =
                    crate::migration::MigrationAuditSink::finish_run(sink, run_id, state, &detail)
                        .await
                {
                    tracing::warn!(error = %err, "migration audit: could not close the run record");
                }
            }
            applied.map_err(|err| fail(runtime, &mut report, "apply_sql", err))?;
        }
    }

    if dry_run {
        report.step(
            FsmState::Applying,
            format!(
                "{} backend provisioning action(s) — DRY RUN (not applied)",
                provisioning_plan.actions.len()
            ),
        );
    } else {
        for action in &provisioning_plan.actions {
            match action.resource_kind.as_str() {
                "table" => {}
                "vector_collection" => {
                    if !runtime.qdrant_configured() {
                        if allow_degraded_backend_startup(runtime) {
                            report.warnings.push(format!(
                                "skipped vector collection '{}' because qdrant is not configured",
                                action.resource_name
                            ));
                            continue;
                        }
                        return Err(fail(
                            runtime,
                            &mut report,
                            "qdrant_required",
                            format!(
                                "manifest requires vector collection '{}' but qdrant is not configured",
                                action.resource_name
                            ),
                        ));
                    }
                    let store = manifest
                        .stores
                        .iter()
                        .find(|store| store.resource_name == action.resource_name)
                        .ok_or_else(|| {
                            fail(
                                runtime,
                                &mut report,
                                "qdrant_store_lookup",
                                format!("missing manifest store {}", action.resource_name),
                            )
                        })?;
                    if let Err(err) = runtime.ensure_qdrant_store(store).await {
                        // C3: a per-backend apply DRIFT (qdrant unreachable / collection
                        // mismatch) must NOT exit the whole broker under STARTUP_FORCE_SYNC.
                        // When degraded-backend startup is allowed, emit the drift metric,
                        // warn, and keep serving the other backends; otherwise stay
                        // fail-closed (explicit flag, not force-sync). bug_report.md C3.
                        if allow_degraded_backend_startup(runtime) {
                            runtime.emit_drift_metric("qdrant_apply");
                            report.warnings.push(format!(
                                "degraded: vector collection '{}' apply failed; qdrant serving degraded: {err}",
                                action.resource_name
                            ));
                        } else {
                            return Err(fail(
                                runtime,
                                &mut report,
                                "qdrant_apply",
                                err.to_string(),
                            ));
                        }
                    }
                }
                "bucket" => {
                    if !runtime.s3_configured() {
                        if allow_degraded_backend_startup(runtime) {
                            report.warnings.push(format!(
                                "skipped object bucket '{}' because s3/minio is not configured",
                                action.resource_name
                            ));
                            continue;
                        }
                        return Err(fail(
                            runtime,
                            &mut report,
                            "s3_required",
                            format!(
                                "manifest requires object bucket '{}' but s3/minio is not configured",
                                action.resource_name
                            ),
                        ));
                    }
                    let store = manifest
                        .stores
                        .iter()
                        .find(|store| store.resource_name == action.resource_name)
                        .ok_or_else(|| {
                            fail(
                                runtime,
                                &mut report,
                                "s3_store_lookup",
                                format!("missing manifest store {}", action.resource_name),
                            )
                        })?;
                    if let Err(err) = runtime.ensure_s3_bucket(store).await {
                        // C3: object-store apply drift degrades the object backend
                        // instead of crashing the broker, when allowed. bug_report.md C3.
                        if allow_degraded_backend_startup(runtime) {
                            runtime.emit_drift_metric("s3_apply");
                            report.warnings.push(format!(
                                "degraded: object bucket '{}' apply failed; s3/minio serving degraded: {err}",
                                action.resource_name
                            ));
                        } else {
                            return Err(fail(runtime, &mut report, "s3_apply", err.to_string()));
                        }
                    }
                }
                "collection" | "graph" | "column_table" | "measurement" | "experiment" => {
                    let store = manifest
                        .stores
                        .iter()
                        .find(|store| store.resource_name == action.resource_name)
                        .ok_or_else(|| {
                            fail(
                                runtime,
                                &mut report,
                                "backend_store_lookup",
                                format!("missing manifest store {}", action.resource_name),
                            )
                        })?;
                    let spec_json =
                        crate::generation::backends::store_ensure_spec(store, manifest).to_string();
                    match runtime
                        .ensure_resource_backend(&action.backend, &action.resource_name, &spec_json)
                        .await
                    {
                        Ok(()) => report.step(
                            FsmState::Applying,
                            format!(
                                "ensured {} resource {}",
                                action.backend, action.resource_name
                            ),
                        ),
                        Err(err) if err.code() == tonic::Code::FailedPrecondition => {
                            report.warnings.push(format!(
                                "skipped {} provisioning for inactive backend resource {}: {}",
                                action.backend,
                                action.resource_name,
                                err.message()
                            ));
                        }
                        Err(err) => {
                            // C3: a configured backend's resource-apply drift degrades
                            // that backend instead of exiting the whole broker, when
                            // degraded startup is allowed. bug_report.md C3.
                            if allow_degraded_backend_startup(runtime) {
                                runtime.emit_drift_metric("backend_apply");
                                report.warnings.push(format!(
                                    "degraded: {} resource '{}' apply failed; backend serving degraded: {}",
                                    action.backend,
                                    action.resource_name,
                                    err
                                ));
                            } else {
                                return Err(fail(
                                    runtime,
                                    &mut report,
                                    "backend_apply",
                                    err.to_string(),
                                ));
                            }
                        }
                    }
                }
                "keyspace" => {
                    // Redis keyspaces have no DDL to apply — schema is expressed
                    // via generated redis artifacts. Nothing to do here.
                }
                other => report.warnings.push(format!(
                    "no provisioning path for {} resource '{}' of kind '{other}'; UDB did not \
                     create it",
                    action.backend, action.resource_name
                )),
            }
        }
    }

    // ── Proto-diff auto-alter ─────────────────────────────────────────────────
    // Use the prior manifest loaded earlier (before the apply block) to compute
    // the diff.  If the proto changed since the last run, generate ALTER TABLE
    // (and equivalent) statements and apply them before the verify step runs.
    match &prior_manifest {
        Some(prior) if prior.checksum_sha256 != manifest.checksum_sha256 => {
            // Derive the SAME canonical set the approval gate validated
            // (relational + per-backend), not `diff_manifests` alone. The old
            // comment below claimed the two were identical; they are not
            // whenever the manifest carries a Qdrant/Mongo/Neo4j/ClickHouse/S3
            // delta, and the difference was silently dropped here after being
            // counted, approved, and hashed upstream.
            let changes = canonical_migration_changes(Some(prior), manifest);
            record_change_metric_operations(&mut report, &changes);

            // Of those backend operations only the CREATE kinds have an apply
            // path — the desired-state ENSURE provisioning above brings a new
            // collection/bucket/constraint into being. The UPDATE and DROP kinds
            // have no renderer and no executor anywhere, so continuing would
            // record the new manifest as applied while the store still holds the
            // old geometry, and the next boot would fast-start straight over the
            // divergence. Fail closed instead of diverging silently.
            let unappliable: Vec<String> = changes
                .iter()
                .filter(|change| change_has_no_executor(&change.kind))
                .map(|change| format!("{:?} {}.{}", change.kind, change.schema, change.table))
                .collect();
            if !unappliable.is_empty() {
                // RECOVERY PATH. The diff is derived prior-manifest → current
                // manifest, and the stored manifest only advances after a
                // SUCCESSFUL startup — so reconciling the store by hand does not
                // clear this condition on its own, and refusing unconditionally
                // would deadlock the broker until the proto change was reverted.
                // The operator asserts "I have reconciled the backend myself" by
                // setting the ack variable; startup then proceeds, the manifest
                // advances, and the condition clears permanently. The assertion
                // is recorded as a warning so it shows up in the startup report
                // rather than being an invisible override.
                if manual_backend_reconciliation_acknowledged() {
                    report.warnings.push(format!(
                        "operator acknowledged manual backend reconciliation for changes UDB \
                         cannot apply ({}); recording the new manifest as current. Verify the \
                         store geometry matches the proto — nothing re-checks it after this.",
                        unappliable.join(", ")
                    ));
                } else {
                    return Err(fail(
                        runtime,
                        &mut report,
                        "backend_delta_unappliable",
                        format!(
                            "the manifest requires changes UDB cannot apply automatically \
                             ({}). Applying the rest would record this manifest as current while \
                             the store keeps its previous geometry, and the next boot would \
                             fast-start over the divergence. Either revert the proto change, or \
                             reconcile the store by hand and set {}=true to acknowledge it — \
                             hand-reconciliation alone does NOT clear this, because the diff is \
                             computed against the stored manifest, which only advances on a \
                             successful start.",
                            unappliable.join(", "),
                            ACK_MANUAL_BACKEND_RECONCILIATION_ENV
                        ),
                    ));
                }
            }

            // The approval decision and the Blocked-op rejection were made ONCE,
            // upfront, against the canonical change set (identical to this diff),
            // before any project mutation. Reuse that single decision instead of
            // re-comparing the same plan against a second change set — the
            // dual-gate count mismatch that used to deadlock any upgrade carrying
            // both bootstrap artifacts and a schema diff. `approved_via_plan` lets
            // the delta apply below skip the artifact-marker re-gate.
            let approved_via_plan = migration_authorized_via_plan;

            // The ordinary generator is intentionally unattended-safe and
            // excludes RequiresReview operations. Once the exact canonical
            // change set has passed the approval gate above, use the explicit
            // approved generator so the reviewed operations are not silently
            // dropped while the new manifest is recorded as applied.
            let delta = generate_startup_delta(manifest, &changes, approved_via_plan, dry_run);
            report.pending_migration_files = if dry_run { delta.len() as i64 } else { 0 };
            report.step(
                FsmState::Applying,
                format!(
                    "proto changed ({prior_ck} → {new_ck}): {n} delta artifact(s)",
                    prior_ck = &prior.checksum_sha256[..8.min(prior.checksum_sha256.len())],
                    new_ck = &manifest.checksum_sha256[..8.min(manifest.checksum_sha256.len())],
                    n = delta.len(),
                ),
            );
            if !delta.is_empty() && !dry_run {
                // Same shared review gate as the first-bootstrap branch: a
                // changed review-required artifact must abort BEFORE the delta
                // execute list runs — UNLESS an approved plan already authorized
                // this diff above, in which case re-blocking its own delta would
                // defeat the four-eyes apply. Without approval, the change-level
                // gate already rejected any RequiresReview diff; this keeps the
                // artifact-marker gate fail-closed with one source of truth.
                if !approved_via_plan {
                    reject_review_required_sql_artifacts(runtime, &mut report, &delta)?;
                }
                // Apply the delta (ALTER TABLE, ADD COLUMN, …) against the live DB.
                apply_and_count(runtime, &mut report, &delta, true, mode_label)
                    .await
                    .map_err(|err| fail(runtime, &mut report, "apply_delta_sql", err))?;

                // Write the delta artifacts to db_ops/postgres/bootstrap/ so operators
                // have a clear, committed audit trail of every schema change.
                let db_ops_root = resolve_db_ops_root(runtime);
                let bootstrap_dir = db_ops_root.join("postgres").join("bootstrap");
                match std::fs::create_dir_all(&bootstrap_dir) {
                    Err(err) => {
                        return Err(fail(
                            runtime,
                            &mut report,
                            "write_bootstrap_artifacts",
                            format!(
                                "could not create bootstrap dir {}: {err}",
                                bootstrap_dir.display()
                            ),
                        ));
                    }
                    Ok(()) => {
                        for artifact in &delta {
                            let dest = bootstrap_dir.join(&artifact.rel_path);
                            if let Some(parent) = dest.parent() {
                                std::fs::create_dir_all(parent).map_err(|err| {
                                    fail(
                                        runtime,
                                        &mut report,
                                        "write_bootstrap_artifacts",
                                        format!(
                                            "could not create bootstrap artifact dir {}: {err}",
                                            parent.display()
                                        ),
                                    )
                                })?;
                            }
                            match std::fs::write(&dest, artifact.content.as_bytes()) {
                                Err(err) => {
                                    return Err(fail(
                                        runtime,
                                        &mut report,
                                        "write_bootstrap_artifacts",
                                        format!(
                                            "could not write bootstrap artifact {}: {err}",
                                            artifact.rel_path
                                        ),
                                    ));
                                }
                                Ok(()) => report.step(
                                    FsmState::Applying,
                                    format!("wrote bootstrap/{}", artifact.rel_path),
                                ),
                            }
                        }
                    }
                }
            }
        }
        Some(_) => {
            report.step(
                FsmState::Applying,
                "proto checksum unchanged — no delta required",
            );
        }
        None => {
            report.step(
                FsmState::Applying,
                "no prior manifest found — baseline apply is the initial migration",
            );
        }
    }

    let db_ops_root = resolve_db_ops_root(runtime);
    let seeders_dir = resolve_seeders_dir(&db_ops_root);
    let seed_artifacts = load_seed_artifacts_from_dir(&seeders_dir)
        .map_err(|err| fail(runtime, &mut report, "load_seed_artifacts", err))?;
    if seed_artifacts.is_empty() {
        report.step(
            FsmState::Applying,
            format!("no seed artifacts found in {}", seeders_dir.display()),
        );
    } else if dry_run {
        report.step(
            FsmState::Applying,
            format!(
                "{} seed artifact(s) — DRY RUN (not applied)",
                seed_artifacts.len()
            ),
        );
        for artifact in &seed_artifacts {
            report
                .dry_run_plan
                .push(format!("-- seed artifact: {}", artifact.rel_path));
        }
    } else {
        apply_and_count(runtime, &mut report, &seed_artifacts, false, mode_label)
            .await
            .map_err(|err| fail(runtime, &mut report, "apply_seed_sql", err))?;
        report.step(
            FsmState::Applying,
            format!(
                "seed routine checked {} artifact(s) in {}",
                seed_artifacts.len(),
                seeders_dir.display()
            ),
        );
    }

    // Post-migrate hook: execute the operator's SQL file after all migrations
    // and seeds. A failure here is non-fatal (logged as a warning).
    let post_hook = runtime
        .config()
        .migration
        .post_migrate_sql
        .trim()
        .to_string();
    if !post_hook.is_empty() && !dry_run {
        match fs::read_to_string(&post_hook) {
            Ok(sql) => match runtime.execute_raw_sql(&sql, "post_migrate_sql hook").await {
                Ok(()) => report.step(
                    FsmState::Applying,
                    format!("ran post-migrate hook {post_hook}"),
                ),
                Err(err) => report
                    .warnings
                    .push(format!("post-migrate hook {post_hook} failed: {err}")),
            },
            Err(err) => report
                .warnings
                .push(format!("cannot read post-migrate hook {post_hook}: {err}")),
        }
    }

    transition(
        &mut engine,
        &mut report,
        FsmState::Verifying,
        "verifying live backend topology",
    )?;
    // Verify by default even when the proto checksum is unchanged. External
    // schema drift can happen after a successful run, and a proto checksum alone
    // cannot prove the live database still matches it. Operators who explicitly
    // accept that risk can set migration.skip_unchanged_verify=true.
    //
    // #133: live DB-vs-proto drift the verifier surfaces. When emergency
    // auto-alter is enabled, this is carried into the auto-alter block below and
    // fed to the repair planner instead of fail-closing the startup — lint of
    // the proto manifest alone can never produce missing-table/column drift.
    let emergency_auto_alter = runtime.config().migration.emergency_auto_alter;
    let skip_unchanged_verify = runtime.config().migration.skip_unchanged_verify;
    let mut pg_drift: Vec<crate::runtime::core::ManifestDrift> = Vec::new();
    // A start with nothing pending verifies the schema as it is, so a check can too.
    let verifies_as_is = judge && checksum_unchanged && !force_reseed && !force_sync;
    if dry_run && !verifies_as_is {
        report.step(
            FsmState::Verifying,
            "dry-run mode — skipping pg_catalog verification (SQL not applied)".to_string(),
        );
        report.verified_tables = manifest.tables.len();
    } else if checksum_unchanged && !force_reseed && !force_sync && skip_unchanged_verify {
        report.step(
            FsmState::Verifying,
            format!(
                "proto checksum {} unchanged — skipping pg_catalog verification because migration.skip_unchanged_verify=true",
                &manifest.checksum_sha256[..8.min(manifest.checksum_sha256.len())]
            ),
        );
        report.verified_tables = manifest.tables.len();
    } else {
        let drift = runtime
            .verify_postgres_manifest_drift(manifest)
            .await
            .map_err(|err| fail(runtime, &mut report, "postgres_verify", err.to_string()))?;
        report.verified_tables = manifest.tables.len();
        if !drift.is_empty() {
            runtime.emit_drift_metric("postgres_manifest_mismatch");
            if emergency_auto_alter {
                // #133: defer to the emergency auto-alter block, which feeds this
                // live drift into the repair planner and applies the safe repairs.
                report.step(
                    FsmState::Verifying,
                    format!(
                        "detected {} schema drift finding(s); deferring to emergency auto-alter",
                        drift.len()
                    ),
                );
                pg_drift = drift;
            } else {
                // Every drift finding names its schema/table/column. Route them
                // through `report_failure_json` like every other failure path so
                // each one is emitted as its own `tracing::error!` line —
                // serializing the report inline here skipped that, leaving the
                // operator with a headline that named no differing object and a
                // compact JSON blob. On a 221-schema deployment "something
                // differs" is not actionable.
                let finding_count = drift.len();
                report.errors.extend(drift.into_iter().map(|d| d.message));
                // State the consequence explicitly: the DDL already landed, and
                // the new manifest is deliberately NOT recorded, so a restart
                // re-verifies the same way rather than silently converging.
                report.errors.push(format!(
                    "{finding_count} live-schema drift finding(s) above; the migration's DDL has already been applied but the new manifest was NOT recorded in proto_schema_versions, so restarting repeats this verification against the same live schema"
                ));
                // Name the documented repair path. `emergency_auto_alter` feeds these
                // exact findings to the repair planner instead of fail-closing, and it
                // is otherwise discoverable only by reading this file.
                report.errors.push(
                    "remedy: run `udb verify --live --dsn <dsn>` to review these findings against the database before applying anything, or set migration.emergency_auto_alter=true (UDB_MIGRATION_EMERGENCY_AUTO_ALTER=true) to let startup feed them to the repair planner and apply the safe repairs"
                        .to_string(),
                );
                return Err(report_failure_json(
                    &report,
                    "PostgreSQL drift detected".to_string(),
                ));
            }
        }
    }

    if dry_run {
        report.step(
            FsmState::Verifying,
            "dry-run mode — skipping live backend resource verification (backend provisioning not applied)",
        );
    } else {
        for store in manifest
            .stores
            .iter()
            .filter(|store| store.store_kind == "vector")
        {
            if !runtime.qdrant_configured() {
                if allow_degraded_backend_startup(runtime) {
                    report.warnings.push(format!(
                        "skipped vector store verification '{}' because qdrant is not configured",
                        store.resource_name
                    ));
                    continue;
                }
                return Err(fail(
                    runtime,
                    &mut report,
                    "qdrant_required",
                    format!(
                        "manifest requires vector store '{}' but qdrant is not configured",
                        store.resource_name
                    ),
                ));
            }
            {
                runtime
                    .verify_qdrant_store(store)
                    .await
                    .map_err(|err| fail(runtime, &mut report, "qdrant_verify", err.to_string()))?;
                report.verified_vector_collections += 1;
            }
        }
        #[cfg(feature = "s3")]
        for store in manifest
            .stores
            .iter()
            .filter(|store| matches!(store.store_kind.as_str(), "object" | "blob" | "storage"))
        {
            if !runtime.s3_configured() {
                if allow_degraded_backend_startup(runtime) {
                    report.warnings.push(format!(
                        "skipped object store verification '{}' because s3/minio is not configured",
                        store.resource_name
                    ));
                    continue;
                }
                return Err(fail(
                    runtime,
                    &mut report,
                    "s3_required",
                    format!(
                        "manifest requires object store '{}' but s3/minio is not configured",
                        store.resource_name
                    ),
                ));
            }
            {
                runtime
                    .verify_s3_bucket(store)
                    .await
                    .map_err(|err| fail(runtime, &mut report, "s3_verify", err.to_string()))?;
                report.verified_object_buckets += 1;
            }
        }
    }

    // Record the current manifest only after live topology verification passes.
    // In dry-run mode, skip the save so the DB state is not mutated.
    if !dry_run {
        let new_schema = runtime
            .save_manifest_if_latest(manifest, expected_latest_checksum.as_deref())
            .await
            .map_err(|err| fail(runtime, &mut report, "save_manifest", err.to_string()))?;
        note_broker_version(runtime, &mut report, &manifest.checksum_sha256, new_schema).await;
        // A delta's ledger row only protects recovery from a partial failure. Kept after
        // the manifest advances, it would skip the same change when a revert is reverted.
        if let Err(err) = runtime.forget_applied_deltas().await {
            report.warnings.push(format!(
                "could not clear applied delta records: {}; a later re-apply of the same \
                 change could be skipped",
                err.message()
            ));
        }
    }
    // ── End proto-diff auto-alter ─────────────────────────────────────────────

    // ── Lint-driven auto-alter (emergency_auto_alter) ─────────────────────────
    // After topology verification, when emergency_auto_alter is enabled, lint the
    // live schema and apply the SAFE automatic repairs the planner derives
    // (CREATE SCHEMA / ADD COLUMN / SET DEFAULT / ENABLE RLS / …). Findings that
    // require manual review are surfaced as warnings, never auto-applied. The FSM
    // path Verifying → AutoAltering → Completed is valid; when disabled the run
    // stays Verifying → Completed.
    if emergency_auto_alter && !dry_run {
        transition(
            &mut engine,
            &mut report,
            FsmState::AutoAltering,
            "linting live schema and applying safe auto-repairs",
        )?;
        // #133: feed the LIVE DB-vs-proto drift captured during verification into
        // the repair planner. `lint_catalog(manifest)` lints the proto manifest in
        // isolation and can never surface missing-table/column drift (it has no view
        // of the live DB); the real drift comes from `verify_postgres_manifest_drift`
        // above (`pg_drift`), carrying the manifest column `sql_type`/`default_value`
        // so ADD COLUMN / SET DEFAULT repairs generate correct DDL.
        const SAFE_REPAIR_KINDS: [&str; 6] = [
            "missing_schema",
            "missing_table",
            "missing_column",
            "default_mismatch",
            "nullability_mismatch",
            "rls_enabled_no_policies",
        ];
        let mut repair_inputs: Vec<LintInput> = pg_drift
            .iter()
            .filter(|d| SAFE_REPAIR_KINDS.contains(&d.kind.as_str()))
            .map(|d| LintInput {
                lint_kind: d.kind.clone(),
                schema: d.schema.clone(),
                table: d.table.clone(),
                column: d.column.clone(),
                sql_type: d.sql_type.clone(),
                default_value: d.default_value.clone(),
                not_null: d.not_null,
            })
            .collect();
        // Also fold in proto-manifest lint findings (e.g. declared RLS without a
        // policy) that the live introspection does not cover, de-duplicating
        // against the live drift already collected.
        let live_lint = lint_catalog(manifest);
        for item in live_lint
            .items
            .iter()
            .filter(|item| SAFE_REPAIR_KINDS.contains(&item.kind.as_str()))
        {
            let already = repair_inputs.iter().any(|r| {
                r.lint_kind == item.kind
                    && r.schema == item.schema
                    && r.table == item.table
                    && r.column == item.column
            });
            if !already {
                repair_inputs.push(LintInput {
                    lint_kind: item.kind.clone(),
                    schema: item.schema.clone(),
                    table: item.table.clone(),
                    column: item.column.clone(),
                    sql_type: String::new(),
                    default_value: String::new(),
                    not_null: false,
                });
            }
        }
        if !repair_inputs.is_empty() {
            let repair_plan = plan_repairs(&repair_inputs);
            for decision in &repair_plan.decisions {
                report
                    .migration_metric_operations
                    .push(MigrationMetricOperation {
                        kind: decision.kind.as_str().to_string(),
                        schema: if decision.schema.trim().is_empty() {
                            "public".to_string()
                        } else {
                            decision.schema.clone()
                        },
                        safety: if decision.is_auto_safe {
                            "auto".to_string()
                        } else {
                            "requires_review".to_string()
                        },
                    });
            }
            report.step(
                FsmState::AutoAltering,
                format!(
                    "discovered {} repair(s): {} auto-safe, {} require review",
                    repair_plan.decisions.len(),
                    repair_plan.auto_safe_count,
                    repair_plan.requires_review_count
                ),
            );
            // Apply only auto-safe repairs that produced a concrete DDL statement.
            let artifacts: Vec<GeneratedArtifact> = repair_plan
                .decisions
                .iter()
                .filter(|d| d.is_auto_safe && !d.ddl.trim().is_empty())
                .enumerate()
                .map(|(i, d)| GeneratedArtifact {
                    rel_path: format!("auto_alter/{:03}_{}.sql", i, d.kind.as_str()),
                    kind: "auto_alter".to_string(),
                    schema: if d.schema.is_empty() {
                        "public".to_string()
                    } else {
                        d.schema.clone()
                    },
                    table: d.table.clone(),
                    content: d.ddl.clone(),
                })
                .collect();
            if !artifacts.is_empty() {
                apply_and_count(runtime, &mut report, &artifacts, true, mode_label)
                    .await
                    .map_err(|err| fail(runtime, &mut report, "auto_alter_apply", err))?;
                report.step(
                    FsmState::AutoAltering,
                    format!("applied {} auto-repair(s)", artifacts.len()),
                );
            }
            // Surface review-required repairs as warnings (never auto-applied).
            for d in repair_plan.decisions.iter().filter(|d| !d.is_auto_safe) {
                report.warnings.push(format!(
                    "[auto-alter requires review] {} {}.{}: {}",
                    d.kind.as_str(),
                    d.schema,
                    d.table,
                    d.reason
                ));
            }
        } else {
            report.step(FsmState::AutoAltering, "no auto-repair opportunities found");
        }
    }

    release_startup_lock(startup_lock.take(), &mut report).await;
    drop(startup_lock_mark.take());
    transition(
        &mut engine,
        &mut report,
        FsmState::Completed,
        "startup lifecycle completed",
    )?;
    report.completed = true;
    Ok(report)
}

const MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV: &str = "UDB_MIGRATION_REPLAY_PRIOR_CHECKSUM";

#[derive(Debug)]
struct PriorManifestSelection {
    manifest: Option<CatalogManifest>,
    /// The actual latest checksum observed before planning. This, rather than
    /// an explicitly replayed historical manifest, anchors the final ledger CAS.
    latest_checksum: Option<String>,
}

fn migration_replay_prior_checksum() -> Option<String> {
    std::env::var(MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn validate_migration_replay_request(
    force_sync: bool,
    dry_run: bool,
    latest_checksum: Option<&str>,
    current_checksum: &str,
    replay_checksum: &str,
) -> Result<(), String> {
    if !force_sync && !dry_run {
        return Err(format!(
            "{MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV} is a recovery override and is accepted only by admin dry-run or admin force-sync"
        ));
    }
    let Some(latest_checksum) = latest_checksum else {
        return Err(format!(
            "{MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV} cannot be used because the manifest ledger is empty"
        ));
    };
    if latest_checksum != current_checksum {
        return Err(format!(
            "{MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV} requires the latest ledger checksum to equal the current proto checksum; latest={latest_checksum} current={current_checksum}"
        ));
    }
    if replay_checksum == current_checksum {
        return Err(format!(
            "{MIGRATION_REPLAY_PRIOR_CHECKSUM_ENV} must name an older manifest, not the current checksum"
        ));
    }
    Ok(())
}

async fn load_selected_prior_manifest(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    report: &mut StartupLifecycleReport,
    latest_checksum: Option<String>,
    replay_checksum: Option<String>,
    force_sync: bool,
    dry_run: bool,
) -> Result<PriorManifestSelection, String> {
    let selected_checksum = match replay_checksum {
        Some(replay_checksum) => {
            validate_migration_replay_request(
                force_sync,
                dry_run,
                latest_checksum.as_deref(),
                &manifest.checksum_sha256,
                &replay_checksum,
            )
            .map_err(|message| fail(runtime, report, "migration_replay_prior_invalid", message))?;
            report.step(
                FsmState::PlanProtoDiff,
                format!(
                    "explicit migration recovery replay selected historical checksum {replay_checksum}; latest ledger checksum remains {}",
                    latest_checksum.as_deref().unwrap_or_default()
                ),
            );
            Some(replay_checksum)
        }
        None => latest_checksum.clone(),
    };

    let Some(selected_checksum) = selected_checksum else {
        return Ok(PriorManifestSelection {
            manifest: None,
            latest_checksum,
        });
    };

    let selected = if dry_run {
        runtime
            .load_manifest_by_checksum_with_statement_timeout(
                &selected_checksum,
                dry_run_manifest_fetch_timeout(),
            )
            .await
    } else {
        runtime.load_manifest_by_checksum(&selected_checksum).await
    }
    .map_err(|err| {
        fail(
            runtime,
            report,
            "load_manifest_by_checksum",
            err.to_string(),
        )
    })?;
    if selected.is_none() {
        return Err(fail(
            runtime,
            report,
            "migration_replay_prior_missing",
            format!(
                "selected prior manifest checksum {selected_checksum} is not present in the manifest ledger"
            ),
        ));
    }

    Ok(PriorManifestSelection {
        manifest: selected,
        latest_checksum,
    })
}

async fn load_prior_manifest_for_dry_run(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    report: &mut StartupLifecycleReport,
    replay_checksum: Option<String>,
) -> Result<PriorManifestSelection, String> {
    let prior_checksum = match runtime.load_last_manifest_checksum_if_exists().await {
        Ok(value) => value,
        Err(err) => {
            report.warnings.push(format!(
                "dry-run could not read prior manifest checksum: {}; planning bootstrap SQL only",
                err.message()
            ));
            return Ok(PriorManifestSelection {
                manifest: None,
                latest_checksum: None,
            });
        }
    };

    if replay_checksum.is_some() {
        return load_selected_prior_manifest(
            runtime,
            manifest,
            report,
            prior_checksum,
            replay_checksum,
            false,
            true,
        )
        .await;
    }

    let Some(prior_checksum) = prior_checksum.clone() else {
        report.step(
            FsmState::PlanProtoDiff,
            "dry-run found no prior proto manifest ledger; planning bootstrap SQL",
        );
        return Ok(PriorManifestSelection {
            manifest: None,
            latest_checksum: None,
        });
    };

    if prior_checksum == manifest.checksum_sha256 {
        report.step(
            FsmState::PlanProtoDiff,
            "dry-run prior checksum matches startup manifest; loading full prior manifest_json",
        );
    }

    let timeout = dry_run_manifest_fetch_timeout();
    match runtime
        .load_manifest_by_checksum_with_statement_timeout(&prior_checksum, timeout)
        .await
    {
        Ok(value) => Ok(PriorManifestSelection {
            manifest: value,
            latest_checksum: Some(prior_checksum),
        }),
        Err(err) => {
            report.warnings.push(format!(
                "dry-run could not load prior manifest_json within {}s: {}; \
                 planning bootstrap SQL only",
                timeout.as_secs().max(1),
                err.message()
            ));
            Ok(PriorManifestSelection {
                manifest: None,
                latest_checksum: Some(prior_checksum),
            })
        }
    }
}

/// Put this release next to the schema it started on. `udb upgrade step-back` and
/// the CLI version check read it; a start does not depend on it.
async fn note_broker_version(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    checksum: &str,
    new_schema: bool,
) {
    if let Err(err) = runtime.record_broker_version(checksum, new_schema).await {
        report.warnings.push(format!(
            "could not record this broker's version in the schema ledger: {}",
            err.message()
        ));
    }
}

fn dry_run_manifest_fetch_timeout() -> std::time::Duration {
    // NW-universal: bumped the upper bound from 120s → 3600s. Large
    // manifests on slow networks legitimately need more than 2
    // minutes; pre-fix any value above 120 was silently clamped and
    // the operator had no way to know why their long-fetch deployment
    // was timing out.
    let seconds = std::env::var("UDB_DRY_RUN_MANIFEST_FETCH_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(10)
        .clamp(1, 3600);
    std::time::Duration::from_secs(seconds)
}

/// NW-universal: operator-tunable timeout for the `force_sync`
/// advisory-lock retry loop. Default 10s matches the pre-fix
/// hardcoded value; range 1–3600s accommodates both fast CI checks
/// and slow networks where the previous holder's migration is
/// genuinely long-running.
fn force_sync_lock_timeout_secs() -> u64 {
    std::env::var("UDB_FORCE_SYNC_LOCK_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(10)
        .clamp(1, 3600)
}

/// H3: how long a normal (non-`force_sync`) start waits for a concurrent
/// instance's startup advisory lock before giving up. Default 600s covers a
/// full first-boot apply over a remote database; 0 restores fail-fast.
pub(crate) fn startup_lock_wait_secs() -> u64 {
    parse_startup_lock_wait_secs(std::env::var("UDB_STARTUP_LOCK_WAIT_SECS").ok().as_deref())
}

fn parse_startup_lock_wait_secs(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(600)
        .min(3600)
}

fn startup_lock_timeout_message(force_sync: bool, timeout_secs: u64) -> String {
    use crate::engine::PG_ADVISORY_LOCK_KEY;
    if force_sync {
        format!(
            "force_sync: timed out ({timeout_secs}s) waiting for advisory lock ({:#x}) — \
             a UDB instance is actively running. Stop it first, or extend the wait \
             via UDB_FORCE_SYNC_LOCK_TIMEOUT_SECS.",
            PG_ADVISORY_LOCK_KEY
        )
    } else {
        format!(
            "another UDB instance held the startup advisory lock (key={:#x}) for longer \
             than {timeout_secs}s; giving up to avoid concurrent schema modification \
             (extend via UDB_STARTUP_LOCK_WAIT_SECS, or clear a stranded lock with \
             `udb admin release-lock`)",
            PG_ADVISORY_LOCK_KEY
        )
    }
}

/// H4: release the startup advisory session-lock held across artifact apply.
/// The connection was marked `close_on_drop`, so even a failed unlock is
/// self-healing (closing the backend frees session locks); record it so an
/// operator can see it rather than having it vanish silently.
async fn release_startup_lock(
    lock: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
    report: &mut StartupLifecycleReport,
) {
    use crate::engine::PG_ADVISORY_LOCK_KEY;
    let Some(mut conn) = lock else {
        return;
    };
    match sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(PG_ADVISORY_LOCK_KEY)
        .execute(&mut *conn)
        .await
    {
        // Recorded under the CURRENT state: the FSM has not transitioned yet.
        Ok(_) => {
            let state = report.state.clone();
            report.steps.push(format!(
                "{state}: released startup advisory session-lock ({:#x})",
                PG_ADVISORY_LOCK_KEY
            ));
        }
        Err(err) => report.warnings.push(format!(
            "failed to release startup advisory session-lock ({:#x}): {err} \
             (the holder connection is closed, which frees it)",
            PG_ADVISORY_LOCK_KEY
        )),
    }
}

/// NW-universal: operator-tunable poll interval between
/// `pg_try_advisory_lock` attempts. Default 500ms matches the
/// pre-fix hardcoded value; range 50–30_000ms lets operators trade
/// off database load against acquisition latency.
pub(crate) fn force_sync_lock_poll_ms() -> u64 {
    std::env::var("UDB_FORCE_SYNC_LOCK_POLL_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(500)
        .clamp(50, 30_000)
}

async fn load_prior_manifest_for_apply(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
    report: &mut StartupLifecycleReport,
    force_sync: bool,
    replay_checksum: Option<String>,
) -> Result<PriorManifestSelection, String> {
    let prior_checksum = runtime
        .load_last_manifest_checksum_if_exists()
        .await
        .map_err(|err| {
            fail(
                runtime,
                report,
                "load_last_manifest_checksum",
                err.to_string(),
            )
        })?;

    if replay_checksum.is_some() {
        return load_selected_prior_manifest(
            runtime,
            manifest,
            report,
            prior_checksum,
            replay_checksum,
            force_sync,
            false,
        )
        .await;
    }

    let Some(prior_checksum) = prior_checksum else {
        return Ok(PriorManifestSelection {
            manifest: None,
            latest_checksum: None,
        });
    };

    if prior_checksum == manifest.checksum_sha256 {
        report.step(
            FsmState::PlanProtoDiff,
            "prior checksum matches startup manifest; loading full prior manifest_json",
        );
    }

    let prior = runtime
        .load_manifest_by_checksum(&prior_checksum)
        .await
        .map_err(|err| {
            fail(
                runtime,
                report,
                "load_manifest_by_checksum",
                err.to_string(),
            )
        })?;
    Ok(PriorManifestSelection {
        manifest: prior,
        latest_checksum: Some(prior_checksum),
    })
}

fn allow_degraded_backend_startup(runtime: &DataBrokerRuntime) -> bool {
    runtime.config().service.allow_degraded_backends
}

fn transition(
    engine: &mut Engine,
    report: &mut StartupLifecycleReport,
    state: FsmState,
    message: impl Into<String>,
) -> Result<(), String> {
    engine.transition(state.clone())?;
    report.step(state, message);
    Ok(())
}

/// Open a `udb_migration_runs` record for this startup apply.
///
/// Returns `None` when Postgres is not configured or the ledger cannot be
/// opened; auditing must never be the reason a migration does not run, so every
/// failure here is a warning rather than an error.
async fn open_migration_run(
    runtime: &DataBrokerRuntime,
    catalog_version: &str,
) -> Option<(
    crate::runtime::migration_audit::PostgresMigrationAuditSink,
    String,
)> {
    let pool = runtime.pg_pool_clone()?;
    let config = crate::runtime::system::SystemCatalogConfig::default();
    let sink = crate::runtime::migration_audit::PostgresMigrationAuditSink::new(pool, &config);
    match crate::migration::MigrationAuditSink::start_run(&sink, catalog_version, "").await {
        Ok(run_id) => Some((sink, run_id)),
        Err(err) => {
            tracing::warn!(error = %err, "migration audit: could not open a run record");
            None
        }
    }
}

/// Refuse before the first change when existing rows would make it fail halfway. A dry run
/// lists the same rows as a warning. A check that cannot run is a warning: the apply itself
/// still refuses wrong rows.
async fn check_rows_before_change(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    manifest: &CatalogManifest,
    changes: &[ChangeOperation],
    dry_run: bool,
) -> Result<(), String> {
    let checked = async {
        let mut connection = runtime
            .pg_pool()
            .map_err(|err| err.message().to_string())?
            .acquire()
            .await
            .map_err(|err| err.to_string())?;
        crate::migration::row_check::check_existing_rows(
            &mut connection,
            manifest,
            changes,
            crate::migration::row_check::OwnSql::MayRunFirst,
        )
        .await
        .map_err(|err| err.to_string())
    }
    .await;
    match checked {
        Err(err) => report.warnings.push(format!(
            "existing rows were not checked before the change: {err}"
        )),
        Ok(rows) => {
            report.warnings.extend(rows.notes.iter().cloned());
            if let Some(refusal) = rows.refusal() {
                if !dry_run {
                    return Err(fail(runtime, report, "existing_rows", refusal));
                }
                report.warnings.push(refusal);
            } else if rows.checked > 0 {
                report.step(
                    FsmState::Applying,
                    format!(
                        "existing rows allow the change ({} rule(s) checked)",
                        rows.checked
                    ),
                );
            }
        }
    }
    Ok(())
}

/// Apply `artifacts` and add what was really committed to the report, also when one of them
/// fails. The error then lists every file this start has committed: each is its own
/// transaction, so the earlier ones stay.
async fn apply_and_count(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    artifacts: &[GeneratedArtifact],
    allow_parallel: bool,
    mode_label: &str,
) -> Result<(), String> {
    let applied = AppliedArtifacts::default();
    let result = runtime
        .execute_sql_artifacts_internal(artifacts, allow_parallel, mode_label, &applied)
        .await;
    report.committed_sql_files.extend(applied.paths());
    report.applied_sql_artifacts = report.committed_sql_files.len();
    result.map_err(|err| schema_apply_failure(err.message(), &report.committed_sql_files))
}

fn schema_apply_failure(cause: &str, committed: &[String]) -> String {
    let left = if committed.is_empty() {
        "This start changed nothing in the database before it.".to_string()
    } else {
        format!(
            "Already committed by this start, and kept: {} file(s): {}.",
            committed.len(),
            committed.join(", ")
        )
    };
    format!(
        "{cause}. {left} The failed file was rolled back, unless it is one that cannot run in \
         a transaction. Remove the cause and start again with the same protos: files already \
         applied are skipped."
    )
}

fn fail(
    runtime: &DataBrokerRuntime,
    report: &mut StartupLifecycleReport,
    reason: &str,
    message: String,
) -> String {
    runtime.emit_drift_metric(reason);
    report.errors.push(message.clone());
    report_failure_json(report, message)
}

/// Serialize the lifecycle report to its machine-parseable single-line JSON (kept
/// for callers that parse it), but ALSO emit each accumulated error as its own
/// `tracing::error!` line. The compact JSON blob `{"run_id":…,"steps":[…],"errors":[…]}`
/// is unreadable in `docker logs`; the per-error lines make a failed startup
/// diagnosable at a glance (UDB_FRICTION §3).
fn report_failure_json(report: &StartupLifecycleReport, fallback: String) -> String {
    for err in &report.errors {
        tracing::error!(
            run_id = %report.run_id,
            "udb startup lifecycle error: {err}"
        );
    }
    serde_json::to_string(report).unwrap_or(fallback)
}

/// Heuristic: does this PostgreSQL DSN (plus its parsed port) look like a
/// transaction-pooled endpoint, where a session-level advisory lock is unsafe?
/// Matches the common poolers: PgBouncer (`pgbouncer`, default port 6432),
/// Neon pooled (`-pooler`), and Supabase pooled (`pooler.`).
fn looks_like_pooled_dsn(dsn: &str, port: u16) -> bool {
    let lowered = dsn.to_ascii_lowercase();
    port == 6432
        || lowered.contains(":6432")
        || lowered.contains("-pooler")
        || lowered.contains("pooler.")
        || lowered.contains("pgbouncer")
}

fn resolve_db_ops_root(runtime: &DataBrokerRuntime) -> PathBuf {
    let configured = runtime.config().migration.db_ops_root.trim();
    if !configured.is_empty() {
        return PathBuf::from(configured);
    }
    discover_db_ops_root().unwrap_or_else(|_| PathBuf::from("../db_ops"))
}

fn load_seed_artifacts_from_dir(
    seeders_dir: &Path,
) -> Result<Vec<crate::generation::GeneratedArtifact>, String> {
    let seed_files = ordered_seed_files(seeders_dir)?;
    seed_files
        .into_iter()
        .map(|seed_path| build_seed_artifact(seeders_dir, &seed_path))
        .collect()
}

fn ordered_seed_files(seeders_dir: &Path) -> Result<Vec<PathBuf>, String> {
    let runner = seeders_dir.join("999_seed_all.sql");
    if runner.is_file() {
        return parse_seed_runner(&runner);
    }

    let entries = match fs::read_dir(seeders_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(format!(
                "failed to read seeders dir {}: {err}",
                seeders_dir.display()
            ));
        }
    };

    let mut files = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| {
            format!(
                "failed to scan seeders dir {}: {err}",
                seeders_dir.display()
            )
        })?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if path.extension().and_then(|ext| ext.to_str()) != Some("sql") {
            continue;
        }
        if path.file_name().and_then(|name| name.to_str()) == Some("999_seed_all.sql") {
            continue;
        }
        files.push(path);
    }
    files.sort();
    Ok(files)
}

fn parse_seed_runner(runner_path: &Path) -> Result<Vec<PathBuf>, String> {
    let runner = fs::read_to_string(runner_path).map_err(|err| {
        format!(
            "failed to read seed runner {}: {err}",
            runner_path.display()
        )
    })?;
    let base_dir = runner_path.parent().unwrap_or_else(|| Path::new("."));
    let mut files = Vec::new();
    for line in runner.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("--") {
            continue;
        }
        let include_path = trimmed
            .strip_prefix("\\ir")
            .or_else(|| trimmed.strip_prefix("\\i"))
            .map(str::trim);
        let Some(include_path) = include_path else {
            continue;
        };
        if include_path.is_empty() {
            continue;
        }
        files.push(base_dir.join(include_path));
    }
    Ok(files)
}

fn build_seed_artifact(
    seeders_dir: &Path,
    seed_path: &Path,
) -> Result<crate::generation::GeneratedArtifact, String> {
    let content = fs::read_to_string(seed_path)
        .map_err(|err| format!("failed to read seed file {}: {err}", seed_path.display()))?;
    let relative_path = seed_path
        .strip_prefix(seeders_dir)
        .unwrap_or(seed_path)
        .to_string_lossy()
        .replace('\\', "/");
    let file_name = seed_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let (schema, table) = parse_seed_identity(file_name);

    Ok(crate::generation::GeneratedArtifact {
        rel_path: format!("seeds/{relative_path}"),
        kind: "seed".to_string(),
        schema,
        table,
        content,
    })
}

fn parse_seed_identity(file_name: &str) -> (String, String) {
    let stem = file_name.strip_suffix(".sql").unwrap_or(file_name);
    let logical_name = stem.split_once('_').map(|(_, rest)| rest).unwrap_or(stem);
    match logical_name.split_once('_') {
        Some((schema, table)) => (schema.to_string(), table.to_string()),
        None => (String::new(), logical_name.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_lock_loser_waits_by_default_and_is_bounded() {
        // Default: a normal start WAITS for a concurrent holder (HA pair)
        // instead of exiting on the first failed try.
        assert_eq!(parse_startup_lock_wait_secs(None), 600);
        assert_eq!(parse_startup_lock_wait_secs(Some("garbage")), 600);
        // 0 restores the old fail-fast behaviour (one attempt, no wait).
        assert_eq!(parse_startup_lock_wait_secs(Some("0")), 0);
        assert_eq!(parse_startup_lock_wait_secs(Some(" 45 ")), 45);
        // Bounded: never an unbounded wait.
        assert_eq!(parse_startup_lock_wait_secs(Some("999999")), 3600);
    }

    #[test]
    fn startup_lock_timeout_message_names_the_right_knob() {
        let normal = startup_lock_timeout_message(false, 600);
        assert!(normal.contains("UDB_STARTUP_LOCK_WAIT_SECS"));
        assert!(normal.contains("600s"));
        assert!(normal.contains("udb admin release-lock"));
        let forced = startup_lock_timeout_message(true, 10);
        assert!(forced.contains("UDB_FORCE_SYNC_LOCK_TIMEOUT_SECS"));
    }

    #[test]
    fn migration_replay_requires_explicit_admin_mode_and_current_latest_ledger() {
        let current = "current";
        let prior = "prior";

        assert!(
            validate_migration_replay_request(true, false, Some(current), current, prior).is_ok()
        );
        assert!(
            validate_migration_replay_request(false, true, Some(current), current, prior).is_ok()
        );

        let normal_start =
            validate_migration_replay_request(false, false, Some(current), current, prior)
                .expect_err("normal serve must reject a replay override");
        assert!(normal_start.contains("only by admin dry-run or admin force-sync"));

        let empty_ledger = validate_migration_replay_request(true, false, None, current, prior)
            .expect_err("replay requires ledger history");
        assert!(empty_ledger.contains("manifest ledger is empty"));

        let advanced = validate_migration_replay_request(
            true,
            false,
            Some("different-latest"),
            current,
            prior,
        )
        .expect_err("replay must not race a newer manifest");
        assert!(advanced.contains("requires the latest ledger checksum to equal"));

        let current_as_prior =
            validate_migration_replay_request(true, false, Some(current), current, current)
                .expect_err("replay must select a historical manifest");
        assert!(current_as_prior.contains("must name an older manifest"));
    }

    #[test]
    fn startup_delta_emits_reviewed_drop_only_after_plan_authorization() {
        let reviewed_drop = ChangeOperation {
            kind: ChangeKind::DropForeignKey,
            safety: ChangeSafety::RequiresReview,
            schema: "fleet".to_string(),
            table: "driver_sessions".to_string(),
            object_name: "fk_driver_sessions_profile_old".to_string(),
            ..Default::default()
        };
        let blocked_drop = ChangeOperation {
            kind: ChangeKind::DropForeignKey,
            safety: ChangeSafety::Blocked,
            schema: "fleet".to_string(),
            table: "driver_sessions".to_string(),
            object_name: "fk_driver_sessions_profile_blocked".to_string(),
            ..Default::default()
        };
        let changes = vec![reviewed_drop, blocked_drop];
        let manifest = CatalogManifest::default();

        assert!(
            generate_startup_delta(&manifest, &changes, false, false).is_empty(),
            "unattended startup must not render review-required work"
        );

        let preview = generate_startup_delta(&manifest, &changes, false, true);
        assert_eq!(preview.len(), 1, "dry-run must preview reviewed work");

        let approved = generate_startup_delta(&manifest, &changes, true, false);
        assert_eq!(approved.len(), 1);
        assert!(
            approved[0]
                .content
                .contains("DROP CONSTRAINT IF EXISTS \"fk_driver_sessions_profile_old\"")
        );
        assert!(
            !approved[0]
                .content
                .contains("fk_driver_sessions_profile_blocked")
        );
    }

    #[test]
    fn a_leftover_plan_does_not_stop_a_start_that_changes_no_project_table() {
        let change = |schema: &str, safety: ChangeSafety| ChangeOperation {
            kind: ChangeKind::AddColumn,
            safety,
            schema: schema.to_string(),
            table: "users".to_string(),
            column: "note".to_string(),
            ..Default::default()
        };
        assert!(plan_has_nothing_to_approve(&[], true));
        let upgrade = [change("udb_authn", ChangeSafety::SafeAuto)];
        assert!(plan_has_nothing_to_approve(&upgrade, false));
        assert!(
            !plan_has_nothing_to_approve(&upgrade, true),
            "a signed-plan policy approves every change"
        );
        // A hint on a project table next to it changes nothing.
        let mut hint = change("clinic", ChangeSafety::SafeAuto);
        hint.kind = ChangeKind::HintWarning;
        let with_hint = [change("udb_authn", ChangeSafety::SafeAuto), hint];
        assert!(plan_has_nothing_to_approve(&with_hint, false));
        assert!(project_changes_held_on_start(&with_hint).is_empty());
        for held in [
            change("clinic", ChangeSafety::SafeAuto),
            change("udb_authn", ChangeSafety::RequiresReview),
        ] {
            assert!(!plan_has_nothing_to_approve(&[held], false));
        }
    }

    #[test]
    fn a_plan_mismatch_names_the_first_differing_table() {
        let add = |table: &str| ChangeOperation {
            kind: ChangeKind::AddColumn,
            safety: ChangeSafety::SafeAuto,
            schema: "clinic".to_string(),
            table: table.to_string(),
            column: "note".to_string(),
            ..Default::default()
        };
        let approved = crate::control::plan_approval::build_exported_plan(
            &CatalogManifest::default(),
            &[add("visits")],
        );
        let differing = |changes: &[ChangeOperation]| first_differing_operation(&approved, changes);
        assert_eq!(differing(&[add("visits")]), None);
        assert!(
            differing(&[add("visits"), add("orders")])
                .is_some_and(|table| table.starts_with("clinic.orders "))
        );
        assert!(differing(&[]).is_some_and(|table| table.starts_with("clinic.visits ")));
    }

    // Regression for the dual approval-gate deadlock: the ONE canonical change set
    // an upgrade approves must be the prior→current delta, NOT the from-empty
    // subset the old bootstrap-artifact gate diffed against — that mismatch made
    // the two startup gates demand incompatible operation counts and crash-loop
    // any upgrade carrying both bootstrap artifacts and a schema diff.
    #[test]
    fn canonical_migration_changes_uses_prior_delta_not_from_empty() {
        use crate::generation::manifest::{ManifestColumn, ManifestTable};

        fn col(name: &str, sql_type: &str) -> ManifestColumn {
            ManifestColumn {
                column_name: name.to_string(),
                field_name: name.to_string(),
                sql_type: sql_type.to_string(),
                ..ManifestColumn::default()
            }
        }
        fn manifest(cols: Vec<ManifestColumn>, ck: &str, table_ck: &str) -> CatalogManifest {
            CatalogManifest {
                checksum_sha256: ck.to_string(),
                tables: vec![ManifestTable {
                    schema: "public".to_string(),
                    table: "invoices".to_string(),
                    columns: cols,
                    checksum_sha256: table_ck.to_string(),
                    ..ManifestTable::default()
                }],
                ..CatalogManifest::default()
            }
        }

        // Prior deployment already has the table; the upgrade ADDS one column.
        let prior = manifest(vec![col("id", "UUID")], "ck-prior", "t-prior");
        let current = manifest(
            vec![col("id", "UUID"), col("note", "TEXT")],
            "ck-current",
            "t-current",
        );

        let from_empty = diff_manifests(None, &current);
        let canonical = canonical_migration_changes(Some(&prior), &current);

        // The fix: an upgrade approves the prior→current delta, which is a
        // DIFFERENT (smaller) set than creating the whole table from empty. Before
        // the fix, the bootstrap gate approved the from-empty artifact subset while
        // the schema gate approved this delta — the incompatible-count deadlock.
        assert!(
            !canonical.is_empty(),
            "adding a column must yield a non-empty canonical delta"
        );
        assert_ne!(
            canonical, from_empty,
            "the canonical upgrade set must NOT be the from-empty set that deadlocked the two gates"
        );

        // First bootstrap (no prior) → the complete from-empty set.
        assert_eq!(canonical_migration_changes(None, &current), from_empty);

        // Unchanged proto checksum → no migration work, so no approval is demanded.
        assert!(
            canonical_migration_changes(Some(&current), &current).is_empty(),
            "an unchanged checksum must yield an empty canonical change set"
        );
    }

    // The system-schema intake guard must pass the SELF-HOSTING case (input
    // identical to the embedded catalog, as when the UDB repo serves its own
    // proto tree) and fail vendored-export drift: a changed field number on a
    // udb_* table, and a udb_* table the embedded catalog does not know.
    #[test]
    fn stale_system_schema_inputs_discriminates_selfhost_from_vendored_export() {
        // Non-udb schemas are never reported.
        let mut app = ProtoSchema {
            schema_name: "public".to_string(),
            table_name: "orders".to_string(),
            message_name: "Order".to_string(),
            proto_package: "acme.v1".to_string(),
            ..ProtoSchema::default()
        };
        assert!(stale_system_schema_inputs(&[app.clone()]).is_empty());
        // A udb_* table UNKNOWN to the embedded catalog is additive — it cannot
        // shadow an embedded schema, and the repo's own smoke serves auxiliary
        // system-namespace tables (udb_sdk_live.*). Allowed.
        app.schema_name = "udb_myapp".to_string();
        assert!(
            stale_system_schema_inputs(&[app]).is_empty(),
            "unknown-identity udb_* tables must pass (additive, non-shadowing)"
        );

        // Self-hosting: an EXACT copy of an embedded native schema passes,
        // even from a different file path.
        let native = crate::runtime::native_catalog::native_schemas()
            .iter()
            .find(|schema| schema.schema_name.starts_with("udb_"))
            .expect("embedded catalog has udb_* schemas")
            .clone();
        let mut selfhost = native.clone();
        selfhost.file = "/consumer/checkout/some/other/path.proto".to_string();
        assert!(
            stale_system_schema_inputs(&[selfhost]).is_empty(),
            "identical system schema from a different path must pass"
        );

        // Vendored old export: same identity, drifted field number → reported.
        let mut vendored = native.clone();
        if let Some(column) = vendored.columns.first_mut() {
            column.field_number += 100;
        }
        assert_eq!(
            stale_system_schema_inputs(&[vendored]),
            [format!("{}.{}", native.schema_name, native.table_name)]
        );
    }

    #[test]
    fn review_required_sql_artifacts_are_detected_from_render_marker() {
        let artifacts = vec![
            GeneratedArtifact {
                rel_path: "public/001_safe.sql".to_string(),
                content: "-- UDB:sql_artifact_requires_review=false\nSELECT 1;\n".to_string(),
                ..GeneratedArtifact::default()
            },
            GeneratedArtifact {
                rel_path: "public/002_hold.sql".to_string(),
                schema: "public".to_string(),
                table: "orders".to_string(),
                content: "-- UDB:sql_artifact_requires_review=true\nSELECT dangerous();\n"
                    .to_string(),
                ..GeneratedArtifact::default()
            },
        ];

        let held = review_required_sql_artifacts(&artifacts);
        assert_eq!(held.len(), 1);
        assert!(held[0].contains("public/002_hold.sql"));
        assert!(held[0].contains("public.orders"));
    }

    fn safe_bootstrap_artifact() -> GeneratedArtifact {
        GeneratedArtifact {
            rel_path: "public/001_safe.sql".to_string(),
            schema: "public".to_string(),
            table: "widgets".to_string(),
            content: "-- UDB:sql_artifact_requires_review=false\nCREATE TABLE IF NOT EXISTS public.widgets (id TEXT PRIMARY KEY);\n".to_string(),
            ..GeneratedArtifact::default()
        }
    }

    fn review_required_bootstrap_artifact() -> GeneratedArtifact {
        GeneratedArtifact {
            rel_path: "public/002_hold.sql".to_string(),
            schema: "public".to_string(),
            table: "orders".to_string(),
            content: "-- UDB:sql_artifact_requires_review=true\nALTER TABLE public.orders DROP COLUMN total;\n".to_string(),
            ..GeneratedArtifact::default()
        }
    }

    /// Audit item 11: a changed requires_review artifact in unattended mode
    /// must hit the wired gate helper and abort BEFORE any execute list could
    /// include it — exercised against the REAL serving-path gate
    /// (`reject_review_required_sql_artifacts`) and the real partitioning
    /// function (`review_required_sql_artifacts`), not a re-implementation.
    #[test]
    fn unattended_review_required_artifact_aborts_via_wired_gate_before_execute() {
        let runtime = DataBrokerRuntime::planning_only();
        let mut report = StartupLifecycleReport::default();
        let artifacts = vec![
            safe_bootstrap_artifact(),
            review_required_bootstrap_artifact(),
        ];

        // Partitioning first: the review-required artifact lands in the held
        // set; the safe artifact does not.
        let held = review_required_sql_artifacts(&artifacts);
        assert_eq!(held.len(), 1);
        assert!(held[0].contains("public/002_hold.sql"));
        assert!(!held.iter().any(|entry| entry.contains("001_safe.sql")));

        // The gate aborts the run (Err) so no execute list is ever built; the
        // serialized report names the held artifact and records the error.
        let err = reject_review_required_sql_artifacts(&runtime, &mut report, &artifacts)
            .expect_err("review-required artifact must abort unattended bootstrap");
        assert!(err.contains("public/002_hold.sql"));
        assert!(err.contains("require manual approval and were not applied"));
        assert!(
            report
                .errors
                .iter()
                .any(|message| message.contains("public/002_hold.sql"))
        );
    }

    #[test]
    fn gate_passes_when_no_artifact_requires_review() {
        let runtime = DataBrokerRuntime::planning_only();
        let mut report = StartupLifecycleReport::default();
        let artifacts = vec![safe_bootstrap_artifact()];

        reject_review_required_sql_artifacts(&runtime, &mut report, &artifacts)
            .expect("safe artifacts must pass the review gate");
        assert!(report.errors.is_empty());
    }

    fn legacy_exported_plan_json() -> String {
        serde_json::to_string(&ExportedPlan {
            generated_at: "2026-01-01T00:00:00Z".to_string(),
            manifest_checksum: "checksum".to_string(),
            auto_count: 0,
            blocked_count: 0,
            hint_warnings: 0,
            operations: Vec::new(),
            blocked: Vec::new(),
            hints: Vec::new(),
            operations_hash: "sha256:empty".to_string(),
        })
        .unwrap()
    }

    #[test]
    fn approval_plan_parser_preserves_legacy_exported_plan_without_signed_policy() {
        let parsed = parse_approval_plan_file(&legacy_exported_plan_json(), false).unwrap();
        assert!(matches!(parsed, ApprovalPlanFile::Legacy(_)));
    }

    #[test]
    fn approval_policy_requires_signed_plan_when_signing_key_env_is_present() {
        let config = ApprovalConfig {
            quorum_size: 1,
            allowed_roles: Vec::new(),
            expiry: std::time::Duration::from_secs(3600),
            signing_key: Vec::new(),
            approver_keys: std::collections::BTreeMap::new(),
        };

        assert!(!approval_policy_requires_signed_plan(&config, false));
        assert!(approval_policy_requires_signed_plan(&config, true));
    }

    #[test]
    fn approval_plan_parser_rejects_legacy_exported_plan_when_signed_policy_required() {
        let err = parse_approval_plan_file(&legacy_exported_plan_json(), true).unwrap_err();
        assert!(err.contains("requires a signed ApprovedPlan"));
    }

    #[test]
    fn approval_plan_parser_rejects_unsigned_approved_plan_when_signed_policy_required() {
        let plan: ExportedPlan = serde_json::from_str(&legacy_exported_plan_json()).unwrap();
        let raw = serde_json::to_string(&ApprovedPlan {
            plan,
            signatures: Vec::new(),
            expires_at_unix_ms: 1_000,
            seal: "sha256:empty".to_string(),
        })
        .unwrap();

        let err = parse_approval_plan_file(&raw, true).unwrap_err();
        assert!(err.contains("no signatures"));
    }

    #[test]
    fn load_seed_artifacts_from_runner_preserves_runner_order() {
        let tmp = std::env::temp_dir().join(format!(
            "udb_test_seed_loader_runner_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(tmp.join("010_beta.sql"), "SELECT 10;\n").unwrap();
        fs::write(tmp.join("001_alpha.sql"), "SELECT 1;\n").unwrap();
        fs::write(
            tmp.join("999_seed_all.sql"),
            "\\ir 010_beta.sql\n\\ir 001_alpha.sql\n",
        )
        .unwrap();

        let artifacts = load_seed_artifacts_from_dir(&tmp).expect("seed artifacts");
        let rel_paths = artifacts
            .iter()
            .map(|artifact| artifact.rel_path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(rel_paths, vec!["seeds/010_beta.sql", "seeds/001_alpha.sql"]);
        assert_eq!(artifacts[0].table, "beta");
        assert_eq!(artifacts[1].table, "alpha");

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn load_seed_artifacts_without_runner_sorts_sql_files() {
        let tmp = std::env::temp_dir().join(format!(
            "udb_test_seed_loader_fallback_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(tmp.join("010_beta.sql"), "SELECT 10;\n").unwrap();
        fs::write(tmp.join("001_alpha.sql"), "SELECT 1;\n").unwrap();
        fs::write(tmp.join("README.md"), "ignore\n").unwrap();

        let artifacts = load_seed_artifacts_from_dir(&tmp).expect("seed artifacts");
        let rel_paths = artifacts
            .iter()
            .map(|artifact| artifact.rel_path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(rel_paths, vec!["seeds/001_alpha.sql", "seeds/010_beta.sql"]);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn legacy_lifecycle_json_defaults_structured_lint_fields() {
        let mut legacy = serde_json::to_value(StartupLifecycleReport::default())
            .expect("serialize lifecycle fixture");
        let object = legacy
            .as_object_mut()
            .expect("lifecycle report is an object");
        object.remove("lint_items");
        object.remove("lint_error_count");
        object.remove("lint_warning_count");
        let report: StartupLifecycleReport =
            serde_json::from_value(legacy).expect("legacy lifecycle report remains readable");
        assert!(report.lint_items.is_empty());
        assert_eq!(report.lint_error_count, 0);
        assert_eq!(report.lint_warning_count, 0);
    }

    #[test]
    fn failure_json_preserves_complete_structured_lint_finding_and_remediation() {
        let finding = LintItem {
            severity: LintSeverity::Error,
            kind: "ambiguous_catalog_identity".to_string(),
            schema: "authn".to_string(),
            table: "users".to_string(),
            column: "tenant_id".to_string(),
            description: "short message name User is ambiguous".to_string(),
            suggestion: "use acme.authn.v1.User".to_string(),
            source_file: "proto/acme/authn.proto".to_string(),
        };
        let report = StartupLifecycleReport {
            run_id: "lint-failure".to_string(),
            errors: vec![finding.display_line()],
            lint_items: vec![finding.clone()],
            lint_error_count: 1,
            lint_warning_count: 0,
            ..StartupLifecycleReport::default()
        };

        let encoded = report_failure_json(&report, "fallback".to_string());
        let decoded: StartupLifecycleReport =
            serde_json::from_str(&encoded).expect("failure result is report JSON");
        assert_eq!(decoded.lint_items, vec![finding]);
        assert_eq!(decoded.lint_error_count, 1);
        assert!(decoded.errors[0].contains("fix: use acme.authn.v1.User"));
    }
}

#[cfg(test)]
mod schema_refusal_tests {
    use super::*;

    fn change(kind: ChangeKind, schema: &str, column: &str) -> ChangeOperation {
        ChangeOperation {
            kind,
            schema: schema.to_string(),
            table: "invoices".to_string(),
            column: column.to_string(),
            safety: ChangeSafety::Blocked,
            ..Default::default()
        }
    }

    #[test]
    fn only_drops_of_project_objects_mean_the_protos_are_behind() {
        let table = change(ChangeKind::DropTable, "app", "");
        let column = change(ChangeKind::DropColumn, "app", "total");
        assert_eq!(
            missing_from_protos(&[&table, &column]),
            Some(vec![
                "table app.invoices".to_string(),
                "column app.invoices.total".to_string()
            ])
        );
        let own = change(ChangeKind::DropColumn, "udb_authn", "x");
        assert!(missing_from_protos(&[&own]).is_none());
        let other = change(ChangeKind::ChangeColumnType, "app", "total");
        assert!(missing_from_protos(&[&table, &other]).is_none());
        assert!(missing_from_protos(&[]).is_none());
    }

    #[test]
    fn the_refusal_names_the_catalog_what_is_missing_and_the_code() {
        let message = schema_refusal(protos_behind_message(
            "billing",
            Some(("cat-1", "abc")),
            "abc",
            &["column app.invoices.total".to_string()],
        ));
        for needle in [
            "cat-1",
            "column app.invoices.total",
            "udb catalog status --project billing",
            SCHEMA_REFUSAL_MARKER,
            "exit 78",
        ] {
            assert!(message.contains(needle), "{needle}: {message}");
        }
    }
}
