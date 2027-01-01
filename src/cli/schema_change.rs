//! `udb schema change`: the whole path of one schema change on a running
//! project, and its rehearsal on a copy.
//!
//! The steps are: compare the protos with the ACTIVE catalog, check the existing
//! rows, plan, approve (`--yes`), apply, stage, activate, verify the live
//! schema, and count the rows of every touched table before and after. The
//! change itself is the reviewed catalog transition `udb up` drives, with the
//! same response files under `.udb/transitions/`, so running the command again
//! continues the same durable run.
//!
//! `--rehearse` runs it on a copy: a child process whose environment holds the
//! copy's DSN and no other backend, which starts no broker. No event is
//! delivered and no webhook or notification is sent.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use udb::migration::diff::{ChangeKind, ChangeOperation};
use udb::migration::pg_target::{PgTarget, restore_succeeded};
use udb::migration::row_check::RowCheckReport;

use super::up::{
    BrokerTransitions, StepStatus, UpContext, UpOptions, transition_dir, transition_step,
};
use super::*;

/// The copy's child process refuses to run without it: the live database's
/// identity, to check again that the copy is another database.
const LIVE_IDENTITY_ENV: &str = "UDB_REHEARSAL_LIVE_IDENTITY";
/// The comment that marks a database this command created.
const COPY_MARKER: &str = "udb schema change rehearsal copy";
const REHEARSAL_ACTOR: &str = "udb-schema-change-rehearsal";

/// `udb schema change` flags. Empty strings mean "not given".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SchemaChangeOptions {
    pub file: String,
    pub project: String,
    pub tenant: String,
    pub dsn: String,
    pub proto: String,
    pub target: String,
    /// A policy file whose rules for the new tables are added after the activation.
    pub policies: String,
    /// Approve the planned run and carry it through.
    pub yes: bool,
    /// Accept a change after which an older broker only starts again from a
    /// restored backup.
    pub accept_restore_only: bool,
    pub json: bool,
    pub rehearse: bool,
    pub rehearse_dsn: String,
    /// Make the copy with `pg_dump | pg_restore`.
    pub copy: bool,
    pub copy_server: String,
    pub copy_free_path: String,
    pub copy_without_space_check: bool,
    /// Drop the copy this run made.
    pub drop_copy: bool,
    /// Internal: the process that works on the copy.
    pub rehearsal_child: bool,
}

// ── Report ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
struct Step {
    step: &'static str,
    status: &'static str,
    detail: String,
}

#[derive(Debug, Clone, Serialize)]
struct TableRows {
    table: String,
    /// `None`: the table did not exist.
    rows_before: Option<i64>,
    rows_after: Option<i64>,
}

#[derive(Debug, Default, Serialize)]
struct Report {
    project: String,
    tenant: String,
    rehearsal: bool,
    base_catalog: String,
    new_catalog: String,
    run_id: String,
    operations: Vec<String>,
    requires_review: Vec<String>,
    existing_rows: Option<RowCheckReport>,
    steps: Vec<Step>,
    tables: Vec<TableRows>,
    new_tables_without_rules: Vec<String>,
    database_state: String,
    next_command: String,
    #[serde(skip)]
    quiet: bool,
}

impl Report {
    fn step(&mut self, step: &'static str, status: &'static str, detail: impl Into<String>) {
        let detail = detail.into();
        if !self.quiet {
            eprintln!("[{status}] {step} {detail}");
        }
        self.steps.push(Step {
            step,
            status,
            detail,
        });
    }

    fn fail(&mut self, step: &'static str, detail: impl Into<String>, state: &str, next: &str) {
        self.step(step, "failed", detail);
        self.database_state = state.to_string();
        self.next_command = next.to_string();
    }

    /// The readable end of the report.
    fn summary(&self) -> String {
        let mut out = String::new();
        let count = |rows: Option<i64>| rows.map_or_else(|| "-".to_string(), |r| r.to_string());
        for table in &self.tables {
            out.push_str(&format!(
                "  {}: {} row(s) before, {} after\n",
                table.table,
                count(table.rows_before),
                count(table.rows_after)
            ));
        }
        if !self.new_tables_without_rules.is_empty() {
            out.push_str(&format!(
                "No active rule lets any service use: {}\n",
                self.new_tables_without_rules.join(", ")
            ));
        }
        if !self.database_state.is_empty() {
            out.push_str(&format!("Database: {}\n", self.database_state));
        }
        if !self.next_command.is_empty() {
            out.push_str(&format!("Next: {}\n", self.next_command));
        }
        out
    }
}

// ── The durable state of one change ─────────────────────────────────────────

/// Kept under `.udb/schema-change/`, so a run after a failure (or after the
/// activation) compares with the counts taken before the apply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct State {
    base_id: String,
    /// Every table the change touches, as `(schema, table)`.
    touched: Vec<(String, String)>,
    /// Tables whose rows the change itself removes.
    deletes_rows: Vec<(String, String)>,
    /// New tables as `(message type, schema.table)`.
    new_tables: Vec<(String, String)>,
    rows_before: Option<BTreeMap<String, Option<i64>>>,
    run_id: String,
    verified: bool,
}

fn state_for(base_id: &str, target: &CatalogManifest, changes: &[ChangeOperation]) -> State {
    let pair = |change: &ChangeOperation| (change.schema.clone(), change.table.clone());
    let touched: BTreeSet<_> = changes
        .iter()
        .filter(|change| !change.table.is_empty())
        .map(pair)
        .collect();
    let deletes_rows: BTreeSet<_> = changes
        .iter()
        .filter(|change| {
            matches!(
                change.kind,
                ChangeKind::DropTable | ChangeKind::DropPartition | ChangeKind::DropCollection
            )
        })
        .map(pair)
        .collect();
    let new_tables = changes
        .iter()
        .filter(|change| change.kind == ChangeKind::CreateTable)
        .filter_map(|change| {
            target
                .tables
                .iter()
                .find(|table| table.schema == change.schema && table.table == change.table)
        })
        .filter(|table| !table.schema.starts_with("udb"))
        .map(|table| {
            (
                table.message_fqn(),
                format!("{}.{}", table.schema, table.table),
            )
        })
        .collect();
    State {
        base_id: base_id.to_string(),
        touched: touched.into_iter().collect(),
        deletes_rows: deletes_rows.into_iter().collect(),
        new_tables,
        ..State::default()
    }
}

fn state_path(root: &Path, project: &str, target: &CatalogManifest) -> PathBuf {
    let project: String = project
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let checksum: String = target.checksum_sha256.chars().take(16).collect();
    root.join(format!("{project}-{checksum}.json"))
}

fn load_state(path: &Path) -> Result<Option<State>, String> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| format!("{} is not a schema change state: {err}", path.display())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(format!("read {}: {err}", path.display())),
    }
}

fn save_state(path: &Path, state: &State) -> Result<(), String> {
    let parent = path.parent().ok_or("the state file has no directory")?;
    fs::create_dir_all(parent).map_err(|err| format!("create {}: {err}", parent.display()))?;
    let temporary = path.with_extension("json.tmp");
    let mut file = fs::File::create(&temporary)
        .map_err(|err| format!("write {}: {err}", temporary.display()))?;
    file.write_all(&serde_json::to_vec_pretty(state).map_err(|err| err.to_string())?)
        .and_then(|()| file.sync_all())
        .map_err(|err| format!("write {}: {err}", temporary.display()))?;
    drop(file);
    fs::rename(&temporary, path).map_err(|err| format!("write {}: {err}", path.display()))
}

// ── Decisions ───────────────────────────────────────────────────────────────

/// Tables that hold fewer rows than before although the change removes none.
fn dropped_rows(tables: &[TableRows], deletes_rows: &[(String, String)]) -> Vec<String> {
    tables
        .iter()
        .filter(|rows| {
            !deletes_rows
                .iter()
                .any(|(schema, table)| rows.table == format!("{schema}.{table}"))
        })
        .filter_map(|rows| {
            let before = rows.rows_before?;
            match rows.rows_after {
                Some(after) if after >= before => None,
                Some(after) => Some(format!("{}: {before} before, {after} after", rows.table)),
                None => Some(format!(
                    "{}: {before} before, the table is gone",
                    rows.table
                )),
            }
        })
        .collect()
}

/// The roles that stand for people running the project, not for a service.
const OPERATOR_ROLES: &[&str] = &["organization_owner", "platform_admin"];

/// The new tables no enabled ALLOW rule of a service covers.
fn tables_without_rules(new_tables: &[(String, String)], policies: &[AuthzPolicy]) -> Vec<String> {
    let rules: Vec<&str> = policies
        .iter()
        .filter(|policy| {
            policy.enabled
                && policy.effect == udb::AuthzEffect::Allow
                && !OPERATOR_ROLES.contains(&policy.role.trim())
        })
        .map(|policy| policy.resource.trim())
        .collect();
    new_tables
        .iter()
        .filter(|(message, relation)| {
            let short = message.rsplit('.').next().unwrap_or(message);
            let table = relation.rsplit('.').next().unwrap_or(relation);
            let names = [message.as_str(), short, relation.as_str(), table];
            !rules.iter().any(|rule| {
                rule.is_empty()
                    || *rule == "*"
                    || names.iter().any(|name| match rule.strip_suffix('*') {
                        Some(prefix) => name.starts_with(prefix),
                        None => name.eq_ignore_ascii_case(rule),
                    })
            })
        })
        .map(|(_, relation)| relation.clone())
        .collect()
}

/// The rules of a policy file that are about one of the new tables, whoever they name
/// and whether they allow or deny.
fn rules_for_new_tables(
    new_tables: &[(String, String)],
    declared: &[AuthzPolicy],
) -> Vec<AuthzPolicy> {
    declared
        .iter()
        .filter(|rule| {
            let as_service_allow = AuthzPolicy {
                effect: udb::AuthzEffect::Allow,
                role: String::new(),
                ..(*rule).clone()
            };
            tables_without_rules(new_tables, &[as_service_allow]).len() < new_tables.len()
        })
        .cloned()
        .collect()
}

/// Where a transition stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Approve,
    Apply,
    Stage,
    Activate,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Approve => "approve",
            Self::Apply => "apply",
            Self::Stage => "stage",
            Self::Activate => "activate",
        }
    }

    fn database_state(self, base: &str) -> String {
        match self {
            Self::Approve => format!("unchanged; catalog {base} is ACTIVE"),
            Self::Apply => format!(
                "catalog {base} is still ACTIVE; the schema change may be partly applied, and \
                 every finished phase is recorded"
            ),
            Self::Stage | Self::Activate => {
                format!("the schema change is applied; catalog {base} is still ACTIVE")
            }
        }
    }

    /// The first response file that is missing names the phase that stopped.
    fn stopped_in(dir: &Path) -> Self {
        if !dir.join("approval.json").exists() {
            Self::Approve
        } else if !dir.join("applied.json").exists() {
            Self::Apply
        } else if !dir.join("staged.json").exists() {
            Self::Stage
        } else {
            Self::Activate
        }
    }
}

// ── The transition ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default)]
struct Planned {
    run_id: String,
    operations: Vec<String>,
    requires_review: Vec<String>,
}

/// The reviewed catalog transition of one change.
trait Transition {
    /// The durable plan: the same run on every call.
    async fn plan(&mut self) -> Result<Planned, String>;
    /// Approve, apply, stage and activate, continuing where an earlier run
    /// stopped. Returns the ACTIVE catalog id.
    async fn finish(&mut self, run_id: &str) -> Result<String, (Phase, String)>;
}

/// Through the serving broker, with the code and response files of `udb up`.
struct BrokerTransition<'a> {
    context: UpContext,
    manifest: &'a CatalogManifest,
    active_id: String,
    directory: PathBuf,
}

impl BrokerTransition<'_> {
    async fn advance(&mut self) -> super::up::StepOutcome {
        transition_step(
            &self.context,
            self.manifest,
            &self.active_id,
            &mut BrokerTransitions,
            &mut |_: &str, _: &Value| false,
        )
        .await
    }

    fn response(&self, name: &str) -> Result<Value, String> {
        super::catalog_transition::read_json(&self.directory.join(name).display().to_string())
    }
}

impl Transition for BrokerTransition<'_> {
    async fn plan(&mut self) -> Result<Planned, String> {
        if !self.directory.join("plan.json").exists() {
            self.context.options.approve = String::new();
            let outcome = self.advance().await;
            if outcome.status == StepStatus::Failed {
                return Err(outcome.detail);
            }
        }
        let plan = self.response("plan.json")?;
        let list = |field: &str| -> Vec<String> {
            plan[field]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        };
        let blocked = list("blocked");
        if !blocked.is_empty() {
            return Err(format!(
                "{} operation(s) are blocked: {}",
                blocked.len(),
                blocked.join("; ")
            ));
        }
        Ok(Planned {
            run_id: plan["run_id"]
                .as_str()
                .ok_or("the plan file has no run_id")?
                .to_string(),
            operations: list("operations"),
            requires_review: list("requires_review"),
        })
    }

    async fn finish(&mut self, run_id: &str) -> Result<String, (Phase, String)> {
        self.context.options.approve = run_id.to_string();
        let outcome = self.advance().await;
        if outcome.status != StepStatus::Done {
            return Err((Phase::stopped_in(&self.directory), outcome.detail));
        }
        self.response("staged.json")
            .ok()
            .and_then(|staged| staged["catalog_id"].as_str().map(str::to_string))
            .ok_or_else(|| (Phase::Activate, "no activated catalog id".to_string()))
    }
}

/// In this process, against a copy: the same functions the broker's RPCs call.
struct CopyTransition<'a> {
    runtime: &'a DataBrokerRuntime,
    project: String,
    tenant: String,
    manifest: &'a CatalogManifest,
    operations: Vec<String>,
}

impl Transition for CopyTransition<'_> {
    async fn plan(&mut self) -> Result<Planned, String> {
        Ok(Planned {
            operations: self.operations.clone(),
            ..Planned::default()
        })
    }

    async fn finish(&mut self, _run_id: &str) -> Result<String, (Phase, String)> {
        let manifest =
            serde_json::to_vec(self.manifest).map_err(|err| (Phase::Apply, err.to_string()))?;
        let run = self
            .runtime
            .apply_reviewed_transition_on_copy(
                &self.project,
                &self.tenant,
                REHEARSAL_ACTOR,
                &manifest,
                &format!("rehearsal:{}", self.manifest.checksum_sha256),
            )
            .await
            .map_err(|err| (Phase::Apply, err.message().to_string()))?;
        self.runtime
            .activate_reviewed_transition_on_copy(
                &self.project,
                &self.tenant,
                REHEARSAL_ACTOR,
                &manifest,
                &run,
            )
            .await
            .map_err(|err| (Phase::Activate, err.message().to_string()))
    }
}

// ── The steps ───────────────────────────────────────────────────────────────

/// What one change works on: the database that is counted, checked and
/// verified, and the two manifests.
struct Change<'a> {
    runtime: &'a DataBrokerRuntime,
    dsn: String,
    active_id: String,
    active: &'a CatalogManifest,
    target: &'a CatalogManifest,
    state_path: PathBuf,
    approved: bool,
    /// What the change does to the broker on the recorded schema, if anything.
    older: Option<udb::migration::step_back::OlderBrokerImpact>,
    accept_restore_only: bool,
    /// The rules of `--policies`, for one tenant.
    policies: Vec<AuthzPolicy>,
    /// This command without `--yes`.
    command: String,
}

/// Exact row counts, read-only. A table that does not exist counts `None`; a
/// table whose rows cannot all be read is an error, not a guess.
async fn count_rows(
    pool: &sqlx::PgPool,
    tables: &[(String, String)],
) -> Result<BTreeMap<String, Option<i64>>, String> {
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
    for setting in ["SET TRANSACTION READ ONLY", "SET LOCAL row_security = off"] {
        sqlx::query(setting)
            .execute(&mut *tx)
            .await
            .map_err(|err| err.to_string())?;
    }
    let mut counts = BTreeMap::new();
    for (schema, table) in tables {
        let relation = format!("{}.{}", quoted(schema), quoted(table));
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&relation)
            .fetch_one(&mut *tx)
            .await
            .map_err(|err| err.to_string())?;
        let count = if exists {
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {relation}"))
                .fetch_one(&mut *tx)
                .await
                .map_err(|err| {
                    format!(
                        "cannot count the rows of {schema}.{table} ({err}): --dsn must be a role \
                         that reads every row of it"
                    )
                })?;
            Some(count)
        } else {
            None
        };
        counts.insert(format!("{schema}.{table}"), count);
    }
    tx.rollback().await.map_err(|err| err.to_string())?;
    Ok(counts)
}

/// Differences between the database and `manifest`, as `udb verify --live`
/// reports them.
async fn drift(
    runtime: &DataBrokerRuntime,
    manifest: &CatalogManifest,
) -> Result<Vec<String>, String> {
    let mut drift = runtime
        .verify_postgres_manifest_drift(manifest)
        .await
        .map_err(|err| err.message().to_string())?;
    drift.extend(
        runtime
            .verify_postgres_check_rules(manifest)
            .await
            .map_err(|err| err.message().to_string())?
            .into_iter()
            .filter(|finding| finding.kind == "check_mismatch"),
    );
    Ok(drift.into_iter().map(|finding| finding.message).collect())
}

/// Verify the activated change: the live schema, the row counts and the rules
/// of new tables. Returns the exit code.
async fn verify(change: &Change<'_>, state: &mut State, report: &mut Report) -> i32 {
    let active_state = format!("catalog {} is ACTIVE", report.new_catalog);
    let next = format!("{} --yes", change.command);
    match drift(change.runtime, change.target).await {
        Ok(differences) if differences.is_empty() => {
            report.step("verify", "ok", "the live schema matches the protos");
        }
        Ok(differences) => {
            report.fail(
                "verify",
                format!(
                    "the live schema differs in {} place(s): {}",
                    differences.len(),
                    differences.join("; ")
                ),
                &active_state,
                &next,
            );
            return 1;
        }
        Err(err) => {
            report.fail("verify", err, &active_state, &next);
            return 1;
        }
    }
    let Some(pool) = change.runtime.pg_pool_clone() else {
        report.fail(
            "row-counts",
            "PostgreSQL is not reachable",
            &active_state,
            &next,
        );
        return 1;
    };
    let after = match count_rows(&pool, &state.touched).await {
        Ok(after) => after,
        Err(err) => {
            report.fail("row-counts", err, &active_state, &next);
            return 1;
        }
    };
    let before = state.rows_before.clone().unwrap_or_default();
    report.tables = after
        .iter()
        .map(|(table, rows_after)| TableRows {
            table: table.clone(),
            rows_before: before.get(table).copied().flatten(),
            rows_after: *rows_after,
        })
        .collect();
    let dropped = dropped_rows(&report.tables, &state.deletes_rows);
    if !dropped.is_empty() {
        report.fail(
            "row-counts",
            format!(
                "rows are gone although the change removes none: {}. Check whether the \
                 application deleted them; if not, restore them from the backup taken before the \
                 change",
                dropped.join("; ")
            ),
            &active_state,
            &next,
        );
        return 1;
    }
    report.step(
        "row-counts",
        "ok",
        format!(
            "no row of {} touched table(s) was lost",
            report.tables.len()
        ),
    );
    let new_rules = rules_for_new_tables(&state.new_tables, &change.policies);
    if !new_rules.is_empty() {
        let count = new_rules.len();
        // Additive: no rule of the tenant is changed or removed here.
        let added = udb::runtime::service::reconcile_authz_policies_offline_with(
            &change.dsn,
            &report.tenant,
            new_rules,
            udb::runtime::service::PolicyReconcileOptions {
                apply: true,
                additive: true,
                allowed_removals: Vec::new(),
            },
            "udb schema change",
        )
        .await;
        match added {
            Ok(_) => report.step(
                "policies",
                "ok",
                format!("the {count} rule(s) of --policies for the new tables are in force"),
            ),
            Err(err) => {
                report.fail("policies", err, &active_state, &next);
                return 1;
            }
        }
    }
    if !state.new_tables.is_empty() {
        let mut policies = Vec::new();
        for domain in [report.tenant.clone(), "*".to_string()] {
            match udb::runtime::service::export_authz_policies_offline(&change.dsn, &domain).await {
                Ok(found) => policies.extend(found),
                Err(err) => {
                    report.fail("rules", err, &active_state, &next);
                    return 1;
                }
            }
        }
        report.new_tables_without_rules = tables_without_rules(&state.new_tables, &policies);
        report.step(
            "rules",
            if report.new_tables_without_rules.is_empty() {
                "ok"
            } else {
                "warning"
            },
            format!(
                "{} of {} new table(s) have no rule for a service",
                report.new_tables_without_rules.len(),
                state.new_tables.len()
            ),
        );
    }
    state.verified = true;
    if let Err(err) = save_state(&change.state_path, state) {
        report.fail("state", err, &active_state, &next);
        return 1;
    }
    report.database_state = active_state;
    0
}

/// The change from where it is now. Exit codes: 0 done, 3 waiting for `--yes`,
/// 1 a step failed.
async fn carry_out<T: Transition>(
    change: &Change<'_>,
    transition: &mut T,
    report: &mut Report,
) -> i32 {
    let unchanged = format!("unchanged; catalog {} is ACTIVE", change.active_id);
    let again = format!("{} --yes", change.command);
    report.base_catalog = change.active_id.clone();
    let changes = udb::migration::plan::canonical_change_set(Some(change.active), change.target);
    let mut state = match load_state(&change.state_path) {
        // A state for another base belongs to an earlier change.
        Ok(Some(state)) if state.base_id == change.active_id => state,
        Ok(_) => state_for(&change.active_id, change.target, &changes),
        Err(err) => {
            report.fail("plan", err, &unchanged, &change.command);
            return 1;
        }
    };

    // Existing rows, before anything is planned. Once the apply has started the
    // rows were already accepted.
    let Some(pool) = change.runtime.pg_pool_clone() else {
        report.fail(
            "existing-rows",
            "PostgreSQL is not reachable",
            &unchanged,
            &change.command,
        );
        return 1;
    };
    if state.rows_before.is_none() {
        let checked = async {
            let mut connection = pool.acquire().await?;
            udb::migration::row_check::check_existing_rows(
                &mut connection,
                change.target,
                &changes,
                udb::migration::row_check::OwnSql::RunsAfterRules,
            )
            .await
        }
        .await;
        match checked {
            Ok(rows) => {
                let refusal = rows.refusal();
                let checked = rows.checked;
                let notes = rows.notes.len();
                report.existing_rows = Some(rows);
                if let Some(refusal) = refusal {
                    report.fail("existing-rows", refusal, &unchanged, &change.command);
                    return 1;
                }
                report.step(
                    "existing-rows",
                    "ok",
                    format!("{checked} rule(s) checked, {notes} not checked, none broken"),
                );
            }
            Err(err) => {
                report.fail(
                    "existing-rows",
                    format!("could not check the rows: {err}"),
                    &unchanged,
                    &change.command,
                );
                return 1;
            }
        }
    }

    let planned = match transition.plan().await {
        Ok(planned) => planned,
        Err(err) => {
            report.fail("plan", err, &unchanged, &change.command);
            return 1;
        }
    };
    report.run_id = planned.run_id.clone();
    report.operations = planned.operations.clone();
    report.requires_review = planned.requires_review.clone();
    state.run_id = planned.run_id.clone();
    report.step(
        "plan",
        "ok",
        format!(
            "{} operation(s), {} marked for review{}",
            planned.operations.len(),
            planned.requires_review.len(),
            if planned.run_id.is_empty() {
                String::new()
            } else {
                format!(", run {}", planned.run_id)
            }
        ),
    );
    if let Err(err) = save_state(&change.state_path, &state) {
        report.fail("plan", err, &unchanged, &change.command);
        return 1;
    }

    // An earlier run that already began was accepted then.
    let flag = super::upgrade_cli::ACCEPT_RESTORE_ONLY;
    let mut restore_only = false;
    if state.rows_before.is_none()
        && let Some(impact) = &change.older
    {
        let warning = impact.warning("applying this change");
        // In machine mode the warning still reaches stderr.
        if report.quiet {
            eprintln!("udb schema change: {warning}");
        }
        report.step("older-broker", "warning", warning);
        restore_only = impact.needs_restore() && !change.accept_restore_only;
    }
    let again = if restore_only {
        format!("{again} {flag}")
    } else {
        again
    };
    if change.approved && restore_only {
        report.step(
            "approve",
            "waiting",
            format!("nothing is applied; only a backup restore could undo it, so it needs {flag}"),
        );
        report.database_state = unchanged;
        report.next_command = again;
        return 3;
    }

    if !change.approved {
        if !report.quiet {
            for operation in &planned.operations {
                eprintln!("  {operation}");
            }
            for operation in &planned.requires_review {
                eprintln!("  review: {operation}");
            }
        }
        // The counts are taken just before the apply: with them, an earlier run
        // already began and may have changed the schema.
        let begun = state.rows_before.is_some();
        report.step(
            "approve",
            "waiting",
            format!(
                "{}; --yes approves run {} and carries it through",
                if begun {
                    "the run is not finished"
                } else {
                    "nothing is applied"
                },
                planned.run_id
            ),
        );
        report.database_state = if begun {
            Phase::Apply.database_state(&change.active_id)
        } else {
            unchanged
        };
        report.next_command = again;
        return 3;
    }

    if state.rows_before.is_none() {
        match count_rows(&pool, &state.touched).await {
            Ok(counts) => state.rows_before = Some(counts),
            Err(err) => {
                report.fail("row-counts", err, &unchanged, &again);
                return 1;
            }
        }
        if let Err(err) = save_state(&change.state_path, &state) {
            report.fail("row-counts", err, &unchanged, &again);
            return 1;
        }
    }

    match transition.finish(&planned.run_id).await {
        Ok(catalog_id) => {
            report.new_catalog = catalog_id;
            report.step(
                "activate",
                "done",
                format!("catalog {} is ACTIVE", report.new_catalog),
            );
        }
        Err((phase, err)) => {
            report.fail(
                phase.name(),
                err,
                &phase.database_state(&change.active_id),
                &again,
            );
            return 1;
        }
    }
    verify(change, &mut state, report).await
}

// ── The command ─────────────────────────────────────────────────────────────

struct Inputs {
    file: String,
    declared: super::ops_cli::ProjectFile,
    project: String,
    tenant: String,
    proto_root: String,
    dsn: String,
}

fn inputs(options: &SchemaChangeOptions) -> Result<Inputs, String> {
    let (file, declared) = super::ops_cli::load_project_file(&options.file)?;
    let project = super::ops_cli::pick(&options.project, &declared.project, "UDB_PROJECT_ID");
    let tenant = super::ops_cli::pick(&options.tenant, &declared.tenant, "UDB_TENANT_ID");
    let dsn = [
        options.dsn.clone(),
        env::var("UDB_PG_DSN").unwrap_or_default(),
        env::var("DATABASE_URL").unwrap_or_default(),
    ]
    .into_iter()
    .find(|value| !value.trim().is_empty())
    .unwrap_or_default();
    let proto_root = if !options.proto.trim().is_empty() {
        options.proto.trim().to_string()
    } else if !declared.proto_root.trim().is_empty() {
        super::ops_cli::relative_to(&file, declared.proto_root.trim())
    } else {
        super::ops_cli::pick("", "", "UDB_PROTO_ROOT")
    };
    let proto_root = if proto_root.is_empty() {
        "proto".to_string()
    } else {
        proto_root
    };
    for (value, needs) in [
        (&project, "a project (--project or `project:` in udb.yaml)"),
        (&tenant, "a tenant (--tenant or `tenant:` in udb.yaml)"),
        (&dsn, "a PostgreSQL DSN (--dsn or UDB_PG_DSN)"),
    ] {
        if value.is_empty() {
            return Err(format!("udb schema change needs {needs}"));
        }
    }
    Ok(Inputs {
        file,
        declared,
        project,
        tenant,
        proto_root,
        dsn,
    })
}

fn declared_policies(file: &str, tenant: &str) -> Result<Vec<AuthzPolicy>, String> {
    if file.trim().is_empty() {
        return Ok(Vec::new());
    }
    let declared = super::ops_cli::load_policy_file(file.trim())?;
    udb::runtime::service::normalize_declared_policies(tenant, declared)
}

/// This command again, without the DSN (it carries a password) and `--yes`.
fn command_line(options: &SchemaChangeOptions, project: &str, tenant: &str) -> String {
    let mut command = "udb schema change".to_string();
    for (flag, value) in [
        ("-f", &options.file),
        ("--proto", &options.proto),
        ("--policies", &options.policies),
    ] {
        if !value.trim().is_empty() {
            command.push_str(&format!(" {flag} {}", value.trim()));
        }
    }
    command.push_str(&format!(" --project {project} --tenant {tenant}"));
    if !options.target.trim().is_empty() {
        command.push_str(&format!(" --target {}", options.target.trim()));
    }
    command
}

async fn connect_runtime(dsn: &str) -> Result<DataBrokerRuntime, String> {
    #[allow(unused_unsafe)]
    unsafe {
        env::set_var("UDB_PG_DSN", dsn);
    }
    let runtime = DataBrokerRuntime::from_env().await;
    if runtime.pg_pool_clone().is_none() {
        return Err("PostgreSQL is not reachable".to_string());
    }
    super::upgrade_cli::check_ledger_version(&runtime, "schema change").await?;
    Ok(runtime)
}

fn target_manifest(proto_root: &str, namespace: &str) -> Result<CatalogManifest, String> {
    let namespace = super::ops_cli::pick("", namespace, "UDB_PROTO_NAMESPACE");
    build_effective_manifest(&resolve_existing_project_path(proto_root), &namespace)
}

/// A change on the database `inputs` names: through the broker, or in process
/// when this is the rehearsal's copy.
async fn change_database(
    options: &SchemaChangeOptions,
    inputs: &Inputs,
    report: &mut Report,
) -> i32 {
    let command = command_line(options, &inputs.project, &inputs.tenant);
    let target = match target_manifest(&inputs.proto_root, &inputs.declared.proto_namespace) {
        Ok(target) => target,
        Err(err) => {
            report.fail("manifest", err, "unchanged", &command);
            return 1;
        }
    };
    // Read before anything changes: a mistake in the file must not surface after.
    let policies = match declared_policies(&options.policies, &inputs.tenant) {
        Ok(policies) => policies,
        Err(err) => {
            report.fail("policies", err, "unchanged", &command);
            return 1;
        }
    };
    let runtime = match connect_runtime(&inputs.dsn).await {
        Ok(runtime) => runtime,
        Err(err) => {
            report.fail("inputs", err, "unchanged", &command);
            return 1;
        }
    };
    let (active_id, active) = match runtime
        .active_project_catalog_manifest(&inputs.project)
        .await
    {
        Ok(Some(active)) => active,
        Ok(None) => {
            report.fail(
                "plan",
                format!(
                    "project '{}' has no ACTIVE catalog; a change needs one",
                    inputs.project
                ),
                "unchanged",
                "udb up",
            );
            return 1;
        }
        Err(err) => {
            report.fail("plan", err.message().to_string(), "unchanged", &command);
            return 1;
        }
    };
    let path = state_path(
        &PathBuf::from(".udb").join("schema-change"),
        &inputs.project,
        &target,
    );
    let older = match super::upgrade_cli::older_broker_impact(&runtime, &target).await {
        Ok(older) => older,
        Err(err) => {
            report.fail("inputs", err, "unchanged", &command);
            return 1;
        }
    };
    let change = Change {
        older,
        // A rehearsal works on a copy, which is thrown away.
        accept_restore_only: options.accept_restore_only || options.rehearsal_child,
        runtime: &runtime,
        dsn: inputs.dsn.clone(),
        active_id: active_id.clone(),
        active: &active,
        target: &target,
        state_path: path,
        approved: options.yes || options.rehearsal_child,
        policies,
        command: command.clone(),
    };

    if active.checksum_sha256 == target.checksum_sha256 {
        report.new_catalog = active_id.clone();
        // Activated earlier but not verified yet: finish that.
        match load_state(&change.state_path) {
            Ok(Some(mut state)) if !state.verified => {
                report.base_catalog = state.base_id.clone();
                report.run_id = state.run_id.clone();
                return verify(&change, &mut state, report).await;
            }
            Ok(_) => {}
            Err(err) => {
                report.fail("verify", err, "unchanged", &command);
                return 1;
            }
        }
        report.step(
            "plan",
            "skipped",
            "the ACTIVE catalog already matches the protos",
        );
        return match drift(&runtime, &target).await {
            Ok(differences) if differences.is_empty() => {
                report.step("verify", "ok", "the live schema matches the protos");
                0
            }
            Ok(differences) => {
                report.fail(
                    "verify",
                    differences.join("; "),
                    &format!("catalog {active_id} is ACTIVE"),
                    &format!("udb verify --live {}", inputs.proto_root),
                );
                1
            }
            Err(err) => {
                report.fail("verify", err, "unchanged", &command);
                1
            }
        };
    }

    if options.rehearsal_child {
        let operations = udb::migration::plan::canonical_change_set(Some(&active), &target)
            .iter()
            .map(|change| {
                format!(
                    "{:?} {}.{} {}",
                    change.kind, change.schema, change.table, change.column
                )
                .trim_end()
                .to_string()
            })
            .collect();
        let mut transition = CopyTransition {
            runtime: &runtime,
            project: inputs.project.clone(),
            tenant: inputs.tenant.clone(),
            manifest: &target,
            operations,
        };
        return carry_out(&change, &mut transition, report).await;
    }

    if let Err(err) = operator_bearer(inputs).await {
        report.fail(
            "sign-in",
            err,
            &format!("unchanged; catalog {active_id} is ACTIVE"),
            &command,
        );
        return 1;
    }
    let root = PathBuf::from(".udb").join("transitions");
    let broker = [&options.target, &inputs.declared.catalog.target]
        .into_iter()
        .map(|value| value.trim().to_string())
        .find(|value| !value.is_empty());
    let mut transition = BrokerTransition {
        directory: transition_dir(&root, &inputs.project, &active_id, &target),
        context: UpContext {
            options: UpOptions {
                file: options.file.clone(),
                ..UpOptions::default()
            },
            project: inputs.project.clone(),
            tenant: inputs.tenant.clone(),
            target: broker,
            proto_root: inputs.proto_root.clone(),
            // `--yes` is this command's own gate, checked before the approval.
            production: false,
            broker_ready: true,
            interactive: false,
            transitions_dir: root,
        },
        manifest: &target,
        active_id: active_id.clone(),
    };
    carry_out(&change, &mut transition, report).await
}

/// The transition runs through the broker: use the environment's bearer, else
/// sign in as the operator udb.yaml declares.
async fn operator_bearer(inputs: &Inputs) -> Result<(), String> {
    if super::up::env_set("UDB_AUTH_TOKEN") || super::up::env_set("UDB_BEARER_TOKEN") {
        return Ok(());
    }
    let operator = inputs.declared.declared_operator(&inputs.file)?.ok_or(
        "set UDB_AUTH_TOKEN to an operator bearer, or declare `operator:` or `admin:` in udb.yaml",
    )?;
    let token = super::up::sign_in(&operator, &inputs.tenant, &inputs.project).await?;
    // Held by this process only.
    #[allow(unused_unsafe)]
    unsafe {
        env::set_var("UDB_AUTH_TOKEN", token);
    }
    Ok(())
}

fn finish(report: &Report, code: i32) -> i32 {
    if !report.quiet {
        eprint!("{}", report.summary());
    }
    output_json(report, "schema change report");
    code
}

pub(crate) async fn run(options: SchemaChangeOptions) -> i32 {
    let inputs = match inputs(&options) {
        Ok(inputs) => inputs,
        Err(err) => {
            eprintln!("{err}");
            return 2;
        }
    };
    if options.rehearse && !options.rehearsal_child {
        return rehearse(&options, &inputs).await;
    }
    let mut report = Report {
        project: inputs.project.clone(),
        tenant: inputs.tenant.clone(),
        rehearsal: options.rehearsal_child,
        quiet: options.json,
        ..Report::default()
    };
    if options.rehearsal_child {
        match prepare_rehearsal(&inputs.dsn).await {
            Ok(notes) => report.step("isolate", "done", notes.join("; ")),
            Err(err) => {
                report.fail("isolate", err, "the live database is untouched", "");
                return finish(&report, 1);
            }
        }
    }
    let code = change_database(&options, &inputs, &mut report).await;
    if options.rehearsal_child {
        // A next command would change the live database; the rehearsal's own
        // result is the report.
        report.next_command = String::new();
    }
    finish(&report, code)
}

// ── Rehearsal ───────────────────────────────────────────────────────────────

/// One database, whatever DSN text names it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DatabaseIdentity {
    system_identifier: String,
    oid: i64,
    name: String,
}

impl DatabaseIdentity {
    fn same_as(&self, other: &Self) -> bool {
        self.system_identifier == other.system_identifier
            && (self.oid == other.oid || self.name == other.name)
    }

    fn encoded(&self) -> String {
        format!("{}/{}/{}", self.system_identifier, self.oid, self.name)
    }

    fn decode(text: &str) -> Option<Self> {
        let mut parts = text.splitn(3, '/');
        Some(Self {
            system_identifier: parts.next()?.to_string(),
            oid: parts.next()?.parse().ok()?,
            name: parts.next()?.to_string(),
        })
    }
}

async fn open(dsn: &str) -> Result<sqlx::PgPool, String> {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(10))
        .connect(dsn)
        .await
        .map_err(|err| format!("connect to PostgreSQL: {err}"))
}

async fn database_identity(dsn: &str) -> Result<DatabaseIdentity, String> {
    let pool = open(dsn).await?;
    let (system_identifier, oid, name): (String, i64, String) = sqlx::query_as(
        "SELECT (SELECT system_identifier::text FROM pg_control_system()), \
                oid::bigint, datname::text \
         FROM pg_database WHERE datname = current_database()",
    )
    .fetch_one(&pool)
    .await
    .map_err(|err| format!("read the database identity: {err}"))?;
    pool.close().await;
    Ok(DatabaseIdentity {
        system_identifier,
        oid,
        name,
    })
}

/// The variables the rehearsal process gets. Everything else is withheld, so
/// no queue, cache, object store, provider or second database of the live
/// system is configured in it.
fn rehearsal_env(vars: impl Iterator<Item = (String, String)>) -> Vec<(String, String)> {
    const NAMES: &[&str] = &[
        "PATH",
        "HOME",
        "USERPROFILE",
        "SystemRoot",
        "SYSTEMROOT",
        "TEMP",
        "TMP",
        "TMPDIR",
        "NO_COLOR",
        "RUST_LOG",
        "UDB_PROTO_NAMESPACE",
        "UDB_CDC_SYSTEM_SCHEMA",
        "UDB_ENCRYPTION_KEY",
        "UDB_SESSION_HASH_SECRET",
        "UDB_PASSWORD_HASH_SECRET",
        "UDB_API_KEY_HASH_SECRET",
    ];
    vars.filter(|(name, _)| NAMES.iter().any(|keep| name == keep))
        .collect()
}

async fn rehearse(options: &SchemaChangeOptions, inputs: &Inputs) -> i32 {
    let refuse = |message: String| -> i32 {
        eprintln!("udb schema change --rehearse: {message}");
        1
    };
    let live = match database_identity(&inputs.dsn).await {
        Ok(live) => live,
        Err(err) => return refuse(format!("cannot identify the live database: {err}")),
    };
    let mut created = None;
    let copy_dsn = if options.copy {
        match make_copy(options, &inputs.dsn).await {
            Ok((dsn, name)) => {
                created = Some(name);
                dsn
            }
            Err(err) => return refuse(err),
        }
    } else if !options.rehearse_dsn.trim().is_empty() {
        options.rehearse_dsn.trim().to_string()
    } else {
        return refuse(
            "name the copy with --rehearse-dsn, or make one with --copy --copy-server <dsn>"
                .to_string(),
        );
    };
    let copy = match database_identity(&copy_dsn).await {
        Ok(copy) => copy,
        Err(err) => return refuse(format!("cannot identify the copy: {err}")),
    };
    if live.same_as(&copy) {
        return refuse(format!(
            "refused: --rehearse-dsn is the live database '{}' itself",
            live.name
        ));
    }
    let code = match rehearsal_child(options, inputs, &live, &copy_dsn).await {
        Ok(code) => code,
        Err(err) => return refuse(err),
    };
    if let Some(name) = created {
        if options.drop_copy {
            match drop_copy_database(&options.copy_server, &name).await {
                Ok(()) => eprintln!("dropped the copy {name}"),
                Err(err) => return refuse(err),
            }
        } else {
            eprintln!(
                "the copy {name} is kept; drop it with: udb schema drop-copy --copy-server <dsn> \
                 --database {name}"
            );
        }
    }
    code
}

async fn rehearsal_child(
    options: &SchemaChangeOptions,
    inputs: &Inputs,
    live: &DatabaseIdentity,
    copy_dsn: &str,
) -> Result<i32, String> {
    let program = env::current_exe().map_err(|err| format!("find this program: {err}"))?;
    let proto = std::path::absolute(resolve_existing_project_path(&inputs.proto_root))
        .map_err(|err| format!("resolve the proto directory: {err}"))?;
    // A directory of its own: no `.env` or udb.yaml of the project is read.
    let directory = env::temp_dir().join(format!("udb-rehearsal-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&directory)
        .map_err(|err| format!("create {}: {err}", directory.display()))?;
    let mut command = ProcessCommand::new(program);
    command
        .args(["schema", "change", "--rehearse", "--rehearsal-child"])
        .args(["--project", &inputs.project, "--tenant", &inputs.tenant])
        .arg("--proto")
        .arg(proto)
        .current_dir(&directory)
        .env_clear()
        .envs(rehearsal_env(env::vars()))
        .env("UDB_PG_DSN", copy_dsn)
        .env("DATABASE_URL", copy_dsn)
        .env(LIVE_IDENTITY_ENV, live.encoded())
        .env("UDB_ALLOW_DEGRADED_BACKENDS", "true")
        .env("UDB_CDC_ENABLED", "false")
        .stdin(Stdio::null());
    if options.json {
        command.arg("--json");
    }
    if !options.policies.trim().is_empty() {
        let policies = std::path::absolute(options.policies.trim())
            .map_err(|err| format!("resolve the policy file: {err}"))?;
        command.arg("--policies").arg(policies);
    }
    let status = command
        .status()
        .map_err(|err| format!("start the rehearsal process: {err}"));
    let _ = fs::remove_dir_all(&directory);
    Ok(status?.code().unwrap_or(1))
}

/// Cut the copy off from the live system before anything runs on it: it gets
/// its own database identity, the live system's pending transitions and leases
/// end, the completed transitions are moved to the copy, and what a broker
/// would send from its rows is switched off.
async fn prepare_rehearsal(dsn: &str) -> Result<Vec<String>, String> {
    let live = env::var(LIVE_IDENTITY_ENV)
        .ok()
        .and_then(|value| DatabaseIdentity::decode(&value))
        .ok_or("this process is started by --rehearse only")?;
    if database_identity(dsn).await?.same_as(&live) {
        return Err("refused: the rehearsal would run on the live database".to_string());
    }
    let system = udb::runtime::system::SystemCatalogConfig::default();
    let schema = system.cdc.system_schema.clone();
    let relation = |table: &str| format!("\"{schema}\".\"{table}\"");
    let runs = relation(&system.migration_runs_table);
    let transitions = relation("udb_catalog_reviewed_transitions");
    let statements = [
        (
            relation("udb_database_identity"),
            "DELETE FROM {}".to_string(),
            "new database identity",
        ),
        (
            runs.clone(),
            "UPDATE {} SET state = 'ERROR', error = 'ended in a rehearsal copy' \
             WHERE state NOT IN ('COMPLETED', 'ERROR', 'DEAD_LETTER')"
                .to_string(),
            "pending migration run(s) ended",
        ),
        (
            system.cdc.lock_log_relation(),
            "DELETE FROM {}".to_string(),
            "lease(s) released",
        ),
        (
            system.cdc.outbox_relation(),
            "DELETE FROM {}".to_string(),
            "undelivered event(s) removed",
        ),
        (
            "udb_webhook.webhook_endpoints".to_string(),
            "UPDATE {} SET active = FALSE".to_string(),
            "webhook endpoint(s) off",
        ),
        (
            "udb_scheduler.scheduled_jobs".to_string(),
            "UPDATE {} SET status = 'PAUSED' WHERE status = 'ACTIVE'".to_string(),
            "scheduled job(s) paused",
        ),
        (
            "udb_notification.notification_logs".to_string(),
            "UPDATE {} SET status = 'FAILED' WHERE status = 'PENDING'".to_string(),
            "pending notification(s) cancelled",
        ),
    ];
    let pool = open(dsn).await?;
    let present = |name: String| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
                .bind(name)
                .fetch_one(&pool)
                .await
                .map_err(|err| err.to_string())
        }
    };
    let mut notes = Vec::new();
    for (table, statement, what) in statements {
        if !present(table.clone()).await? {
            continue;
        }
        let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
        sqlx::query("SELECT set_config('app.platform_admin', 'true', true)")
            .execute(&mut *tx)
            .await
            .map_err(|err| err.to_string())?;
        let rows = sqlx::query(&statement.replace("{}", &table))
            .execute(&mut *tx)
            .await
            .map_err(|err| format!("{what} ({table}): {err}"))?
            .rows_affected();
        tx.commit().await.map_err(|err| err.to_string())?;
        notes.push(format!("{rows} {what}"));
    }
    if present(transitions.clone()).await? {
        let completed: Vec<String> = sqlx::query_scalar(&format!(
            "SELECT run_id::text FROM {transitions} WHERE application_evidence_sha256 <> ''"
        ))
        .fetch_all(&pool)
        .await
        .map_err(|err| err.to_string())?;
        let runtime = connect_runtime(dsn).await?;
        let mut moved = 0;
        for run in completed {
            match runtime
                .rebind_reviewed_transition_target(&run, REHEARSAL_ACTOR, "rehearsal copy")
                .await
            {
                Ok(_) => moved += 1,
                Err(err) => notes.push(format!("run {run} not moved: {}", err.message())),
            }
        }
        notes.push(format!("{moved} completed transition(s) moved to the copy"));
    }
    pool.close().await;
    Ok(notes)
}

// ── The copy ────────────────────────────────────────────────────────────────

/// What a copy of `size` bytes asks of the disk: a fifth more, and a gigabyte.
fn space_needed(size: u64) -> u64 {
    size.saturating_add(size / 5).saturating_add(1 << 30)
}

fn space_decision(free: Option<u64>, needed: u64, skip: bool) -> Result<String, String> {
    const GIB: f64 = (1u64 << 30) as f64;
    let gib = |bytes: u64| format!("{:.1} GiB", bytes as f64 / GIB);
    match free {
        Some(free) if free >= needed => Ok(format!("{} free, {} needed", gib(free), gib(needed))),
        Some(free) => Err(format!(
            "refused: {} free on the copy server, {} needed (the database, a fifth more and 1 GiB)",
            gib(free),
            gib(needed)
        )),
        None if skip => Ok(format!(
            "free space not read; {} needed, checked by nobody (--copy-without-space-check)",
            gib(needed)
        )),
        None => Err(format!(
            "the free disk space of the copy server cannot be read from here ({} needed). Give \
             its data volume with --copy-free-path <dir>, or accept the risk with \
             --copy-without-space-check",
            gib(needed)
        )),
    }
}

fn free_bytes(directory: &str) -> Option<u64> {
    if !Path::new(directory).is_dir() {
        return None;
    }
    if cfg!(windows) {
        let output = ProcessCommand::new("powershell")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "(Get-Item -LiteralPath $env:UDB_DF_PATH).PSDrive.Free",
            ])
            .env("UDB_DF_PATH", directory)
            .output()
            .ok()?;
        String::from_utf8_lossy(&output.stdout).trim().parse().ok()
    } else {
        let output = ProcessCommand::new("df")
            .args(["-Pk", directory])
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&output.stdout);
        let free: u64 = text
            .lines()
            .last()?
            .split_whitespace()
            .nth(3)?
            .parse()
            .ok()?;
        free.checked_mul(1024)
    }
}

/// `pg_dump | pg_restore` into a new database on the copy server. Returns its
/// DSN and name.
async fn make_copy(
    options: &SchemaChangeOptions,
    live_dsn: &str,
) -> Result<(String, String), String> {
    let server_dsn = options.copy_server.trim();
    if server_dsn.is_empty() {
        return Err("--copy needs --copy-server <dsn of the server to copy to>".to_string());
    }
    let source = PgTarget::parse(live_dsn)?;
    let server = PgTarget::parse(server_dsn)?;
    let live = open(live_dsn).await?;
    let size: i64 = sqlx::query_scalar("SELECT pg_database_size(current_database())")
        .fetch_one(&live)
        .await
        .map_err(|err| format!("read the database size: {err}"))?;
    live.close().await;
    let admin = open(server_dsn).await?;
    let free = if !options.copy_free_path.trim().is_empty() {
        free_bytes(options.copy_free_path.trim())
    } else if server.is_local() {
        sqlx::query_scalar::<_, String>("SELECT current_setting('data_directory')")
            .fetch_one(&admin)
            .await
            .ok()
            .and_then(|directory| free_bytes(&directory))
    } else {
        None
    };
    eprintln!(
        "[space] {}",
        space_decision(
            free,
            space_needed(u64::try_from(size).unwrap_or(0)),
            options.copy_without_space_check
        )?
    );
    let name = format!(
        "udb_rehearsal_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    for statement in [
        format!("CREATE DATABASE \"{name}\""),
        format!("COMMENT ON DATABASE \"{name}\" IS '{COPY_MARKER}'"),
    ] {
        sqlx::query(&statement)
            .execute(&admin)
            .await
            .map_err(|err| format!("create the copy {name}: {err}"))?;
    }
    admin.close().await;
    eprintln!("[copy] pg_dump | pg_restore into {name}");
    let mut dump = source
        .command("pg_dump")
        .args(["--format", "custom", "--dbname", &source.database])
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|err| format!("run pg_dump: {err}"))?;
    let piped = dump.stdout.take().ok_or("pg_dump has no output")?;
    let restore = server
        .restore_command()
        .args(["--no-owner", "--no-privileges", "--dbname", &name])
        .stdin(Stdio::from(piped))
        .stdout(Stdio::inherit())
        .output()
        .map_err(|err| format!("run pg_restore: {err}"));
    let dumped = dump
        .wait()
        .map_err(|err| format!("wait for pg_dump: {err}"));
    let restore = restore?;
    let said = String::from_utf8_lossy(&restore.stderr);
    let restored = restore_succeeded(restore.status.success(), &said);
    if !restored {
        eprint!("{said}");
    }
    if !restored || !dumped?.success() {
        return Err(format!(
            "the copy is incomplete (see the errors above); drop it with: udb schema drop-copy \
             --copy-server <dsn> --database {name}"
        ));
    }
    Ok((PgTarget::dsn_for(server_dsn, &name), name))
}

/// Drop a database this command created, and no other.
async fn drop_copy_database(server_dsn: &str, name: &str) -> Result<(), String> {
    let admin = open(server_dsn.trim()).await?;
    let comment: Option<Option<String>> = sqlx::query_scalar(
        "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = $1",
    )
    .bind(name)
    .fetch_optional(&admin)
    .await
    .map_err(|err| format!("look up {name}: {err}"))?;
    let comment = comment.ok_or_else(|| format!("there is no database {name}"))?;
    if comment.as_deref() != Some(COPY_MARKER) {
        return Err(format!(
            "refused: {name} was not created by udb schema change"
        ));
    }
    sqlx::query(&format!("DROP DATABASE \"{}\"", name.replace('"', "\"\"")))
        .execute(&admin)
        .await
        .map_err(|err| format!("drop {name}: {err}"))?;
    admin.close().await;
    Ok(())
}

/// `udb schema drop-copy`.
pub(crate) async fn run_drop_copy(copy_server: &str, database: &str) -> i32 {
    if copy_server.trim().is_empty() || database.trim().is_empty() {
        eprintln!("usage: udb schema drop-copy --copy-server <dsn> --database <name>");
        return 2;
    }
    match drop_copy_database(copy_server, database.trim()).await {
        Ok(()) => {
            output_json(&json!({ "dropped": database.trim() }), "drop-copy");
            0
        }
        Err(err) => {
            eprintln!("udb schema drop-copy: {err}");
            1
        }
    }
}

#[cfg(test)]
#[path = "schema_change_tests.rs"]
mod tests;
