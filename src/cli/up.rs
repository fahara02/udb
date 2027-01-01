//! `udb up`: one command from a project's protos to a served catalog.
//!
//! It builds the manifest, checks the database schema against it (creating it on
//! an empty database), gives the project its catalog (the first bootstrap,
//! nothing when the ACTIVE catalog already matches, or the reviewed transition
//! when it does not), creates the declared first administrator, reconciles the
//! declared policies, identities, Vault transit keys, embedding sources and
//! seed data, and reports the project check and the `.env` posture. Each step prints one line;
//! a step that needs a person names the exact next command and only the
//! credentials that command needs. Running it again changes nothing that is
//! already in place.
//!
//! The decisions live in `drive` over the `UpBackend` trait, so they are tested
//! without a database or a broker; `LiveBackend` wraps the functions the
//! standalone commands (`udb verify --live`, `udb catalog bootstrap`, `udb
//! policy apply`, `udb catalog transition`) already run.

use std::io::{BufRead, IsTerminal};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::catalog_transition::{TransitionAction, TransitionCommand};
use super::*;

/// `udb up` flags. Empty strings mean "not given".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct UpOptions {
    /// `-f`: the declaration file; empty means `udb.yaml` when it exists.
    pub file: String,
    pub project: String,
    pub tenant: String,
    pub dsn: String,
    /// `--proto`: the proto directory the catalog is built from.
    pub proto: String,
    /// `--approve <run-id>`: approve exactly this reviewed transition run.
    pub approve: String,
    pub dry_run: bool,
    /// Confirms changes that need no review (the first activation; any change
    /// under UDB_ENV=production). Never approves a reviewed transition.
    pub yes: bool,
    pub allow_transfer: bool,
    /// The ids of the active rules this run may remove because the file no
    /// longer declares them.
    pub policy_removals: Vec<String>,
    /// Revoke role and certificate bindings the file no longer declares.
    pub allow_binding_removal: bool,
    /// Write the declared seed values over rows that differ.
    pub overwrite_seed: bool,
    /// Accept a schema change after which an older broker only starts again from
    /// a restored backup.
    pub accept_restore_only: bool,
    /// Machine mode: the JSON report on stdout only, no step lines on stderr.
    pub json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepStatus {
    /// A read-only step found nothing wrong.
    Ok,
    /// The step changed something.
    Done,
    /// Nothing to change.
    Skipped,
    /// A person must act; the step names the command.
    Next,
    Failed,
}

impl StepStatus {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Done => "done",
            Self::Skipped => "skipped",
            Self::Next => "next",
            Self::Failed => "failed",
        }
    }
}

/// Steps that only report: a `[next]` from them never stops the run or
/// changes the exit code.
const ADVISORY_STEPS: &[&str] = &["database-role", "check", "runtime-flags"];

const NEEDS_PG: &str = "UDB_PG_DSN (or DATABASE_URL, or --dsn)";
const NEEDS_BROKER: &str = "UDB_AUTH_TOKEN (or UDB_BEARER_TOKEN) set to an authorized operator \
                            bearer, and UDB_GRPC_TARGET (or catalog.target in udb.yaml)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepOutcome {
    pub step: &'static str,
    pub status: StepStatus,
    pub detail: String,
    pub next_command: Option<String>,
    /// The credentials or settings `next_command` needs, and nothing else.
    pub next_command_needs: Option<String>,
    /// A command that shows what a person is asked to review.
    pub review_command: Option<String>,
}

impl StepOutcome {
    fn new(step: &'static str, status: StepStatus, detail: impl Into<String>) -> Self {
        Self {
            step,
            status,
            detail: detail.into(),
            next_command: None,
            next_command_needs: None,
            review_command: None,
        }
    }

    fn ok(step: &'static str, detail: impl Into<String>) -> Self {
        Self::new(step, StepStatus::Ok, detail)
    }

    fn done(step: &'static str, detail: impl Into<String>) -> Self {
        Self::new(step, StepStatus::Done, detail)
    }

    fn skipped(step: &'static str, detail: impl Into<String>) -> Self {
        Self::new(step, StepStatus::Skipped, detail)
    }

    fn failed(step: &'static str, detail: impl Into<String>) -> Self {
        Self::new(step, StepStatus::Failed, detail)
    }

    fn next(
        step: &'static str,
        detail: impl Into<String>,
        command: impl Into<String>,
        needs: Option<&str>,
    ) -> Self {
        let mut outcome = Self::new(step, StepStatus::Next, detail);
        outcome.next_command = Some(command.into());
        outcome.next_command_needs = needs.map(str::to_string);
        outcome
    }

    fn with_next(mut self, command: impl Into<String>, needs: Option<&str>) -> Self {
        self.next_command = Some(command.into());
        self.next_command_needs = needs.map(str::to_string);
        self
    }

    fn with_review(mut self, command: impl Into<String>) -> Self {
        self.review_command = Some(command.into());
        self
    }

    fn to_json(&self) -> Value {
        json!({
            "step": self.step,
            "status": self.status.label(),
            "detail": self.detail,
            "next_command": self.next_command,
            "next_command_needs": self.next_command_needs,
            "review_command": self.review_command,
        })
    }

    fn render(&self) -> String {
        let mut out = format!("[{}] {} {}", self.status.label(), self.step, self.detail);
        if let Some(command) = &self.review_command {
            out.push_str(&format!("\n  Review: {command}"));
        }
        if let Some(command) = &self.next_command {
            out.push_str(&format!("\n  Next: {command}"));
        }
        if let Some(needs) = &self.next_command_needs {
            out.push_str(&format!("\n  Needs: {needs}"));
        }
        out
    }
}

/// The step lines of one run, printed as they happen.
pub(crate) struct Steps {
    pub(crate) outcomes: Vec<StepOutcome>,
    quiet: bool,
    dry_run: bool,
}

impl Steps {
    fn new(quiet: bool, dry_run: bool) -> Self {
        Self {
            outcomes: Vec::new(),
            quiet,
            dry_run,
        }
    }

    /// Record a step; true when the run must stop here. A dry run goes on past
    /// `[next]` so it shows every pending change; nothing goes on past a
    /// failure.
    fn record(&mut self, outcome: StepOutcome) -> bool {
        if !self.quiet {
            eprintln!("{}", outcome.render());
        }
        let stop = match outcome.status {
            StepStatus::Failed => true,
            StepStatus::Next => !self.dry_run && !ADVISORY_STEPS.contains(&outcome.step),
            _ => false,
        };
        self.outcomes.push(outcome);
        stop
    }

    /// 0 all done or skipped; 3 stopped at a step that needs a person; 1 a step
    /// failed; 2 the inputs were incomplete.
    pub(crate) fn exit_code(&self) -> i32 {
        if let Some(failed) = self
            .outcomes
            .iter()
            .find(|outcome| outcome.status == StepStatus::Failed)
        {
            return if failed.step == "inputs" { 2 } else { 1 };
        }
        let waiting = self.outcomes.iter().any(|outcome| {
            outcome.status == StepStatus::Next && !ADVISORY_STEPS.contains(&outcome.step)
        });
        if waiting && !self.dry_run { 3 } else { 0 }
    }
}

/// Everything `drive` decides with, resolved before any step runs.
pub(crate) struct UpContext {
    pub(crate) options: UpOptions,
    pub(crate) project: String,
    pub(crate) tenant: String,
    /// `catalog.target` from udb.yaml; `None` leaves it to UDB_GRPC_TARGET.
    pub(crate) target: Option<String>,
    pub(crate) proto_root: String,
    pub(crate) production: bool,
    /// An operator bearer and a broker target are set (the reviewed
    /// transition runs through the broker).
    pub(crate) broker_ready: bool,
    /// A person can answer a prompt on this terminal.
    pub(crate) interactive: bool,
    /// Where reviewed-transition response files are kept.
    pub(crate) transitions_dir: PathBuf,
}

impl UpContext {
    /// `udb up` again with this run's addressing flags plus `extra`. The DSN
    /// is never repeated: it carries a password.
    fn up_command(&self, extra: &str) -> String {
        let mut command = "udb up".to_string();
        if !self.options.file.trim().is_empty() {
            command.push_str(&format!(" -f {}", self.options.file.trim()));
        }
        command.push_str(&format!(
            " --project {} --tenant {}",
            self.project, self.tenant
        ));
        if !self.options.proto.trim().is_empty() {
            command.push_str(&format!(" --proto {}", self.options.proto.trim()));
        }
        if self.options.allow_transfer {
            command.push_str(" --allow-transfer");
        }
        for id in &self.options.policy_removals {
            command.push_str(&format!(" --allow-policy-removal {id}"));
        }
        if self.options.allow_binding_removal {
            command.push_str(" --allow-binding-removal");
        }
        if self.options.overwrite_seed {
            command.push_str(" --overwrite-seed");
        }
        if self.options.accept_restore_only {
            command.push_str(&format!(" {}", super::upgrade_cli::ACCEPT_RESTORE_ONLY));
        }
        if !extra.is_empty() {
            command.push(' ');
            command.push_str(extra);
        }
        command
    }

    /// `--yes` when this run needs it to change anything.
    fn yes_flag(&self) -> &'static str {
        if self.production { "--yes" } else { "" }
    }

    /// True when a change must wait: UDB_ENV=production without --yes.
    fn needs_yes(&self) -> bool {
        self.production && !self.options.yes
    }

    fn transition(&self, action: TransitionAction) -> TransitionCommand {
        TransitionCommand::new(
            action,
            &self.project,
            Some(self.tenant.clone()),
            self.target.clone(),
        )
    }

    /// The manual `udb catalog transition status` command for this project
    /// (and run, when known).
    fn status_command(&self, run: Option<&str>) -> String {
        let flags = super::catalog_transition::connection_flags(
            &self.transition(TransitionAction::Status),
            &self.tenant,
        );
        match run {
            Some(run) => format!("udb catalog transition status {flags} --run-id {run}"),
            None => format!("udb catalog transition status {flags}"),
        }
    }
}

/// The first administrator as udb.yaml declares it.
type Admin = super::ops_cli::AdminSection;

/// What the database holds under the declared administrator's username.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AdminState {
    pub tenant_id: String,
    pub status: String,
    pub owner: bool,
    pub platform_admin: bool,
}

/// The declarations `drive` applies besides the manifest and tenant policies.
#[derive(Default)]
pub(super) struct Setup<'a> {
    pub(super) admin: Option<&'a Admin>,
    /// Rules of the platform domain (`*`).
    pub(super) platform_policies: &'a [AuthzPolicy],
}

/// What `udb up` reads and changes. `LiveBackend` is the real one.
pub(super) trait UpBackend: TransitionRunner {
    /// `(superuser, bypasses row-level security)` of the broker's role.
    async fn database_role(&mut self) -> Result<(bool, bool), String>;
    /// How many of the manifest's tables exist.
    async fn tables_present(&mut self, manifest: &CatalogManifest) -> Result<usize, String>;
    /// The startup migration, on an empty database.
    async fn migrate(&mut self) -> Result<(), String>;
    /// What applying `manifest` does to the broker on the recorded schema.
    async fn older_broker(
        &mut self,
        _manifest: &CatalogManifest,
    ) -> Result<Option<udb::migration::step_back::OlderBrokerImpact>, String> {
        Ok(None)
    }
    /// The user with this username, in any tenant.
    async fn admin_state(&mut self, username: &str) -> Result<Option<AdminState>, String>;
    /// Create the administrator, or complete one that exists.
    async fn create_admin(
        &mut self,
        tenant: &str,
        project: &str,
        admin: &Admin,
        exists: bool,
    ) -> Result<String, String>;
    /// Live-schema differences from `manifest`, one message each.
    async fn schema_drift(&mut self, manifest: &CatalogManifest) -> Result<Vec<String>, String>;
    /// The ACTIVE catalog as `(catalog_id, schema checksum)`.
    async fn active_catalog(&mut self, project: &str) -> Result<Option<(String, String)>, String>;
    /// Stage and activate the project's first catalog; returns its id.
    async fn bootstrap(&mut self, project: &str, manifest_json: &[u8]) -> Result<String, String>;
    /// Whether the ACTIVE catalog serves exactly what `manifest` declares.
    async fn active_serves(
        &mut self,
        project: &str,
        manifest: &CatalogManifest,
    ) -> Result<bool, String>;
    /// Stage and activate a catalog that changes no table; returns its id.
    async fn activate_unreviewed(
        &mut self,
        project: &str,
        active_id: &str,
        manifest: &CatalogManifest,
    ) -> Result<String, String>;
    async fn reconcile_policies(
        &mut self,
        tenant: &str,
        declared: Vec<AuthzPolicy>,
        apply: bool,
        removals: &[String],
    ) -> Result<udb::runtime::service::PolicyReconcileReport, String>;
}

/// One `udb catalog transition` command; what [`transition_step`] runs through.
pub(super) trait TransitionRunner {
    async fn transition(&mut self, command: TransitionCommand) -> Result<Value, String>;
}

/// The schema, catalog, administrator and policy steps. Stops at the first step
/// that must stop; the caller runs the remaining steps only when this returns
/// true.
#[allow(clippy::too_many_arguments)]
pub(super) async fn drive<B: UpBackend>(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    policies: &[AuthzPolicy],
    setup: &Setup<'_>,
    backend: &mut B,
    steps: &mut Steps,
    report: &mut serde_json::Map<String, Value>,
    approve_prompt: &mut dyn FnMut(&str, &Value) -> bool,
) -> bool {
    // Report-only. A role that cannot be read is not a reason to stop.
    if let Ok((superuser, bypass)) = backend.database_role().await
        && (superuser || bypass)
    {
        steps.record(StepOutcome::next(
            "database-role",
            format!(
                "the database role {}, so row-level security does not isolate tenants from the \
                 broker; connect as a plain owner role instead",
                if superuser {
                    "is a superuser"
                } else {
                    "has BYPASSRLS"
                }
            ),
            format!("udb db prepare-sql --proto {}", ctx.proto_root),
            None,
        ));
    }
    // Observe the catalog before judging the schema: differences the reviewed
    // transition applies are expected, the same differences under an
    // unchanged catalog are not.
    let mut drift = match backend.schema_drift(manifest).await {
        Ok(drift) => drift,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "schema",
                format!("could not compare the database with the protos because {err}"),
            ));
            return false;
        }
    };
    let active = match backend.active_catalog(&ctx.project).await {
        Ok(active) => active,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "catalog",
                format!("could not read the ACTIVE catalog because {err}"),
            ));
            return false;
        }
    };
    // An empty database is created here: no ACTIVE catalog and NONE of the
    // manifest's tables. A partly populated one is left for a person.
    let empty = if active.is_none() && !drift.is_empty() && !manifest.tables.is_empty() {
        match backend.tables_present(manifest).await {
            Ok(present) => present == 0,
            Err(err) => {
                steps.record(StepOutcome::failed(
                    "schema",
                    format!("could not list the existing tables because {err}"),
                ));
                return false;
            }
        }
    } else {
        false
    };
    if empty {
        let tables = manifest.tables.len();
        if ctx.options.dry_run || ctx.needs_yes() {
            let (why, extra) = if ctx.options.dry_run {
                ("(dry run)", ctx.yes_flag())
            } else {
                ("after --yes, which UDB_ENV=production needs", "--yes")
            };
            steps.record(StepOutcome::next(
                "schema",
                format!("the database is empty; would create {tables} table(s), the first catalog and the declared setup {why}"),
                ctx.up_command(extra),
                Some(NEEDS_PG),
            ));
            return false;
        }
        if let Err(err) = backend.migrate().await {
            steps.record(StepOutcome::failed(
                "schema",
                format!("creating the schema on the empty database failed because {err}"),
            ));
            return false;
        }
        drift = match backend.schema_drift(manifest).await {
            Ok(drift) => drift,
            Err(err) => {
                steps.record(StepOutcome::failed(
                    "schema",
                    format!("could not compare the database with the protos because {err}"),
                ));
                return false;
            }
        };
        if drift.is_empty() {
            steps.record(StepOutcome::done(
                "schema",
                format!("created {tables} table(s) on an empty database"),
            ));
        } else if steps.record(schema_step(ctx, manifest, &drift, false)) {
            return false;
        }
    } else {
        let differs = active
            .as_ref()
            .is_some_and(|(_, checksum)| checksum != &manifest.checksum_sha256);
        if steps.record(schema_step(ctx, manifest, &drift, differs)) {
            return false;
        }
    }
    let catalog = catalog_step(ctx, manifest, active, backend, approve_prompt).await;
    report.insert("catalog".into(), json!({ "detail": catalog.detail }));
    if steps.record(catalog) {
        return false;
    }
    if let Some(admin) = setup.admin {
        let outcome = admin_step(ctx, admin, backend).await;
        if steps.record(outcome) {
            return false;
        }
    }
    if !setup.platform_policies.is_empty() {
        let (outcome, platform_report) = policy_step(
            ctx,
            "platform-policies",
            "*",
            setup.platform_policies,
            backend,
        )
        .await;
        if let Some(platform_report) = platform_report {
            report.insert("platform_policies".into(), platform_report);
        }
        if steps.record(outcome) {
            return false;
        }
    }
    let (policy, policy_report) =
        policy_step(ctx, "policies", &ctx.tenant, policies, backend).await;
    if let Some(policy_report) = policy_report {
        report.insert("policies".into(), policy_report);
    }
    !steps.record(policy)
}

/// The declared first administrator: created when the username is free, left
/// alone when it is complete, refused when it belongs to another tenant.
async fn admin_step<B: UpBackend>(ctx: &UpContext, admin: &Admin, backend: &mut B) -> StepOutcome {
    let username = admin.username.trim().to_ascii_lowercase();
    let state = match backend.admin_state(&username).await {
        Ok(state) => state,
        Err(err) => {
            return StepOutcome::failed(
                "admin",
                format!("could not read the user '{username}' because {err}"),
            );
        }
    };
    let what = match &state {
        None => format!("create the administrator '{username}'"),
        Some(state) => {
            if !state.tenant_id.eq_ignore_ascii_case(&ctx.tenant) {
                return StepOutcome::failed(
                    "admin",
                    format!(
                        "refused: the username '{username}' belongs to tenant {}, not {}; \
                         declare another username",
                        state.tenant_id, ctx.tenant
                    ),
                );
            }
            if !matches!(state.status.as_str(), "ACTIVE" | "PENDING_VERIFICATION") {
                return StepOutcome::failed(
                    "admin",
                    format!(
                        "refused: the user '{username}' is {}, and udb up does not reactivate an \
                         account",
                        state.status
                    ),
                );
            }
            if state.status == "ACTIVE"
                && state.owner
                && (state.platform_admin || !admin.platform_admin)
            {
                return StepOutcome::skipped(
                    "admin",
                    format!("unchanged; '{username}' is the administrator"),
                );
            }
            format!("complete the administrator '{username}'")
        }
    };
    let what = if admin.platform_admin {
        format!("{what} with platform authority")
    } else {
        what
    };
    if ctx.options.dry_run || ctx.needs_yes() {
        let (why, extra) = if ctx.options.dry_run {
            ("(dry run)", ctx.yes_flag())
        } else {
            ("after --yes, which UDB_ENV=production needs", "--yes")
        };
        return StepOutcome::next(
            "admin",
            format!("would {what} {why}"),
            ctx.up_command(extra),
            Some(NEEDS_PG),
        );
    }
    match backend
        .create_admin(&ctx.tenant, &ctx.project, admin, state.is_some())
        .await
    {
        Ok(user_id) => StepOutcome::done("admin", format!("{what}: done ({user_id})")),
        Err(err) => StepOutcome::failed("admin", format!("could not {what} because {err}")),
    }
}

fn schema_step(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    drift: &[String],
    catalog_differs: bool,
) -> StepOutcome {
    if drift.is_empty() {
        return StepOutcome::ok(
            "schema",
            format!(
                "the database matches the protos ({} tables)",
                manifest.tables.len()
            ),
        );
    }
    if catalog_differs {
        return StepOutcome::ok(
            "schema",
            format!(
                "{} difference(s) from the database; the reviewed catalog transition applies them",
                drift.len()
            ),
        );
    }
    let detail = format!(
        "udb up stopped because the database differs from the protos in {} place(s) (first: {})",
        drift.len(),
        drift[0]
    );
    if ctx.production {
        // Production never migrates on its own: the operator plans the change
        // and points the broker's approval gate at the signed plan.
        StepOutcome::next(
            "schema",
            format!("{detail}; UDB_ENV=production never migrates automatically"),
            format!(
                "udb plan {} --prior <manifest exported from the release now running> \
                 --emit-approval-plan plan.json",
                ctx.proto_root
            ),
            Some("migration.require_approval_plan on the broker pointing at plan.json"),
        )
    } else {
        StepOutcome::next(
            "schema",
            format!("{detail}; let the broker migrate it, then run udb up again"),
            format!("UDB_MIGRATE_ENABLED=true udb serve {}", ctx.proto_root),
            Some(NEEDS_PG),
        )
    }
}

async fn catalog_step<B: UpBackend>(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    active: Option<(String, String)>,
    backend: &mut B,
    approve_prompt: &mut dyn FnMut(&str, &Value) -> bool,
) -> StepOutcome {
    let Some((active_id, active_checksum)) = active else {
        if ctx.options.dry_run {
            return StepOutcome::next(
                "catalog",
                format!(
                    "project '{}' has no ACTIVE catalog; would bootstrap one from the protos (dry run)",
                    ctx.project
                ),
                ctx.up_command(ctx.yes_flag()),
                Some(NEEDS_PG),
            );
        }
        if ctx.needs_yes() {
            return StepOutcome::next(
                "catalog",
                format!(
                    "the first catalog for project '{}' waits because UDB_ENV=production needs --yes for every change",
                    ctx.project
                ),
                ctx.up_command("--yes"),
                Some(NEEDS_PG),
            );
        }
        let manifest_json = match serde_json::to_vec(manifest) {
            Ok(bytes) => bytes,
            Err(err) => {
                return StepOutcome::failed(
                    "catalog",
                    format!("could not encode the manifest: {err}"),
                );
            }
        };
        return match backend.bootstrap(&ctx.project, &manifest_json).await {
            Ok(catalog_id) => StepOutcome::done(
                "catalog",
                format!(
                    "project '{}' now has an ACTIVE catalog ({catalog_id}, {} tables)",
                    ctx.project,
                    manifest.tables.len()
                ),
            ),
            Err(err) => StepOutcome::failed(
                "catalog",
                format!(
                    "bootstrapping project '{}' failed because {err}",
                    ctx.project
                ),
            ),
        };
    };
    if active_checksum == manifest.checksum_sha256 {
        return same_tables_step(ctx, manifest, &active_id, backend).await;
    }
    // Once the change is applied there is nothing left to accept.
    let applied = transition_dir(&ctx.transitions_dir, &ctx.project, &active_id, manifest)
        .join("applied.json");
    if !applied.exists() {
        let impact = match backend.older_broker(manifest).await {
            Ok(impact) => impact,
            Err(err) => return StepOutcome::failed("catalog", err),
        };
        if let Some(impact) = impact {
            let warning = impact.warning("this catalog transition");
            eprintln!("udb up: {warning}");
            if impact.needs_restore() && !ctx.options.accept_restore_only && !ctx.options.dry_run {
                let flag = super::upgrade_cli::ACCEPT_RESTORE_ONLY;
                return StepOutcome::next(
                    "catalog",
                    format!("nothing is applied: {warning} To go on, pass {flag}"),
                    ctx.up_command(format!("{flag} {}", ctx.yes_flag()).trim()),
                    Some(NEEDS_BROKER),
                );
            }
        }
    }
    transition_step(ctx, manifest, &active_id, backend, approve_prompt).await
}

/// The ACTIVE catalog and the protos describe the same tables. What is served can
/// still differ: a message in another package, a renamed field, a topic, a scope
/// or a privacy mark. That needs a new ACTIVE catalog but no reviewed transition.
async fn same_tables_step<B: UpBackend>(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    active_id: &str,
    backend: &mut B,
) -> StepOutcome {
    match backend.active_serves(&ctx.project, manifest).await {
        Ok(true) => {
            return StepOutcome::skipped(
                "catalog",
                format!("unchanged; the ACTIVE catalog ({active_id}) matches the protos"),
            );
        }
        Ok(false) => {}
        Err(err) => {
            return StepOutcome::failed(
                "catalog",
                format!("could not compare the ACTIVE catalog with the protos: {err}"),
            );
        }
    }
    const WHAT: &str = "the protos change what is served (names, topics, scopes or privacy \
                        marks) but no table";
    if ctx.options.dry_run {
        return StepOutcome::next(
            "catalog",
            format!("{WHAT}; would activate them as a new catalog (dry run)"),
            ctx.up_command(ctx.yes_flag()),
            Some(NEEDS_PG),
        );
    }
    if ctx.needs_yes() {
        return StepOutcome::next(
            "catalog",
            format!("{WHAT}; UDB_ENV=production needs --yes for every change"),
            ctx.up_command("--yes"),
            Some(NEEDS_PG),
        );
    }
    match backend
        .activate_unreviewed(&ctx.project, active_id, manifest)
        .await
    {
        Ok(catalog_id) => StepOutcome::done(
            "catalog",
            format!(
                "{WHAT}; catalog {catalog_id} is now ACTIVE for project '{}'",
                ctx.project
            ),
        ),
        Err(err) => StepOutcome::failed(
            "catalog",
            format!("{WHAT}, and activating them failed because {err}"),
        ),
    }
}

/// Where the response files of one transition (base catalog to manifest) are.
pub(super) fn transition_dir(
    root: &Path,
    project: &str,
    active_id: &str,
    manifest: &CatalogManifest,
) -> PathBuf {
    let target: String = manifest.checksum_sha256.chars().take(16).collect();
    let base: String = active_id.chars().take(8).collect();
    let project: String = project
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    root.join(format!("{project}-{base}-{target}"))
}

/// Advance a differing ACTIVE catalog through the reviewed transition: plan,
/// approve (only by `--approve <run-id>` or a person at the terminal), apply,
/// stage and activate. The plan's idempotency key is derived from the ACTIVE
/// catalog and the target, so a re-run replays the same broker run; each
/// finished step leaves a response file, and an existing file means the step
/// is done.
pub(super) async fn transition_step<B: TransitionRunner>(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    active_id: &str,
    backend: &mut B,
    approve_prompt: &mut dyn FnMut(&str, &Value) -> bool,
) -> StepOutcome {
    let differs = format!("the ACTIVE catalog ({active_id}) differs from the protos");
    if ctx.options.dry_run {
        return StepOutcome::next(
            "catalog",
            format!("{differs}; would plan a reviewed transition (dry run)"),
            ctx.up_command(ctx.yes_flag()),
            Some(NEEDS_BROKER),
        );
    }
    if !ctx.broker_ready {
        return StepOutcome::next(
            "catalog",
            format!(
                "{differs}; the reviewed transition waits because it runs through the broker and \
                 no operator bearer or broker target is set. If a startup migration already \
                 applied these changes, record them with `udb catalog stage` and `udb catalog \
                 activate` instead"
            ),
            ctx.up_command(ctx.yes_flag()),
            Some(NEEDS_BROKER),
        )
        .with_review(ctx.status_command(None));
    }
    if ctx.needs_yes() {
        return StepOutcome::next(
            "catalog",
            format!(
                "{differs}; planning the transition waits because UDB_ENV=production needs --yes"
            ),
            ctx.up_command("--yes"),
            Some(NEEDS_BROKER),
        );
    }

    let dir = transition_dir(&ctx.transitions_dir, &ctx.project, active_id, manifest);
    if let Err(err) = fs::create_dir_all(&dir) {
        return StepOutcome::failed(
            "catalog",
            format!("could not create {}: {err}", dir.display()),
        );
    }
    let path = |name: &str| dir.join(name).display().to_string();
    let failed = |action: &str, err: String, run: Option<&str>| {
        StepOutcome::failed(
            "catalog",
            format!("the reviewed transition {action} failed because {err}"),
        )
        .with_next(ctx.status_command(run), Some(NEEDS_BROKER))
    };

    // The exact candidate the broker plans, stages and activates.
    let manifest_path = path("manifest.json");
    if !Path::new(&manifest_path).exists() {
        let value = match serde_json::to_value(manifest) {
            Ok(value) => value,
            Err(err) => return failed("plan", err.to_string(), None),
        };
        if let Err(err) = super::catalog_transition::write_new_json(&manifest_path, &value) {
            return failed("plan", err, None);
        }
    }

    let plan_path = path("plan.json");
    let plan = if Path::new(&plan_path).exists() {
        match super::catalog_transition::read_json(&plan_path) {
            Ok(plan) => plan,
            Err(err) => return failed("plan", err, None),
        }
    } else {
        // The broker's own record of the ACTIVE catalog supplies the outer
        // integrity the plan is bound to.
        let status = match backend
            .transition(ctx.transition(TransitionAction::Status))
            .await
        {
            Ok(status) => status,
            Err(err) => return failed("status", err, None),
        };
        if status["catalog_id"].as_str() != Some(active_id) {
            return StepOutcome::failed(
                "catalog",
                format!(
                    "the broker reports ACTIVE catalog {} but the database has {active_id}; \
                     the broker target and the DSN address different deployments",
                    status["catalog_id"].as_str().unwrap_or("(none)")
                ),
            )
            .with_next(ctx.status_command(None), Some(NEEDS_BROKER));
        }
        let mut command = ctx.transition(TransitionAction::Plan);
        command.manifest = Some(manifest_path.clone());
        command.expected_active_catalog_id = Some(active_id.to_string());
        let Some(integrity) = status["manifest_integrity_sha256"].as_str() else {
            return failed(
                "status",
                "the broker returned no ACTIVE manifest integrity".to_string(),
                None,
            );
        };
        command.expected_active_manifest_integrity_sha256 = Some(integrity.to_string());
        command.out = Some(plan_path.clone());
        command.idempotency_key = Some(format!(
            "up-plan:{}:{active_id}:{}",
            ctx.project, manifest.checksum_sha256
        ));
        match backend.transition(command).await {
            Ok(plan) => plan,
            Err(err) => return failed("plan", err, None),
        }
    };
    let Some(run) = plan["run_id"].as_str().map(str::to_string) else {
        return failed("plan", format!("{plan_path} has no run_id"), None);
    };
    let list = |field: &str| -> Vec<String> {
        plan[field]
            .as_array()
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let operations = list("operations");
    let blocked = list("blocked");
    if !blocked.is_empty() {
        return StepOutcome::failed(
            "catalog",
            format!(
                "the reviewed transition {run} is refused because {} operation(s) are blocked (first: {})",
                blocked.len(),
                blocked[0]
            ),
        )
        .with_next(ctx.status_command(Some(run.as_str())), Some(NEEDS_BROKER));
    }

    let approval_path = path("approval.json");
    if !Path::new(&approval_path).exists() {
        let approve = ctx.options.approve.trim();
        let approved_here = approve == run
            || (ctx.interactive && approve.is_empty() && approve_prompt(&run, &plan));
        if !approved_here {
            let mismatch = if approve.is_empty() {
                String::new()
            } else {
                format!(" (--approve {approve} does not name it)")
            };
            return StepOutcome::next(
                "catalog",
                format!(
                    "{differs}; reviewed transition {run} waits for approval{mismatch}: {} operation(s), \
                     {} marked for review. --yes never approves it",
                    operations.len(),
                    list("requires_review").len()
                ),
                ctx.up_command(format!("--approve {run} {}", ctx.yes_flag()).trim()),
                Some(NEEDS_BROKER),
            )
            .with_review(ctx.status_command(Some(run.as_str())));
        }
        let mut command = ctx.transition(TransitionAction::Approve);
        command.plan = Some(plan_path.clone());
        command.out = Some(approval_path.clone());
        command.idempotency_key = Some(format!("up-approve:{run}"));
        if let Err(err) = backend.transition(command).await {
            return failed("approve", err, Some(run.as_str()));
        }
    }

    let applied_path = path("applied.json");
    if !Path::new(&applied_path).exists() {
        let mut command = ctx.transition(TransitionAction::Apply);
        command.approval = Some(approval_path.clone());
        command.idempotency_key = Some(format!("up-apply:{run}"));
        match backend.transition(command).await {
            Ok(value) => {
                if let Err(err) = super::catalog_transition::write_new_json(&applied_path, &value) {
                    return failed("apply", err, Some(run.as_str()));
                }
            }
            Err(err) => return failed("apply", err, Some(run.as_str())),
        }
    }

    let staged_path = path("staged.json");
    let staged = if Path::new(&staged_path).exists() {
        super::catalog_transition::read_json(&staged_path)
    } else {
        let mut command = ctx.transition(TransitionAction::Stage);
        command.manifest = Some(manifest_path.clone());
        command.run_id = Some(run.clone());
        command.idempotency_key = Some(format!("up-stage:{run}"));
        command.reason = format!("udb up: reviewed transition {run}");
        backend.transition(command).await.and_then(|value| {
            super::catalog_transition::write_new_json(&staged_path, &value).map(|()| value)
        })
    };
    let staged_id = match staged {
        Ok(staged) => match staged["catalog_id"].as_str() {
            Some(id) => id.to_string(),
            None => {
                return failed(
                    "stage",
                    format!("{staged_path} has no catalog_id"),
                    Some(run.as_str()),
                );
            }
        },
        Err(err) => return failed("stage", err, Some(run.as_str())),
    };

    let activated_path = path("activated.json");
    if !Path::new(&activated_path).exists() {
        let mut command = ctx.transition(TransitionAction::Activate);
        command.catalog_id = Some(staged_id.clone());
        command.run_id = Some(run.clone());
        command.idempotency_key = Some(format!("up-activate:{run}"));
        command.reason = format!("udb up: reviewed transition {run}");
        match backend.transition(command).await {
            Ok(value) => {
                if let Err(err) = super::catalog_transition::write_new_json(&activated_path, &value)
                {
                    return failed("activate", err, Some(run.as_str()));
                }
            }
            Err(err) => return failed("activate", err, Some(run.as_str())),
        }
    }
    StepOutcome::done(
        "catalog",
        format!(
            "the ACTIVE catalog is now {staged_id} (reviewed transition {run}, {} operation(s))",
            operations.len()
        ),
    )
}

/// Compare the declared policies with the live rows, then apply when there is
/// a difference and this run may change things.
async fn policy_step<B: UpBackend>(
    ctx: &UpContext,
    step: &'static str,
    tenant: &str,
    policies: &[AuthzPolicy],
    backend: &mut B,
) -> (StepOutcome, Option<Value>) {
    if policies.is_empty() {
        return (
            StepOutcome::skipped(step, "none declared in udb.yaml"),
            None,
        );
    }
    let diff = match backend
        .reconcile_policies(tenant, policies.to_vec(), false, &[])
        .await
    {
        Ok(diff) => diff,
        Err(err) => {
            return (
                StepOutcome::failed(
                    step,
                    format!("comparing the declared policies failed because {err}"),
                ),
                None,
            );
        }
    };
    let to_json = |report: &udb::runtime::service::PolicyReconcileReport| {
        serde_json::to_value(report).unwrap_or_default()
    };
    let changes = diff.added.len() + diff.removed.len() + diff.duplicates.len();
    if changes == 0 {
        return (
            StepOutcome::skipped(
                step,
                format!(
                    "unchanged ({} declared rule(s) already active)",
                    diff.unchanged
                ),
            ),
            Some(to_json(&diff)),
        );
    }
    let summary = format!(
        "add {}, soft-delete {} active rule(s) the file no longer declares, retire {} duplicate(s)",
        diff.added.len(),
        diff.removed.len(),
        diff.duplicates.len()
    );
    // A stale file must not remove a service's access. Each rule is named.
    let unnamed = diff.undeclared_removals(&ctx.options.policy_removals);
    if !unnamed.is_empty() && !ctx.options.dry_run {
        let named: Vec<String> = diff
            .removed
            .iter()
            .map(|rule| format!("--allow-policy-removal {}", rule.id))
            .filter(|flag| !ctx.up_command("").contains(flag.as_str()))
            .collect();
        return (
            StepOutcome::next(
                step,
                format!(
                    "udb up stopped before changing policies: it would {summary}. Check that the \
                     policy file is current. Rules not named for removal:\n  {}",
                    unnamed.join("\n  ")
                ),
                ctx.up_command(&named.join(" ")),
                Some(NEEDS_PG),
            ),
            Some(to_json(&diff)),
        );
    }
    if ctx.options.dry_run {
        return (
            StepOutcome::next(
                step,
                format!("would {summary} (dry run)"),
                ctx.up_command(ctx.yes_flag()),
                Some(NEEDS_PG),
            ),
            Some(to_json(&diff)),
        );
    }
    if ctx.needs_yes() {
        return (
            StepOutcome::next(
                step,
                format!(
                    "policy apply waits because UDB_ENV=production needs --yes; it would {summary}"
                ),
                ctx.up_command("--yes"),
                Some(NEEDS_PG),
            ),
            Some(to_json(&diff)),
        );
    }
    match backend
        .reconcile_policies(
            tenant,
            policies.to_vec(),
            true,
            &ctx.options.policy_removals,
        )
        .await
    {
        Ok(applied) => (
            StepOutcome::done(
                step,
                format!(
                    "added {}, soft-deleted {}, retired {} duplicate(s)",
                    applied.added.len(),
                    applied.removed.len(),
                    applied.duplicates.len()
                ),
            ),
            Some(to_json(&applied)),
        ),
        Err(err) => (
            StepOutcome::failed(
                step,
                format!("applying the declared policies failed because {err}"),
            ),
            Some(to_json(&diff)),
        ),
    }
}

/// How many policy gaps `udb up` prints.
const COVERAGE_LINES: usize = 20;

/// The project check `udb check` runs: catalog lint plus, when policies are
/// declared, entity coverage. Report-only.
fn check_step(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    policies: &[AuthzPolicy],
    policies_path: Option<&str>,
    service_roles: &[String],
) -> StepOutcome {
    let lint = lint_catalog(manifest);
    let uncovered = if policies.is_empty() {
        Vec::new()
    } else {
        super::policy_coverage(
            policies,
            manifest,
            &resolve_existing_project_path(&ctx.proto_root),
            service_roles,
        )
    };
    // Warnings: a table or topic may be left closed on purpose.
    if lint.passed {
        return StepOutcome::ok(
            "check",
            format!(
                "catalog lint passed ({} warning(s)){}",
                lint.warning_count,
                if policies.is_empty() {
                    "; no policies declared, coverage not checked".to_string()
                } else if uncovered.is_empty() {
                    "; every entity and event topic has a policy".to_string()
                } else {
                    let mut lines: Vec<String> = uncovered
                        .iter()
                        .take(COVERAGE_LINES)
                        .map(|finding| format!("\n  {}", finding.message))
                        .collect();
                    if uncovered.len() > COVERAGE_LINES {
                        lines.push(format!(
                            "\n  and {} more (`udb check` lists all)",
                            uncovered.len() - COVERAGE_LINES
                        ));
                    }
                    format!("; {} policy gap(s):{}", uncovered.len(), lines.concat())
                }
            ),
        );
    }
    let command = match policies_path {
        Some(path) => format!("udb check {} --policies {path}", ctx.proto_root),
        None => format!("udb check {}", ctx.proto_root),
    };
    StepOutcome::next(
        "check",
        format!(
            "the project check found {} catalog error(s) and {} policy gap(s)",
            lint.error_count,
            uncovered.len()
        ),
        command,
        None,
    )
}

/// Whether `.env` here has what its profile needs. Report-only.
fn runtime_flags_step() -> StepOutcome {
    match super::env_fill::check_missing(Path::new(".env"), Path::new(".udb/keys")) {
        Ok(None) => StepOutcome::skipped(
            "runtime-flags",
            "no .env here; check the broker's own env file with `udb env fill --check --file <path>`",
        ),
        Ok(Some((profile, missing))) if missing.is_empty() => StepOutcome::ok(
            "runtime-flags",
            format!(".env is complete for the {profile} profile"),
        ),
        Ok(Some((profile, missing))) => StepOutcome::next(
            "runtime-flags",
            format!(
                ".env lacks {} value(s) the {profile} profile needs: {}",
                missing.len(),
                missing.join(", ")
            ),
            "udb env fill --file .env",
            None,
        ),
        Err(err) => StepOutcome::next(
            "runtime-flags",
            format!("could not check .env because {err}"),
            "udb env fill --check --file .env",
            None,
        ),
    }
}

/// Stage and activate a catalog whose tables are the ACTIVE one's; returns its id.
pub(super) async fn activate_same_tables(
    runtime: &DataBrokerRuntime,
    project: &str,
    active_id: &str,
    manifest: &CatalogManifest,
) -> Result<String, String> {
    const REASON: &str = "udb up: same tables, changed names or marks";
    let manifest_json = serde_json::to_vec(manifest).map_err(|err| err.to_string())?;
    // The base is part of the key: going back to earlier protos is a new
    // stage, not a replay of the catalog that was ACTIVE then.
    let key = format!("udb-up:{active_id}:{}", manifest.serving_contract_sha256());
    let (catalog_id, _, _) = runtime
        .stage_project_catalog_with_idempotency_key(
            project,
            &manifest_json,
            REASON,
            "udb-up",
            Some(&key),
        )
        .await
        .map_err(|err| err.message().to_string())?;
    runtime
        .activate_project_catalog(project, &catalog_id, REASON, "udb-up")
        .await
        .map_err(|err| err.message().to_string())?;
    Ok(catalog_id)
}

/// The real backend: the catalog store and the policy rows over `dsn`, the
/// reviewed transition over the broker.
struct LiveBackend {
    runtime: DataBrokerRuntime,
    dsn: String,
    schemas: Vec<udb::ProtoSchema>,
}

impl LiveBackend {
    fn pool(&self) -> Result<sqlx::PgPool, String> {
        self.runtime
            .pg_pool_clone()
            .ok_or_else(|| "PostgreSQL is not reachable".to_string())
    }
}

/// The id of UDB's seeded `organization_owner` role, and of `platform_admin`.
const OWNER_ROLE_ID: &str = "00000000-0000-0000-0000-0000000a0001";
const PLATFORM_ROLE_ID: &str = "00000000-0000-0000-0000-0000000a0010";

impl UpBackend for LiveBackend {
    async fn database_role(&mut self) -> Result<(bool, bool), String> {
        sqlx::query_as(
            "SELECT rolsuper, rolbypassrls FROM pg_catalog.pg_roles WHERE rolname = current_user",
        )
        .fetch_one(&self.pool()?)
        .await
        .map_err(|err| err.to_string())
    }

    async fn tables_present(&mut self, manifest: &CatalogManifest) -> Result<usize, String> {
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let relations: Vec<String> = manifest
            .tables
            .iter()
            .map(|table| format!("{}.{}", quoted(&table.schema), quoted(&table.table)))
            .collect();
        let present: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM unnest($1::text[]) AS t(name) WHERE to_regclass(t.name) IS NOT NULL",
        )
        .bind(relations)
        .fetch_one(&self.pool()?)
        .await
        .map_err(|err| err.to_string())?;
        Ok(usize::try_from(present).unwrap_or(0))
    }

    async fn older_broker(
        &mut self,
        manifest: &CatalogManifest,
    ) -> Result<Option<udb::migration::step_back::OlderBrokerImpact>, String> {
        super::upgrade_cli::older_broker_impact(&self.runtime, manifest).await
    }

    async fn migrate(&mut self) -> Result<(), String> {
        let manifest =
            CatalogManifest::from_schemas(&self.schemas).map_err(|err| err.to_string())?;
        run_startup_lifecycle(&self.runtime, &manifest, &self.schemas, false, false)
            .await
            .map(|_| ())
    }

    async fn admin_state(&mut self, username: &str) -> Result<Option<AdminState>, String> {
        let pool = udb::runtime::system_scope::identity_offline(self.pool()?).await?;
        let user: Option<(String, String, String)> = sqlx::query_as(
            "SELECT user_id::text, COALESCE(tenant_id::text, ''), status::text \
             FROM udb_authn.users WHERE username = $1 \
             ORDER BY (deleted_at IS NOT NULL) LIMIT 1",
        )
        .bind(username)
        .fetch_optional(&pool)
        .await
        .map_err(|err| err.to_string())?;
        let Some((user_id, tenant_id, status)) = user else {
            return Ok(None);
        };
        let roles: Vec<String> = sqlx::query_scalar(
            "SELECT role_id::text FROM udb_authz.user_roles WHERE user_id = $1::uuid",
        )
        .bind(&user_id)
        .fetch_all(&pool)
        .await
        .map_err(|err| err.to_string())?;
        Ok(Some(AdminState {
            tenant_id,
            status,
            owner: roles.iter().any(|role| role == OWNER_ROLE_ID),
            platform_admin: roles.iter().any(|role| role == PLATFORM_ROLE_ID),
        }))
    }

    async fn create_admin(
        &mut self,
        tenant: &str,
        project: &str,
        admin: &Admin,
        exists: bool,
    ) -> Result<String, String> {
        if !admin.tenant_code.trim().is_empty() {
            ensure_tenant(&self.pool()?, tenant, admin.tenant_code.trim()).await?;
        }
        // The password is only used for a new account, and a generated one must
        // not be created for an account that already has another.
        let password = if exists {
            String::new()
        } else {
            admin.password_ref.resolve(Path::new("."))?.expose()
        };
        let (username, email) = (admin.username.trim(), admin.email.trim());
        let created = if admin.platform_admin {
            udb::runtime::service::bootstrap_platform_admin_user(
                &self.dsn, username, email, &password, tenant, project,
            )
            .await?
        } else {
            udb::runtime::service::bootstrap_admin_user(
                &self.dsn, username, email, &password, tenant, project,
            )
            .await?
        };
        Ok(created.user_id)
    }

    async fn schema_drift(&mut self, manifest: &CatalogManifest) -> Result<Vec<String>, String> {
        let mut drift = self
            .runtime
            .verify_postgres_manifest_drift(manifest)
            .await
            .map_err(|err| err.message().to_string())?;
        drift.extend(
            self.runtime
                .verify_postgres_check_rules(manifest)
                .await
                .map_err(|err| err.message().to_string())?
                .into_iter()
                .filter(|finding| finding.kind == "check_mismatch"),
        );
        Ok(drift.into_iter().map(|finding| finding.message).collect())
    }

    async fn active_catalog(&mut self, project: &str) -> Result<Option<(String, String)>, String> {
        // A database that was never migrated has no catalog store to ask.
        let system = udb::runtime::system::SystemCatalogConfig::default();
        let store: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!(
                "\"{}\".\"{}\"",
                system.cdc.system_schema, system.catalog_versions_table
            ))
            .fetch_one(&self.pool()?)
            .await
            .map_err(|err| err.to_string())?;
        if !store {
            return Ok(None);
        }
        self.runtime
            .active_project_catalog_schema_checksum(project)
            .await
            .map_err(|err| err.message().to_string())
    }

    async fn bootstrap(&mut self, project: &str, manifest_json: &[u8]) -> Result<String, String> {
        self.runtime
            .bootstrap_project_catalog(project, manifest_json, "udb up: first catalog", "udb-up")
            .await
            .map_err(|err| err.message().to_string())
    }

    async fn active_serves(
        &mut self,
        project: &str,
        manifest: &CatalogManifest,
    ) -> Result<bool, String> {
        self.runtime
            .active_project_catalog_serves(project, manifest)
            .await
            .map_err(|err| err.message().to_string())
    }

    async fn activate_unreviewed(
        &mut self,
        project: &str,
        active_id: &str,
        manifest: &CatalogManifest,
    ) -> Result<String, String> {
        activate_same_tables(&self.runtime, project, active_id, manifest).await
    }

    async fn reconcile_policies(
        &mut self,
        tenant: &str,
        declared: Vec<AuthzPolicy>,
        apply: bool,
        removals: &[String],
    ) -> Result<udb::runtime::service::PolicyReconcileReport, String> {
        if !apply {
            let preview = udb::runtime::service::preview_authz_policies_offline(
                &self.dsn,
                tenant,
                declared.clone(),
                false,
                false,
            )
            .await?;
            if let Some(warning) = preview.warning {
                eprintln!("warning[default_allow] {warning}");
            }
        }
        udb::runtime::service::reconcile_authz_policies_offline_with(
            &self.dsn,
            tenant,
            declared,
            udb::runtime::service::PolicyReconcileOptions {
                apply,
                additive: false,
                allowed_removals: removals.to_vec(),
            },
            "udb-up",
        )
        .await
    }
}

/// The transition through the serving broker.
pub(super) struct BrokerTransitions;

impl TransitionRunner for BrokerTransitions {
    async fn transition(&mut self, command: TransitionCommand) -> Result<Value, String> {
        super::catalog_transition::run_async(command).await
    }
}

impl TransitionRunner for LiveBackend {
    async fn transition(&mut self, command: TransitionCommand) -> Result<Value, String> {
        BrokerTransitions.transition(command).await
    }
}

/// The declared tenant under its declared code. An existing tenant with another
/// code, or the code on another tenant, is refused rather than renamed.
async fn ensure_tenant(pool: &sqlx::PgPool, tenant: &str, code: &str) -> Result<(), String> {
    let text = |err: sqlx::Error| format!("tenant '{code}': {err}");
    let mut tx = pool.begin().await.map_err(text)?;
    // Transaction-local: an owner role reads and writes this forced table only
    // with a tenant context.
    sqlx::query(
        "SELECT set_config('app.platform_admin', 'true', true), \
                set_config('app.current_tenant_id', $1, true)",
    )
    .bind(tenant)
    .execute(&mut *tx)
    .await
    .map_err(text)?;
    let existing: Option<String> =
        sqlx::query_scalar("SELECT code::text FROM udb_tenant.tenants WHERE tenant_id = $1::uuid")
            .bind(tenant)
            .fetch_optional(&mut *tx)
            .await
            .map_err(text)?;
    match existing {
        Some(existing) if existing == code => return Ok(()),
        Some(existing) => {
            return Err(format!(
                "tenant {tenant} already has the code '{existing}', not '{code}'"
            ));
        }
        None => {}
    }
    let inserted = sqlx::query(
        "INSERT INTO udb_tenant.tenants \
           (tenant_id, code, name, type, status, config, branding, audit_info) \
         VALUES ($1::uuid, $2, $2, 'ORGANIZATION', 'ACTIVE', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb) \
         ON CONFLICT (code) DO NOTHING",
    )
    .bind(tenant)
    .bind(code)
    .execute(&mut *tx)
    .await
    .map_err(text)?
    .rows_affected();
    if inserted == 0 {
        return Err(format!(
            "the tenant code '{code}' belongs to another tenant"
        ));
    }
    tx.commit().await.map_err(text)
}

/// Whether something answers at the broker address.
pub(super) async fn broker_reachable(target: &str) -> bool {
    super::broker_connect::connect_with_timeout(target, std::time::Duration::from_secs(5))
        .await
        .is_ok()
}

/// `[next]`: the step needs a serving broker and there is none yet.
fn broker_missing(ctx: &UpContext, step: &'static str, target: &str) -> StepOutcome {
    StepOutcome::next(
        step,
        format!("waits because no broker answers at {target}; start it, then run udb up again"),
        format!("udb serve {}", ctx.proto_root),
        Some("the broker running (UDB_AUTH_TARGET / UDB_GRPC_TARGET), then: udb up"),
    )
}

/// Sign in as the declared operator and return the access token.
pub(super) async fn sign_in(
    operator: &super::ops_cli::OperatorSection,
    tenant: &str,
    project: &str,
) -> Result<String, String> {
    use udb::proto::udb::core::authn::services::v1 as authn_pb;
    use udb::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;

    if operator.password_ref.pending(Path::new(".")) {
        return Err("its password file does not exist yet".to_string());
    }
    let password = operator.password_ref.resolve(Path::new("."))?.expose();
    let target = super::broker_connect::auth_target();
    let mut client = super::broker_connect::connect(&target)
        .await
        .map(AuthnServiceClient::new)
        .map_err(|err| format!("authn service: {err}"))?;
    let mut request = tonic::Request::new(authn_pb::LoginRequest {
        username: operator.username.trim().to_string(),
        password,
        tenant_hint: tenant.to_string(),
        project_hint: project.to_string(),
        device_name: "udb-up".to_string(),
        ..Default::default()
    });
    super::authz_cli::attach_correlation_id(&mut request);
    if let Ok(value) = tenant.parse() {
        request.metadata_mut().insert("x-tenant-id", value);
    }
    let response = client
        .login(request)
        .await
        .map_err(|status| format!("login refused: {} ({:?})", status.message(), status.code()))?
        .into_inner();
    if response.access_token.is_empty() {
        return Err("the broker returned no access token (a second factor?)".to_string());
    }
    Ok(response.access_token)
}

/// Whether an identity report changed anything (or, on a dry run, would).
fn identities_changed(report: &Value) -> bool {
    let actions = |value: &Value| -> Vec<String> {
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                entry["action"]
                    .as_str()
                    .or_else(|| entry["step"]["action"].as_str())
                    .map(str::to_string)
            })
            .collect()
    };
    report["plan"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|entry| {
            entry["account_action"] != "unchanged"
                || actions(&entry["steps"])
                    .iter()
                    .chain(&actions(&entry["api_keys"]))
                    .any(|action| action != "unchanged")
                || actions(&entry["roles"])
                    .iter()
                    .chain(&actions(&entry["cert_bindings"]))
                    .any(|action| matches!(action.as_str(), "add" | "remove" | "reissue"))
        })
}

/// The declared Vault transit keys: a missing one is created, one with another
/// algorithm is refused, and none is ever rotated. Returns `(missing, total)`.
async fn transit_keys(
    declared: &[super::ops_cli::DeclaredTransitKey],
    tenant: &str,
    project: &str,
    create: bool,
) -> Result<(Vec<String>, usize), String> {
    use udb::proto::udb::core::vault::services::v1 as vault_pb;
    use udb::proto::udb::core::vault::services::v1::vault_service_client::VaultServiceClient;

    let mut client = super::broker_connect::connect(&super::broker_connect::auth_target())
        .await
        .map(VaultServiceClient::new)
        .map_err(|err| format!("vault service: {err}"))?;
    let scoped = |mut request: tonic::metadata::MetadataMap| {
        for (key, value) in [("x-tenant-id", tenant), ("x-udb-project-id", project)] {
            if let Ok(value) = value.parse() {
                request.insert(key, value);
            }
        }
        request
    };
    // Every key is read before any is created, so a refusal changes nothing.
    let mut missing = Vec::new();
    for key in declared {
        let name = key.name.trim();
        if name.is_empty() {
            return Err("every transit key needs a name".to_string());
        }
        let mut request = super::authz_cli::with_metadata(vault_pb::GetTransitKeyRequest {
            tenant_id: tenant.to_string(),
            key_name: name.to_string(),
        });
        let metadata = scoped(request.metadata().clone());
        *request.metadata_mut() = metadata;
        let found = client
            .get_transit_key(request)
            .await
            .map_err(|err| format!("read transit key {name}: {}", err.message()))?
            .into_inner();
        if !found.exists {
            missing.push(key);
        } else if !key.algorithm.trim().is_empty()
            && !found.algorithm.eq_ignore_ascii_case(key.algorithm.trim())
        {
            return Err(format!(
                "transit key {name} exists with algorithm {}, not {}; declare a new key name",
                found.algorithm,
                key.algorithm.trim()
            ));
        }
    }
    if create {
        for key in &missing {
            let name = key.name.trim();
            let mut request = super::authz_cli::with_metadata(vault_pb::CreateTransitKeyRequest {
                tenant_id: tenant.to_string(),
                key_name: name.to_string(),
                algorithm: key.algorithm.trim().to_string(),
            });
            let metadata = scoped(request.metadata().clone());
            *request.metadata_mut() = metadata;
            client
                .create_transit_key(request)
                .await
                .map_err(|err| format!("create transit key {name}: {}", err.message()))?;
        }
    }
    Ok((
        missing
            .iter()
            .map(|key| key.name.trim().to_string())
            .collect(),
        declared.len(),
    ))
}

pub(super) fn env_set(name: &str) -> bool {
    env::var(name).is_ok_and(|value| !value.trim().is_empty())
}

/// Print the report and return the exit code.
fn finish(steps: &Steps, mut report: serde_json::Map<String, Value>) -> i32 {
    report.insert(
        "steps".into(),
        Value::Array(steps.outcomes.iter().map(StepOutcome::to_json).collect()),
    );
    output_json(&Value::Object(report), "udb up report");
    steps.exit_code()
}

/// `udb up`. Exit codes: 0 every step done or skipped, 3 stopped at a step that
/// needs a person, 1 a step failed, 2 the inputs were incomplete.
pub(crate) async fn run(options: UpOptions) -> i32 {
    let mut steps = Steps::new(options.json, options.dry_run);
    let mut report = serde_json::Map::new();
    report.insert("dry_run".into(), Value::Bool(options.dry_run));

    // 0 inputs: flags, then udb.yaml, then the environment.
    let (file, declared) = match super::ops_cli::load_project_file(&options.file) {
        Ok(loaded) => loaded,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "inputs",
                format!("udb up refused because the declaration file could not be read: {err}"),
            ));
            return finish(&steps, report);
        }
    };
    let project = super::ops_cli::pick(&options.project, &declared.project, "UDB_PROJECT_ID");
    let tenant = super::ops_cli::pick(&options.tenant, &declared.tenant, "UDB_TENANT_ID");
    let first_set = |values: [String; 4]| {
        values
            .into_iter()
            .map(|value| value.trim().to_string())
            .find(|value| !value.is_empty())
    };
    let dsn = first_set([
        options.dsn.clone(),
        env::var("UDB_PG_DSN").unwrap_or_default(),
        env::var("DATABASE_URL").unwrap_or_default(),
        String::new(),
    ])
    .unwrap_or_default();
    // A proto_root in udb.yaml is relative to the file, like its other paths.
    let proto_root = first_set([
        options.proto.clone(),
        (!declared.proto_root.trim().is_empty())
            .then(|| super::ops_cli::relative_to(&file, declared.proto_root.trim()))
            .unwrap_or_default(),
        env::var("UDB_PROTO_ROOT").unwrap_or_default(),
        env::var("UDB_PROTO_DIR").unwrap_or_default(),
    ])
    .unwrap_or_else(|| "proto".to_string());
    let namespace = super::ops_cli::pick("", &declared.proto_namespace, "UDB_PROTO_NAMESPACE");
    report.insert("project_id".into(), Value::String(project.clone()));
    report.insert("tenant_id".into(), Value::String(tenant.clone()));

    let mut missing = Vec::new();
    let mut needs = Vec::new();
    if project.is_empty() {
        missing.push("project");
        needs.push("`project:` in udb.yaml, --project, or UDB_PROJECT_ID");
    }
    if tenant.is_empty() {
        missing.push("tenant");
        needs.push("`tenant:` in udb.yaml, --tenant, or UDB_TENANT_ID (the canonical tenant UUID)");
    }
    if dsn.is_empty() {
        missing.push("PostgreSQL DSN");
        needs.push("UDB_PG_DSN (or DATABASE_URL), or --dsn <postgres-dsn>");
    }
    let production = env::var("UDB_ENV").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "production" | "prod"
        )
    });
    let ctx = UpContext {
        project: if project.is_empty() {
            "<project-id>".to_string()
        } else {
            project.clone()
        },
        tenant: if tenant.is_empty() {
            "<tenant-uuid>".to_string()
        } else {
            tenant.clone()
        },
        target: Some(declared.catalog.target.trim().to_string()).filter(|value| !value.is_empty()),
        proto_root: proto_root.clone(),
        production,
        broker_ready: (env_set("UDB_AUTH_TOKEN") || env_set("UDB_BEARER_TOKEN"))
            && (!declared.catalog.target.trim().is_empty()
                || env_set("UDB_GRPC_TARGET")
                || env_set("UDB_GRPC_ADDR")),
        interactive: !production
            && !options.json
            && std::io::stdin().is_terminal()
            && std::io::stderr().is_terminal(),
        transitions_dir: PathBuf::from(".udb").join("transitions"),
        options,
    };
    if !missing.is_empty() {
        steps.record(
            StepOutcome::failed(
                "inputs",
                format!(
                    "udb up refused because the {} {} not set",
                    missing.join(" and the "),
                    if missing.len() == 1 { "is" } else { "are" }
                ),
            )
            .with_next(ctx.up_command(""), Some(&needs.join("; "))),
        );
        return finish(&steps, report);
    }
    steps.record(StepOutcome::ok(
        "inputs",
        format!("project {project}, tenant {tenant}, protos {proto_root}"),
    ));

    // 1 manifest: the same effective manifest `serve` stores.
    let built = parse_project_schemas(&resolve_existing_project_path(&proto_root), &namespace)
        .and_then(|(schemas, _)| {
            let manifest = effective_manifest(&schemas)
                .map_err(|err| format!("failed to build catalog manifest: {err}"))?;
            Ok((schemas, manifest))
        });
    let (schemas, manifest) = match built {
        Ok(built) => built,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "manifest",
                format!("could not build the catalog manifest from {proto_root} because {err}"),
            ));
            return finish(&steps, report);
        }
    };
    steps.record(StepOutcome::ok(
        "manifest",
        format!(
            "{} tables, {} stores, checksum {}",
            manifest.tables.len(),
            manifest.stores.len(),
            manifest
                .checksum_sha256
                .chars()
                .take(12)
                .collect::<String>()
        ),
    ));

    let policies = match declared.declared_policies(&file).and_then(|policies| {
        if policies.is_empty() {
            Ok(policies)
        } else {
            udb::runtime::service::normalize_declared_policies(&tenant, policies)
        }
    }) {
        Ok(policies) => policies,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "policies",
                format!("the declared policies are invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    };

    let admin = match declared.declared_admin(&file) {
        Ok(admin) => admin,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "admin",
                format!("the declared administrator is invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    };
    let platform_policies = match declared.platform_policies_file.trim() {
        "" => Ok(Vec::new()),
        path => super::ops_cli::load_policy_file(&super::ops_cli::relative_to(&file, path))
            .and_then(|policies| udb::runtime::service::normalize_declared_policies("*", policies)),
    };
    let platform_policies = match platform_policies {
        Ok(policies) => policies,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "platform-policies",
                format!("the declared platform policies are invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    };

    // 2-4 schema, catalog, administrator, policies.
    #[allow(unused_unsafe)]
    unsafe {
        env::set_var("UDB_PG_DSN", &dsn);
    }
    let runtime = DataBrokerRuntime::from_env().await;
    if runtime.pg_pool_clone().is_none() {
        steps.record(
            StepOutcome::failed(
                "schema",
                "could not compare the database with the protos because PostgreSQL is not reachable",
            )
            .with_next(ctx.up_command(""), Some(NEEDS_PG)),
        );
        return finish(&steps, report);
    }
    if let Err(message) = super::upgrade_cli::check_ledger_version(&runtime, "up").await {
        steps.record(StepOutcome::failed("schema", message));
        return finish(&steps, report);
    }
    let mut backend = LiveBackend {
        runtime,
        dsn: dsn.clone(),
        schemas,
    };
    let mut approve_prompt = |run: &str, plan: &Value| -> bool {
        eprintln!("reviewed catalog transition {run} applies:");
        for operation in plan["operations"].as_array().into_iter().flatten() {
            eprintln!("  {}", operation.as_str().unwrap_or_default());
        }
        for operation in plan["requires_review"].as_array().into_iter().flatten() {
            eprintln!("  review: {}", operation.as_str().unwrap_or_default());
        }
        eprint!("Approve and apply transition {run}? [y/N]: ");
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line).is_ok()
            && matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
    };
    if !drive(
        &ctx,
        &manifest,
        &policies,
        &Setup {
            admin: admin.as_ref(),
            platform_policies: &platform_policies,
        },
        &mut backend,
        &mut steps,
        &mut report,
        &mut approve_prompt,
    )
    .await
    {
        return finish(&steps, report);
    }

    // 5-8 identities, Vault keys, embedding, seed: the standalone commands' code.
    let mutate = !ctx.options.dry_run && !ctx.needs_yes();
    let waiting = |step: &'static str, what: &str| {
        if ctx.options.dry_run {
            StepOutcome::next(
                step,
                format!("would {what} (dry run)"),
                ctx.up_command(ctx.yes_flag()),
                None,
            )
        } else {
            StepOutcome::next(
                step,
                format!("{what} waits because UDB_ENV=production needs --yes"),
                ctx.up_command("--yes"),
                None,
            )
        }
    };
    let accounts = match declared.declared_accounts(&file, &tenant) {
        Ok(accounts) => accounts,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "identities",
                format!("the declared service accounts are invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    };
    let keys = declared
        .vault
        .as_ref()
        .map(|vault| vault.transit_keys.clone())
        .unwrap_or_default();
    let seed = match declared.declared_seed(&file) {
        Ok(seed) => seed,
        Err(err) => {
            steps.record(StepOutcome::failed(
                "seed",
                format!("the declared seed data is invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    };

    // These steps run through the serving broker, with an operator bearer.
    let first_broker_step = if !accounts.is_empty() {
        Some("identities")
    } else if !keys.is_empty() {
        Some("vault")
    } else if declared.embedding.is_some() {
        Some("embedding")
    } else if seed.is_some() && mutate {
        Some("seed")
    } else {
        None
    };
    if let Some(step) = first_broker_step {
        let target = if step == "seed" {
            super::broker_connect::data_target()
        } else {
            super::broker_connect::auth_target()
        };
        if !broker_reachable(&target).await {
            steps.record(broker_missing(&ctx, step, &target));
            // A dry run goes on to the report-only steps.
            return finish_after_report(
                &ctx, &manifest, &policies, &declared, &file, steps, report,
            );
        }
        if !env_set("UDB_AUTH_TOKEN") && !env_set("UDB_BEARER_TOKEN") {
            let operator = match declared.declared_operator(&file) {
                Ok(operator) => operator,
                Err(err) => {
                    steps.record(StepOutcome::failed(
                        "sign-in",
                        format!("the declared operator is invalid: {err}"),
                    ));
                    return finish(&steps, report);
                }
            };
            if let Some(operator) = operator {
                match sign_in(&operator, &tenant, &project).await {
                    Ok(token) => {
                        // Held by this process only; the steps below read it.
                        #[allow(unused_unsafe)]
                        unsafe {
                            env::set_var("UDB_AUTH_TOKEN", token);
                            if !env_set("UDB_TENANT_ID") {
                                env::set_var("UDB_TENANT_ID", &tenant);
                            }
                            if !env_set("UDB_PROJECT_ID") {
                                env::set_var("UDB_PROJECT_ID", &project);
                            }
                        }
                    }
                    Err(err) => {
                        steps.record(StepOutcome::failed(
                            "sign-in",
                            format!(
                                "could not sign in as '{}' because {err}",
                                operator.username.trim()
                            ),
                        ));
                        return finish(&steps, report);
                    }
                }
            } else if !accounts.is_empty() {
                steps.record(StepOutcome::next(
                    step,
                    "waits for an operator bearer; declare `operator:` or `admin:` in udb.yaml, \
                     or set UDB_AUTH_TOKEN",
                    ctx.up_command(ctx.yes_flag()),
                    Some(NEEDS_BROKER),
                ));
                return finish(&steps, report);
            }
        }
    }

    let outcome = if accounts.is_empty() {
        StepOutcome::skipped("identities", "none declared in udb.yaml")
    } else {
        match super::ops_cli::reconcile_identities(
            &accounts,
            &tenant,
            mutate,
            ctx.options.allow_transfer,
            ctx.options.allow_binding_removal,
        )
        .await
        {
            Ok(result) => {
                let changed = identities_changed(&result);
                report.insert("identities".into(), result);
                if !changed {
                    StepOutcome::skipped(
                        "identities",
                        format!("unchanged ({} service account(s))", accounts.len()),
                    )
                } else if mutate {
                    StepOutcome::done(
                        "identities",
                        format!("reconciled {} service account(s)", accounts.len()),
                    )
                } else {
                    waiting(
                        "identities",
                        &format!("reconcile {} service account(s)", accounts.len()),
                    )
                }
            }
            Err(err) => StepOutcome::failed(
                "identities",
                format!("reconciling service accounts failed because {err}"),
            ),
        }
    };
    if steps.record(outcome) {
        return finish(&steps, report);
    }

    match declared.declared_pipelines(&file) {
        Ok(names) if names.is_empty() => {}
        Ok(names) => {
            report.insert(
                "pipelines".into(),
                json!({
                    "declared": names,
                    "run_by": "the broker, with UDB_PIPELINES_FILE pointing at this file",
                }),
            );
        }
        Err(err) => {
            steps.record(StepOutcome::failed(
                "pipelines",
                format!("the declared pipelines are invalid: {err}"),
            ));
            return finish(&steps, report);
        }
    }

    if !keys.is_empty() {
        let outcome = match transit_keys(&keys, &tenant, &project, mutate).await {
            Ok((missing, total)) => {
                report.insert(
                    "vault".into(),
                    json!({ "declared": total, "missing": missing }),
                );
                if missing.is_empty() {
                    StepOutcome::skipped("vault", format!("unchanged ({total} transit key(s))"))
                } else if mutate {
                    StepOutcome::done("vault", format!("created {}", missing.join(", ")))
                } else {
                    waiting("vault", &format!("create {}", missing.join(", ")))
                }
            }
            Err(err) => StepOutcome::failed("vault", err),
        };
        if steps.record(outcome) {
            return finish(&steps, report);
        }
    }

    let outcome = match &declared.embedding {
        None => StepOutcome::skipped("embedding", "none declared in udb.yaml"),
        Some(section) => match super::ops_cli::embedding_up(&tenant, section, !mutate).await {
            Ok(result) => {
                let entries: Vec<Value> = ["models", "sources"]
                    .iter()
                    .flat_map(|key| result[*key].as_array().cloned().unwrap_or_default())
                    .collect();
                // A differing model is reported, never changed.
                let differing = entries
                    .iter()
                    .filter(|entry| {
                        entry["action"]
                            .as_str()
                            .is_some_and(|action| action.starts_with("differs"))
                    })
                    .count();
                let pending = entries
                    .iter()
                    .filter(|entry| entry["action"] != "unchanged")
                    .count()
                    - differing;
                report.insert("embedding".into(), result);
                if pending == 0 {
                    StepOutcome::skipped(
                        "embedding",
                        if differing == 0 {
                            "every declared model and source is registered".to_string()
                        } else {
                            format!(
                                "nothing to register; {differing} model(s) differ from their \
                                 registration (see the report)"
                            )
                        },
                    )
                } else if mutate {
                    StepOutcome::done(
                        "embedding",
                        format!("{pending} model(s) or source(s) registered"),
                    )
                } else {
                    waiting(
                        "embedding",
                        &format!("register {pending} model(s) or source(s)"),
                    )
                }
            }
            Err(err) => StepOutcome::failed(
                "embedding",
                format!("registering embedding models and sources failed because {err}"),
            ),
        },
    };
    if steps.record(outcome) {
        return finish(&steps, report);
    }

    let outcome = match seed {
        None => StepOutcome::skipped("seed", "none declared in udb.yaml"),
        Some(seed) => {
            let target = super::broker_connect::data_target();
            if mutate && !broker_reachable(&target).await {
                broker_missing(&ctx, "seed", &target)
            } else {
                match super::ops_cli::seed_records(
                    &seed,
                    &tenant,
                    &project,
                    !mutate,
                    ctx.options.overwrite_seed,
                )
                .await
                {
                    Ok(result) => {
                        let count = |field: &str| result[field].as_u64().unwrap_or(0);
                        let (written, unchanged, records) =
                            (count("written"), count("unchanged"), count("records"));
                        let kept = result["left_as_they_are"].as_array().map_or(0, Vec::len);
                        report.insert("seed".into(), result);
                        let kept = if kept == 0 {
                            String::new()
                        } else {
                            format!(
                                "; {kept} existing record(s) differ and were left as they are \
                                 (--overwrite-seed writes the declared values)"
                            )
                        };
                        if !mutate {
                            waiting(
                                "seed",
                                &format!("add what is missing of {records} record(s)"),
                            )
                        } else if written == 0 {
                            StepOutcome::skipped(
                                "seed",
                                format!("unchanged {unchanged} record(s){kept}"),
                            )
                        } else {
                            StepOutcome::done(
                                "seed",
                                format!("wrote {written}, unchanged {unchanged}{kept}"),
                            )
                        }
                    }
                    Err(err) => StepOutcome::failed(
                        "seed",
                        format!("writing the seed data failed because {err}"),
                    ),
                }
            }
        }
    };
    if steps.record(outcome) {
        return finish(&steps, report);
    }

    // Platform rules reach the project's tables and topics too.
    let mut rules = policies;
    rules.extend(platform_policies);
    finish_after_report(&ctx, &manifest, &rules, &declared, &file, steps, report)
}

/// The report-only steps, then the report.
fn finish_after_report(
    ctx: &UpContext,
    manifest: &CatalogManifest,
    policies: &[AuthzPolicy],
    declared: &super::ops_cli::ProjectFile,
    file: &str,
    mut steps: Steps,
    report: serde_json::Map<String, Value>,
) -> i32 {
    let policies_path = declared.policies_path(file);
    let service_roles: Vec<String> = declared
        .declared_accounts(file, &ctx.tenant)
        .unwrap_or_default()
        .iter()
        .flat_map(super::identity_ops::DeclaredAccount::declared_roles)
        .collect();
    steps.record(check_step(
        ctx,
        manifest,
        policies,
        policies_path.as_deref(),
        &service_roles,
    ));
    steps.record(runtime_flags_step());
    finish(&steps, report)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records every call; answers from fixed state.
    #[derive(Default)]
    struct FakeBackend {
        drift: Vec<String>,
        active: Option<(String, String)>,
        policy_diff: udb::runtime::service::PolicyReconcileReport,
        calls: Vec<String>,
        role: (bool, bool),
        /// Tables the database already has.
        tables: usize,
        /// The ACTIVE catalog has the protos' tables but serves something else.
        serves_other: bool,
        admin: Option<AdminState>,
    }

    impl UpBackend for FakeBackend {
        async fn database_role(&mut self) -> Result<(bool, bool), String> {
            Ok(self.role)
        }

        async fn tables_present(&mut self, _manifest: &CatalogManifest) -> Result<usize, String> {
            Ok(self.tables)
        }

        async fn migrate(&mut self) -> Result<(), String> {
            self.calls.push("migrate".into());
            self.drift.clear();
            Ok(())
        }

        async fn admin_state(&mut self, _username: &str) -> Result<Option<AdminState>, String> {
            Ok(self.admin.clone())
        }

        async fn create_admin(
            &mut self,
            tenant: &str,
            _project: &str,
            admin: &Admin,
            _exists: bool,
        ) -> Result<String, String> {
            self.calls.push("create_admin".into());
            self.admin = Some(AdminState {
                tenant_id: tenant.to_string(),
                status: "ACTIVE".into(),
                owner: true,
                platform_admin: admin.platform_admin,
            });
            Ok("user-1".into())
        }

        async fn schema_drift(
            &mut self,
            _manifest: &CatalogManifest,
        ) -> Result<Vec<String>, String> {
            self.calls.push("schema_drift".into());
            Ok(self.drift.clone())
        }

        async fn active_catalog(
            &mut self,
            _project: &str,
        ) -> Result<Option<(String, String)>, String> {
            self.calls.push("active_catalog".into());
            Ok(self.active.clone())
        }

        async fn bootstrap(
            &mut self,
            _project: &str,
            _manifest_json: &[u8],
        ) -> Result<String, String> {
            self.calls.push("bootstrap".into());
            Ok("cat-1".into())
        }

        async fn active_serves(
            &mut self,
            _project: &str,
            _manifest: &CatalogManifest,
        ) -> Result<bool, String> {
            Ok(!self.serves_other)
        }

        async fn activate_unreviewed(
            &mut self,
            _project: &str,
            active_id: &str,
            _manifest: &CatalogManifest,
        ) -> Result<String, String> {
            self.calls.push(format!("activate_unreviewed {active_id}"));
            self.serves_other = false;
            Ok("cat-2".into())
        }

        async fn reconcile_policies(
            &mut self,
            _tenant: &str,
            _declared: Vec<AuthzPolicy>,
            apply: bool,
            _removals: &[String],
        ) -> Result<udb::runtime::service::PolicyReconcileReport, String> {
            self.calls.push(format!("reconcile_policies apply={apply}"));
            let mut report = self.policy_diff.clone();
            report.applied = apply;
            Ok(report)
        }
    }

    impl TransitionRunner for FakeBackend {
        async fn transition(&mut self, command: TransitionCommand) -> Result<Value, String> {
            self.calls.push(format!("transition {:?}", command.action));
            Ok(match command.action {
                TransitionAction::Status => json!({
                    "catalog_id": "active-1",
                    "manifest_integrity_sha256": "a".repeat(64),
                }),
                TransitionAction::Plan => json!({
                    "schema_version": 1, "run_id": "run-1", "project_id": command.project,
                    "state": "PREFLIGHT", "operations": ["add column notes.body"],
                    "requires_review": ["add column notes.body"], "blocked": [],
                }),
                TransitionAction::Approve => json!({"run_id": "run-1", "state": "APPROVED"}),
                TransitionAction::Apply => json!({"run_id": "run-1", "state": "COMPLETED"}),
                TransitionAction::Stage => json!({"catalog_id": "staged-1", "status": "STAGED"}),
                TransitionAction::Activate => json!({"catalog_id": "staged-1", "status": "ACTIVE"}),
            })
        }
    }

    fn manifest() -> CatalogManifest {
        CatalogManifest {
            checksum_sha256: "b".repeat(64),
            ..Default::default()
        }
    }

    fn context(options: UpOptions) -> UpContext {
        UpContext {
            options,
            project: "notes".into(),
            tenant: "7d0f5bb4-0000-4000-8000-000000000001".into(),
            target: None,
            proto_root: "proto".into(),
            production: false,
            broker_ready: true,
            interactive: false,
            transitions_dir: std::env::temp_dir()
                .join(format!("udb-up-test-{}", uuid::Uuid::new_v4())),
        }
    }

    fn policy() -> AuthzPolicy {
        AuthzPolicy {
            id: "p1".into(),
            action: "data.select".into(),
            ..Default::default()
        }
    }

    fn with_pending_policy() -> udb::runtime::service::PolicyReconcileReport {
        udb::runtime::service::PolicyReconcileReport {
            added: vec![policy()],
            ..Default::default()
        }
    }

    async fn drive_once(ctx: &UpContext, backend: &mut FakeBackend) -> (Steps, bool) {
        let mut steps = Steps::new(true, ctx.options.dry_run);
        let mut report = serde_json::Map::new();
        let mut never = |_: &str, _: &Value| -> bool { panic!("no prompt off a terminal") };
        let went_on = drive(
            ctx,
            &manifest(),
            &[policy()],
            &Setup::default(),
            backend,
            &mut steps,
            &mut report,
            &mut never,
        )
        .await;
        (steps, went_on)
    }

    fn statuses(steps: &Steps) -> Vec<(&'static str, StepStatus)> {
        steps
            .outcomes
            .iter()
            .map(|outcome| (outcome.step, outcome.status))
            .collect()
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    #[test]
    fn a_fresh_project_is_bootstrapped_and_its_policies_applied() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            policy_diff: with_pending_policy(),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(went_on);
        assert_eq!(
            statuses(&steps),
            vec![
                ("schema", StepStatus::Ok),
                ("catalog", StepStatus::Done),
                ("policies", StepStatus::Done),
            ]
        );
        assert!(backend.calls.contains(&"bootstrap".to_string()));
        assert!(
            backend
                .calls
                .contains(&"reconcile_policies apply=true".to_string())
        );
        assert_eq!(steps.exit_code(), 0);
    }

    #[test]
    fn a_rerun_changes_nothing() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            active: Some(("cat-1".into(), manifest().checksum_sha256)),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(went_on);
        assert_eq!(
            statuses(&steps),
            vec![
                ("schema", StepStatus::Ok),
                ("catalog", StepStatus::Skipped),
                ("policies", StepStatus::Skipped),
            ]
        );
        assert!(!backend.calls.contains(&"bootstrap".to_string()));
        assert!(
            !backend
                .calls
                .iter()
                .any(|call| call.ends_with("apply=true"))
        );
        assert_eq!(steps.exit_code(), 0);
    }

    /// A moved message or a new topic changes no table, so no review, but the
    /// broker serves the old names until the new catalog is ACTIVE.
    #[test]
    fn same_tables_but_other_names_are_activated_without_a_review() {
        let changed = || FakeBackend {
            active: Some(("cat-1".into(), manifest().checksum_sha256)),
            serves_other: true,
            ..Default::default()
        };
        let mut backend = changed();
        let ctx = context(UpOptions::default());
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(went_on);
        assert_eq!(statuses(&steps)[1], ("catalog", StepStatus::Done));
        assert!(
            backend
                .calls
                .contains(&"activate_unreviewed cat-1".to_string())
        );
        assert!(!backend.calls.iter().any(|c| c.starts_with("transition")));
        // The next run finds nothing to do.
        let (steps, _) = block_on(drive_once(&ctx, &mut backend));
        assert_eq!(statuses(&steps)[1], ("catalog", StepStatus::Skipped));

        // Production and a dry run change nothing without being told to.
        let mut production = context(UpOptions::default());
        production.production = true;
        let dry_run = context(UpOptions {
            dry_run: true,
            ..Default::default()
        });
        for ctx in [production, dry_run] {
            let mut backend = changed();
            let (steps, _) = block_on(drive_once(&ctx, &mut backend));
            assert_eq!(statuses(&steps)[1], ("catalog", StepStatus::Next));
            assert!(!backend.calls.iter().any(|c| c.starts_with("activate")));
        }
    }

    #[test]
    fn a_differing_active_catalog_stops_for_review_with_exact_commands() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            active: Some(("active-1".into(), "c".repeat(64))),
            drift: vec!["column notes.body is missing".into()],
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(!went_on);
        assert_eq!(
            statuses(&steps),
            vec![("schema", StepStatus::Ok), ("catalog", StepStatus::Next)]
        );
        assert_eq!(steps.exit_code(), 3);
        let catalog = &steps.outcomes[1];

        // The review command is a complete `catalog transition` invocation.
        let review: Vec<String> = catalog
            .review_command
            .as_deref()
            .expect("review command")
            .split_whitespace()
            .skip(1)
            .map(str::to_string)
            .collect();
        let parsed = super::super::catalog_transition::parse(&review).expect("review parses");
        assert_eq!(parsed.action, TransitionAction::Status);
        assert_eq!(parsed.run_id.as_deref(), Some("run-1"));

        // The next command is `udb up` approving exactly that run.
        let next: Vec<String> = catalog
            .next_command
            .as_deref()
            .expect("next command")
            .split_whitespace()
            .skip(1)
            .map(str::to_string)
            .collect();
        let Command::Ops(OpsCommand::Up(options)) = parse_args(&next).0 else {
            panic!("the next command parses as udb up")
        };
        assert_eq!(options.approve, "run-1");
        assert_eq!(options.project, "notes");
        let _ = fs::remove_dir_all(&ctx.transitions_dir);
    }

    #[test]
    fn yes_never_approves_a_reviewed_transition() {
        let ctx = context(UpOptions {
            yes: true,
            ..Default::default()
        });
        let mut backend = FakeBackend {
            active: Some(("active-1".into(), "c".repeat(64))),
            ..Default::default()
        };
        let (steps, _) = block_on(drive_once(&ctx, &mut backend));
        assert_eq!(steps.exit_code(), 3);
        assert!(
            !backend.calls.iter().any(|call| call.contains("Approve")),
            "{:?}",
            backend.calls
        );
        let _ = fs::remove_dir_all(&ctx.transitions_dir);
    }

    #[test]
    fn approve_naming_the_run_finishes_the_transition_and_keeps_response_files() {
        let ctx = context(UpOptions {
            approve: "run-1".into(),
            ..Default::default()
        });
        let mut backend = FakeBackend {
            active: Some(("active-1".into(), "c".repeat(64))),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(went_on, "{:?}", steps.outcomes);
        assert_eq!(steps.outcomes[1].status, StepStatus::Done);
        assert!(steps.outcomes[1].detail.contains("staged-1"));
        let transitions: Vec<&String> = backend
            .calls
            .iter()
            .filter(|call| call.starts_with("transition"))
            .collect();
        assert_eq!(
            transitions,
            vec![
                "transition Status",
                "transition Plan",
                "transition Approve",
                "transition Apply",
                "transition Stage",
                "transition Activate",
            ]
        );
        // plan.json and approval.json are written by the real commands; the
        // rest are written by `udb up` itself.
        let dir = fs::read_dir(&ctx.transitions_dir)
            .expect("transition dir")
            .next()
            .expect("one run dir")
            .expect("entry")
            .path();
        for name in [
            "manifest.json",
            "applied.json",
            "staged.json",
            "activated.json",
        ] {
            assert!(dir.join(name).exists(), "{name}");
        }
        let _ = fs::remove_dir_all(&ctx.transitions_dir);
    }

    #[test]
    fn production_without_yes_changes_nothing() {
        let mut ctx = context(UpOptions::default());
        ctx.production = true;
        let mut backend = FakeBackend {
            policy_diff: with_pending_policy(),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(!went_on);
        let catalog = &steps.outcomes[1];
        assert_eq!(catalog.status, StepStatus::Next);
        assert!(
            catalog
                .next_command
                .as_deref()
                .is_some_and(|command| command.ends_with("--yes")),
            "{catalog:?}"
        );
        assert!(!backend.calls.contains(&"bootstrap".to_string()));
        assert_eq!(steps.exit_code(), 3);
    }

    #[test]
    fn schema_drift_under_an_unchanged_catalog_names_the_migration() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            drift: vec!["table notes.note is missing".into()],
            tables: 1,
            ..Default::default()
        };
        let (steps, _) = block_on(drive_once(&ctx, &mut backend));
        assert_eq!(statuses(&steps), vec![("schema", StepStatus::Next)]);
        assert!(!backend.calls.contains(&"migrate".to_string()));
        assert!(
            steps.outcomes[0]
                .next_command
                .as_deref()
                .is_some_and(|command| command.contains("UDB_MIGRATE_ENABLED=true udb serve"))
        );
        let mut ctx = ctx;
        ctx.production = true;
        let (steps, _) = block_on(drive_once(&ctx, &mut backend));
        assert!(
            steps.outcomes[0]
                .next_command
                .as_deref()
                .is_some_and(|command| command.contains("--emit-approval-plan"))
        );
    }

    #[test]
    fn dry_run_reports_every_pending_change_and_exits_zero() {
        let ctx = context(UpOptions {
            dry_run: true,
            ..Default::default()
        });
        let mut backend = FakeBackend {
            policy_diff: with_pending_policy(),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_once(&ctx, &mut backend));
        assert!(went_on);
        assert_eq!(
            statuses(&steps),
            vec![
                ("schema", StepStatus::Ok),
                ("catalog", StepStatus::Next),
                ("policies", StepStatus::Next),
            ]
        );
        assert!(!backend.calls.contains(&"bootstrap".to_string()));
        assert!(
            !backend
                .calls
                .iter()
                .any(|call| call.ends_with("apply=true"))
        );
        assert_eq!(steps.exit_code(), 0);
    }

    #[test]
    fn missing_inputs_are_a_usage_refusal_and_advisory_steps_never_stop() {
        let mut steps = Steps::new(true, false);
        assert!(!steps.record(StepOutcome::next("check", "lint", "udb check proto", None)));
        assert_eq!(steps.exit_code(), 0);
        assert!(steps.record(StepOutcome::failed("inputs", "no tenant is set")));
        assert_eq!(steps.exit_code(), 2);
    }

    fn one_table() -> CatalogManifest {
        CatalogManifest {
            tables: vec![Default::default()],
            ..manifest()
        }
    }

    fn admin() -> Admin {
        serde_yaml::from_str(
            "{username: root, email: root@example.invalid, password_ref: {env: ADMIN_PASSWORD}}",
        )
        .expect("admin section")
    }

    async fn drive_setup(ctx: &UpContext, backend: &mut FakeBackend) -> (Steps, bool) {
        let mut steps = Steps::new(true, ctx.options.dry_run);
        let mut report = serde_json::Map::new();
        let mut never = |_: &str, _: &Value| -> bool { panic!("no prompt off a terminal") };
        let admin = admin();
        let went_on = drive(
            ctx,
            &one_table(),
            &[policy()],
            &Setup {
                admin: Some(&admin),
                platform_policies: &[policy()],
            },
            backend,
            &mut steps,
            &mut report,
            &mut never,
        )
        .await;
        (steps, went_on)
    }

    #[test]
    fn an_empty_database_is_created_once_and_the_rerun_changes_nothing() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            drift: vec!["table notes.note is missing".into()],
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_setup(&ctx, &mut backend));
        assert!(went_on, "{:?}", steps.outcomes);
        assert_eq!(
            statuses(&steps),
            vec![
                ("schema", StepStatus::Done),
                ("catalog", StepStatus::Done),
                ("admin", StepStatus::Done),
                ("platform-policies", StepStatus::Skipped),
                ("policies", StepStatus::Skipped),
            ]
        );

        backend.active = Some(("cat-1".into(), manifest().checksum_sha256));
        backend.calls.clear();
        let (steps, _) = block_on(drive_setup(&ctx, &mut backend));
        assert!(
            steps
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome.status, StepStatus::Ok | StepStatus::Skipped)),
            "{:?}",
            steps.outcomes
        );
        for change in ["migrate", "bootstrap", "create_admin"] {
            assert!(!backend.calls.contains(&change.to_string()), "{change}");
        }
    }

    #[test]
    fn an_empty_database_in_production_waits_for_yes() {
        let mut ctx = context(UpOptions::default());
        ctx.production = true;
        let mut backend = FakeBackend {
            drift: vec!["table notes.note is missing".into()],
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_setup(&ctx, &mut backend));
        assert!(!went_on);
        assert_eq!(statuses(&steps), vec![("schema", StepStatus::Next)]);
        assert!(!backend.calls.contains(&"migrate".to_string()));
        assert_eq!(steps.exit_code(), 3);
    }

    #[test]
    fn an_administrator_of_another_tenant_is_refused() {
        let ctx = context(UpOptions::default());
        let mut backend = FakeBackend {
            active: Some(("cat-1".into(), manifest().checksum_sha256)),
            admin: Some(AdminState {
                tenant_id: "7d0f5bb4-0000-4000-8000-000000000002".into(),
                status: "ACTIVE".into(),
                owner: true,
                platform_admin: false,
            }),
            // A superuser is reported and does not stop the run.
            role: (true, false),
            ..Default::default()
        };
        let (steps, went_on) = block_on(drive_setup(&ctx, &mut backend));
        assert!(!went_on);
        assert_eq!(steps.outcomes[0].step, "database-role");
        let admin = steps.outcomes.last().expect("admin step");
        assert_eq!((admin.step, admin.status), ("admin", StepStatus::Failed));
        assert!(!backend.calls.contains(&"create_admin".to_string()));
        assert_eq!(steps.exit_code(), 1);
    }

    #[test]
    fn only_a_changing_identity_report_counts_as_a_change() {
        let entry = |action: &str, roles: &str| {
            json!({"plan": [{"account_action": "unchanged", "steps": [{"action": "unchanged"}],
                "api_keys": [{"name": "k", "step": {"action": action}}],
                "roles": [{"action": roles}]}]})
        };
        assert!(!identities_changed(&entry("unchanged", "kept_undeclared")));
        assert!(identities_changed(&entry("create", "unchanged")));
        assert!(identities_changed(&entry("unchanged", "add")));
    }
}
