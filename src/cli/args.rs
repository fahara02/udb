//! main.rs split — args (Phase H).
use super::*;

pub(crate) enum Command {
    InvalidUsage {
        message: String,
    },
    Catalog,
    Dsn,
    Sql,
    Plan,
    Lint,
    /// `udb check [--policies <file>]` — one verdict and one exit code over the
    /// catalog lint, the policy lint and entity/policy coverage.
    Check {
        policies: String,
        /// `--code <dir>`: scan Go call sites for ungranted operations.
        code: String,
        identities: String,
        identity: String,
        purpose: String,
        /// `--role` / `--subject`: whose grants the code scan checks against.
        role: String,
        subject: String,
        /// `--service-role <code>`, repeatable: roles services hold, each
        /// table needing a rule for at least one of them.
        service_roles: Vec<String>,
        /// Native methods the account of `identity` must be able to call.
        methods: Vec<String>,
        /// `<message>:<Action>[,<Action>]` it must be able to do.
        tables: Vec<String>,
    },
    Drift,
    /// Check runtime environment and backend readiness.
    Doctor {
        output_mode: DoctorOutputMode,
        with_probes: bool,
        /// `--enterprise`: also run the enterprise prerequisite preflight
        /// (encryption key, auth secrets, sessions, auth-plane exposure, redis,
        /// authz default-deny)
        enterprise: bool,
        /// `--dsn`: check this PostgreSQL instead of `UDB_PG_DSN`.
        dsn: String,
        /// `--fix`: APPLY the auto-fixable remediations doctor already emits, but
        /// ONLY to local files (e.g. append a missing `UDB_*` with a documented
        /// safe default to `.env`, normalize CRLF line endings). NEVER touches
        /// remote/DB/network state and never applies a finding whose correct edit
        /// is ambiguous or would loosen posture — those stay advisory-only.
        fix: bool,
        /// W10 (0.4.23 tip 2): `--consumer` — diagnose from a CONSUMER's seat
        /// against a RUNNING broker: reachability, broker-side backend health,
        /// and (with `--key`) the full authn→authz chain for `--entity` +
        /// `--action`, surfacing the enriched denial explanation.
        consumer: bool,
        key: String,
        entity: String,
        action: String,
    },
    /// Emit the resolved runtime backend contract for the current project's
    /// manifest (required backends, env vars, current status) so application
    /// teams can satisfy it BEFORE the first startup attempt.
    Requirements {
        json: bool,
    },
    /// Generate a working `.env` for the chosen deployment posture, with real
    /// generated secrets, instead of assembling one from the ~270 variables in
    /// `.env.example`.
    Env {
        profile: String,
        out: Option<String>,
        force: bool,
        dsn: String,
    },
    /// `udb env fill`: complete an existing `.env` — generate what can be
    /// generated, ask for the rest, write only after approval.
    EnvFill {
        file: String,
        keys_dir: String,
        profile: Option<String>,
        dsn: Option<String>,
        yes: bool,
        check: bool,
        dry_run: bool,
    },
    /// Stage + activate a catalog for a project that has none, so an upgraded
    /// deployment can serve without writing a gRPC client.
    CatalogBootstrap {
        project: String,
        dsn: Option<String>,
    },
    /// `udb catalog stage --project <id>`: stage the catalog built from the
    /// protos without activating it; prints the staged catalog id.
    CatalogStage {
        project: String,
        dsn: Option<String>,
        /// `--idempotency-key <key>`: replay/dedupe under this key instead of
        /// the one derived from the full stage request fingerprint.
        idempotency_key: Option<String>,
    },
    /// `udb catalog activate --project <id> --catalog-id <id>`.
    CatalogActivate {
        project: String,
        catalog_id: String,
        dsn: Option<String>,
    },
    /// `udb catalog rollback --project <id> --catalog-id <id> --reason <text>`.
    CatalogRollback {
        project: String,
        catalog_id: String,
        reason: String,
        reviewed_run: Option<String>,
        dsn: Option<String>,
    },
    /// `udb catalog diff --project <id> --catalog-id <id> [--against <id>]`: what a
    /// stored catalog changes, read-only.
    CatalogDiff {
        project: String,
        catalog_id: String,
        against: Option<String>,
        json: bool,
        dsn: Option<String>,
    },
    /// `udb catalog status --project <id>`: the project's ACTIVE catalog.
    CatalogStatus {
        project: String,
        dsn: Option<String>,
    },
    /// `udb catalog show-plan --run <id>`: the changes and the exact SQL of a planned
    /// reviewed transition, to read before approving it.
    CatalogShowPlan {
        run: String,
        dsn: Option<String>,
    },
    /// `udb catalog restore-receipts --run <id>`: rebuild a reviewed transition's cleared
    /// receipts, kept only when they reproduce its stored evidence.
    CatalogRestoreReceipts {
        run: String,
        dsn: Option<String>,
    },
    /// `udb catalog rebind-target --run <id> --actor <who> --reason <why>`: move a completed
    /// reviewed transition to a copied or different database that proves it holds it.
    CatalogRebindTarget {
        run: String,
        actor: String,
        reason: String,
        dsn: Option<String>,
    },
    /// Explicit authenticated reviewed transition over the broker's native
    /// migration/catalog RPCs. Ordinary catalog commands retain their policy.
    CatalogTransition(super::catalog_transition::TransitionCommand),
    /// Compare the proto manifest against a LIVE database, read-only, using the
    /// same comparison startup runs — so drift is found before any DDL is
    /// applied rather than after.
    Verify {
        live: bool,
        dsn: Option<String>,
        json: bool,
    },
    /// Lightweight Docker HEALTHCHECK — exit 0 if healthy, 1 otherwise.
    HealthCheck,
    /// Start the tonic DataBroker skeleton.
    Serve,
    /// Force the startup lifecycle from CLI and exit with a JSON report.
    AdminForceSync,
    /// GAP 8: Dry-run — generate all SQL that would be applied, print it as JSON, and exit.
    /// Nothing is executed against any backend. Safe to run against production at any time.
    AdminDryRun,
    /// Emit tracker table DDL to stdout (for psql bootstrap scripts).
    TrackerDdl,
    /// Emit UDB-owned system catalog DDL to stdout.
    SystemDdl,
    /// Emit the analytics events DDL (signal DB schema).
    StatusSchema,
    /// List all FSM states and valid transitions as JSON.
    FsmStates,
    /// Emit a default `MigrationOptions` skeleton as JSON (config reference).
    ConfigSkeleton,
    /// Scaffold a new UDB project (sample proto, config template, DDL bootstrap, docker-compose).
    InitProject,
    /// Project-aware UDB scaffold planner/executor.
    Init(InitArgs),
    /// Start, stop, inspect, or test the local multi-backend UDB sandbox.
    Dev {
        action: DevAction,
        service: Option<String>,
        confirmed: bool,
        /// `--embedded`: no Docker; a downloaded PostgreSQL + `udb serve`.
        embedded: bool,
    },
    /// Explain the generated DDL, DSN, and policies for a single message type.
    Explain,
    /// Export the current CatalogManifest to a JSON file (for CI plan approval workflows).
    ManifestExport,
    /// `udb messaging bench-fixture`: mint the MLS objects the MessagingService
    /// benchmark rows need for one tenant and subject (offline; JSON out).
    MessagingBenchFixture {
        tenant: String,
        subject: String,
        prefix: String,
        out: Option<String>,
    },
    /// Lint a set of ABAC policies loaded from UDB_ABAC_POLICY_FILE (JSON array).
    PolicyLint,
    /// Preview field masking for a given message type and scope set.
    FieldMaskPreview,
    /// Print the compatibility matrix of supported proto option shapes as JSON.
    CompatMatrix,
    /// Terminate the PostgreSQL backend session(s) that hold the startup advisory lock.
    /// Use this to clear a stale lock left by a process that was killed before releasing it.
    AdminReleaseLock,
    /// Verify the tamper-evident admin audit-log hash chain.
    AdminVerifyAudit {
        /// Optional maximum rows to scan. <= 0 scans the full local chain.
        limit: i64,
    },
    /// Drop all UDB-managed schemas and ledger tables.
    ///
    /// Schemas are discovered from the live catalog (`pg_namespace`): every
    /// non-system schema (excluding `public`, `information_schema`, and `pg_*`)
    /// is dropped, then the UDB ledger tables in `public` are removed. This is
    /// authoritative even when the UDB ledger was already dropped, and assumes
    /// the single-DB-per-UDB ownership model (every non-system schema is UDB's).
    /// Requires explicit `--yes` flag to guard against accidental runs.
    AdminResetDb {
        /// Must be true (pass `--yes`) or the command exits 1 without touching the DB.
        confirmed: bool,
    },
    /// Sync db_ops/migrations (and db_ops/bootstrap) with the current proto AST.
    ///
    /// - Creates `db_ops/{migrations,seeds,bootstrap}` at sibling level if absent.
    /// - If migrations is empty: writes baseline SQL (proto is source of truth).
    /// - If migrations is non-empty: double-checksum verification; stale files
    ///   trigger proto-priority refresh artifacts in `db_ops/bootstrap`.
    /// `udb plan sign`: one approver signs an exported plan with their own key.
    PlanSign {
        plan: String,
        approver: String,
        role: String,
        reason: String,
        out: String,
    },
    /// `udb plan seal`: check the signatures and write the plan `serve` accepts.
    PlanSeal {
        plan: String,
        signatures: Vec<String>,
        out: String,
    },
    SyncMigrations {
        /// When true, refresh db_ops/bootstrap even when all files verify clean.
        force_bootstrap: bool,
        /// Target backend: postgres, qdrant, minio, redis, mongodb, neo4j, clickhouse, all.
        /// Defaults to the `UDB_DB_OPS_BACKEND` env var, or "postgres" if unset.
        backend: Option<String>,
    },
    /// Native auth control-plane CLI over generated authn/authz/apikey RPCs.
    Auth(AuthCommand),
    /// Authz governance CLI over the generated AuthzService RPCs (policy
    /// simulation / "what would change if this bundle shipped").
    Authz(AuthzCommand),
    /// Compliance evidence automation (master-plan 4.4). Drains the durable
    /// audit window into a chain-hashed evidence bundle written through the
    /// storage-service object helpers and emits a machine-readable manifest.
    Compliance(ComplianceCommand),
    /// Declarative operations over files: `udb policy diff|apply`,
    /// `udb identity diff|apply`, `udb data seed`.
    Ops(OpsCommand),
    /// `udb cleanup show|run`: the cleanup settings in force for UDB's own
    /// tables, and one cleanup pass now against the database.
    Cleanup(CleanupCommand),
    /// `udb self verify|install` — release binaries checked against the
    /// release's manifest.json.
    SelfUpdate(SelfCommand),
    /// `udb gen calls`: the client and server files of audio and video calls.
    GenCalls(super::gen_calls::CallsPlan),
    /// `udb gen edge <source> -[REL{prop:type,…}]-> <target> [--package p] [--message M]`
    GenEdge {
        spec: String,
        package: String,
        message: String,
    },
    /// `udb upgrade step-back [--to <checksum>] [--older-version <x.y.z>] [--yes] [--dsn <dsn>]`.
    UpgradeStepBack {
        to: String,
        older_version: String,
        confirmed: bool,
        dsn: String,
    },
    /// `udb upgrade can-start [<proto-root> [<namespace>]] [--dsn <dsn>] [--json]`:
    /// whether this version would start on the database. Changes nothing.
    UpgradeCanStart {
        dsn: String,
        json: bool,
    },
    /// `udb upgrade --check --from X [--to Y] [--repo <dir>] [--dsn <dsn>]`.
    Upgrade {
        check: bool,
        from: String,
        to: String,
        repo: String,
        dsn: String,
    },
    /// Export UDB's embedded proto contract (annotations + broker/service protos)
    /// into a local proto tree, so a project can `import "udb/core/common/v1/
    /// db.proto"` without cloning the repo or depending on a registry. The files
    /// are compiled into the binary, so they always match the running version.
    ProtoExport {
        /// Destination proto root (files land under `<dir>/udb/core/…`).
        /// Defaults to an existing `proto/` dir, or creates `proto/`.
        out_dir: String,
        /// Create-or-merge `buf.yaml` at the project root. On by default;
        /// pass `--no-buf-yaml` to skip touching buf.yaml.
        manage_buf_yaml: bool,
        /// Run UDB proto formatting after export so long field annotations stay
        /// on one physical line.
        format_proto: bool,
        /// Permission to REWRITE an existing buf.yaml. Creating one that is
        /// absent needs no consent - nothing is lost. Merging into one the
        /// project already wrote drops its comments (a YAML round-trip cannot
        /// keep them), so that requires `--yes`.
        confirmed: bool,
    },
    /// Format exported proto files so long UDB field annotations stay on one
    /// physical line. This is intentionally narrower than `buf format`.
    ProtoFmt {
        /// Proto file or directory to format. Defaults to `proto`.
        root: String,
        /// Do not write files; exit 2 when formatting would change output.
        check: bool,
    },
    /// Generate the per-language SDK client/robustness layer from the embedded
    /// proto RPC manifest (descriptor set = source of truth) and the editable
    /// `sdk-templates/<lang>/` templates. `manifest` dumps the RPC surface as
    /// JSON; `list-langs` prints which template dirs are available.
    /// Rewrite persisted enum values in a text column to one stored form,
    /// batched + idempotent, with a dry-run histogram. `--to full` (the default)
    /// rewrites short tokens to full proto value names, for a column whose
    /// enum_values (and so its CHECK) list full names; `--to short` rewrites to
    /// the value without the enum's common prefix.
    MigrateEnumTokens {
        entity: String,
        column: String,
        dry_run: bool,
        batch: i64,
        /// `true` for `--to short`; `false` (the default) rewrites to full names.
        to_short: bool,
    },
    Sdk {
        action: SdkAction,
        /// Language to generate for, or `all`. Defaults to `all`.
        lang: String,
        /// `diff` only: the committed generated file to byte-compare against.
        against: String,
        /// Template root. Defaults to `sdk-templates`.
        templates_dir: String,
        /// SDK output root. Defaults to `sdk`.
        out_dir: String,
        /// RPC-manifest selectors applied before rendering (`generate` only).
        selector: SdkSelector,
    },
    /// ORM ergonomics (master-plan 10.5): generate typed entity/repository
    /// models from the embedded proto descriptor set. This REUSES the SDK
    /// generation machinery (`sdk_gen::run_orm_scaffold` → the same FSM/template
    /// pipeline as `udb sdk generate`) — it is NOT a second generator — and
    /// surfaces the `udb plan` / `udb sync-migrations` → model-generation path.
    Orm {
        action: OrmAction,
        /// Language to generate models for, or `all`. Defaults to `all`.
        lang: String,
        /// Optional entity FQN (`pkg.Message`) or short message name to scope
        /// generation to a single entity. `None` generates every entity.
        entity: Option<String>,
        /// Template root. Defaults to `sdk-templates`.
        templates_dir: String,
        /// Output root. Defaults to `sdk`.
        out_dir: String,
    },
    /// Inspect and lint the descriptor-derived native service contract, and
    /// drive the native-service app lifecycle (add/remove/generate/doctor/smoke).
    Native {
        action: NativeAction,
        /// Service IDs / aliases passed positionally (lifecycle actions).
        services: Vec<String>,
        /// Output directory for the `.udb/` manifest + generated files.
        out_dir: String,
        /// Target SDK language for generated client-factory snippets.
        lang: Option<String>,
        /// Target framework hint for generated snippets.
        framework: String,
        /// Emit machine-readable JSON where supported (e.g. `native list --json`).
        json: bool,
        /// Skip interactive guards / proceed non-interactively.
        confirmed: bool,
        /// Path to the committed contract baseline (`--baseline`) for
        /// `contract-diff` / `contract-baseline`.
        baseline: String,
    },
    /// Scaffold a minimal app integration wiring the `UdbProject` facade for the
    /// selected native services into `--out`.
    AppInit {
        lang: String,
        framework: String,
        services: Vec<String>,
        tenant: String,
        project: String,
        auth: String,
        out_dir: String,
        package_manager: String,
        confirmed: bool,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InitArgs {
    pub tui: bool,
    pub no_tui: bool,
    pub confirmed: bool,
    pub force: bool,
    pub revert: bool,
    pub config: Option<String>,
    pub json_plan: bool,
    pub dry_run: bool,
    pub profile: Option<String>,
    pub framework: Option<String>,
    pub backends: Vec<String>,
    pub native_services: Vec<String>,
    pub features: Vec<String>,
    pub proto_strategy: Option<String>,
}

/// RPC-manifest selectors for `udb sdk generate`. Default (all `None`/`false`)
/// preserves the historical "render every RPC" behavior exactly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SdkSelector {
    /// `--surface <public|control_plane|peer>`.
    pub surface: Option<String>,
    /// `--service <id,...>` — comma list of native/logical service IDs.
    pub services: Vec<String>,
    /// `--native-services` — restrict to RPCs that carry a `native_service_id`.
    pub native_only: bool,
    /// `--include-deps` — also pull in services a selected service depends on.
    pub include_deps: bool,
    /// `--strict-server-capabilities` — drop RPCs lacking required backends.
    pub strict_server_capabilities: bool,
    /// `--project-proto <dir>` — generate typed entity code for the CONSUMER's own
    /// `.proto` tree (parsed for `pg_table`/`pg_column`-style annotations) instead
    /// of only UDB's embedded entities. The RPC surface stays UDB's; only the
    /// entity manifest is sourced from the consumer protos.
    pub project_proto: Option<String>,
    /// `--go-package <name>` — Go package name for the generated typed-entity
    /// marshalling file (B3). Defaults to `udbentities`. Only used with
    /// `--project-proto` + Go.
    pub go_package: Option<String>,
    /// `--entities-only` — write only the `udb_entities_gen.{go,ts,py}` entity file,
    /// not the language's templated client tree. Requires `--project-proto` and
    /// `--lang go`, `ts` or `python`.
    pub entities_only: bool,
    /// `--per-package` — write one entity file per proto package instead of one for
    /// everything (Go, TypeScript, Python); implies the entity files only.
    pub per_package: bool,
    /// `--only <package,...>` — with `--per-package`, regenerate these packages and
    /// leave the files of the others as they are.
    pub only: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SdkAction {
    Generate,
    /// `sdk generate --check` renders the same output without changing it.
    GenerateCheck,
    Manifest,
    ListLangs,
    Init,
    /// W3 (tip 9): regenerate the project-proto entities file in memory and
    /// byte-compare against a committed file — the consumer CI staleness gate.
    Diff,
}

/// Sub-action of `udb orm`. Currently only `scaffold` (model generation), kept
/// as an enum so future ORM ergonomics verbs slot in without changing the
/// dispatch shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrmAction {
    Scaffold,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NativeAction {
    Manifest,
    List,
    Lint,
    Add,
    Remove,
    Generate,
    Doctor,
    Smoke,
    /// Write the embedded `FileDescriptorSet` bytes to stdout (the contract
    /// baseline that `contract-diff` compares against).
    ContractBaseline,
    /// Diff the live descriptor contract against a committed baseline and exit
    /// non-zero on auth/db/sdk/event-breaking or removed changes.
    ContractDiff,
    /// Emit a Markdown native-service table generated from the descriptor (docs
    /// are descriptor-driven, not hand-maintained).
    Docs,
}

pub(crate) enum AuthCommand {
    PrincipalList {
        tenant_id: String,
    },
    IdentityLink {
        user_id: String,
        provider_id: String,
        subject: String,
    },
    SessionRevoke {
        session_id: String,
        principal_id: String,
        all_for_principal: bool,
    },
    /// `udb auth user create`: a person with a temporary password they must replace
    /// at the first sign-in.
    UserCreate {
        username: String,
        email: String,
        phone: String,
        full_name: String,
        password_file: String,
        tenant: String,
        project: String,
        reason: String,
    },
    /// `udb auth user disable|enable|deactivate --user <uuid> [--reason <r>]`:
    /// ChangeUserStatus. disable = SUSPENDED and deactivate = DEACTIVATED (both
    /// refuse sign-in and end every session); enable = ACTIVE and clears the
    /// failed-sign-in lock. The user row and its audit history are kept.
    UserStatus {
        user_id: String,
        action: String,
        reason: String,
    },
    /// `udb auth user erase --user <uuid> [--confirm <uuid> --reason <r>]
    /// [--delete-files]`: EraseUser. Without --confirm it only reports.
    UserErase {
        user_id: String,
        confirm: String,
        reason: String,
        delete_files: bool,
    },
    ApiKeyCreate {
        owner_id: String,
        name: String,
        scopes: Vec<String>,
        /// `--out <file>`: where the one-time key is written, owner-only.
        out: String,
    },
    /// UDB-AUTH-009: offline API-key rotation/reconciliation the CLI lacked.
    ApiKeyRevoke {
        key_prefix: String,
    },
    ApiKeyList {
        owner_id: String,
    },
    /// `udb auth api-key rotate --key-id <prefix|uuid> [--overlap-seconds <n>]
    /// --out <file>`: a new secret under a successor key. The old key ends at
    /// once, or after the overlap.
    ApiKeyRotate {
        key_id: String,
        /// `None` = the flag was not a whole number.
        overlap_seconds: Option<u32>,
        reason: String,
        out: String,
    },
    /// `udb auth api-key update --key-id <prefix|uuid> --scope <s>...`: review a key's
    /// scopes against its service account's CURRENT grant without reissuing
    /// the secret (adds a scope the grant now holds; re-pins the key).
    ApiKeyUpdate {
        key_id: String,
        scopes: Vec<String>,
    },
    /// urgent_fix #20: OFFLINE root bootstrap. Creates an initial verified user
    /// directly against the database (constructing the authn service in-process,
    /// bypassing the PEP-fronted internal listener — the same path the live tests
    /// use), so a fresh deployment has a first credential to `Authenticate` with.
    /// This is the only way to mint the first principal without an existing one.
    Bootstrap {
        username: String,
        email: String,
        password: String,
        /// Read the password from this owner-only file instead of the command line,
        /// where every user of the host can see it.
        password_file: String,
        tenant: String,
        project: String,
        /// Direct-Postgres operator trust only: add the system/global reserved
        /// platform role. The dispatcher rejects this when served bootstrap is
        /// enabled, so no listener-reachable bootstrap can mint it.
        platform_admin: bool,
    },
    /// fix_plan §2.3: migrate legacy profile-attribute service grants into the
    /// typed durable `service_account_grants` table (offline, deterministic).
    MigrateGrants {
        dry_run: bool,
    },
    /// `udb auth signing-key list|rotate|retire`: the JWT signing keys, offline
    /// against the database; running brokers follow without a restart.
    SigningKeyList,
    SigningKeyRotate {
        /// Seconds the replaced key still verifies; 0 = the access-token lifetime.
        /// `None` = the flag was not a number.
        grace_seconds: Option<u64>,
        reason: String,
    },
    SigningKeyRetire {
        key_id: String,
        reason: String,
    },
    /// `udb auth service-account create`: CreateUser with the SERVICE_ACCOUNT
    /// kind, then ChangeUserStatus to ACTIVE, over the native Authn API.
    ServiceAccountCreate {
        tenant_id: String,
        username: String,
        email: String,
        password_env: String,
        password_file: String,
        project_id: String,
        reason: String,
    },
    /// `udb auth service-account activate`: PENDING_VERIFICATION to ACTIVE for a
    /// service account that already exists. Never applies to a person.
    ServiceAccountActivate {
        tenant_id: String,
        user_id: String,
        reason: String,
    },
    /// `udb auth service-account set-password`: set an existing service account's
    /// password (SetServiceAccountPassword). Never applies to a person.
    ServiceAccountSetPassword {
        tenant_id: String,
        user_id: String,
        password_env: String,
        password_file: String,
        reason: String,
    },
    /// Typed-grant management through the authenticated native Authn API.
    GrantCreate {
        tenant_id: String,
        user_id: String,
        service_identity: String,
        project_id: String,
        scopes: Vec<String>,
        reason: String,
    },
    GrantGet {
        tenant_id: String,
        user_id: String,
    },
    GrantList {
        tenant_id: String,
    },
    GrantReplace {
        tenant_id: String,
        user_id: String,
        scopes: Vec<String>,
        project_id: String,
        reason: String,
        expected_revision: i64,
    },
    /// `udb auth grant transfer --tenant <uuid> --from <account> --to <account>
    ///   --expected-revision <n> [--reason <text>]` — the one explicit way to
    /// move a grant (and its service identity) to another service account.
    GrantTransfer {
        tenant_id: String,
        from_user_id: String,
        to_user_id: String,
        expected_revision: i64,
        reason: String,
    },
    GrantRotateIdentity {
        tenant_id: String,
        user_id: String,
        new_service_identity: String,
        reason: String,
        expected_revision: i64,
    },
    GrantRevoke {
        tenant_id: String,
        user_id: String,
        reason: String,
    },
    /// `udb auth membership create --target-tenant <uuid> | --all-children
    ///   --user <service account> --home-tenant <uuid> [--project <id>]
    ///   --scope <s>... --reason <text> [--expires-in-days <n>] [--replace]`:
    /// approve a service account homed in another tenant to act in the target
    /// tenant (an admin of the target, of its direct parent, or a platform
    /// admin). `--all-children` approves it in every direct child tenant of the
    /// caller's tenant in one pass; `--replace` supersedes a standing approval.
    MembershipCreate {
        target_tenant_id: String,
        all_children: bool,
        user_id: String,
        home_tenant_id: String,
        project_id: String,
        scopes: Vec<String>,
        reason: String,
        expires_in_days: u64,
        replace: bool,
    },
    /// `udb auth membership list --target-tenant <uuid>`.
    MembershipList {
        target_tenant_id: String,
    },
    /// `udb auth membership revoke --target-tenant <uuid> --membership <id>
    ///   --reason <text>`.
    MembershipRevoke {
        target_tenant_id: String,
        membership_id: String,
        reason: String,
    },
    /// mTLS certificate-binding management through the authenticated native API.
    CertBindingCreate {
        tenant_id: String,
        user_id: String,
        selector_kind: String,
        selector_value: String,
        scope_subset: Vec<String>,
        not_before_unix: u64,
        not_after_unix: u64,
        reason: String,
    },
    CertBindingList {
        tenant_id: String,
    },
    CertBindingRevoke {
        tenant_id: String,
        binding_id: String,
        reason: String,
    },
    /// Legacy `role bind --user <id> --role <role-UUID>`: a `user_roles` row via
    /// AssignRole. Needs a Role row (`auth role create`) for the role UUID.
    RoleBind {
        user_id: String,
        role_id: String,
        domain: String,
        assigned_by: String,
    },
    /// `role bind --principal <id> --role <role-code> --tenant <uuid>`: the
    /// PutRoleBinding grouping tuple the data-plane enforcer reads — the binding
    /// role-gated policies (`udb policy apply`) are matched against. Works for users and service
    /// accounts alike; the role is the bare code (`app_rw`, `svc_billing`).
    RoleBindingPut {
        principal: String,
        role: String,
        tenant: String,
        project: String,
        expires_at_unix: i64,
    },
    /// `role unbind`: re-puts the same binding already expired, which the
    /// enforcer snapshot skips (there is no delete-binding RPC).
    RoleUnbind {
        principal: String,
        role: String,
        tenant: String,
        project: String,
    },
    RoleCreate {
        code: String,
        name: String,
        description: String,
        tenant: String,
        project: String,
        /// What a person with this role may call.
        scopes: Vec<String>,
    },
    RoleList {
        domain: String,
        include_inactive: bool,
    },
    RoleAssignments {
        user_id: String,
        domain: String,
    },
    /// `role revoke`: end a `role assignments` entry via RevokeRole, named by its
    /// id or by user and role UUID.
    RoleRevoke {
        user_id: String,
        role_id: String,
        assignment_id: String,
        reason: String,
    },
    RelationPut {
        subject: String,
        relation: String,
        object: String,
        tenant: String,
        project: String,
    },
    PolicyPut {
        subject: String,
        role: String,
        action: String,
        resource: String,
        effect: String,
        tenant: String,
        project: String,
    },
    PolicyLint,
    /// `udb auth login --username <u> --password-file <path> [--tenant <t>]
    /// [--project <p>] [--out <file>] [--addr <host:port>]`: sign in through
    /// AuthnService.Login and write the access token to an owner-only file, or
    /// print it when `--out` is omitted. The password is read from the file only.
    Login {
        username: String,
        password_file: String,
        tenant: String,
        project: String,
        out: String,
        addr: String,
    },
}

/// `udb authz …` governance subcommands. Currently a single verb — policy
/// simulation — which calls the server-side `AuthzService.SimulatePolicy` model.
pub(crate) enum AuthzCommand {
    /// `udb authz simulate --bundle <path> [--draft <id>] [--tenant <t>]
    ///   [--project <p>] [--persist] [--policy-version <id>]`
    ///
    /// Loads a candidate policy bundle (policies/bindings/tuples + simulation
    /// `cases`) and/or a stored draft id, asks the server to evaluate every case
    /// against BOTH the active snapshot and the candidate, and renders the
    /// allow/deny diff. The server runs its own policy engine and never mutates
    /// durable state unless `--persist` is given.
    Simulate {
        bundle: String,
        draft_id: String,
        tenant: String,
        project: String,
        persist: bool,
        policy_version_id: String,
    },
    /// `udb authz check --user <id> --object <message type> --action <Rpc>
    ///   [--tenant <uuid>] [--purpose <p>]`
    ///
    /// Asks the broker whether that principal may perform the action on the
    /// object, through the live policy engine (AuthzService.CheckAccess), and
    /// prints the decision. A denial carries the broker's diagnosis: the closest
    /// rule for that action and object and the attribute it fails on.
    Check {
        user: String,
        object: String,
        action: String,
        tenant: String,
        purpose: String,
        /// `--credential <SERVICE_ACCOUNT|BEARER_JWT|SESSION|API_KEY|MTLS>`:
        /// the caller's credential type, checked against the RPC's
        /// `endpoint_security.allowed_credential_types`.
        credential: String,
        /// `--role <code>`: name this role (not the subject) in the grant hint.
        role: String,
        /// `--project <id>` (default `UDB_PROJECT_ID`): the project the
        /// question is asked in; a project-bound rule never matches without it.
        project: String,
        /// `--brief`: only the decision, who was evaluated, the reason and the
        /// next step.
        brief: bool,
    },
    /// `udb authz policy put --tenant <uuid|*> --action <a> --resource <r>
    ///   [--subject <s>] [--role <code>] [--project <p>] [--purpose <p>]
    ///   [--effect ALLOW|DENY] [--priority <n>] [--scope <s>]...
    ///   [--condition k=v]... [--relationship <rel>] [--id <uuid>] [--disabled]`
    ///
    /// One data-plane ABAC rule through AuthzService.PutAuthzPolicy. Without
    /// --id the row id is derived from the rule, so putting the same rule twice
    /// is a no-op.
    PolicyPut(AuthzPolicyRule),
    /// `udb authz policy list --tenant <uuid|*> [--subject <s>] [--object <r>] [--all]`
    /// (AuthzService.ListPolicyRules; `--all` includes inactive rows).
    PolicyList {
        tenant: String,
        subject: String,
        object: String,
        include_inactive: bool,
    },
    /// `udb authz policy delete <policy id> [--tenant <uuid>]`
    /// (AuthzService.DeletePolicyRule, a soft delete).
    PolicyDelete { id: String, tenant: String },
}

/// One rule for `udb authz policy put`, in `udb policy apply`'s vocabulary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AuthzPolicyRule {
    pub(crate) id: String,
    pub(crate) tenant: String,
    pub(crate) project: String,
    pub(crate) subject: String,
    pub(crate) role: String,
    pub(crate) action: String,
    pub(crate) resource: String,
    pub(crate) purpose: String,
    pub(crate) effect: String,
    pub(crate) priority: String,
    pub(crate) relationship: String,
    pub(crate) required_scopes: Vec<String>,
    /// Raw `--condition key=value` values, checked when the command runs.
    pub(crate) conditions: Vec<String>,
    pub(crate) enabled: bool,
}

/// `udb self verify [--version X] [--tier full] [--file <path>] [--manifest <path>]`
/// and `udb self install --version X [--tier full] [--to <path>]`.
pub(crate) struct SelfCommand {
    pub(crate) install: bool,
    pub(crate) version: String,
    pub(crate) tier: String,
    pub(crate) file: String,
    pub(crate) manifest: String,
    pub(crate) to: String,
}

/// File-driven operations: each reads a declared state, shows the difference
/// from the live state, and (with `apply`) reconciles it.
pub(crate) enum OpsCommand {
    /// `udb policy diff|apply -f <policies.(json|yaml)> --tenant <uuid>
    ///   [--overlay <file>]... [--dsn <postgres-dsn>] [--by <name>]`
    Policy {
        apply: bool,
        file: String,
        overlays: Vec<String>,
        tenant: String,
        dsn: String,
        changed_by: String,
        /// `--allow-policy-removal <id>` (repeatable): the rules an apply may
        /// remove because the file no longer declares them.
        removals: Vec<String>,
        /// `--additive`: only add the declared rules that are missing; never
        /// remove or change another rule (rules the file omits are kept).
        additive: bool,
    },
    /// `udb policy export --tenant <uuid|*> [--dsn <postgres-dsn>] [-o <file>]`:
    /// the tenant's live rules as a policy file `udb policy apply` reads.
    PolicyExport {
        tenant: String,
        dsn: String,
        out: String,
    },
    /// `udb identity diff|apply -f <identities.(yaml|json)> [--tenant <uuid>]
    ///   [--allow-transfer] [--allow-binding-removal]`
    Identity {
        apply: bool,
        file: String,
        tenant: String,
        allow_transfer: bool,
        allow_binding_removal: bool,
    },
    /// `udb projection status|backfill <message type> [--project <id>]
    ///   [--limit <rows>]`
    Projection {
        backfill: bool,
        message_type: String,
        project: String,
        limit: i32,
    },
    /// `udb events tail <topic pattern> [--since <event id>] [--decode] [--max <n>]`
    EventsTail {
        topic_pattern: String,
        since: String,
        decode: bool,
        max: u64,
    },
    /// `udb migrate storage --bucket <b> --tenant <uuid> [--prefix p] [--limit n] [--dry-run]`
    MigrateStorage {
        bucket: String,
        tenant: String,
        prefix: String,
        limit: usize,
        dry_run: bool,
    },
    /// `udb resources list --backend <qdrant|neo4j|…>`
    ResourcesList { backend: String },
    /// `udb up [-f udb.yaml] [--project <id>] [--tenant <uuid>] [--dsn <dsn>]
    ///   [--proto <dir>] [--dry-run] [--yes] [--approve <run-id>]
    ///   [--allow-transfer] [--json]` — take a project from its protos to a
    /// served catalog, then reconcile its declared policies, identities,
    /// embedding sources and seed data.
    Up(super::up::UpOptions),
    /// `udb subject purge <subject id> [--reason <r>] [--dry-run] [--receipt-out <file>]`
    SubjectPurge {
        subject: String,
        reason: String,
        dry_run: bool,
        receipt_out: String,
    },
    /// `udb data seed -f <seed.(yaml|json)> [--tenant <uuid>] [--project <id>]
    ///   [--dry-run] [--overwrite]`
    DataSeed {
        file: String,
        tenant: String,
        project: String,
        dry_run: bool,
        overwrite: bool,
    },
    /// `udb schema change [-f udb.yaml] [--yes] [--rehearse …]`
    SchemaChange(Box<super::schema_change::SchemaChangeOptions>),
    /// `udb schema drop-copy --copy-server <dsn> --database <name>`
    SchemaDropCopy {
        copy_server: String,
        database: String,
    },
    /// `udb db backup-drill --target-server <dsn> [--dsn <dsn>] [--database <name>]
    ///   [--json]`: back up, restore into a new database, compare, drop it.
    DbBackupDrill {
        options: udb::migration::backup_drill::BackupDrillOptions,
        json: bool,
    },
    /// `udb db check-isolation [--dsn <dsn>] [--proto <dir>] [--tenant-b <id>]
    ///   [--project-b <id>] [--blind-max-mb <n>] [--json]`. `blind_max_mb` is -1
    /// when the flag does not hold a number of megabytes.
    DbCheckIsolation {
        options: udb::migration::tenant_isolation::IsolationOptions,
        proto: String,
        json: bool,
    },
    /// `udb db prepare-sql [--proto <dir>] [--role <name>] [--database <name>]`:
    /// the SQL a database administrator runs before the first start.
    DbPrepareSql {
        proto: String,
        role: String,
        database: String,
    },
}

/// `udb compliance …` subcommands. Currently a single verb — `evidence` —
/// which exports the durable auth-audit window (the relation owned by the
/// auth_service `PostgresAuditLogSink`) into a chain-hashed JSONL evidence
/// bundle, writes it through the storage-service object helpers, and renders a
/// machine-readable manifest.
pub(crate) enum ComplianceCommand {
    /// `udb compliance evidence [--since <rfc3339>] [--until <rfc3339>]
    ///   [--tenant <id>] [--backend <s3|minio>] [--bucket <name>]
    ///   [--prefix <key-prefix>] [--project <id>] [--limit <n>]
    ///   [--out <local-manifest-path>] [--dry-run]`
    Evidence {
        since: String,
        until: String,
        tenant: String,
        backend: String,
        bucket: String,
        prefix: String,
        project: String,
        limit: i64,
        out: String,
        dry_run: bool,
    },
    /// `udb compliance verify-receipt -f <receipt.jws|-> [--public-key <pem>]`
    VerifyReceipt { file: String, public_key: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DevAction {
    Up,
    Down,
    Logs,
    Status,
    Reset,
    Smoke,
}

impl DevAction {
    pub(crate) fn parse(value: Option<&str>) -> Result<Self, String> {
        match value.unwrap_or("up") {
            "up" | "start" => Ok(Self::Up),
            "down" | "stop" => Ok(Self::Down),
            "logs" => Ok(Self::Logs),
            "status" | "ps" => Ok(Self::Status),
            "reset" => Ok(Self::Reset),
            "smoke" | "test" => Ok(Self::Smoke),
            other => Err(format!(
                "unknown dev action '{other}'{}; known: {}",
                did_you_mean(other, DEV_ACTIONS),
                DEV_ACTIONS.join(", ")
            )),
        }
    }
}

const DEV_ACTIONS: &[&str] = &[
    "up/start",
    "down/stop",
    "logs",
    "status/ps",
    "reset",
    "smoke/test",
];

const SDK_ACTIONS: &[&str] = &[
    "generate",
    "init/doctor/preflight",
    "manifest",
    "list-langs/languages",
    "diff",
];

const ORM_ACTIONS: &[&str] = &["scaffold"];

const NATIVE_ACTIONS: &[&str] = &[
    "manifest",
    "list",
    "lint",
    "add",
    "remove/rm",
    "generate/gen",
    "doctor",
    "smoke",
    "contract-baseline",
    "contract-diff",
    "docs",
];

fn invalid_usage(message: impl Into<String>) -> Command {
    Command::InvalidUsage {
        message: message.into(),
    }
}

/// Levenshtein edit distance over chars. Inputs are CLI tokens (a few chars),
/// so the simple two-row DP is more than fast enough.
fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0usize; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        curr[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

/// Append a `; did you mean '<token>'?` hint when `input` is a near-miss of a
/// known token. `candidates` are the display forms used in the `known:` list
/// (e.g. `"remove/rm"`, `"proto export"`); they are split on `/` and spaces into
/// atomic tokens so the suggestion is a single word. Only suggests when the best
/// match is within edit distance 1..=2 (so an exact match — the auth fall-through
/// case where `input` already equals a known token — yields no spurious hint).
fn did_you_mean(input: &str, candidates: &[&str]) -> String {
    let best = candidates
        .iter()
        .flat_map(|c| c.split(['/', ' ']))
        .filter(|atom| !atom.is_empty())
        .map(|atom| (atom, edit_distance(input, atom)))
        .filter(|(_, d)| (1..=2).contains(d))
        .min_by_key(|(_, d)| *d)
        .map(|(atom, _)| atom);
    match best {
        Some(atom) => format!("; did you mean '{atom}'?"),
        None => String::new(),
    }
}

/// Parse the `auth …` subcommand grammar.
///
/// Returns the parsed [`AuthCommand`] together with the number of leading
/// positional tokens consumed (always 3: `auth <noun> <verb>`), so the caller
/// can advance its `offset` exactly as the inline match used to. Returns `None`
/// for any unrecognized `auth …` shape, letting the caller fall through to the
/// default command.
fn parse_auth_subcommand(args: &[String]) -> Option<(AuthCommand, usize)> {
    let has_flag = |flag: &str| -> bool { args.iter().any(|a| a == flag) };
    let flag_value = |flag: &str| -> Option<String> {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
    };
    let flag_values = |flag: &str| -> Vec<String> {
        args.windows(2)
            .filter(|w| w[0] == flag)
            .map(|w| w[1].clone())
            .collect()
    };

    let noun = args.get(1).map(|value| value.as_str());
    let verb = args.get(2).map(|value| value.as_str());
    let command = match (noun, verb) {
        (Some("principal"), Some("list")) => AuthCommand::PrincipalList {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
        },
        (Some("identity"), Some("link")) => AuthCommand::IdentityLink {
            user_id: flag_value("--user").unwrap_or_default(),
            provider_id: flag_value("--provider").unwrap_or_default(),
            subject: flag_value("--subject").unwrap_or_default(),
        },
        (Some("user"), Some("create")) => AuthCommand::UserCreate {
            username: flag_value("--username").unwrap_or_default(),
            email: flag_value("--email").unwrap_or_default(),
            phone: flag_value("--phone").unwrap_or_default(),
            full_name: flag_value("--name").unwrap_or_default(),
            password_file: flag_value("--password-file").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("user"), Some(action @ ("disable" | "enable" | "deactivate"))) => {
            AuthCommand::UserStatus {
                user_id: flag_value("--user").unwrap_or_default(),
                action: action.to_string(),
                reason: flag_value("--reason").unwrap_or_default(),
            }
        }
        (Some("user"), Some("erase")) => AuthCommand::UserErase {
            user_id: flag_value("--user").unwrap_or_default(),
            confirm: flag_value("--confirm").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
            delete_files: has_flag("--delete-files"),
        },
        (Some("session"), Some("revoke")) => AuthCommand::SessionRevoke {
            session_id: flag_value("--session").unwrap_or_default(),
            principal_id: flag_value("--principal").unwrap_or_default(),
            all_for_principal: has_flag("--all-for-principal"),
        },
        (Some("api-key"), Some("create")) => AuthCommand::ApiKeyCreate {
            owner_id: flag_value("--owner").unwrap_or_default(),
            name: flag_value("--name").unwrap_or_default(),
            scopes: flag_values("--scope"),
            out: flag_value("--out").unwrap_or_default(),
        },
        (Some("api-key"), Some("revoke")) => AuthCommand::ApiKeyRevoke {
            key_prefix: flag_value("--key").unwrap_or_default(),
        },
        (Some("api-key"), Some("list")) => AuthCommand::ApiKeyList {
            owner_id: flag_value("--owner").unwrap_or_default(),
        },
        (Some("api-key"), Some("rotate")) => AuthCommand::ApiKeyRotate {
            key_id: flag_value("--key-id").unwrap_or_default(),
            overlap_seconds: match flag_value("--overlap-seconds") {
                Some(value) => value.trim().parse::<u32>().ok(),
                None => Some(0),
            },
            reason: flag_value("--reason").unwrap_or_default(),
            out: flag_value("--out").unwrap_or_default(),
        },
        (Some("api-key"), Some("update")) => AuthCommand::ApiKeyUpdate {
            key_id: flag_value("--key-id").unwrap_or_default(),
            scopes: flag_values("--scope"),
        },
        (Some("signing-key"), Some("list")) => AuthCommand::SigningKeyList,
        (Some("signing-key"), Some("rotate")) => AuthCommand::SigningKeyRotate {
            grace_seconds: match flag_value("--grace-seconds") {
                Some(value) => value.trim().parse::<u64>().ok().filter(|secs| *secs > 0),
                None => Some(0),
            },
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("signing-key"), Some("retire")) => AuthCommand::SigningKeyRetire {
            key_id: flag_value("--key-id").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("migrate-grants"), _) => AuthCommand::MigrateGrants {
            dry_run: has_flag("--dry-run"),
        },
        (Some("service-account"), Some("create")) => AuthCommand::ServiceAccountCreate {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            username: flag_value("--username").unwrap_or_default(),
            email: flag_value("--email").unwrap_or_default(),
            password_env: flag_value("--password-env").unwrap_or_default(),
            password_file: flag_value("--password-file").unwrap_or_default(),
            project_id: flag_value("--project").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("service-account"), Some("activate")) => AuthCommand::ServiceAccountActivate {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("service-account"), Some("set-password")) => AuthCommand::ServiceAccountSetPassword {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            password_env: flag_value("--password-env").unwrap_or_default(),
            password_file: flag_value("--password-file").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("grant"), Some("create")) => AuthCommand::GrantCreate {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            service_identity: flag_value("--identity").unwrap_or_default(),
            project_id: flag_value("--project").unwrap_or_default(),
            scopes: flag_values("--scope"),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("grant"), Some("get")) => AuthCommand::GrantGet {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
        },
        (Some("grant"), Some("list")) => AuthCommand::GrantList {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
        },
        (Some("grant"), Some("replace")) => AuthCommand::GrantReplace {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            scopes: flag_values("--scope"),
            project_id: flag_value("--project").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
            // Unparseable/missing ⇒ 0, which the dispatcher rejects with a
            // typed "--expected-revision is required" error (revisions start
            // at 1, so 0 can never be a real CAS target).
            expected_revision: flag_value("--expected-revision")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(0),
        },
        (Some("grant"), Some("transfer")) => AuthCommand::GrantTransfer {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            from_user_id: flag_value("--from").unwrap_or_default(),
            to_user_id: flag_value("--to").unwrap_or_default(),
            expected_revision: flag_value("--expected-revision")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(0),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("grant"), Some("revoke")) => AuthCommand::GrantRevoke {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("membership"), Some("create")) => AuthCommand::MembershipCreate {
            target_tenant_id: flag_value("--target-tenant").unwrap_or_default(),
            all_children: has_flag("--all-children"),
            user_id: flag_value("--user").unwrap_or_default(),
            home_tenant_id: flag_value("--home-tenant").unwrap_or_default(),
            project_id: flag_value("--project").unwrap_or_default(),
            scopes: flag_values("--scope"),
            reason: flag_value("--reason").unwrap_or_default(),
            // Unparseable ⇒ 0, which the dispatcher refuses by name.
            expires_in_days: flag_value("--expires-in-days")
                .map(|value| value.trim().parse::<u64>().unwrap_or(0))
                .unwrap_or(365),
            replace: has_flag("--replace"),
        },
        (Some("membership"), Some("list")) => AuthCommand::MembershipList {
            target_tenant_id: flag_value("--target-tenant").unwrap_or_default(),
        },
        (Some("membership"), Some("revoke")) => AuthCommand::MembershipRevoke {
            target_tenant_id: flag_value("--target-tenant").unwrap_or_default(),
            membership_id: flag_value("--membership").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("grant"), Some("rotate-identity")) => AuthCommand::GrantRotateIdentity {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            new_service_identity: flag_value("--identity").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
            expected_revision: flag_value("--expected-revision")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(0),
        },
        (Some("cert-binding"), Some("create")) => AuthCommand::CertBindingCreate {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            user_id: flag_value("--user").unwrap_or_default(),
            selector_kind: flag_value("--selector-kind").unwrap_or_default(),
            selector_value: flag_value("--selector-value").unwrap_or_default(),
            scope_subset: flag_values("--scope"),
            not_before_unix: flag_value("--not-before-unix")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(0),
            not_after_unix: flag_value("--not-after-unix")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(0),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("cert-binding"), Some("list")) => AuthCommand::CertBindingList {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
        },
        (Some("cert-binding"), Some("revoke")) => AuthCommand::CertBindingRevoke {
            tenant_id: flag_value("--tenant").unwrap_or_default(),
            binding_id: flag_value("--binding").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("bootstrap"), Some("user")) => AuthCommand::Bootstrap {
            username: flag_value("--username").unwrap_or_else(|| "admin".to_string()),
            email: flag_value("--email").unwrap_or_else(|| "admin@example.com".to_string()),
            password: flag_value("--password").unwrap_or_default(),
            password_file: flag_value("--password-file").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_else(|| "acme".to_string()),
            project: flag_value("--project").unwrap_or_else(|| "default".to_string()),
            platform_admin: has_flag("--platform-admin"),
        },
        // `--user` selects the legacy AssignRole form (role UUID); everything
        // else is the binding form role-gated policies are matched against.
        (Some("role"), Some("bind")) if has_flag("--user") && !has_flag("--principal") => {
            AuthCommand::RoleBind {
                user_id: flag_value("--user").unwrap_or_default(),
                role_id: flag_value("--role").unwrap_or_default(),
                domain: flag_value("--domain").unwrap_or_default(),
                assigned_by: flag_value("--by").unwrap_or_default(),
            }
        }
        (Some("role"), Some("bind")) => AuthCommand::RoleBindingPut {
            principal: flag_value("--principal").unwrap_or_default(),
            role: flag_value("--role").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            expires_at_unix: flag_value("--expires-at-unix")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(0),
        },
        (Some("role"), Some("unbind")) => AuthCommand::RoleUnbind {
            principal: flag_value("--principal").unwrap_or_default(),
            role: flag_value("--role").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
        },
        (Some("role"), Some("create")) => AuthCommand::RoleCreate {
            code: flag_value("--code").unwrap_or_default(),
            name: flag_value("--name").unwrap_or_default(),
            description: flag_value("--description").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            scopes: flag_values("--scope"),
        },
        (Some("role"), Some("list")) => AuthCommand::RoleList {
            domain: flag_value("--domain").unwrap_or_default(),
            include_inactive: has_flag("--all"),
        },
        (Some("role"), Some("assignments")) => AuthCommand::RoleAssignments {
            user_id: flag_value("--user").unwrap_or_default(),
            domain: flag_value("--domain").unwrap_or_default(),
        },
        (Some("role"), Some("revoke")) => AuthCommand::RoleRevoke {
            user_id: flag_value("--user").unwrap_or_default(),
            role_id: flag_value("--role").unwrap_or_default(),
            assignment_id: flag_value("--assignment").unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
        },
        (Some("relation"), Some("put")) => AuthCommand::RelationPut {
            subject: flag_value("--subject").unwrap_or_default(),
            relation: flag_value("--relation").unwrap_or_default(),
            object: flag_value("--object").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
        },
        (Some("policy"), Some("put")) => AuthCommand::PolicyPut {
            subject: flag_value("--subject").unwrap_or_default(),
            role: flag_value("--role").unwrap_or_default(),
            action: flag_value("--action").unwrap_or_default(),
            resource: flag_value("--resource").unwrap_or_default(),
            effect: flag_value("--effect").unwrap_or_else(|| "ALLOW".to_string()),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
        },
        (Some("policy"), Some("lint")) => AuthCommand::PolicyLint,
        (Some("login"), _) => AuthCommand::Login {
            username: flag_value("--username").unwrap_or_default(),
            password_file: flag_value("--password-file").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            out: flag_value("--out").unwrap_or_default(),
            addr: flag_value("--addr").unwrap_or_default(),
        },
        _ => return None,
    };
    Some((command, 3))
}

/// Parse the `authz …` subcommand grammar (`authz <verb> [flags]`). Returns the
/// parsed [`AuthzCommand`] and the number of leading positional tokens consumed
/// (always 2: `authz <verb>`). Returns `None` for any unrecognized shape so the
/// caller falls through to InvalidUsage.
fn parse_authz_subcommand(args: &[String]) -> Option<(AuthzCommand, usize)> {
    let has_flag = |flag: &str| -> bool { args.iter().any(|a| a == flag) };
    let flag_value = |flag: &str| -> Option<String> {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
    };
    let command = match args.get(1).map(|value| value.as_str()) {
        Some("simulate") | Some("sim") => AuthzCommand::Simulate {
            bundle: flag_value("--bundle").unwrap_or_default(),
            draft_id: flag_value("--draft").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            persist: has_flag("--persist"),
            policy_version_id: flag_value("--policy-version").unwrap_or_default(),
        },
        Some("check") | Some("explain") => {
            // `udb authz explain <subject> <action> <resource>`: positionals
            // fill whatever the flags leave empty.
            let positional: Vec<String> = args
                .iter()
                .skip(2)
                .take_while(|arg| !arg.starts_with("--"))
                .cloned()
                .collect();
            let pick = |flag: &str, index: usize| {
                flag_value(flag)
                    .or_else(|| positional.get(index).cloned())
                    .unwrap_or_default()
            };
            AuthzCommand::Check {
                user: pick("--user", 0),
                action: pick("--action", 1),
                object: pick("--object", 2),
                tenant: flag_value("--tenant").unwrap_or_default(),
                purpose: flag_value("--purpose").unwrap_or_default(),
                credential: flag_value("--credential").unwrap_or_default(),
                role: flag_value("--role").unwrap_or_default(),
                project: flag_value("--project").unwrap_or_default(),
                brief: has_flag("--brief"),
            }
        }
        // `udb authz policy put|list|delete …`: one data-plane rule at a time.
        Some("policy") => {
            let all_values = |flag: &str| -> Vec<String> {
                args.windows(2)
                    .filter(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .collect()
            };
            let command = match args.get(2).map(String::as_str) {
                Some("put") => AuthzCommand::PolicyPut(AuthzPolicyRule {
                    id: flag_value("--id").unwrap_or_default(),
                    tenant: flag_value("--tenant").unwrap_or_default(),
                    project: flag_value("--project").unwrap_or_default(),
                    subject: flag_value("--subject").unwrap_or_default(),
                    role: flag_value("--role").unwrap_or_default(),
                    action: flag_value("--action").unwrap_or_default(),
                    resource: flag_value("--resource").unwrap_or_default(),
                    purpose: flag_value("--purpose").unwrap_or_default(),
                    effect: flag_value("--effect").unwrap_or_else(|| "ALLOW".to_string()),
                    priority: flag_value("--priority").unwrap_or_default(),
                    relationship: flag_value("--relationship").unwrap_or_default(),
                    required_scopes: all_values("--scope")
                        .iter()
                        .flat_map(|value| split_csv(value))
                        .collect(),
                    conditions: all_values("--condition"),
                    enabled: !has_flag("--disabled"),
                }),
                Some("list") => AuthzCommand::PolicyList {
                    tenant: flag_value("--tenant").unwrap_or_default(),
                    subject: flag_value("--subject").unwrap_or_default(),
                    object: flag_value("--object").unwrap_or_default(),
                    include_inactive: has_flag("--all"),
                },
                Some("delete") => AuthzCommand::PolicyDelete {
                    id: flag_value("--id")
                        .or_else(|| args.get(3).filter(|arg| !arg.starts_with("--")).cloned())
                        .unwrap_or_default(),
                    tenant: flag_value("--tenant").unwrap_or_default(),
                },
                _ => return None,
            };
            return Some((command, 3));
        }
        _ => return None,
    };
    Some((command, 2))
}

/// Parse the `compliance …` subcommand grammar (`compliance <verb> [flags]`).
/// Returns the parsed [`ComplianceCommand`] and the number of leading positional
/// tokens consumed (always 2: `compliance <verb>`). Returns `None` for any
/// unrecognized shape so the caller falls through to InvalidUsage.
fn parse_compliance_subcommand(args: &[String]) -> Option<(ComplianceCommand, usize)> {
    let has_flag = |flag: &str| -> bool { args.iter().any(|a| a == flag) };
    let flag_value = |flag: &str| -> Option<String> {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
    };
    let command = match args.get(1).map(|value| value.as_str()) {
        Some("verify-receipt") => ComplianceCommand::VerifyReceipt {
            file: flag_value("-f")
                .or_else(|| flag_value("--receipt"))
                .unwrap_or_default(),
            public_key: flag_value("--public-key").unwrap_or_default(),
        },
        Some("evidence") | Some("export") => ComplianceCommand::Evidence {
            since: flag_value("--since").unwrap_or_default(),
            until: flag_value("--until").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            backend: flag_value("--backend").unwrap_or_default(),
            bucket: flag_value("--bucket").unwrap_or_default(),
            prefix: flag_value("--prefix").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            limit: flag_value("--limit")
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0),
            out: flag_value("--out").unwrap_or_default(),
            dry_run: has_flag("--dry-run"),
        },
        _ => return None,
    };
    Some((command, 2))
}

/// The rule ids after each `--allow-policy-removal`. A bare flag names none, so
/// the run lists what must be named.
fn policy_removals(args: &[String]) -> Vec<String> {
    args.windows(2)
        .filter(|w| w[0] == "--allow-policy-removal" && !w[1].starts_with('-'))
        .map(|w| w[1].clone())
        .collect()
}

/// Parse `udb policy|identity diff|apply …` and `udb data seed …`. Returns the
/// command and the number of leading positional tokens consumed (2).
fn parse_ops_subcommand(args: &[String]) -> Option<(OpsCommand, usize)> {
    let has_flag = |flag: &str| -> bool { args.iter().any(|a| a == flag) };
    let flag_value = |flag: &str| -> Option<String> {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
    };
    let file = || {
        flag_value("-f")
            .or_else(|| flag_value("--file"))
            .unwrap_or_default()
    };
    let command = match (
        args.first().map(String::as_str),
        args.get(1).map(String::as_str),
    ) {
        (Some("policy"), Some(verb @ ("diff" | "apply"))) => OpsCommand::Policy {
            apply: verb == "apply",
            file: file(),
            overlays: args
                .windows(2)
                .filter(|w| w[0] == "--overlay")
                .map(|w| w[1].clone())
                .collect(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            dsn: flag_value("--dsn").unwrap_or_default(),
            changed_by: flag_value("--by").unwrap_or_default(),
            removals: policy_removals(args),
            additive: has_flag("--additive"),
        },
        (Some("policy"), Some("export")) => OpsCommand::PolicyExport {
            tenant: flag_value("--tenant").unwrap_or_default(),
            dsn: flag_value("--dsn").unwrap_or_default(),
            out: flag_value("-o")
                .or_else(|| flag_value("--out"))
                .unwrap_or_default(),
        },
        (Some("identity"), Some(verb @ ("diff" | "apply"))) => OpsCommand::Identity {
            apply: verb == "apply",
            file: file(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            allow_transfer: has_flag("--allow-transfer"),
            allow_binding_removal: has_flag("--allow-binding-removal"),
        },
        (Some("schema"), Some("change")) => {
            OpsCommand::SchemaChange(Box::new(super::schema_change::SchemaChangeOptions {
                file: file(),
                project: flag_value("--project").unwrap_or_default(),
                tenant: flag_value("--tenant").unwrap_or_default(),
                dsn: flag_value("--dsn").unwrap_or_default(),
                proto: flag_value("--proto").unwrap_or_default(),
                target: flag_value("--target").unwrap_or_default(),
                policies: flag_value("--policies").unwrap_or_default(),
                yes: has_flag("--yes"),
                accept_restore_only: has_flag("--accept-restore-only"),
                json: has_flag("--json"),
                rehearse: has_flag("--rehearse"),
                rehearse_dsn: flag_value("--rehearse-dsn").unwrap_or_default(),
                copy: has_flag("--copy"),
                copy_server: flag_value("--copy-server").unwrap_or_default(),
                copy_free_path: flag_value("--copy-free-path").unwrap_or_default(),
                copy_without_space_check: has_flag("--copy-without-space-check"),
                drop_copy: has_flag("--drop-copy"),
                rehearsal_child: has_flag("--rehearsal-child"),
            }))
        }
        (Some("schema"), Some("drop-copy")) => OpsCommand::SchemaDropCopy {
            copy_server: flag_value("--copy-server").unwrap_or_default(),
            database: flag_value("--database").unwrap_or_default(),
        },
        (Some("db"), Some("backup-drill")) => OpsCommand::DbBackupDrill {
            options: udb::migration::backup_drill::BackupDrillOptions {
                source_dsn: flag_value("--dsn").unwrap_or_default(),
                target_server_dsn: flag_value("--target-server").unwrap_or_default(),
                database: flag_value("--database").unwrap_or_default(),
            },
            json: has_flag("--json"),
        },
        (Some("db"), Some("check-isolation")) => {
            let defaults = udb::migration::tenant_isolation::IsolationOptions::default();
            let blind_max_mb = match flag_value("--blind-max-mb") {
                None => Some(defaults.blind_max_mb),
                Some(value) => value.trim().parse::<i64>().ok().filter(|mb| *mb >= 0),
            };
            OpsCommand::DbCheckIsolation {
                options: udb::migration::tenant_isolation::IsolationOptions {
                    dsn: flag_value("--dsn").unwrap_or_default(),
                    tenant_b: flag_value("--tenant-b").unwrap_or_default(),
                    project_b: flag_value("--project-b").unwrap_or_default(),
                    blind_max_mb: blind_max_mb.unwrap_or(-1),
                },
                proto: flag_value("--proto").unwrap_or_default(),
                json: has_flag("--json"),
            }
        }
        (Some("db"), Some("prepare-sql")) => OpsCommand::DbPrepareSql {
            proto: flag_value("--proto").unwrap_or_default(),
            role: flag_value("--role").unwrap_or_default(),
            database: flag_value("--database").unwrap_or_default(),
        },
        (Some("projection"), Some(verb @ ("status" | "backfill"))) => OpsCommand::Projection {
            backfill: verb == "backfill",
            message_type: args
                .get(2)
                .filter(|value| !value.starts_with("--"))
                .cloned()
                .unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            limit: flag_value("--limit")
                .and_then(|value| value.trim().parse::<i32>().ok())
                .unwrap_or(0),
        },
        (Some("events"), Some("tail")) => OpsCommand::EventsTail {
            topic_pattern: args
                .get(2)
                .filter(|value| !value.starts_with("--"))
                .cloned()
                .unwrap_or_default(),
            since: flag_value("--since").unwrap_or_default(),
            decode: has_flag("--decode"),
            max: flag_value("--max")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(0),
        },
        (Some("up"), _) => OpsCommand::Up(super::up::UpOptions {
            // Empty: `udb.yaml` when it exists. A named file must exist.
            file: file(),
            project: flag_value("--project").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            dsn: flag_value("--dsn").unwrap_or_default(),
            proto: flag_value("--proto").unwrap_or_default(),
            approve: flag_value("--approve").unwrap_or_default(),
            dry_run: has_flag("--dry-run"),
            yes: has_flag("--yes"),
            allow_transfer: has_flag("--allow-transfer"),
            policy_removals: policy_removals(args),
            allow_binding_removal: has_flag("--allow-binding-removal"),
            overwrite_seed: has_flag("--overwrite-seed"),
            accept_restore_only: has_flag("--accept-restore-only"),
            json: has_flag("--json"),
        }),
        (Some("subject"), Some("purge")) => OpsCommand::SubjectPurge {
            subject: args
                .get(2)
                .filter(|value| !value.starts_with("--"))
                .cloned()
                .unwrap_or_default(),
            reason: flag_value("--reason").unwrap_or_default(),
            dry_run: has_flag("--dry-run"),
            receipt_out: flag_value("--receipt-out").unwrap_or_default(),
        },
        (Some("migrate"), Some("storage")) => OpsCommand::MigrateStorage {
            bucket: flag_value("--bucket").unwrap_or_default(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            prefix: flag_value("--prefix").unwrap_or_default(),
            limit: flag_value("--limit")
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(10_000),
            dry_run: has_flag("--dry-run"),
        },
        (Some("resources"), Some("list")) => OpsCommand::ResourcesList {
            backend: flag_value("--backend").unwrap_or_default(),
        },
        (Some("data"), Some("seed")) => OpsCommand::DataSeed {
            file: file(),
            tenant: flag_value("--tenant").unwrap_or_default(),
            project: flag_value("--project").unwrap_or_default(),
            dry_run: has_flag("--dry-run"),
            overwrite: has_flag("--overwrite"),
        },
        _ => return None,
    };
    Some((command, 2))
}

/// Split a comma-separated flag value into trimmed, non-empty tokens.
pub(crate) fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty())
        .collect()
}

/// Flags that consume the following argv token as their value. The positional
/// collector and `collect_positional_services` use this to skip flag values.
pub(crate) const VALUE_FLAGS: &[&str] = &[
    "--server",
    "--client",
    "--server-dir",
    "--client-dir",
    "--key-id",
    "--cleanup-retention",
    "--cleanup-enabled",
    "--cleanup-reclaim",
    "--reclaim",
    "--cleanup-interval",
    "--cleanup-batch",
    "--cleanup-max-size",
    "--cleanup-app-retention",
    "--cleanup-sweep-interval",
    "--cleanup-keep-versions",
    "--cleanup-statement-timeout",
    "--cleanup-sweep-pages",
    "--delegated-allow-audit-window",
    "--delegated-allow-audit-max-tracked",
    "--cdc-journal-retention",
    "--addr",
    "--expires-in-days",
    "--home-tenant",
    "--id",
    "--membership",
    "--priority",
    "--relationship",
    "--target-tenant",
    "-o",
    "--prior",
    "--catalog-id",
    "--emit-approval-plan",
    "--backend",
    "--out",
    "--overlap-seconds",
    "--lang",
    "--entity",
    "--templates",
    "--config",
    "--tenant",
    "--project",
    "--user",
    "--provider",
    "--subject",
    "--session",
    "--principal",
    "--owner",
    "--name",
    "--scope",
    "--role",
    "--domain",
    "--by",
    "--relation",
    "--object",
    "--action",
    "--resource",
    "--effect",
    "--root",
    "--limit",
    "--surface",
    "--service",
    "--services",
    "--project-proto",
    "--go-package",
    "--framework",
    "--auth",
    "--package-manager",
    "--baseline",
    "--profile",
    "--native-service",
    "--feature",
    "--proto-strategy",
    "--bundle",
    "--draft",
    "--policy-version",
    "--emit",
    "--dsn",
    "--since",
    "--until",
    "--bucket",
    "--prefix",
    "-f",
    "--file",
    "--overlay",
    "--by",
    "--from",
    "--to",
    "--tier",
    "--manifest",
    "--policies",
    "--code",
    "--identities",
    "--service-role",
    "--identity",
    "--purpose",
    "--public-key",
    "--receipt",
    "--receipt-out",
    "--repo",
    "--max",
    "--version",
    "--manifest",
    "--plan",
    "--approval",
    "--run-id",
    "--expected-active-catalog-id",
    "--expected-active-manifest-integrity-sha256",
    "--idempotency-key",
    "--target",
    "--timeout-secs",
    "--credential",
    "--proto",
    "--approve",
    "--approver",
    "--signature",
    "--against",
    "--batch",
    "--binding",
    "--column",
    "--description",
    "--email",
    "--expected-revision",
    "--expires-at-unix",
    "--key",
    "--keys-dir",
    "--message",
    "--not-after-unix",
    "--not-before-unix",
    "--package",
    "--password",
    "--password-env",
    "--password-file",
    "--reason",
    "--selector-kind",
    "--selector-value",
    "--username",
    "--database",
    "--rehearse-dsn",
    "--copy-server",
    "--copy-free-path",
    "--target-server",
    "--tenant-b",
    "--project-b",
    "--blind-max-mb",
    "--older-version",
    "--only",
];

/// Collect positional (non-flag) tokens after `start`, skipping any token that
/// is itself a flag or the value consumed by a value-taking flag. Used by the
/// native lifecycle grammar (`udb native add authn authz ...`).
fn collect_positional_services(args: &[String], start: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = start;
    while i < args.len() {
        let arg = args[i].as_str();
        if VALUE_FLAGS.contains(&arg) {
            i += 2; // skip flag and its value
            continue;
        }
        if arg.starts_with("--") {
            i += 1;
            continue;
        }
        out.push(args[i].clone());
        i += 1;
    }
    out
}

pub(crate) fn parse_args(args: &[String]) -> (Command, String, String, String) {
    let mut offset = 0usize;

    // Parse global flags that apply to specific subcommands.
    let has_flag = |flag: &str| -> bool { args.iter().any(|a| a == flag) };
    let flag_value = |flag: &str| -> Option<String> {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
    };
    let flag_values = |flag: &str| -> Vec<String> {
        args.windows(2)
            .filter(|w| w[0] == flag)
            .map(|w| w[1].clone())
            .collect()
    };
    let doctor_output_mode = if has_flag("--human") {
        DoctorOutputMode::Human
    } else {
        DoctorOutputMode::Json
    };
    let with_probes = has_flag("--probe");
    let doctor_enterprise = has_flag("--enterprise");
    let doctor_fix = has_flag("--fix");
    // --prior <path> : load a prior CatalogManifest JSON for drift/plan diffs.
    let prior_manifest_path: Option<String> = flag_value("--prior");
    let _ = prior_manifest_path; // used by Drift/Plan handlers via env fallback below

    let command = match args.first().map(|value| value.as_str()) {
        Some("catalog") if args.get(1).map(String::as_str) == Some("transition") => {
            offset = args.len();
            match super::catalog_transition::parse(args) {
                Ok(command) => Command::CatalogTransition(command),
                Err(message) => Command::InvalidUsage { message },
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("bootstrap")) => {
            offset = 2;
            Command::CatalogBootstrap {
                project: flag_value("--project").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("stage")) => {
            offset = 2;
            Command::CatalogStage {
                project: flag_value("--project").unwrap_or_default(),
                dsn: flag_value("--dsn"),
                idempotency_key: flag_value("--idempotency-key"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("activate")) => {
            offset = 2;
            Command::CatalogActivate {
                project: flag_value("--project").unwrap_or_default(),
                catalog_id: flag_value("--catalog-id").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("rollback")) => {
            offset = 2;
            Command::CatalogRollback {
                project: flag_value("--project").unwrap_or_default(),
                catalog_id: flag_value("--catalog-id").unwrap_or_default(),
                reason: flag_value("--reason").unwrap_or_default(),
                reviewed_run: flag_value("--reviewed-run"),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("show-plan")) => {
            offset = 2;
            Command::CatalogShowPlan {
                run: flag_value("--run").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("restore-receipts")) => {
            offset = 2;
            Command::CatalogRestoreReceipts {
                run: flag_value("--run").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("rebind-target")) => {
            offset = 2;
            Command::CatalogRebindTarget {
                run: flag_value("--run").unwrap_or_default(),
                actor: flag_value("--actor").unwrap_or_default(),
                reason: flag_value("--reason").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("diff")) => {
            offset = 2;
            Command::CatalogDiff {
                project: flag_value("--project").unwrap_or_default(),
                catalog_id: flag_value("--catalog-id").unwrap_or_default(),
                against: flag_value("--against"),
                json: has_flag("--json"),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") if matches!(args.get(1).map(String::as_str), Some("status")) => {
            offset = 2;
            Command::CatalogStatus {
                project: flag_value("--project").unwrap_or_default(),
                dsn: flag_value("--dsn"),
            }
        }
        Some("catalog") => {
            offset = 1;
            Command::Catalog
        }
        Some("dsn") => {
            offset = 1;
            Command::Dsn
        }
        Some("sql") => {
            offset = 1;
            Command::Sql
        }
        Some("plan") if args.get(1).map(String::as_str) == Some("sign") => {
            offset = 2;
            match (
                flag_value("--plan"),
                flag_value("--approver"),
                flag_value("--reason"),
                flag_value("--out"),
            ) {
                (Some(plan), Some(approver), Some(reason), Some(out)) => Command::PlanSign {
                    plan,
                    approver,
                    role: flag_value("--role").unwrap_or_default(),
                    reason,
                    out,
                },
                _ => {
                    invalid_usage("plan sign: --plan, --approver, --reason and --out are required")
                }
            }
        }
        Some("plan") if args.get(1).map(String::as_str) == Some("seal") => {
            offset = 2;
            let signatures = flag_values("--signature");
            match (flag_value("--plan"), flag_value("--out")) {
                (Some(plan), Some(out)) if !signatures.is_empty() => Command::PlanSeal {
                    plan,
                    signatures,
                    out,
                },
                _ => invalid_usage("plan seal: --plan, --signature and --out are required"),
            }
        }
        Some("plan") => {
            offset = 1;
            Command::Plan
        }
        Some("lint") => {
            offset = 1;
            Command::Lint
        }
        Some("check") => {
            offset = 1;
            let flag_value = |flag: &str| -> String {
                args.windows(2)
                    .find(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .unwrap_or_default()
            };
            Command::Check {
                policies: flag_value("--policies"),
                code: flag_value("--code"),
                identities: flag_value("--identities"),
                identity: flag_value("--identity"),
                purpose: flag_value("--purpose"),
                role: flag_value("--role"),
                subject: flag_value("--subject"),
                service_roles: args
                    .windows(2)
                    .filter(|w| w[0] == "--service-role")
                    .map(|w| w[1].clone())
                    .collect(),
                methods: flag_values("--method"),
                tables: flag_values("--table"),
            }
        }
        Some("drift") => {
            offset = 1;
            Command::Drift
        }
        Some("doctor") => {
            offset = 1;
            Command::Doctor {
                output_mode: doctor_output_mode,
                with_probes,
                enterprise: doctor_enterprise,
                dsn: flag_value("--dsn").unwrap_or_default(),
                fix: doctor_fix,
                consumer: has_flag("--consumer"),
                key: flag_value("--key").unwrap_or_default(),
                entity: flag_value("--entity").unwrap_or_default(),
                action: flag_value("--action").unwrap_or_else(|| "Select".to_string()),
            }
        }
        Some("requirements") | Some("requires") => {
            offset = 1;
            Command::Requirements {
                json: has_flag("--json"),
            }
        }
        Some("health-check") | Some("healthcheck") => {
            offset = 1;
            Command::HealthCheck
        }
        Some("verify") => {
            offset = 1;
            Command::Verify {
                live: has_flag("--live"),
                dsn: flag_value("--dsn"),
                json: has_flag("--json"),
            }
        }
        Some("env") if args.get(1).map(String::as_str) == Some("fill") => {
            offset = 2;
            Command::EnvFill {
                file: flag_value("--file").unwrap_or_else(|| ".env".to_string()),
                keys_dir: flag_value("--keys-dir").unwrap_or_else(|| ".udb/keys".to_string()),
                profile: flag_value("--profile"),
                dsn: flag_value("--dsn"),
                yes: has_flag("--yes"),
                check: has_flag("--check"),
                dry_run: has_flag("--dry-run"),
            }
        }
        Some("env") => {
            offset = 1;
            Command::Env {
                profile: flag_value("--profile").unwrap_or_else(|| "enterprise".to_string()),
                out: flag_value("--out"),
                force: has_flag("--force"),
                dsn: flag_value("--dsn").unwrap_or_else(|| {
                    "postgres://udb:udb@127.0.0.1:5432/udb?sslmode=disable".to_string()
                }),
            }
        }
        Some("init") => {
            offset = 1;
            Command::Init(InitArgs {
                tui: has_flag("--tui"),
                no_tui: has_flag("--no-tui"),
                confirmed: has_flag("--yes"),
                force: has_flag("--force"),
                revert: has_flag("--revert"),
                config: flag_value("--config"),
                json_plan: has_flag("--json-plan"),
                dry_run: has_flag("--dry-run"),
                profile: flag_value("--profile"),
                framework: flag_value("--framework"),
                backends: flag_values("--backend")
                    .into_iter()
                    .flat_map(|value| split_csv(&value))
                    .collect(),
                native_services: flag_values("--native-service")
                    .into_iter()
                    .chain(flag_values("--services"))
                    .flat_map(|value| split_csv(&value))
                    .collect(),
                features: flag_values("--feature")
                    .into_iter()
                    .flat_map(|value| split_csv(&value))
                    .collect(),
                proto_strategy: flag_value("--proto-strategy"),
            })
        }
        // `scaffold` is the canonical name for the six-language example emitter
        // (used by the scaffold-compiles CI gate); `init-project` is the legacy
        // alias. Both dispatch to the same scaffold_files() emitter.
        Some("init-project") | Some("scaffold") => {
            offset = 1;
            Command::InitProject
        }
        Some("dev") => {
            offset = 1;
            match DevAction::parse(
                args.get(1)
                    .map(String::as_str)
                    .filter(|value| !value.starts_with("--")),
            ) {
                Ok(action) => Command::Dev {
                    action,
                    service: args
                        .get(2)
                        .filter(|value| !value.starts_with("--"))
                        .cloned(),
                    confirmed: has_flag("--yes"),
                    embedded: has_flag("--embedded"),
                },
                Err(message) => invalid_usage(message),
            }
        }
        Some("explain") => {
            offset = 1;
            Command::Explain
        }
        Some("manifest-export") => {
            offset = 1;
            Command::ManifestExport
        }
        Some("policy-lint") => {
            offset = 1;
            Command::PolicyLint
        }
        Some("field-mask-preview") => {
            offset = 1;
            Command::FieldMaskPreview
        }
        Some("compat-matrix") => {
            offset = 1;
            Command::CompatMatrix
        }
        Some("sync-migrations") => {
            offset = 1;
            Command::SyncMigrations {
                force_bootstrap: has_flag("--force-bootstrap"),
                backend: flag_value("--backend"),
            }
        }
        Some("dbops") if args.get(1).map(|value| value.as_str()) == Some("sync") => {
            offset = 2;
            Command::SyncMigrations {
                force_bootstrap: has_flag("--force-bootstrap"),
                backend: flag_value("--backend"),
            }
        }
        // The 8-variant `auth …` subcommand grammar lives in
        // `parse_auth_subcommand`. Unrecognized `auth …` shapes now fall
        // through to InvalidUsage instead of silently running catalog.
        Some("auth") if parse_auth_subcommand(args).is_some() => {
            let (auth_command, consumed) =
                parse_auth_subcommand(args).expect("guard guarantees Some");
            offset = consumed;
            Command::Auth(auth_command)
        }
        // `udb authz simulate --bundle <path> …` — policy governance simulation.
        // Unrecognized `authz …` shapes fall through to InvalidUsage.
        Some("authz") if parse_authz_subcommand(args).is_some() => {
            let (authz_command, consumed) =
                parse_authz_subcommand(args).expect("guard guarantees Some");
            offset = consumed;
            Command::Authz(authz_command)
        }
        // `udb compliance evidence [--since … --until … --bucket … --prefix …]`
        // — master-plan 4.4 compliance-evidence export. Unrecognized
        // `compliance …` shapes fall through to InvalidUsage.
        // `udb policy diff|apply -f <file>`.
        Some("self") if matches!(args.get(1).map(String::as_str), Some("verify" | "install")) => {
            let flag_value = |flag: &str| -> String {
                args.windows(2)
                    .find(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .unwrap_or_default()
            };
            offset = 2;
            Command::SelfUpdate(SelfCommand {
                install: args.get(1).map(String::as_str) == Some("install"),
                version: flag_value("--version"),
                tier: flag_value("--tier"),
                file: flag_value("--file"),
                manifest: flag_value("--manifest"),
                to: flag_value("--to"),
            })
        }
        Some("gen") if args.get(1).map(String::as_str) == Some("calls") => {
            let flag_value = |flag: &str| -> String {
                args.windows(2)
                    .find(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .unwrap_or_default()
            };
            offset = 2;
            Command::GenCalls(super::gen_calls::CallsPlan {
                server: flag_value("--server"),
                client: flag_value("--client"),
                server_dir: flag_value("--server-dir"),
                client_dir: flag_value("--client-dir"),
                package: flag_value("--package"),
                force: args.iter().any(|a| a == "--force"),
            })
        }
        Some("gen") if args.get(1).map(String::as_str) == Some("edge") => {
            let flag_value = |flag: &str| -> String {
                args.windows(2)
                    .find(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .unwrap_or_default()
            };
            let spec = args
                .iter()
                .skip(2)
                .take_while(|arg| !arg.starts_with("--"))
                .cloned()
                .collect::<Vec<_>>()
                .join(" ");
            offset = 2;
            Command::GenEdge {
                spec,
                package: flag_value("--package"),
                message: flag_value("--message"),
            }
        }
        Some("upgrade") => {
            let flag_value = |flag: &str| -> String {
                args.windows(2)
                    .find(|w| w[0] == flag)
                    .map(|w| w[1].clone())
                    .unwrap_or_default()
            };
            if args.get(1).map(String::as_str) == Some("step-back") {
                offset = 2;
                Command::UpgradeStepBack {
                    to: flag_value("--to"),
                    older_version: flag_value("--older-version"),
                    confirmed: args.iter().any(|a| a == "--yes"),
                    dsn: flag_value("--dsn"),
                }
            } else if args.get(1).map(String::as_str) == Some("can-start") {
                offset = 2;
                Command::UpgradeCanStart {
                    dsn: flag_value("--dsn"),
                    json: args.iter().any(|a| a == "--json"),
                }
            } else {
            offset = 1;
            Command::Upgrade {
                check: args.iter().any(|a| a == "--check"),
                from: flag_value("--from"),
                to: flag_value("--to"),
                repo: flag_value("--repo"),
                dsn: flag_value("--dsn"),
            }
            }
        }
        Some("policy") | Some("identity") | Some("data") | Some("projection") | Some("events")
        | Some("resources") | Some("up") | Some("migrate") | Some("subject") | Some("db")
        | Some("schema")
            if parse_ops_subcommand(args).is_some() =>
        {
            let (ops_command, consumed) =
                parse_ops_subcommand(args).expect("guard guarantees Some");
            offset = consumed;
            Command::Ops(ops_command)
        }
        Some("compliance") if parse_compliance_subcommand(args).is_some() => {
            let (compliance_command, consumed) =
                parse_compliance_subcommand(args).expect("guard guarantees Some");
            offset = consumed;
            Command::Compliance(compliance_command)
        }
        Some("serve") => {
            offset = 1;
            Command::Serve
        }
        Some("cleanup") => match args.get(1).map(String::as_str) {
            Some("show") => {
                offset = 2;
                Command::Cleanup(CleanupCommand::Show)
            }
            Some("run") => {
                offset = 2;
                Command::Cleanup(CleanupCommand::Run {
                    dsn: flag_value("--dsn"),
                    reclaim: flag_value("--reclaim"),
                })
            }
            Some("partition-audit-log") => {
                offset = 2;
                Command::Cleanup(CleanupCommand::PartitionAuditLog {
                    dsn: flag_value("--dsn"),
                })
            }
            _ => Command::InvalidUsage {
                message: "usage: udb cleanup show | udb cleanup run [--dsn <postgres-dsn>] [--reclaim full] \
                          | udb cleanup partition-audit-log [--dsn <postgres-dsn>]"
                    .to_string(),
            },
        },
        // `udb proto export [--out <dir>] [--buf-yaml] [--fmt]`
        Some("proto") if args.get(1).map(|value| value.as_str()) == Some("export") => {
            offset = 2;
            Command::ProtoExport {
                out_dir: flag_value("--out").unwrap_or_default(),
                manage_buf_yaml: !has_flag("--no-buf-yaml"),
                format_proto: has_flag("--fmt") || has_flag("--format"),
                confirmed: has_flag("--yes"),
            }
        }
        // `udb proto fmt [<dir>] [--check]`
        Some("proto") if args.get(1).map(|value| value.as_str()) == Some("fmt") => {
            offset = 2;
            Command::ProtoFmt {
                root: flag_value("--out")
                    .or_else(|| flag_value("--root"))
                    .or_else(|| {
                        args.get(2)
                            .filter(|value| !value.starts_with("--"))
                            .cloned()
                    })
                    .unwrap_or_default(),
                check: has_flag("--check"),
            }
        }
        // `udb sdk <init|generate|manifest|list-langs> [--lang <name>] [--templates <dir>] [--out <dir>]
        //    [--surface <s>] [--service <id,...>] [--native-services] [--include-deps]
        //    [--strict-server-capabilities]`
        Some("migrate-enum-tokens") => {
            offset = 1;
            match flag_value("--to").as_deref() {
                None | Some("full") | Some("short") => Command::MigrateEnumTokens {
                    entity: flag_value("--entity").unwrap_or_default(),
                    column: flag_value("--column").unwrap_or_default(),
                    dry_run: has_flag("--dry-run"),
                    batch: flag_value("--batch")
                        .and_then(|value| value.parse::<i64>().ok())
                        .unwrap_or(5000)
                        .max(1),
                    to_short: flag_value("--to").as_deref() == Some("short"),
                },
                Some(other) => Command::InvalidUsage {
                    message: format!(
                        "udb migrate-enum-tokens: --to must be full or short, got {other:?}"
                    ),
                },
            }
        }
        Some("messaging") => {
            offset = args.len();
            match args.get(1).map(String::as_str) {
                Some("bench-fixture") => Command::MessagingBenchFixture {
                    tenant: flag_value("--tenant").unwrap_or_default(),
                    subject: flag_value("--subject").unwrap_or_default(),
                    prefix: flag_value("--prefix").unwrap_or_else(|| "sdk-perf-mls".to_string()),
                    out: flag_value("--out"),
                },
                other => Command::InvalidUsage {
                    message: format!(
                        "udb messaging: unknown action {:?}; usage: udb messaging bench-fixture --tenant <id> --subject <id> [--prefix <p>] [--out <path>]",
                        other.unwrap_or("")
                    ),
                },
            }
        }
        Some("sdk") => {
            offset = 2;
            let action = match args.get(1).map(|value| value.as_str()) {
                None => SdkAction::Generate,
                Some(value) if value.starts_with("--") => SdkAction::Generate,
                Some("generate") | Some("gen") => SdkAction::Generate,
                Some("init") | Some("doctor") | Some("preflight") => SdkAction::Init,
                Some("manifest") => SdkAction::Manifest,
                Some("diff") => SdkAction::Diff,
                Some("list-langs") | Some("languages") => SdkAction::ListLangs,
                Some(other) => {
                    return (
                        invalid_usage(format!(
                            "unknown sdk action '{other}'{}; known: {}",
                            did_you_mean(other, SDK_ACTIONS),
                            SDK_ACTIONS.join(", ")
                        )),
                        "proto".to_string(),
                        String::new(),
                        DEFAULT_GRPC_BIND_ADDR.to_string(),
                    );
                }
            };
            let action = if action == SdkAction::Generate && has_flag("--check") {
                SdkAction::GenerateCheck
            } else {
                action
            };
            let services: Vec<String> = flag_value("--service")
                .map(|value| split_csv(&value))
                .unwrap_or_default();
            Command::Sdk {
                action,
                lang: flag_value("--lang").unwrap_or_else(|| "all".to_string()),
                against: flag_value("--against").unwrap_or_default(),
                templates_dir: flag_value("--templates")
                    .unwrap_or_else(|| "sdk-templates".to_string()),
                out_dir: flag_value("--out").unwrap_or_else(|| "sdk".to_string()),
                selector: SdkSelector {
                    surface: flag_value("--surface"),
                    services,
                    native_only: has_flag("--native-services"),
                    include_deps: has_flag("--include-deps"),
                    strict_server_capabilities: has_flag("--strict-server-capabilities"),
                    project_proto: flag_value("--project-proto"),
                    go_package: flag_value("--go-package"),
                    entities_only: has_flag("--entities-only"),
                    per_package: has_flag("--per-package"),
                    only: flag_value("--only")
                        .map(|value| split_csv(&value))
                        .unwrap_or_default(),
                },
            }
        }
        // `udb orm scaffold [--lang <name>|all] [--entity <pkg.Message>]
        //    [--templates <dir>] [--out <dir>]` — master-plan 10.5. Reuses the
        // SDK generation machinery to emit typed entity/repository models.
        Some("orm") => {
            offset = 2;
            let action = match args.get(1).map(|value| value.as_str()) {
                None => OrmAction::Scaffold,
                Some(value) if value.starts_with("--") => OrmAction::Scaffold,
                Some("scaffold") | Some("models") | Some("generate") => OrmAction::Scaffold,
                Some(other) => {
                    return (
                        invalid_usage(format!(
                            "unknown orm action '{other}'{}; known: {}",
                            did_you_mean(other, ORM_ACTIONS),
                            ORM_ACTIONS.join(", ")
                        )),
                        "proto".to_string(),
                        String::new(),
                        DEFAULT_GRPC_BIND_ADDR.to_string(),
                    );
                }
            };
            Command::Orm {
                action,
                lang: flag_value("--lang").unwrap_or_else(|| "all".to_string()),
                entity: flag_value("--entity"),
                templates_dir: flag_value("--templates")
                    .unwrap_or_else(|| "sdk-templates".to_string()),
                out_dir: flag_value("--out").unwrap_or_else(|| "sdk".to_string()),
            }
        }
        // `udb native <manifest|list|lint|add|remove|generate|doctor|smoke> [services...]
        //    [--out <dir>] [--lang <l>] [--framework <f>] [--json] [--yes]`
        Some("native") => {
            offset = 2;
            let action = match args.get(1).map(|value| value.as_str()) {
                None => NativeAction::Manifest,
                Some(value) if value.starts_with("--") => NativeAction::Manifest,
                Some("manifest") => NativeAction::Manifest,
                Some("list") => NativeAction::List,
                Some("lint") => NativeAction::Lint,
                Some("add") => NativeAction::Add,
                Some("remove") | Some("rm") => NativeAction::Remove,
                Some("generate") | Some("gen") => NativeAction::Generate,
                Some("doctor") => NativeAction::Doctor,
                Some("smoke") => NativeAction::Smoke,
                Some("contract-baseline") => NativeAction::ContractBaseline,
                Some("contract-diff") => NativeAction::ContractDiff,
                Some("docs") => NativeAction::Docs,
                Some(other) => {
                    return (
                        invalid_usage(format!(
                            "unknown native action '{other}'{}; known: {}",
                            did_you_mean(other, NATIVE_ACTIONS),
                            NATIVE_ACTIONS.join(", ")
                        )),
                        "proto".to_string(),
                        String::new(),
                        DEFAULT_GRPC_BIND_ADDR.to_string(),
                    );
                }
            };
            let services = collect_positional_services(args, 2);
            Command::Native {
                action,
                services,
                out_dir: flag_value("--out").unwrap_or_else(|| ".".to_string()),
                lang: flag_value("--lang"),
                framework: flag_value("--framework").unwrap_or_default(),
                json: has_flag("--json"),
                confirmed: has_flag("--yes"),
                baseline: flag_value("--baseline").unwrap_or_default(),
            }
        }
        // `udb app init [--lang --framework --services --auth --tenant --project
        //    --out --package-manager --yes]`
        Some("app") if args.get(1).map(|value| value.as_str()) == Some("init") => {
            offset = 2;
            let services: Vec<String> = flag_value("--services")
                .map(|value| split_csv(&value))
                .unwrap_or_default();
            Command::AppInit {
                lang: flag_value("--lang").unwrap_or_else(|| "typescript".to_string()),
                framework: flag_value("--framework").unwrap_or_default(),
                services,
                tenant: flag_value("--tenant").unwrap_or_default(),
                project: flag_value("--project").unwrap_or_default(),
                auth: flag_value("--auth").unwrap_or_default(),
                out_dir: flag_value("--out").unwrap_or_else(|| ".".to_string()),
                package_manager: flag_value("--package-manager").unwrap_or_default(),
                confirmed: has_flag("--yes"),
            }
        }
        Some("admin") if args.get(1).map(|value| value.as_str()) == Some("force-sync") => {
            offset = 2;
            Command::AdminForceSync
        }
        Some("admin") if args.get(1).map(|value| value.as_str()) == Some("release-lock") => {
            offset = 2;
            Command::AdminReleaseLock
        }
        Some("admin")
            if matches!(
                args.get(1).map(|value| value.as_str()),
                Some("verify-audit" | "verify-audit-log")
            ) =>
        {
            offset = 2;
            Command::AdminVerifyAudit {
                limit: flag_value("--limit")
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(0),
            }
        }
        // GAP 8: `udb admin dry-run` — generate SQL plan, exit without applying.
        Some("admin") if args.get(1).map(|value| value.as_str()) == Some("dry-run") => {
            offset = 2;
            Command::AdminDryRun
        }
        // `udb admin reset-db [--yes]`
        // Drops all UDB-managed schemas (discovered from the ledger) and the ledger itself.
        // Requires --yes to prevent accidental data loss.
        Some("admin") if args.get(1).map(|value| value.as_str()) == Some("reset-db") => {
            offset = 2;
            Command::AdminResetDb {
                confirmed: has_flag("--yes"),
            }
        }
        Some("tracker-ddl") => {
            offset = 1;
            Command::TrackerDdl
        }
        Some("system-ddl") => {
            offset = 1;
            Command::SystemDdl
        }
        Some("status-schema") => {
            offset = 1;
            Command::StatusSchema
        }
        Some("fsm-states") => {
            offset = 1;
            Command::FsmStates
        }
        Some("config-skeleton") => {
            offset = 1;
            Command::ConfigSkeleton
        }
        Some(other) => invalid_usage(format!(
            "unknown command '{other}'{}; known: {}",
            did_you_mean(other, &super::help::top_level_commands()),
            super::help::top_level_commands().join(", ")
        )),
        None => Command::Catalog,
    };
    let positional_args: Vec<String> = args
        .iter()
        .enumerate()
        .skip(offset)
        .filter_map(|(index, arg)| {
            // Drop the value token that follows any value-taking flag.
            if index > offset
                && (VALUE_FLAGS.contains(&args[index - 1].as_str())
                    || (args[index - 1] == "--allow-policy-removal" && !arg.starts_with('-')))
            {
                return None;
            }

            // Drop boolean flags and value-flag names themselves, and a
            // setting flag written as `--flag=value`.
            if VALUE_FLAGS.contains(&arg.as_str())
                || SETTING_FLAGS
                    .iter()
                    .any(|(flag, _)| arg.starts_with(&format!("{flag}=")))
                || matches!(
                    arg.as_str(),
                    "--human"
                        | "--probe"
                        | "--fix"
                        | "--enterprise"
                        | "--force-bootstrap"
                        | "--yes"
                        | "--force"
                        | "--revert"
                        | "--all-for-principal"
                        | "--buf-yaml"
                        | "--no-buf-yaml"
                        | "--fmt"
                        | "--format"
                        | "--check"
                        | "--json"
                        | "--native-services"
                        | "--include-deps"
                        | "--strict-server-capabilities"
                        | "--entities-only"
                        | "--per-package"
                        | "--accept-restore-only"
                        | "--tui"
                        | "--no-tui"
                        | "--json-plan"
                        | "--dry-run"
                        | "--persist"
                        | "--live"
                        | "--allow-policy-removal"
                        | "--allow-binding-removal"
                        | "--overwrite-seed"
                        | "--overwrite"
                        | "--rehearse"
                        | "--rehearsal-child"
                        | "--copy"
                        | "--delete-files"
                        | "--copy-without-space-check"
                        | "--drop-copy"
                        | "--all"
                        | "--allow-transfer"
                        | "--consumer"
                        | "--decode"
                        | "--embedded"
                        | "--platform-admin"
                        | "--additive"
                        | "--all-children"
                        | "--brief"
                        | "--disabled"
                        | "--replace"
                )
            {
                None
            } else {
                Some(arg.clone())
            }
        })
        .collect();

    // `--proto <dir>` names the proto root for every command that reads one
    // (plan, drift, manifest-export, …), not only `udb up`. An explicit flag
    // wins over a positional root.
    let proto_flag = flag_value("--proto").filter(|value| !value.trim().is_empty());
    let proto_root = proto_flag
        .or_else(|| positional_args.first().cloned())
        .or_else(|| env::var("UDB_PROTO_ROOT").ok())
        .or_else(|| env::var("UDB_PROTO_DIR").ok())
        .unwrap_or_else(|| "proto".to_string());
    let namespace = positional_args
        .get(1)
        .cloned()
        .or_else(|| env::var("UDB_PROTO_NAMESPACE").ok())
        .unwrap_or_default();
    let serve_addr = positional_args
        .get(2)
        .cloned()
        .or_else(|| env::var("UDB_GRPC_BIND_ADDR").ok())
        .or_else(|| env::var("UDB_GRPC_ADDR").ok())
        .unwrap_or_else(|| DEFAULT_GRPC_BIND_ADDR.to_string());
    (command, proto_root, namespace, serve_addr)
}

/// `udb retention` subcommands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CleanupCommand {
    /// Print the retention in force per table and the related settings.
    Show,
    /// Run one cleanup pass now (partition upkeep, retention, reclaim);
    /// `--reclaim off|vacuum|full|online` overrides `UDB_CLEANUP_RECLAIM` for it.
    Run {
        dsn: Option<String>,
        reclaim: Option<String>,
    },
    /// Convert an unpartitioned `udb_system.auth_audit_log` into monthly
    /// partitions, online; the old table becomes the default partition.
    PartitionAuditLog { dsn: Option<String> },
}

/// Settings `udb serve` (and `udb retention`) take as flags. A flag sets its
/// environment variable for this process, so it wins over `.env` and the
/// shell; without the flag the environment (or `.env`) decides.
pub const SETTING_FLAGS: &[(&str, &str)] = &[
    ("--cleanup-enabled", "UDB_CLEANUP_ENABLED"),
    ("--cleanup-reclaim", "UDB_CLEANUP_RECLAIM"),
    ("--cleanup-retention", "UDB_CLEANUP_RETENTION"),
    ("--cleanup-interval", "UDB_CLEANUP_INTERVAL"),
    ("--cleanup-batch", "UDB_CLEANUP_BATCH"),
    ("--cleanup-max-size", "UDB_CLEANUP_MAX_SIZE"),
    ("--cleanup-app-retention", "UDB_CLEANUP_APP_RETENTION"),
    ("--cleanup-sweep-interval", "UDB_CLEANUP_SWEEP_INTERVAL"),
    ("--cleanup-keep-versions", "UDB_CLEANUP_KEEP_VERSIONS"),
    (
        "--cleanup-statement-timeout",
        "UDB_CLEANUP_STATEMENT_TIMEOUT",
    ),
    ("--cleanup-sweep-pages", "UDB_CLEANUP_SWEEP_PAGES"),
    (
        "--delegated-allow-audit-window",
        "UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW",
    ),
    (
        "--delegated-allow-audit-max-tracked",
        "UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_MAX_TRACKED",
    ),
    ("--cdc-journal-retention", "UDB_CDC_JOURNAL_RETENTION"),
];

/// The `(env var, value)` pairs the setting flags in `args` ask for.
pub fn setting_flag_values(args: &[String]) -> Vec<(&'static str, String)> {
    let mut values = Vec::new();
    for (flag, env) in SETTING_FLAGS {
        let mut found = None;
        let mut i = 0;
        while i < args.len() {
            let arg = &args[i];
            if arg == flag {
                if let Some(value) = args.get(i + 1) {
                    found = Some(value.clone());
                }
                i += 2;
                continue;
            }
            if let Some(value) = arg.strip_prefix(&format!("{flag}=")) {
                found = Some(value.to_string());
            }
            i += 1;
        }
        if let Some(value) = found {
            values.push((*env, value));
        }
    }
    values
}

#[cfg(test)]
mod upgrade_step_back_tests {
    use super::*;

    fn parse(words: &[&str]) -> Command {
        let args: Vec<String> = words.iter().map(|word| word.to_string()).collect();
        parse_args(&args).0
    }

    #[test]
    fn step_back_only_reports_until_it_is_confirmed() {
        assert!(matches!(
            parse(&["upgrade", "step-back"]),
            Command::UpgradeStepBack { confirmed: false, to, .. } if to.is_empty()
        ));
        assert!(matches!(
            parse(&["upgrade", "step-back", "--to", "ab12", "--yes"]),
            Command::UpgradeStepBack { confirmed: true, to, .. } if to == "ab12"
        ));
        assert!(matches!(
            parse(&["upgrade", "step-back", "--older-version", "0.6.32"]),
            Command::UpgradeStepBack { older_version, .. } if older_version == "0.6.32"
        ));
        assert!(matches!(
            parse(&["upgrade", "--check", "--from", "0.6.0"]),
            Command::Upgrade { check: true, .. }
        ));
    }
}

#[cfg(test)]
mod migrate_enum_tokens_tests {
    use super::*;

    fn parse(words: &[&str]) -> Command {
        let args: Vec<String> = words.iter().map(|word| word.to_string()).collect();
        parse_args(&args).0
    }

    #[test]
    fn migrate_enum_tokens_rewrites_to_full_names_unless_asked_for_short() {
        let base = [
            "migrate-enum-tokens",
            "--entity",
            "Order",
            "--column",
            "status",
        ];
        match parse(&base) {
            Command::MigrateEnumTokens {
                to_short, entity, ..
            } => assert!(!to_short && entity == "Order", "full names are the default"),
            _ => panic!("migrate-enum-tokens must parse"),
        }
        let full = [&base[..], &["--to", "full"]].concat();
        assert!(matches!(
            parse(&full),
            Command::MigrateEnumTokens {
                to_short: false,
                ..
            }
        ));
        let short = [&base[..], &["--to", "short"]].concat();
        assert!(matches!(
            parse(&short),
            Command::MigrateEnumTokens { to_short: true, .. }
        ));
        let bad = [&base[..], &["--to", "medium"]].concat();
        assert!(matches!(parse(&bad), Command::InvalidUsage { .. }));
    }
}
