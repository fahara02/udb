//! CLI discoverability layer (stopgap pending the full clap migration in
//! `CLI_UPGRADE_PLAN.md`). The hand-rolled `parse_args` has no `--help`/`-h`/
//! `--version`; this module answers them from a static registry so `udb` is
//! explorable without reading source. It does NOT parse — it prints and exits
//! before `parse_args` runs, so existing parsing/back-compat is untouched.

use std::process;

/// One command's help entry. `usage`/`details` are empty for commands that only
/// need a one-line summary in the top-level list.
struct CmdHelp {
    /// Invocation token(s), e.g. "serve" or "auth bootstrap user".
    name: &'static str,
    group: &'static str,
    summary: &'static str,
    usage: &'static str,
    /// What running it changes, in one or two sentences; "Read only." when nothing.
    effect: &'static str,
    details: &'static str,
}

const GROUPS: &[&str] = &[
    "Core",
    "Schema & SQL",
    "Auth & policy",
    "Vault",
    "Files",
    "SDK & native",
    "Scaffold",
    "Admin",
    "Diagnostics",
];

/// Top-level command words, derived from the help registry so the
/// unknown-command suggestion never drifts from what `udb help` documents.
pub(super) fn top_level_commands() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = COMMANDS
        .iter()
        .map(|command| {
            command
                .name
                .split_whitespace()
                .next()
                .unwrap_or(command.name)
        })
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

const COMMANDS: &[CmdHelp] = &[
    CmdHelp {
        name: "serve",
        group: "Core",
        summary: "Start the broker (syncs schema from protos; control plane on data-port+10).",
        usage: "udb serve [<proto-root>] [<namespace>] [<data-addr>]",
        effect: "Runs until stopped. At start it creates or updates UDB's own tables and applies the schema changes the migration settings allow.",
        details: "\
  <proto-root>  proto dir to load (default: ./proto; \"\" keeps the default)
  <namespace>   UDB_PROTO_NAMESPACE filter (\"\" = none; an over-eager filter
                that loads 0 custom schemas is warned at startup)
  <data-addr>   data-plane bind (default 0.0.0.0:50051); auth plane = port+10
  Wait for the \"UDB DataBroker is ready: data=… auth=…\" line before clients.
  Run `udb requirements` and `udb doctor --enterprise` FIRST.
  Setting flags (each also an environment variable or `.env` entry; a flag wins):
    --cleanup-enabled <true|false>         UDB_CLEANUP_ENABLED
    --cleanup-retention <table=dur,...>     UDB_CLEANUP_RETENTION
    --cleanup-reclaim <off|vacuum|full|online>    UDB_CLEANUP_RECLAIM
    --cleanup-interval <dur>      UDB_CLEANUP_INTERVAL
    --cleanup-batch <rows>        UDB_CLEANUP_BATCH
    --cleanup-max-size <size|off> UDB_CLEANUP_MAX_SIZE (default 1GB)
    --cleanup-app-retention <off|declared> UDB_CLEANUP_APP_RETENTION
    --cleanup-sweep-interval <dur> UDB_CLEANUP_SWEEP_INTERVAL (default 24h)
    --cleanup-keep-versions <n>   UDB_CLEANUP_KEEP_VERSIONS (default 20)
    --cleanup-statement-timeout <dur|0> UDB_CLEANUP_STATEMENT_TIMEOUT (default 0 = none)
    --cleanup-sweep-pages <n>     UDB_CLEANUP_SWEEP_PAGES (default 4096 = 32 MiB)
    --delegated-allow-audit-window <dur>   UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW
    --delegated-allow-audit-max-tracked <n> UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_MAX_TRACKED
    --cdc-journal-retention <dur>          UDB_CDC_JOURNAL_RETENTION
  Example: udb serve proto \"\" 0.0.0.0:50051",
    },
    CmdHelp {
        name: "cleanup",
        group: "Core",
        summary: "The cleanup service for UDB's own tables: show its settings or run a pass now.",
        usage: "udb cleanup show  |  udb cleanup run [--dsn <postgres-dsn>] [--reclaim off|vacuum|full|online]  |  udb cleanup partition-audit-log [--dsn <postgres-dsn>]",
        effect: "`show` is read only. `run` creates and drops time partitions and deletes UDB's own rows past their retention.",
        details: "\
  show  prints each UDB table the cleanup service keeps (decision audit, auth
        audit log, metering events, every time-partitioned table), the retention
        in force (`keep`, or days) and the proto-declared one, plus every
        cleanup setting. Takes the same setting flags as `udb serve`.
  run   runs one pass against the database (`--dsn` or UDB_PG_DSN): creates the
        time partitions ahead of writes, drops partitions past retention,
        deletes every expired log row (the whole backlog, also inside the
        partitions that are kept), then reclaims their space. `--reclaim
        vacuum` vacuums every log table and the CDC journal; `--reclaim full`
        runs VACUUM FULL on them (gives disk back to the OS; locks each table
        while it runs, so use a maintenance window).
        Denied decisions can be kept longer than allows:
        UDB_CLEANUP_RETENTION=access_decision_audits=7d,access_decision_audits:deny=90d
  partition-audit-log
        converts an auth_audit_log created by an older release (one plain
        table) into monthly partitions, so retention drops whole months. It
        runs online: indexes are built without blocking writes, and the swap
        holds its lock for a moment (3 s lock_timeout, retried; a busy table
        gives up with nothing changed). No row moves: the old table becomes
        the default partition and its rows are deleted as they pass
        retention. Prints what it did; a log already partitioned is left as
        it is. A new auth_audit_log is created partitioned.
  The broker runs the same pass every UDB_CLEANUP_INTERVAL (default 10m) unless
  UDB_CLEANUP_ENABLED=false. Every setting is an environment variable, a `.env`
  entry or a `udb serve` flag (`udb help serve`).
  Defaults: UDB's own logs follow their declared retention
  (access_decision_audits, auth_audit_log, usage_events = declared); reclaim =
  vacuum. Override per table: UDB_CLEANUP_RETENTION=access_decision_audits=90d,usage_events=keep",
    },
    CmdHelp {
        name: "catalog bootstrap",
        group: "Core",
        summary: "Give a project an ACTIVE catalog so an upgraded deployment can serve.",
        usage: "udb catalog bootstrap --project <id> [--dsn <dsn>]",
        effect: "Stores a catalog for the project and makes it ACTIVE. Never replaces an ACTIVE one.",
        details: "  From 0.5.9 the data plane refuses any principal whose project has no ACTIVE
  catalog. A deployment created before projects had catalogs has no catalog rows
  at all, so after upgrading, every service authenticating under a named project
  fails its first call. This stages the current manifest for that project and
  activates it in one step.

  Never replaces an ACTIVE catalog. When the project already has one built from
  the same protos it prints \"unchanged\" and exits 0, so it is safe to re-run.
  When the ACTIVE catalog differs from the protos it exits 3 and names the
  reviewed transition (`udb catalog transition status`, or `udb up`, which
  drives it).

  Run once per project that services authenticate under; `udb up` does this
  for you.",
    },
    CmdHelp {
        name: "catalog stage",
        group: "Core",
        summary: "Stage the catalog built from your protos for a project, without activating it.",
        usage: "udb catalog stage --project <id> [--idempotency-key <key>] [--dsn <dsn>]",
        effect: "Stores a catalog. Nothing is served from it until `udb catalog activate`.",
        details: "  Adds an entity without rebuilding the broker: build the manifest from the
  protos, stage it, check it (`udb catalog diff`), then `udb catalog activate`.
  Prints the staged catalog id and the counts of what it changes compared with
  the ACTIVE catalog as JSON on stdout. Staging the same request again replays the
  earlier stage instead of adding a row. Without --idempotency-key the key is
  derived from the whole request (manifest bytes, compatibility level, reason,
  actor), so a changed request is staged as new rather than refused.",
    },
    CmdHelp {
        name: "catalog diff",
        group: "Core",
        summary: "Show what a staged catalog changes and whether it can be activated.",
        usage: "udb catalog diff --project <id> --catalog-id <id> [--against <id>] [--json] [--dsn <dsn>]",
        effect: "Read only.",
        details: "  Compares the stored catalog with the project's ACTIVE one, or with --against,
  and prints each operation (add, drop or alter; schema.table and column; safety
  class) and the counts. Also says whether `udb catalog activate` would accept it
  now, at its stored compatibility level, and why not; that answer is always about
  the ACTIVE catalog, also with --against. Reads only: no table, catalog or
  migration changes. Exits 0 when the comparison was made, 1 when it could not be.",
    },
    CmdHelp {
        name: "catalog activate",
        group: "Core",
        summary: "Make a staged catalog the project's ACTIVE one; running brokers reload it.",
        usage: "udb catalog activate --project <id> --catalog-id <id> [--dsn <dsn>]",
        effect: "Changes which catalog every running broker serves. Undo: `udb catalog rollback`.",
        details: "  Running brokers pick the new catalog up through the catalog reload
  notification, so no restart is needed. Activating the ACTIVE catalog again is
  a no-op. A catalog that was ACTIVE before is refused: use `catalog rollback`.",
    },
    CmdHelp {
        name: "catalog rollback",
        group: "Core",
        summary: "Make a catalog that was ACTIVE before the project's ACTIVE one again.",
        usage: "udb catalog rollback --project <id> --catalog-id <id> --reason <text> [--reviewed-run <run-id>] [--dsn <dsn>]",
        effect: "Changes which catalog every running broker serves. Tables stay as they are.",
        details: "  Works on a catalog that a later activation replaced. Running brokers reload
  it without a restart. It changes which catalog is served, not the tables.
  A catalog that came from a reviewed migration needs --reviewed-run, the run it
  came from (`udb catalog transition status`). The run's approval and receipts are
  checked again, and the database must still hold everything the catalog declares.",
    },
    CmdHelp {
        name: "catalog transition",
        group: "Core",
        summary: "Review, apply, stage and activate an exact candidate through authorized broker RPCs.",
        usage: "udb catalog transition <plan|approve|apply|stage|activate|status> --project <id> [--tenant <id>] [--target <broker>]",
        effect: "`plan` stores a plan, `approve` your approval, `apply` changes the tables, `activate` changes the served catalog.",
        details: "  Set UDB_AUTH_TOKEN (or UDB_BEARER_TOKEN) to an authorized operator bearer.\n\
  --tenant / UDB_TENANT_ID and --target / UDB_GRPC_TARGET identify the serving\n\
  broker. HTTPS requires --tls-ca / UDB_TLS_CA_FILE; identity and scopes are verified there.\n\
  Every mutation requires --idempotency-key. Each RPC has a bounded deadline\n\
  (--timeout-secs 1..3600, default 300). Ordinary backward checks stay enabled.\n\n\
  plan: --manifest <exact-manifest.json> --expected-active-catalog-id <id>\n\
        --expected-active-manifest-integrity-sha256 <outer-integrity> --out <new-plan.json>\n\
        Use the stored catalog integrity, not the inner schema checksum.\n\
  approve: --plan <reviewed-plan.json> --out <new-approval.json>\n\
        Review the SQL first (`udb catalog show-plan --run <id>`). The broker records\n\
        the verified approver and returns an opaque token; stdout omits it.\n\
  apply: --approval <approval.json>\n\
        The broker applies/verifies the actual target and records evidence.\n\
  stage: --manifest <same-manifest.json> --run-id <native-run-id> [--reason <text>]\n\
  activate: --catalog-id <staged-id> --run-id <same-native-run-id> [--reason <text>]\n\
  status: [--run-id <native-run-id>] [--out <new-status.json>]\n\
    Without --run-id, discover the exact durable ACTIVE catalog id and outer manifest integrity.\n\n\
  Files are response caches and review inputs, never canonical authority.\n\
  Output files are new-only (0600 on Unix); do not commit approval tokens.\n\
  Missing/foreign/mismatched/unfinished evidence, a changed ACTIVE base, and\n\
  blocked or destructive changes are refused by the broker. Restart/retry\n\
  uses the same durable run and idempotency keys.\n\n\
  Each step has its own page: `udb help catalog transition <step>`.",
    },
    CmdHelp {
        name: "catalog transition plan",
        group: "Core",
        summary: "Ask the broker to plan the change from the ACTIVE catalog to your manifest.",
        usage: "udb catalog transition plan --project <id> --manifest <file> --expected-active-catalog-id <id> --expected-active-manifest-integrity-sha256 <hex> --out <new-plan.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Stores a reviewed run with the planned changes and writes the --out file. No table and no served catalog changes.",
        details: "  `udb catalog transition status` prints the expected id, the integrity and the
  whole plan command. Next: review the changes and SQL (`udb catalog show-plan
  --run <id>`), then `approve`.",
    },
    CmdHelp {
        name: "catalog transition approve",
        group: "Core",
        summary: "Approve the exact changes of a planned run.",
        usage: "udb catalog transition approve --project <id> --plan <plan.json> --out <new-approval.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Records your approval on the run and writes the approval file, which holds a token. No table changes.",
        details: "  Review the SQL first (`udb catalog show-plan --run <id>`). The token is written
  to --out only, never printed; do not commit that file.",
    },
    CmdHelp {
        name: "catalog transition apply",
        group: "Core",
        summary: "Carry out an approved run on the database.",
        usage: "udb catalog transition apply --project <id> --approval <approval.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Changes the tables and records the evidence. The served catalog stays as it is.",
        details: "  Succeeds only when the run reaches COMPLETED. Next: `stage`.",
    },
    CmdHelp {
        name: "catalog transition stage",
        group: "Core",
        summary: "Store the manifest of a completed run as a STAGED catalog.",
        usage: "udb catalog transition stage --project <id> --manifest <file> --run-id <run-id> --idempotency-key <key> [--reason <text>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Stores a STAGED catalog. Nothing is served from it until `activate`.",
        details: "  --manifest is the same file the run was planned from. Prints the catalog id
  that `activate` takes.",
    },
    CmdHelp {
        name: "catalog transition activate",
        group: "Core",
        summary: "Make the staged catalog of a completed run the ACTIVE one.",
        usage: "udb catalog transition activate --project <id> --catalog-id <staged-id> --run-id <run-id> --idempotency-key <key> [--reason <text>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Changes which catalog every running broker serves. Tables stay as they are.",
        details: "  Undo: `udb catalog rollback`.",
    },
    CmdHelp {
        name: "catalog transition status",
        group: "Core",
        summary: "Show the ACTIVE catalog, or one reviewed run, and the next command.",
        usage: "udb catalog transition status --project <id> [--run-id <run-id>] [--out <new-file.json>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]",
        effect: "Read only. --out only writes what was read to a new local file.",
        details: "  Without --run-id: the ACTIVE catalog id, its manifest integrity and the plan
  command with both filled in. With it: the run's state, its changes and errors.",
    },
    CmdHelp {
        name: "catalog status",
        group: "Core",
        summary: "Show the project's ACTIVE catalog (exit 3 when it has none).",
        usage: "udb catalog status --project <id> [--dsn <dsn>]",
        effect: "Read only.",
        details: "  Prints the active catalog id, version, checksum and entity count as JSON.
  Exit code 3 means the project has no ACTIVE catalog, so every service in it
  is refused until one is bootstrapped or activated.",
    },
    CmdHelp {
        name: "catalog show-plan",
        group: "Core",
        summary: "Print the changes and the exact SQL of a reviewed transition before you approve it.",
        usage: "udb catalog show-plan --run <run id> [--dsn <dsn>]",
        effect: "Read only.",
        details: "  The run id is in the file `udb catalog transition plan --out` wrote. Every change
  is a comment with its safety class; a dropped row policy also names the policies the
  table keeps. The SQL of each file follows. Reads the stored plan and changes nothing.",
    },
    CmdHelp {
        name: "catalog restore-receipts",
        group: "Core",
        summary: "Rebuild a reviewed transition's cleared receipts so the broker starts again.",
        usage: "udb catalog restore-receipts --run <run id> [--dsn <dsn>]",
        effect: "Writes the missing receipts to public.schema_migrations, only if they reproduce the stored plan.",
        details: "  Every start re-proves the active reviewed transition from its receipts in
  public.schema_migrations, and refuses with \"native target/application receipt is
  incomplete or mismatched\" when they are gone. This regenerates each receipt from the
  transition's stored plan and keeps them only if they reproduce its stored application
  evidence, which commits to every filename and checksum. Otherwise it writes nothing.
  Find the run id in udb_system.udb_catalog_reviewed_transitions.",
    },
    CmdHelp {
        name: "catalog rebind-target",
        group: "Core",
        summary: "Move a reviewed transition to a copied or different database that holds it.",
        usage: "udb catalog rebind-target --run <run id> --actor <who> --reason <why> [--dsn <dsn>]",
        effect: "Records that the reviewed transition belongs to this database. Tables stay as they are.",
        details: "  A reviewed transition is bound to its routing and the database's UDB identity,
  the single row of udb_system.udb_database_identity. The identity is ordinary data, so
  a recreated container, a new server address or a restore of the same data keeps it
  and the broker starts as before. A copy made before the identity existed, or a
  different database, answers with another identity, and the broker refuses to start
  with \"routed native target authority changed\". This command is for that case.
  It moves the transition only when the database proves it holds it: the transition's
  receipts in public.schema_migrations reproduce its stored application evidence, the
  proof every start accepts, which still holds after later changes moved the schema
  on. When the receipts are gone, the database must instead hold the transition's
  reviewed schema exactly. It records who moved it, why, and from which binding in
  udb_system.udb_catalog_reviewed_target_rebinds, and otherwise writes nothing. When
  neither proof holds, restore public.schema_migrations with the data, or plan the
  change again. A transition an earlier release bound to the server's address is moved
  to the identity at the next start while the address is unchanged. Run it with the
  broker's own settings and network, so the database answers as it does to the broker.
  Then run catalog restore-receipts if the receipts are gone.",
    },
    CmdHelp {
        name: "verify",
        group: "Core",
        summary: "Compare the proto manifest against a LIVE database, read-only, before applying anything.",
        usage: "udb verify --live [--dsn <dsn>] [--json]",
        effect: "Read only.",
        details: "  Runs the SAME comparison `serve` runs during startup verification, but
  read-only and before any DDL. `udb drift --prior` compares protos against a
  prior MANIFEST; this compares them against the actual database, which is the
  class of divergence that otherwise surfaces only at startup — after the
  migration has already been applied.

  Prints each finding with its schema, table and column. Exits 1 when any
  finding exists, so it can gate a deploy.

  Typical use before upgrading a long-lived deployment:
    udb verify --live --dsn \"$UDB_PG_DSN\"",
    },
    CmdHelp {
        name: "env",
        group: "Core",
        summary: "Generate a working .env for a deployment posture, with real generated secrets.",
        usage: "udb env [--profile dev|enterprise] [--out .env] [--dsn <dsn>] [--force]",
        effect: "Prints to the screen; with --out it writes a new file with fresh secrets. An existing file is replaced only with --force.",
        details: "  Writes the variables that actually decide whether a broker boots, each with a
  one-line reason, instead of making you assemble them from the ~270 in
  .env.example. Secrets (UDB_ENCRYPTION_KEY, UDB_APPROVAL_SIGNING_KEY) are
  generated fresh per file from the OS CSPRNG, so a generated file is never a
  shared placeholder.

  --profile enterprise (default) writes production posture: mandatory mTLS and
  UDB_MIGRATE_ENABLED=false: a start applies no change to the project's own schemas
  unless an approved plan (UDB_MIGRATION_APPROVAL_PLAN) covers it, and refuses to start
  while one is pending. UDB's own tables still migrate. UDB_STARTUP_DRY_RUN=true starts
  without executing any schema change.
  --profile dev writes loopback posture with mTLS commented out.

  Prints to stdout unless --out is given, and refuses to overwrite an existing
  file without --force, because replacing a file that holds an encryption key
  can lock you out of encrypted data.

  Then: udb requirements (backends this manifest needs) and udb doctor.",
    },
    CmdHelp {
        name: "env fill",
        group: "Core",
        summary: "Complete an existing .env: generate what can be generated, ask for the rest, write after approval.",
        usage: "udb env fill [--file .env] [--profile dev|enterprise] [--dsn <dsn>] [--keys-dir .udb/keys] [--yes | --check | --dry-run]",
        effect: "Adds the missing lines to your .env and writes key files, after you approve.",
        details: "  Reads the file and adds only what the profile still needs to boot a broker and
  log anyone in: the encryption key, session / API-key / approval secrets, an
  RS256 keypair for the broker's own bearer tokens (written owner-only to
  --keys-dir), and the posture defaults. Values only you know (the database,
  TLS material for enterprise) are asked for; nothing is invented for them.

  Shows the plan with secrets masked and writes nothing until you approve.
  Never changes a value that is already set, keeps a timestamped backup of the
  file, and leaves it readable by its owner only. The profile defaults to the
  file's UDB_ENV (production → enterprise, otherwise dev).

  --yes      approve up front (automation); uses safe defaults, never invents
             answers that have none
  --check    exit 1 listing what is missing; write nothing (CI, doctor)
  --dry-run  print the plan; write nothing

  Apply and --dry-run end with a \"where each value lives\" table: each value, the file
  or keys directory that holds it, and the process that reads it (broker or
  udb CLI), plus the per-operator values that belong in a shell instead.",
    },
    CmdHelp {
        name: "requirements",
        group: "Core",
        summary: "Print the backend contract this project's manifest declares (run before first start).",
        usage: "udb requirements [--json]",
        effect: "Read only.",
        details: "\
  Lists each required backend (Postgres/Qdrant/object-store/Redis), its env
  vars, whether it's configured, and fatal-vs-degraded. Exits non-zero if a
  fatal backend is unset.",
    },
    CmdHelp {
        name: "doctor",
        group: "Core",
        summary: "Env + backend readiness; --enterprise adds a manifest-aware prerequisite preflight.",
        usage: "udb doctor [--enterprise] [--probe] [--dsn <postgres-dsn>] [--fix] [--human]",
        effect: "Read only; with --fix, writes missing safe settings to the local .env.",
        details: "\
  --dsn         check this PostgreSQL instead of the one in UDB_PG_DSN.
  --enterprise  also check encryption/password/session/auth-plane/redis/ABAC
                AND report any required backend your protos declare but you
                haven't configured (the same condition that stops `serve`).
  --probe       actively probe backend connectivity.  --human  text output.
  Exit: 0 clean, 2 warnings, 1 fail.",
    },
    CmdHelp {
        name: "lint",
        group: "Schema & SQL",
        summary: "Lint the catalog built from your annotated protos (CI-safe; nonzero on errors).",
        usage: "udb lint [--human]",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "drift",
        group: "Schema & SQL",
        summary: "Diff the manifest against a prior one; flags destructive/blocked changes.",
        usage: "udb drift [--prior <manifest.json> | --dsn <dsn>]",
        effect: "Read only.",
        details: "With --dsn it compares with the schema UDB last applied to that database, and \
                  counts the rows that would make the change fail (exit 1 when there are any). \
                  It only reads.",
    },
    CmdHelp {
        name: "sql",
        group: "Schema & SQL",
        summary: "Emit the generated bootstrap SQL artifacts as JSON (no DB touched).",
        usage: "udb sql",
        effect: "Read only. Touches no database.",
        details: "",
    },
    CmdHelp {
        name: "plan sign",
        group: "Schema & SQL",
        summary: "Sign an exported plan as one approver.",
        usage: "udb plan sign --plan <plan.json> --approver <id> --reason <text> [--role <role>] --out <signature.json>",
        effect: "Writes one new signature file.",
        details: "The key comes from UDB_APPROVAL_APPROVER_KEYS, or UDB_APPROVAL_SIGNING_KEY for a \
                  single approver, never from a flag. The output file must not exist yet.",
    },
    CmdHelp {
        name: "plan seal",
        group: "Schema & SQL",
        summary: "Check the signatures and write the signed plan `serve` accepts.",
        usage: "udb plan seal --plan <plan.json> --signature <signature.json> [--signature ...] --out <approved.json>",
        effect: "Writes one new approval file.",
        details: "Applies the approval policy serve applies: UDB_APPROVAL_QUORUM_SIZE, \
                  UDB_APPROVAL_ALLOWED_ROLES and the approver keys. The approval expires after \
                  UDB_APPROVAL_EXPIRY_SECS. Point migration.require_approval_plan at the output.",
    },
    CmdHelp {
        name: "plan",
        group: "Schema & SQL",
        summary: "Build a migration plan (optionally vs a prior manifest) as JSON.",
        usage: "udb plan [--prior <manifest.json> | --dsn <dsn>] [--emit-approval-plan <path>] [--policies <policies.yaml>] [--tenant <uuid>]",
        effect: "Read only on the database; writes a file only with --emit-approval-plan.",
        details: "--dsn compares with the schema UDB last applied to that database, and counts the \
                  rows that would make the change fail; with any it exits 1 and writes no \
                  approval plan. It only reads. \
                  --emit-approval-plan writes the exact approval-plan file serve accepts \
                  (same canonical change set + operations_hash), so migration.require_approval_plan \
                  can point at it directly — no failed startup needed to discover the hash. \
                  With --policies (or UDB_ABAC_POLICY_FILE) it warns on stderr for every role \
                  that has grants elsewhere but none on an entity the plan creates, with the \
                  policies-file entry and the `udb policy apply` command that grants it.",
    },
    CmdHelp {
        name: "migrate-enum-tokens",
        group: "Schema & SQL",
        summary: "Rewrite stored enum values in a text column to one form.",
        usage: "udb migrate-enum-tokens --entity <Message> --column <column> [--to full|short] [--dry-run] [--batch <n>]",
        effect: "Rewrites the stored values of that column in the database.",
        details: "For a column whose enum_values list full proto value names: the SDKs write \
                  the form the list declares, and the generated CHECK allows only that form. \
                  Rows written as short tokens (the value without the enum's common prefix) by \
                  older SDKs break that CHECK on update and do not match filters on the full \
                  name; `--to full` (the default) converts them. `--to short` converts back. \
                  Prints a histogram first; --dry-run stops there. Batched and idempotent: a \
                  re-run rewrites nothing.",
    },
    CmdHelp {
        name: "catalog",
        group: "Schema & SQL",
        summary: "Dump the parsed proto catalog as JSON.",
        usage: "udb catalog",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "dsn",
        group: "Schema & SQL",
        summary: "Print the unified DSN catalog derived from the protos.",
        usage: "udb dsn",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "messaging bench-fixture",
        group: "Diagnostics",
        summary: "Mint the MLS objects the MessagingService benchmark rows need (offline JSON).",
        usage: "udb messaging bench-fixture --tenant <tenant-id> --subject <subject-id> [--prefix <p>] [--out <path>]",
        effect: "Read only. Talks to no broker.",
        details: "  Builds, with the udb-mls client crate, the devices, KeyPackages, groups,
  commit, Welcome and message ciphertext for one tenant and subject. Talks to no
  broker: `setup` lists the requests a benchmark seed sends first, `fixtures`
  the <seed:KEY> values the bench bodies consume. Use the canonical tenant id
  and the subject the benchmark token resolves to.",
    },
    CmdHelp {
        name: "manifest-export",
        group: "Schema & SQL",
        summary: "Export the current CatalogManifest to JSON (for CI plan-approval).",
        usage: "udb manifest-export [<proto-root>]",
        effect: "Writes one JSON file, or prints it.",
        details: "  Writes udb_catalog_manifest.json in the working directory by default. Set
  UDB_MANIFEST_EXPORT_PATH to choose the file, or to `-` to stream the JSON to
  stdout (use this in the container image, whose working directory is not
  writable by the runtime user).",
    },
    CmdHelp {
        name: "auth signing-key",
        group: "Auth & policy",
        summary: "List, rotate or retire the JWT signing key; running brokers follow within seconds, no restart.",
        usage: "udb auth signing-key list  |  rotate --reason <text> [--grace-seconds <n>]  |  retire --key-id <id> --reason <text>",
        effect: "`list` is read only. `rotate` adds a key in the database; tokens signed before stay valid for the grace time. `retire` ends a key, and with it every token it signed.",
        details: "\
  Offline against the database: run it with the broker's own environment
  (UDB_PG_DSN and the UDB_ENCRYPTION_KEYS that seal the new key).
  rotate creates a key inside UDB. It signs after 10 seconds, once every broker can
  verify it. The key it replaces (also a UDB_JWT_PRIVATE_KEY file) still verifies for
  --grace-seconds (default: the access-token lifetime), then is refused.
  retire refuses a replaced key's tokens at once. For a LEAKED key use
  EmergencyRevoke. Every broker on the database must run 0.6.26 or later.",
    },
    CmdHelp {
        name: "auth migrate-grants",
        group: "Auth & policy",
        summary: "Migrate legacy profile-attribute service grants into the typed service_account_grants table.",
        usage: "udb auth migrate-grants [--dry-run]",
        effect: "Writes one typed grant per service account; nothing with --dry-run.",
        details: "\
  Needs UDB_PG_DSN. Deterministic: scans ACTIVE service accounts, validates each
  profile grant (admin/wildcard scopes and duplicate identities are REJECTED and
  reported, never partially written), and creates one typed grant per account.
  --dry-run reports without writing. After migration the typed grant is the
  authoritative source for password login, API keys, and mTLS bindings.",
    },
    CmdHelp {
        name: "auth bootstrap user",
        group: "Auth & policy",
        summary: "Mint the FIRST admin OFFLINE (no running broker needed); prints the canonical tenant UUID.",
        usage: "udb auth bootstrap user --username <u> --email <e> --password-file <file> | --password <p> --tenant <code> --project <p> [--platform-admin]",
        effect: "Creates the tenant, the first user and its rights in the database.",
        details: "\
  Prefer --password-file (one line, chmod 600): a --password value is visible to
  every user of the host in the process list while the command runs.
  Needs UDB_PG_DSN + UDB_PASSWORD_HASH_SECRET. Defaults: --username admin,
  --tenant acme, --project default. CAPTURE the printed tenant_id (UUID) —
  it, not the human code, goes in the login JWT and tenant-scoped filters.
  --platform-admin is a direct-Postgres, offline-only operator action that binds
  the principal to the reserved active system/global platform role. It is
  rejected for served bootstrap and is intended for separate control identities.
  After this you MUST seed ABAC (default-deny) before any data CRUD works.",
    },
    CmdHelp {
        name: "auth api-key create",
        group: "Auth & policy",
        summary: "Mint an API key (tenant-scoped).",
        usage: "udb auth api-key create --owner <id> --name <n> --scope <s> [--scope <s>…] --out <file>",
        effect: "Creates a key. It is shown or written once and cannot be read again.",
        details: "  Calls a running broker: sign in first (`udb login`), or set UDB_AUTH_TARGET and
  UDB_AUTH_TOKEN. The one-time key goes to --out (a new owner-only file; an existing one is
  never overwritten), or to stdout with UDB_SHOW_SECRET=1. With neither, no key
  is created.",
    },
    CmdHelp {
        name: "auth api-key list/revoke",
        group: "Auth & policy",
        summary: "List an owner's API keys or revoke one OFFLINE (UDB-AUTH-009 rotation/reconciliation).",
        usage: "udb auth api-key list --owner <id>  |  udb auth api-key revoke --key <key_prefix>",
        effect: "`list` is read only. `revoke` ends the key at once.",
        details: "  Needs UDB_PG_DSN (offline, same operator trust model as `auth bootstrap user`).
  list prints every key for the owner (prefix/name/tenant/scopes/revoked) so a
  provisioner can reconcile instead of minting duplicates; revoke deactivates by
  key prefix. Create now rejects a duplicate ACTIVE name for the same owner.",
    },
    CmdHelp {
        name: "auth service-account",
        group: "Auth & policy",
        summary: "Create a service-account user and make it ACTIVE through the authenticated native API.",
        usage: "udb auth service-account <create|activate|set-password> --tenant <tenant-id> [flags]",
        effect: "Creates an account and makes it ACTIVE.",
        details: "\
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN.
  create:   --tenant <tenant-id> --username <u> --email <e>
            (--password-env <VAR> | --password-file <path>) [--project <p>] [--reason <r>]
            Creates the account, then activates it, and prints its user_id. The password
            is never a flag; a file must be private to its owner.
  activate: --tenant <tenant-id> --user <uuid> [--reason <r>]
            Moves a SERVICE_ACCOUNT from PENDING_VERIFICATION to ACTIVE. It refuses a
            person and a suspended or locked account; ACTIVE is a no-op.
  Next: `udb auth grant create --tenant <tenant-id> --user <user_id> --identity <svc-id>
  --scope <s>`. `udb identity apply` does all of this from a declaration file.",
    },
    CmdHelp {
        name: "auth user",
        group: "Auth & policy",
        summary: "Create, disable, re-enable, deactivate or erase a user.",
        usage: "udb auth user create --tenant <id> --username <u> (--email <e> | --phone <p>) --reason <r> [--name <full name>] [--project <p>] [--password-file <f>] | udb auth user <disable|enable|deactivate> --user <uuid> [--reason <r>] | udb auth user erase --user <uuid> [--confirm <uuid> --reason <r>] [--delete-files]",
        effect: "`create` makes an ACTIVE account with a temporary password the person must replace at the first sign-in. `disable` and `deactivate` end every session of the user at once. `erase` removes the person's data and cannot be undone.",
        details: "\
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN with
  udb:authn:change-user-status (or an admin scope) in the user's tenant.
  disable:    status SUSPENDED. Sign-in is refused on every path and every session
              and refresh token of the user ends in the same transaction.
  deactivate: status DEACTIVATED, with the same effect, for a permanent removal.
  enable:     status ACTIVE. Also clears the failed-sign-in lock.
  With these three the user row, its roles and its audit history are kept, and no
  email is sent.
  erase:      removes the person and keeps the account id, deactivated for good.
              Username, email, phone, name, attributes, credentials, sessions, roles,
              rules naming the person, notifications and messages go; username and
              email are free again. Without --confirm it only reports what it would
              erase. --delete-files also deletes the files the person uploaded. It
              needs udb:authn:erase-user, refuses a service account and the tenant's
              last active admin, and lists what it does not reach. It cannot be undone.",
    },
    CmdHelp {
        name: "login",
        group: "Auth & policy",
        summary: "Sign in to a broker once; later commands use and renew the sign-in.",
        usage: "udb login [--url <https://host:port>] --tenant <id or code> [--project <id>] [--user <name> [--password-file <file>]] [--allow-plaintext]",
        effect: "Opens a session at the broker and writes ~/.udb/login.json (UDB_LOGIN_FILE), readable by you only.",
        details: "\
  Without --user it shows a code to approve in a browser where you are signed in; the
  tenant's sign-in policy must allow device sign-in. With --user it asks for the password
  and, when the account has one, the second factor; neither is ever an argument.
  --url is the control-plane address (UDB_AUTH_TARGET). An https:// address with a public
  certificate needs nothing else; a private CA is given with --tls-ca.
  The sign-in is used when the environment sets no UDB_AUTH_TOKEN, and only for this
  broker. For a script or a service use a service account and UDB_AUTH_TOKEN.",
    },
    CmdHelp {
        name: "logout",
        group: "Auth & policy",
        summary: "End the sign-in of `udb login`.",
        usage: "udb logout",
        effect: "Ends the session at the broker and deletes the saved sign-in.",
        details: "",
    },
    CmdHelp {
        name: "file",
        group: "Files",
        summary: "Upload, download and list files through the broker's storage service.",
        usage: super::file_cli::USAGE,
        effect: "`upload` stores a new file; `download` writes the local file named by --out; `list` is read only.",
        details: "\
  It uses the saved sign-in (`udb login`) or UDB_AUTH_TOKEN, like `udb vault`.
  `upload` registers the file, sends the bytes to the link the broker signs and
  finalizes with their size and SHA-256. The object store must be reachable from
  this computer. `download` streams through the broker into a temporary file
  next to --out and gives it that name only when size and checksum are right; it
  replaces an existing file only with --force. The stored filename never decides
  where anything is written. Scopes: udb:storage:register-upload,
  udb:storage:finalize-upload, udb:storage:get-file,
  udb:storage:get-download-url, udb:storage:list-files. See docs/files.md.",
    },
    CmdHelp {
        name: "backup",
        group: "Files",
        summary: "Back up one tenant's rows to object storage, list the backups, restore one.",
        usage: super::backup_cli::USAGE,
        effect: "`start` writes a backup to object storage; `restore` writes rows into the target tenant; `list` and `show` are read only.",
        details: "\
  It calls the broker's backup service with the saved sign-in or UDB_AUTH_TOKEN.
  The broker needs UDB_ENCRYPTION_KEY, an object store and an ACTIVE catalog for
  the project. This is not a database backup. A restore refuses a tenant that
  already has data; --confirm repeats the target tenant id. Restoring into
  another tenant than the source takes --allow-cross-tenant and a platform
  administrator. Scopes: udb:backup:start-tenant-backup,
  udb:backup:list-backups, udb:backup:get-backup, udb:backup:restore-tenant.
  See docs/backup.md.",
    },
    CmdHelp {
        name: "vault",
        group: "Vault",
        summary: "Secrets, encryption keys and expiring database logins.",
        usage: super::vault_cli::USAGE,
        effect: "`put`, `delete`, `rotate` and `db-login create` change the vault; see below. `secret destroy` cannot be undone.",
        details: "\
  A secret value is never an argument: it comes from --value-file, standard input or a
  hidden prompt. It is printed only with --show; --out writes a file only you can read.
  `ui` serves the vault as a web page on this computer; people sign in there with their own
  UDB account and see what their rights allow. For a team, give --public-url https://<host>
  with a certificate (--page-cert, --page-key) or behind a proxy that has one.
  Effects: `put` stores a new version and keeps the old ones. `delete` hides a secret and
  `undelete` brings it back. `destroy` cannot be undone. `key rotate` makes a new version;
  text encrypted before still decrypts. `db-login create` creates a login in the database
  that ends by itself.
  Who may use which name is a policy rule (`udb policy apply`), for example:
    - role: db_engineer
      action: vault.secret.read      # read write list delete lease
      resource: env/billing/prod/postgres/*
  Keys: vault.key.use, .manage, .read. Database logins: vault.db_login.issue, .list.
  A tenant without such a rule is governed by the scopes alone. See docs/vault.md.",
    },
    CmdHelp {
        name: "env list",
        group: "Vault",
        summary: "List the settings of a project you may see in the vault.",
        usage: "udb env list --env <name> [--group <group>] [--project <id>]",
        effect: "Read only. Shows names and groups, never values.",
        details: "",
    },
    CmdHelp {
        name: "env push",
        group: "Vault",
        summary: "Store the settings of a .env file in the vault.",
        usage: "udb env push --env <name> --group <group> --from <file> [--replace] [--project <id>]",
        effect: "Stores one secret per line, at env/<project>/<env>/<group>/<NAME>.",
        details: "\
  Refused when one of the names exists, unless --replace, which stores new versions. Values are taken exactly as
  written; `$` has no meaning. The group is what the policy rules are about, so put the
  database settings in one group and the AI keys in another.",
    },
    CmdHelp {
        name: "env pull",
        group: "Vault",
        summary: "Write the settings you may read to a .env file.",
        usage: "udb env pull --env <name> [--group <group>] --out <file> [--project <id>]",
        effect: "Writes a new file only you can read. An existing file is never changed.",
        details: "\
  Names you may list but not read are told, without a value. `udb run` needs no file at all.",
    },
    CmdHelp {
        name: "run",
        group: "Vault",
        summary: "Start a program with the settings you may read, without a file.",
        usage: "udb run --env <name> [--group <group>] [--project <id>] -- <command> [arguments]",
        effect: "Starts the program with the settings in its environment. Nothing is written to disk.",
        details: "\
  Ends with the exit code of the command.
  Example: udb run --project billing --env dev -- go run ./cmd/api",
    },
    CmdHelp {
        name: "auth login",
        group: "Auth & policy",
        summary: "Sign in through AuthnService.Login and save (or print) the access token.",
        usage: "udb auth login --username <u> --password-file <path> [--tenant <t>] [--project <p>] [--out <file>] [--addr <host:port>]",
        effect: "Opens a session at the broker; prints the token or writes it to --out.",
        details: "\
  Connects to --addr, else UDB_AUTH_TARGET (or UDB_GRPC_TARGET / UDB_GRPC_ADDR).
  The password is never a flag: --password-file is one line in a regular file
  that, on Unix, only its owner can read. With --out the token is written to an
  owner-only (0600) file, replacing it whole, and a JSON summary without the
  token is printed; without --out only the token is printed, so
  `export UDB_AUTH_TOKEN=$(udb auth login ...)` works. An account that requires
  a second factor is refused.",
    },
    CmdHelp {
        name: "auth grant",
        group: "Auth & policy",
        summary: "Manage typed service-account grants through the authenticated native API.",
        usage: "udb auth grant <create|get|list|replace|rotate-identity|transfer|revoke> --tenant <tenant-id> [flags]",
        effect: "`get` and `list` are read only. The others change what the service account may do, at once.",
        details: "\
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN.
  create:  --tenant <tenant-id> --user <uuid> --identity <svc-id> --scope <s> [--scope <s>…]
           [--project <p>] [--reason <r>]
  get:     --tenant <tenant-id> --user <uuid>
  list:    --tenant <tenant-id>
  replace: --tenant <tenant-id> --user <uuid> --scope <s> [--scope <s>…]
           --expected-revision <n> [--project <p>] [--reason <r>]
  transfer: --tenant <tenant-id> --from <uuid> --to <uuid> --expected-revision <n> [--reason <r>]
           (the only way to move a grant and its service identity to another account)
  rotate-identity: --tenant <tenant-id> --user <uuid> --identity <new-id>
           --expected-revision <n> [--reason <r>]
  revoke:  --tenant <tenant-id> --user <uuid> [--reason <r>]
  Wildcard/admin/owner scopes are always rejected. Replace and identity rotation
  bump the revision. A replace that only ADDS scopes (same project) carries the
  account's keys and bindings to the new revision; any other change invalidates
  them until each is reviewed (`udb auth api-key update`).",
    },
    CmdHelp {
        name: "auth api-key rotate",
        group: "Auth & policy",
        summary: "Give a key a new secret, with an optional overlap for a running service.",
        usage: "udb auth api-key rotate --key-id <prefix|uuid> [--overlap-seconds <n>] [--reason <r>] --out <file>",
        effect: "Creates a successor key. The old key ends at once, or after the overlap.",
        details: "  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The successor has the
  same owner, name and scopes; its secret is written to --out (a new owner-only file) or,
  with UDB_SHOW_SECRET=1, printed. --overlap-seconds (default 0, at most 604800) keeps the
  old key working that long; `udb auth api-key revoke` ends it at once. An old key that is
  running out cannot be updated or rotated again.",
    },
    CmdHelp {
        name: "auth api-key update",
        group: "Auth & policy",
        summary: "Review a key's scopes against its account's current grant, keeping the secret.",
        usage: "udb auth api-key update --key-id <prefix|uuid> --scope <s> [--scope <s>…]",
        effect: "Replaces the scopes of the key at once. The secret stays the same.",
        details: "  --key-id is the key prefix (`udbk_…`, the key_id every read returns) or the
  key's UUID (the key_id column of udb_authn.api_keys); both name the same key.
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The scopes REPLACE the
  key's scopes and must be within the service account's current grant (a scope
  outside it is refused). The key is re-pinned to the current grant revision.
  To add a scope to a running service: `udb auth grant replace` with the scope
  added, then this command with the key's scopes plus the new one. A token
  minted from the key carries the key's scopes within the grant.",
    },
    CmdHelp {
        name: "auth membership",
        group: "Auth & policy",
        summary: "Approve a service account from another tenant to act in a tenant (or every child tenant).",
        usage: "udb auth membership <create|list|revoke> [flags]",
        effect: "Changes in which tenants the service account may act.",
        details: "  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The caller administers
  the target tenant: an admin of it, of its DIRECT parent tenant, or a platform admin.
  Approvals from the parent or a platform admin may only name scopes the service
  account's ACTIVE home grant holds.
  create:  (--target-tenant <tenant-id> | --all-children) --user <uuid>
           --home-tenant <tenant-id> --scope <s> [--scope <s>…] --reason <r>
           [--project <p>] [--expires-in-days <1-365, default 365>] [--replace]
           --all-children approves into every direct child of UDB_TENANT_ID in one pass;
           --replace supersedes a standing approval (how a grant's new scope reaches it).
  list:    --target-tenant <tenant-id>
  revoke:  --target-tenant <tenant-id> --membership <id> --reason <r>
  Tokens a service exchanged under a replaced or revoked membership stop validating.
  --target-tenant '*' with list or revoke names the every-tenant declarations made by an
  identities file (platform admin).",
    },
    CmdHelp {
        name: "auth cert-binding",
        group: "Auth & policy",
        summary: "Manage mTLS certificate bindings through the authenticated native API.",
        usage: "udb auth cert-binding <create|list|revoke> --tenant <tenant-id> [flags]",
        effect: "`list` is read only. `create` lets a certificate sign in as the account; `revoke` ends that.",
        details: "\
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN.
  create: --tenant <tenant-id> --user <uuid> --selector-kind <k> --selector-value <v>
          [--scope <s>…] [--not-before-unix <seconds>] [--not-after-unix <seconds>]
          [--reason <r>]
  list:   --tenant <tenant-id>
  revoke: --tenant <tenant-id> --binding <id> [--reason <r>]
  Selector kinds: SPIFFE_URI, DNS_SAN, SUBJECT_CN, FINGERPRINT_SHA256. The
  account must hold an ACTIVE grant; --scope attenuates it (empty = full grant).
  Re-creating a REVOKED selector supersedes the old row in place (same id).",
    },
    CmdHelp {
        name: "auth role",
        group: "Auth & policy",
        summary: "Bind users and service accounts to data-plane roles; create and list roles.",
        usage: "udb auth role <bind|unbind|create|list|assignments|revoke> [flags]",
        effect: "`list` and `assignments` are read only. `create` makes a role. `bind` gives it to a user or service account; `unbind` and `revoke` take it away.",
        details: "\
  udb auth role bind --principal <id> --role <code> --tenant <uuid> [--project <p>] [--expires-at-unix <n>]
    PutRoleBinding — the binding the data-plane enforcer matches role-gated
    policies (`udb policy apply`) against. <id> is the bare user_id (for a service account, its
    user_id / API-key owner; its service identity also matches). <code> is the
    bare role code (`app_rw`, `svc_billing`), NOT `role:…`. <uuid> is the
    canonical tenant UUID; omit --project to bind across all projects. Takes
    effect within the enforcer snapshot TTL (5s by default).
  udb auth role unbind --principal <id> --role <code> --tenant <uuid> [--project <p>]
    Re-puts the same binding already expired, so the enforcer drops it.
  udb auth role create --code <code> [--scope <s>]... [--name <n>] [--description <d>] [--tenant <uuid>] [--project <p>]
    --scope is what a person with the role may call, such as udb:vault:get-secret. Service
    accounts get their scopes from their grant (`udb auth grant`), never from a role.
  udb auth role list [--domain <d>] [--all]
  udb auth role assignments --user <id> [--domain <d>]
    Lists AssignRole (`user_roles`) assignments, not `bind --principal` bindings.
  udb auth role revoke (--user <id> --role <role-UUID> | --assignment <id>) [--reason <r>]
    Ends such an assignment. `unbind` ends a `bind --principal` binding instead.
  Legacy: udb auth role bind --user <id> --role <role-UUID> (AssignRole; needs a
  Role row from `role create`; tenant/project from UDB_TENANT_ID/UDB_PROJECT_ID).\n\
  All verbs call the native authz API: set UDB_AUTH_TOKEN to an admin bearer
  (an `auth bootstrap user` organization owner is enough). PutRoleBinding is
  refused in governed mode — use the policy draft flow there.\n\
  Example: udb auth role bind --principal 3c1f…-sa --role svc_billing --tenant 00000000-0000-0000-0000-0000000d0001",
    },
    CmdHelp {
        name: "auth policy put",
        group: "Auth & policy",
        summary: "Write a control-plane Casbin governance rule (NOT the data-plane ABAC gate).",
        usage: "udb auth policy put --subject <s> --action <a> --resource <r> --effect <ALLOW|DENY> --tenant <t> --project <p>",
        effect: "Writes one governance rule.",
        details: "",
    },
    CmdHelp {
        name: "policy-lint",
        group: "Auth & policy",
        summary: "Lint ABAC policy files from UDB_ABAC_POLICY_FILE (nonzero on broken files).",
        usage: "udb policy-lint",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "check",
        group: "Schema & SQL",
        summary: "One verdict over catalog lint, policy lint and entity/policy coverage.",
        usage: "udb check [--policies <policies.yaml|json>] [--code <go dir> --identities <identities.yaml> --identity <service> [--purpose <p>] [--role <role>]] [--service-role <role>]…\n  udb check --policies <file> --identities <file> --identity <service> [--method <Service/Method>]… [--table <message>:<Action>[,<Action>]]…",
        effect: "Read only.",
        details: "  Runs the catalog lint (including projection options: unknown keys, and
  payload_fields / fts_columns naming missing, encrypted or PII columns), the
  policy lint and the entity coverage check, prints one JSON report and exits 1
  when any part has an error. Policies come from --policies, else
  UDB_ABAC_POLICY_FILE; without either the policy checks are skipped.
  The coverage check names, as warnings: a table no rule allows; a table only
  other roles may use, when --service-role (or the roles of --identities) says
  which roles services hold; and an event topic without a rule for
  EnqueueOutboxEvent or PublishCDC (outbox_topic in the protos, and a table's
  cdc_topic for PublishCDC).
  --code uses the Go AST to resolve generated-store calls, aliases, typed
  parameters and receiver fields, including declarations in sibling files.
  Requires Go on PATH; only the embedded standard-library analyzer is compiled.
  --identities and --identity select the declared account, tenant, project and
  grant scopes. --purpose declares the deployment purpose; a literal
  WithMetadata request override takes precedence. Missing/dynamic purposes,
  ambiguous entities and unproven conditional grants are reported as findings.
  --role supplies a known role; --subject must match the declared account or
  service identity. This is a coverage check; verify live role bindings too.
  --method and --table ask, before a deploy, whether the account may call a native
  method or use a table. `rights` names what is missing for each: the scope, the
  credential type, or the policy row to add. Example:
    udb check --policies policies.yaml --identities identities.yaml --identity svc-billing \\
      --method VaultService/GetSecret --table billing.v1.Invoice:Select,Upsert",
    },
    CmdHelp {
        name: "gen calls",
        group: "Scaffold",
        summary: "Write the client and server files of audio and video calls.",
        usage: "udb gen calls [--server go|ts|python|none] [--client react|web|none] [--server-dir <dir>] [--client-dir <dir>] [--package <go package>] [--force]",
        effect: "Writes the call files into your project.",
        details: "  The client (udb-call.js with types; --client react, the default, adds a hook
  and a view) joins, reconnects and comes back after a reload over routes on
  your own server, so the page never holds a UDB credential. --server writes
  the file that serves those routes; fill in its `authorize`, until then it
  refuses everyone. Files go to ./calls-client and ./calls.
  Running it again updates udb-call.js and keeps the files that are yours to
  change; --force replaces those too. See docs/calls.md.",
    },
    CmdHelp {
        name: "gen edge",
        group: "Scaffold",
        summary: "Print the proto for an edge table projected as a graph relationship.",
        usage: "udb gen edge <source table> -[REL{prop:type,...}]-> <target table> [--package <pkg>] [--message <Name>]",
        effect: "Prints the proto. Writes nothing.",
        details: "  Emits a message with a UUID key, the tenant column, a foreign key to each
  endpoint and a graph_store declaring the relationship type (REL) and the
  endpoint fields; the listed properties (string, int64, int32, double, bool,
  timestamp) become relationship properties. Example:
    udb gen edge notes -[RELATED{weight:double}]-> notes --package acme.notes.v1",
    },
    CmdHelp {
        name: "upgrade",
        group: "Admin",
        summary: "List the breaking changes between two versions that touch this project.",
        usage: "udb upgrade --check --from <x.y.z> [--to <x.y.z>] [--repo <dir>] [--dsn <dsn>]",
        effect: "Read only.",
        details: "  Reads the `Breaking for callers` entries of every release after --from up to
  --to (default: this binary), searches --repo (default .) for each entry's code
  detectors and runs its read-only SQL probes against --dsn (or UDB_PG_DSN).
  Prints each change with where it hits and its fix; exits 1 when any applies.",
    },
    CmdHelp {
        name: "upgrade can-start",
        group: "Admin",
        summary: "Say whether this version would start on the database, changing nothing.",
        usage: "udb upgrade can-start [<proto-root> [<namespace>]] [--dsn <dsn>] [--json]",
        effect: "Read only.",
        details: "  Run it with the NEW binary and the protos it will serve, in the broker's
  environment, before you upgrade or downgrade. It runs the refusals of `udb
  serve` itself (version pin, security posture, stored catalogs, lint, blocked
  and unapproved changes, existing rows, refused downgrades) and lists the
  recorded release and the pending changes with their safety. It writes nothing
  to the database, takes no startup lock and creates no system table. It cannot
  tell whether the role may apply what is pending; the report says what it left
  unchecked. Exit codes: 0 would start, 1 would refuse.",
    },
    CmdHelp {
        name: "upgrade step-back",
        group: "Admin",
        summary: "Let an older broker start again on a database a newer one migrated.",
        usage: "udb upgrade step-back [--to <checksum>] [--older-version <x.y.z>] [--yes] [--dsn <dsn>]",
        effect: "Read only without --yes. With it, an earlier recorded schema is the current one again; do it with every newer broker stopped.",
        details: "  Run it with the NEWER binary, with every newer broker stopped, before you start
  the older one. Without --yes it only reports. It makes an earlier recorded
  schema (default: the one before the current, only when the running release brought
  the current one; otherwise name it with --to) the current one again, so the
  older broker no longer reads the added tables and columns as things to drop.
  They stay, with their data, and the newer broker picks them up when it returns.
  Refused (exit 3) when the newer schema did more than add, for example retyped or
  dropped a column; then only a backup leads back. Also refused when a reviewed catalog
  transition was applied and staged since: a broker before 0.6.32 checks its plan again at every
  start and may refuse it. --older-version 0.6.32 (or newer) says the older one does not.
  Reads UDB_PG_DSN or --dsn.",
    },
    CmdHelp {
        name: "self verify",
        group: "Admin",
        summary: "Check a udb binary against its release's published sha256.",
        usage: "udb self verify [--version <x.y.z>] [--tier full] [--file <path>] [--manifest <manifest.json>]",
        effect: "Read only. Downloads the release manifest.",
        details: "  Downloads manifest.json (checked against manifest.json.sha256) for the version
  (default: this binary's) and compares size and sha256 of --file (default: this
  executable). UDB_RELEASE_BASE_URL points at a mirror; --manifest works offline.",
    },
    CmdHelp {
        name: "self install",
        group: "Admin",
        summary: "Download a release binary and install it only if its sha256 matches.",
        usage: "udb self install --version <x.y.z> [--tier full] [--to <path>]",
        effect: "Downloads a binary and replaces the one at --to, only when the checksum matches.",
        details: "  Picks the asset for this OS/arch and tier from the release manifest, verifies
  size and sha256, then writes it to --to (default ./udb or ./udb.exe) through a
  staging file and rename, so a failed download never replaces a working binary.",
    },
    CmdHelp {
        name: "policy diff",
        group: "Auth & policy",
        summary: "Show how a tenant's live policies differ from a policy file.",
        usage: "udb policy diff -f <policies.yaml|json> --tenant <uuid> [--overlay <file>]… [--dsn <dsn>]",
        effect: "Read only.",
        details: "  Reads a list of policies (or {tenant, policies}) and compares the whole rule,
  purpose, conditions and scopes included, against the tenant's active rows in
  udb_authz.policy_rules. A policy naming another tenant is refused. Postgres-direct
  (UDB_PG_DSN / DATABASE_URL / --dsn).
  decision_changes lists who would lose access (allow_to_deny) and who would gain it
  (deny_to_allow), by role or subject, resource and action, as the broker itself would
  decide; it asks only what a changed rule can reach and says when a limit left
  something out. Role bindings are not followed. A warning is printed when these rules
  end default-allow (UDB_ABAC_DEFAULT_ALLOW, read from this environment).",
    },
    CmdHelp {
        name: "policy apply",
        group: "Auth & policy",
        summary: "Reconcile a tenant's policies to a policy file (one transaction).",
        usage: "udb policy apply -f <policies.yaml|json> --tenant <uuid|*> [--overlay <file>]… [--dsn <dsn>] [--by <name>] [--allow-policy-removal <id>]… [--additive]",
        effect: "Adds the missing rules in one transaction; every broker follows. Removes a rule only when you name it.",
        details: "  Adds the declared rules that are missing, for that tenant only, then appends
  an authz revision so every replica reloads. Applying the same file twice changes
  nothing. Active rules the file no longer declares stop the run with nothing changed;
  --allow-policy-removal <id>, once for every rule, soft-deletes the named ones;
  the refusal lists them. There is no blanket flag. --additive only adds: it never removes or
  changes another rule and lists the rules it kept (a partial file is safe).
  --tenant '*' reconciles the platform-wide rules (tenant '*', applied in every
  tenant) from their own file; it needs the database DSN (platform authority).
  UDB's seeded organization_owner rule is never removed.",
    },
    CmdHelp {
        name: "policy export",
        group: "Auth & policy",
        summary: "Write a tenant's live policy rules as a file `udb policy apply` reads.",
        usage: "udb policy export --tenant <uuid|*> [-o <policies.yaml|json>] [--dsn <dsn>]",
        effect: "Read only on the database; writes a file with -o.",
        details: "  Reads the tenant's active rows in udb_authz.policy_rules (Postgres-direct:
  UDB_PG_DSN / DATABASE_URL / --dsn) and prints {tenant, policies} as JSON, or
  writes it to -o (YAML for .yaml/.yml, else JSON). `udb policy diff -f <file>
  --tenant <uuid>` on the export shows no change.",
    },
    CmdHelp {
        name: "identity diff",
        group: "Auth & policy",
        summary: "Show how service-account grants differ from an identities file.",
        usage: "udb identity diff -f <identities.yaml> [--tenant <uuid>] [--allow-transfer] [--allow-binding-removal]",
        effect: "Read only.",
        details: "  File: {tenant, service_accounts: [{account, identity, project, scopes, reason}]}.
  Plans create / rotate-identity / replace-scopes per account. An identity held
  by another account is refused (UDB_GRANT_OWNED_BY_OTHER) unless
  --allow-transfer. Grants the file does not declare are reported, never revoked.
  `will_stop` names the API keys and certificate bindings that work now and
  would stop when the file is applied, with the reason.
  An account may declare `tenants: all` (every tenant, now and new; platform
  admin only) or `tenants: [<id>, …]`, with optional `tenant_scopes` (default:
  its scopes without udb:authn:exchange-tenant-token, which it must hold) and
  `tenants_expire_in_days` (default 365). A key may declare `overlap_seconds`
  with `rotate_from`: the old key keeps working that long (at most 604800).",
    },
    CmdHelp {
        name: "identity apply",
        group: "Auth & policy",
        summary: "Reconcile service-account grants to an identities file.",
        usage: "udb identity apply -f <identities.yaml> [--tenant <uuid>] [--allow-transfer] [--allow-binding-removal]",
        effect: "Creates and changes service-account grants, roles and certificate bindings.",
        details: "  Runs the `identity diff` plan through the authn API (UDB_AUTH_TARGET,
  UDB_AUTH_TOKEN). Refuses to change anything if any account is refused. An
  account's optional `roles:` and `cert_bindings:` are added; undeclared ones
  stay unless --allow-binding-removal is given.",
    },
    CmdHelp {
        name: "projection status",
        group: "Admin",
        summary: "Check an entity's projections (vector, search, graph, cache) against its rows.",
        usage: "udb projection status <message type> [--project <id>]",
        effect: "Read only.",
        details: "  Samples every projection target of the entity and reports divergent and
  missing rows per target (ScanProjectionDrift on UDB_GRPC_TARGET; admin bearer
  in UDB_AUTH_TOKEN).",
    },
    CmdHelp {
        name: "projection backfill",
        group: "Admin",
        summary: "Repair an entity's projections: enqueue a task for every missing or divergent row.",
        usage: "udb projection backfill <message type> [--project <id>] [--limit <rows, default 10000>]",
        effect: "Queues repair work; the broker then writes the missing copies. Your rows stay as they are.",
        details: "  Scans up to --limit canonical rows and enqueues projection repair tasks, which
  the projection workers apply. Run `udb projection status` afterwards to confirm.",
    },
    CmdHelp {
        name: "events tail",
        group: "Diagnostics",
        summary: "Print the events on a topic as JSON lines (optionally decoded).",
        usage: "udb events tail <topic pattern> [--since <event id>] [--decode] [--max <n>]",
        effect: "Read only.",
        details: "  Subscribes with PublishCDC on UDB_GRPC_TARGET (bearer in UDB_AUTH_TOKEN) and
  prints one JSON line per event. --decode unwraps the outbox envelope into the
  domain event; --since resumes after an event id; --max stops after n events.",
    },
    CmdHelp {
        name: "resources list",
        group: "Diagnostics",
        summary: "List the collections, graphs, indexes or buckets a backend holds.",
        usage: "udb resources list --backend <qdrant|neo4j|elasticsearch|s3|…>",
        effect: "Read only.",
        details: "  Calls ListResources on the data plane; use it to inspect vector collections
  (--backend qdrant) and graphs (--backend neo4j) the projections created.",
    },
    CmdHelp {
        name: "up",
        group: "Admin",
        summary: "Take a project from its protos to a served catalog, then apply its udb.yaml.",
        usage: "udb up [-f udb.yaml] [--project <id>] [--tenant <uuid>] [--dsn <dsn>] [--proto <dir>] [--dry-run] [--yes] [--approve <run-id>] [--allow-transfer] [--allow-policy-removal <id>]… [--allow-binding-removal] [--overwrite-seed] [--accept-restore-only] [--json]",
        effect: "Creates or updates the tables, makes the catalog ACTIVE and applies udb.yaml. Running it again continues or changes nothing.",
        details: "  A catalog transition after which the broker on the recorded schema no longer
  starts is announced on stderr first, with the release and the way back. When
  only a restored backup leads back, pass --accept-restore-only; neither --yes nor
  --approve covers it. In a script that run stops as a waiting step and applies
  nothing. A first install and a run without schema changes say nothing.

  Steps, one stderr line each ([ok] [done] [skipped] [next] [failed]):
    inputs        project, tenant, DSN, protos (flags > udb.yaml > UDB_PROJECT_ID,
                  UDB_TENANT_ID, UDB_PG_DSN, UDB_PROTO_ROOT)
    manifest      the effective manifest `serve` stores
    database-role warns when the role is a superuser or has BYPASSRLS
    schema        the database against the protos (`udb verify --live`); an
                  EMPTY database (no ACTIVE catalog and none of the tables) is
                  created here
    catalog       none ACTIVE: bootstrap. Same protos: skipped. Different
                  protos: the reviewed transition through the broker
                  (UDB_AUTH_TOKEN, UDB_GRPC_TARGET or catalog.target); it stops
                  at the plan until --approve <run-id> names that run (or you
                  confirm at the terminal). Responses: .udb/transitions/
    admin         the declared first administrator, created when missing;
                  refused when the username belongs to another tenant
    policies      `udb policy apply`; rules the file dropped stop the run until
                  --allow-policy-removal <id> names each one
                  (platform_policies_file is applied to tenant `*` first)
    identities    `udb identity apply`
    vault         creates missing transit keys; never rotates one
    embedding     RegisterModel/RegisterSource (+ first backfill)
    seed          `udb data seed`
    check         `udb check` (report only)
    runtime-flags `udb env fill --check` on ./.env (report only)
  A [next] line prints `Next:` (the exact command) and `Needs:` (what that
  command needs). Exit codes: 0 done/skipped, 3 stopped at a step that needs a
  person, 1 a step failed, 2 inputs missing. --dry-run changes nothing and exits
  0. --yes confirms changes that need no review and is required for every
  change under UDB_ENV=production (which never prompts or migrates); it never
  approves a reviewed transition.
  udb.yaml: {tenant, project, proto_root, proto_namespace, catalog {target},
  admin {username, email, password_ref, tenant_code, platform_admin},
  operator {username, password_ref}, policies | policies_file,
  policy_overlays, platform_policies_file, service_accounts |
  service_accounts_file, vault {transit_keys [{name, algorithm}]},
  embedding {models, sources}, seed | seed_file}. Paths are relative to the
  file. password_ref is {env} or {file, generate}. Without UDB_AUTH_TOKEN the
  broker steps sign in as operator (else admin); with no broker running they
  end in [next]. Running it twice changes nothing.",
    },
    CmdHelp {
        name: "migrate storage",
        group: "Admin",
        summary: "Copy objects written before tenant-namespaced keys under their tenant.",
        usage: "udb migrate storage --bucket <name> --tenant <uuid> [--prefix <p>] [--limit <n>] [--dry-run]",
        effect: "Copies objects under their tenant. The old objects stay.",
        details: "  Since 0.5.0 object keys are stored as __udb_t/<tenant>/<key>; objects from
  earlier versions sit at their bare key and the object RPCs no longer find them.
  This copies each bare key under the named tenant (the owner of a pre-0.5.0,
  single-tenant deployment) and never deletes the source. The broker warns at
  startup while bare keys remain; UDB_STORAGE_LAYOUT_STRICT=true makes it refuse
  to start instead.",
    },
    CmdHelp {
        name: "subject purge",
        group: "Admin",
        summary: "Erase one data subject in your tenant and keep a signed receipt.",
        usage: "udb subject purge <subject id> [--reason <r>] [--dry-run] [--receipt-out <file.jws>]",
        effect: "Deletes every row of the person. Cannot be undone.",
        details: "  Calls PurgeSubject (UDB_GRPC_TARGET, admin bearer in UDB_AUTH_TOKEN): every
  row whose owner_field column names the subject, in every catalog table, goes
  through the normal delete path (vectors, graph, search, caches and events
  follow), then soft-delete tombstones are removed. The receipt is signed with
  the broker's active key; check it with `udb compliance verify-receipt`.
  It does not touch the sign-in account: `udb auth user erase` does. The reply
  lists what else is not covered.",
    },
    CmdHelp {
        name: "compliance verify-receipt",
        group: "Admin",
        summary: "Verify a PurgeSubject erasure receipt's signature and print its claims.",
        usage: "udb compliance verify-receipt -f <receipt.jws|-> [--public-key <pem file>]",
        effect: "Read only.",
        details: "  The public key defaults to UDB_JWT_PUBLIC_KEY (inline PEM or path).",
    },
    CmdHelp {
        name: "schema change",
        group: "Schema & SQL",
        summary: "Plan, check, approve, apply, activate and verify one schema change.",
        usage: "udb schema change [-f udb.yaml] [--project <id>] [--tenant <uuid>] [--dsn <dsn>] [--proto <dir>] [--target <broker>] [--policies <policies.yaml>] [--yes] [--accept-restore-only] [--json] [--rehearse (--rehearse-dsn <dsn> | --copy --copy-server <dsn> [--copy-free-path <dir>] [--copy-without-space-check] [--drop-copy])]",
        effect: "Without --yes it stores a plan and stops. With --yes it changes the tables and the served catalog.",
        details: "  Without --yes it checks the existing rows, plans the reviewed transition and
  stops (exit 3); --yes approves that run and carries it through. It needs a
  serving broker and an operator bearer (UDB_AUTH_TOKEN, or `operator:` in
  udb.yaml); --dsn (or UDB_PG_DSN) is a role that reads every row it counts.
  A change after which the broker on the recorded schema no longer starts is
  named before it is applied, with the release and the way back. When only a
  restored backup leads back, --yes is not enough: add --accept-restore-only.
  In a script the warning goes to stderr; without the flag such a change exits 3
  and applies nothing, and no question is asked.
  Running it again after a failure continues the same run. It fails when a
  touched table holds fewer rows than before although the change removes none,
  and lists new tables no rule lets a service use. --policies adds the rules of that
  file that name a new table, right after the activation; it changes no other rule.
  --rehearse runs the change on a copy, without a broker: no event, webhook or
  notification leaves it. The live database itself is refused. --copy makes the
  copy with pg_dump | pg_restore after checking free space. Exit codes: 0 done,
  3 waiting for --yes, 1 a step failed, 2 inputs missing.",
    },
    CmdHelp {
        name: "schema drop-copy",
        group: "Schema & SQL",
        summary: "Drop a rehearsal copy that `udb schema change --copy` made.",
        usage: "udb schema drop-copy --copy-server <dsn> --database <name>",
        effect: "Drops the copy database. Refuses every other database.",
        details: "  Refuses a database this command did not create.",
    },
    CmdHelp {
        name: "db backup-drill",
        group: "Admin",
        summary: "Prove a backup: dump, restore into a new database, compare, drop it.",
        usage: "udb db backup-drill --target-server <dsn> [--dsn <dsn>] [--database <name>] [--json]",
        effect: "Creates a new database on the target server, compares it and drops it. The source is only read.",
        details: "  --dsn (or UDB_PG_DSN) is the database to back up; it is read in one read-only
  snapshot and never written. --target-server is a database on the server to
  restore on, as a role that may create databases. The drill creates a new
  database there (--database names it; an existing one is refused), restores the
  pg_dump with pg_restore, compares the row count and a checksum of every table,
  prints how long each step took, and drops what it created. Both roles must
  read every row (a superuser, or BYPASSRLS with pg_read_all_data). Needs
  pg_dump and pg_restore of the server's version or newer on PATH, and disk space for the
  dump here and for a second copy on the target server. Roles, grants, object
  storage and other backends are not part of it. Exit codes: 0 the backup
  restores, 1 it does not or a table differs, 2 inputs missing.",
    },
    CmdHelp {
        name: "db check-isolation",
        group: "Auth & policy",
        summary: "Prove that one tenant cannot read, change or delete another's rows.",
        usage: "udb db check-isolation [--dsn <dsn>] [--proto <dir>] [--tenant-b <id>] [--project-b <id>] [--blind-max-mb <n>] [--json]",
        effect: "Tries writes in one transaction and rolls it back; no row changes.",
        details: "  Connect as the role the application queries run as: a superuser or BYPASSRLS
  role is refused, because row security does not apply to it. In one transaction
  that is rolled back it takes, for every tenant-scoped table, a tenant whose
  rows it can see and tries to read, update and delete them as another tenant;
  where a table has its own UPDATE or DELETE policy it also writes without a
  WHERE clause, up to --blind-max-mb (default 64). It holds row locks until the
  rollback and fires the tables' triggers; sequences a trigger uses stay
  advanced. UDB's own tables that do not force row security are listed as not
  checked. It proves the database layer, not the broker's own filtering. Exit
  codes: 0 isolated, 1 a table leaks (each is named), 2 not run or nothing could
  be checked.",
    },
    CmdHelp {
        name: "db prepare-sql",
        group: "Admin",
        summary: "Print the SQL a database administrator runs before the first start.",
        usage: "udb db prepare-sql [--proto <dir>] [--role <name>] [--database <name>]",
        effect: "Prints SQL. Connects to nothing.",
        details: "  A role without SUPERUSER or BYPASSRLS, its database, and the extensions the
  protos declare. It connects to nothing. Run with psql:
  psql -v ON_ERROR_STOP=1 -v password='<choose>' -f prepare.sql",
    },
    CmdHelp {
        name: "data seed",
        group: "Admin",
        summary: "Add the missing seed rows from a file through the broker.",
        usage: "udb data seed -f <seed.yaml|json> [--tenant <uuid>] [--project <id>] [--dry-run] [--overwrite]",
        effect: "Adds missing rows; changes existing ones only with --overwrite.",
        details: "  File: {tenant, project, entities: [{message_type, conflict_fields, records: [...]}]}.
  Each record is an Insert on the data plane (UDB_GRPC_TARGET, bearer in
  UDB_AUTH_TOKEN, purpose UDB_PURPOSE or \"seed\"), so policies, tenancy and
  events apply exactly as for an application write. An existing row is left as
  it is; --overwrite upserts the declared values over rows that differ
  (compared by conflict_fields).",
    },
    CmdHelp {
        name: "authz explain",
        group: "Auth & policy",
        summary: "Ask the live policy engine whether a principal may do an action, and why not.",
        usage: "udb authz explain <subject> <action> <resource> [--tenant <uuid>] [--project <p>] [--purpose <p>] [--credential <SERVICE_ACCOUNT|BEARER_JWT|SESSION|API_KEY|MTLS>] [--role <code>] [--brief]",
        effect: "Read only.",
        details: "  Calls AuthzService.CheckAccess against the running broker (UDB_AUTH_TARGET,
  with the bearer in UDB_AUTH_TOKEN) and prints the decision as JSON. A denial
  includes the broker's diagnosis: the closest rule for that action and object
  in the tenant and the attribute it fails on (purpose, project, scopes,
  subject/role, conditions).
  --project (default UDB_PROJECT_ID) is the project the question is asked in: a
  rule bound to a project never matches a question without one.
  Who is evaluated: a cross-tenant admin token is answered for <subject>; any
  other token is answered for its own caller (a service account holding
  udb:authz:check-access-for may ask about a person of its tenant).
  `evaluated_subject` names who was evaluated, and when it is not <subject>,
  `next_step` says so instead of suggesting a grant.
  `matched_policy_ids` lists the first 20 evaluated candidates and `… N more`
  (`matched_policy_count` has the total); --brief prints only the decision,
  who was evaluated, the reason and the next step.
  When <resource> names a native RPC (`ConfigService/PutFlag`, a full
  `/pkg.Service/Method` path or `native.rpc:Service/Method`), the output also
  lists its credential-type rule (endpoint_security.allowed_credential_types,
  read offline from this binary); with --credential it says whether that type
  is admitted. `next_step` is the one thing to do: the credential rule when it
  refuses the type, else the `udb policy apply` grant (plus the
  `udb auth role bind` step when --role names the role to grant).",
    },
    CmdHelp {
        name: "authz check",
        group: "Auth & policy",
        summary: "`udb authz explain` with flags instead of positionals.",
        usage: "udb authz check --user <id> --action <a> --object <r> [--tenant <uuid>] [--project <p>] [--purpose <p>] [--credential <type>] [--role <code>] [--brief]",
        effect: "Read only.",
        details: "  Same command and output as `udb authz explain`; see `udb help authz explain`.",
    },
    CmdHelp {
        name: "authz simulate",
        group: "Auth & policy",
        summary: "Show which decisions a candidate policy bundle would change (SimulatePolicy).",
        usage: "udb authz simulate --bundle <bundle.json> [--draft <id>] [--tenant <uuid>] [--project <p>] [--persist] [--policy-version <id>]",
        effect: "Read only.",
        details: "  The bundle holds candidate policies, role_bindings, relationship_tuples and
  simulation `cases`; the broker evaluates every case against the active
  snapshot and the candidate and returns the allow/deny diff.",
    },
    CmdHelp {
        name: "authz policy put",
        group: "Auth & policy",
        summary: "Write one data-plane ABAC rule through the broker (PutAuthzPolicy).",
        usage: "udb authz policy put --tenant <uuid|*> --action <a> --resource <r> [--subject <s>] [--role <code>] [--project <p>] [--purpose <p>] [--effect ALLOW|DENY] [--priority <n>] [--scope <s>]… [--condition key=value]… [--relationship <rel>] [--id <uuid>] [--disabled]",
        effect: "Writes one rule; every broker follows.",
        details: "  The same rule `udb policy apply` declares, one at a time, through the
  broker's tenant checks: --tenant '*' (a rule in every tenant) needs a
  cross-tenant admin token. Without --id the row id is derived from the rule,
  so putting the same rule twice writes one row. Malformed values (effect,
  priority, condition) are refused, never defaulted. Needs UDB_AUTH_TOKEN with
  udb:authz:put-authz-policy; refused in governed mode (use the draft flow).",
    },
    CmdHelp {
        name: "authz policy list",
        group: "Auth & policy",
        summary: "List a tenant's data-plane ABAC rules in the policy-file vocabulary.",
        usage: "udb authz policy list --tenant <uuid|*> [--subject <s>] [--object <r>] [--all]",
        effect: "Read only.",
        details: "  ListPolicyRules; --all includes inactive rows. A tenant-bound token only
  sees its own tenant's rules.",
    },
    CmdHelp {
        name: "authz policy delete",
        group: "Auth & policy",
        summary: "Soft-delete one data-plane ABAC rule by id (DeletePolicyRule).",
        usage: "udb authz policy delete <policy id> [--tenant <uuid>]",
        effect: "Turns the rule off; every broker follows. It stays in the audit trail.",
        details: "  The rule stays in the audit trail (deleted_at, is_active=false); every broker
  drops it at its next snapshot reload. Refused in governed mode.",
    },
    CmdHelp {
        name: "proto export",
        group: "SDK & native",
        summary: "Vendor UDB's annotation protos so app protos can import udb/core/common/v1/db.proto.",
        usage: "udb proto export --out <dir> [--no-buf-yaml] [--yes] [--fmt]",
        effect: "Writes the annotation protos into the output folder.",
        details: "\
  Sibling verb: `udb proto fmt [<dir>] [--check]` re-wraps long UDB field
  annotations onto one physical line (narrower than `buf format`).",
    },
    CmdHelp {
        name: "sdk generate",
        group: "SDK & native",
        summary: "Generate/refresh a language SDK from the embedded RPC manifest + templates.",
        usage: "udb sdk generate --lang <ts|python|go|java|csharp|php|rust|all> [--entities-only] [--per-package [--only <package,…>]] [--out <dir>] [--surface <…>] [--check]",
        effect: "Writes the generated SDK files (with --per-package also removes generated files of proto packages that have no entity left); nothing with --check.",
        details: "\
  --check renders the requested output and exits 1 if any generated file is
  missing or stale, without changing the output tree. Use the same selectors,
  --templates, --project-proto and --go-package as normal generation.
  --per-package (with --project-proto, --lang go, ts or python) writes one entity
  file per proto package, udb_entities_<package>_gen.<ext>, and only the entity
  files. For Go, udb_entities_gen.go then holds what the package files share. The
  output is sorted and has no timestamps. --only regenerates the named packages
  and leaves the other files unchanged; an unknown name is refused.
  Sibling verbs: `udb sdk manifest` (dump the RPC surface as JSON),
  `udb sdk list-langs` (available template dirs).",
    },
    CmdHelp {
        name: "native list",
        group: "SDK & native",
        summary: "Inspect the descriptor-derived native-service contract.",
        usage: "udb native <list|manifest|docs|lint|contract-diff|contract-baseline> [--json]",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "init",
        group: "Scaffold",
        summary: "Project-aware scaffold planner/executor.",
        usage: "udb init [--profile <p>] [--backend <b>…] [--native-service <s>…] [--yes] [--dry-run]",
        effect: "Writes the files of the scaffold into the project; nothing with --dry-run.",
        details: "",
    },
    CmdHelp {
        name: "init-project",
        group: "Scaffold",
        summary: "Scaffold a minimal project (sample proto, config, DDL, docker-compose).",
        usage: "udb init-project",
        effect: "Writes the files of a small project into this folder.",
        details: "",
    },
    CmdHelp {
        name: "app init",
        group: "Scaffold",
        summary: "Scaffold an app integration wiring the UdbProject facade.",
        usage: "udb app init --lang <l> --services <s,…> --tenant <t> --project <p> --out <dir>",
        effect: "Writes files into --out.",
        details: "",
    },
    CmdHelp {
        name: "dev up",
        group: "Scaffold",
        summary: "Start/stop/test the local sandbox: Docker compose, or --embedded with no Docker.",
        usage: "udb dev <up|down|smoke> [<service>] [--yes] | udb dev <up|down> --embedded [--pg-version <v>] [--pg-port <p>]",
        effect: "Starts a local database and broker on this machine.",
        details: "  --embedded downloads a PostgreSQL build for this platform once (sha256-checked,
  cached in ~/.udb/postgresql; UDB_POSTGRES_BINARIES_URL for a mirror), runs a
  private cluster under .udb/dev/, starts `udb serve` against it and, on first
  start, bootstraps tenant `dev` with user `admin` (credentials printed once and
  saved in .udb/dev/bootstrap.json). Without UDB_KAFKA_BROKERS, CDC uses the
  durable PostgreSQL journal and authenticated subscriber streams.",
    },
    CmdHelp {
        name: "admin force-sync",
        group: "Admin",
        summary: "Force the startup lifecycle from the CLI and exit with a JSON report.",
        usage: "udb admin force-sync",
        effect: "Changes the database: runs the schema steps of a start without serving.",
        details: "",
    },
    CmdHelp {
        name: "admin release-lock",
        group: "Admin",
        summary: "Terminate the PG session(s) holding the startup advisory lock (clear a stale lock).",
        usage: "udb admin release-lock",
        effect: "Ends the database sessions that hold the start lock. A broker that is just starting fails.",
        details: "Run against the DIRECT DSN, not a pooler.",
    },
    CmdHelp {
        name: "admin reset-db",
        group: "Admin",
        summary: "Drop all UDB-managed schemas + ledger tables (DESTRUCTIVE; needs --yes).",
        usage: "udb admin reset-db --yes",
        effect: "Deletes every table UDB manages, with all rows. Cannot be undone.",
        details: "",
    },
    CmdHelp {
        name: "admin dry-run",
        group: "Admin",
        summary: "Generate the SQL plan and exit WITHOUT applying (safe on production).",
        usage: "udb admin dry-run",
        effect: "Applies nothing.",
        details: "",
    },
    CmdHelp {
        name: "admin verify-audit",
        group: "Admin",
        summary: "Verify the tamper-evident admin audit-log hash chain.",
        usage: "udb admin verify-audit [--limit <n>]",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "sync-migrations",
        group: "Admin",
        summary: "Sync db_ops/migrations with the current proto AST.",
        usage: "udb sync-migrations [--force-bootstrap] [--backend <b>]",
        effect: "Writes migration files under db_ops/migrations. Touches no database.",
        details: "",
    },
    CmdHelp {
        name: "compat-matrix",
        group: "Diagnostics",
        summary: "Print the authoritative supported proto-annotation matrix as JSON.",
        usage: "udb compat-matrix",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "explain",
        group: "Diagnostics",
        summary: "Explain the generated DDL/DSN/policies for a message type.",
        usage: "udb explain",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "health-check",
        group: "Diagnostics",
        summary: "Lightweight Docker HEALTHCHECK — exit 0 if healthy.",
        usage: "udb health-check",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "tracker-ddl",
        group: "Diagnostics",
        summary: "Emit the migration-ledger table DDL to stdout.",
        usage: "udb tracker-ddl",
        effect: "Read only.",
        details: "",
    },
    CmdHelp {
        name: "config-skeleton",
        group: "Diagnostics",
        summary: "Emit a default MigrationOptions config skeleton as JSON.",
        usage: "udb config-skeleton",
        effect: "Read only.",
        details: "",
    },
];

/// Answer `--help`/`-h`/`help [cmd]`/no-args and `--version`/`-V`, then exit.
/// Returns normally only when the args are a real command to parse.
pub(crate) fn handle_help_or_version(args: &[String]) {
    // Only as the first word: `udb self install --version <x>` has a flag of that name.
    if matches!(args.first().map(String::as_str), Some("--version" | "-V")) {
        println!("udb {}", env!("CARGO_PKG_VERSION"));
        process::exit(0);
    }

    let first = args.first().map(String::as_str);

    // `udb help [cmd...]`
    if first == Some("help") {
        if let [_, flag, dir] = args {
            if flag == "--write-docs" {
                match write_reference(std::path::Path::new(dir)) {
                    Ok(count) => println!("{count} pages written to {dir}"),
                    Err(err) => {
                        eprintln!("udb help --write-docs: {err}");
                        process::exit(1);
                    }
                }
                process::exit(0);
            }
        }
        let topic = args[1..].join(" ");
        if topic.is_empty() {
            print_top_level();
        } else {
            print_command_help(&topic);
        }
        process::exit(0);
    }

    // bare `udb`, or `udb --help` / `udb -h`
    if args.is_empty() || matches!(first, Some("--help") | Some("-h")) {
        print_top_level();
        process::exit(0);
    }

    // `udb <cmd> [sub...] --help|-h` — show that command's help.
    if args.iter().skip(1).any(|a| a == "--help" || a == "-h") {
        // Match the longest command prefix from the args (so "auth bootstrap
        // user --help" resolves to the 3-token command, "serve --help" to one).
        let non_flag: Vec<&str> = args
            .iter()
            .map(String::as_str)
            .take_while(|a| !a.starts_with('-'))
            .collect();
        let topic = non_flag.join(" ");
        print_command_help(&topic);
        process::exit(0);
    }
}

fn print_top_level() {
    println!(
        "udb {} — proto-driven multi-database broker\n",
        env!("CARGO_PKG_VERSION")
    );
    println!(
        "USAGE:\n  udb <command> [args] [flags]\n  udb help <command>      show a command's flags + example\n  udb <command> --help    same\n  udb --version\n"
    );
    println!("COMMANDS:");
    for group in GROUPS {
        let mut printed_group = false;
        for cmd in COMMANDS.iter().filter(|c| &c.group == group) {
            if !printed_group {
                println!("\n  {group}:");
                printed_group = true;
            }
            println!("    {:<22} {}", cmd.name, cmd.summary);
        }
    }
    println!(
        "\nTLS (every command that calls a broker):\n\
         \x20 --tls-ca <ca.pem>            CA that signed the broker's certificate (UDB_TLS_CA_FILE)\n\
         \x20 --tls-cert / --tls-key <pem> client certificate for mTLS (UDB_TLS_CERT_FILE, UDB_TLS_KEY_FILE)\n\
         \x20 --tls-server-name <name>     name in the certificate when it differs (UDB_TLS_SERVER_NAME)"
    );
    println!(
        "\nNew project? The bootstrap runbook (proto → bootstrap admin → seed ABAC →\n\
         login → CRUD) is in docs/enterprise-deployment.md and examples/ts_enterprise.\n\
         Ground truth for RPCs/annotations: `udb sdk manifest`, `udb native list`, `udb compat-matrix`."
    );
}

/// The file name of a group's page: `Auth & policy` is `auth-policy.md`.
fn group_file(group: &str) -> String {
    let words: Vec<String> = group
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();
    format!("{}.md", words.join("-"))
}

/// A cell of a markdown table.
fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('<', "&lt;")
}

/// The command reference as (file name, text): an index and one page per group.
/// It is the text of `udb help`, so the pages cannot say anything else.
fn reference_pages() -> Vec<(String, String)> {
    const NOTE: &str = "<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->\n";
    let mut index = format!(
        "{NOTE}# UDB commands\n\nWhat each command does and what it changes. `udb help <command>` \
         prints the same text.\n\n**Read only.** means that running it changes nothing.\n"
    );
    let mut pages = Vec::new();
    for group in GROUPS {
        let commands: Vec<&CmdHelp> = COMMANDS.iter().filter(|c| c.group == *group).collect();
        if commands.is_empty() {
            continue;
        }
        let file = group_file(group);
        index.push_str(&format!(
            "\n## [{group}]({file})\n\n| Command | What it does | Effect |\n|---|---|---|\n"
        ));
        let mut page = format!("{NOTE}# {group}\n\n[All commands](README.md)\n");
        for cmd in commands {
            index.push_str(&format!(
                "| [`udb {}`]({file}#{}) | {} | {} |\n",
                cmd.name,
                anchor(cmd.name),
                cell(cmd.summary),
                cell(cmd.effect)
            ));
            page.push_str(&format!(
                "\n## udb {}\n\n{}\n\n**Effect:** {}\n",
                cmd.name,
                cmd.summary.replace('<', "&lt;"),
                cmd.effect.replace('<', "&lt;")
            ));
            for block in [cmd.usage, cmd.details] {
                if !block.trim().is_empty() {
                    page.push_str(&format!("\n```text\n{}\n```\n", block.trim_end()));
                }
            }
        }
        pages.push((file, page));
    }
    pages.insert(0, ("README.md".to_string(), index));
    pages
}

/// The link target GitHub gives the heading `udb <name>`.
fn anchor(name: &str) -> String {
    format!("udb {name}")
        .to_lowercase()
        .chars()
        .filter_map(|c| match c {
            ' ' => Some('-'),
            c if c.is_alphanumeric() || c == '-' || c == '_' => Some(c),
            _ => None,
        })
        .collect()
}

fn write_reference(dir: &std::path::Path) -> Result<usize, String> {
    let fail = |err: std::io::Error| format!("cannot write to {}: {err}", dir.display());
    std::fs::create_dir_all(dir).map_err(fail)?;
    let pages = reference_pages();
    for (file, text) in &pages {
        std::fs::write(dir.join(file), text).map_err(fail)?;
    }
    Ok(pages.len())
}

/// What `udb help <topic>` resolves to.
#[derive(Debug, PartialEq, Eq)]
enum HelpTopic {
    One(&'static str),
    /// A command word with several subcommands (`authz`, `policy`): list them
    /// rather than pick one, so `udb authz --help` never prints `check` alone.
    Group(Vec<&'static str>),
    Unknown,
}

fn resolve_help_topic(topic: &str) -> HelpTopic {
    let topic = topic.trim();
    if let Some(cmd) = COMMANDS.iter().find(|c| c.name == topic) {
        return HelpTopic::One(cmd.name);
    }
    // Longest registered command the topic starts with on a word boundary
    // ("auth bootstrap user xyz" finds "auth bootstrap user").
    if let Some(cmd) = COMMANDS
        .iter()
        .filter(|c| topic.starts_with(&format!("{} ", c.name)))
        .max_by_key(|c| c.name.len())
    {
        return HelpTopic::One(cmd.name);
    }
    let under: Vec<&'static str> = COMMANDS
        .iter()
        .filter(|c| c.name.starts_with(&format!("{topic} ")))
        .map(|c| c.name)
        .collect();
    match under.len() {
        0 => {}
        1 => return HelpTopic::One(under[0]),
        _ => return HelpTopic::Group(under),
    }
    // A partial word ("authz expl"): the longest name it begins.
    match COMMANDS
        .iter()
        .filter(|c| !topic.is_empty() && c.name.starts_with(topic))
        .max_by_key(|c| c.name.len())
    {
        Some(cmd) => HelpTopic::One(cmd.name),
        None => HelpTopic::Unknown,
    }
}

fn print_command_help(topic: &str) {
    let topic = topic.trim();
    let found = match resolve_help_topic(topic) {
        HelpTopic::One(name) => COMMANDS.iter().find(|c| c.name == name),
        HelpTopic::Group(names) => {
            println!("udb {topic} — subcommands:\n");
            for name in &names {
                if let Some(cmd) = COMMANDS.iter().find(|c| c.name == *name) {
                    println!("  {:<24} {}", cmd.name, cmd.summary);
                }
            }
            println!(
                "\n`udb help <subcommand>` (e.g. `udb help {}`) shows its flags.",
                names[0]
            );
            return;
        }
        HelpTopic::Unknown => None,
    };
    match found {
        Some(cmd) => {
            println!("udb {} — {}\n", cmd.name, cmd.summary);
            if !cmd.usage.is_empty() {
                println!("USAGE:\n  {}\n", cmd.usage);
            }
            println!("EFFECT:\n  {}\n", cmd.effect);
            if !cmd.details.is_empty() {
                println!("{}", cmd.details);
            }
        }
        None => {
            println!("No help for '{topic}'.\n");
            print_top_level();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_says_what_it_changes() {
        for cmd in COMMANDS {
            assert!(
                cmd.effect.ends_with('.'),
                "command {} has no effect line",
                cmd.name
            );
        }
    }

    #[test]
    fn the_command_reference_is_current() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/cli");
        for (file, text) in reference_pages() {
            let stored = std::fs::read_to_string(dir.join(&file)).unwrap_or_default();
            assert!(
                stored.replace("\r\n", "\n") == text,
                "docs/cli/{file} is not what `udb help` says: run `udb help --write-docs docs/cli`"
            );
        }
        assert_eq!(
            anchor("auth api-key list/revoke"),
            "udb-auth-api-key-listrevoke"
        );
    }

    #[test]
    fn every_command_has_a_known_group() {
        for cmd in COMMANDS {
            assert!(
                GROUPS.contains(&cmd.group),
                "command {} has unlisted group {}",
                cmd.name,
                cmd.group
            );
        }
    }

    /// `udb help authz explain` has its own entry, and `udb authz --help` lists
    /// the authz subcommands instead of printing `check` alone.
    #[test]
    fn authz_and_policy_help_resolve_to_their_own_entries() {
        assert_eq!(
            resolve_help_topic("authz explain"),
            HelpTopic::One("authz explain")
        );
        assert_eq!(
            resolve_help_topic("authz explain b6e0 seed-persona list:roots"),
            HelpTopic::One("authz explain")
        );
        assert_eq!(
            resolve_help_topic("policy export"),
            HelpTopic::One("policy export")
        );
        let HelpTopic::Group(authz) = resolve_help_topic("authz") else {
            panic!("authz is a group");
        };
        for want in [
            "authz explain",
            "authz check",
            "authz simulate",
            "authz policy put",
            "authz policy list",
            "authz policy delete",
        ] {
            assert!(authz.contains(&want), "{want} missing from {authz:?}");
        }
        assert_eq!(
            resolve_help_topic("authz policy"),
            HelpTopic::Group(vec![
                "authz policy put",
                "authz policy list",
                "authz policy delete"
            ])
        );
        assert_eq!(
            resolve_help_topic("authz expl"),
            HelpTopic::One("authz explain")
        );
        assert_eq!(resolve_help_topic("serve"), HelpTopic::One("serve"));
        assert_eq!(resolve_help_topic("no-such-command"), HelpTopic::Unknown);
    }

    #[test]
    fn every_catalog_transition_step_has_its_own_page() {
        for step in ["plan", "approve", "apply", "stage", "activate", "status"] {
            let name = format!("catalog transition {step}");
            let cmd = COMMANDS
                .iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("no help page for {name}"));
            assert_eq!(resolve_help_topic(&name), HelpTopic::One(cmd.name));
        }
        // A step that does not exist gets the overview, not another step's page.
        assert_eq!(
            resolve_help_topic("catalog transition undo"),
            HelpTopic::One("catalog transition")
        );
    }

    #[test]
    fn core_commands_are_documented() {
        for want in [
            "serve",
            "doctor",
            "requirements",
            "env",
            "auth bootstrap user",
            "sdk generate",
        ] {
            assert!(
                COMMANDS.iter().any(|c| c.name == want),
                "missing help entry for {want}"
            );
        }
    }
}
