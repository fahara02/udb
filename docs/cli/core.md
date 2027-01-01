<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Core

[All commands](README.md)

## udb serve

Start the broker (syncs schema from protos; control plane on data-port+10).

**Effect:** Runs until stopped. At start it creates or updates UDB's own tables and applies the schema changes the migration settings allow.

```text
udb serve [<proto-root>] [<namespace>] [<data-addr>]
```

```text
<proto-root>  proto dir to load (default: ./proto; "" keeps the default)
  <namespace>   UDB_PROTO_NAMESPACE filter ("" = none; an over-eager filter
                that loads 0 custom schemas is warned at startup)
  <data-addr>   data-plane bind (default 0.0.0.0:50051); auth plane = port+10
  Wait for the "UDB DataBroker is ready: data=… auth=…" line before clients.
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
  Example: udb serve proto "" 0.0.0.0:50051
```

## udb cleanup

The cleanup service for UDB's own tables: show its settings or run a pass now.

**Effect:** `show` is read only. `run` creates and drops time partitions and deletes UDB's own rows past their retention.

```text
udb cleanup show  |  udb cleanup run [--dsn <postgres-dsn>] [--reclaim off|vacuum|full|online]  |  udb cleanup partition-audit-log [--dsn <postgres-dsn>]
```

```text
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
  vacuum. Override per table: UDB_CLEANUP_RETENTION=access_decision_audits=90d,usage_events=keep
```

## udb catalog bootstrap

Give a project an ACTIVE catalog so an upgraded deployment can serve.

**Effect:** Stores a catalog for the project and makes it ACTIVE. Never replaces an ACTIVE one.

```text
udb catalog bootstrap --project <id> [--dsn <dsn>]
```

```text
  From 0.5.9 the data plane refuses any principal whose project has no ACTIVE
  catalog. A deployment created before projects had catalogs has no catalog rows
  at all, so after upgrading, every service authenticating under a named project
  fails its first call. This stages the current manifest for that project and
  activates it in one step.

  Never replaces an ACTIVE catalog. When the project already has one built from
  the same protos it prints "unchanged" and exits 0, so it is safe to re-run.
  When the ACTIVE catalog differs from the protos it exits 3 and names the
  reviewed transition (`udb catalog transition status`, or `udb up`, which
  drives it).

  Run once per project that services authenticate under; `udb up` does this
  for you.
```

## udb catalog stage

Stage the catalog built from your protos for a project, without activating it.

**Effect:** Stores a catalog. Nothing is served from it until `udb catalog activate`.

```text
udb catalog stage --project <id> [--idempotency-key <key>] [--dsn <dsn>]
```

```text
  Adds an entity without rebuilding the broker: build the manifest from the
  protos, stage it, check it (`udb catalog diff`), then `udb catalog activate`.
  Prints the staged catalog id and the counts of what it changes compared with
  the ACTIVE catalog as JSON on stdout. Staging the same request again replays the
  earlier stage instead of adding a row. Without --idempotency-key the key is
  derived from the whole request (manifest bytes, compatibility level, reason,
  actor), so a changed request is staged as new rather than refused.
```

## udb catalog diff

Show what a staged catalog changes and whether it can be activated.

**Effect:** Read only.

```text
udb catalog diff --project <id> --catalog-id <id> [--against <id>] [--json] [--dsn <dsn>]
```

```text
  Compares the stored catalog with the project's ACTIVE one, or with --against,
  and prints each operation (add, drop or alter; schema.table and column; safety
  class) and the counts. Also says whether `udb catalog activate` would accept it
  now, at its stored compatibility level, and why not; that answer is always about
  the ACTIVE catalog, also with --against. Reads only: no table, catalog or
  migration changes. Exits 0 when the comparison was made, 1 when it could not be.
```

## udb catalog activate

Make a staged catalog the project's ACTIVE one; running brokers reload it.

**Effect:** Changes which catalog every running broker serves. Undo: `udb catalog rollback`.

```text
udb catalog activate --project <id> --catalog-id <id> [--dsn <dsn>]
```

```text
  Running brokers pick the new catalog up through the catalog reload
  notification, so no restart is needed. Activating the ACTIVE catalog again is
  a no-op. A catalog that was ACTIVE before is refused: use `catalog rollback`.
```

## udb catalog rollback

Make a catalog that was ACTIVE before the project's ACTIVE one again.

**Effect:** Changes which catalog every running broker serves. Tables stay as they are.

```text
udb catalog rollback --project <id> --catalog-id <id> --reason <text> [--reviewed-run <run-id>] [--dsn <dsn>]
```

```text
  Works on a catalog that a later activation replaced. Running brokers reload
  it without a restart. It changes which catalog is served, not the tables.
  A catalog that came from a reviewed migration needs --reviewed-run, the run it
  came from (`udb catalog transition status`). The run's approval and receipts are
  checked again, and the database must still hold everything the catalog declares.
```

## udb catalog transition

Review, apply, stage and activate an exact candidate through authorized broker RPCs.

**Effect:** `plan` stores a plan, `approve` your approval, `apply` changes the tables, `activate` changes the served catalog.

```text
udb catalog transition <plan|approve|apply|stage|activate|status> --project <id> [--tenant <id>] [--target <broker>]
```

```text
  Set UDB_AUTH_TOKEN (or UDB_BEARER_TOKEN) to an authorized operator bearer.
--tenant / UDB_TENANT_ID and --target / UDB_GRPC_TARGET identify the serving
broker. HTTPS requires --tls-ca / UDB_TLS_CA_FILE; identity and scopes are verified there.
Every mutation requires --idempotency-key. Each RPC has a bounded deadline
(--timeout-secs 1..3600, default 300). Ordinary backward checks stay enabled.

plan: --manifest <exact-manifest.json> --expected-active-catalog-id <id>
--expected-active-manifest-integrity-sha256 <outer-integrity> --out <new-plan.json>
Use the stored catalog integrity, not the inner schema checksum.
approve: --plan <reviewed-plan.json> --out <new-approval.json>
Review the SQL first (`udb catalog show-plan --run <id>`). The broker records
the verified approver and returns an opaque token; stdout omits it.
apply: --approval <approval.json>
The broker applies/verifies the actual target and records evidence.
stage: --manifest <same-manifest.json> --run-id <native-run-id> [--reason <text>]
activate: --catalog-id <staged-id> --run-id <same-native-run-id> [--reason <text>]
status: [--run-id <native-run-id>] [--out <new-status.json>]
Without --run-id, discover the exact durable ACTIVE catalog id and outer manifest integrity.

Files are response caches and review inputs, never canonical authority.
Output files are new-only (0600 on Unix); do not commit approval tokens.
Missing/foreign/mismatched/unfinished evidence, a changed ACTIVE base, and
blocked or destructive changes are refused by the broker. Restart/retry
uses the same durable run and idempotency keys.

Each step has its own page: `udb help catalog transition <step>`.
```

## udb catalog transition plan

Ask the broker to plan the change from the ACTIVE catalog to your manifest.

**Effect:** Stores a reviewed run with the planned changes and writes the --out file. No table and no served catalog changes.

```text
udb catalog transition plan --project <id> --manifest <file> --expected-active-catalog-id <id> --expected-active-manifest-integrity-sha256 <hex> --out <new-plan.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  `udb catalog transition status` prints the expected id, the integrity and the
  whole plan command. Next: review the changes and SQL (`udb catalog show-plan
  --run <id>`), then `approve`.
```

## udb catalog transition approve

Approve the exact changes of a planned run.

**Effect:** Records your approval on the run and writes the approval file, which holds a token. No table changes.

```text
udb catalog transition approve --project <id> --plan <plan.json> --out <new-approval.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  Review the SQL first (`udb catalog show-plan --run <id>`). The token is written
  to --out only, never printed; do not commit that file.
```

## udb catalog transition apply

Carry out an approved run on the database.

**Effect:** Changes the tables and records the evidence. The served catalog stays as it is.

```text
udb catalog transition apply --project <id> --approval <approval.json> --idempotency-key <key> [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  Succeeds only when the run reaches COMPLETED. Next: `stage`.
```

## udb catalog transition stage

Store the manifest of a completed run as a STAGED catalog.

**Effect:** Stores a STAGED catalog. Nothing is served from it until `activate`.

```text
udb catalog transition stage --project <id> --manifest <file> --run-id <run-id> --idempotency-key <key> [--reason <text>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  --manifest is the same file the run was planned from. Prints the catalog id
  that `activate` takes.
```

## udb catalog transition activate

Make the staged catalog of a completed run the ACTIVE one.

**Effect:** Changes which catalog every running broker serves. Tables stay as they are.

```text
udb catalog transition activate --project <id> --catalog-id <staged-id> --run-id <run-id> --idempotency-key <key> [--reason <text>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  Undo: `udb catalog rollback`.
```

## udb catalog transition status

Show the ACTIVE catalog, or one reviewed run, and the next command.

**Effect:** Read only. --out only writes what was read to a new local file.

```text
udb catalog transition status --project <id> [--run-id <run-id>] [--out <new-file.json>] [--tenant <id>] [--target <broker>] [--timeout-secs <n>]
```

```text
  Without --run-id: the ACTIVE catalog id, its manifest integrity and the plan
  command with both filled in. With it: the run's state, its changes and errors.
```

## udb catalog status

Show the project's ACTIVE catalog (exit 3 when it has none).

**Effect:** Read only.

```text
udb catalog status --project <id> [--dsn <dsn>]
```

```text
  Prints the active catalog id, version, checksum and entity count as JSON.
  Exit code 3 means the project has no ACTIVE catalog, so every service in it
  is refused until one is bootstrapped or activated.
```

## udb catalog show-plan

Print the changes and the exact SQL of a reviewed transition before you approve it.

**Effect:** Read only.

```text
udb catalog show-plan --run <run id> [--dsn <dsn>]
```

```text
  The run id is in the file `udb catalog transition plan --out` wrote. Every change
  is a comment with its safety class; a dropped row policy also names the policies the
  table keeps. The SQL of each file follows. Reads the stored plan and changes nothing.
```

## udb catalog restore-receipts

Rebuild a reviewed transition's cleared receipts so the broker starts again.

**Effect:** Writes the missing receipts to public.schema_migrations, only if they reproduce the stored plan.

```text
udb catalog restore-receipts --run <run id> [--dsn <dsn>]
```

```text
  Every start re-proves the active reviewed transition from its receipts in
  public.schema_migrations, and refuses with "native target/application receipt is
  incomplete or mismatched" when they are gone. This regenerates each receipt from the
  transition's stored plan and keeps them only if they reproduce its stored application
  evidence, which commits to every filename and checksum. Otherwise it writes nothing.
  Find the run id in udb_system.udb_catalog_reviewed_transitions.
```

## udb catalog rebind-target

Move a reviewed transition to a copied or different database that holds it.

**Effect:** Records that the reviewed transition belongs to this database. Tables stay as they are.

```text
udb catalog rebind-target --run <run id> --actor <who> --reason <why> [--dsn <dsn>]
```

```text
  A reviewed transition is bound to its routing and the database's UDB identity,
  the single row of udb_system.udb_database_identity. The identity is ordinary data, so
  a recreated container, a new server address or a restore of the same data keeps it
  and the broker starts as before. A copy made before the identity existed, or a
  different database, answers with another identity, and the broker refuses to start
  with "routed native target authority changed". This command is for that case.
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
  Then run catalog restore-receipts if the receipts are gone.
```

## udb verify

Compare the proto manifest against a LIVE database, read-only, before applying anything.

**Effect:** Read only.

```text
udb verify --live [--dsn <dsn>] [--json]
```

```text
  Runs the SAME comparison `serve` runs during startup verification, but
  read-only and before any DDL. `udb drift --prior` compares protos against a
  prior MANIFEST; this compares them against the actual database, which is the
  class of divergence that otherwise surfaces only at startup — after the
  migration has already been applied.

  Prints each finding with its schema, table and column. Exits 1 when any
  finding exists, so it can gate a deploy.

  Typical use before upgrading a long-lived deployment:
    udb verify --live --dsn "$UDB_PG_DSN"
```

## udb env

Generate a working .env for a deployment posture, with real generated secrets.

**Effect:** Prints to the screen; with --out it writes a new file with fresh secrets. An existing file is replaced only with --force.

```text
udb env [--profile dev|enterprise] [--out .env] [--dsn <dsn>] [--force]
```

```text
  Writes the variables that actually decide whether a broker boots, each with a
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

  Then: udb requirements (backends this manifest needs) and udb doctor.
```

## udb env fill

Complete an existing .env: generate what can be generated, ask for the rest, write after approval.

**Effect:** Adds the missing lines to your .env and writes key files, after you approve.

```text
udb env fill [--file .env] [--profile dev|enterprise] [--dsn <dsn>] [--keys-dir .udb/keys] [--yes | --check | --dry-run]
```

```text
  Reads the file and adds only what the profile still needs to boot a broker and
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

  Apply and --dry-run end with a "where each value lives" table: each value, the file
  or keys directory that holds it, and the process that reads it (broker or
  udb CLI), plus the per-operator values that belong in a shell instead.
```

## udb requirements

Print the backend contract this project's manifest declares (run before first start).

**Effect:** Read only.

```text
udb requirements [--json]
```

```text
Lists each required backend (Postgres/Qdrant/object-store/Redis), its env
  vars, whether it's configured, and fatal-vs-degraded. Exits non-zero if a
  fatal backend is unset.
```

## udb doctor

Env + backend readiness; --enterprise adds a manifest-aware prerequisite preflight.

**Effect:** Read only; with --fix, writes missing safe settings to the local .env.

```text
udb doctor [--enterprise] [--probe] [--dsn <postgres-dsn>] [--fix] [--human]
```

```text
--dsn         check this PostgreSQL instead of the one in UDB_PG_DSN.
  --enterprise  also check encryption/password/session/auth-plane/redis/ABAC
                AND report any required backend your protos declare but you
                haven't configured (the same condition that stops `serve`).
  --probe       actively probe backend connectivity.  --human  text output.
  Exit: 0 clean, 2 warnings, 1 fail.
```
