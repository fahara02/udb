<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Admin

[All commands](README.md)

## udb upgrade

List the breaking changes between two versions that touch this project.

**Effect:** Read only.

```text
udb upgrade --check --from <x.y.z> [--to <x.y.z>] [--repo <dir>] [--dsn <dsn>]
```

```text
  Reads the `Breaking for callers` entries of every release after --from up to
  --to (default: this binary), searches --repo (default .) for each entry's code
  detectors and runs its read-only SQL probes against --dsn (or UDB_PG_DSN).
  Prints each change with where it hits and its fix; exits 1 when any applies.
```

## udb upgrade can-start

Say whether this version would start on the database, changing nothing.

**Effect:** Read only.

```text
udb upgrade can-start [<proto-root> [<namespace>]] [--dsn <dsn>] [--json]
```

```text
  Run it with the NEW binary and the protos it will serve, in the broker's
  environment, before you upgrade or downgrade. It runs the refusals of `udb
  serve` itself (version pin, security posture, stored catalogs, lint, blocked
  and unapproved changes, existing rows, refused downgrades) and lists the
  recorded release and the pending changes with their safety. It writes nothing
  to the database, takes no startup lock and creates no system table. It cannot
  tell whether the role may apply what is pending; the report says what it left
  unchecked. Exit codes: 0 would start, 1 would refuse.
```

## udb upgrade step-back

Let an older broker start again on a database a newer one migrated.

**Effect:** Read only without --yes. With it, an earlier recorded schema is the current one again; do it with every newer broker stopped.

```text
udb upgrade step-back [--to <checksum>] [--older-version <x.y.z>] [--yes] [--dsn <dsn>]
```

```text
  Run it with the NEWER binary, with every newer broker stopped, before you start
  the older one. Without --yes it only reports. It makes an earlier recorded
  schema (default: the one before the current, only when the running release brought
  the current one; otherwise name it with --to) the current one again, so the
  older broker no longer reads the added tables and columns as things to drop.
  They stay, with their data, and the newer broker picks them up when it returns.
  Refused (exit 3) when the newer schema did more than add, for example retyped or
  dropped a column; then only a backup leads back. Also refused when a reviewed catalog
  transition was applied and staged since: a broker before 0.6.32 checks its plan again at every
  start and may refuse it. --older-version 0.6.32 (or newer) says the older one does not.
  Reads UDB_PG_DSN or --dsn.
```

## udb self verify

Check a udb binary against its release's published sha256.

**Effect:** Read only. Downloads the release manifest.

```text
udb self verify [--version <x.y.z>] [--tier full] [--file <path>] [--manifest <manifest.json>]
```

```text
  Downloads manifest.json (checked against manifest.json.sha256) for the version
  (default: this binary's) and compares size and sha256 of --file (default: this
  executable). UDB_RELEASE_BASE_URL points at a mirror; --manifest works offline.
```

## udb self install

Download a release binary and install it only if its sha256 matches.

**Effect:** Downloads a binary and replaces the one at --to, only when the checksum matches.

```text
udb self install --version <x.y.z> [--tier full] [--to <path>]
```

```text
  Picks the asset for this OS/arch and tier from the release manifest, verifies
  size and sha256, then writes it to --to (default ./udb or ./udb.exe) through a
  staging file and rename, so a failed download never replaces a working binary.
```

## udb projection status

Check an entity's projections (vector, search, graph, cache) against its rows.

**Effect:** Read only.

```text
udb projection status <message type> [--project <id>]
```

```text
  Samples every projection target of the entity and reports divergent and
  missing rows per target (ScanProjectionDrift on UDB_GRPC_TARGET; admin bearer
  in UDB_AUTH_TOKEN).
```

## udb projection backfill

Repair an entity's projections: enqueue a task for every missing or divergent row.

**Effect:** Queues repair work; the broker then writes the missing copies. Your rows stay as they are.

```text
udb projection backfill <message type> [--project <id>] [--limit <rows, default 10000>]
```

```text
  Scans up to --limit canonical rows and enqueues projection repair tasks, which
  the projection workers apply. Run `udb projection status` afterwards to confirm.
```

## udb up

Take a project from its protos to a served catalog, then apply its udb.yaml.

**Effect:** Creates or updates the tables, makes the catalog ACTIVE and applies udb.yaml. Running it again continues or changes nothing.

```text
udb up [-f udb.yaml] [--project <id>] [--tenant <uuid>] [--dsn <dsn>] [--proto <dir>] [--dry-run] [--yes] [--approve <run-id>] [--allow-transfer] [--allow-policy-removal <id>]… [--allow-binding-removal] [--overwrite-seed] [--accept-restore-only] [--json]
```

```text
  A catalog transition after which the broker on the recorded schema no longer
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
  end in [next]. Running it twice changes nothing.
```

## udb migrate storage

Copy objects written before tenant-namespaced keys under their tenant.

**Effect:** Copies objects under their tenant. The old objects stay.

```text
udb migrate storage --bucket <name> --tenant <uuid> [--prefix <p>] [--limit <n>] [--dry-run]
```

```text
  Since 0.5.0 object keys are stored as __udb_t/<tenant>/<key>; objects from
  earlier versions sit at their bare key and the object RPCs no longer find them.
  This copies each bare key under the named tenant (the owner of a pre-0.5.0,
  single-tenant deployment) and never deletes the source. The broker warns at
  startup while bare keys remain; UDB_STORAGE_LAYOUT_STRICT=true makes it refuse
  to start instead.
```

## udb subject purge

Erase one data subject in your tenant and keep a signed receipt.

**Effect:** Deletes every row of the person. Cannot be undone.

```text
udb subject purge <subject id> [--reason <r>] [--dry-run] [--receipt-out <file.jws>]
```

```text
  Calls PurgeSubject (UDB_GRPC_TARGET, admin bearer in UDB_AUTH_TOKEN): every
  row whose owner_field column names the subject, in every catalog table, goes
  through the normal delete path (vectors, graph, search, caches and events
  follow), then soft-delete tombstones are removed. The receipt is signed with
  the broker's active key; check it with `udb compliance verify-receipt`.
  It does not touch the sign-in account: `udb auth user erase` does. The reply
  lists what else is not covered.
```

## udb compliance verify-receipt

Verify a PurgeSubject erasure receipt's signature and print its claims.

**Effect:** Read only.

```text
udb compliance verify-receipt -f <receipt.jws|-> [--public-key <pem file>]
```

```text
  The public key defaults to UDB_JWT_PUBLIC_KEY (inline PEM or path).
```

## udb db backup-drill

Prove a backup: dump, restore into a new database, compare, drop it.

**Effect:** Creates a new database on the target server, compares it and drops it. The source is only read.

```text
udb db backup-drill --target-server <dsn> [--dsn <dsn>] [--database <name>] [--json]
```

```text
  --dsn (or UDB_PG_DSN) is the database to back up; it is read in one read-only
  snapshot and never written. --target-server is a database on the server to
  restore on, as a role that may create databases. The drill creates a new
  database there (--database names it; an existing one is refused), restores the
  pg_dump with pg_restore, compares the row count and a checksum of every table,
  prints how long each step took, and drops what it created. Both roles must
  read every row (a superuser, or BYPASSRLS with pg_read_all_data). Needs
  pg_dump and pg_restore of the server's version or newer on PATH, and disk space for the
  dump here and for a second copy on the target server. Roles, grants, object
  storage and other backends are not part of it. Exit codes: 0 the backup
  restores, 1 it does not or a table differs, 2 inputs missing.
```

## udb db prepare-sql

Print the SQL a database administrator runs before the first start.

**Effect:** Prints SQL. Connects to nothing.

```text
udb db prepare-sql [--proto <dir>] [--role <name>] [--database <name>]
```

```text
  A role without SUPERUSER or BYPASSRLS, its database, and the extensions the
  protos declare. It connects to nothing. Run with psql:
  psql -v ON_ERROR_STOP=1 -v password='<choose>' -f prepare.sql
```

## udb data seed

Add the missing seed rows from a file through the broker.

**Effect:** Adds missing rows; changes existing ones only with --overwrite.

```text
udb data seed -f <seed.yaml|json> [--tenant <uuid>] [--project <id>] [--dry-run] [--overwrite]
```

```text
  File: {tenant, project, entities: [{message_type, conflict_fields, records: [...]}]}.
  Each record is an Insert on the data plane (UDB_GRPC_TARGET, bearer in
  UDB_AUTH_TOKEN, purpose UDB_PURPOSE or "seed"), so policies, tenancy and
  events apply exactly as for an application write. An existing row is left as
  it is; --overwrite upserts the declared values over rows that differ
  (compared by conflict_fields).
```

## udb admin force-sync

Force the startup lifecycle from the CLI and exit with a JSON report.

**Effect:** Changes the database: runs the schema steps of a start without serving.

```text
udb admin force-sync
```

## udb admin release-lock

Terminate the PG session(s) holding the startup advisory lock (clear a stale lock).

**Effect:** Ends the database sessions that hold the start lock. A broker that is just starting fails.

```text
udb admin release-lock
```

```text
Run against the DIRECT DSN, not a pooler.
```

## udb admin reset-db

Drop all UDB-managed schemas + ledger tables (DESTRUCTIVE; needs --yes).

**Effect:** Deletes every table UDB manages, with all rows. Cannot be undone.

```text
udb admin reset-db --yes
```

## udb admin dry-run

Generate the SQL plan and exit WITHOUT applying (safe on production).

**Effect:** Applies nothing.

```text
udb admin dry-run
```

## udb admin verify-audit

Verify the tamper-evident admin audit-log hash chain.

**Effect:** Read only.

```text
udb admin verify-audit [--limit <n>]
```

## udb sync-migrations

Sync db_ops/migrations with the current proto AST.

**Effect:** Writes migration files under db_ops/migrations. Touches no database.

```text
udb sync-migrations [--force-bootstrap] [--backend <b>]
```
