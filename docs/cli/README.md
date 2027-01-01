<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# UDB commands

What each command does and what it changes. `udb help <command>` prints the same text.

**Read only.** means that running it changes nothing.

## [Core](core.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb serve`](core.md#udb-serve) | Start the broker (syncs schema from protos; control plane on data-port+10). | Runs until stopped. At start it creates or updates UDB's own tables and applies the schema changes the migration settings allow. |
| [`udb cleanup`](core.md#udb-cleanup) | The cleanup service for UDB's own tables: show its settings or run a pass now. | `show` is read only. `run` creates and drops time partitions and deletes UDB's own rows past their retention. |
| [`udb catalog bootstrap`](core.md#udb-catalog-bootstrap) | Give a project an ACTIVE catalog so an upgraded deployment can serve. | Stores a catalog for the project and makes it ACTIVE. Never replaces an ACTIVE one. |
| [`udb catalog stage`](core.md#udb-catalog-stage) | Stage the catalog built from your protos for a project, without activating it. | Stores a catalog. Nothing is served from it until `udb catalog activate`. |
| [`udb catalog diff`](core.md#udb-catalog-diff) | Show what a staged catalog changes and whether it can be activated. | Read only. |
| [`udb catalog activate`](core.md#udb-catalog-activate) | Make a staged catalog the project's ACTIVE one; running brokers reload it. | Changes which catalog every running broker serves. Undo: `udb catalog rollback`. |
| [`udb catalog rollback`](core.md#udb-catalog-rollback) | Make a catalog that was ACTIVE before the project's ACTIVE one again. | Changes which catalog every running broker serves. Tables stay as they are. |
| [`udb catalog transition`](core.md#udb-catalog-transition) | Review, apply, stage and activate an exact candidate through authorized broker RPCs. | `plan` stores a plan, `approve` your approval, `apply` changes the tables, `activate` changes the served catalog. |
| [`udb catalog transition plan`](core.md#udb-catalog-transition-plan) | Ask the broker to plan the change from the ACTIVE catalog to your manifest. | Stores a reviewed run with the planned changes and writes the --out file. No table and no served catalog changes. |
| [`udb catalog transition approve`](core.md#udb-catalog-transition-approve) | Approve the exact changes of a planned run. | Records your approval on the run and writes the approval file, which holds a token. No table changes. |
| [`udb catalog transition apply`](core.md#udb-catalog-transition-apply) | Carry out an approved run on the database. | Changes the tables and records the evidence. The served catalog stays as it is. |
| [`udb catalog transition stage`](core.md#udb-catalog-transition-stage) | Store the manifest of a completed run as a STAGED catalog. | Stores a STAGED catalog. Nothing is served from it until `activate`. |
| [`udb catalog transition activate`](core.md#udb-catalog-transition-activate) | Make the staged catalog of a completed run the ACTIVE one. | Changes which catalog every running broker serves. Tables stay as they are. |
| [`udb catalog transition status`](core.md#udb-catalog-transition-status) | Show the ACTIVE catalog, or one reviewed run, and the next command. | Read only. --out only writes what was read to a new local file. |
| [`udb catalog status`](core.md#udb-catalog-status) | Show the project's ACTIVE catalog (exit 3 when it has none). | Read only. |
| [`udb catalog show-plan`](core.md#udb-catalog-show-plan) | Print the changes and the exact SQL of a reviewed transition before you approve it. | Read only. |
| [`udb catalog restore-receipts`](core.md#udb-catalog-restore-receipts) | Rebuild a reviewed transition's cleared receipts so the broker starts again. | Writes the missing receipts to public.schema_migrations, only if they reproduce the stored plan. |
| [`udb catalog rebind-target`](core.md#udb-catalog-rebind-target) | Move a reviewed transition to a copied or different database that holds it. | Records that the reviewed transition belongs to this database. Tables stay as they are. |
| [`udb verify`](core.md#udb-verify) | Compare the proto manifest against a LIVE database, read-only, before applying anything. | Read only. |
| [`udb env`](core.md#udb-env) | Generate a working .env for a deployment posture, with real generated secrets. | Prints to the screen; with --out it writes a new file with fresh secrets. An existing file is replaced only with --force. |
| [`udb env fill`](core.md#udb-env-fill) | Complete an existing .env: generate what can be generated, ask for the rest, write after approval. | Adds the missing lines to your .env and writes key files, after you approve. |
| [`udb requirements`](core.md#udb-requirements) | Print the backend contract this project's manifest declares (run before first start). | Read only. |
| [`udb doctor`](core.md#udb-doctor) | Env + backend readiness; --enterprise adds a manifest-aware prerequisite preflight. | Read only; with --fix, writes missing safe settings to the local .env. |

## [Schema & SQL](schema-sql.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb lint`](schema-sql.md#udb-lint) | Lint the catalog built from your annotated protos (CI-safe; nonzero on errors). | Read only. |
| [`udb drift`](schema-sql.md#udb-drift) | Diff the manifest against a prior one; flags destructive/blocked changes. | Read only. |
| [`udb sql`](schema-sql.md#udb-sql) | Emit the generated bootstrap SQL artifacts as JSON (no DB touched). | Read only. Touches no database. |
| [`udb plan sign`](schema-sql.md#udb-plan-sign) | Sign an exported plan as one approver. | Writes one new signature file. |
| [`udb plan seal`](schema-sql.md#udb-plan-seal) | Check the signatures and write the signed plan `serve` accepts. | Writes one new approval file. |
| [`udb plan`](schema-sql.md#udb-plan) | Build a migration plan (optionally vs a prior manifest) as JSON. | Read only on the database; writes a file only with --emit-approval-plan. |
| [`udb migrate-enum-tokens`](schema-sql.md#udb-migrate-enum-tokens) | Rewrite stored enum values in a text column to one form. | Rewrites the stored values of that column in the database. |
| [`udb catalog`](schema-sql.md#udb-catalog) | Dump the parsed proto catalog as JSON. | Read only. |
| [`udb dsn`](schema-sql.md#udb-dsn) | Print the unified DSN catalog derived from the protos. | Read only. |
| [`udb manifest-export`](schema-sql.md#udb-manifest-export) | Export the current CatalogManifest to JSON (for CI plan-approval). | Writes one JSON file, or prints it. |
| [`udb check`](schema-sql.md#udb-check) | One verdict over catalog lint, policy lint and entity/policy coverage. | Read only. |
| [`udb schema change`](schema-sql.md#udb-schema-change) | Plan, check, approve, apply, activate and verify one schema change. | Without --yes it stores a plan and stops. With --yes it changes the tables and the served catalog. |
| [`udb schema drop-copy`](schema-sql.md#udb-schema-drop-copy) | Drop a rehearsal copy that `udb schema change --copy` made. | Drops the copy database. Refuses every other database. |

## [Auth & policy](auth-policy.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb auth signing-key`](auth-policy.md#udb-auth-signing-key) | List, rotate or retire the JWT signing key; running brokers follow within seconds, no restart. | `list` is read only. `rotate` adds a key in the database; tokens signed before stay valid for the grace time. `retire` ends a key, and with it every token it signed. |
| [`udb auth migrate-grants`](auth-policy.md#udb-auth-migrate-grants) | Migrate legacy profile-attribute service grants into the typed service_account_grants table. | Writes one typed grant per service account; nothing with --dry-run. |
| [`udb auth bootstrap user`](auth-policy.md#udb-auth-bootstrap-user) | Mint the FIRST admin OFFLINE (no running broker needed); prints the canonical tenant UUID. | Creates the tenant, the first user and its rights in the database. |
| [`udb auth api-key create`](auth-policy.md#udb-auth-api-key-create) | Mint an API key (tenant-scoped). | Creates a key. It is shown or written once and cannot be read again. |
| [`udb auth api-key list/revoke`](auth-policy.md#udb-auth-api-key-listrevoke) | List an owner's API keys or revoke one OFFLINE (UDB-AUTH-009 rotation/reconciliation). | `list` is read only. `revoke` ends the key at once. |
| [`udb auth service-account`](auth-policy.md#udb-auth-service-account) | Create a service-account user and make it ACTIVE through the authenticated native API. | Creates an account and makes it ACTIVE. |
| [`udb auth user`](auth-policy.md#udb-auth-user) | Create, disable, re-enable, deactivate or erase a user. | `create` makes an ACTIVE account with a temporary password the person must replace at the first sign-in. `disable` and `deactivate` end every session of the user at once. `erase` removes the person's data and cannot be undone. |
| [`udb login`](auth-policy.md#udb-login) | Sign in to a broker once; later commands use and renew the sign-in. | Opens a session at the broker and writes ~/.udb/login.json (UDB_LOGIN_FILE), readable by you only. |
| [`udb logout`](auth-policy.md#udb-logout) | End the sign-in of `udb login`. | Ends the session at the broker and deletes the saved sign-in. |
| [`udb auth login`](auth-policy.md#udb-auth-login) | Sign in through AuthnService.Login and save (or print) the access token. | Opens a session at the broker; prints the token or writes it to --out. |
| [`udb auth grant`](auth-policy.md#udb-auth-grant) | Manage typed service-account grants through the authenticated native API. | `get` and `list` are read only. The others change what the service account may do, at once. |
| [`udb auth api-key rotate`](auth-policy.md#udb-auth-api-key-rotate) | Give a key a new secret, with an optional overlap for a running service. | Creates a successor key. The old key ends at once, or after the overlap. |
| [`udb auth api-key update`](auth-policy.md#udb-auth-api-key-update) | Review a key's scopes against its account's current grant, keeping the secret. | Replaces the scopes of the key at once. The secret stays the same. |
| [`udb auth membership`](auth-policy.md#udb-auth-membership) | Approve a service account from another tenant to act in a tenant (or every child tenant). | Changes in which tenants the service account may act. |
| [`udb auth cert-binding`](auth-policy.md#udb-auth-cert-binding) | Manage mTLS certificate bindings through the authenticated native API. | `list` is read only. `create` lets a certificate sign in as the account; `revoke` ends that. |
| [`udb auth role`](auth-policy.md#udb-auth-role) | Bind users and service accounts to data-plane roles; create and list roles. | `list` and `assignments` are read only. `create` makes a role. `bind` gives it to a user or service account; `unbind` and `revoke` take it away. |
| [`udb auth policy put`](auth-policy.md#udb-auth-policy-put) | Write a control-plane Casbin governance rule (NOT the data-plane ABAC gate). | Writes one governance rule. |
| [`udb policy-lint`](auth-policy.md#udb-policy-lint) | Lint ABAC policy files from UDB_ABAC_POLICY_FILE (nonzero on broken files). | Read only. |
| [`udb policy diff`](auth-policy.md#udb-policy-diff) | Show how a tenant's live policies differ from a policy file. | Read only. |
| [`udb policy apply`](auth-policy.md#udb-policy-apply) | Reconcile a tenant's policies to a policy file (one transaction). | Adds the missing rules in one transaction; every broker follows. Removes a rule only when you name it. |
| [`udb policy export`](auth-policy.md#udb-policy-export) | Write a tenant's live policy rules as a file `udb policy apply` reads. | Read only on the database; writes a file with -o. |
| [`udb identity diff`](auth-policy.md#udb-identity-diff) | Show how service-account grants differ from an identities file. | Read only. |
| [`udb identity apply`](auth-policy.md#udb-identity-apply) | Reconcile service-account grants to an identities file. | Creates and changes service-account grants, roles and certificate bindings. |
| [`udb db check-isolation`](auth-policy.md#udb-db-check-isolation) | Prove that one tenant cannot read, change or delete another's rows. | Tries writes in one transaction and rolls it back; no row changes. |
| [`udb authz explain`](auth-policy.md#udb-authz-explain) | Ask the live policy engine whether a principal may do an action, and why not. | Read only. |
| [`udb authz check`](auth-policy.md#udb-authz-check) | `udb authz explain` with flags instead of positionals. | Read only. |
| [`udb authz simulate`](auth-policy.md#udb-authz-simulate) | Show which decisions a candidate policy bundle would change (SimulatePolicy). | Read only. |
| [`udb authz policy put`](auth-policy.md#udb-authz-policy-put) | Write one data-plane ABAC rule through the broker (PutAuthzPolicy). | Writes one rule; every broker follows. |
| [`udb authz policy list`](auth-policy.md#udb-authz-policy-list) | List a tenant's data-plane ABAC rules in the policy-file vocabulary. | Read only. |
| [`udb authz policy delete`](auth-policy.md#udb-authz-policy-delete) | Soft-delete one data-plane ABAC rule by id (DeletePolicyRule). | Turns the rule off; every broker follows. It stays in the audit trail. |

## [Vault](vault.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb vault`](vault.md#udb-vault) | Secrets, encryption keys and expiring database logins. | `put`, `delete`, `rotate` and `db-login create` change the vault; see below. `secret destroy` cannot be undone. |
| [`udb env list`](vault.md#udb-env-list) | List the settings of a project you may see in the vault. | Read only. Shows names and groups, never values. |
| [`udb env push`](vault.md#udb-env-push) | Store the settings of a .env file in the vault. | Stores one secret per line, at env/&lt;project>/&lt;env>/&lt;group>/&lt;NAME>. |
| [`udb env pull`](vault.md#udb-env-pull) | Write the settings you may read to a .env file. | Writes a new file only you can read. An existing file is never changed. |
| [`udb run`](vault.md#udb-run) | Start a program with the settings you may read, without a file. | Starts the program with the settings in its environment. Nothing is written to disk. |

## [Files](files.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb file`](files.md#udb-file) | Upload, download and list files through the broker's storage service. | `upload` stores a new file; `download` writes the local file named by --out; `list` is read only. |
| [`udb backup`](files.md#udb-backup) | Back up one tenant's rows to object storage, list the backups, restore one. | `start` writes a backup to object storage; `restore` writes rows into the target tenant; `list` and `show` are read only. |

## [SDK & native](sdk-native.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb proto export`](sdk-native.md#udb-proto-export) | Vendor UDB's annotation protos so app protos can import udb/core/common/v1/db.proto. | Writes the annotation protos into the output folder. |
| [`udb sdk generate`](sdk-native.md#udb-sdk-generate) | Generate/refresh a language SDK from the embedded RPC manifest + templates. | Writes the generated SDK files (with --per-package also removes generated files of proto packages that have no entity left); nothing with --check. |
| [`udb native list`](sdk-native.md#udb-native-list) | Inspect the descriptor-derived native-service contract. | Read only. |

## [Scaffold](scaffold.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb gen calls`](scaffold.md#udb-gen-calls) | Write the client and server files of audio and video calls. | Writes the call files into your project. |
| [`udb gen edge`](scaffold.md#udb-gen-edge) | Print the proto for an edge table projected as a graph relationship. | Prints the proto. Writes nothing. |
| [`udb init`](scaffold.md#udb-init) | Project-aware scaffold planner/executor. | Writes the files of the scaffold into the project; nothing with --dry-run. |
| [`udb init-project`](scaffold.md#udb-init-project) | Scaffold a minimal project (sample proto, config, DDL, docker-compose). | Writes the files of a small project into this folder. |
| [`udb app init`](scaffold.md#udb-app-init) | Scaffold an app integration wiring the UdbProject facade. | Writes files into --out. |
| [`udb dev up`](scaffold.md#udb-dev-up) | Start/stop/test the local sandbox: Docker compose, or --embedded with no Docker. | Starts a local database and broker on this machine. |

## [Admin](admin.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb upgrade`](admin.md#udb-upgrade) | List the breaking changes between two versions that touch this project. | Read only. |
| [`udb upgrade can-start`](admin.md#udb-upgrade-can-start) | Say whether this version would start on the database, changing nothing. | Read only. |
| [`udb upgrade step-back`](admin.md#udb-upgrade-step-back) | Let an older broker start again on a database a newer one migrated. | Read only without --yes. With it, an earlier recorded schema is the current one again; do it with every newer broker stopped. |
| [`udb self verify`](admin.md#udb-self-verify) | Check a udb binary against its release's published sha256. | Read only. Downloads the release manifest. |
| [`udb self install`](admin.md#udb-self-install) | Download a release binary and install it only if its sha256 matches. | Downloads a binary and replaces the one at --to, only when the checksum matches. |
| [`udb projection status`](admin.md#udb-projection-status) | Check an entity's projections (vector, search, graph, cache) against its rows. | Read only. |
| [`udb projection backfill`](admin.md#udb-projection-backfill) | Repair an entity's projections: enqueue a task for every missing or divergent row. | Queues repair work; the broker then writes the missing copies. Your rows stay as they are. |
| [`udb up`](admin.md#udb-up) | Take a project from its protos to a served catalog, then apply its udb.yaml. | Creates or updates the tables, makes the catalog ACTIVE and applies udb.yaml. Running it again continues or changes nothing. |
| [`udb migrate storage`](admin.md#udb-migrate-storage) | Copy objects written before tenant-namespaced keys under their tenant. | Copies objects under their tenant. The old objects stay. |
| [`udb subject purge`](admin.md#udb-subject-purge) | Erase one data subject in your tenant and keep a signed receipt. | Deletes every row of the person. Cannot be undone. |
| [`udb compliance verify-receipt`](admin.md#udb-compliance-verify-receipt) | Verify a PurgeSubject erasure receipt's signature and print its claims. | Read only. |
| [`udb db backup-drill`](admin.md#udb-db-backup-drill) | Prove a backup: dump, restore into a new database, compare, drop it. | Creates a new database on the target server, compares it and drops it. The source is only read. |
| [`udb db prepare-sql`](admin.md#udb-db-prepare-sql) | Print the SQL a database administrator runs before the first start. | Prints SQL. Connects to nothing. |
| [`udb data seed`](admin.md#udb-data-seed) | Add the missing seed rows from a file through the broker. | Adds missing rows; changes existing ones only with --overwrite. |
| [`udb admin force-sync`](admin.md#udb-admin-force-sync) | Force the startup lifecycle from the CLI and exit with a JSON report. | Changes the database: runs the schema steps of a start without serving. |
| [`udb admin release-lock`](admin.md#udb-admin-release-lock) | Terminate the PG session(s) holding the startup advisory lock (clear a stale lock). | Ends the database sessions that hold the start lock. A broker that is just starting fails. |
| [`udb admin reset-db`](admin.md#udb-admin-reset-db) | Drop all UDB-managed schemas + ledger tables (DESTRUCTIVE; needs --yes). | Deletes every table UDB manages, with all rows. Cannot be undone. |
| [`udb admin dry-run`](admin.md#udb-admin-dry-run) | Generate the SQL plan and exit WITHOUT applying (safe on production). | Applies nothing. |
| [`udb admin verify-audit`](admin.md#udb-admin-verify-audit) | Verify the tamper-evident admin audit-log hash chain. | Read only. |
| [`udb sync-migrations`](admin.md#udb-sync-migrations) | Sync db_ops/migrations with the current proto AST. | Writes migration files under db_ops/migrations. Touches no database. |

## [Diagnostics](diagnostics.md)

| Command | What it does | Effect |
|---|---|---|
| [`udb messaging bench-fixture`](diagnostics.md#udb-messaging-bench-fixture) | Mint the MLS objects the MessagingService benchmark rows need (offline JSON). | Read only. Talks to no broker. |
| [`udb events tail`](diagnostics.md#udb-events-tail) | Print the events on a topic as JSON lines (optionally decoded). | Read only. |
| [`udb resources list`](diagnostics.md#udb-resources-list) | List the collections, graphs, indexes or buckets a backend holds. | Read only. |
| [`udb compat-matrix`](diagnostics.md#udb-compat-matrix) | Print the authoritative supported proto-annotation matrix as JSON. | Read only. |
| [`udb explain`](diagnostics.md#udb-explain) | Explain the generated DDL/DSN/policies for a message type. | Read only. |
| [`udb health-check`](diagnostics.md#udb-health-check) | Lightweight Docker HEALTHCHECK — exit 0 if healthy. | Read only. |
| [`udb tracker-ddl`](diagnostics.md#udb-tracker-ddl) | Emit the migration-ledger table DDL to stdout. | Read only. |
| [`udb config-skeleton`](diagnostics.md#udb-config-skeleton) | Emit a default MigrationOptions config skeleton as JSON. | Read only. |
