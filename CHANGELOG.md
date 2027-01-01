# Changelog

All notable user-facing and release-gating changes are tracked here. UDB follows
the package version in `Cargo.toml`; historical v0.3.2 audit material is folded
into the v0.3.x entries because the codebase advanced to v0.3.7 before that
release line was tagged.

## [0.6.34] - 2027-01-01

### Breaking for callers

- **A deleted secret reads as deleted.** `GetSecret` without a version answered the older version
  after `DeleteSecret` marked only the newest one. It now answers "not found" until the secret is
  brought back or stored again. A version named by its number is read as before.
  - fix: to go back to an older value, read it by its version and store it again.
- **`*` and `:name` in a policy object with a `/` are the only special characters.** Such an object
  was read as a regular expression, so a `.` matched any character. ALLOW and DENY rules now match
  the same names; a DENY such as `env/prod/*` matched only that exact text before.
- **TypeScript: a key with a missing part, and `undefined` in `where` or `expected` of a guarded
  write, are refused.** They were left out of the filter, so a write could touch other rows.
  - fix: give every part of the key; pass `null` to ask for an empty field.
- **Python: `update_if` with nothing expected, and a key with a missing part, are refused.** The
  first ran as an unconditional update.
- **Generated TypeScript and Python name the unique keys of an entity**, so they need the SDK of the
  same version.
  - fix: update the SDK and the generated code together.
- **A consumer ends its stream on `UDB_SUBSCRIPTION_RENEW`.** The planned end of a change
  subscription has its own reason instead of a general one.
- **A role that is taken away ends at the next call.** Before, a signed-in person kept its rights
  until the access token ran out, up to 15 minutes. Tokens of service accounts are as before.
- **`udb up` and `udb schema change` stop with exit code 3 before a change that only a restored
  backup could undo.** They name what the older broker would miss.
  - fix: take a backup, then pass `--accept-restore-only`.
- **A generated TypeScript table with `strictOmittedFields` throws when a read leaves out fields**,
  as the plain `Table` does.

### Added

- **`udb login` and `udb logout`.** A person signs in to a broker once, with a code in the browser
  or with password and second factor. The sign-in renews itself and later commands use it.
- **`udb vault`.** Secrets, encryption keys and database logins from the command line. A value is
  never an argument, and is printed only when asked. See `docs/vault.md`.
- **`udb vault ui`.** The vault as a web page inside the `udb` program. People sign in with their
  own account and see what their rights allow.
- **`udb env list|push|pull` and `udb run`.** The settings of a project live in the vault, one
  folder per group. A person gets the groups their rules allow; `udb run` starts a program with
  them and writes nothing to disk.
- **Rights per secret, key and database login.** A policy rule such as `vault.secret.read` on
  `env/billing/prod/postgres/*` says which names somebody may use. Lists leave out the others.
  A role that is taken away counts within seconds, before the sign-in ends. Without a rule about
  secrets the scopes decide alone, as before; `udb vault status` says so.
- **Three vault calls:** `ListTransitKeys`, `ListSecretVersions` and `ListDatabaseCredentials`.
- **`udb auth user create`** makes an account with a temporary password the person must replace at
  the first sign-in. **`udb auth role create --scope`** says what the members of a role may call.
- **`udb check --method` and `--table`** say before a deploy whether an account may call a method
  or use a table, and name the scope, credential or policy row that is missing.
- **`udb schema change --policies`** adds the rules of new tables right after the change.
- **Every command says its effect.** `udb help <command>` names what running it changes, and
  `docs/cli` is written from the same text.
- **A write that changes nothing can be skipped.** `skip_unchanged` on Upsert, Update and
  transaction writes compares the row first; the answer says `unchanged` and there is no new
  revision, event or audit row. In the SDKs: `UpsertIfChanged` and `PatchIfChanged` (Go),
  `upsertIfChanged` and `patchIfChanged` (TypeScript), `upsert_if_changed` and `patch_if_changed`
  (Python), also in the test doubles.
- **A permission for one project's schema.** `udb:schema:migrate:<project>` stages, activates and
  applies the schema of that project; `udb:schema:approve:<project>` approves its plans. A deploy
  no longer needs a platform admin. See `docs/service-accounts.md`.
- **A quick-unlock PIN** for shared screens: `SetQuickUnlockPin`, `VerifyQuickUnlockPin`,
  `RemoveQuickUnlockPin`, `AdminResetQuickUnlockPin` and `GetQuickUnlockPinStatus`. It unlocks the
  open session only and is never a sign-in. Length and tries are set per tenant.
- **`udb sdk generate --per-package`** writes one entities file per proto package; `--only` picks
  packages.
- **`udb file upload|download|list`** and **`udb backup start|list|show|restore`**.
- **Webhook deliveries can be followed and sent again.** Each failed try is stored with its error
  and the time of the next one, and goes on after a restart. A tenant's service account can list
  them; `UpdateEndpoint` with `redeliver_delivery_id` sends a `DEAD` one again.
- **A tenant reads its own audit trail** with `udb:audit:list-admin-logs`, without a portal role.
- **API keys rotate with an overlap.** `overlap_seconds` (up to 7 days) keeps the old key working
  beside the new one. `udb auth api-key rotate` does it from the command line.
- **Service accounts for every tenant.** `tenants: all` in the identities file approves an account
  in all tenants, also those made later. Only a platform admin can declare it.
- **A refusal for a missing tenant membership names the command that adds it.**
- **`udb:deleted:read:<package.Message>`** allows reading the deleted rows of one entity only.
- **Generated repositories count and list by page** in Go, TypeScript and Python. Each entity has a
  constant with its table name, and an entity without a primary key has a repository too.
- **`udb doctor`** names large tables PostgreSQL has never analyzed. **`udb lint`** names an enum
  whose Go package is unknown.
- **Reasons for vault and lock refusals**, among them `UDB_VAULT_SEALED`,
  `UDB_VAULT_VERSION_CONFLICT`, `UDB_LOCK_HELD` and `UDB_LOCK_LEASE_LOST`.

### Fixed

- **`udb doctor --dsn` checks the database it is given.** The option was accepted and ignored.
- **A file remembers who uploaded it.** `RegisterUpload` did not store the caller, so erasing a
  person and `ListFiles` by uploader found nothing. `UpdateFile` sets the owner of older files.
- **C#: many calls at the moment an API key is exchanged no longer stall.** Each waiting call held a
  thread the exchange needed, for up to half a minute. Calls during a renewal now go on with the
  bearer that is still valid, and `HeadersAsync` and `AccessTokenAsync` wait without a thread.
- **A webhook retry survives a restart.** The count of tries began again at 1.
- **A token exchanged from an API key ends no later than the key.**
- **Counting a table works with `strictOmittedFields`.**
- **Commands reach a broker with a public certificate** without a CA file.
- **Errors of a Go stream keep their reason**, as those of single calls do.
- **A repeated TypeScript or Python write with the same idempotency key** succeeds instead of answering "not
  found".
- **`udb lint` reports your protos only.** It listed dozens of notes about UDB's own files after
  `udb proto export`.
- **`udb sdk generate`** says that `gofmt` is missing before it writes anything.
- **Clearer refusals:** a denial names your roles and the command that explains it, a wrong filter
  names the operator and what was sent, and a project without a catalog names the command that
  makes one.

## [0.6.33] - 2026-12-31

### Breaking for callers

- **`RefreshToken` with a session id no longer moves the session's end.** It also refuses a
  session that was idle for longer than `UDB_SESSION_IDLE_TTL_SECONDS`, as every other call
  does. Refresh tokens are not affected.
  - fix: call `RefreshSession` to keep a session longer, or use the refresh token.
- **`ValidateToken` and `IntrospectToken` answer `session_id` with the session's public id**
  (`sesspub_…`), no longer with the session id. `RevokeSession` and `Logout` take the public
  id, and the `jti` of an access token as before; other calls that prove a session do not.
  - fix: keep the `session_id` of the sign-in answer when you need it.
- **Java and C#: `UdbProject` exchanges an API key when it opens** and fails there when the key
  is refused, instead of on the first call.

### Security

- **An access token no longer carries its session's id.** Whoever held a token could use the
  id in it to keep the session going. Tokens issued before the upgrade work until they expire.
  - fix: upgrade all brokers of a deployment together. An older broker does not notice for a
    new token that its session was ended, until the token expires.

- **A session that was ended stays ended.** A `RefreshSession` at the same moment as a logout
  could make the session active again; with sessions in Redis any call could.

- **A platform admin whose role is revoked loses it at the next call.** The tokens they had
  kept it until they expired. They stay signed in and go on without the role.

### Added

- **Audio and video calls from end to end.** `udb gen calls` writes the browser client, a React
  view and your server's side in TypeScript, Go or Python; the SDKs have the handler behind it.
  See `docs/calls.md`.
  - A person comes back as the same participant after a reload, a lost network or a restarted
    media server (`ResumeSession`, `LeaveSession`).
  - Hosts, members, viewers and listeners; a waiting room; one device per person with
    takeover; mute, remove, change a role and end the call (`PeerService.ControlCall`).
  - Messages and files between the people in a call.
  - Recording to your own bucket through LiveKit Egress. Off by default. The Go, TypeScript
    and Python room clients start, stop and list recordings; a failed one says why
    (`failure_reason`).
  - Every released binary can run calls; before, only the images and the Linux `-full` one.
  - A service account can bring people into a call, and browsers can get another LiveKit
    address than the broker (`UDB_LIVEKIT_PUBLIC_URL`).
- **`udb db backup-drill`** backs a database up, restores it next to it and compares every table.
- **`udb db check-isolation`** proves that one tenant cannot read or change another one's rows.
- **`udb upgrade can-start`** says whether this version would start on a database, and changes
  nothing.
- **`udb policy diff` lists the decisions that change**, and warns when applying the file ends
  default-allow (`udb policy apply` and `udb up` warn too).
- **A role may give 128 token scopes** (was 64), at most 7680 characters together, as before.
  They travel in the access token: 4000 characters of scopes make a token of about 6 KB. Many
  web servers refuse a header line over 8 KB.
- **`udb lint`, `udb check` and `udb up` name event topics no rule lets anyone publish to or
  subscribe to**, and `udb check --service-role <role>` (and `udb up`, from the declared accounts)
  names tables that only people's roles may use. The coverage check now follows patterns such as
  `acme.v1.*`, no longer counts a DENY rule as access, leaves out UDB's own tables, and `udb up`
  no longer reports full coverage when a table has no rule.
- **Rust, Java, C# and PHP clients renew an API key's token by themselves**, as Go, Python and
  TypeScript do.
- **How to move a live database off a superuser**, with the SQL and the way back, in
  `docs/operations.md`.
- **Guests can join a call without an account.** `RoomService` has `CreateGuestPass`,
  `ListGuestPasses`, `RevokeGuestPass` and `JoinRoomAsGuest`. See "Guests without an account"
  in `docs/native-services.md`.
- **`udb auth role revoke`** ends a role that was given with `udb auth role bind --user`.
- **The schema ledger records the UDB release** that recorded a schema and the last one that
  started on it. `udb upgrade step-back` shows both.

### Fixed

- **A file records who uploaded it.** `RegisterUpload` left `uploaded_by` empty, so `EraseUser`
  with `delete_files` and the `uploaded_by` filter of `ListFiles` found none of a person's
  uploads. It is now the verified caller: the person, or the service account that uploaded for
  them. Files uploaded before this version keep an empty `uploaded_by`; an erasure does not find
  them, so delete those yourself.
- **`udb schema change --copy` works with PostgreSQL client tools newer than the server.**
  `pg_restore` 17 and later sets an option that an older server refuses, and the copy counted
  as failed.
- **Event messages name the topic their event is really sent on.** The call, storage, asset,
  tenant and password-reset events were declared as `udb.webrtc.peer_joined.v1` and sent as
  `udb.webrtc.peer.joined.v1`; a consumer that took the topic from the proto heard nothing.
  The topics on the wire did not change.
- **Closing a room ends the call on the media server.** LiveKit refused UDB's request, so the
  people in the room stayed connected to each other until they left.
- **A call without a correlation id is served.** The broker makes one and returns it; plain
  generated stubs were refused.
- **A stopping broker lets go of the event lock at once**, so the next one delivers events
  without a pause.
- **A start is no longer stopped by an old catalog step** that another release has proved.
- **`udb upgrade step-back` refuses when the older broker would miss a catalog row.**
- **TypeScript: the project client sends its tenant** in the calls that need one.
- **`udb up` activates proto changes that alter no table.** A message moved to another package,
  a renamed field over the same column, a new `cdc_topic`, scope or privacy mark was reported
  as "unchanged", and the broker went on serving the old catalog. `udb catalog bootstrap` said
  the same; it now names the commands. A running broker could also answer from the earlier
  catalog's cache after such a change.
- **`udb upgrade step-back` picks no schema when the running release brought none.** It took the
  one before the current, which belongs to a still older release. It now says that there is
  nothing to step back, or asks for `--to`.
- **An older `udb` refuses to plan or change a schema that a newer broker runs on**, and names
  both versions. It listed what the newer release had added as changes to undo.
- **A call keeps the people the media server still has.** Someone who only spoke and listened
  sent no signaling and was removed after two minutes.
- **`UDB_CDC_VALID_TOPICS` patterns also apply when an event is stored**, not only on delivery.
- **A policy draft's review, approval and new version are one transaction**, and a rollback
  target must belong to the selected policy set.
- **`Logout` with `all_sessions` and no principal ends the caller's own sessions**, for an
  administrator too.
- **Go and Python: a refused subscription is no longer reported as connected** through the
  consumer's connected callback. The Go test broker answers a subscription at once.

## [0.6.32] - 2026-12-28

Fixes for upgrades and reviewed catalog changes. Servers still on 0.6.30 or older can go
straight to this release: read the notes of 0.6.31 first, above all "Before you update".

### Breaking for callers

- None.

### Fixed

- **A reviewed catalog change takes an index on an expression**, such as
  `(attributes->>'kind')` or `lower(email)`. `udb catalog transition plan` and
  `udb schema change` refused every one, also the one UDB declares on its own table
  `udb_authn.api_keys`, so a project whose ACTIVE catalog was older than that index could
  not advance it. After the change PostgreSQL compares the expression of the real index
  with the declared one. An index that is still refused is named with its table.
- **A reviewed change takes two more of UDB's own declarations, and yours like them**: a
  unique index that declares the `HASH` method, which UDB always builds as a btree, and a
  changed table with a `SERIAL` or `BIGSERIAL` column. The first was refused, the second was
  reported as different from the catalog. Every table UDB declares is now checked against
  the comparison a reviewed change makes.
- **A reviewed change takes a new `retention_days`.** It was reported as a partition change
  and refused, so a project whose ACTIVE catalog came from before 0.6.18 could not advance
  it: that release shortened the declared retention of `udb_authz.access_decision_audits`
  from 2555 to 30 days. The plan now names both numbers. The cleanup has used the 30 days
  since 0.6.18; to keep more, set `UDB_CLEANUP_RETENTION`.
- **A start no longer derives an activated reviewed plan anew.** It did, and stopped the broker
  when the result was not word for word the stored one. A release that words or classifies one
  change differently could then not start on a project whose catalog an earlier release had
  activated. The stored plan, its approval and its application evidence are checked as before.
- **`udb upgrade step-back` refuses when a reviewed catalog transition stands in the way.** It
  said "safe", and the older broker then did not start. A broker before 0.6.32 checks the
  stored plan at every start and can refuse it. `--older-version` names a newer one.
- **An upgrade no longer asks for an approved plan because of a hint.** With an approval plan
  configured, a warning about a table of the project counted as a change of that table.
- **A rename that is already done needs no review.** A `previous_column_name` or
  `previous_table_name` left in the protos asked for a review again at every upgrade. One
  that matches neither the old nor the new name still does.
- **A plan no longer contradicts itself.** Replacing a built-in row policy, or enabling row
  security with one, was listed as `SafeAuto` with the text "requires explicit review".
- **A listener that cannot start says why**, for example that its address is already in use.
  The broker stopped with "transport error" only.

### Added

- **`udb catalog show-plan --run <id>`** prints every change and the exact SQL of a planned
  reviewed transition, to read before you approve it. The plan file has only file names and
  fingerprints. For a dropped row policy it names the policies the table keeps.

### Already in 0.6.31, not listed there

- A materialized view without a usable unique index is refreshed in the ordinary way, which
  blocks its readers for that time. The refresh failed before.

**Way back without a restore: only until you apply and stage a reviewed catalog transition
with 0.6.31 or 0.6.32.** Until then: to 0.6.31, start it; to 0.6.30, as described under 0.6.31.
After that a broker before 0.6.32 can refuse to start on the new catalog, and the way back is
the backup. Take one right before `udb catalog transition apply`.

## [0.6.31] - 2026-12-28

A security release, and the largest one for changing a live schema. Update every broker that
other people's tokens can reach.

**Before you update:** make the account your deployment signs in with a platform admin (see
the first point under "Breaking for callers").

### Security

- **A tenant's administrator can no longer act on accounts of another tenant.** The caller's
  scope was checked, but in several methods not whose account the request named:
  `StartWebAuthnRegistration`, `FinishWebAuthnRegistration`, `CreateSession`,
  `ChangePassword`, `ResendOTP`, `RevokeSession`, `Logout`, `AdminRevokeSession`,
  `AdminRevokeAllUserSessions` and `EmergencyRevoke`. An administrator of one tenant who
  knew a user id could use them on a user of another tenant, including to sign in as that
  user.
- **A person can no longer act on a colleague's account with a method's own scope.** A role
  that gives people `udb:authn:enroll-mfa`, so they can set up their own second factor, also
  let them set up, replace or remove a colleague's. The same held for passkeys, recovery
  codes, devices, sessions and phone verification.
- **A tenant's administrator can no longer take over a platform admin who belongs to the
  tenant**, by a passkey, a session, a temporary password, another email address, a linked
  identity or an MFA reset.
- **`CreateSession` decides itself what the session holds.** It stored the tenant, project,
  scopes and roles the caller sent.
- **Wrong second-factor codes count toward the account lock.** Only wrong passwords did. The
  fifth wrong code in a row, at sign-in, in `VerifyMfaChallenge` or in
  `ConfirmMFAEnrollment`, now locks sign-in for 15 minutes. So does the fifth wrong current
  password in `ChangePassword`.
- The audit entries of `EmergencyRevoke`, `RevokeDevice` and `ChangePassword` name the
  verified caller. They named whoever the request said.
- **A tenant's authorization rules stay in the tenant.** A policy draft could hold rules for
  another tenant or for all tenants (`*`), and activating it made them live. Such a draft is
  now refused, and so is the activation of one stored earlier. `MigrateLegacyPolicies`,
  `LintAuthzPolicies` and `GetNativeAccess` also keep to the caller's tenant.
- **A certificate cannot be taken over by another tenant.** Registering a stronger selector
  of the same certificate, for example its SPIFFE URI, made it sign in as the later account.
  The tenant with the oldest valid binding now keeps it.
- **`LinkIdentity` links only accounts of the caller's tenant**, and only a platform admin
  can link an identity to a platform admin.
- **A tenant's administrator cannot set the message template that every tenant falls back
  to**, for example the one for sign-in codes.
- **A workflow's compensations cannot reach other tenants' data.** The broker runs them with
  its own credentials and did not check what they delete.
- **`EnqueueOutboxEvent` refuses an event in the name of another tenant or project.** Two
  tenants with the same `idempotency_key` no longer suppress each other's events: the second
  one was answered as a duplicate and never sent.
- **Raw object requests to Azure Blob and Google Cloud Storage are kept under the tenant's
  key prefix**, as they already were for S3 and MinIO.
- **`VectorUpsert` cannot replace a point of another tenant** that has the same id, and an
  embedding model cannot take over another tenant's collection alias.
- `ListSagas`, `GetSaga`, `RetrySagaCompensation`, `MarkSagaReviewed`, `ListAdminAuditLogs`,
  `ListPolicies`, `DeletePolicy` and `LintPolicies` cover the caller's tenant only, unless
  the caller is a platform admin.

After the update, look for passkeys and sessions your users do not recognise
(`ListWebAuthnCredentials`, `ListSessions`), first for platform admins.

### Breaking for callers

- **Operations that affect every tenant take a platform admin**: `DropResource`,
  `ListResources`, `StageCatalog`, `ActivateCatalog`, `RollbackCatalog`, `ApplyMigration`,
  `ApproveMigrationPlan`, `PauseCdc`, `ResumeCdc` and `StepDownCdcLeader`. The administrator
  of any one tenant could run them.
  - detect: code: StageCatalog|ActivateCatalog|RollbackCatalog|ApplyMigration|PauseCdc|DropResource|catalog stage|catalog activate
  - fix: create the deploy account with `udb auth bootstrap user --platform-admin`. If you
    cannot do that first, set `UDB_SERVER_OPERATIONS_PLATFORM_ADMIN_ONLY=false` for now: the
    old behaviour returns, with a warning in the log each time.
- **`udb policy apply` and `udb up` remove a rule missing from the file only when it is named**
  with `--allow-policy-removal <id>`, once for each rule. The flag without an id removes
  nothing.
  - detect: code: --allow-policy-removal
- **`udb auth api-key create` creates no key unless it can hand it over**: give `--out <file>`,
  or set `UDB_SHOW_SECRET=1` to print it.
  - detect: code: api-key create
- **`udb data seed` and the seed step of `udb up` only add missing rows.** Rows that exist stay
  as they are unless you give `--overwrite` or `--overwrite-seed`.
  - detect: code: udb data seed
- **Acting on another person's account takes `udb:admin` or `udb:auth:admin`, or a service
  account.** A person whose role holds only the method's own scope now gets
  `PERMISSION_DENIED` (`own_account_only`) for `EnrollMFA`, `ConfirmMFAEnrollment`,
  `GenerateRecoveryCodes`, `RevokeRecoveryCodes`, `DisableMfaFactor`, `ListMfaFactors`,
  `IssueMfaChallenge`, `SendOTP`, `ResendOTP`, `SendPhoneVerification`, `ListDevices`,
  `ListSessions`, `CreateSession` and the passkey methods. `RevokeDevice` answers
  `NOT_FOUND` for another person's device.
  - detect: code: enroll_mfa|EnrollMFA|list_sessions|ListSessions|list_devices|ListDevices
  - fix: call it with the person's own token, with a service account, or give support staff
    `udb:auth:admin`. The admin methods (`AdminResetMfa`, `UpdateUser` and so on) still need
    only their own scope.
- **`CreateSession` refuses a principal that does not match the account**: another tenant or
  project, a scope or role the account does not hold, or a service account other than the
  caller.
  - detect: code: CreateSession|create_session
  - fix: send `principal.user_id` and only scopes and roles the account holds.
- **`EmergencyRevoke` with `signing_key_id` takes a platform admin.** A signing key serves
  every tenant.
  - detect: code: EmergencyRevoke|emergency_revoke
- **`UpsertTemplate` without `context.tenant.tenant_id` takes a platform admin.** It sets the
  template of every tenant in the project.
  - detect: code: UpsertTemplate|upsert_template
  - fix: set `context.tenant.tenant_id` for the tenant's own template, or deploy the shared
    templates with a platform admin's token.
- **`StartWorkflow` refuses compensations the broker cannot keep in the tenant**: steps on
  `qdrant`, `mongodb`, `neo4j` and other database backends, and S3 or MinIO objects whose key
  is not under `__udb_t/<tenant>/`. Steps with a name of your own are not affected.
  - detect: code: StartWorkflow|start_workflow
  - fix: compensate in your own worker, on the `compensate` event.
- **`EnqueueOutboxEvent` takes `tenant_id` and `project_id` of the credential**, and topics
  under `udb.embedding.` are written by the broker only.
  - detect: code: EnqueueOutboxEvent|enqueue_outbox_event
  - fix: publish with a credential of the tenant, or as a platform admin.
- **Raw Azure Blob and Google Cloud Storage requests find objects under
  `__udb_t/<tenant>/` only.** Objects written by raw requests before this release have no
  prefix.
  - detect: code: GenericDispatch|generic_dispatch
  - fix: copy those objects under the prefix, or read them as they are with your storage
    provider's own tools.

### Added

- **`udb schema change` changes the tables of a live database in one command.** It plans,
  checks the rows that exist, approves (`--yes`), applies, activates and verifies, and reports
  the rows of each table before and after. If it stops half way, the same command continues.
  `--rehearse` runs it on a copy, `--copy` makes the copy, `udb schema drop-copy` removes it.
  The plan also lists new tables that no authorization rule lets anybody use.
- **A project whose tables are ahead of its ACTIVE catalog can advance it.** After an upgrade
  whose startup migration removed generated row policies, `udb catalog stage` said the
  catalog is behind, and `udb catalog transition plan` refused `DropPolicy`. The transition
  now takes added and removed policies, removed unique rules and foreign keys, and turning
  row security on. It compares the real tables first and runs nothing where they already
  match. It never turns row security off.
- **`UDB_OUTBOUND_DELIVERY=false` makes a broker on a copy send nothing**: no message, code,
  webhook, Kafka event, export or notice. It is for rehearsals on a copy of a real database.
- When a reviewed change does not match the tables, the refusal names the table and what
  differs.
- **A reviewed catalog change accepts more**: a column that becomes `NOT NULL` or unique, a new
  enum value and triggers. It no longer refuses a change because the table also has a
  generated, identity, serial or collated column.
- **`udb catalog rollback --reviewed-run <file>`** goes back to a catalog that a reviewed
  change replaced.
- `udb plan` and `udb drift` take `--dsn` and compare with the schema last applied to that
  database. `udb plan --dsn` also checks the rows that exist.
- **`EraseUser` and `udb auth user erase` erase a person** and keep the account id. Passwords,
  sessions, roles, notifications, messages and the rules that name the person go; the
  username and email are free again. The reply lists what was removed and what remains.
  It can be repeated, and it also erases an account that was only deleted before.
- **The database owner no longer needs superuser rights.** Tenants, sign-in, backup, cleanup,
  workflows and the other services work when row-level security applies to the owner role,
  also with `FORCE ROW LEVEL SECURITY`. `udb db prepare-sql` prints what an administrator
  runs once.
- **`udb up` sets up an empty database**: it creates the declared `admin:`, signs in for the
  broker steps, and accepts `operator:`, `platform_policies_file`, `vault.transit_keys` and
  `password_ref` with `generate: true`. Service accounts accept `roles:` and
  `cert_bindings:`. An example is in `examples/server_setup`.
- `VaultService.GetTransitKey` (scope `udb:vault:read-key`) says whether a transit key exists
  and which versions it has, without key material.
- `ListExternalIdentities` and `UnlinkIdentity` admit a service account of the tenant.
- A live query names its `fields`, and its snapshot says in `omitted_fields` which protected
  fields it left out. In Go, TypeScript and Python too.
- TypeScript `strictOmittedFields` and Python `strict_omitted_fields` turn on for the whole
  client what Go already had.
- Python: generated `Async<Name>Table` and `Async<Name>Repo`, and the package passes `mypy`.
- A signed-in person changes their own password without a scope. `ChangePassword` with an
  empty `user_id` means the caller.
- Before the first schema change of a start, the broker checks the rows that exist against
  the new rules: foreign keys, `NOT NULL`, unique columns and indexes, checks and shorter
  text columns. If rows break a rule, nothing is changed, and the error names the table, the
  rule and the number of rows. It never shows a value.

### Fixed

- **Clients recover after a broker restart (Go, TypeScript, Python).** A live query or change
  stream renews a refused token instead of retrying with it. A client made with `ForTenant`
  renews the token it was made from. A service whose grant changed takes the new scopes; its
  process had to be restarted.
- **Deleting a user through SCIM ends their sessions kept in Redis**, removes the same data as
  `EraseUser`, and is audited when the enterprise audit is on.
- A platform admin can delete a rule, a role or a role assignment of another tenant by its id.
  The answer was `deleted: false`.
- The broker stored the primary key values of written rows beside its revision counters.
  It no longer does, and `EraseUser` and `udb subject purge` clear the old ones.
- A broker with older protos than the database says so, names the active catalog and what its
  protos lack, and exits with code 78, as for every schema that refuses the start.
- `udb sdk generate --lang go --out .../go` no longer nests `go/go`.
- `udb proto export --out` outside the project leaves the project's `buf.yaml` alone, and
  comments in it are kept.
- `udb upgrade --check` is fast on large repositories and lists lint warnings that are new in
  the target version.
- `udb native generate` imports the published SDK packages and writes `UDB_ENDPOINT` as
  `host:port` for Go, TypeScript and Python. The Python file is now `udb_project.py`.
- The start no longer warns that writes will fail without `pg_partman`: the cleanup worker
  keeps partitions ahead.
- `udb up` answers `[next]` and not `[failed]` when no broker is reachable yet.
- A new required column with `backfill_sql` is added to a table that has rows. The start
  failed with `column ... contains null values`.
- A schema change that fails half way reports which files were committed. It said none were.
  The next start continues with the rest.

- When a start needs an approved plan, the refusal names the changes that need it.

**Way back without a restore: yes, with `udb upgrade step-back`.** This release adds no table
and no column of its own; it widens the row-security policies of its own tables. Stop every
0.6.31 broker, run `udb upgrade step-back --yes` with the 0.6.31 binary, then start 0.6.30.
That brings the security faults back.

## [0.6.30] - 2026-12-25

### Breaking for callers

- **`SendPhoneVerification`, an SMS step-up challenge and `ResendOTP` of an SMS code fail
  when the SMS was not sent.** They used to answer with an `otp_id` even when no gateway
  was configured or the gateway refused the message. Now they answer
  `FAILED_PRECONDITION` (`sms_delivery_unavailable`) or `UNAVAILABLE`
  (`sms_delivery_failed`). `SendPhoneVerification` also refuses a number that is not E.164.
  - detect: code: SendPhoneVerification|send_phone_verification|AUTH_FACTOR_KIND_SMS_OTP
  - fix: configure an SMS delivery provider or `UDB_OTP_DELIVERY_WEBHOOK_URL`, and handle
    both errors.
- **`SendOTP` with `OTP_TYPE_PHONE_VERIFICATION` sends an SMS to the account's phone.** It sent
  an email. It answers `FAILED_PRECONDITION` when the account has no phone number
  (`phone_missing`) or no SMS gateway is configured (`sms_delivery_unavailable`).
  - detect: code: OTP_TYPE_PHONE_VERIFICATION
  - fix: configure an SMS delivery provider or `UDB_OTP_DELIVERY_WEBHOOK_URL`.
- **`EnrollMFA` with `AUTH_FACTOR_KIND_SMS_OTP` enrols SMS.** It used to start an
  authenticator-app enrolment and replace the user's stored secret.
  - detect: code: EnrollMFA|enroll_mfa
  - fix: ask for `AUTH_FACTOR_KIND_TOTP` when you want an authenticator app.

This release adds two tables (`udb_authn.device_authorizations` and
`udb_system.udb_cdc_consumer_group_slots`), the nullable columns `mfa_policies.allow_sms` and
`users.sms_mfa_enrolled_at`, and `tenant_auth_policies.device_sign_in_enabled`. Run the native
migration before the new broker serves traffic.

**Way back without a restore: yes, with one step.** Once a 0.6.30 broker has migrated a
database, an older broker refuses to start on it (`blocked_schema_change`), because it reads
the new columns as columns to drop. Stop the 0.6.30 brokers, run
`udb upgrade step-back --yes` with the 0.6.30 binary, then start the older broker. The new
tables and columns stay. While the older broker runs, users whose only second factor is SMS
cannot finish signing in, and device sign-in and consumer groups are not served. Back up the
database before the upgrade all the same.

### Security

- A phone is verified only by a code that went to that phone. `SendOTP` with
  `OTP_TYPE_PHONE_VERIFICATION` sent the code by email, and entering it marked the phone as
  verified. Phones verified that way before this release stay marked as verified; before you
  allow SMS as a second factor, ask users who verified through `SendOTP` to do it again.
- A phone code verifies only the number it was sent to. A code sent to one number could
  verify a number set afterwards.
- Parallel guesses can no longer exceed the five attempts of a one-time code, and a wrong
  guess can no longer make a used code valid again.
- Notification delivery no longer follows redirects.

### Fixed

- A write of many rows no longer answers `RESOURCE_EXHAUSTED` after it was committed. The
  write receipt also travelled in the header `x-udb-write-receipt`, which grew with the rows
  past the size gRPC clients accept. A receipt over 4 KiB is now only in the response body,
  where the SDKs read it.
- A broker whose system store could not be registered at the start of a first run registers it
  once the system tables are provisioned, and does not serve when that fails too. It used to
  serve and report healthy while every write with an idempotency key failed ("source_lsn must
  be non-empty") and sagas were not recovered, until it was restarted. With Redis or another
  store configured it stopped at the start instead. A configuration reload is refused in this
  state, so the running broker keeps its store.
- **Cleanup deleted catalog versions that remaining ones still needed (0.6.21 to 0.6.29).** The
  daily cleanup removed versions older than 30 days beyond the newest 20 of a project, also one
  a remaining version was validated against. The running broker did not notice; its next start
  failed with "references missing compatibility baseline". Cleanup now keeps every version a
  remaining version or a reviewed transition names. A start sets an inactive version whose
  baseline is already gone to `REJECTED` with a warning and goes on; for the active version it
  still refuses, and says to restore the row from a backup. **On 0.6.21 to 0.6.29, set
  `UDB_CLEANUP_KEEP_VERSIONS=1000` until you upgrade.**
- Cleanup's `VACUUM` runs without parallel workers, which failed with "could not resize shared
  memory segment" in containers with a small `/dev/shm`.
- An older broker that refuses a database migrated by a newer one names
  `udb upgrade step-back` instead of only listing the columns it would have to drop.
- Go: `Eq("")`, `In("")` and `NotIn("")` on a nullable text column ask for the empty text, as
  in TypeScript and Python. They were refused as "NULL or omitted". On a UUID, `CHAR(n)`,
  date or JSON column, where an empty text is no value, they are still refused.
- `ResendOTP` of an SMS code sends an SMS. It sent an email.
- `DisableMfaFactor` with `SMS_OTP` disables the factor. It answered success and did
  nothing.
- A long user agent no longer fails a sign-in: the session row's 150-character device label
  is cut to fit, and the full value is kept in the session metadata.
- `SendPhoneVerification` changes the stored number only after the code was sent. A call
  refused by the cooldown had already replaced it.

### Added

- **`udb upgrade step-back`** lets an older broker start again on a database a newer one has
  migrated, without restoring a backup. Without `--yes` it only reports. It refuses when the
  newer schema did more than add tables, columns and indexes.
- **Device sign-in (OAuth 2.0 device authorization grant, RFC 8628).** A client without a
  browser or keyboard asks a signed-in person to sign it in. `StartDeviceAuthorization`
  returns a secret `device_code` and a short `user_code`; the person checks who is asking
  with `GetDeviceAuthorization` and calls `ApproveDeviceAuthorization` or
  `DenyDeviceAuthorization`; the device calls `PollDeviceAuthorization` and gets one ordinary
  session. Codes work once, for 10 minutes, and only for people of the same tenant. Off by
  default: set `device_sign_in_enabled` with `PutTenantAuthPolicy`, and give people the scope
  `udb:authn:approve-device-sign-in`.
- **Consumer groups for change events.** Several instances of one service read a change
  stream as a named group: each event goes to one member, events with the same partition key
  stay in order with one member at a time, and the group's position is stored in PostgreSQL.
  `ClaimCdcEvents` leases events; `SettleCdcEvents` acknowledges them, reports failures, and
  renews or releases the lease. Delivery is at-least-once, so handlers must be idempotent; an
  event that keeps failing goes to the dead-letter queue. Go `ConsumeGroup`, TypeScript
  `consumeGroup` and Python `consume_group` do the claiming, renewal and settlement. At most
  64 members of a group hold events at once.
- **`vector_store` takes `payload_fields`**, the columns copied into each vector point.
  Without it the whole row is copied, the embedding and personal data included.
- **`NotificationService/UpsertTemplate` admits a service account** whose grant holds
  `udb:notification:upsert-template`.
- **SMS as a second factor at sign-in.** A user with a verified phone can enrol SMS, be
  sent a code by `Login`, and finish with it (`amr` = `pwd`, `sms`). It is off until the
  tenant sets `allow_sms: true` in `PutMfaPolicy`; `false` also refuses SMS step-up
  challenges. `Login` names the factors a user can finish with in `mfa_factors`. See
  "SMS as a second factor" in `docs/operations.md`.
- **Delivery providers can describe more gateways**: `method`, `headers`, form bodies,
  the credential in the body, and a `success` condition on the answer. An entry that
  cannot work is named in a startup warning.
- **Delivery providers can change without a restart**: put them in the config file as
  `notification_delivery_providers` and send `SIGHUP`.

## [0.6.29] - 2026-12-24

### Breaking for callers

- **A repeated catalog activation or rollback no longer answers ACTIVE for a catalog that
  was replaced since.** Repeating the call with the same `idempotency_key` is refused with
  `FAILED_PRECONDITION`, and the message names the catalog that is ACTIVE. The answer used
  to say ACTIVE while nothing changed. A repeat while the catalog is still ACTIVE works as
  before.
  - detect: code: ActivateCatalog|RollbackCatalog|activate_catalog|rollback_catalog
  - fix: use a new `idempotency_key` for each new change; keep the key only for retries of
    the same call.

No table changes since 0.6.26: a broker can go from 0.6.26, 0.6.27 or 0.6.28 to 0.6.29 and
back. One exception: with `UDB_CATALOG_COMPATIBILITY_LEVEL=exact`, do not go back after
activating a catalog that differs from the one before it only in source paths. The older
broker refuses to start.

### Security

- **A tenant's second-factor policy can be read and changed only from that tenant.**
  `PutMfaPolicy` and `GetMfaPolicy` did not compare the requested tenant with the caller's,
  so an administrator of one tenant could switch another tenant's requirement off. Another
  tenant is now refused with `PERMISSION_DENIED`; platform administrators are not limited.

### Fixed

- **`udb catalog activate` could report success and change nothing.** For a catalog that had
  been ACTIVE before, the command replayed its first activation. It is now refused, with a
  pointer to `udb catalog rollback`.
- **A catalog that only added tables or columns can be rolled back.** `RollbackCatalog`
  treated what the newer catalog had added as something to drop, and refused, although a
  rollback runs no DDL. It now asks whether the newer catalog kept everything the earlier
  one serves. A rollback past an incompatible change, such as a new column type, is still
  refused. The earlier catalog keeps the evidence it was activated with, so brokers of this
  and earlier releases start on it.
- **Policy drafts and canaries work for a signed-in caller.** `CreatePolicyDraft` and
  `UpdatePolicyDraft` failed with `tenant_scope_required` and left a draft that could not be
  read; ending a canary failed the same way. A draft is now written complete in one step.
  A draft left behind by the fault can be repaired with `UpdatePolicyDraft`.
- **The scope a policy governance call declares is now enough to make it.** The draft,
  version and canary calls declare `udb:authz:policy:read|write|approve` or
  `udb:authz:admin`, but a second check asked for the same names without `udb:`, so a caller
  with only the declared scope got `PERMISSION_DENIED`. The older names keep working where
  they did, and `udb:admin` alone is still not a governance grant.
- **The same protos build the same catalog however the proto root is written.** Source paths
  were stored with the root in them, so `proto` and `/srv/app/proto` gave different
  manifests. Paths are now relative to the root. Stored catalogs stay valid. The first
  `udb catalog stage` after upgrading adds a new row.
- **The PostgreSQL outbox leaves fewer dead rows and is vacuumed earlier.** The broker sets
  `autovacuum_vacuum_scale_factor = 0.01` on `udb_system.outbox_events` at startup, without a
  table rewrite, unless you set a vacuum value on the table yourself. Journal-only delivery
  no longer updates a row before deleting it, and the `state_machine` and
  `kafka_transactional` modes make two updates instead of three. Delivery guarantees are
  unchanged.

### Added

- **`udb catalog rollback --project <id> --catalog-id <id> --reason <text>`** makes an
  earlier catalog the ACTIVE one again. It does not change tables.
- **`udb catalog diff --project <id> --catalog-id <id> [--against <id>] [--json]`** shows
  what a staged catalog changes compared with the ACTIVE one, and whether
  `udb catalog activate` would accept it and why not. `udb catalog stage` prints the same
  counts as `operation_counts`.
- **`udb identity diff` says what an apply would stop.** `will_stop` names each API key
  and certificate binding that works now and would not after the change, and why (the
  scopes it loses, or a new identity or project). It used to show only what had already
  stopped.

## [0.6.28] - 2026-12-24

### Breaking for callers

- **A caller of one tenant no longer sees or changes another tenant's authorization
  records** (listed under Security). Only a caller that relied on reaching across
  tenants notices: it now needs a platform administrator.
  - detect: code: ListUserRoles|ListUserPermissions|ListAccessDecisionAudits|ListPolicyVersions|GetPolicyBundle|SimulatePolicy|ExplainPolicy
  - fix: call with a credential of the tenant whose records you need.

No table changes since 0.6.26: a broker can go from 0.6.26 or 0.6.27 to 0.6.28 and back.

### Security

- **Authorization records stay inside the caller's tenant.** These calls take ids or
  optional filters and did not check the tenant, so a caller of one tenant who knew an
  id could reach another tenant's records on a shared broker:
  - `ListUserRoles`, `ListUserPermissions` and `ListAccessDecisionAudits` returned
    records of every tenant. They now return the caller's tenant, plus the role
    bindings and policies that apply to every tenant.
  - Updating, diffing, submitting, approving or rejecting a policy draft, and reading
    a canary, worked on another tenant's record. A foreign id now answers `NOT_FOUND`,
    like an unknown one.
  - `SimulatePolicy`, `ExplainPolicy`, `ListPolicyVersions` and `GetPolicyBundle`
    accepted another tenant's id. That is now `PERMISSION_DENIED`.

  Administrators of the whole platform still see every tenant. No scope changed.
  Upgrade before two tenants that do not trust each other share a broker.

### Added

- **A service can forward the bearers of the people it serves over its own client
  certificate.** Put `udb:authn:forward-person-bearer` on the service's grant and on
  the certificate binding. The call runs as the person, in the same tenant and
  project; the service's scopes are not added.

### Fixed

- A delegated job token is accepted over the certificate of the service it was issued
  to, and a tenant-membership token over the certificate of the service's home
  account. Both were refused as a mismatched pair.

## [0.6.27] - 2026-12-23

### Breaking for callers

- **In a named non-production environment, requiring TLS no longer switches on the
  production posture.** With `UDB_ENV=staging` (or any value other than
  `production`/`prod`), `UDB_TLS_REQUIRED=true` together with service identity used
  to turn on fail-closed lookups, the audit-sink requirement and the
  production-only gates. It now requires TLS and nothing else. The broker warns at
  startup when this applies. Set `UDB_ENV=production` or `UDB_FAIL_CLOSED=true` to
  keep what you had. With `UDB_ENV` unset nothing changes: the broker still starts
  hardened.
- **A CLI command refuses an `http://` address when TLS files are configured**
  (`UDB_TLS_CA_FILE`, `UDB_TLS_CERT_FILE`, `UDB_TLS_KEY_FILE`), and an address
  without a scheme is then TLS. Those variables used to be ignored by every
  command except `udb catalog transition`.

### Added

- **Move clients to certificates one at a time.** `UDB_MTLS_CLIENT_CERT=optional`
  verifies a client certificate when one is presented and still accepts a TLS
  client without one. `UDB_TLS_ACCEPT_PLAINTEXT=true` also serves plaintext
  clients on the same ports and logs each plaintext peer once. Both are refused at
  startup next to a setting that requires what they relax, so a finished rollout
  cannot stay open by accident. See "Moving clients to TLS and certificates" in
  `docs/enterprise-deployment.md`.
- **TLS options for every `udb` command that calls a broker**: `--tls-ca`,
  `--tls-cert`, `--tls-key` and `--tls-server-name`, or the variables the SDKs
  already read. A failed connection now names the address and the cause.
- **A grant change names the credentials it stops.** The response of
  `ReplaceServiceAccountGrant` and `RotateServiceAccountIdentity`, their audit
  events and `udb auth grant replace` list each API key and certificate binding that no
  longer works, with the scopes it lost. `udb identity diff` and `apply` list the
  certificate bindings that do not match their account's grant revision.

### Changed

- **API keys and certificate bindings survive a grant change that still approves
  their scopes.** Removing a scope used to stop every key and binding of the
  account, also those that never held it. Now only the ones that held a removed
  scope stop. A new project or service identity still stops all of them, and
  service JWTs behave as before. To cut off an account, revoke its grant or its
  credentials; do not rely on a narrowed grant for it.

## [0.6.26] - 2026-12-23

### Upgrade order

- **Upgrade the broker before the SDKs.** An older broker ignores the new request
  options. The 0.6.26 SDKs notice: a bulk write that asked for `RowEvents` fails
  with a typed error that says the batch is committed but its consumers received
  no rows, and the omitted columns of a typed read are worked out from the schema.
- If you pin a migration approval plan, regenerate it before switching versions.

### Breaking for callers

- **A typed SDK consumer stops on a `bulk_upsert` batch event** (Go
  `Consume[T]`, TypeScript `messageType`, Python `message_type`) unless it sets
  `OnBatch` / `onBatch` / `on_batch`. The event carries no row, and the consumer
  used to receive an empty one without an error. Untyped consumers are
  unchanged.
- **A signing key marked COMPROMISED is refused at once, also when it is the
  configured `UDB_JWT_*` key.** `EmergencyRevoke{signing_key_id}` used to leave
  the running broker signing and verifying with it until a restart. The refusal
  is by key material, never by `kid`: a deployment that already replaced its key
  files under the same `kid` keeps working. A broker whose only signing key was
  revoked or retired now refuses to start, and says how to create a new one.
- **A caller can only approve scopes they hold.** See Security below. A person who
  manages grants or roles without being an admin now needs the scopes they give
  out. For roles, an admin can instead give them `udb:authz:delegate-role-scopes`.
- **`UDB_CDC_TIMEOUT_SECS` no longer ends an open CDC stream.** It bounds opening
  one. A consumer that relied on being cut can set `UDB_CDC_STREAM_MAX_SECS`.

### Security

- **Managing grants or roles no longer gives a caller scopes they lack.** Whoever
  held only `udb:authn:manage-grants` could approve any ordinary scope for a
  service account and then use that account; `udb:authz:create-role` and
  `udb:authz:update-role` allowed the same through a role's `token_scopes`. A
  newly approved scope must now be one the caller holds, on
  `CreateServiceAccountGrant`, `ReplaceServiceAccountGrant`, a membership approved
  by the target tenant, `CreateRole` and `UpdateRole`; otherwise the call is
  `PERMISSION_DENIED` (`scope_not_held_by_caller`). Admins are unchanged, and
  scopes approved earlier can be kept.
- **`udb:authz:delegate-role-scopes`** lets a person write role `token_scopes` they
  do not hold: whoever appoints doctors need not hold a doctor's permissions. Give
  it on purpose; its holder can put any non-admin scope in a role. It does not
  apply to service-account grants or memberships.
- **An emergency-revoked signing key stops working on every broker.** The broker
  that serves the call drops the key before it answers; the others within 5
  seconds. The key's material is refused for signing, for verification (whatever
  `kid` a token names) and in JWKS, and remembered token verdicts are dropped.
- **The signing-key event is delivered.** `udb.authn.signing.key.rotated.v1`
  belongs to no tenant and was rejected by CDC for having none. It now publishes
  and reaches privileged unscoped streams only, never a tenant's subscription.

### Added

- **`udb auth signing-key list | rotate | retire`** rotates the JWT signing key
  without a restart. The new key is made inside UDB, sealed at rest, and signs
  after 10 seconds, once every broker can verify it. The key it replaces, also a
  key file, verifies for `--grace-seconds` more (default: the access-token
  lifetime) and is then refused. `retire` ends that early. Each change is an audit
  event; key material is never printed. Every broker on the database must run
  0.6.26.
- **`RevokeSession` and `Logout` take a session's public handle** (`sesspub_…`),
  the id `ListSessions` returns, so a person can end one of their other sessions.
- **C# quickstart** (`examples/csharp_quickstart`): one proto generates the tables,
  the configuration and the C# classes, with the `udb` command for every step.
- **`udb auth bootstrap user --password-file`** keeps the first admin's password
  out of the host's process list.
- **`RecordSet.omitted_fields`** lists the PII and encrypted columns a read that
  named no `fields` left out. The Go, TypeScript and Python tables expose it,
  warn once per entity, and fail the read under `StrictOmittedFields` /
  `strictOmittedFields` / `strict_omitted_fields`. `AllFields` / `allFields`
  (Python `include_pii`) reads every column.
- **`BulkUpsertRequest.row_events`** emits one ordinary `upsert` change event per
  row, with the row, instead of one event that summarises the batch. Go
  `RowEvents`, TypeScript `rowEvents`, Python `row_events`, on bulk upserts and
  bulk loads.
- **`UDB_ABAC_DEFAULT_ALLOW=per-tenant`** ends default-allow one tenant at a
  time, at the first operator rule that governs the tenant. `true` keeps its
  meaning. Refused under `UDB_ENV=production`, like `true`.
- **Service accounts may call `ListRoles`, `GetRole`, `ListUserRoles`,
  `GetTemplate`, `ListTemplates` and `ListNotifications`** with the scope each
  names. All are read-only.
- **Live-feed consumers** in Go, TypeScript and Python: `OnConnected`,
  `OnCaughtUp`, a `Token` source asked before every connection, and `Ephemeral`,
  which stores no position so every replica receives every event.
- **`TxScope.DeleteIf` / `deleteIf` / `delete_if`**: a transactional delete that
  requires the row to still hold the expected values.
- **`TablePage.Records` / `records`**: each row as the broker stored it, to use as
  the `expected` of a guarded write. `SelectAll` takes the options of `Select`,
  and fails on a repeated page token instead of looping.
- **Generated Go entities name their columns** (`NoteColumn.Title`), so a
  renamed column fails the build.
- **Go `Config.MaxRecvMsgSize` and `Config.DialOptions`.** The Go, TypeScript and
  Python SDKs accept messages up to 10 MiB by default, as the broker sends them
  (gRPC's own default is 4 MiB).
- **`udb_entity_operations_total{entity, operation, decision}`** counts data
  operations per catalog table, including each one inside a transaction or batch.
- **`UDB_TOTP_ISSUER`** sets the name authenticator apps show (default `UDB`).
- **Policy lint `unmatched_action`**, and a warning from `udb policy apply` and
  `udb authz check`, for a rule named `BulkUpsert`, `BatchUpsert`, `Insert`,
  `BatchSelect`, `SelectV2` or `BeginTx`: those calls are evaluated under other
  actions, so the rule never matches.

### Fixed

- **A signed-out device that retries its refresh token no longer signs the person
  out everywhere.** A token from a session that had already ended (sign-out, one
  session ended from the list, an admin revoke, a password change) was treated as
  stolen, and every session of that person was revoked. It is now only refused. A
  replaced token presented while its session is live still counts as theft.
- **A lock wait that times out is answered `ABORTED` and marked retryable**, like
  the other write conflicts. Nothing was stored, so the call can be sent again. It
  was answered `INTERNAL`.
- **A migration no longer changes the time limits of the connection that ran it.**
  That connection went back to serving requests with a 5-second lock limit and a
  120-second statement limit, so a write waiting for a busy row could fail early.
- **CLI commands no longer overflow the stack on Windows.** The main thread has
  1 MiB there; every command now runs with more.
- **`udb proto export` no longer writes UDB's own SDK test tables**
  (`udb/sdk/live`) into a project. With them, `udb requirements` failed and
  `udb serve` asked for MinIO and Qdrant. Keep a copy you already have if a broker
  has started with it: a start refuses to drop existing tables.
- **An open CDC stream lives as long as its credential.** Every stream was cut by
  the CDC request timeout and reopened, about once a minute each. Its
  credential, tenant and policy are still checked every 5 seconds, so a
  revocation ends it within that time.
- **A leftover approval plan no longer stops a start that changes no project
  table.** The broker warns and starts when only comments, services or UDB's own
  tables differ. A signed-plan policy still requires a plan for every table
  change. A real mismatch names the first differing table.
- **`DownloadFileRequest.chunk_size_bytes` is honoured**, between 16 KiB and what
  one message can carry. It was ignored.
- **An unreachable Kafka broker is logged at most once a minute** per kind of
  error, instead of on every reconnect attempt. Reconnecting is unchanged.
- The planning helper `build_transaction_plan` no longer asks for `udb:stream`,
  which the served `BeginTx` never required.

## [0.6.25] - 2026-12-04

### Breaking for callers

- None. The new `password_change_required_at` column on
  `udb_authn.users` is added at startup; only accounts given a temporary
  password are refused sign-in.

### Fixed

- **A project whose ACTIVE catalog was recorded by an older UDB can stage a
  new catalog again.** UDB migrates its own built-in tables (`udb_*`) at
  startup, so an ACTIVE catalog recorded before such a change (0.6.21 removed
  the redundant `table_security_isolation` policy on tables that declare their
  own, and compares `tenant_id` without a text cast) refused every later
  `udb catalog stage` with "behind the live database schema", and the
  reviewed path could not drop or replace a policy either. Staging,
  activation and the provenance re-check now adopt a review-required change
  only when it is on a UDB built-in table (same proto identity as UDB's
  embedded definition), the migration ledger already carries the identical
  change, and the live table no longer differs from the candidate at that
  object. Nothing is applied for an adopted change; the refusal message names
  the count and the compatibility evidence records the adopted set. Adoption
  refuses (`native_policy_drop_leaves_no_isolation`) a change that would
  leave a row-level-security table with no policy. Changes on your own tables
  and built-in changes the database does not have yet are refused as before.

### Added

- **An admin can give a person a temporary password, for deployments that
  hand passwords over in person instead of by email.**
  `AdminSetTemporaryPassword(user_id, temporary_password, reason)` (scope
  `udb:authn:admin-set-temporary-password`, or the broad `udb:authn:admin`;
  the target must be a PERSON in the caller's tenant) stores the password,
  marks the account `password_change_required_at`, ends every session,
  refresh family and bearer of the account, and records
  `udb.authn.user.password.temporary.set.v1` (actor, target, reason,
  `decision_id`) in one transaction. The password never appears in a log,
  event, response or error. A service account keeps
  `SetServiceAccountPassword`; a person signed in through an external
  identity provider is refused.
- **No sign-in issues a token while an account holds a temporary password.**
  `Login` with the right password answers `FAILED_PRECONDITION`
  (`UDB_PASSWORD_CHANGE_REQUIRED`); a wrong password still answers as a wrong
  password. Every other sign-in path, session authentication, session and
  token refresh, and bearer validation refuse the account the same way.
- **`CompleteRequiredPasswordChange(username, current_password,
  new_password)`** is public (the temporary password is the proof, with the
  same failed-attempt lockout as `Login`): it works only while the account
  holds a temporary password, refuses a new password equal to the temporary
  one, clears the mark, and issues no token; log in afterwards. A completed
  `ResetPassword` also clears the mark.
- **`CreateUser` can create such an account directly.**
  `password_change_required = true` (with the temporary password in
  `password`) and/or `email_verified_by_admin = true` need the same authority
  and an `admin_reason`; the account starts ACTIVE, no verification code is
  issued or sent, and the attestation is recorded on
  `udb.authn.user.registered.v1`.

## [0.6.24] - 2026-12-03

### Breaking for callers

- None.

### Fixed

- **A trigram search index can be added to an existing table through a
  reviewed catalogue transition.** The reviewed path refused any index with
  an operator class and any new extension, so the GIN `gin_trgm_ops` index
  that leading-wildcard `$like` / `$ilike` needs (0.6.23) could not be added
  the supported way. It now applies `CreateExtension` (proven present in its
  declared schema after apply) and a `CreateIndex` whose operator class is a
  plain or schema-qualified identifier (its resolved operator class is
  compared after apply, as before). Any other operator-class text is still
  refused. Declare the index explicitly (`indexes: { index_type: "GIN"
  columns: "<column>" operator_class: "gin_trgm_ops" }`) with `extensions: {
  name: "pg_trgm" schema: "public" }`; turning on `trigram_index` for an
  existing column is a derived-index rebuild and still needs the startup
  migration.
- **An API-key rotation no longer copies superseded scopes or budgets.**
  Rotation read the predecessor's scopes, grant revision and rate limits
  before its transaction; the swap now requires them unchanged, so a
  concurrent `UpdateApiKey` makes the rotation refuse as stale
  (`FailedPrecondition`) instead of writing a successor with the old values.

## [0.6.23] - 2026-12-03

### Breaking for callers

- **Logout and RevokeSession end only the caller's own sessions** unless the
  caller holds an admin scope (`udb:admin`, `udb:auth:admin`) or is a service
  account. Before, any holder of `udb:authn:logout` or
  `udb:authn:revoke-session` could end another user's sessions by naming that
  user's principal or a session ID. A person who names another principal, or a
  session another principal owns, now gets `PermissionDenied` (reason
  `session_owner`).
- **A refresh after a user is suspended answers `Unauthenticated`, not
  `PermissionDenied`.** Suspension now ends the user's sessions and refresh
  families, so the presented credential no longer exists. Refresh stays
  refused either way.

### Added

- **A leading-wildcard `$like` / `$ilike` runs on a column with a live trigram
  index.** On PostgreSQL, a search such as `{"patient_name": {"$ilike":
  "%Rahman%"}}` was always refused as a full-table scan. It is now served when
  the manifest declares a plain single-column GIN `gin_trgm_ops` index on that
  column (a `trigram_index` column or an explicit index) and the live database
  proves that index exists, is valid and is ready. The proof is cached for 30
  seconds. The pattern must hold a run of at least three letters or digits for
  the index to use; `%Ra%` stays refused. Every OR branch must qualify, a
  negated leading wildcard stays refused, and every other planner rule
  (tenant and project predicates, scopes) still applies. Without a proven
  index the refusal is unchanged.
- **`udb auth user disable|enable|deactivate --user <uuid> [--reason <r>]`**
  drives `ChangeUserStatus`. `disable` sets SUSPENDED and `deactivate` sets
  DEACTIVATED; `enable` sets ACTIVE. The user row, roles and audit history are
  kept, and no email is sent.

### Fixed

- **A signed-in user can always sign out.** Logout needed
  `udb:authn:logout`, which a person's token carries only when a role grants
  it, so every ordinary user's own sign-out was refused with
  `UDB_SCOPE_MISSING`. A person's bearer may now call Logout without that
  scope; the handler confines it to the caller's own sessions.
- **Suspending, locking or deactivating a user ends their sessions.**
  `ChangeUserStatus` to SUSPENDED, LOCKED or DEACTIVATED now revokes every
  session and refresh-token family of the user in the same transaction as the
  status change. A change back to ACTIVE also clears the failed-sign-in lock.
  `Authenticate` with a server-side `session_id` and `RefreshSession` for a
  person's session now refuse a user who is not ACTIVE or
  PENDING_VERIFICATION, as password sign-in already did.
- **`--proto <dir>` is honoured by `udb plan`, `udb drift`, `udb
  manifest-export` and every other command that reads a proto root.** Only
  `udb up` read it; the rest silently used `./proto`. An explicit `--proto`
  wins over a positional root.
- **API-key rotation and revocation are compare-and-swap.** Two concurrent
  rotations of one key could each commit a successor, leaving two active keys.
  Rotate and revoke now lock the exact predecessor row the caller resolved and
  transition it only if it is unchanged; the loser gets `FailedPrecondition`
  ("API key predecessor is no longer eligible"). An expired key can no longer
  be rotated (it can still be revoked). A store without an atomic transition
  refuses instead of doing put-then-revoke.
- **An escaped leading wildcard in `$like` / `$ilike` is a literal prefix on
  PostgreSQL.** `\%name%` and `\_name` were refused as leading-wildcard scans;
  on PostgreSQL the escaped character is a literal, so the pattern is anchored
  and now accepted. Both planner paths share one check, and a non-string
  pattern is refused on both.
- The `PurgeSubject` hint for user accounts named `AuthnService.DeleteUser`,
  which does not exist. It now names `ChangeUserStatus` DEACTIVATED and, for
  SCIM users, `ScimDeleteUser`.
- `deploy/README.md` said `sslmode=require` satisfies the production
  Postgres TLS rule; the outbound gate accepts only `verify-ca` or
  `verify-full`.

- **An API key can be named by its row UUID as well as its prefix.**
  `GetApiKey`, `UpdateApiKey`, `RevokeApiKey` and `RotateApiKey` matched
  `key_id` against the key prefix only (`udbk_…`, the `key_id` every read
  returns). The UUID in the `key_id` column of `udb_authn.api_keys` was
  answered `NotFound`, and the `udb auth api-key update` help asked for a
  UUID. Both now resolve to the same key, and an unknown value is still
  `NotFound`. Responses and events keep naming the key by its prefix.

## [0.6.22] - 2026-11-17

### Breaking for callers

- **In production the broker refuses to start on a plaintext or unverified Kafka connection.**
  With `UDB_OUTBOUND_TLS_REQUIRED` on (the default under `UDB_ENV=production`), every broker in
  `UDB_KAFKA_BROKERS` that is not on loopback must be reached over TLS with its certificate and
  hostname checked. Every Kafka client UDB opens uses the same settings: the CDC and outbox
  relay, the transactional producer, the asset consumers and `udb doctor`.
  - detect: config: startup fails with `Kafka (UDB_KAFKA_BROKERS / UDB_KAFKA_SECURITY_PROTOCOL, host …) is plaintext … and UDB_OUTBOUND_TLS_REQUIRED is on`
  - fix: set `UDB_KAFKA_SECURITY_PROTOCOL=ssl` (plus `UDB_KAFKA_SSL_CA_LOCATION` for a private CA,
    and `UDB_KAFKA_SSL_CERTIFICATE_LOCATION`/`UDB_KAFKA_SSL_KEY_LOCATION` for mutual TLS), or set
    `UDB_OUTBOUND_TLS_REQUIRED=false`
- **CacheScan against a Memcached cache is refused instead of returning an empty page.** Memcached
  cannot list keys, so the empty answer read as "nothing matched" while matching keys existed.
  This holds for the own and the shared namespace, and for a raw scan dispatched to Memcached.
  - detect: code: `UNIMPLEMENTED`, error detail kind CAPABILITY, backend `memcached`, capability
    `key_enumeration`
  - fix: read known keys with CacheGet, or keep keys you need to enumerate in a Redis cache
- **The auth audit log's primary key is `(audit_id, occurred_at)` once it is partitioned.** New
  installs create `udb_system.auth_audit_log` partitioned by month, and `udb cleanup
  partition-audit-log` converts an existing one (see Added).
  - detect: sql: anything outside UDB that uses `ON CONFLICT (audit_id)` or a foreign key to
    `audit_id` alone on that table
  - fix: include `occurred_at` in the conflict target or key
- **A project can no longer activate a table another project already uses.** Two projects that
  declared the same table (with no project column) on the same PostgreSQL shared its rows. Now
  staging or activating the second catalog is refused unless both mark the table
  `cross_project_shared: true`. Catalogs already active are only reported, not changed.
  - detect: code: `FAILED_PRECONDITION` with reason `catalog_relation_claimed_by_other_project`
  - fix: rename the table or its schema, scope rows by a project column in both catalogs, label
    the backend instances per project, or set `cross_project_shared: true` in both
- **A field a cache RPC cannot honour is refused.** `shared` on a data-plane cache call against a
  backend other than Redis or Memcached is refused naming the field, never ignored.
  - detect: code: `UNIMPLEMENTED` naming `shared` on a cache request
  - fix: send `shared` only to a Redis or Memcached cache resource

### Added

- **Kafka over TLS.** `UDB_KAFKA_SECURITY_PROTOCOL=ssl` with `UDB_KAFKA_SSL_CA_LOCATION`, an optional client certificate and key (`UDB_KAFKA_SSL_CERTIFICATE_LOCATION`, `UDB_KAFKA_SSL_KEY_LOCATION`, `UDB_KAFKA_SSL_KEY_PASSWORD`), and certificate and hostname checks on by default. Settings that cannot be applied stop the broker; it never falls back to plaintext. Kafka joins the production outbound-TLS rule (see Breaking).
- **The durable auth audit log is partitioned by month, so retention drops whole months instead of leaving dead space.** A new `udb_system.auth_audit_log` is created range-partitioned on `occurred_at`, with a default partition. The cleanup pass keeps months ahead and drops a UDB-named month once all its rows are past retention (and, with the evidence export on, exported); the disk comes back at once, with no long lock. A log created by an older release stays a plain table, with row deletes as before, until the operator runs `udb cleanup partition-audit-log`, which converts it online: indexes are built concurrently, the swap takes a lock for a moment (3 s `lock_timeout`, retried, and nothing changes if the table stays busy), and the old table becomes the default partition with every row, grant, row-level security setting and policy kept. The size cap now also reaches the rows of a partitioned log.
- **Online space reclaim: `UDB_CLEANUP_RECLAIM=online` / `udb cleanup run --reclaim online`.** `VACUUM FULL` locks a table for its whole rewrite, minutes on a multi-gigabyte audit log, so every read and write of it waits. `online` copies the live rows into a compact twin page range by page range while the table stays in use, then swaps the two under a lock held only for the swap: bounded by a 3 s `lock_timeout` and retried while the table is busy, so it never queues the application behind it. Rows changed during the copy are applied before the swap and the row counts must match, or nothing changes. Grants, owner, row-level security and its policies, owned sequences, index and constraint names and the table comment carry over. A table it cannot move faithfully (triggers, foreign keys, identity columns, views over it, inheritance, publication membership, no primary key) is refused with the reason, never compacted in part. A partitioned table is compacted partition by partition: a bloated partition (the current month, which retention cannot drop yet) is detached and its compact copy attached under the same bound, in the same short swap.
- **Projections can take a row filter.** `projection_filter` on `vector_store`, `document_store`, `graph_store` and `data_store` is a small expression over the entity's own columns, such as `state = 'PUBLISHED' AND superseded_at IS NULL`. Only matching rows are projected; a row that stops matching is removed from the store, and a delete still deletes. The filter is checked when the catalog is built and shown in the catalog manifest; replay, backfill, drift scan and repair, and the hybrid-search text leg apply it too.
- **Delegated job tokens in every SDK.** PHP, Rust, Java and C# can exchange a user's access token for a delegated job token (`AuthnService.ExchangeTokenForJob`) with the same checks and result as Go, TypeScript and Python, and their errors expose the broker's typed reason (`isTokenExpired` / `isTokenRevoked`).
- The udbtest fakes (Go, TypeScript, Python) answer join-fusion Selects (`message_type: "A,B"`) the way the broker does, with a matching conformance case.
- Generated TypeScript entities give integer-stored proto enums a named `<Enum>Number` const and literal type instead of plain `number`.
- **Shared cache entries.** Cache requests take `shared`. Shared entries live under the reserved `*shared*` tenant segment and any authenticated tenant can read them; writing or deleting them needs `udb:platform_admin` or `udb:global:write` (otherwise `shared_cache_write_denied`), and their events carry `*shared*` as the tenant. The data-plane `CacheGet`/`CacheSet`/`CacheDelete`/`CacheScan` take `shared` too (Redis and Memcached; any other backend refuses the field).
- **Backup and restore of shared tables.** `StartTenantBackup` and `RestoreTenant` take `scope: BACKUP_SCOPE_SHARED` (platform admin only): every shared (global) table of the project catalog, with the same encrypted, checksummed format, object storage and journal as tenant backups. A restore refuses while shared tables hold rows, and a shared backup can't be restored as a tenant backup or the reverse.
- **Audited bulk load: `DataBroker.BulkUpsert`.** A batch of rows is written in one transaction (all or nothing) with multi-row statements, every row checked and encrypted like a single `Upsert`. Each batch produces one summarising change event (`bulk_upsert`), one audit record and a size-aware rate charge (`ceil(rows / UDB_BULK_UPSERT_ROWS_PER_RATE_UNIT)`, default 1000 rows per unit). Batches are capped by `UDB_BULK_UPSERT_MAX_ROWS` (default 10000) and refused with `UDB_BULK_BATCH_TOO_LARGE`, `UDB_BULK_ROW_SHAPE_MISMATCH` or `UDB_BULK_DUPLICATE_KEY`. Projections still receive every loaded row.
- Go/TypeScript/Python `BulkLoad` helpers split large loads into resumable, idempotency-keyed batches; the udbtest fakes serve `BulkUpsert` the same way.
- **Reading deleted rows.** A Select can include soft-deleted rows with `include_deleted`; each comes back with its `deleted_at` set, and the read never leaves the caller's tenant or project. It needs the new `udb:deleted:read` scope (otherwise `UDB_DELETED_READ_SCOPE_MISSING`), works only on entities with soft delete, and every such read is recorded in the audit log with its row count before the rows are returned. Go, TypeScript and Python expose it as `IncludeDeleted` / `includeDeleted` / `include_deleted`; the udbtest fakes behave the same.

### Fixed

- **A BeginTx upsert or insert that carries only some columns projects the row as stored, like the unary Upsert.** The transaction path built projection tasks from the partial request record, so a `projection_filter` naming a column the record left out could not judge the row and the task failed. Both paths now read the row back through one shared helper, in the write's own transaction.
- **The TypeScript `bulkUpsert` sends only the fields each row carries**, as Go and Python do. It filled every absent column with its default, so a row of another shape passed the broker's check and stored values the caller never sent.
- **Two projects can no longer share one table by accident.** Two projects that declared the same table (with no project column) on the same PostgreSQL used to share its rows silently. Staging or activating such a catalog is now refused with `catalog_relation_claimed_by_other_project`, naming the table, the other project and how to resolve it. A table can be shared on purpose with `pg_table.cross_project_shared: true` in both projects; tables scoped by project in both catalogs stay allowed.
- Startup and `udb doctor` warn about unlabeled backends that serve several projects under permissive routing, and about tables active catalogs already share.
- The cleanup service prunes UDB's migration runs after 90 days (`udb_migration_runs`), keeping runs in flight, awaiting approval or failed, each project's newest completed run, and runs a reviewed catalog transition names.
- The cleanup service also prunes the admin audit log after 365 days (`udb_admin_audit_log`), oldest first, never the head of its hash chain. Each prune records an anchor (the hash of the last row removed) in the same transaction, and verification chains from it: pruning keeps verifying, while a row deleted from the front without a matching anchor, or a forged anchor, still fails verification.
- Cache SCAN patterns match the tenant and namespace literally, so a namespace flush can no longer reach another tenant whose id contains a glob character or the word `shared`.

## [0.6.21] - 2026-11-16

### Breaking for callers

- **SDKs write an enum column the way the column declares it.** A text enum column whose proto
  declares `enum_values` (which generates its CHECK and DEFAULT) now receives exactly the
  declared form, normally the full proto value name (`ADMIN_FILE_KIND_EQUIPMENT`). The SDKs
  wrote the short token (`EQUIPMENT`), which the CHECK refused. Columns without `enum_values`,
  UDB's own included, keep short tokens. Decoders read both forms and return full names.
  - detect: sql: rows holding short tokens in a column whose CHECK lists full names
  - fix: `udb migrate-enum-tokens --to full`
- **Partitions carry their parent's row-level security.** A partition UDB or pg_partman creates
  had no row-level security, so a direct query on it skipped the parent's policies. Now every
  partition gets the parent's flags and policies when UDB creates it, and the cleanup worker
  brings every partition in line on each pass.
  - detect: sql: a role that reads a partition table directly now sees only its tenant's rows
  - fix: read through the parent table, or give that role the same settings the policies use

- **Writes to shared (global) tables need `udb:global:write` or platform admin.** A table that
  declares `tenant_isolation_mode` none/global/disabled/off and has no tenant column is shared
  reference data. Any tenant with a write grant could change or delete its rows. Now every
  data-plane write (Upsert, Update, Delete, BulkCas, BatchUpsert, BeginTx) needs
  `udb:platform_admin` or the new `udb:global:write`; a tenant-bound `udb:admin` is not enough.
  The tenant id `*shared*` is reserved, and a call made under it is refused.
  - detect: code: `PERMISSION_DENIED` with reason `shared_table_write_denied`
  - fix: grant `udb:global:write` to the service that loads the shared data
- **A purpose sent only in the `x-purpose` header no longer unlocks PII or encrypted data.**
  `export`, `verification` and `audit` relax the PII and encryption rules only when the signed
  token carries the purpose. Encrypted columns are masked for callers without `udb:pii:read`,
  including in `return_record`, cache hits and joins.
  - detect: code: a read, filter or `expected` value on a PII or encrypted column that relied on
    the header now gets `PERMISSION_DENIED`, `UDB_SCOPE_MISSING`
  - fix: grant `udb:pii:read`, or use a token that carries the purpose (see delegated job
    tokens below)
- **The PII rule covers writes, compare-and-swap and LiveQuery too.** Update, Delete, BulkCas,
  BeginTx and PurgeSubject filters, and `expected` values, that name a PII, encrypted or
  `mask_in_logs` column need `udb:pii:read`, as does a LiveQuery predicate on one.
  - detect: code: such a write or subscription gets `PERMISSION_DENIED`, `UDB_SCOPE_MISSING`
  - fix: grant that service `udb:pii:read`
- **Outbound connections are refused in production unless they are encrypted and verified.**
  Under `UDB_ENV=production`, `UDB_PG_TLS_REQUIRED`, `UDB_REDIS_TLS_REQUIRED` and the new
  `UDB_OUTBOUND_TLS_REQUIRED` default on, and the broker refuses to start on a plaintext or
  unverified connection to a non-loopback host. PostgreSQL needs `sslmode=verify-ca` or
  `verify-full` (`require` does not check the certificate). Redis needs `rediss://`. HTTP
  backends, webhooks and secret-carrying clients need https. Cloud deploy mode now refuses
  plaintext in every environment. Production no longer honours `UDB_DEV_MODE` for a plaintext
  Vault address or `UDB_LIVEKIT_ALLOW_INSECURE`. Kafka is not checked yet.
  - detect: config: the startup error names the backend, the setting and the flag
  - fix: `sslmode=verify-full` plus `sslrootcert=` for a private CA, `rediss://`, https; or set
    the named flag to `false`
- **Store-RPC fields the broker cannot honour are refused.** `AnalyticalQuery.dry_run` and
  `parameters`, `TimeSeriesQuery.group_by`/`aggregate`/`window`/`page_token`,
  `DocumentFind.page_token`, `idempotency_key` on CacheSet, CacheDelete, DocumentUpsert and
  TimeSeriesWrite, `CacheSet.metadata`, a binary `CacheSet.content_type` and
  `CacheGet.touch` returned success while doing nothing (a `dry_run` query even ran).
  - detect: code: `UNIMPLEMENTED` naming the field
  - fix: leave the field unset; aggregate with AnalyticalQuery; use the relational Upsert for
    replay protection
- **CacheSet refuses a value that is not UTF-8.** It was stored lossily, changing the bytes.
  - detect: code: `INVALID_ARGUMENT` on `value`
  - fix: encode binary values (for example base64)
- **The verified purpose and user win over the request body.** A `purpose` or `user_id` in the
  request body overrode the header the call was authorized with, so the audit could record a
  value that was never authorized.
  - detect: code: a warning log naming the field
  - fix: send purpose and user in the headers
- **Projections leave out PII and encrypted columns by default.** Qdrant, Elasticsearch, Neo4j,
  document, Redis and S3 projections copied every column in plaintext.
  - detect: code: a projected record no longer has a PII field
  - fix: list the field in the store's `payload_fields`
- **CDC hash redaction is keyed.** Hash mode used an unsalted SHA-256, so short values could be
  recovered by guessing. It is now HMAC-SHA256 keyed from `UDB_CDC_ENCRYPTION_KEY_B64`
  (prefix `hmac-sha256:`), and masks when no key is set.
  - detect: code: consumers comparing hashed values see new digests
  - fix: compare against the new digests
- **UDB's own row-level-security policies cast less.** Fourteen UDB tables with UUID tenant
  columns now use `tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`,
  so the index serves the policy. A non-UUID tenant setting now fails instead of matching
  nothing.
  - detect: sql: `app.current_tenant_id` set to a non-UUID value
  - fix: set it to the tenant UUID (the broker always does)

- **Filtering or sorting on a PII or encrypted column needs `udb:pii:read`.** Selecting such a
  column already did, but `Select`, `SelectV2` and `BatchSelect` accepted a filter or sort on it
  from any reader, so a caller that could not see a national ID could still test whether a row
  with a guessed one exists. A filter or sort naming a PII or encrypted column (including a
  blind-index equality lookup) now needs `udb:pii:read` or a purpose of `export`,
  `verification` or `audit`, like selecting it. The refusal is `PERMISSION_DENIED` with reason
  `UDB_SCOPE_MISSING` and the column named.
  - detect: code: a read filters or sorts on a column marked `is_pii` or `is_encrypted` from a
    caller without `udb:pii:read`
  - fix: grant that service `udb:pii:read`, or send the matching purpose

### Added

- **`$overlaps` (and `$overlap`) on array columns** renders `col && $N` with a typed array.
- **Test fakes** (TypeScript, Go and Python): array and JSON `$contains` / `$contained_by` /
  `$overlaps`; partial unique indexes whose `WHERE` is an `AND` of `IS [NOT] NULL` and
  `= / <> 'literal'` terms; and the enum CHECK of columns that declare `enum_values`.
- **`udbtest start()` can approve review-required migrations** for a test broker
  (`approveReviewRequired`), through a real approval plan.

- **Shared projections for global tables.** Rows of a shared table are projected with the
  shared marker, and vector, hybrid and text search, typed document reads, aggregates and the
  graph traversal match the caller's tenant OR shared, never another tenant. Change events of
  a shared table reach every tenant's subscribers, webhooks, live queries and cache. Embedding
  sources can be registered on a shared table (platform admin or `udb:global:write`); their
  vectors are shared.
- **Delegated job tokens.** `AuthnService.ExchangeTokenForJob` lets a service holding
  `udb:token:delegate` exchange a user's current token for a job token: subject the user, actor
  the service, a verified purpose, a job id and a `jti`, valid up to
  `UDB_DELEGATED_TOKEN_MAX_TTL` (default 24h), not refreshable. Every mint and use is audited.
  New error reasons `UDB_TOKEN_EXPIRED` and `UDB_TOKEN_REVOKED` for every token. SDK helpers in
  TypeScript, Go and Python.
- **Retention for every UDB table that grew without bound.** Expired sessions, webhook
  deliveries, token revocations (only after the token expired), MFA challenges, devices and the
  other UDB tables that declare a retention; resolved CDC dead letters and the CDC journal's
  dead-letter rows; completed projection tasks; finished sagas and XA records; old catalog
  versions (the newest `UDB_CLEANUP_KEEP_VERSIONS`, default 20, and every active one are kept).
  New settings: `UDB_CLEANUP_SWEEP_INTERVAL`, `UDB_CLEANUP_KEEP_VERSIONS`,
  `UDB_CDC_JOURNAL_DLQ_RETENTION`, `UDB_CDC_JOURNAL_SWEEP_MAX_ROWS`,
  `UDB_IDEMPOTENCY_SWEEP_MAX_ROWS`; each table's retention is overridable in
  `UDB_CLEANUP_RETENTION`.
- **Cache caps are settings.** `UDB_AUTHZ_ENFORCER_CACHE_CAP` (default 1024, was a fixed 256)
  and `UDB_SELECT_PLAN_CACHE_CAP` (evicts the least recently used half instead of clearing).
- **Named TypeScript enum types.** Generated entities get one `as const` object and type per
  proto enum (`PatientStatus.ACTIVE`), used for text-stored enum columns.
- **`BatchSelect` in the test fakes** (TypeScript, Go and Python), so `selectMany` works against
  `createFake`.
- **CacheSet `only_if_absent` / `only_if_present`** on Redis (Memcached refuses them), and text
  content types.
- **Redis over TLS** (`rediss://`), and OTLP export to an https collector.

- **Many reads in one call: `selectMany`.** TypeScript `selectMany(plane, reads)` (and
  `UdbProject.selectMany`), Go `Client.SelectMany` and Python `select_many` (sync and async) send
  several reads, across tables, over one `BatchSelect` stream and return the results in request
  order. One failing read fails the call with that read's error. Each read is still authorized,
  quota-charged and PII-checked on its own.
- **`BatchSelect` runs its reads concurrently.** Up to `UDB_BATCH_SELECT_CONCURRENCY` (default 8,
  1 to 64) items of one stream run at once, so a screen that loads several reads waits for the
  slowest instead of the sum. Results keep request order.
- **Partition upkeep for app tables.** The cleanup worker now also keeps every application
  catalogue's time-partitioned PostgreSQL tables ahead of writes: the current period and the
  declared `partition_premake` future partitions, named as the migration names them. Without
  pg_partman, writes past the migration's window no longer fail. A table pg_partman manages is
  left to it. Old app partitions are dropped only with `UDB_CLEANUP_APP_RETENTION=declared`
  (then past the table's declared `retention_days`); by default nothing is dropped.

### Fixed

- **`udb cleanup run` trims the CDC journal itself.** The journal was pruned only by a running
  broker's CDC worker, so a maintenance window without a broker left it untouched. A manual
  run now applies the same retention (`UDB_CDC_JOURNAL_RETENTION`, its topic overrides and the
  dead-letter retention), removing only published and acknowledged rows and respecting named
  consumers.
- **Cleanup's VACUUM FULL is no longer cancelled after 30 seconds.** UDB's pool gives every
  connection a 30-second `statement_timeout` when it opens, which a DSN option cannot lift, so
  `cleanup run --reclaim full` failed on any table larger than a few GB. Cleanup's deletes,
  sweeps and VACUUMs now run with their own timeout, `UDB_CLEANUP_STATEMENT_TIMEOUT` (default
  none), and hand the connection back with the pool's timeout restored. The sweep range is a
  setting, `UDB_CLEANUP_SWEEP_PAGES`.

- **`--dsn` commands say why PostgreSQL is unreachable.** `udb cleanup run`, `verify --live`
  and the other commands that open the database printed "PostgreSQL is not configured" even
  when `UDB_PG_DSN` or `--dsn` was set but the connection failed. They now say the DSN is set,
  print the recorded startup reason, and point at the usual causes (an unencoded password
  character, an overriding `.env` or `UDB_PG_DSN_PRIMARY`).
- **The test fakes honour idempotency keys inside a transaction**, like the broker: the same key
  and request replay the first reply, a changed request is refused with `UDB_IDEMPOTENCY_REUSE`.

- **No orphan enum types.** `CREATE TYPE … AS ENUM` is emitted only when the column's
  `sql_type` names that type, so adding a value to a text enum column is no longer a
  review-required `ALTER TYPE`.
- **`notification_logs` keeps its platform-admin escape** in its row-level-security policy, so
  the cleanup worker can prune its forced partitions.

- **An emitted event can no longer claim another tenant.** A `tenant_id` or `project_id` in a
  `TxScope.emit` payload overrode the caller's; a different one is now refused
  (`UDB_TENANT_MISMATCH`) and a missing one is filled in.
- **Time-series writes keep the point timestamp, and queries honour `from`/`to` and `fields`.**
- **`DocumentUpsert.merge_fields` and `DocumentGet`/`DocumentFind` `fields` and `sort` are
  applied.**
- **`UDB_CDC_TLS` is enforced when set**, and `UDB_CDC_MAX_WAL_LAG_BYTES` is compared with the
  measured lag.
- **Settings that did nothing are reported.** Proto options UDB records but does not enforce
  (consent, data class, residency, KMS key, ACL and others) now give one lint warning each;
  `.env.example` no longer documents variables nothing reads.
- **HTTP clients that carry secrets** (OTP delivery, audit sink and export, rerank, schema
  registry, OIDC, migration webhook, JWKS proxy, Qdrant and Elasticsearch with credentials)
  have timeouts, do not follow redirects, and refuse plaintext non-loopback URLs under the
  outbound TLS rule. `neo4j+s://` and `bolt+s://` map to https.
- **The fallback row-level-security policy** UDB generates for a table without a declared one
  compares the tenant column as stored, so its index serves the policy.
- **The idempotency-key sweep deletes in batches**, with an index on `created_at`;
  `usage_events` and `auth_audit_log` get the time indexes the cleanup uses (the auth audit
  log's is built concurrently in the background).
- **Rate-limit buckets are swept once a minute**, not on every call.

- **The derived row-level-security policy can use the tenant index.** The isolation policy
  generated from `db_table_security` compared `tenant_id::text` with the setting, so every
  query under row-level security (a non-owner role, or `force_rls`) was a sequential scan, even
  with a tenant filter. It now compares the column as stored:
  `tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid` for a UUID
  column, without a cast for a text column; an unset setting matches no row. The next migration
  replaces the policy.
- **A declared row-level-security policy is no longer widened.** A table that declares its own
  policy for every command no longer also gets the derived `table_security_isolation` policy.
  PostgreSQL ORs permissive policies, so the derived one granted what the declared one meant
  to restrict. The next migration drops it from such tables.

## [0.6.20] - 2026-11-16

### Breaking for callers

- **`matched_policy_ids` lists only the policies that matched.** `CheckAccess`,
  `BatchCheckPermissions`, `ExplainPolicy`, the decision audit, the CDC journal and
  `auth_audit_log` listed every candidate policy the engine evaluated, from every tenant.
  That made each audited decision as large as the whole policy set (about 180 KB a row with
  4,500 rules) and named other tenants' rules to the caller. Now the list holds the granting
  allow first, then the other allows that matched, or the matching explicit denies, all in
  the caller's tenant. A default deny lists none. The number of candidates evaluated in the
  caller's tenant is kept in the audit's `decision_input` as `evaluated_policies`.
  `matched_rule` is the granting rule; before, it was the first candidate, which could be a
  rule that did not grant.
  - detect: code: reads `matched_policy_ids` to see every candidate rule, or its length as a
    count of evaluated policies
  - fix: read `decision_input.evaluated_policies` for the count; use `ExplainPolicy` and the
    policy list for the candidates
- **UDB's own log tables are capped at 1 GB by default.** `UDB_CLEANUP_MAX_SIZE` (default
  `1GB`) caps the estimated size of the decision audit, `auth_audit_log` and `usage_events`.
  Over it, the oldest rows go first, even inside retention. Rows of the last hour, kept denies
  and not yet exported evidence are never deleted for the cap.
  - detect: sql: `SELECT min(occurred_at) FROM udb_metering.usage_events` is newer than the
    retention you set, on a busy broker
  - fix: raise `UDB_CLEANUP_MAX_SIZE`, set it to `off`, or set the table to `keep`

### Fixed

- **A bad `UDB_CLEANUP_RETENTION` entry no longer stops all pruning.** It pauses removal for the
  table it names (an unknown table pauses nothing), is logged on every pass and shown by
  `udb cleanup show`. The table does not fall back to its default retention.
- **Another tenant's rules never appear in a decision.** They never decided one (the matcher
  and the explicit-deny check both require the caller's tenant), but they were listed.

## [0.6.19] - 2026-11-16

### Breaking for callers

- None.

### Added

- **The cleanup service prunes inside the partitions it keeps.** Rows past retention in a kept
  partition (the current month, a hand-made partition) are deleted once a day, in one pass
  over each partition at 32 MiB per statement. A month-partitioned log no longer has to wait
  for the whole month to expire.
- **Denied decisions can be kept longer than allows.** `UDB_CLEANUP_RETENTION` accepts
  `access_decision_audits:deny=90d` (or `=keep`). Allows follow `access_decision_audits`. A
  partition is dropped only once its denies are past retention too, and a class is never
  kept shorter than its table. The default keeps both for the declared 30 days.
- **`udb cleanup run` takes the whole backlog.** It has no per-pass cap and sweeps
  unpartitioned logs page range by page range, so a large backlog is read once. `--reclaim
  vacuum|full` also reclaims the CDC journal.

## [0.6.18] - 2026-11-15

### Breaking for callers

- **Identical delegated allows are audited once per window.** A service that checks access
  for its users (`CheckAccess` / `BatchCheckPermissions` with `udb:authz:check-access-for`)
  wrote one decision-audit row, one outbox event, one CDC journal row and one auth-audit-log
  row for every allow. On a busy gateway that filled the disk. Now the first allow of an identical
  decision (same tenant, project, caller, subject, resource, action, matched rule and policy and
  relationship versions) in `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW` (default `1h`) is written.
  Repeats are counted, and the next written row carries `suppressed_identical_allows`. Every
  deny is still written.
  - detect: a report that counts delegated ALLOW rows or `udb.authz.check.access.delegated.v1`
    events per request
  - fix: add `suppressed_identical_allows`, or set `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW=0`
- **UDB's own log tables now follow their declared retention by default.** The new cleanup
  service deletes rows older than the table's proto `retention_days`:
  - `access_decision_audits`: 30 days, down from a declared 7 years that nothing enforced;
  - `auth_audit_log`: the same as the decision audit;
  - `usage_events`: 400 days.

  Before, nothing was ever deleted.
  - detect: `udb cleanup show` lists a retention for those three tables
  - fix: to keep more, set `UDB_CLEANUP_RETENTION=access_decision_audits=365d,auth_audit_log=365d`
    (or `keep`; also a `.env` entry or `udb serve --cleanup-retention`)
    or turn the service off with `UDB_CLEANUP_ENABLED=false`

### Added

- **The cleanup service for UDB's own tables.** A leader-elected worker, on by default, keeps
  UDB's logs from filling the disk. Every pass does three things:
  - creates the time partitions ahead of writes;
  - applies a per-table retention;
  - reclaims the space of deleted rows.

  Every setting is an environment variable, a `.env` entry or a `udb serve` flag (the flag wins):
  - `UDB_CLEANUP_ENABLED` / `--cleanup-enabled`;
  - `UDB_CLEANUP_RETENTION` / `--cleanup-retention`: `table=90d|declared|keep`, merged over the
    defaults;
  - `UDB_CLEANUP_INTERVAL` / `--cleanup-interval`;
  - `UDB_CLEANUP_BATCH` / `--cleanup-batch`;
  - `UDB_CLEANUP_RECLAIM` / `--cleanup-reclaim`: `off`, `vacuum` or `full`;
  - `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW` / `--delegated-allow-audit-window`;
  - `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_MAX_TRACKED` / `--delegated-allow-audit-max-tracked`;
  - `UDB_CDC_JOURNAL_RETENTION` / `--cdc-journal-retention`.

  How it treats each kind of table:
  - A partitioned table drops whole partitions past the retention, and only partitions UDB
    created. With pg_partman, the retention is written to `partman.part_config`.
  - `auth_audit_log` and `usage_events` delete old rows in batches.
  - `auth_audit_log` keeps rows the compliance evidence export has not exported yet.

  `udb cleanup show` prints what is in force; `udb cleanup run [--reclaim full]` runs a pass
  now. `docs/operations.md` lists what writes each table.
- **Time partitions are created ahead of writes.** Without pg_partman, the migration created
  only a few partitions from the day it ran, and the first write past the last one failed
  (for example `access_decision_audits` four months after a deploy). The cleanup service now
  keeps the current period and the declared number of future ones on every time-partitioned
  UDB table.
- **`udb auth api-key update --key-id <uuid> --scope <s>...`** reviews a key's scopes against
  its service account's current grant without reissuing the secret.

### Fixed

- **Adding a scope to a service account's grant no longer breaks its keys.** Any grant replace
  bumped the revision and every API key and certificate binding failed until it was reviewed,
  so adding a scope to a running service caused an outage between the two steps. A replace
  that only adds scopes (same project, same identity, every previous scope kept) now carries
  the account's keys and bindings to the new revision in the same transaction. A key still
  holds only its own scopes; `udb auth api-key update` adds the new one. Removing a scope or
  changing the project still invalidates them until each is reviewed.

## [0.6.17] - 2026-11-14

### Breaking for callers

- **An exchanged member-tenant token never carries more than the service's current home grant.**
  `ExchangeServiceTokenForTenant` used the membership's approved scopes alone, so a scope later
  removed from the service account's home grant still reached every tenant it was a member of.
  The token's scopes are now the membership's approved scopes that the home grant still holds.
  - detect: an exchange returns fewer scopes, or refuses a requested one with `scope_outside_grant`
  - fix: keep the scope in the home grant (`udb auth grant replace`), or re-approve the membership

- **`udb authz explain|check` prints at most 20 `matched_policy_ids`.** A broad tenant listed
  thousands; the list now ends with `… N more` and `matched_policy_count` holds the total.
  The command also sends `--project` (default `UDB_PROJECT_ID`) as the question's project.
  - detect: a script that reads every id from `matched_policy_ids`, or counts them
  - fix: read `matched_policy_count`; query `udb authz policy list` for the full rule set
- **`udb help auth`, `udb help authz` and `udb help policy` list the subcommands.** A command
  word with several subcommands used to print the help of the longest one (`udb authz --help`
  printed `check`).
  - detect: a script that greps `udb <word> --help` for one subcommand's flags
  - fix: ask for the subcommand: `udb help authz explain`
- **`udb catalog stage` derives its idempotency key from the whole stage request.** The key
  was the project, generator version and semantic checksum, while the stored request
  fingerprint also covers the manifest bytes, compatibility level, reason and actor, so a
  re-stage that differed only there was refused ("idempotency_key was already used with a
  different catalog request"). The derived key now embeds that fingerprint, and
  `--idempotency-key <key>` sets one explicitly.
  - detect: a re-run of a stage made by an older `udb` reports `"replayed": false` and a new
    `catalog_id` instead of replaying the old row
  - fix: activate the `catalog_id` the command prints, or pass `--idempotency-key` to pin a key
- **Column type changes are classified on canonical types.** `INT8`, `FLOAT4`, `DECIMAL`,
  `CHARACTER VARYING`, `BPCHAR` classify like `BIGINT`, `REAL`, `NUMERIC`, `VARCHAR`, `CHAR`.
  `SMALLINT`/`INTEGER`/`BIGINT` to a `NUMERIC(p,s)` with enough integral digits is now a
  lossless widening (reviewed transitions take it); with too few digits, and `REAL`/`DOUBLE
  PRECISION` to a bounded `NUMERIC(p,s)`, it needs review instead of running unattended.
  `CHAR(n)` to `VARCHAR(m >= n)` runs unattended like `CHAR` to `TEXT`, but both stay
  data-destructive (the cast strips CHAR padding), so a reviewed transition still refuses them.
  A change of array rank (`VARCHAR(80)[]` to `TEXT`) is no longer a widening.
  - detect: a plan that ran a `ChangeColumnType` to a bounded NUMERIC unattended now lists it
    as `RequiresReview`
  - fix: approve it with a `using_expression`, or widen the NUMERIC so every value fits
- **`udb lint` refuses more bare reserved words in a check_constraint.** `in`, `is`, `like`,
  `ilike`, `similar`, `and`, `or`, `isnull`, `notnull`, `overlaps`, `collate` and `end` were
  always accepted as syntax; they are now accepted only where they are syntax (after an
  operand, `NOT IN (`, a CASE's closing `END`), so `in > 0` or `CASE WHEN end > 0` is refused.
  - detect: `udb lint` / `catalog stage` reports `check_unquoted_reserved_word` for an
    expression it passed before
  - fix: quote the column in the check_constraint: `"end" > 0`
- **Proto source paths are recorded with forward slashes at the parser.** On Windows the
  schema's `file` (and so the schema checksum, parser diagnostics and the lint `source_file`)
  held backslash-separated paths; it is now `proto/udb/...` on every platform.
  - detect: a manifest or schema checksum generated on Windows changes once after upgrading
  - fix: none needed; stage the regenerated catalog, which now matches one built on Linux

### Added

- **A parent tenant's admin manages service-account memberships in its direct child tenants.**
  `CreateServiceAccountTenantMembership` (and its List/Revoke) accepted only an admin of the
  target tenant itself, so every child tenant's own admin had to approve each platform service.
  An admin of the target's direct parent tenant, or a platform admin, may now approve, list and
  revoke too; such an approval may only name scopes the service account's ACTIVE home grant
  holds, and is audited in both tenants. A grandparent or unrelated tenant is still refused.
- **`replace_active` on `CreateServiceAccountTenantMembership`** supersedes a standing membership
  in the same transaction (audited as a revocation; its exchanged tokens stop validating) instead
  of refusing the approval. This is how a scope added to a service's grant reaches an existing
  membership.
- **`udb auth membership create|list|revoke`**, with `--all-children` to approve a service into
  every direct child of the caller's tenant in one pass and `--replace` to supersede standing
  approvals.
- **`TenantService.ListTenants` admits a service-account bearer.** It lists the service's home
  tenant and that tenant's direct children, so a platform service can follow the tenants it serves.

- **A service acts in a member tenant with a self-renewing exchanged token**: Go
  `(*Udb).ForTenant` / `(*EnterpriseSession).ForTenant`, TypeScript `UdbProject.forTenant`, Python
  `UdbProject.for_tenant` exchange the home bearer through `ExchangeServiceTokenForTenant`,
  exchange again at 4/5 of the short-lived token's life and at once when the broker refuses it,
  and refuse calls locally while that re-exchange fails. A token for another tenant or project
  than the one asked for is refused.
- **`udb auth login --username <u> --password-file <path> [--tenant] [--project] [--out <file>]
  [--addr]`** signs in through AuthnService.Login and writes the access token to an owner-only
  (0600) file, or prints only the token when `--out` is omitted. The password is read from the
  file only.
- **`udb policy apply --additive`** adds the declared rules that are missing and never removes
  or changes another rule; rules the file omits (and exact duplicates) are reported under
  `kept` instead of stopping the run. The default apply still refuses removals without
  `--allow-policy-removal` (the two flags together are refused).
- **`udb policy diff|apply|export --tenant '*'`** reconciles the platform-wide rules (tenant `*`,
  applied in every tenant) from their own file. It needs the database DSN, i.e. platform
  authority; a tenant's file naming tenant `*` is still refused, now with this way to apply it.
  No reconcile ever removes UDB's seeded `organization_owner` rule.
- **`udb policy export --tenant <uuid|*> [-o file]`** writes a tenant's live rules as the
  `{tenant, policies}` file `udb policy apply` reads (YAML for `.yaml`/`.yml`, else JSON);
  `udb policy diff` on the export shows no change.
- **`udb authz policy put|list|delete`** writes, lists and soft-deletes one data-plane ABAC rule
  through the broker (PutAuthzPolicy / ListPolicyRules / DeletePolicyRule) with `--tenant
  <uuid|*>`. Without `--id` the id is derived from the rule, so a repeated put writes one row;
  a malformed effect, priority or condition is refused.
- **`udb authz explain --brief`** prints only the decision, who was evaluated, the reason and
  the next step; `udb help authz explain` has its own entry.

### Fixed

- **`udb dev --embedded` starts on Ubuntu 26.04.** The embedded PostgreSQL 16.4.0 build links
  `libxml2.so.2`, which Ubuntu 26.04 no longer ships, so `initdb` could not start; the default
  is now 16.4.3, the same PostgreSQL 16.4 rebuilt (same data format; it downloads once). That
  build carries its own time-zone files, some as tar hard links, which UDB's archive reader
  silently skipped, so a connection could not set `TimeZone=UTC`. Hard links are now written as
  copies of the earlier entry they name, confined to the install directory like every entry.

- **A delegated access check evaluates a service account that acts in the tenant.** With
  `udb:authz:check-access-for`, a service could only ask about an ACTIVE person of its tenant;
  a service account (of the tenant, or acting in it through a live membership) got the same
  refusal as an unknown id, so a rule written for it could never allow a delegated check. Such
  a service account is now a valid subject; anyone else still gets the one identical refusal.
- **`udb auth policy put` writes the rule.** It sent no policy id, which `PutAuthzPolicy` requires,
  so every call was refused; it now sends the same stable id `udb authz policy put` derives.

- **An unchanged CHECK rule no longer reads as changed after a dump and restore.** A reviewed
  catalog transition compared `pg_get_expr` text, which differs between a fresh parse and a
  restored rule (`((kind)::text = ANY ((ARRAY['a'::character varying])::text[]))` vs
  `ARRAY[('a'::character varying)::text]`), so a restored table failed its shape check. Rules
  are now compared by a canonical key that undoes PostgreSQL's rewriting only: implicit casts,
  `= ANY (ARRAY[..])` / `<> ALL` vs `IN` / `NOT IN`, one-element `IN`, `BETWEEN`, `~~` vs
  `LIKE`, quoted negative numbers and added parentheses.
- **An array column's default `{}` or `ARRAY[]` renders valid DDL.** It was emitted verbatim
  (`DEFAULT {}` is not SQL; `ARRAY[]` has no element type); it now renders as
  `'{}'::TEXT[]`, and `'{}'`, `'{}'::text[]`, `{}` and `ARRAY[]` compare as one default, so
  none of them plans a `SetDefault`.
- **A Windows source path no longer leaks backslashes into `-- UDB:source_proto=`**, lint
  findings or parser diagnostics (see the breaking note on source paths).

- **A denial's diagnosis names the rule written for the request, not UDB's owner rule.** When
  several rules were equally close, the seeded `organization_owner` rule (`*` everywhere, the
  lowest id) won the tie, so a service account's tenant rule that failed only on its project
  was reported as "closest rule …0a0002 fails on subject/role". Ties now go to the rule naming
  the most selectors, and a project miss says which project the rule needs and that the
  request named none.
- **`udb authz explain` says when the broker answered for someone else.** A token that is not a
  cross-tenant admin is evaluated as its own caller whatever subject is asked about; explain
  now prints `evaluated_subject` and, when it differs, says the decision is not about the
  subject instead of suggesting a grant. It also sends the project, without which every
  project-bound rule failed.
- **A service account can write relationship tuples in its tenant.** `AuthzService.PutRelationship`
  admitted only BEARER_JWT and SESSION, so a service account acting in a tenant (including
  through a membership-exchanged `mbx_` token) was refused before any check. It now admits
  SERVICE_ACCOUNT (and the service API key it is exchanged from); the
  `udb:authz:put-relationship` scope and the tuple's tenant/project still have to match the
  token.

## [0.6.16] - 2026-11-13

A patch for 0.6.15's repository fixtures; the broker and SDKs are unchanged apart from the
version.

### Breaking for callers

- None.

### Fixed

- **The integration, XA-HA and playground compose files start a 0.6.15 broker.** Their brokers
  run the default posture, which since 0.6.15 refuses to start without an at-rest key and a TURN
  secret; each now sets dev-only `UDB_ENCRYPTION_KEY` and `UDB_TURN_SECRET` values (the
  `deploy/` stack generates its own with `init.sh`). The v0.6.15 resilience smokes failed on this.

## [0.6.15] - 2026-11-12

### Breaking for callers

- **Automatic usage metering is written in batches, up to 250 ms after the call.** Usage reads
  (`QueryUsage`, `CheckQuota`) see an admitted call's usage within one flush, not as soon as the
  call returns. Explicit `MeteringService.RecordUsage` is unchanged and stored before it returns.
  - detect: a test that reads usage right after a metered call sees the previous total
  - fix: allow ~0.5 s before reading, or poll until the total moves
- **The per-tenant call-rate limit is off unless configured.** Every (project, tenant,
  operation) had a token bucket of 100 calls/s (burst 200) by default; a busy app whose users
  share one tenant had page loads refused and retried a second later, so unrelated calls
  finished together at 1–3 s. The bucket now applies only when `UDB_FAIR_TOKENS_PER_SEC` (or
  `UDB_FAIR_<OP>_TOKENS_PER_SEC`) is set; the per-tenant concurrency limits still apply. A refused
  call's `retry_after_ms` is now the exact refill time, not rounded up to whole seconds.
- **Authz decisions are admitted on the read channel.** `CheckAccess`/`Authorize`-style decisions
  shared the admin channel: 20 concurrent calls broker-wide with no queue, so a burst of
  gateway checks past 20 was refused at once and retried. They now share the read channel (300
  concurrent, 250 ms queue); a decision is an in-memory snapshot read.
  - detect: a deployment that relied on the default 100/s to cap a tenant now admits it
  - fix: set `UDB_FAIR_TOKENS_PER_SEC` (and `UDB_FAIR_BURST`) to the rate you want enforced
- **With a read replica configured, reads that name no consistency are served by the replica.**
  Before, every such read went to the primary unless the caller opted in, so a replica took no
  load by default. Now a read with no consistency mode goes to a replica within
  `UDB_PG_REPLICA_MAX_LAG_SECS`, and to the primary when none is within that bound (it never fails
  because of lag). Read-after-write is automatic for a caller's own writes through the same
  broker: the next default read waits up to 250 ms for the replica to reach that write, then
  uses the primary. Explicit `strong` / `primary_read` reads and every write stay on the primary.
  Without replicas nothing changes. `x-udb-consistency-mode` reports `replica_bounded` for these
  reads.
  - detect: `x-udb-consistency-mode: replica_bounded` on a request that set no mode, or
    `udb_pg_replica_query_total` rising; a read can be up to the lag bound behind another
    caller's or another broker's write
  - fix: set `consistency: STRONG` (or `x-udb-consistency: strong`) on reads that must see other
    callers' latest writes, pass the write receipt as `read_fence` for cross-broker
    read-your-writes, or set `UDB_PG_REPLICA_DEFAULT_READS=false` to keep them on the primary
- **A fail-closed broker refuses to start without a working encryption key.** Under
  `UDB_FAIL_CLOSED`, `UDB_ENTERPRISE_AUDIT` or `UDB_ENV=production` — and under the default
  posture, which requires TLS and service identity unless `UDB_TLS_REQUIRED=false` and
  `UDB_SERVICE_IDENTITY_REQUIRED=false` are set, so it counts as production — a broker with no
  encryption-at-rest key used to start and fail at the first secret, native-state or vault
  write; a key that did not decode, or a failed Vault export, only logged a warning and ran with
  encryption off. Fail-closed also refuses the built-in dev TURN secret now.
  - detect: startup fails with an error naming `UDB_ENCRYPTION_KEY` (or `UDB_TURN_SECRET`)
  - fix: set `UDB_ENCRYPTION_KEY` (or a Vault key source), and `UDB_TURN_SECRET` where TURN is used
- **A fail-closed broker refuses a data-plane audit sink that keeps nothing.** `UDB_AUDIT_SINK=stdout`
  (or the unwired `kafka`, which fell back to stdout) passed the durable-audit startup check.
  - detect: startup fails naming `UDB_AUDIT_SINK`; dev posture only warns
  - fix: `UDB_AUDIT_SINK=postgres` with `UDB_AUDIT_PG_TABLE`, or `file` with `UDB_AUDIT_FILE_PATH`
- **With `UDB_AUDIT_EXPORT_POSTGRES=1`, an auth change that cannot write its audit row is refused.**
  Auth events written inside a transaction (user creation, status changes, emergency
  revocation, invitations, tenant auth policy) now write their `auth_audit_log` row in that
  transaction, so a committed change can no longer be missing from the audit trail.
  - detect: those mutations fail with INTERNAL; `audit_sink_failures{sink="postgres_audit_log"}` rises
  - fix: repair or drop a wrong-shaped `udb_system.auth_audit_log`; the sink recreates it

### Fixed

- **A native-service call no longer waits for its usage row.** Every admitted native call (cache,
  vault, storage, messaging, WebRTC and the rest) wrote its metering row before running, bounded
  at 2 s, so a gateway's per-request `CacheService.Increment` paid an extra INSERT on every
  request and up to 2 s when the pool was busy. Events are now queued and stored in batches (one
  statement per tenant per 250 ms). Lost events (a full queue or a failed flush) are counted in
  `udb_metering_events_lost_total` and logged, never silently.
- **A database query no longer pays a second round trip to ping its connection.** Every pool
  checkout pinged Postgres first. Only a connection idle for 10 s or more is pinged now; one in
  steady use is known good.
- **The cost of authenticating a call is measured.** `udb_grpc_duration_seconds` starts inside the
  handler, after the caller is authenticated. `udb_auth_resolve_seconds{credential}` now times
  authentication and `udb_rpc_total_seconds{method}` the whole call, on every listener.

- **A signed-in user's calls no longer queue on their session row.** Every bearer call validated
  its session with an UPDATE that stamped `last_active_at`, so every call was a durable write and
  one user's concurrent calls waited on that row's lock behind each other's commits. On a busy
  database a page making many calls took about 15 s. The stamp is now written only when it is
  older than the touch interval (60 s, or a tenth of the idle TTL when that is shorter); every
  other call validates with a read that takes no lock. Revocation, expiry, idle time and token
  scope are still checked on every call, and a session revoked while its stamp was being written
  is still refused. The idle timeout can fire up to one interval early.
- **A bearer's validity costs no database round trip per call.** Each bearer call (and a
  gateway's `Authenticate` for every request it serves) re-read the user row, the token
  revocation, the session and the refresh family or service grant, several round trips before
  the call itself ran, so a page paid them many times over. The verdict is now remembered, and
  served only under the auth-state version it was computed under: triggers advance one sequence
  (`udb_authn.udb_auth_state_version`) when a user's status, a revocation, a session's revocation
  or scope, a refresh family, a service grant or a tenant membership changes, and publish the new
  value at commit to a listener on every broker node, which keeps it in memory. A change made on
  any node, or straight in SQL, is refused everywhere within milliseconds. While a node's
  listener is disconnected, its calls read the sequence themselves (one small statement), so a
  lost connection never serves a stale verdict; `UDB_AUTH_STATE_READ_PER_CALL=true` always
  reads it, for no delivery window at the price of that statement per call. Errors are
  never remembered; `UDB_AUTH_VERDICT_CACHE_MS` (default 2000 ms) bounds how long a verdict is
  kept, and `0` checks live state on every call. Where the triggers cannot be installed (a role
  without DDL rights) a warning says so and that bound is the only one. Step-up, refresh and
  membership exchange still check live state. The triggers' `SECURITY DEFINER` function
  (`udb_authn.udb_auth_state_bump`) is not executable by `PUBLIC`, so vault's bounded database
  credentials, which refuse a database where any such function is, keep issuing.
- **A gateway validating bearers through `Authenticate` is no longer held to 60 calls a minute.**
  `Authenticate` is public, and its per-caller bootstrap budget (`UDB_PUBLIC_BOOTSTRAP_RATE_LIMIT_PER_MINUTE`,
  default 60, plus its abuse policy) counted every call, including the bearer and session
  validation a gateway makes for every request it serves, so one gateway got about one
  validation a second and the rest were `RESOURCE_EXHAUSTED`. The budget now counts only the
  calls that exchange a credential for a bearer (an API key, an external token) or name no
  credential; a signed bearer or a session id cannot be guessed, so validating one is not
  limited per caller.
- **Listing a user's sessions is one statement, and an indexed one.** The page carries its
  total; the separate `COUNT` runs only for a page past the end. The owner filter compared
  `user_id::TEXT` with the caller's id, which kept PostgreSQL off the `user_id` index and
  scanned every session of every tenant on each call; it now compares a UUID parameter (and
  only when the id is a UUID), so the principal and user indexes serve it.
- **A read is one database transaction, and does not wait for its cleanup.** A data-plane read
  set the caller's tenant context as session settings, ran its query and RESET the settings:
  three transactions, and the caller waited for the RESET. It now opens one transaction and
  installs the context in it as transaction-local settings in the same round trip, runs its
  query (and count) in it, and COMMITs after the answer, on a task that owns the connection.
  The connection reaches the pool only once the COMMIT completes (a failed or cancelled read
  discards it, as before), and the settings end with the transaction. One transaction instead
  of three, and one round trip fewer, on every Select, join and hybrid text leg.
- **A caught-up read replica serves default reads while the primary is idle.** Replica lag
  was the age of the last replayed transaction, which keeps growing whenever the primary
  commits nothing, so a replica with everything replayed looked seconds behind, fell outside
  the staleness budget, and default reads went to the primary (about half of them in the
  benchmark's replica profile). A replica that is streaming and has replayed all the WAL it
  received now reports no lag; a disconnected or still-replaying one keeps the transaction-age
  measure, so a stale replica is still refused.
- **Reads after a write share one replica check.** For a caller's own recent write, each
  replica-served read asked the replica whether it had replayed that write. Each replica now
  remembers the highest position it was seen to have replayed (it only moves forward), so the
  reads of a page after a save are answered from that instead of one query each.
- **`CacheService.Increment` is one Redis round trip.** The namespace budget and default TTL
  were read with a separate `GET` before the increment script; the script now reads them
  itself, in the same atomic step as the bound and budget checks.
- **Listing a service account's API keys uses an index.** The lookup by
  `metadata_json->>'service_identity'` scanned every key; the table declares an expression
  index for it (`idx_api_keys_service_identity`, created by the next catalog apply).
- **Idle background loops stop doing database work when nothing changed.** The authz policy
  snapshot reads one revision fingerprint per tick and reloads in full only when the revision
  moved, a loaded grant expired, or `UDB_AUTHZ_SNAPSHOT_FULL_RELOAD_SECS` (default 60, `0` =
  every tick) elapsed; writes that bypass the revision log (raw SQL on `udb_authz.*`, a backup
  restore) are picked up within that bound instead of 5 s. LockService no longer runs `CREATE
  SCHEMA`/`CREATE TABLE IF NOT EXISTS` on every AcquireLock/RenewLock; the lease table is
  ensured once per process and again after a failure. An idle StreamCdc subscriber skips its
  journal range read when the head has not moved. New interval knobs:
  `UDB_CDC_STREAM_JOURNAL_POLL_MS` (500), `UDB_LIVEQUERY_JOURNAL_POLL_MS` (500),
  `UDB_CATALOG_RECONCILE_INTERVAL_MS` (2000).
- **Emitting an auth event no longer runs an outbox-lag query on every call.** The
  `udb_auth_outbox_lag_seconds` gauge is refreshed in the background every 10 seconds.
- **The compliance evidence export no longer skips audit rows committed out of order.** The
  export window stays below the start of any transaction still open on the database and below a
  settle lag (`UDB_COMPLIANCE_EVIDENCE_SETTLE_SECS`, default 30 s); a long-open transaction
  delays it and is logged.
- **Cross-tenant reads reuse one audit sink per pool** instead of re-running the table DDL on
  every call. A value longer than its audit column is cut to fit instead of failing the insert
  and refusing the read; the full value is kept in the record's envelope under `untruncated`.
- **Concurrent first writes to a self-created audit table no longer collide.** Creation is
  serialized per table by an advisory lock and retried on a collision.
- **The benchmark gates a page load.** The candidate latency profile runs 5 rounds of 50
  parallel calls of one session (Select, Authenticate, CacheService Increment and Get) and fails
  over a p95 budget (`UDB_LIVE_PAGE_P95_BUDGET_MS`, 250) or over the database transactions per
  call (`UDB_LIVE_PAGE_XACT_BUDGET`, 2); it runs once on the primary alone and once with a
  streaming read replica, and fails if the replica served no reads. The CI broker no longer
  raises the per-tenant rate limit, so the benchmark runs the shipped defaults.
- **SDK clients recover from a broker restart without being recreated.** After a broker restart
  a Go gateway kept failing its request-limit check, and Go sign-ins failed, until the process
  was restarted. Now the channel reconnects within seconds (reconnect backoff capped at 5 s; a
  failed call triggers an immediate reconnect) instead of after up to 120 s. A bearer the
  client owns that the broker refuses before its expiry is renewed (refresh, else sign in
  again; a service account re-exchanges its key) and the call is repeated once; authentication
  is refused before any handler runs, so no write is applied twice. AuthnService calls and
  bearers the client does not own are never repeated, and a credential the broker no longer
  accepts is refused locally while a background refresh backs off, never one sign-in per call.
  The enterprise connect retries a transient sign-in failure. The candidate benchmark restarts
  its broker under a live session in each SDK and requires the session to recover.
- **`UDB_SESSION_BACKEND` is documented** (`postgres` default, or `redis`), with its trade-offs.
- **Under fail-closed, an unanswered revocation store is an outage, not a revoked token.** When
  Redis or Postgres could not answer the revocation check, the call was refused as a revoked or
  inactive token, so clients signed in again and added load while the store was struggling. It
  is still refused, now as a retryable UNAVAILABLE that names the revocation store.

## [0.6.14] - 2026-11-10

### Breaking for callers

- **A write that carries two different rows is refused.** An `Upsert`, `Insert` or transaction
  mutation can carry its row in `payload` or in `record_json`. When both were set, the broker
  wrote `payload` and dropped `record_json` without a word. Now the same row in both is written
  from `record_json` (exact for int64), and two different rows are refused.
  - detect: INVALID_ARGUMENT on field `payload`, "the write carries two different rows, one in
    payload and one in record_json"
  - fix: send the row in one field only

- **API-key `Authenticate` refuses a tenant hint that names another tenant.** The key's own tenant
  was used and the hint was ignored, so a caller that sent the wrong tenant got a token for a
  different tenant than it asked for.
  - detect: `Authenticate` with an API key fails with INVALID_ARGUMENT on field `tenant_hint`,
    "tenant_hint '…' does not name this API key's tenant"
  - fix: send no hint, or the key's own tenant (code or UUID)
- **`UDB_ABAC_DEFAULT_ALLOW=true` now takes effect.** It never applied before (see Fixed), so a
  development broker that set it still ran default-deny. It now allows every call, including
  `CheckAccess`, until an operator writes the first policy. Production still refuses it.
  - detect: a development broker with the setting and no operator policy allows a call that it
    used to deny (a test asserting a deny before its policy exists fails)
  - fix: unset `UDB_ABAC_DEFAULT_ALLOW`, or write the policies the deployment needs
- **SDK retries no longer wait out a long `retry_after_ms`.** All seven SDKs wait the broker's
  `retry_after_ms` when it is within the client's limit (default 10 s) and the call's deadline;
  a longer one now returns the error at once instead of sleeping.
  - detect: a call the broker throttles with a long retry-after fails immediately with the
    throttle error
  - fix: raise the client's retry-after limit (`maxRetryAfter` and its per-language equivalent),
    or back off in your own code

### Added

- **`SetServiceAccountPassword` and `ListOwnTenantMemberships`.** An operator sets a service
  account's password (`udb auth service-account set-password --tenant --user
  --password-env|--password-file --reason`), and a service account lists the tenants it may
  exchange into (`/v1/auth/own-tenant-memberships`, scope `udb:authn:exchange-tenant-token`).
- **`examples/schema_change`: a runnable schema-change walkthrough.** Add a column, hold it with
  `UDB_MIGRATE_ENABLED=false`, approve it, drop it on purpose, add a NOT NULL column with a
  default, and rename with `previous_column_name`, ten checked steps run in CI.
- **`node scripts/check-versions.mjs --set <x.y.z>`** sets the version in `versions.json` and every
  manifest, including the examples' SDK pins, in one step.
- **A deployment compose stack, `deploy/`.** The released broker image and Postgres
  (PostGIS + pg_partman) run as shipped; Redis, MinIO, Qdrant, Kafka and LiveKit are commented
  blocks that name the native services needing each and the broker lines to uncomment.
  `scripts/init.sh` writes `.env` and the RS256 keys with `udb env fill`; `scripts/bootstrap.sh`
  mints the first admin and applies the data policies. Run on a fresh Linux host: both listeners
  serve and `udb doctor` reports only the optional services left off.
- **A native-services tour that runs.** `examples/native-services` logs in on the real path
  (control plane on `:50061`, password login, tenant UUID from the token) and calls every native
  service in Go, TypeScript and Python, one line per service; a service whose
  backend is not configured prints the broker's reason and is counted as skipped. The old
  example dialed the data port with header-trusted scopes and covered three services. Run on a
  fresh Linux host: 24 called, 4 skipped (no Redis, Kafka or object store), in all three.
- **Client certificates and a private CA from the environment, in every SDK.**
  `UDB_TLS_CA_FILE` (PEM bundle to trust), `UDB_TLS_CERT_FILE` + `UDB_TLS_KEY_FILE` (client
  certificate, both or neither) in the Go, TypeScript and Python env loaders; any of them turns
  TLS on, and a missing or unreadable file is an error naming the variable. The Python SDK takes
  `client_certificate_chain` + `client_private_key` beside `root_certificates`; Java gains
  `channelCredentials(...)`, C# `TlsTrustedRoots` / `TlsClientCertificate`, PHP `tls.cert_chain`
  / `tls.private_key`; the Rust README shows the tonic setup.
- **`examples/docker_nginx`: UDB behind nginx.** TLS at nginx, gRPC routed by path (DataBroker to
  `:50051`, `udb.core.*` native services to `:50061`), and a client that logs in, makes a native
  call and writes and reads a row through it. Run on a fresh Linux host.

### Fixed

- **The SDK `udb` launchers no longer recurse.** Each launcher probed `which udb`, found itself
  and started itself without bound (2,622 processes in ten minutes on a test host). Launchers
  skip their own copies and shims, check every PATH match, never probe PATH when another
  launcher started them, and time each probe out.
- **TypeScript and Go sessions sign in again after a failed refresh.** A session holding an API key
  or a password re-authenticates; a refresh-only session fails with a typed
  `SessionExpiredError` / `ErrSessionExpired`, and Go reports each failed re-exchange as it
  happens.
- **A column renamed with `previous_column_name` keeps its values on a table with rows.** The
  bootstrap added the new name empty before the rename ran; it now renames in place first.
- **A native call on the data listener names the control-plane listener** to call instead of a
  bare UNIMPLEMENTED.
- **The metering rollup reads its window through a time index** instead of scanning every tenant's
  usage events.
- **The examples pin the released SDK.** They pinned SDKs from months ago; their pins now move
  with every release.
- **The Pages site keeps each release's benchmark** and states counts from the descriptor.
- **A reviewed catalog transition survives a recreated Postgres container or a restore.** A
  transition was bound to the address and port its database answered from, so a deploy that
  recreated the Postgres container (a new docker IP) or restored the data elsewhere refused every
  start with "routed native target authority changed". Each database now carries a UDB identity,
  one row in `udb_system.udb_database_identity` created on first use, and a transition is bound to
  its routing and that identity. A recreated container, a new address, a restore of the same data
  (under any database name) and a rotated login role keep the binding; a different database is
  still refused. A transition an earlier release bound to the address starts while the address is
  unchanged, and that start moves it to the identity (a row in
  `udb_system.udb_catalog_reviewed_target_rebinds` by `udb`), so the next address change passes.
  Migration plans made by an earlier release still apply while the address is unchanged.
- **`udb catalog rebind-target` moves a transition that later changes superseded.** It proved the
  move by comparing the whole schema with the transition's reviewed target, which no longer holds
  once later approved changes moved the schema on, so it refused with "this database does not
  hold the transition's reviewed schema". It now accepts the proof every start accepts: the
  transition's receipts in `public.schema_migrations` reproduce its stored application evidence.
  The schema comparison remains the proof when the receipts are gone, and the refusal says which
  is missing: restore `public.schema_migrations` with the data, or plan the change again.
- **The Python SDK's record writes no longer store an empty row.** `upsert(record=...)` and the
  model and async writes always set an empty `payload` Struct beside `record_json`, and the broker
  read `payload` first, so the row was written with every column missing ("required field ...
  missing" on a NOT NULL column). The SDK now leaves `payload` unset, and the broker treats an
  empty `payload` as no row, so released Python clients write correctly against a new broker.
- **The Java and C# SDKs' entity `upsert` sends the row once**, in `record_json`; they also
  sent it as `payload`.
- **The test fakes compare a JSON column's `expected` as the broker does.** The Go, Python and
  TypeScript fakes stored JSON text as the document it encodes but compared `expected` as the
  text, so a row whose JSON was `"[]"` failed as the expectation of its own next commit
  (`UDB_CAS_CONFLICT`), where the broker succeeds. Found by MedDesk.
- **A native service that is off says what to set.** The refusal was "native service 'cache'
  is disabled" even when the service was on but its backend was missing. It now names the
  switch (`UDB_NATIVE_<ID>_ENABLED=true`) or the backend and its setting ("it needs Redis
  (UDB_REDIS_DSN)").
- **A failed S3/MinIO call says why.** Every object operation reported only "service error",
  the AWS SDK's text for any modeled S3 error, and marked it retryable. It now carries the S3
  code and message (`S3 put_object failed: AccessDenied: ...`), and a rejected call
  (AccessDenied, NoSuchBucket, a bad signature) is FAILED_PRECONDITION with reason
  `s3_rejected` instead of a retryable UNAVAILABLE that no retry could fix. Throttling and
  S3-side 5xx codes stay retryable; a transport failure keeps its full error chain.
- **`UDB_ABAC_DEFAULT_ALLOW=true` works again.** The dev switch applied only while the policy
  table had no rows, but every broker seeds its own `organization_owner` rule, so on a real
  broker it never applied and every data call was denied ("no allow rule grants action ...").
  It now applies until an operator writes the first policy. Production still refuses it.
- **The arbitrary-project examples' MinIO can encrypt.** Their object store declares
  `server_side_encryption`, so every upload asked MinIO to encrypt and MinIO refused ("KMS is
  not configured"). Their compose now gives MinIO a dev-only static key; the `deploy/` MinIO
  block explains the setting. python_arbitary_project passes end to end on a fresh Linux host.
- **The PHP examples install their SDK from Packagist.** `php_arbitary_project` and
  `php_quickstart` named the SDK's GitHub repository, which Composer cloned over SSH, so an
  install without GitHub SSH access failed; and `php_arbitary_project` committed a lock that
  pinned a local dev build. Both now resolve `fahara02/udb-laravel` from Packagist, and the
  arbitrary-project smoke retries while the broker starts, as the Go and Python ones do.
- **The examples run as their guides say.** Tested on a fresh Linux host: the Go, Python and
  TypeScript enterprise examples expect a read naming another tenant to be refused
  (`UDB_TENANT_MISMATCH`) instead of empty; the Go and Python guides no longer set `UDB_PASS`
  from a variable nothing defines; the toy backend plugin builds outside the broker's workspace.

## [0.6.13] - 2026-11-09

### Breaking for callers

- **`UDB_MIGRATE_ENABLED=false` now holds the project's schema on start.** The broker never read
  the setting before, so every start applied the protos' safe changes even where `udb env
  --profile enterprise` had written it off. Now a start with it off applies no change to the
  project's own schemas unless the approved plan in `UDB_MIGRATION_APPROVAL_PLAN` covers it, and
  refuses to start while one is pending, naming the changes. UDB's own system and native-service
  tables still migrate. A start with nothing pending is unaffected.
  - detect: env: `UDB_MIGRATE_ENABLED=false` (or `0`/`no`), and the broker exits with
    "UDB_MIGRATE_ENABLED=false and the protos change the project's schema"
  - fix: review the change with `udb plan`, approve it and set `UDB_MIGRATION_APPROVAL_PLAN` to the
    plan, or set `UDB_MIGRATE_ENABLED=true` for the start that should apply it

### Added

- **`udb catalog rebind-target --run <id> --actor <who> --reason <why>`.** A reviewed catalog
  transition is bound to the identity its database answered with, which includes the server's
  address and port. After a restore to a new server, or when a server's address changes, the
  broker refused to start with "routed native target authority changed", and nothing could move
  the transition. This command moves it, only when the database proves it holds the transition's
  reviewed schema, and records who moved it, why and from which identity in
  `udb_system.udb_catalog_reviewed_target_rebinds`. The startup refusal and `catalog
  restore-receipts` name the command.

### Fixed

- **`UDB_CDC_ENABLED=false` stops the broker's own events too.** Data mutations already skipped
  their change events with CDC off, but native-service and auth events (locks, authorization
  checks, cache, logins and the rest) were still written to the outbox, where nothing drained
  them: one deployment collected 196,000 rows in three days. They are no longer written, and the
  metering rollup worker, whose only output is events, does not start. An event a caller enqueues
  by name (`EnqueueOutboxEvent`, a transaction's enqueue step, DLQ replay) is still stored, and is
  delivered once CDC runs. Rows already pending drain when CDC is enabled (with Kafka, or
  `UDB_CDC_JOURNAL_ONLY=true`).
- **The CDC tailer logs each published event at debug, not info.** One line per event was 196,000
  lines while a backlog drained.

## [0.6.12] - 2026-11-08

### Breaking for callers

- None.

### Fixed

- **A migrating start after a reviewed catalog transition no longer stops the broker from
  starting.** Once its manifest advances, a migrating start clears the applied-delta rows of
  `public.schema_migrations`, and that took the receipts a reviewed transition records there.
  Every start re-proves the active transition from those receipts, so each later start failed with
  "catalog provenance upgrade failed: native target/application receipt is incomplete or
  mismatched". The receipts are now kept.
  - detect: sql: `SELECT count(*) FROM public.schema_migrations WHERE filename LIKE 'catalog-transition/%'`
    is 0 while the active catalog came from a reviewed transition, and the broker refuses with the
    error above
  - fix: upgrade, then copy that transition's `catalog-transition/<run>/` rows back from a backup
    taken before the migrating start, unchanged
- **The documentation no longer promises that `UDB_MIGRATE_ENABLED=false` stops a restart from
  migrating.** The broker never read that setting: every start applies safe schema changes, and
  changes that need review still wait for an approved plan. `udb env` and the help said
  otherwise. To start without executing any schema change, set `UDB_STARTUP_DRY_RUN=true`.
- **`udb verify --live` says when no CDC tailer drains the outbox.** With rows waiting and no
  tailer holding the delivery lease, the outbox check names the broker log lines to look for and
  the settings to check. A `UDB_CDC_JOURNAL_ONLY` that never reached the broker process left an
  outbox undrained for a day, with one info line in the log.

## [0.6.11] - 2026-11-08

### Breaking for callers

- None.

### Fixed

- **A database restored from a dump matches its protos.** `udb verify --live` and `udb up`
  compared each CHECK rule's rendered text, and PostgreSQL can render a rule re-created from
  `pg_dump` output differently from the same rule as first written, so every such rule read as
  missing and `udb up` stopped. Both sides are now compared as they render once re-parsing stops
  changing them. The broker's own startup never compared CHECK rules and was not affected.

## [0.6.10] - 2026-11-07

### Breaking for callers

- None.

### Fixed

- **The SDK test fakes hold a JSON column as the broker does.** A string written to one is JSON
  text, and text that is not JSON or the text `null` is refused. A JSON string read back from a
  Go, TypeScript or Python fake with an extra layer of quotes after 0.6.9, and bad text was stored.

## [0.6.9] - 2026-11-06

### Breaking for callers

- **A string field on a JSON column reads and writes the column's JSON text in Go, TypeScript
  and Python, for every kind of value.** A JSON string now reads as `"My"` with its quotes, where
  it read as bare `My`, and a read-modify-write of it works. Writing `"My"` stores the JSON
  string, where the broker refused it, so the extra encoding that got through is no longer
  needed: it would now store a string containing the quotes. A TypeScript `tableOf` row, a Python
  `table_spec_of` row and Go generated entities follow the same rule. Numbers, arrays and objects are unchanged.
  - detect: code: string fields on `is_json`, `is_jsonb` or `JSON` columns that hold a JSON string,
    and any code that adds or removes a layer of encoding around them
  - fix: remove that code. To get the plain text, parse the field as JSON.

### Added

- **A service account can read a tenant's sign-in policy.** `GetTenantAuthPolicy` admits
  `SERVICE_ACCOUNT`, so a gateway's sign-in page can ask which channels are offered before anyone
  has signed in. It still needs `udb:authn:read-auth-policy` and reads only the caller's own
  tenant. A gateway serving several tenants reads another tenant's policy with a token exchanged
  for that tenant, once that tenant's membership approves the scope.
- **`UdbConfig.client_catalog_version` in Python.** TypeScript, Java, C# and PHP could already
  set a catalog pin in their project config.

### Fixed

- **The broker shares one Redis connection per endpoint.** `CacheService`, the token denylist,
  the session store, the data cache and saga compensation opened a new connection per operation.
  Under load each closed one held a local port for about a minute, and every Redis call then
  failed with `Unavailable` for a minute or two while Redis was idle. No setting is needed. A
  connection Redis drops is reopened, and the call in flight may see a retryable refusal.
- **A denylist lookup that fails logs why.** The warning carried no error text.
- **A failed Upsert's error line names the cause,** as its SQLSTATE and constraint. Only the SQL
  was logged. The database's own message is left out, because it can quote row values.
- **A guarded write on a JSON string column matches.** An `expected` value holding the column's
  JSON text never matched a stored JSON string.
- **Go sends each metadata header once.** `DataContext` followed by `Data.Select` sent every
  header twice, and the first copy won, so a catalog pin, purpose or correlation id set with
  `WithMetadata` on that context was dropped.
- **Live proof that SDKs send no default catalog pin.** Every SDK reads with no pin, and has a
  pin the active catalog cannot serve refused with `FAILED_PRECONDITION`, against a real broker.
- **Live proof of a lossless column widening.** A longer `VARCHAR`, `VARCHAR` to `TEXT`, a larger
  integer, `REAL` to `DOUBLE PRECISION` and a larger `NUMERIC` are applied to a real table, and
  every stored value is kept.

## [0.6.8] - 2026-11-06

### Breaking for callers

- **A column changing how the database fills it no longer stops startup; it asks for review.**
  `UDB_ACK_MANUAL_BACKEND_RECONCILIATION` no longer applies to these changes. A column becoming
  generated has its stored values replaced by the expression.
  - detect: run: `udb plan --prior <manifest>` after proto changes to generation, primary keys or partitioning
  - fix: approve the plan, or revert the proto change.
- **Neo4j reports a constraint it could not create.** Any error used to downgrade to a
  non-unique index and report success, including duplicate data.
  - detect: run: startup logs on a Neo4j store holding duplicate ids
  - fix: remove the duplicates.
- **A UDB proto option with a key it does not have is refused when the proto is parsed.** A
  typo such as `not_nul: true` was ignored, and the column was built without it. Free-form
  `data_store` options and options a project declares itself are not checked.
- **`pii_kind`, `is_pii` and `mask_in_logs` on a column block now protect the column,** as a
  project's own column option can declare them. They were ignored, so the column read in clear.
  - detect: run: `udb check` on your protos
  - fix: correct the key; the message lists the keys the option accepts.
- **`(column_security)` now takes effect, so columns declared with it change behaviour.** Every
  field of it was ignored: `is_pii` did not mask, and `is_encrypted` stored clear text.
  `secret_classification` of `PII`, `IDENTITY`, `BIOMETRIC`, `CREDENTIAL`, `TOKEN`, `KEY` or
  `PRIVATE_KEY` now masks a column on its own, unless `output_view` is `OUTPUT_VIEW_PUBLIC`.
  - detect: code: `column_security` and `secret_classification` in your protos
  - fix: read those columns with `udb:pii:read`. Rows already in a column newly marked
    `is_encrypted` stay in clear until rewritten through the broker, and a lookup by value does
    not find them until then.
- **A range `Delete` emits one change event and one projection task per removed row,** each
  carrying the row's primary key and scope. It used to emit one, carrying the filter, so the
  projected copies stayed behind.
  - detect: code: consumers counting events per `Delete`, or reading filter fields from one
  - fix: expect one event per row, and read the key columns.
- **`Tx` in Go and TypeScript is bounded by the client's call deadline** when the context or
  call sets none. It could wait forever.
  - detect: code: long transactions on a client with `Deadline` set
  - fix: pass a longer deadline for that transaction.
- **A written or filtered value is stored exactly or refused, on every verb.** `Upsert`,
  `Insert`, `Update`, `BeginTx` and every filter now share one rule, and these return
  `INVALID_ARGUMENT` instead of being changed:
  - a fraction for an integer column (Upsert rounded it);
  - a double at or above 2^53 for an integer column, because 2^53 + 1 rounds to 2^53. Send
    the integer literal in `record_json`, or a decimal string;
  - anything but true or false for a boolean column (Update stored `false`, and a filter
    matched false rows);
  - `""` for a date, time, timestamp, UUID, network, geography or numeric column (it became
    NULL, or `= NULL` in a filter). Send null to clear;
  - the redaction placeholder `***MASKED***` for a PII, masked or encrypted column.
  - detect: code: writes that send `""`, a stringified boolean or a large number as a double
  - fix: send the real value, or null.
- **`Update` refuses a column marked `exclude_from_update` or generated.** It used to write
  it, or fail with INTERNAL.
  - detect: code: `Update` changes naming such a column
  - fix: remove the column from the change.
- **Filters refuse what they used to ignore or never match.** An operator outside a column,
  such as a top-level `$not`, returned every row. `$eq`, `$ne`, `$gt`, `$gte`, `$lt` and
  `$lte` with null matched nothing.
  - detect: code: filters of those shapes
  - fix: put the operator inside its column, and use `$is_null` or `$not_null`.
- **A paged read cannot sort by an encrypted column, or by a masked one without
  `udb:pii:read`.** The cursor was built from the value the client received, so pages
  repeated or skipped rows.
  - detect: code: `sort` on such a column with `limit` or `page_token`
  - fix: sort by another column.
- **A join read refuses `sort`, `page_token`, `include_total` and encrypted fields,** which it
  used to ignore or return as ciphertext, and it sets `has_more`.
  - detect: code: `Select` with a comma-joined `message_type`
  - fix: read one table for those features.
- **SDK guarded and transactional writes are stricter.**
  - `Tx` `patch`, `update_if` and `delete` fail with not-found when no row matches, and
    `update_if` with an empty `expected` is refused rather than writing unconditionally.
  - Go `Entity.Upsert` returns `ErrNotFound`, and a TypeScript and Go `Entity.Select` that
    hit its page limit reports it (`ErrMoreRows` in Go, a thrown error in TypeScript).
  - A full-row write from a message leaves out an unset PII or encrypted column, because a
    default read does not return it. Clear one with `patch` and null.
  - detect: code: `Tx`, `UpdateIf(`, `Entity.Select(`, `Entity.Upsert(`
  - fix: handle not-found, pass `expected`, and walk pages with `SelectPage`.
- **Change events for `Update` carry the row, one event per changed row.** A range update
  used to emit one event with a random partition key.
  - detect: code: consumers counting events per `Update`
  - fix: expect one event per row, and read the `row` field.
- **LiveQuery reports a row leaving a filter as a `DELETE`, forwards every delete, and
  `row_count` counts all matches.** Above `rows_json`'s length, the snapshot was cut.
  - detect: code: LiveQuery consumers using `row_count` as the page length
  - fix: use the length of `rows_json`, and ignore a delete for an id you do not hold.
- **`udb up` and `udb policy apply` no longer remove policy rules unless asked.** A stale
  policy file used to soft-delete every rule it left out and exit 0, which removes access
  for every service. They now stop with nothing changed.
  - detect: code: `udb up` or `udb policy apply` in a script that relies on removal
  - fix: add `--allow-policy-removal` where removing rules is intended.
- **Startup refuses a declared schema change UDB cannot apply, instead of recording it.**
  This covers partition settings and retention, a primary key, a column's identity,
  generated or serial behavior, an index UDB derives from a column, a renamed column that
  also changes, a removed or unrunnable `sql_artifact`, and a column change on a
  ClickHouse, MySQL, SQLite, SQL Server or Cassandra store's table.
  - detect: code: `udb drift --prior <manifest>` lists `ManualChange` and partition operations
  - fix: apply the change by hand, then set `UDB_ACK_MANUAL_BACKEND_RECONCILIATION=true`
    for that start, or revert the proto.
- **A foreign key a migration cannot create fails it.** A delta used to log a notice and
  report success.
  - detect: sql: a foreign key to a partitioned table that leaves out the partition key
  - fix: reference the partition key from the child table.
- **New ClickHouse, MongoDB and Neo4j stores are created as declared.** ClickHouse used
  `MergeTree` with `_id, _data`, MongoDB no indexes, and Neo4j the `id` property, whatever
  the store declared. Existing resources are not altered.
  - detect: code: a store with `udb.ch_engine`, `udb.mongo_ttl_seconds` or `udb.neo4j_id_field`
  - fix: recreate the resource if it should have the declared shape.
- **An explicit RLS policy now retires the default `tenant_isolation` policy.** Both were
  permissive, so the default kept granting what the explicit policy restricted.
  - detect: sql: `SELECT * FROM pg_policies WHERE policyname = 'tenant_isolation'`
  - fix: check the explicit policies allow what callers need.
- **`udb verify --live` and `udb up` now fail on a table missing a declared `CHECK`.** A rule
  an earlier release skipped shows up here.
  - detect: code: run `udb verify --live`, finding `check_mismatch`
  - fix: run the statement the finding prints, or change the proto.
- **Generated migration files show as stale once,** because a column no longer writes its
  `CHECK` inline.
  - detect: code: `udb sync-migrations`
  - fix: run `udb sync-migrations` and commit.
- **A migration now applies `CHECK` changes it used to skip.** A rule changed or removed
  in the protos since the table was created takes effect, and a new rule that existing
  rows break fails the migration with the old rule still in place.
  - detect: code: `udb drift --prior <manifest>` lists `AddCheck` and `DropCheck`
  - fix: correct the rows, or adjust the rule, before migrating.
- **A string written to a JSON or JSONB column now means JSON text on every verb.**
  Upsert and Insert already parsed it; Update stored it as a JSON string, so the same
  value could produce different data. Update now parses it too, and all three refuse
  the text `null`, which Upsert and Insert stored as a JSON null document that
  `IS NULL` does not see. Refusals are `UDB_TYPE_MISMATCH` and name the column.
  - **Detect:** an Update to a JSON column that sends plain text now fails. Rows it
    wrote earlier hold `jsonb_typeof(col) = 'string'`; rows from the text `null` on
    Upsert or Insert hold `jsonb_typeof(col) = 'null'`.
  - **Fix:** send a JSON document, or null to clear the column. To store text,
    JSON-encode it, so `"\"note\""` stores the JSON string `note`.
- **Update no longer changes a soft-deleted row.** Select and Delete already treated a
  deleted row as absent, while Update and Increment rewrote it and reported success.
  They now affect no rows, so a typed `patch` or `increment` raises not-found.
  - **Detect:** an Update that relied on reaching a deleted row now reports zero
    affected rows, or not-found with `require_affected`.
  - **Fix:** to restore a row, write its soft-delete column in the Update, for example
    `{"deleted_at": null}`, or Upsert it.
- **The default data-plane rate limit is 10,000 requests a minute, up from 1,000.** The
  budget is still per tenant, per operation. A deployment that relied on the old default
  as a ceiling must set `UDB_RATE_LIMIT_MAX_PER_WINDOW=1000`.

### Added

- **Audited cross-tenant reads.** A credential with platform authority and the
  `udb:cross_tenant:read` scope can `Select` one named tenant with `x-udb-cross-tenant-target`
  and `x-udb-cross-tenant-reason`, through `WithCrossTenantRead` in Go, `crossTenantRead` in
  TypeScript and `Metadata.cross_tenant_read` in Python. The record commits to
  `udb_system.auth_audit_log` before any row is read, and refused attempts are recorded too.
- **`VaultService.LeaseOAuthToken`.** Store an OAuth credential as a secret, and the broker
  returns a usable access token, refreshes it when it is about to expire, and keeps a rotated
  refresh token. One caller refreshes at a time across replicas. The token URL must be public
  https.
- **MLS in the browser.** The npm package ships `mls-wasm-web/` and `@udb_plus/sdk/mls-web`: load
  the module, and keep a device's keys in IndexedDB, sealed under a key script cannot read out.
  The application carries the ciphertext.
- **Schema changes UDB used to refuse are applied, after review.** A primary key change, a
  column becoming generated or identity, a derived index, and a table entering, leaving or
  changing partitioning. A rebuild copies the rows and keeps the previous table as
  `<table>__pre_repartition`, and a table other tables reference is refused.
- **A MongoDB collection's declared validator is installed.** It was dropped with a warning.
- **LiveQuery serves application tables** from the project's active catalog. It served native
  entities only, so `liveQuery` in the SDKs failed for every application table.
- **Retry-safe writes in every SDK.** `WithWriteKey` on Go `Table`, `idempotencyKey` on
  TypeScript `Table`, and `TxWithKey` / `replayKey` / `replay_key` for transactions, which
  also give events a stable id.
- **`udb plan sign` and `udb plan seal`** produce the signed plan `serve` requires when an
  approval signing key is configured. Keys come from the environment, never a flag.
- **Rate-limit denials are visible on the broker.** `udb_rate_limit_denied_total` counts
  them by operation, and the first denial per bucket per window logs a warning naming
  `UDB_RATE_LIMIT_MAX_PER_WINDOW`. The deployment guide now covers sizing that budget.

### Fixed

- **A null element in an array column is stored as NULL on every verb.** Update wrote `""` or
  `false`, and only NUMERIC arrays kept it on Upsert. A null in an `$in` list is refused, since
  it can match nothing: use `$is_null`.
- **Enum values keep their declared order in new types.** They were sorted, which changed how
  PostgreSQL sorts them. A value failing SQL safety validation now stops the migration, instead of
  leaving the type without it.
- **Without pg_partman a partitioned table gets its coming periods and a warning.** It got one
  period, and writes failed when that ran out.
- **Dropping a Neo4j store removes constraints on a custom property.**
- **SDKs read a masked column as unset.** A masked `INT` or `DATE` failed the whole row, and a
  masked string was kept as data. A full-row write leaves an unset masked column alone, as it
  does a PII one. Text in a column nothing masks stays a value, even `***MASKED***`.
- **A `data_store`'s `options` map is kept.** Its entries were dropped.
- **`db_column_security` `tenant_field` and `project_field` name the scope columns.** They were
  ignored.
- **A broker reply with rows but no `records_json` is an error in Go and TypeScript,** as in
  Python. It read as an empty result. TypeScript also refuses a row that is not an object.
- **Generated Go mappers read `NaN`, `Infinity` and numbers sent as text.**
- **`updateWithRetry` with `attempts` of 0 or less uses the default in TypeScript `Entity`,** as
  in Go and Python. It gave up without trying.
- **LiveQuery reports a cut snapshot of a native entity** through `row_count`.
- **Every column type reads and writes.** `TIME`, `TIMETZ`, `INTERVAL`, `MONEY`, `BIT`,
  `XML` and `TSVECTOR` read as hex of their wire form and now read as PostgreSQL's text.
  Writes of `TIME`, `TIMETZ`, `INTERVAL`, custom enums and `BYTEA` work on every verb, as do
  `TIMESTAMPTZ(3)` and `JSON` on Upsert. `INET[]`, `JSONB[]`, `INTERVAL[]` and `BYTEA[]` no
  longer fail the whole read. `REAL 0.1` reads as `0.1`, NaN and infinity no longer read as
  null, and IPv6 reads compressed.
- **`BeginTx` writes match unary writes.** It wrote no blind index, so a row could not be
  found by its encrypted value, stored JSON text as a JSON string, bound a delete's values
  to the wrong columns when a field name differed from its column, and refused a delete by
  encrypted value.
- **A blind index follows its column.** Clearing an encrypted column left the old token
  matching, and a tenant named by column flag or convention gave every tenant one token.
- **A non-string tenant value cannot write into another tenant.**
- **`Increment` on a NULL counter counts from zero,** and a non-finite delta is refused. It
  reported success and left NULL, or wrote NULL.
- **A stale `expected_revision` no longer passes after a range update or an upsert on another
  key.** Those did not move the row's revision, which allowed a lost update.
- **Database refusals name themselves.** A CHECK, foreign key, length or range violation, a
  deadlock and a statement timeout were INTERNAL, sometimes with driver text.
- **A replayed `BulkCas` returns its per-item results.**
- **Cached reads belong to one reader.** The key now covers the target instance, the user and
  the consistency level, and a write under `Note` invalidates a read cached under `pkg.Note`.
- **`routing_policy: primary` reads the primary,** a `max_replica_lag_ms` limit applies to
  every replica read, and a named instance is not served by a shared replica.
- **A page token continues the walk without a limit.** It used to return page one forever.
- **A join masks a PII field however it is spelled.** A bare `email` came back in clear text.
- **`$has_key` works,** and an unprefixed `is_null` no longer breaks `include_total`.
- **`SelectV2` reports the real total.**
- **SDKs.** Go and Python keep integers beyond 2^53 exact in patches and filters.
  `UpdateWithRetry` no longer reports a false conflict on NULL, `""`, REAL or unread columns.
  A broken stream after a commit acknowledgement is no longer reported as a failed
  transaction. Go, TypeScript and Python read `Timestamp` fields from `TIMESTAMP` and `DATE`
  columns and write them to `DATE` columns.
- **Generated Go compiles when protos in one folder give one import path different
  aliases.** A path now gets one alias, and an alias one path.
- **`udb auth grant create` says when the account already holds a grant,** and names
  `udb auth grant replace`.
- **More schema changes reach the database or stop the migration:** an index's operator
  class and parameters, a change inside a string literal in a rule or predicate, a rule
  moved to another name, an extension version (now `ALTER EXTENSION`, where it could be
  dropped), `force_rls` in both directions, and a change reverted and then re-applied,
  which was skipped by its old ledger row.
- **A ClickHouse store drop can no longer render as `DROP TABLE` on PostgreSQL.**
- A value refused by its column type no longer reports `invalid identifier format`. The
  message names the type, and never the value.
- **Generated TypeScript and Python row mappers match Go on empty JSON text.** For a
  nullable JSON text column with no field presence, `XToUDBRecord` leaves out `""`, so
  Insert and Upsert keep the column's value instead of being refused. A `patch` names its
  columns on purpose: it still sends `""`, and the broker refuses it.
- **A changed `CHECK` takes effect.** It kept its name, so the migration skipped it as a
  duplicate and reported success, and the old rule stayed. It now replaces the rule in
  one statement, including the copy Postgres named itself, so rows that break the new
  rule fail the migration with the old rule still in place.
- **A `CHECK` removed from the protos is dropped.** Before, the database kept enforcing it.
- **A changed trigger or materialized view survives its migration.** The drop ran after
  the create of the same name and removed the new object.
- **Reviewed transitions apply `CHECK` changes and new tables with `CHECK` rules,
  foreign keys and enum columns,** and a rule held under two names counts once when the
  table is verified.
- **A table added to an existing catalog gets its foreign keys on every path.** A reviewed
  transition had no operation for them.
- **`udb verify --live` and `udb up` compare `CHECK` rules with the protos.** A database
  still holding an old rule passed before. A missing rule fails and prints the statement
  that applies it; an undeclared one is reported and does not fail.
- **A column `CHECK` has one name.** A new table held the rule twice, once under a name
  Postgres chose, which no migration tracked.
- **`udb verify --live` runs.** It failed with `cannot read --live`, because the flag was
  read as the proto folder. `--all`, `--allow-transfer`, `--consumer`, `--decode`,
  `--embedded` and `--platform-admin` had the same fault, and 21 flags that take a value
  handed that value to the proto folder.
- **`udb plan --emit-approval-plan` no longer says `serve` accepts the file as-is when
  `UDB_APPROVAL_SIGNING_KEY` is set.** That mode requires a signed `ApprovedPlan`.

## [0.6.7] - 2026-11-05

### Added

- **Typed code generation for TypeScript and Python, matching Go.**
  `udb sdk generate --project-proto <dir> --lang ts` writes
  `typescript/udb_entities_gen.ts`, and `--lang python` writes
  `python/udb_entities_gen.py`. For each table they provide the row type, `XKey` and
  `XBy<Unique>` key types, the `XColumns` column policy, `XWhere` typed predicates,
  the `XToUDBRecord` and `XFromUDBRow` mappers, `XTable` and `XRepo`, plus an `XFields`
  name map. TypeScript rows use camelCase protobuf JSON names; Python rows are dicts
  keyed by proto field name. In both, a NULL column is absent from the row.
- **`--entities-only`** writes only the generated entities file, for Go, TypeScript
  and Python. `udb sdk diff --against` now checks all three, by file extension.
  `--lang ts` and the other aliases in the help now work with `sdk generate`.
- **The Go table surface in TypeScript and Python.** `get`, `select` (sort, total,
  fields, paging), `selectAll`, `count`, `upsert`, `insert`, `patch`, `updateIf`,
  `updateWithRetry`, `increment`, `delete` and `keyOf`, with not-found and conflict
  errors: `UdbNotFoundError` and `UdbConflictError` in TypeScript, `UdbNotFound` and
  `UdbConflict` in Python. Python also has `AsyncTable` and `AsyncRepo`.
- **Other Go capabilities in TypeScript and Python.**
  - Automatic read-your-writes on entity handles and tables.
  - Transactions with `insert` and contract-driven `emit`.
  - A durable consumer with retries, dead-lettering and batched acknowledgements.
  - `inspect`, `missingScope` and `isCasConflict` error helpers.
  - The proto record codec: `encodeRecord`, `decodeRecord`, `encodeEvent`.
  - Test support with a fake, an embedded broker, fault injection and the shared
    table contract: `@udb_plus/sdk/udbtest` and `udb_client.udbtest`.
  - Enterprise sessions with tenant validation, tenant session pools and `TenantState`.
  - `connectFromEnv`, `verify` and `ready`; `asUser` and `validateSession`.
  - `liveQuery`, graph and vector builders, a flags facade, schema reflection, and
    `principal` and `bearerExpiresAt`.
  - gRPC server interceptors.
  Python names are the snake_case forms.
- **Python only:** the data plane now retries per `UdbConfig.retry` and raises errors
  carrying the broker's `ErrorDetail`. `UdbProject` gains `entity`, `table`,
  `generated`, `admin.apply_current` and `delete_file_mode`, and `UdbAsyncClient`
  gains `entity`. Entity handles gain `select_page`, `update` and `increment`.
- **`udb auth service-account create` and `activate`.** The password comes from
  `--password-env` or `--password-file`, never a plain flag.

### Fixed

- **An explicit null on a JSON or JSONB column writes SQL NULL** on every write path,
  and is accepted on an array column through compiled statements. It used to store
  the JSON document `null` on `Update`, soft-delete `Upsert` and `BeginTx`.
- **`Upsert` no longer fails with `invalid input syntax for type json`, `Token ""`**
  when one column set is written with different null or value shapes. Each bind shape
  now has its own statement text, so a stale prepared statement cannot send a value
  with the wrong parameter type. The same fix stops a `DOUBLE PRECISION` column storing
  a wrong number when integers and floats are mixed.
- **A consumer table no longer inherits a native table's projections by short name.**
  This cures `read fence did not clear: projection_missing` on tables named like a
  native entity, such as `Session` or `User`.
- **`udb identity apply`, `udb up` with `service_accounts`, and every other CLI gRPC
  call send a correlation id,** and identity errors print the broker's reason.
- **Generated Go `*ToUDBRecord` writes message-valued JSONB through
  `udbclient.EncodeField`,** so it matches the typed table and `EncodeRecord`.
- **`udb auth bootstrap user` takes effect at once.** It appends an authorization
  revision, and the first sign-in after it reloads the policy snapshot, which cures
  `scope udb:write is required` right after a bootstrap.
- **`-- UDB:source_proto=` in migration files always uses forward slashes.**
- **A lossless column widening is no longer destructive.** A longer `VARCHAR`,
  `VARCHAR` to `TEXT`, a larger integer, `REAL` to `DOUBLE PRECISION` and a larger
  `NUMERIC` are `SafeAuto`, and can use `catalog stage` and reviewed transitions.

### Breaking for callers

- **`Update` with null on a `NOT NULL` JSONB column now fails** instead of storing the
  JSON document `null`. Rows already holding it are not rewritten.
  - detect: sql: `SELECT count(*) FROM <table> WHERE jsonb_typeof(<column>) = 'null'`
  - fix: send a value, or make the column nullable.
- **A float may be wrong if `Upsert` mixed integer and float values on a
  `DOUBLE PRECISION` column before this release.**
  - detect: sql: audit `DOUBLE PRECISION` columns written through `Upsert` with mixed values
  - fix: rewrite the affected values from their source.
- **Regenerated Go helpers write message JSONB with proto names, numeric enums and
  emitted defaults.** Reads accept both shapes and stored rows are not rewritten, so a
  compare-and-swap expectation built from a regenerated helper will not match an
  old-shape row.
  - detect: code: `ToUDBRecord`
  - fix: rewrite the row first, or build that expectation in the old shape.
- **`udb lint` and broker startup refuse more catalogs.** A bare reserved word in a
  `CHECK` and a default the column type cannot hold now fail, and two messages sharing
  a table name fail `udb lint`.
  - detect: code: `check_unquoted_reserved_word`, `default_value_invalid_for_type`, `duplicate_table_name`
  - fix: quote the identifier (`"to"`), use `'{}'` for an array default, and give each
    message its own table.
- **TypeScript, Python, Java, C# and PHP no longer send a default catalog version.**
  Code that set `1.0.0` itself must drop it.
  - detect: env: `UDB_CLIENT_CATALOG_VERSION`
  - fix: remove the setting and any `sharedMeta` workaround.
- **Migration files generated on Windows show as stale once.**
  - detect: file: a `-- UDB:source_proto=` header containing a backslash
  - fix: run `udb sync-migrations` and commit.
- **The `allow_drop` hint on `NotificationTemplate` is removed.** Upgrade from 0.6.5 or
  earlier through 0.6.6 first, because the `locale` index change needs that hint.
  - detect: sql: `SELECT indexdef FROM pg_indexes WHERE schemaname = 'udb_notification' AND indexdef LIKE '%UNIQUE%' AND indexdef NOT LIKE '%locale%'`
  - fix: start 0.6.6 once before starting 0.6.7.
- **TypeScript `Table.upsert` writes the whole row, and `tx` with no writes opens no
  stream.**
  - detect: code: `Table.upsert`
  - fix: use `patch` to change some columns.
- **TypeScript `UdbProject.connect` refuses an API key together with a bearer token,**
  as Go does.
  - detect: code: `UdbProject.connect`
  - fix: pass one credential.
- **Python entity `upsert` returns `UpsertResult`, and Python writes through typed
  tables no longer send `conflict_fields`.** `UpsertResult` delegates to the response,
  so existing attribute reads keep working.
  - detect: code: `isinstance(result, MutationResponse)`
  - fix: read attributes from the result.
- **Generated entity descriptors gain two columns, so `sdk manifest` output and the
  generated file hash change.**
  - detect: code: `udb sdk diff`
  - fix: regenerate and commit.

## [0.6.6] - 2026-10-30

### Added

- **Per-tenant sign-in policy.** `PutTenantAuthPolicy` / `GetTenantAuthPolicy`
  (scopes `udb:authn:manage-auth-policy` / `udb:authn:read-auth-policy`, new
  table `udb_authn.tenant_auth_policies`) set whether new accounts need a
  password, which channels can carry a sign-in code (`SMS`, `EMAIL`), the https
  page magic links and invitation links open, and step-up rules. With
  `password_required=false`, `CreateUser` accepts an empty password and the
  account signs in by code.
- **Passwordless sign-in.** `SendLoginOtp{tenant_hint, channel, address,
  magic_link}` sends a one-time code by SMS or email, or a magic link
  (`<magic_link_base_url>?otp_id=…&code=…`) by email; `LoginWithOtp{otp_id,
  code, …}` returns the same access token, rotating refresh token, session and
  CSRF token as `Login`. Both are public and rate-limited, and `SendLoginOtp`
  answers identically whether or not the address belongs to an account. A code
  works once, and signing in with it verifies that phone or email. Accounts
  with MFA enrolled, and tenants that require MFA, cannot sign in by code
  alone. When `UDB_OTP_DELIVERY_WEBHOOK_URL` is set, magic links reach the
  webhook as a `link` field.
- **Sign in with Google, Microsoft or any OpenID provider.** Configure a tenant
  identity provider (kind OIDC) with its client id, client secret and the new
  `redirect_uris` allowlist. Web apps call `StartOidcLogin` (authorization code
  + PKCE + nonce), send the browser to the returned URL, then call
  `FinishOidcLogin{state, code}`; native apps holding a provider ID token call
  `LoginWithOidcIdToken`. Both return `Login`'s credentials. Unknown users are
  created or linked under the provider's JIT and account-linking policies, and
  now get the provider's `default_roles` and group-mapped roles (add-only; an
  identity-provider mapping never grants `organization_owner` or a platform
  role). SAML sign-in binds mapped roles the same way. Google: issuer
  `https://accounts.google.com`, the Web client id and secret, and the
  console's authorized redirect URIs.
- **Passkeys everywhere.** Passkey sign-in (`FinishWebAuthnAuthentication`)
  now returns a rotating refresh token, session, CSRF token and `user_id` like
  `Login`; `StartWebAuthnAuthentication` with an empty `user_id` starts a
  usernameless sign-in with a discoverable passkey; and a passkey can be the
  second factor for password `Login` (`webauthn_challenge_id` +
  `webauthn_assertion_json`). Passkeys are registered as discoverable keys when
  the tenant WebAuthn policy prefers or requires it.
- **Invitations.** `CreateInvitation{channel SMS|EMAIL|OIDC|PASSKEY, address,
  roles, locale, expires_in_seconds}`, `ListInvitations`, `RevokeInvitation`,
  `ResendInvitation` (scope `udb:authn:manage-invitations`, new table
  `udb_authn.invitations`). The invitee opens the link and proves the channel
  with an SMS/email code, a sign-in at the tenant's identity provider, or a new
  passkey (`GetInvitation`, `StartInvitationAcceptance`, `AcceptInvitation`),
  and gets an active account with that channel verified, the roles bound, its
  language set, and a signed-in session. Platform roles are never granted by
  invitation, only an `organization_owner` or a cross-tenant admin can invite
  another owner, and while governed authz mode is on invitations cannot carry
  roles. Expired, revoked, used and unknown invitations get one identical
  refusal.
- **Step-up for sensitive actions.** `IssueMfaChallenge` takes an `action`;
  `VerifyMfaChallenge` accepts TOTP, recovery codes, email and SMS codes (sent
  to a verified address) and passkeys, and returns a short-lived
  `step_up_token` (acr `aal2`, `amr`, `auth_time`, `step_up_action`). Tenant
  step-up rules (`{action, max_age_seconds, factors}` in the sign-in policy)
  are enforced by resource servers with the new `CheckStepUp{action,
  step_up_token}` (scope `udb:authn:check-step-up`). `ValidateToken` reports
  `acr`, `amr`, `auth_time` and `step_up_action`.
- **Messages in the user's language.** `CreateUser`, `UpdateUser` (with
  `locale` in `update_mask`) and invitations take a BCP 47 `locale` (e.g.
  `bn`), returned on every `User`. Auth codes, magic links and invitations
  render in it, falling back from the exact locale to the language to English.
  English and Bangla templates ship for `authn.otp`, `authn.password_reset`,
  `authn.email_verification`, `authn.magic_link` and `authn.invitation`.

### Changed

- Access tokens from a sign-in carry `amr` and `auth_time`, and a password
  login finished with a second factor is `acr` `aal2` (it was `aal1`).
- WebAuthn challenges are strictly single use, including under concurrent
  Finish calls.

### Fixed

- **Notification templates in several languages coexist.** Template
  uniqueness ignored `locale`, so saving a `bn` template overwrote the `en`
  one. The two unique indexes now include `locale`; this release's migration
  rebuilds them under a one-release `allow_drop` hint on
  `NotificationTemplate`.

### Upgrading

- New tables `udb_authn.tenant_auth_policies`, `udb_authn.oidc_login_states`
  and `udb_authn.invitations`, and new columns on identity providers
  (`redirect_uris_json`), MFA challenges and invitations, are created by the
  normal native migration. Stage and activate the catalogue with the 0.6.6 CLI
  before `bootstrap`, as for 0.6.4.

### Breaking for callers

- **`StartWebAuthnAuthentication` with an empty `user_id` starts a usernameless
  sign-in** instead of failing with `user_id is required`.
  - detect: code: `StartWebAuthnAuthentication`
  - fix: always send the `user_id` for a per-user sign-in, or handle the returned usernameless options.
- **Reusing a consumed WebAuthn challenge fails** with `PERMISSION_DENIED`
  (`invalid_webauthn_ceremony`).
  - detect: code: `FinishWebAuthnAuthentication`
  - fix: start a new ceremony for each attempt.
- **`CreateProvider` / `UpdateProvider` validate `redirect_uris`** (exact https,
  http on a loopback IP, or an app scheme containing a dot).
  - detect: code: `redirect_uris`
  - fix: register the exact redirect URIs your app uses.
- **`IssueMfaChallenge` refuses `AUTH_FACTOR_KIND_PASSWORD`, and email/SMS
  factors need a verified address.**
  - detect: code: `AUTH_FACTOR_KIND_PASSWORD`
  - fix: use TOTP, EMAIL_OTP, SMS_OTP, WEBAUTHN or RECOVERY_CODE; verify the user's email or phone first.
- **A `SendNotification` locale without a template falls back to `en`** instead
  of failing with template-not-found.
  - detect: code: `TEMPLATE_NOT_FOUND`
  - fix: check the rendered locale instead of relying on the refusal.

## [0.6.5] - 2026-10-30

### Added

- **A tenant role can give its people token scopes.** `CreateRole` and
  `UpdateRole` accept `token_scopes` (a list such as
  `["udb:authn:manage-grants"]`), and every returned `Role` shows the stored
  list in `token_scopes_json`. A person bound to the role in the role's
  tenant and project carries those scopes in their access token, next to the
  scopes `organization_owner` and `platform_admin` already give; the role
  confers nothing in any other tenant or project. Service accounts bound to
  the role get none of them: their scopes still come only from their typed
  grant. A role refuses an empty scope, any scope containing `*`, admin,
  owner, superuser, root and platform scopes, and
  `udb:authn:exchange-tenant-token`, with `INVALID_ARGUMENT` on
  `token_scopes`; at most 64 scopes of at most 120 characters. Scopes are
  read when a token is issued or refreshed, so after changing a role's scopes
  its people must log in again or refresh. On `UpdateRole`, a non-empty list
  replaces the stored one; put `token_scopes` in `update_mask` to clear it.
- **`CacheService.Increment`: an atomic counter in one round trip.**
  `Increment{tenant_id, namespace, key, delta, ttl_seconds_if_created, max}`
  returns `{value, created, refused, ttl_remaining_seconds}`
  (`POST /v1/cache/{namespace}/{key}:increment`). It is one Redis script, so
  concurrent callers never lose an update, and a rate limiter needs one call
  per decision instead of lock, get, set and unlock. A missing key starts at 0
  and takes `ttl_seconds_if_created` (0 = the namespace default TTL); an
  existing key keeps its TTL. With `max` > 0, an increment that would pass
  `max` is not applied and `refused` is true; `ttl_remaining_seconds` lets the
  limiter answer with `Retry-After` straight away. `delta` may be negative,
  and 0 reads without writing. A value that is not an integer is refused with
  `FAILED_PRECONDITION` (`cache_value_not_integer`), an int64 overflow with
  `OUT_OF_RANGE` (`cache_counter_overflow`), and the namespace byte budget
  applies as for `Set`. It needs the new scope `udb:cache:increment`
  (`udb:cache:set` does not imply it), is not retried by the SDKs (a retry
  would add `delta` again), and emits no outbox event. Every SDK has it typed.
- **The offline `udb auth bootstrap user` says what it created.** Its JSON
  output adds `created_user` and `created_tenant`, and it warns on stderr when
  `--tenant` or `--username` matched nothing and a new tenant or user was
  created, or notes that an existing user was reused unchanged. A mistyped
  tenant or username no longer goes unnoticed.

### Fixed

- **Durable event consumers receive events on a served broker with
  `UDB_CDC_JOURNAL_ONLY=true`.** The served broker reads its CDC settings
  through an environment overlay that skipped `UDB_CDC_JOURNAL_ONLY` (and
  `UDB_CDC_SOURCE_SENSITIVE_FIELDS`). With Kafka brokers configured but
  journal-only requested, the outbox relay waited for Kafka acknowledgements
  that never came, so no event reached the journal and no consumer saw one.
  Both variables are now honoured, and a test keeps the two configuration
  paths reading the same variables.
- **`UDB_OTP_DELIVERY_WEBHOOK_URL` is used when it is set.** NotificationService
  ships built-in auth-code templates, so with the webhook configured every code
  was still queued as a notification and the webhook was never called; with no
  notification provider those codes failed after the grace window. A
  configured webhook now receives every code (`{channel, address, code,
  otp_type, user_id}`), and NotificationService delivers codes only when no
  webhook is set.
- **A phone-only `CreateUser` is refused when no SMS can be sent.** The check
  passed whenever NotificationService was mounted, even with no SMS provider,
  so an account was created whose code could never arrive. It now requires
  `UDB_OTP_DELIVERY_WEBHOOK_URL` or an `SMS` provider in
  `UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON`.
- **Only an owner or a cross-tenant admin can grant `organization_owner`.**
  The role gives `udb:admin` and `udb:*` in its tenant, yet any caller with
  `udb:authz:assign-role` could assign it (or update or delete an
  `organization_owner` role). `AssignRole`, `UpdateRole` and `DeleteRole` on a
  role whose code is `organization_owner` now need a caller who holds
  `organization_owner` or is a cross-tenant admin (`platform_admin`), else
  `PERMISSION_DENIED` (`organization_owner_authority_required`).

### Upgrading from 0.6.2 or 0.6.3 to 0.6.4 or later

- **Stage and activate the catalogue again after upgrading the CLI.** The
  generated catalogue manifest includes the broker's own native tables, and
  0.6.4 added one (`udb_authn.service_account_tenant_memberships`), so
  `bootstrap` reports unchanged application protos as differing from the
  catalogue activated by the older CLI and refuses. Stage and activate a
  catalogue with the new CLI, then run `bootstrap`.
- **Downgrading needs the backup taken before the upgrade.** A broker older
  than 0.6.4 started against a database 0.6.4 has migrated tries to drop
  `udb_authn.service_account_tenant_memberships`, is blocked, and restarts in
  a loop. To go back, restore the pre-upgrade backup.

### Breaking for callers

- **A configured OTP webhook now receives every auth code.** Deployments that
  set `UDB_OTP_DELIVERY_WEBHOOK_URL` and also relied on NotificationService
  templates or providers for auth codes now get the codes at the webhook
  instead.
  - detect: env: `UDB_OTP_DELIVERY_WEBHOOK_URL`
  - fix: unset `UDB_OTP_DELIVERY_WEBHOOK_URL` to keep auth codes in NotificationService, or make the webhook deliver them.
- **A phone-only `CreateUser` needs a real SMS route.** With NotificationService
  mounted but no SMS provider and no webhook, a phone-only `CreateUser` used
  to succeed (and its code was never sent); it now fails `FAILED_PRECONDITION`
  (`sms_delivery_unavailable`) before anything is written.
  - detect: code: `sms_delivery_unavailable`
  - fix: configure an `SMS` provider in `UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON` or set `UDB_OTP_DELIVERY_WEBHOOK_URL` before creating phone-only users.
- **Granting `organization_owner` needs an owner or a cross-tenant admin.** A
  role administrator without that role now gets `PERMISSION_DENIED`.
  - detect: code: `organization_owner_authority_required`
  - fix: grant the role from an `organization_owner` of that tenant or a `platform_admin` operator.

## [0.6.4] - 2026-10-28

### Added

- **`Authenticate` and `ValidateToken` name the account.** `Principal` gains
  `username` (field 15), and the JWT, session and API-key paths now also fill
  `Principal.attributes` (redacted, scalar values only). Both come from the
  live user row at the moment of the call, never from a token claim, so a
  rename or suspension is never served stale: a human JWT reuses the row the
  token's persisted-state check already reads; a service JWT, a session and an
  API key cost one primary-key read. A credential with no native user row
  (external IdP, OIDC) keeps `username` empty.
- **A service account can check access for a user of its tenant.**
  `CheckAccess` and `BatchCheckPermissions` evaluate the requested `user_id`
  instead of the caller when the caller is a service account whose token
  carries the scope `udb:authz:check-access-for` (granted literally;
  `udb:admin` and `udb:*` do not imply it) and the user is an active person
  of the token's tenant. The decision is evaluated in the token's tenant and
  project, with the user's own role bindings and none of the caller's
  identities, roles or scopes, so a policy with `required_scopes` never allows
  a delegated check. A human or raw API key holding the scope is refused
  (`delegated_check_requires_service_account`); a user id that is unknown, in
  another tenant or not a person gets one identical refusal
  (`delegated_subject_not_in_tenant`). Every delegated decision, allow and
  deny, is written to the access-decision audit with the new
  `AccessDecisionAudit.evaluated_by` (27) and `evaluated_by_service_identity`
  (28), and published as `udb.authz.check.access.delegated.v1`.
  `CheckAccessResponse` gains `evaluated_subject` (6), set on every call to
  the subject actually evaluated. `Authorize` is unchanged.
- **Phone-only accounts.** `CreateUserRequest` gains `phone` (field 13, E.164:
  `+` then 7 to 15 digits). A username plus an email or a phone (or both) is
  now required. With a phone and no email, the account's verification code is
  sent by SMS (`PHONE_VERIFICATION` OTP), and `VerifyOTP` on it activates the
  account and marks the phone verified; an invite
  (`password_setup_required`) sends its password-reset code by SMS, and
  `ResetPassword` with it activates the account and marks the phone verified.
  The phone is written in the same transaction as the user. A phone-only
  `CreateUser` is refused with `FAILED_PRECONDITION`
  (`sms_delivery_unavailable`) before anything is written when SMS cannot be
  delivered: no NotificationService with SMS templates is mounted and
  `UDB_OTP_DELIVERY_WEBHOOK_URL` is not set. Signing in with a phone number is
  not part of this release. With both an email and a phone, the email is
  verified as before and the phone is stored unverified. Every `User` the
  service returns (`GetUser`, `ListUsers`, `CreateUser`, `UpdateUser` and the
  rest) now carries `phone` and `phone_verified_at`; both were always empty
  before.
- **Per-tenant service tokens.** A service account keeps its single grant in
  its home tenant; an administrator of ANOTHER tenant can now approve it to act
  there with `CreateServiceAccountTenantMembership` (new entity
  `ServiceAccountTenantMembership`, table
  `udb_authn.service_account_tenant_memberships`). Only the target tenant's
  administrator can approve, list (`ListServiceAccountTenantMemberships`) or
  revoke (`RevokeServiceAccountTenantMembership`) — the caller's tenant must be
  the target; a home-tenant administrator alone cannot. A membership names the
  target project, approved scopes (validated like grant scopes, never
  `udb:authn:exchange-tenant-token`) and an expiry at most one year away. The
  account then calls `ExchangeServiceTokenForTenant` with its home bearer (scope
  `udb:authn:exchange-tenant-token`, service accounts only) and receives a
  target-tenant access token: subject = the account, tenant/project = the
  target, scopes = the requested subset of the approved ones, service identity
  = the home grant's, new claims `home_tenant_id` and `mbr`
  (`<membership_id>:<revision>`), `jti` prefix `mbx_`, lifetime at most 15
  minutes and never past the membership's expiry, no refresh token or session.
  Every use re-checks the membership (active, same revision), the home grant
  and the account, so revoking the membership, revoking the home grant or
  deactivating the account stops the token at once. No, expired or revoked
  membership gets one `PERMISSION_DENIED` (`service_tenant_membership_required`).
  A client certificate composes with such a token when it is bound to the home
  tenant. Approvals, revocations and exchanges are audited in both tenants
  (`udb.authn.service.membership.changed.v1`,
  `udb.authn.service.token.exchanged.v1`).
- **Guide: [Service accounts acting for users](docs/service-accounts.md).**
  What a service-account token carries, `CheckAccess` for one of your users,
  acting in another tenant, phone-only users, and what `AcquireLock`'s
  `ALREADY_EXISTS` (`lock_already_held`) means: the lock is busy, back off and
  retry. The UDB agent skill bundles it.
- Every SDK (Go, Python, TypeScript, PHP, Rust, C#, Java) runs a live
  service-account conformance test in CI on every push to main (job
  `SDK service accounts (live)`): `Principal.username` for a person and a
  service account, the service bearer's bound roles without the admin-class
  ones, a delegated `CheckAccess` (`evaluated_subject`), a tenant token
  exchange that works in the target tenant and is refused where no membership
  exists, and a phone-only user activated by its phone code. The SDK
  benchmarks measure the four tenant-membership RPCs, the token exchange under
  a service account's home bearer.

### Changed

- **Service-account bearers carry the account's bound roles.** Password login,
  API-key exchange (`Authenticate` with `api_key`) and refresh used to mint
  service-account tokens with no roles at all; they now carry the roles bound
  to the account in its grant's tenant and project, so `ValidateToken.roles`
  and `Principal.roles` show them. A role a workload credential may never hold
  is withheld: platform roles, every role that projects scopes into a token
  (`organization_owner`, `platform_admin`), `break_glass_admin`, and any code
  with a wildcard, `admin`, `owner`, `superuser` or `root` segment. A withheld
  role does not fail the login; it is logged on target `udb.audit.authn` and
  published as `udb.authn.service.role.withheld.v1`. The scopes still come only
  from the typed grant, and authorization decisions still read roles from the
  authz snapshot, so access is unchanged.

### Fixed

- **`Authenticate` says when the tenant came from the hint.** A bearer without
  a `tenant_id` (or `project_id`) claim falls back to `tenant_hint`
  (`project_hint`); the response now carries a warning in
  `AuthnResponse.warnings` naming that fallback, and the tenant fallback is
  logged on `udb.audit.authn`, so a caller no longer mistakes an unverified
  hint for a tenant the token proves.
- **`RestoreTenant` restores a tenant that approved another tenant's service
  account.** A membership row points at a user that lives in the account's
  home tenant, which a tenant export never contains, so a cross-tenant restore
  refused it (`no exact parent remap`). The restore now keeps that user id when
  the account still exists in the row's recorded home tenant (and that home is
  not the tenant being restored into); anything else is still refused.

### Breaking for callers

- **Service-account tokens now list roles.** Code that treated an empty
  `roles` list as "this is a service account", or that branches on the roles
  of a service-account principal, sees the account's bound roles now.
  - detect: code: `ValidateTokenResponse.roles`
  - detect: code: `Principal.roles`
  - detect: code: `.roles.is_empty()`
  - fix: tell service accounts apart by `account_kind == ACCOUNT_KIND_SERVICE_ACCOUNT` (or a non-empty `service_identity`), not by empty roles; unbind any role a service account should not present.
- **`CreateUser` validation text changed.** A request without an email used to
  fail with `username and email are required`; an email is now optional when a
  phone is given. A request missing both now fails with `one of email or phone
  is required` (or `username and one of email or phone are required` when the
  username is missing too), with field violations on `email` and `phone`
  (`must include an email address or a phone number`).
  - detect: code: `username and email are required`
  - detect: code: `must be a non-empty email address`
  - fix: match the field violations (`field == "email"` / `field == "phone"`) instead of the message text.
- **`SecurityClaims` (Rust crate) has two new public fields,
  `home_tenant_id` and `mbr`.** A struct literal without `..` no longer
  compiles.
  - detect: code: `SecurityClaims {`
  - fix: add `home_tenant_id: None, mbr: None` or end the literal with `..Default::default()`.

## [0.6.3] - 2026-10-27

### Fixed

- **The TypeScript and Python SDKs keep the rotated refresh token.** The broker
  rotates the refresh token on every `RefreshToken` call and each one is
  single-use, but `UdbProject.refreshIfNeeded` (TypeScript) and
  `TokenSession.refresh_if_needed` (Python) stored the token they had presented
  instead of the one in the reply. The first refresh worked and the second was
  refused with `UNAUTHENTICATED: invalid credential`, so a long-running service
  lost its session about two access-token lifetimes after login (about 30
  minutes with the default 15-minute access token), and its background
  refresher then cleared the bearer. Both now store `refresh_token` from the
  reply, and keep the stored one only when the reply has none (a legacy
  session-id refresh). The Go and Rust SDKs already did this; the C#, PHP and
  Java SDKs return the reply to the caller and keep no token.
  - Every SDK (Go, Python, TypeScript, PHP, Rust, C#, Java) now runs a live
    refresh-token rotation conformance test in CI on every push to main (job
    `SDK refresh-token rotation (live)`): log in, refresh three times through
    the SDK's own refresh path (or, for the SDKs without a token store, by
    presenting each reply's refresh token to the next call), make an
    authenticated call after every refresh, and prove the first, spent refresh
    token is refused with `UNAUTHENTICATED`. Go and Rust also gained unit tests
    against a single-use refresh-token issuer.

### Breaking for callers

- None.

## [0.6.2] - 2026-10-21

### Added

- **CDC streams read only the topics they subscribe to.** Each `PublishCDC`
  journal poll now filters by the topic pattern in SQL and stops at the
  committed journal head. A pattern without wildcards is an exact match; a
  pattern with a literal prefix (`virtued.*`, `udb.*.recorded.v1`) is a
  byte-order range over that prefix, narrowed with `LIKE` when it has more
  wildcards than one trailing `*`; a pattern that starts with a wildcard is
  still filtered in memory. Startup creates two journal indexes:
  `(topic COLLATE "C", journal_position)` and `(published_at)`.
- **Progress markers.** With `CDCSubscriptionRequest.progress_markers = true`
  (field 5, off by default) a stream also sends markers saying how far it has
  read the journal. One follows the end of replay; later ones follow polls that
  passed events the stream did not deliver, at most every 5 seconds or every
  1,000 journal positions. A marker is a `CDCEnvelope` with
  `progress_only = true` (field 6) and `journal_position` (field 7, now also set
  on every event) equal to the position read through; `topic` is the reserved
  `udb.cdc.progress.v1`; `partition_key` is empty; `payload_json` is
  `{"kind":"progress","journal_position":"<position>","caught_up":true}`; and
  `event_id` is a progress token, a version-8 UUID whose bytes 0-5 are `udbpro`,
  byte 6 is `0x80`, byte 7 is `0x00` and bytes 8-15 hold the position
  big-endian under the variant bits `10`. A marker never carries another
  event's id. `AckCdcEvents` accepts the token and moves the named cursor to the
  marker's position; `NackCdcEvents` refuses it (`INVALID_ARGUMENT`); and
  `since_event_id` accepts it even after retention removed the rows around it.
  The Go and TypeScript durable consumers and the Python and PHP event
  subscriptions request markers and never pass them to your code; the
  consumers acknowledge a marker only after every earlier event.
- **Choose where a new durable consumer starts.**
  `CDCSubscriptionRequest.start` (field 6, enum `CdcConsumerStart`) takes
  `CDC_CONSUMER_START_LATEST` (the default) or `CDC_CONSUMER_START_EARLIEST`.
  It applies only to a name's first subscription. Go:
  `ConsumeOptions{FromEarliest: true}`; TypeScript:
  `consume(…, { fromEarliest: true })`.
- **Journal retention settings.** `UDB_CDC_JOURNAL_RETENTION` (default `7d`)
  prunes published and acknowledged journal rows older than it.
  `UDB_CDC_JOURNAL_RETENTION_OVERRIDES` (default `udb.lock.*=1h`) sets shorter
  retention for topic patterns as comma-separated `pattern=duration` pairs; a
  set value replaces the default list and an empty value turns overrides off.
  An override deletes a row only at or below the position of every named
  consumer that could read it and acknowledged within the global retention.
  Dead-lettered rows, the newest row of each topic and the journal head are
  never deleted. Retention runs in batches of 5,000 rows, at most 20 per pass.
- **Journal reader positions for the broker's own workers.** The webhook
  dispatcher and the cache invalidator keep their position in
  `udb_system.udb_journal_reader_cursors` (`webhook.dispatch`,
  `cache.invalidate`) and read at most 5,000 journal positions per tick.
- **Go durable consumers can acknowledge in batches.** `udbclient.ConsumeOptions`
  gains `AckBatchSize`, `AckInterval` and `AckTimeout`, so a high-throughput
  consumer settles a run of successful events as one watermark instead of one
  `AckCdcEvents` call per event. `AckInterval` flushes a partial batch on an idle
  stream and `AckTimeout` bounds each settlement, including a shutdown flush.
  A redelivery of an event whose handler already completed is acknowledged again
  without re-running the handler, so a cursor the broker never saw confirmed
  still advances. `AckBatchSize` defaults to 1, which keeps the per-event
  contract: an event is acknowledged before the next one is read, and a failed
  acknowledgement stops the stream before later events can advance the cursor.
  Raising it trades that guarantee for throughput; handlers must be idempotent,
  which at-least-once delivery already requires.

### Fixed

- **A consumer of a quiet topic scanned the whole journal.** Every poll read
  the next 1,000 journal rows of every topic and filtered them in memory, so a
  stream on a topic with few events paged through all other traffic on every
  reconnect, and a page full of other topics counted as "not caught up". The
  poll now reads only the pattern's topics, up to the committed head, and
  counts rows the pattern selected.
- **A quiet consumer's stored position never moved.** A named consumer could
  only acknowledge its own events, so on a quiet topic its cursor stayed far
  behind the head and every restart rescanned everything since its last event.
  Progress markers let it acknowledge the position it has read through.
- **A new consumer name replayed the entire retained journal.** A new name
  started before the first retained event, so adding a consumer to a busy
  deployment delivered days of history before any new event. It now starts at
  the head unless the first subscription asks for `CDC_CONSUMER_START_EARLIEST`.
- **The journal grew without bound.** Retention removed only rows in state
  `acked`, after the idempotency TTL; a row left in state `published` was never
  pruned, and high-volume `udb.lock.*` events, which nothing in the broker
  replays, stayed for the full TTL. Retention now covers published rows, has
  its own setting and per-topic overrides, and deletes in bounded batches.
- **The webhook dispatcher joined the whole journal on every tick**, even with
  no active endpoint. With no endpoint it no longer reads the journal; with
  endpoints it reads one window after its stored position.
- **Two more full journal scans.** The consumer lag in `GetCdcStatus` and
  `udb verify --live` ran an unanchored regex over the journal once per named
  consumer; it now uses the topic index and reads the newest in-scope row. The
  cache invalidator re-read the whole retained journal every tick; it now reads
  one window after its stored position.

- **The embedding work emitter and the search freshness and reindex workers
  scanned the whole journal on every tick.** Each joined every retained
  journal row to its registrations and checked each one against the outbox and
  the journal for a completion marker. Each now keeps its position in
  `udb_system.udb_journal_reader_cursors` (`embedding.work`,
  `search.freshness`, `search.reindex`) and reads at most 5,000 journal
  positions per query, in position order, moving on to the next window in the
  same tick (up to 20) while a window holds nothing to do. With no ACTIVE
  embedding source naming a CDC topic, the emitter's change stage does not read
  the journal and moves its position to the head; with no ACTIVE search index
  naming one, neither does the freshness worker; with no index that is not
  deleted, neither does the reindex stage. An event whose work failed is
  retried: the position stops just before it. Changes published before a
  source or index exists are no longer picked up when it is registered; run
  `Backfill` or `Reindex` for those.



### Breaking for callers

- **A new embedding source or search index no longer replays journal history
  on its own.** The embedding work emitter and the search freshness and reindex
  workers now read the journal from a durable cursor. A source or index
  registered after the upgrade picks up only changes published after the
  worker's cursor, not the whole retained journal it used to scan every tick.
  - detect: code: `EmbeddingSource`
  - detect: code: `SearchIndex`
  - fix: after registering a source or index, call `EmbeddingService.Backfill` (or `SearchService.Reindex`) to process existing rows, as for any newly attached table.
- **A new durable consumer name starts at the journal head.** A
  `consumer_name` that has never subscribed receives only events committed
  after its first subscription; it used to replay the retained history first.
  - detect: code: `consumer_name`
  - detect: code: `ConsumerName:`
  - fix: to replay history, set `start` to `CDC_CONSUMER_START_EARLIEST` on the name's first subscription (Go `udbclient.ConsumeOptions{FromEarliest: true}`, TypeScript `consume(…, { fromEarliest: true })`); names that already have a position are unaffected.
- **Named consumers that never acknowledged anything move to the journal head
  at upgrade.** The first 0.6.2 startup moves every cursor still at position 0
  with no acknowledged event to the current head, once; later claims are never
  moved.
  - detect: sql: `SELECT tenant_id, consumer_name, topic_pattern FROM udb_system.udb_cdc_consumer_cursors WHERE last_journal_position = 0 AND last_event_id = '00000000-0000-0000-0000-000000000000'`
  - fix: to keep them at the start of the journal, set `UDB_CDC_KEEP_UNACKED_CONSUMER_ORIGIN=1` before the first 0.6.2 startup; the decision is recorded and later restarts do not revisit it.
- **Published journal rows now expire.** Published and acknowledged rows are
  deleted after 7 days and `udb.lock.*` rows after 1 hour (once named consumers
  have passed them). An anonymous `since_event_id` older than that gets
  `NOT_FOUND` unless it is the newest row of its topic or a progress token.
  `UDB_CDC_IDEMPOTENCY_TTL_SECS` no longer sets journal retention.
  - detect: code: `since_event_id`
  - detect: code: `SinceEventId`
  - detect: env: `UDB_CDC_IDEMPOTENCY_TTL_SECS`
  - fix: resume with a durable `consumer_name` (positions survive retention) or with the last progress marker's token, or lengthen `UDB_CDC_JOURNAL_RETENTION` / change `UDB_CDC_JOURNAL_RETENTION_OVERRIDES`.
- **The topic `udb.cdc.progress.v1` is reserved.** Enqueueing an outbox event
  or writing a journal row on it is refused (`INVALID_ARGUMENT`).
  - detect: code: `udb.cdc.progress.v1`
  - fix: publish on another topic name.
- **`CdcEnvelope` and `CdcConfig` (Rust crate) have new public fields.**
  `CdcEnvelope` gains `journal_position` and `progress_only`; `CdcConfig` gains
  `journal_retention_secs` and `journal_retention_overrides`. A struct literal
  without `..` no longer compiles.
  - detect: code: `CdcEnvelope {`
  - detect: code: `CdcConfig {`
  - fix: add the new fields (`journal_position: 0, progress_only: false` for an envelope that is not a journal row) or end the literal with `..Default::default()` for `CdcConfig`.

## [0.6.1] - 2026-10-17

### Added

- **`udb up` takes a project from its protos to a served catalog.** It builds
  the effective manifest, checks the database schema against it, bootstraps
  the project's catalog when it has none, skips it when the ACTIVE catalog
  matches the protos, and drives the reviewed catalog transition through the
  broker when it does not (stopping at the plan until
  `--approve <run-id>` names that run, or a person confirms at the terminal).
  It then applies the declared policies, service accounts, embedding sources
  and seed data as before, and reports the project check and the `.env`
  posture. Each step prints one `[ok]/[done]/[skipped]/[next]/[failed]` line;
  `[next]` names the exact command and what it needs. New flags: `--project`,
  `--tenant`, `--proto`, `--yes`, `--approve`, `--json`; new `udb.yaml` keys:
  `proto_root`, `proto_namespace`, `catalog.target`. Exit codes: 0 done or
  skipped, 3 stopped at a step that needs a person, 1 failed, 2 inputs
  missing. Under `UDB_ENV=production` every change needs `--yes`, nothing is
  migrated automatically and nothing prompts; `--yes` never approves a
  reviewed transition. The JSON report gains `steps`.
- **Key pinning for end-to-end encrypted messaging.** `udb-mls` pins the first
  signature key it sees for every device (from the directory, a claimed
  KeyPackage, a Welcome, or another member's commit) in the client snapshot, so
  pins survive restarts and travel in the encrypted backup. A different key
  later never replaces the pin: listing devices and adding members fail closed
  with `MlsError::KeyChanged`, and a changed key inside a group the device
  already belongs to is queued as a `KeyEvent::KeyChanged`; a new device of a
  known user, or any new device of the user's own account, is queued as a
  `KeyEvent::NewDevice`. New API: `MlsClient::{observe_device_keys,
  take_key_events, key_events, pinned_key, pinned_devices, verify_device,
  accept_key_change, forget_device, with_clock}` and the `KeyEvent`,
  `KeySource`, `PinnedKey` and `Observation` types; the Rust SDK's
  `MessagingClient::{take_key_events, safety_number, verify_device,
  accept_key_change, pinned_devices}` and `MessagingError::key_change()`; the
  TypeScript SDK's `KeyChangedError` and `MessagingClient.{takeKeyEvents,
  safetyNumber, verifyDevice, acceptKeyChange, pinnedDevices}`.
- **Safety numbers.** `MlsClient::safety_number(peer)` derives 12 groups of 5
  digits from both users' pinned device keys; it is the same on both sides and
  independent of who computes it, so two users can compare it out of band.
  `inspectKeyPackage` (WebAssembly) now also returns the signature key and its
  fingerprint.
- **External joins.** A device can join a group without a Welcome by an MLS
  external commit built from the GroupInfo `GetGroupInfo` serves. A group's
  `CreateGroupRequest.external_join_policy` (`NONE`, the default;
  `SAME_PRINCIPAL`: a device of a principal that already has a member device;
  `TENANT`: any active device of the tenant) decides whether `SubmitCommit`
  accepts it; `GetGroupInfoResponse.external_join_policy` reports it, and the
  `mls_groups.external_join_policy` column stores it (existing groups read as
  `NONE`). Groups that admit external joins require the new epoch's GroupInfo on
  every commit, so the GroupInfo they serve is always current. The joiner gets
  its commit back as a COMMIT inbox entry; the members see a commit that adds
  it. New API: `MlsClient::join_external` and `ExternalJoin`,
  `PendingCommit::group_info` (sent by the Rust and TypeScript SDKs on every
  commit), and the Rust SDK's `MessagingClient::{join_external,
  create_group_with_policy}`.

### Fixed

- **`udb catalog bootstrap` no longer reports success when the project's ACTIVE
  catalog differs from the protos.** It returned the existing catalog and
  printed "now has an ACTIVE catalog … Safe to re-run" even after the protos
  changed. It now prints "unchanged" when the ACTIVE catalog matches, and exits
  3 naming `udb catalog transition status` (or `udb up`) when it does not.
- **`GetGroupInfo` no longer shows any group to any tenant user (security).**
  It returned the GroupInfo, ratchet tree and member device list of every group
  in the tenant to any authenticated caller. An end user now sees only groups
  one of its devices is a member of, or groups open to the whole tenant
  (`EXTERNAL_JOIN_POLICY_TENANT`); any other group answers `NOT_FOUND`, exactly
  like a missing one. Service accounts and in-process callers keep full access.

### Breaking for callers

- **`udb catalog bootstrap` exits 3 when the project already has an ACTIVE
  catalog built from other protos** (it used to exit 0 and change nothing).
  `udb up` no longer requires `tenant:` in `udb.yaml` (`--tenant` or
  `UDB_TENANT_ID` also work) but now requires a project and a PostgreSQL DSN.
  - detect: code: `udb catalog bootstrap`
  - fix: treat exit 3 as "the catalog needs the reviewed transition": run `udb catalog transition status --project <id>` (or `udb up --project <id> --tenant <uuid>`), or keep exit 0 only for an unchanged or new catalog.
- **`MlsError` has a new `KeyChanged` variant.** An exhaustive `match` on
  `udb_mls::MlsError` no longer compiles.
  - detect: code: `MlsError::`
  - fix: add a `MlsError::KeyChanged { .. }` arm (a pinned device presented a different key: show it to the user, compare `observed_fingerprint` out of band, then `accept_key_change` or stop).
- **`udb_mls::PendingCommit` has a new public field, `group_info`.** Code that
  builds a `PendingCommit` with a struct literal no longer compiles.
  - detect: code: `PendingCommit {`
  - fix: add `group_info: None` (or the commit's GroupInfo), or end the literal with `..` from an existing value; when submitting, send `pending.group_info` as `SubmitCommitRequest.group_info`.

Downgrading a client to 0.6.0 keeps its groups but drops its pins and queued key
events (0.6.0 ignores the new snapshot fields); 0.6.1 opens a 0.6.0 snapshot and
pins peers again on next sight.

## [0.6.0] - 2026-10-16

0.6.0 removes the compatibility paths 0.5.x deprecated. Run
`udb upgrade --check --from <your version> --to 0.6.0` in your project: it lists
each change below, points at the files, settings and outbox rows it affects, and
prints the fix.

### Breaking for callers

- **SDKs never send an API key as a raw `x-api-key` header.** The Go
  `Credentials.RawAPIKey` field and the generated client's `Options.APIKey` /
  `SetAPIKey` are gone, and the TypeScript and Python raw-key fallback is
  removed. An API key is always exchanged for a bearer (`Credentials{APIKey}`,
  `authenticateApiKeyAndAdopt`, `authenticate_api_key_and_adopt`): a broker that
  mints no bearer now fails the exchange with a named error, and a re-exchange
  that keeps failing past the bearer's expiry fails calls closed until it
  recovers. The broker itself still accepts a scoped `x-api-key` from a
  hand-written client.
  - detect: code: `RawAPIKey`
  - detect: code: `SetAPIKey(`
  - fix: pass the key as `Credentials{APIKey: …}` (TS/Python: the API-key exchange helpers) and configure `UDB_JWT_PRIVATE_KEY` on the broker so the exchange mints a bearer.
- **`RecordSet.total_count` is removed** (proto field 4 is reserved). It was the
  length of the page, not the number of matching rows. Go `Page.TotalCount` is
  replaced by `Page.HasMore` and `Page.ExactTotal` (request it with
  `PageOptions.IncludeTotal`); the generated typed repository `List` returns
  `hasMore bool` instead of an `int64` count; the Rust SDK `Records` exposes
  `has_more()` and `exact_total()` instead of `total_count()`.
  `RecordBatchV2.total_count` stays and still reports the batch's row count.
  - detect: code: `.TotalCount`
  - detect: code: `.total_count()`
  - fix: page with `has_more` + `next_page_token`; for the number of matching rows set `include_total` on the Select and read `exact_total`; for the page length use the length of `records_json`. Hits on other messages' `total_count` (List* responses) are unaffected.
- **The `from_label` / `to_label` projection option aliases are removed.** Edge
  endpoint labels are read only from `edge_source_label` / `edge_target_label`;
  `udb check` reports the old aliases as an error
  (`projection_option_removed_alias`). The executor's edge-op wire keys keep
  their names.
  - detect: code: `"from_label"`
  - detect: code: `"to_label"`
  - fix: rename the data_store option key `from_label` to `edge_source_label` and `to_label` to `edge_target_label`.
- **`.udb/native-services.json` is no longer read.** `udb native add|remove|
  generate|doctor|smoke` and `udb app init` keep the native-service selection in
  the `native_services:` section of the target directory's `udb.yaml` (they edit
  only that section). A leftover JSON manifest is refused with directions.
  - detect: file: `.udb/native-services.json`
  - fix: move the JSON object's fields (services, lang, framework, descriptor_version, generator_version, regenerate_command) under a top-level `native_services:` key in `udb.yaml` next to it, then delete `.udb/native-services.json`.
- **`DataBroker.PutPolicy`, `PutPolicyRequest` and `UDB_ALLOW_LEGACY_PUT_POLICY`
  are removed**, with the `UDB_POLICY_WRONG_SURFACE` reason that only they used.
  The RPC wrote the legacy ABAC table, which never authorized requests. The
  native contract version moves to 8.0.0.
  - detect: env: `UDB_ALLOW_LEGACY_PUT_POLICY`
  - detect: code: `UDB_ALLOW_LEGACY_PUT_POLICY`
  - detect: code: `PutPolicyRequest`
  - detect: code: `.PutPolicy(`
  - detect: code: `put_policy(`
  - detect: code: `putPolicy(`
  - fix: write policy with `AuthzService.PutAuthzPolicy` or `udb policy apply -f <policies.yaml> --tenant <uuid>`, and drop the env variable.
- **Outbox envelopes must state `envelope_version: 2`.** `EnqueueOutboxEvent`
  and transactional outbox ops refuse an envelope that omits it, or states 1,
  with `UDB_ENVELOPE_VERSION_UNSUPPORTED` instead of stamping the current version.
  The CDC tail routes an unversioned outbox row to the DLQ
  (`EnvelopeVersionUnsupported`); replaying it from the DLQ stamps the version.
  The Go and TypeScript consumers refuse an envelope without the version. The Go
  and TypeScript transaction helpers already stamp it; the Python, PHP, Java, C#
  and Rust SDKs pass your envelope through, so you stamp it.
  - detect: code: `EnqueueOutboxEvent`
  - detect: code: `enqueue_outbox_event(`
  - detect: code: `enqueueOutboxEvent`
  - detect: sql: `SELECT COUNT(*) FROM udb_system.outbox_events WHERE published_at IS NULL AND NOT (payload ? 'envelope_version')`
  - fix: add `"envelope_version": 2` to every envelope you build; drain the outbox before upgrading, or replay the rows the DLQ receives.
- **CAS conflicts are classified only by the typed reason.** Go `IsCASConflict`
  no longer falls back to matching `compare-and-swap precondition failed` /
  `revision precondition failed`, and the generated unit of work in every SDK
  treats a failed transaction as a conflict only when its `error_detail.reason`
  is `UDB_CAS_CONFLICT`, `UDB_CAS_ROW_MISSING` or `UDB_REVISION_CONFLICT`, never
  because the message contains `aborted`, `version` or `conflict`.
  - detect: code: `compare-and-swap precondition failed`
  - detect: code: `revision precondition failed`
  - fix: branch on the error's reason (`Reason()` / `reason`, `IsCASConflict`, `codeOf(...) === Conflict`) instead of its message text.
- **`udb authz seed` and `udb policy-seed` are removed**, with the broker
  helpers only they used. Every deny, preflight and readiness message now names
  `udb policy apply`. `udb policy-lint` and `udb auth bootstrap user` stay.
  - detect: code: `authz seed`
  - detect: code: `policy-seed`
  - fix: declare the tenant's policies in a version-controlled file and run `udb policy apply -f <policies.yaml> --tenant <uuid>` (`udb policy diff` previews it); the file is the same `AuthzPolicy` list `udb policy-seed` read.
- **Typed Go generation fails on an entity without a Go language class.**
  `udb sdk generate --project-proto --lang go` used to drop such an entity from
  the generated file with no error; it now stops and names the entity.
  - fix: set `option go_package = "<import path>;<package>";` in the entity's proto file.

- **TIMESTAMPTZ values have one canonical text form**: RFC 3339 in UTC with
  exactly six fractional digits and `Z` (`2026-10-15T08:20:00.800000Z`). Record
  values used chrono's `AutoSi` (`.800` for `.800000`, no fraction for a whole
  second) and one decode path rendered `+00:00`, so the same instant could come
  back in different text and a byte-for-byte compare saw a conflict that was not
  there. The Go SDK adds `udbclient.FormatTimestamp` / `TimestampLayout` with the
  same layout and uses it for the timestamps it writes.
  - detect: code: `time.RFC3339Nano`
  - fix: compare parsed times, or format the value you wrote with `udbclient.FormatTimestamp` (layout `2006-01-02T15:04:05.000000Z07:00`) before comparing it as text with what udb returns.
- **`DataBroker.ListPolicies` honors `include_disabled`.** The flag was
  inverted since 0.2.0: by default the list returned disabled legacy policy
  rows too, and `include_disabled: true` returned only the enabled ones. The
  default now lists enabled rows only.
  - detect: code: `include_disabled`
  - detect: code: `IncludeDisabled`
  - fix: set `include_disabled: true` where you need disabled rows listed, and drop any client-side filtering written around the inverted behavior.

### Clearer refusals

Every refusal below now says, in the gRPC status message itself, why it
happened and the exact command or field that fixes it; the typed
`ErrorDetail` (reason, `missing`, fix hint) carries the same facts. Branch on
the reason, not the text.

- **Credential type not admitted** (native RPCs): names the caller's type, the
  RPC, the types it admits, this broker's version and how to get an admitted
  credential, and says a policy grant will not help. New reason
  `UDB_CREDENTIAL_TYPE_NOT_ADMITTED` with `missing.credential_type`,
  `allowed_credential_types` and `rpc`. A raw session or API key names the
  exchange step.
- **Policy denials** no longer lead with "N candidate policies evaluated" (the
  count stays in `matched_policy_ids`). Every default deny ends with the grant:
  the `- {role: …, action: …, resource: …, effect: allow}` entry to add and the
  `udb policy apply -f <policies.yaml> --tenant <uuid>` command (keep the file's
  other entries: apply reconciles the whole file).
- **Deny right after a policy change**: when the durable authz revision is newer
  than the snapshot the broker decided with, the denial says so and gives a
  retry time (snapshots reload every `UDB_AUTHZ_SNAPSHOT_TTL_SECS`, 5 s).
- **Undefined column or table** from a statement built from the active catalog
  is `FailedPrecondition` with new reason `UDB_CATALOG_SCHEMA_MISMATCH`, naming
  the column and table and the `udb catalog status` / `udb catalog transition
  status` / `udb plan` steps, instead of `Internal: transaction mutation failed`.
- **Incompatible StageCatalog** names the ACTIVE catalog, lists the
  review-required or blocked ops, and separates ops the live database already
  has (the ACTIVE catalog is behind it) from the candidate's own changes.
- **Held index / foreign-key drops** name the option to set:
  `option (udb.core.common.v1.table).allow_drop = true;` on the message (and
  its proto file) or `[(udb.core.common.v1.column).allow_drop = true]` on an
  indexed column, or the reviewed-plan alternative.
- **Reviewed catalog transitions** name the refused change and table; a
  table-security change other than `retention_class` lists each changed field
  with old and new values and the path that applies it.
- **Channel overload** (`cdc channel overloaded` and the other channels) names
  slots in use, the limit, `UDB_<OP>_MAX_CONCURRENT` (or the scoped
  `UDB_CHANNEL_<SCOPE>_…_LIMIT`) and `UDB_<OP>_QUEUE_TIMEOUT_MS`. The base
  semaphores are now sized from the configured limit, including the
  `UDB_CHANNEL_<OP>_LIMIT` alias the limit already reported.
- **`udb catalog transition`** prints the broker's refusal message (it printed
  only the gRPC code), and `status` prints `next_command`: the exact `plan`
  invocation with the ACTIVE catalog id, manifest integrity and a fresh
  idempotency key, or the next approve/apply/stage/activate step for a run.
- **`udb authz explain <subject> <action> <resource>`** (positional) reports
  the RPC's credential-type rule offline (`--credential` checks one type), and
  `next_step` names the credential rule, the grant, or (with `--role`) the role
  binding.
- **`udb plan --policies <file>`** (or `UDB_ABAC_POLICY_FILE`) warns when a role
  with grants elsewhere has none on an entity the plan creates, with the entry
  to add.
- **`udb env fill`** ends with a table of where each value lives (file or keys
  directory) and which process reads it.
- **Password KDF concurrency** defaults to what fits a quarter of the cgroup
  memory limit (~19 MiB per Argon2id hash), and the broker logs a startup
  warning naming `UDB_PASSWORD_KDF_MAX_CONCURRENCY` when the limit shaped it.

### Added

- **End-to-end encrypted messaging clients (MLS, RFC 9420).** The client side
  of the new MessagingService: all cryptography runs on the device, the broker
  only validates handshakes and routes ciphertext.
  - `crates/udb-mls`: device identity and Ed25519 keys, one-time and
    last-resort KeyPackages, group create/add/remove/key-rotation as
    `PublicMessage` commits, Welcome processing, `PrivateMessage`
    encryption, in-order inbox processing with epoch tracking, and the
    re-base path when a concurrent commit wins
    (`FAILED_PRECONDITION` with `missing.current_epoch`). Client state is
    saved through a pluggable `StateStore` (`MemoryStore`, atomic owner-only
    `FileStore`) before an entry is acknowledged or a ciphertext leaves.
  - Rust SDK: `udb_client::messaging::MessagingClient` behind the new `mls`
    feature (off by default): register devices, keep the KeyPackage stock
    topped up, create groups, add (verifying each claimed package names the
    claimed device) and remove members, rotate keys, send, sync or follow the
    inbox, acknowledge.
  - `ListMessagingDevices` is paged by device id (`page_size`, default 100;
    `page_token` / `next_page_token`); the Rust SDK's `list_devices` follows
    the pages and still returns every device.
  - TypeScript SDK: `MessagingClient` over `crates/udb-mls-wasm`, the same
    crate compiled to WebAssembly (`npm run build:mls-wasm`; the module ships
    in the package under `mls-wasm/`).
  - CI: `messaging-live` runs the Rust SDK's served three-device suite and a
    Rust<->TypeScript group chat against the CI broker; `udb-mls` is
    published to crates.io ahead of `udb-client`.
- **Opt-in encrypted message-history backup.** History stays device-only
  unless the user opts in. The device seals its MLS state and the
  application's history under a key derived from a user recovery secret
  (Argon2id, then HKDF-SHA256, then XChaCha20-Poly1305; fresh salt and nonce
  per backup, the whole header authenticated) and the broker stores only the
  envelope.
  - MessagingService: `PutMessagingBackup` (with an optional
    `expected_version` compare-and-swap; a lost race is `FAILED_PRECONDITION`
    with `missing.current_version`), `GetMessagingBackup`,
    `DeleteMessagingBackup` (idempotent). Backups live in the tenant-RLS table
    `udb_messaging.backups`, one per principal and backup id, up to 3 MiB; an
    end user reaches only its own; a body that is not a udb-mls envelope is
    refused.
  - `udb-mls`: `MlsClient::export_backup` / `restore_backup`, `seal_backup` /
    `open_backup`. A restored device is the backed-up device and reads on from
    the backup's inbox cursor. A wrong secret and a modified envelope both
    fail to open; crafted Argon2id costs are refused before any work.
  - Rust SDK `MessagingClient::backup`, `delete_backup` and
    `MessagingClient::restore`; TypeScript `MessagingClient.backup`,
    `deleteBackup` and `MessagingClient.restore` (the WebAssembly module adds
    `exportBackup` and `openBackup`). The interop test restores a Rust
    device's backup in TypeScript and a TypeScript device's backup in Rust.
- **`PurgeSubject` covers messaging.** The subject's messaging devices,
  KeyPackages, inbox rows, group memberships and backups are erased in one
  tenant transaction, every remaining member of the subject's groups gets a
  removal hint, and the signed receipt lists the five messaging tables. Until
  a member commits the removal, a group's public ratchet tree still holds the
  erased devices' leaves; the receipt says so under `not_covered`.

- **`udb messaging bench-fixture`.** An offline command that mints, with the
  `udb-mls` client crate, the MLS objects the MessagingService benchmark rows
  need for one tenant and subject (devices, KeyPackages, groups, a commit with
  its Welcome, a PrivateMessage), plus the setup requests a seed sends first.
  `scripts/prepare-benchmark-fixtures.py` runs it after every SDK's database
  reset, so all fifteen messaging rows run their success path in every SDK
  harness. `udb` now depends on `udb-mls`; the crates release publishes
  `udb-mls` first.

### Fixed

- **The Python live harness covers MessagingService.** Its service list
  lacked the messaging client, so the descriptor-count check at import failed
  and the shared benchmark seed could not run.

## [0.5.34] - 2026-10-15

### Breaking for callers

- None.

### Added

- **The Rust SDK has a typed client for every service.** `build.rs` now compiles
  every `*/services/v1/*.proto` (it compiled three), so the native services sit
  beside `DataBrokerClient` under `udb_client::proto`, and the whole contract is
  exposed as `udb_client::FILE_DESCRIPTOR_SET` for reflective callers.
- **Rust SDK live benchmark.** `sdk/rust/tests/live_perf.rs` measures every RPC
  in the contract through tonic and writes `perf_report_rust.md`, published
  beside the Go, Python, TypeScript and PHP results. Request bodies come from a
  plan the shared Python seed exports (`sdk/python/tests/export_bench_plan.py`);
  the plan carries no credentials. See the Rust SDK README, "Benchmark".
- **Java SDK release to Maven Central** (`io.github.fahara02:udb-java-client`):
  `release.yml` gains `publish-java` (`release-java-sdk.yml`), and the pom carries
  the Central metadata and a `release` profile (sources, javadoc, GPG signing,
  Central Portal publishing). It publishes once the repository has the
  `MAVEN_CENTRAL_USERNAME`/`MAVEN_CENTRAL_TOKEN` and
  `MAVEN_GPG_PRIVATE_KEY`/`MAVEN_GPG_PASSPHRASE` secrets; until then the job warns
  and publishes nothing.

### Fixed

- **`udb env` wrote an encryption key the broker refuses.** `UDB_ENCRYPTION_KEY`
  must decode to exactly 32 bytes; the generated value was 48 alphanumeric
  characters (base64 → 36 bytes), so a broker started from a generated file failed
  on the key. It is now 32 random bytes, base64-encoded, and a test checks it with
  the broker's own decoder (`udb::runtime::validate_encryption_key`).
- **`udb dev up --embedded` starts on an elevated Windows terminal.** PostgreSQL
  refuses to run with administrative rights, so an elevated terminal (and every
  GitHub Windows runner) could not start the embedded server. The postmaster is
  now launched the way `pg_ctl` launches it: under a restricted copy of the
  caller's token with the Administrators and Power Users groups disabled. It is
  still the dev command's own child, so readiness, pid ownership and shutdown
  are unchanged. The Windows embedded-dev CI leg is blocking again.
- **`udbtest.Start`/`StartPair` wait for the broker to load offline-written
  roles and policies** before the first login (the broker reads them from an
  authz snapshot that reloads every 5 seconds).

## [0.5.33] - 2026-10-13

The rest of the no-wrapper plan: subject erasure with a signed receipt, poison
events that no longer stop a consumer, `Insert`, pipeline units, a scanner for
ungranted store calls, and TypeScript store parity.

### Added

- **`PurgeSubject` erases one data subject and returns a signed receipt.** Every
  row whose `owner_field` column names the subject, in every table of the active
  catalog, goes through the normal delete path, so vector points, graph nodes,
  search documents, caches and events follow; soft-delete tombstones are then
  removed. The receipt is a JWS signed with the broker's active key (it can never
  pass as a bearer token), lists what was erased and identifies the subject only
  by a SHA-256 digest. `udb subject purge <id>` calls it and
  `udb compliance verify-receipt` checks a receipt.
- **`NackCdcEvents` dead-letters a poison event for one consumer.** The broker
  stores the event in its DLQ and advances only that named consumer, in one
  transaction. The Go `Consume` now calls it after `MaxAttempts` handler failures
  and continues with the next event, instead of stopping the consumer; a broker
  without the RPC still stops it rather than discarding the event.
- **`Insert`** writes a row only when its key is new and refuses a duplicate
  (`UDB_UNIQUE_VIOLATION`) without changing the stored row; Go `Table.Insert`.
- **CDC without Kafka.** `UDB_CDC_JOURNAL_ONLY=true` delivers outbox events
  through the durable PostgreSQL journal alone. A subscription that names
  `since_event_id` now starts there even when its consumer has a stored cursor.
- **Pipeline units.** A declared `topic → field mapping → entity` step
  (`pipelines:` in a YAML/JSON file named by `UDB_PIPELINES_FILE`) that the broker
  runs itself: in journal order, one replica at a time, upserting through the
  data plane, retrying failures and dead-lettering events that cannot be applied.
  A unit writes with the `udb:write` scope; a target table that declares its own
  `required_scope` refuses it.
- **`udb check --code <dir> --role <role>`** scans Go sources for generated-store
  calls and reports each operation that no ALLOW policy grants to the role.
- **`udb.yaml` declares embedding models and sources** (`embedding:`), which
  `udb up` registers per tenant.
- **`udb migrate storage --bucket <b> --tenant <uuid>`** copies objects written
  before tenant-namespaced keys (pre-0.5.0) under their tenant's namespace. The
  broker warns at startup while such objects remain;
  `UDB_STORAGE_LAYOUT_STRICT=true` makes it refuse to start instead.
- **TypeScript:** `Table`, `tx` (with `emit`), `consume`, `ErrorCode`/`inspect`
  and an `InMemoryDataPlane` for tests; error details decode `reason`,
  `constraint`, `column`, `fix_hint` and `missing`.
- **Shared conformance cases** (`sdk/conformance/table-cases.json`) run by the Go
  and TypeScript SDKs against their fakes and the live broker, plus Go
  conformance suites for constraints, query predicates and revisions.

### Fixed

- **A compare-and-swap precondition on an integer column matches by value.** An
  SDK sends a 64-bit integer as an exact string (`"0"`) and the stored value
  was compared as a JSON number, so a keyed conditional Update on a BIGINT
  failed with `FAILED_PRECONDITION` although the value matched.
- **`udb dev up --embedded` explains a PostgreSQL that stops while starting**:
  the server's own log lines are kept in `.udb/dev/postgres.log` and quoted in
  the error. PostgreSQL refuses to run with Windows administrative rights; the
  error says to start from a terminal that is not elevated.
- **A keyed `Insert` failed internally** (`idempotency response persist affected
  0 rows`): its replay receipt was claimed as an insert and persisted as an
  upsert. Both now use the same operation.
- **A unique violation inside `BeginTx` is reported as `ALREADY_EXISTS` with
  `UDB_UNIQUE_VIOLATION` and its constraint**, as the unary verbs report it,
  instead of `INTERNAL` with the database text.
- **`udb dev up --embedded` starts on Windows when PostgreSQL is cached**: the
  install path is no longer passed in Windows' extended-length form, which
  `initdb` could not resolve.
- **`udb dev up --embedded` no longer leaves a stale PostgreSQL pidfile** when
  interrupted while PostgreSQL is still starting, whether the server was killed,
  failed its graceful stop or exited on its own, which made the next start
  believe a cluster was already running. An interrupt during first-time
  initialization now lets `initdb` finish rather than leaving a half-built data
  directory the next start would refuse.
- **`udbtest.StartPair` creates its peer tenant with the dev cluster's
  secrets**, so the Go embedded helper works offline.

### Changed

- **Java SDK Maven coordinates are `io.github.fahara02:udb-java-client`.** The
  SDK has not been published under the old `dev.udb` group, so nothing resolves
  it yet; the Java package names are unchanged.

### Breaking for callers

- None. Go `Consume` used to return an error on a poison event; it now
  dead-letters the event and continues. Callers that relied on the stop can set
  `MaxAttempts` high and handle the error in their handler.

## [0.5.32] - 2026-10-13

### Fixed

- **Service accounts can run MFA for users of their own tenant.** `EnrollMFA`,
  `ConfirmMFAEnrollment`, `GenerateRecoveryCodes`, `IssueMfaChallenge`,
  `VerifyMfaChallenge`, `ListMfaFactors`, `DisableMfaFactor`,
  `RevokeRecoveryCodes` and `AdminResetMfa` refused a service-account bearer
  with `PermissionDenied` ("service account credential is not allowed for this
  method"), so a backend identity service could not read or enroll a staff
  user's second factor. They now admit it. The method's scope is still
  required, and the target user must belong to the caller's tenant. Service-account
  grants, certificate bindings, session revocation and MFA policy stay closed to
  service accounts.

- **A projection payload parked as permanently invalid stays parked.** The
  projection source checksum depended on JSON key order, so the reconciler's
  read of an unchanged row (JSONB orders keys differently from the request)
  looked like a change and re-enqueued a payload already dead-lettered as
  unprojectable. The checksum and the row key in the task's idempotency key now
  ignore object key order. After upgrade, the reconciler may re-enqueue each
  drifted row once, under its new checksum.

- **`udb dev up --embedded` starts again.** Every CLI command except `serve`
  wrote its log lines to stdout ahead of its JSON result, so the dev command
  could not parse the first-start admin bootstrap and exited. Logs from
  one-shot commands now go to stderr; `udb serve` still logs to stdout. Anything
  piping a command's JSON output (`udb ... | jq`) is fixed by the same change.
- **`udb dev up --embedded` works on Windows.** The Windows PostgreSQL build's
  `.sha256` file is CertUtil output, whose first word is `SHA256`, so the
  checksum always mismatched. The digest is now read as the first 64-hex token.
- **`udb auth` no longer prints the database password** when it cannot reach
  PostgreSQL: the DSN in that error is redacted.

### Documented

- `ValidateTokenResponse.session_id` is empty for a token refreshed from a
  refresh-token family, because the broker keeps only a hash of the session.
  `session_public_id` identifies the session and is the same for the login token
  and every token refreshed from it.

### Breaking for callers

- None.

## [0.5.31] - 2026-10-10

### Fixed

- Reviewed catalog changes can be planned against an immutable candidate before
  staging. Native approval binds the verified actor, tenant/project, exact ACTIVE
  catalog ID and outer integrity, target integrity and reviewed fingerprints.
  Stage and activation require the explicit durable run and successful native
  application evidence while preserving ordinary backward compatibility and
  refusing blocked changes. The matching CLI provides authenticated discovery,
  plan, approve, apply, stage, activate and status commands; filesystem receipts
  require actual target verification and cannot establish approval authority.
- Reviewed catalog planning, approval, application, staging and activation reuse
  their owned control connection, including a primary pool configured with one
  connection. Project authority survives each durable migration commit; cancelled
  apply work closes its owned sessions and rolls back uncommitted target DDL.
- Reviewed physical evidence checks immediate ordinary UNIQUE and PRIMARY KEY
  semantics, exact key/operator/collation/null behavior and actual constraint
  authority. Database index storage tuning remains compatible with ordinary
  constraints; deferred or mismatched evidence cannot authorize activation.
- CDC journal publication and durable cursors use immutable database positions.
  Concurrent publishers cannot commit a later position while an earlier journal
  publication remains uncommitted. Named CDC and shared LiveQuery feeds drain
  this committed order after local broadcasts; retries preserve the original
  retained event, and stored named cursors survive journal retention.
- Journal enrollment migrates retained rows and cursors transactionally, checks
  the actual PostgreSQL column/index authority, and refuses missing modern heads
  or inconsistent positions. A dedicated CI comparison requires the original
  served cursor gap and the identical corrected regression; producer contention,
  migration and persistence-failure controls run in live CI.
- Go delegated-user calls replace service authentication metadata with the
  selected bearer while preserving connected tenant and project boundaries.
  Enterprise renewal does not overwrite the delegated credential.
- Every generated Go RPC documents its canonical listener, credential, scope,
  operation and replay contract; generation refuses missing or ambiguous entries.
- Live Go auth tests isolate refresh-token reuse from their operator session and
  exercise sibling-session revocation. ORM fixtures persist both verified tenant
  and project ownership before checking the normal scoped read path.
- Password hashing and verification use one hardware-sized CPU admission budget
  and Tokio blocking workers. Running computations retain their permits after
  caller cancellation; queued cancellation never starts another computation.
- Session revocation closes its refresh-token families, including retries after
  an earlier partial failure. Rotated access tokens check durable family state.
- PostgreSQL session validation binds the verified identity and updates activity
  in one atomic statement. Concurrent revocation cannot turn a stale validation
  read into success, and successful validation uses one fewer query and pool borrow.
- Durable CDC acknowledgements bind the verified credential owner, validate the
  retained event and current read policy, and retain a monotonic named cursor.
  Named delivery drains retained journal order when local broadcasts wake it.
- SDK benchmark acknowledgement bodies use a real retained event prepared
  through the serving APIs. Candidate correctness fixtures use distinct emails.
- Go consumer adapters encode maps and oneofs through the shared record codec,
  identify JSON columns and refuse unknown enum tokens. CI generates and compiles
  consumer fixtures using the pinned protobuf toolchain.
- Candidate CI records warmed Select and capability latency both idle and during
  concurrent password logins, with individual samples and host/metrics evidence.
  A separate CI comparison requires the original password timer starvation and
  the corrected serving result using the same real PostgreSQL fixture.
- Go sessions retain the issued token lifetime when scheduling renewal, including
  short-lived bearers. Concurrent refresh callers share their own flight result
  and cannot reinstall a retired credential. Automatic renewal preserves the
  verified identity and scope set without replacing public service facades.
- API-key sessions adopt the authenticated principal before returning the
  client, and refuse a changed principal or scope set on later renewal.
- Go durable consumers retry acknowledgements on redelivery without repeating
  completed handler work. A failed acknowledgement closes that stream attempt
  before another event can advance its cursor; permanent refusals stop retries.
- `udb sdk generate --check` compares all selected generated and copied outputs
  without writing them, and fails for missing or changed files. Other languages
  and consumer-owned files remain outside the selected generation check.
- Pages accepts one canonical benchmark report within an artifact whose archive
  includes the runner workspace prefix, while preserving checksum, release,
  canonical coverage and publication provenance checks.
- Go live fixtures replace the complete verified identity when selecting a
  platform-only method and retain the caller's audit context. CDC stream
  accounting retains the recorder used by the existing lifetime binding.
- Periodic workers and shared lease heartbeats retain their startup behavior
  while avoiding catch-up bursts after a delayed scheduler.
- Replica health checks await bounded probe batches and prevent overlapping
  refreshes. Read fences bound connection acquisition, query execution and
  retries; interrupted probe queries discard their unfinished connection.
- Channel execution metrics balance inflight counts and record elapsed time
  when unary or batch execution is cancelled, succeeds or refuses a request.
- Candidate benchmarks run every Go live correctness test after the measured
  SDK sweeps, with independently authenticated tenant and platform fixtures.
  Fixture cleanup, verified actors and durable service-account grants preserve
  normal authorization while the final benchmark gate remains mandatory.
- PostgreSQL Select, joins and hybrid full-text reads discard a connection if
  cancellation or an early error interrupts its request settings or cleanup.
  Successful reads still reuse the physical connection and prepared statements.
- CDC journal polling retains its deadline during unrelated broadcast traffic,
  preserving durable delivery, scope filtering and duplicate suppression.
- Default-model authorization excludes policy rows that cannot match the
  request domain, action or resource, and yields between Casbin evaluations and
  bounded policy-loading batches. Custom models retain their policy semantics;
  explicit denies, scope checks and decision diagnostics remain enforced.
- Live PostgreSQL cancellation and CDC regressions cover the serving paths.
  A separate CI workflow compares the same authorization scheduling regression
  against the previous source and requires the specific original timer failure.
- The Go live store contract uses two independently authenticated tenants and
  runs the shared cross-tenant read and filter checks. Missing or identical
  verified tenant IDs fail the proof instead of skipping it.
- Go record and field encoders preserve an explicitly present empty optional or
  oneof text value. Incremental field decoding refuses conflicting oneof members
  and retains the previously decoded message on refusal.
- Go transactions read the terminal gRPC refusal after an error frame or early
  send EOF, retaining its original code and typed reason for `ErrConflict`.

### Added

- Go descriptors expose unconditional unique keys with effective partition
  fields. Generated consumer adapters provide typed unique row keys and
  predicates through the shared codec, preserving exact 64-bit values and
  refusing invalid fields or unsafe numeric precision.
- Partial unique indexes no longer suppress a separately declared unconditional
  column constraint. Compiler consumers and PostgreSQL controls exercise the
  generated metadata and emitted constraints.
- CI preserves canonical SDK producer output, the exact source and binary
  hashes, RPC surface digest, generation logs and a non-writing freshness check.

### Breaking for callers

- Go `Credentials.RawAPIKey` now refuses raw header mode. Use `Connect` with
  `Credentials{APIKey: ...}` and the auth listener to exchange the key and adopt
  the broker-verified principal.
- Upgrade all CDC and LiveQuery readers together when adopting position-based
  journal cursors. Older readers keep timestamp ordering; this change does not
  guarantee mixed-version reader delivery. Enrollment recovers retained rows,
  and cannot recover already deleted or historically skipped events.
- PostgreSQL table-source enrollment installs transactional capture and durable
  per-consumer receipts. Operators must allow its verified capture trigger and
  source catalog objects. Historical events lost before enrollment cannot be
  recovered. Fresh anonymous CDC direct-broadcast ordering remains unchanged.

## [0.5.30] - 2026-10-09

This release continues the server error, authorization and liveness work in the
no-wrapper plan.

- A successful released-binary benchmark can refresh Pages through an explicit
  audited recovery run. Release and harness commits remain separate; published
  checksum, canonical RPC coverage and released RPC surface checks still gate
  deployment. Fixture corrections no longer require replacing a released binary.
- Candidate benchmarks now build the same `dist` profile, full WebRTC features
  and Linux CPU floor as the shipped binary, and record that profile explicitly.
  CI refuses a debug-profile or media-disabled candidate build.
- UUID-addressed policy deletion, role deletion and assignment revocation keep
  the resolved request tenant when reading their transaction scope. A foreign
  tenant remains an idempotent no-op and cannot append a revision or remove the
  owner's records, including on internal calls with tenant metadata.
- Authz SQL reads retain database-specific codes and machine-readable details
  through the shared classifier. A closed or unavailable policy store returns
  retryable `UNAVAILABLE` instead of a generic `INTERNAL` refusal.
- Authz row decoding refuses corrupt governance, role, audit and canary data with
  `UDB_DECODE_FAILED` and the affected column. Decode errors cannot become empty
  identities, invented revisions or a healthy canary signal.
- SQLx decode details expose the column name after decoding the driver's quoted
  index representation, while preserving positional and missing-column indices.
- Governance draft and simulation documents share `PutAuthzPolicy` effect
  validation. An unknown effect refuses with a typed `policy.effect` violation
  before it can become an allow policy.
- Role revocation binds its actor to the verified caller and reads its audit
  target from the stored assignment. An omitted actor is derived from the claim;
  a forged actor refuses before deletion or revision append.
- Role assignments refuse unknown principal-kind numbers with a typed field
  violation before persistence. The declared unspecified value keeps the
  existing user-binding behavior.
- Governance draft, version, canary and audit SQL operations use that same error
  classification, preserving constraint and outage details at their boundaries.
- A scoped authz upsert that affects no row refuses before its revision append.
  The original policy keeps its tenant, project and resource on that refusal.
- Frozen governance policy documents refuse malformed arrays, policy fields,
  bindings and tuples with `UDB_DECODE_FAILED` before activation changes policies
  or revisions. Invalid fields no longer become defaults or disappear.

### Added

- OTP cooldown checks commit atomically with issuance under a durable owner
  lock. Concurrent send/reset requests issue one code, and public reset losers
  retain the non-enumerating response shape.
- Relational BeginTx mutations keep atomic replay receipts; identical retries
  reuse the original mutation ID and changed inputs refuse with
  `UDB_IDEMPOTENCY_REUSE`. Transaction refusal frames carry the original code
  and typed detail. Exact row-count guards and upsert conflict targets work
  inside transactions; database refusals name exposed columns and constraints.
- Auth codes route through the listener's NotificationService with shipped
  reset, verification and OTP templates; API responses redact codes and terminal
  delivery scrubs stored bodies. Tenant templates override defaults.
- Passwordless invitations report `UDB_PASSWORD_SETUP_REQUIRED` before login
  and activate after the emailed code sets the first password.
- Go clients send their SDK version on every call and check the broker response:
  the same major/minor release is compatible; other or missing versions warn,
  with an explicit strict option that returns `VersionMismatchError`.


- **Rate-limit refusals identify the verified caller and effective budget.**
  Per-operation ceilings apply to unary and batch requests, and startup logs
  describe the active limiter. API-key reads and rotation retain stored budgets.
- **An explicit broker version pin stops a mismatched build before startup.**
  Error reasons also supply their canonical kinds when annotating legacy details.
- **Control-plane reloads wake on committed PostgreSQL notifications.** A
  30-second fallback recovers missed events; unchanged worlds skip config
  re-sourcing. The resync counter includes startup for an observable idle budget.
- LiveQuery idle frames have an explicit `Heartbeat` payload. The Go helper
  ignores them without delivering a row or advancing the resume cursor, and
  retains support for older brokers' empty Change heartbeat.
- Every broker gRPC listener sends HTTP/2 keepalive pings every 30 seconds with
  a 20-second acknowledgment timeout.
- LiveQuery supports 1,024 concurrent streams per tenant with a 4,096 process
  ceiling. Shared journal polling fans out to each subscriber's IN/OR filter;
  scan counters distinguish shared polls from subscriber catch-up.

### Fixed

- Authz entity changes and their immutable revision commit in one guarded
  native transaction, including role CRUD/assignments, tuples, bulk role seeding
  and governed activation/rollback bookkeeping. Skipped conditional mutations
  roll back before any revision or cascade; retry deletes retain their no-op
  responses. Revision reads bind body scope to the verified caller and inherit
  its tenant when omitted. Project scope stays in the control-store records.

- The live native transaction refusal proof decodes the broker's actual
  `udb-error-detail-bin` trailer. Immediate, deferred and outbox UNIQUE checks
  retain strict wire-detail and durable rollback assertions.

- Separate broker nodes serialize authz revision appends, including an initially
  empty scope. Revision reads use the selected write instance, preserve large
  integer counters and refuse malformed stored values instead of returning zero.
  Snapshot publication retries bounded concurrent revision changes.

- Native typed transactions retain SQLSTATE refusals from mutation, outbox and
  deferred commit failures; refused transactions roll back entity and event rows.

- Blocked column-removal hints distinguish data-preserving renames from protobuf
  field reservations. Reserving a removed field number does not retain SQL data.

- Native authn/authz writes keep the store's original refusal code, reason and
  diagnostics when adding operation context, including WebAuthn, refresh-family,
  policy, role, relationship and governance changes.
- Active authorization mutations publish the durable shared snapshot before
  returning success. Revision-store refusals retain their typed diagnostics;
  policy deletion advances the owning tenant and project's revision.
- Authorization denials name the closest caller-tenant rule and the action,
  object, purpose, scope or other attribute that failed. Unrelated policies
  cannot hide that diagnosis; unary and batch denials carry the same details.
- Public RPC throttles carry `UDB_RATE_LIMITED`, the actual budget and transport
  caller, with a window-based retry delay. Password-reset RPCs enforce their
  shared abuse budget through the descriptor-driven gate.
- PostgreSQL 2PC preparation preserves deferred UNIQUE/FK refusal codes and
  complete typed diagnostics through the coordinator and served BeginTx stream.
- SQL store errors preserve their original typed reason, column, constraint and
  retry diagnostics across string-returning store interfaces. Legacy tags retain
  their codes, and malformed typed envelopes fail with a bounded internal error.
- Common capability, policy, quota, validation and transport refusals now carry
  a registered machine reason and fix hint while retaining their original code
  and kind. Specific domain reasons remain authoritative.
- Rate-limit detail keeps the verified principal while log output retains its
  privacy mask. OTP cooldown refusals report `UDB_RATE_LIMITED` and the canonical
  rate-limit kind with a bounded retry delay.
- Go LiveQuery reconnects wait for the broker's retry delay when it exceeds
  the client's backoff. The thousand-watcher proof respects connection-rate
  admission while retaining all 1,000 simultaneous subscriptions.
- PII selection denials name `udb:pii:read` in `missing.scope`, retain the
  physical column and carry the canonical Permission error kind.
- Cached Select responses retain `redacted_fields`, including physical column
  names for masked aliases, and match the complete uncached response. PII scope
  checks and refusal to write a mask sentinel are verified on the served path.
- PHP's CDC benchmark waits for subscription readiness, writes a fresh scoped
  record and requires delivery of that record's event.
- Keyed retries preserve the original row revision and write receipt. Reusing a
  key with a changed opaque revision or required row count refuses with
  `UDB_IDEMPOTENCY_REUSE`; it cannot replay a success for different inputs.
- Transactional upserts and updates advance opaque row revisions atomically.
  Tokens read before a committed transaction become stale, and failed
  transactions roll back their row and revision changes together.
- Go CAS retry decisions use structured reasons. A key-reuse or policy-surface
  refusal cannot become a CAS conflict through its message or coarse error kind.
- The full SDK benchmark keeps Go lock fixtures alive for the whole sweep and
  seeds PHP's generic object before measuring its read.

### Breaking for callers

- Rust authorization `Decision` values include a `missing` diagnostic map.
  - detect: code: Decision
  - fix: include missing in explicit struct literals or use Default; preserve the map when reporting a refusal.
- Rust XA participant code has a new `PrepareVote::Refused` variant that retains
  the original status code and protobuf error detail.
  - detect: code: PrepareVote
  - fix: handle the Refused variant in exhaustive matches; preserve its code and detail when reporting a failure.
- `DataBroker.PutPolicy` refuses writes to the obsolete authorization table.
  - detect: code: PutPolicy
  - fix: use AuthzService.PutAuthzPolicy or `udb policy apply`; UDB_ALLOW_LEGACY_PUT_POLICY=true temporarily permits legacy migration writes only.
- Keyed Update/Delete retries include asserted revision and row-count guards in
  their authoritative input hash. Guarded receipts created before this upgrade
  can therefore refuse a retry instead of returning the old receipt.
  - detect: code: expected_revision|require_affected
  - fix: reconcile the authoritative row after an upgrade before issuing a new operation with a new key; retry an existing operation with identical guards only.

## [0.5.29] - 2026-10-07

This release improves data correctness, error details, typed Go tables,
transactions and operations commands. Further SDK, local development and
consumer migration work follows in the no-wrapper release plan.

### Added

**Data correctness**
- **`NUMERIC` columns round-trip exactly.** They used to read back as NULL. They
  are now read and written as exact decimal strings, including arrays and
  compare-and-swap.
- **One documented JSON shape per column type** (`docs/wire-types.md`).
  `CHAR(n)` values come back trimmed, and enums, enum arrays and range types
  decode correctly.
- **`require_affected` on Update and Delete.** The write fails with
  `UDB_NO_ROWS_AFFECTED` and changes nothing when the filter matched a different
  number of rows than expected.
- **The broker fills in the caller's tenant.** A filter or record that leaves
  out the tenant column gets the verified tenant; a different tenant is refused.
- **Capped reads say so.** `RecordSet.has_more` is set when the limit cut the
  result, and `SelectRequest.include_total` returns the exact count in
  `exact_total`. Reads without an explicit sort are now ordered by primary key,
  so pages are stable.
- **New filter operators:** `$nin`, `$between`, `$not`, and `$is_null: false`.
- **Strong reads (`primary_read`) skip the read cache.**

**Errors**
- **Every refusal carries a stable reason code** (`ErrorDetail.reason`, such as
  `UDB_CAS_CONFLICT` or `UDB_UNIQUE_VIOLATION`), plus `constraint`, `column`,
  `fix_hint` and `missing` where they apply. The 22 codes are listed in
  `docs/error-reasons.md`; a code is never renamed once shipped.
- **Scope and policy denials name what is missing:** the scope, or the closest
  policy rule and the attribute it fails on.
- **Rate-limit refusals carry their bucket, limit and retry time.**
- **Every response carries the broker version** (`x-udb-version`). Setting
  `UDB_EXPECTED_VERSION` makes the broker refuse to start on a mismatch.

**Auth**
- **Invites:** `CreateUser` with `password_setup_required` creates the account
  without a password and sends a password-reset code. `ResetPassword` with that
  code sets the password, verifies the email and activates the account.
- **`GetNativeAccess` accepts service accounts.**
- **`PutFlag` and `DeleteFlag` accept service accounts** holding the explicit
  `udb:config:put-flag` / `udb:config:delete-flag` scope, so a backend admin
  service can change flags on a staff member's behalf.
- **`udb auth grant transfer`** moves a grant and its service identity to
  another service account. It is the only way to do so: creating a grant for an
  identity another account holds is refused with `UDB_GRANT_OWNED_BY_OTHER`.
- **`abuse_policy_ref` is enforced.** RPCs that name the same abuse policy, such
  as ForgotPassword and ResetPassword, share one per-client budget per minute:
  `UDB_ABUSE_POLICY_<REF>`, by default the public bootstrap limit, so the
  sibling RPCs together get what one RPC gets.

**Events and LiveQuery**
- **Durable named consumers.** `PublishCDC` with a `consumer_name` resumes from
  the consumer's stored position, and the new `AckCdcEvents` RPC records it.
- **Event envelopes are versioned** (`envelope_version: 2`). A consumer refuses
  an envelope newer than it understands instead of misreading it.
- **LiveQuery filters support `IN`, `NOT_IN`, `IS_NULL`, `IS_NOT_NULL`** and OR
  groups (`any_of`, AND-ed together). A typed `since_event_id` resume point
  replaces the `x-udb-livequery-resume` header, which still works.
- **LiveQuery polls the CDC journal once per (topic, tenant, project) on each
  replica**, instead of once per subscription.

**Go SDK** (`sdk/go/v0.5.29`)
- **API keys** are exchanged and refreshed by `Connect`. `ConnectFromEnv`, with
  `Expect` and `Verify`, reports every missing variable in one error, and
  `Ready` waits for the broker.
- **Enterprise sessions log in again** when a refresh is refused, and
  `TenantSessionPool` keeps one session per tenant.
- **`Table[T]`** offers typed `Get`, `Select`, `Count`, `Upsert`, `Patch`,
  `UpdateIf`, `UpdateWithRetry`, `Increment` and `Delete`, with read-your-writes
  and `ErrNotFound`/`ErrConflict`. `udb sdk generate` emits `<Entity>Table` and
  `<Entity>Key`.
- **Transactions and consumers:** `Udb.Tx` runs a transaction with `Emit` for
  events. `Consume[T]` is a durable consumer that reconnects with backoff, acks
  after the handler, removes duplicates and refuses envelopes newer than it
  understands.
- **`LiveQuery[T]`** delivers typed snapshots and changes, with reconnect and
  resume and the `LQIn`/`LQEq`/... filter helpers.
- **Builders:** `GraphFrom[T]` starts a traversal at one node
  (`.Out("REL").Depth(1, 2).Run(ctx)`), and `VectorsHybrid[T]` runs a hybrid
  search (`.Text(q).Near(v).Run(ctx)`).
- **`EncodeRecord`/`DecodeRecord` and `EncodeField`/`DecodeField`** convert
  messages and rows following the column annotations. The closed `ErrorCode`
  enum and `Inspect` replace message matching.
- **`udbtest`:** an in-memory broker and the `conformance.RunTable` suite, which
  also runs against a live broker in CI.
- **Every RPC's metadata states its listener, scopes, credential types and
  retry rules** (`RPCInfo.Describe`, `DescribeRPC`).

**CLI**
- **`udb check`** gives one verdict and one exit code over the catalog lint, the
  policy lint and entity/policy coverage. New lints flag unknown projection
  option keys and `payload_fields`/`fts_columns` that name a missing, encrypted
  or PII column.
- **`udb policy diff|apply`** reconciles one tenant's policies from a file in a
  single transaction and refuses rules for another tenant. The comparison
  covers purpose, conditions and scopes. Removed rules are soft-deleted, and
  every replica reloads.
- **`udb identity diff|apply`** reconciles service-account grants from a file.
  It never moves a grant without `--allow-transfer` and never revokes one.
- **`udb data seed`** upserts seed rows through the broker.
- **`udb up`** applies a project's `udb.yaml` (policies, service accounts, seed
  data); `--dry-run` shows the differences only.
- **`udb authz check|explain`** asks the live policy engine for a decision and
  its diagnosis.
- **`udb catalog stage|activate|status`.**
- **`udb verify --live`** also reports delivery health: outbox backlog,
  durable-consumer lag and projection queue age.
- **`udb upgrade --check --from X`** lists the breaking changes between two
  versions that apply to your code (`--repo`) and data (`--dsn`).
- **`udb self verify|install`** checks or installs a release binary against the
  release's `manifest.json` and sha256. Release binaries now carry GitHub
  build-provenance attestations.
- **Operations:** `udb projection status|backfill`, `udb events tail --decode`,
  `udb resources list` and `udb gen edge A -[REL{props}]-> B`.
- **Typed projection options on `data_store`:** `payload_fields`,
  `fts_columns`, `fts_config` and `edge_source_*`/`edge_target_*`. A misspelled
  typed field fails the proto build.

### Changed

- **Go updates omit immutable tenant and project columns**, including fields
  whose column annotations or table security declare physical column aliases.
  Typed CAS and transaction updates no longer attempt to rewrite those columns.
- **Deleting an already soft-deleted row affects zero rows.** With
  `require_affected: 1`, the broker returns `UDB_NO_ROWS_AFFECTED`; typed Go
  `Delete` returns `ErrNotFound`.
- **A failed mutation inside a transaction keeps its own error** (code, reason
  and detail), instead of being re-wrapped as INTERNAL.
- **A plain `Select` on a table with PII columns no longer needs
  `udb:pii:read`.** The PII columns come back masked.
- **ForgotPassword and AdminResetPassword respect `UDB_OTP_COOLDOWN_SECONDS`.**
  During the cooldown, ForgotPassword sends no new code and answers exactly as
  for an unknown address.
- **The control-plane reload loop** re-reads everything only every 30 ticks.
- **`PutPolicy` is deprecated** in favour of `udb policy apply`.

### Breaking for callers

- **A value that cannot be decoded is now an error, not NULL.** The error is
  `UDB_DECODE_FAILED` and names the column. Code that treated NULL as "missing"
  for such columns now sees the error.
  - fix: report the column's SQL type; the error points at a broker defect, not a request error.
- **Writing the redaction placeholder back is refused.** A row read without the
  PII scope and written back unchanged now fails with `UDB_REDACTED_VALUE_WRITE`
  instead of overwriting the real value with `***MASKED***`.
  - detect: code: ***MASKED***
  - fix: read with the `udb:pii:read` scope before writing the row back, or leave masked columns out of the write.
- **A table with row-level security but no tenant column fails the build.**
  - fix: mark the tenant column with `tenant_column: true`, or drop `enable_rls`.
- **Reads without an explicit sort are ordered by primary key.** Code that
  relied on the previous, unspecified order sees a different order.
  - fix: pass an explicit sort when you need a specific order.
- **Transaction mutation failures keep their original gRPC code.** Code that
  matched `INTERNAL` for a failed transaction mutation now sees, for example,
  `ALREADY_EXISTS` or `FAILED_PRECONDITION`.
  - detect: code: codes.Internal
  - fix: branch on `ErrorDetail.reason` (Go: `udbclient.CodeOf(err)`) instead of the gRPC code.
- **Public auth RPCs share a per-client abuse budget per policy** (by default
  the public bootstrap limit, 60 per minute). Load tests that alternate
  between sibling RPCs, such as ForgotPassword and ResetPassword, from one
  address are throttled at the combined count.
  - detect: code: ForgotPassword
  - fix: raise `UDB_ABUSE_POLICY_<REF>` (for example `UDB_ABUSE_POLICY_AUTHN_PASSWORD_RESET_ABUSE`) for test environments.
- **`udb sdk generate` refuses a message stored in a non-JSON column.** Such
  fields were silently left out before.
  - fix: give the column `sql_type: "JSONB"`, or flatten the message into scalar fields.

## [0.5.28] - 2026-10-07

### Added

- **The embedding sidecar now ships a ready `udb.embedding.work.v1` consumer.**
  Projects no longer have to write one. Set
  `UDB_EMBEDDING_SIDECAR_MODE=consumer` on `sidecars/embedding`; the default,
  `http`, keeps the HTTP contract unchanged. In consumer mode the sidecar:
  - reads the topic in a Kafka consumer group;
  - groups work by tenant, project, provider, model, dimensions and endpoint,
    making one provider call per group with up to
    `UDB_EMBEDDING_BATCH_MAX_SIZE` inputs or after
    `UDB_EMBEDDING_BATCH_MAX_WAIT_MS`;
  - retries 408/425/429, 5xx and timeouts with bounded exponential backoff and
    jitter;
  - reports successes through `ReportEmbeddingBatch` and failures through
    `ReportEmbeddingFailure`, setting `retryable` on each failure;
  - commits offsets only after the reports are delivered, so delivery is
    at-least-once. Only a transient broker failure (unavailable or timeout)
    rewinds a window. When a tenant has no bearer token, or the broker refuses
    a report for a non-transient reason, the consumer logs the tenant, counts
    the items, skips them and commits past them, so one tenant never stalls a
    partition. The broker's retry sweep then re-sends or dead-letters that
    work.

  The broker connection is either plaintext to a loopback target or mTLS, and
  bearers are configured per tenant. The new dependencies (`kafka-python`,
  `udb-client`) are listed in `sidecars/embedding/requirements.txt`, which the
  image installs. Provider HTTP errors are now classified as retryable or
  permanent.

- **Qdrant projections can choose their point payload (`payload_fields`).**
  A Qdrant projection option `payload_fields` (comma list of field or column
  names) limits each projected point's payload to those fields plus the row
  identity (primary-key columns, any declared id field, the tenant column).
  The `_tenant_id`/`_project_id` scope stamps are always written and always
  win over a source column of the same name. A listed field the row lacks is
  simply absent. Array columns (JSONB arrays, `TEXT[]`/`UUID[]` read back as
  JSON arrays) stay JSON arrays in the payload, never stringified, so a Qdrant
  `match` filter on one element matches the point. Without the option the
  payload is the whole row, as before.
- **Hybrid vector search can use Postgres full-text search as its text leg.**
  When the Qdrant projection that fills a collection declares `fts_columns`
  (comma list; optional `fts_config`, default `simple`), `VectorHybridSearch`
  with a `text_query` runs Postgres full-text search (`to_tsvector` /
  `plainto_tsquery`, ranked by `ts_rank`) over the projection's source table,
  scoped to the verified tenant/project with the request's session settings
  installed, and excluding soft-deleted rows. It also runs the Qdrant kNN leg
  and fuses the two with weighted reciprocal-rank fusion (`k` = 60;
  `fusion_weights` are `[dense, text]`, uniform when unset). In this mode
  `fusion_strategy` is ignored: weighted RRF is always used. The tenant and
  project predicates cast the bound value to the column's declared type
  (for example `= $3::UUID`), so indexes on those columns stay usable. Text-only hits are fetched from
  Qdrant by point id under the same tenant and caller filter, and come back
  with their payloads. Without `fts_columns`, hybrid search is unchanged; no
  proto field was added. Encrypted columns are refused as `fts_columns`, and a
  collection whose projections declare `fts_columns` more than once is
  refused with `FAILED_PRECONDITION`.

- **`GraphQuery` takes a typed, tenant-scoped traversal (`traversal`).**
  The new `GraphQueryRequest.traversal` field (`GraphTraversal`, field 8)
  describes the walk instead of carrying Cypher. It has a start label and id,
  `relationship_types` (empty means any), a direction (outgoing, incoming or
  both), `min_depth`/`max_depth`, `node_labels`, `node_property_equals`,
  `relationship_property_equals`, `limit` and `return_relationships`. The
  broker builds parameterized Cypher in which every node and every
  relationship on each path must carry the caller's verified `_tenant_id` and
  `_project_id`. `relationship_property_equals` (for example `kind = "peer"`)
  is also applied to every relationship on the path. Labels, relationship
  types and property keys must be plain identifiers; anything else is
  refused with `INVALID_ARGUMENT`. All values are sent as parameters.
  `max_depth` above 4 is refused, and `limit` defaults to 100 and is capped
  at 1000. The query runs in a READ transaction and still needs the
  `graph.query` permission on the store. Because the broker writes the
  Cypher, a traversal does not need the raw-dispatch opt-out that free-text
  `query` needs in production. A request that sets both `traversal` and
  `query`, or has no verified tenant, is refused. Rows hold `labels`,
  `properties` and `depth`. With `return_relationships`, each row is one path
  and also holds `relationships`: type, properties, start id and end id.
- **Edge projections keep the row's columns on the relationship.** An
  edge-table graph projection (`edge_source_field`/`edge_target_field`) puts
  the row's other columns, such as `weight` or `kind`, on the relationship
  as properties. The broker's scope stamps are added to them. A traversal
  with `return_relationships` returns these properties.

### Fixed

- **A hard tenant purge now erases the tenant's Neo4j graph.** Both
  `PurgeTenant` and `AdminPurgeTenant` (HARD) now delete every node and
  relationship stamped with the tenant's `_tenant_id`. This covers every
  writable Neo4j instance configured for the default project or any
  registered project, plus the instances that the manifest's graph stores and
  projections name. Deletes run in batches of 1000, each batch in its own
  transaction, until none remain. Each instance is reported under `purged`
  (`schema` `graph:neo4j`) with node and relationship counts, and these
  counts are added to `total_deleted`. An instance that cannot be purged is
  reported under `excluded` with the reason. Before this, the tenant's graph
  records were left in place.

## [0.5.27] - 2026-10-06

### Added

- **Compare-and-swap Update/Delete can be keyed by a declared unique key.**
  A conditional (`expected`) Update or Delete — unary and in BeginTx — no
  longer requires the filter to pin the primary key: when it pins every
  column of a declared, non-partial unique index by equality, that row is
  locked and asserted instead. Partial and non-unique indexes never key a
  compare-and-swap; a filter pinning neither key is refused with
  `FAILED_PRECONDITION` ("conditional mutation requires an equality filter on
  every primary-key column or on every column of a declared unique key").
  Opaque-revision preconditions remain primary-key only.

### Fixed

- **Array columns of the remaining element types were unwritable.** 0.5.26
  typed uuid / integer / float / bool / timestamptz arrays, but a `DATE[]`
  (or `TIME[]`, `INET[]`, …) value still reached PostgreSQL as `text[]`
  ("column … is of type date[] but expression is of type text[]") on the
  BeginTx / planner Upsert and Update paths. Array placeholders now carry the
  declared array cast (`$n::DATE[]`) on every write path, so the element
  conversion applies for any element type.
- **Temporal array columns could not be read.** A Select returning a
  `DATE[]`, `TIMESTAMPTZ[]`, `TIMESTAMP[]` or `TIME[]` column failed with an
  INTERNAL "array decode failed" because the decoder fell back to `TEXT[]`.
  They now decode element-wise, rendered exactly like their scalar columns.
- **Stable public session id.** `LoginResponse`, `RefreshTokenResponse` and
  `ValidateTokenResponse` carry a new `session_public_id` (`sesspub_…`): a
  non-secret id of the login session, identical for the login token and every
  token refreshed from it. `session_id` keeps its meaning (the session handle,
  a credential); use `session_public_id` to recognise a device's session
  across refreshes. Additive field — existing clients are unaffected.
- **ValidateToken dropped the session id and expiry of a JWT.** For a
  login-minted access token it returned an empty `session_id` and no
  `expires_at` (IntrospectToken reported both), so a caller could not tie a
  token back to the session login returned. It now reports the `sess_…`
  handle carried in the token and the token's expiry.
- The SDK benchmark seeds its saga fixture into the unified saga relation
  (`udb_system.udb_saga_coordinator`).

## [0.5.26] - 2026-10-06

Completes the 2026-10-05 enterprise-readiness audit. The 0.5.24 fixes were
correct units with no test across the seam (served RPC → worker → store →
tenant-scoped read); this release finishes the fixes that stopped short and
adds the seam tests, so a fix counts only when a served or worker test proves
it on a real backend.

### Security

- **Raw dispatch: an escaped `compiler_mediated` key skipped the strip**
  and was honoured by the Cassandra/ClickHouse executors. The spec is now
  decoded before the marker is removed.
- **Raw Neo4j writes accepted a caller-chosen scope** (write into another
  tenant's graph). The broker replaces it with the verified scope.
- **CAS revealed another tenant's row** on tables whose key includes the tenant
  column. The locked-row lookup always binds the verified tenant/project.
- Batch items (BatchSelect, BatchUpsert, VectorBatchUpsert) refuse the `"*"`
  message type; the typed-relational backend guard resolves `backend:instance`
  selectors (`mysql:reporting` was admitted as Postgres); IR compilers for
  qdrant, weaviate, pinecone, azureblob and gcs fail closed on an empty tenant;
  Cassandra `{table, rows}` writes are stamped with the verified scope.
- Unknown read-fence keys fail closed in every system store, not only Postgres.
- Weaviate search refuses classes whose scope properties use word tokenization
  (`acme` would match `acme-eu`).

### Fixed

- **Outbox events silently lost their fields.** An EnqueueOutboxEvent /
  BeginTx `enqueue_outbox_event` payload with event fields flat beside the
  envelope keys was accepted, then delivered with `"payload":{}` because CDC
  drops keys outside the EventEnvelope schema. Ingress now refuses such keys
  with INVALID_ARGUMENT naming them; event fields belong under `payload`.
- **JSONB arrays were unwritable through Upsert.** A non-empty array of
  numbers or strings bound for a JSONB column was sent as a Postgres array
  under a `::jsonb` cast (42846). Such arrays now bind as JSON.
- **Object projections to MinIO never applied.** Projection targets normalize
  `minio` to `s3`, but the env-configured MinIO instance registers as
  `minio:<name>`, so every object projection failed with "backend instance
  's3:default' is not configured". The target now resolves through the
  S3-compatible alias.
- **Typed array columns were unwritable.** A `UUID[]` / `TIMESTAMPTZ[]` value
  was bound as `text[]` ("is of type uuid[] but expression is of type text[]")
  on both write paths (BeginTx/Update planner bind and the bridged Upsert
  emitter), and a NULL array bound a scalar-typed NULL. Array values now bind
  by element type and cast to the declared array type.
- **HA: a second replica crashed on startup.** System-store DDL raced the first
  replica (`relation "outbox_events" already exists`) and tripped the outbox
  assertion. All startup DDL runs under the startup advisory lock; the outbox
  `headers` column is added on cold starts; the XA HA compose orders B after A.
- **Vector routes were memory-only.** EnsureResource routes persist in
  `udb_system.udb_vector_resource_routes`; tenant purge covers persisted routes
  and asset EMBED collections; asset EMBED point ids are tenant-prefixed.
- **Projection ordering.** Tasks carry a `row_revision`; a row's tasks apply in
  revision order with at most one in flight (Postgres ledger). Other ledgers
  refuse ordering-dependent keyed tasks with a named reason.
- CDC/projection carry the exact stored ciphertext on Update; Redis projection
  deletes by exact key; LiveQuery refuses with `Unavailable` when the journal
  is unreadable instead of silently serving a snapshot.
- Neo4j create/upsert report server counts; edge endpoint labels derive from
  the manifest; uniqueness is tenant-composite.
- BeginTx refuses a per-mutation `idempotency_key` instead of ignoring it; a
  failed cache invalidation retries by exact key; authz policy `domain` is
  stored normalized; `authz seed --emit` ids match the stored ids.
- Tenant suspension reaches other replicas within ~1s (Postgres notify);
  singleton workers (CDC tailers, projection, reconciliation, asset trigger)
  check their lease fence; hybrid-search fallbacks are a Prometheus counter
  (`udb_vector_hybrid_fallback_total`).
- Native control-plane services are mounted from one function shared by
  `serve()` and the tests.

### Tests

- Service-caller conformance: every service-callable native method, through
  the real credential + method-security layers, with an exchanged bearer and
  with the raw API key.
- Served seam tests for the data plane (default-deny harness), authz admin,
  vectors (Qdrant/Weaviate/ES/Pinecone stub), projection (Qdrant/MinIO/Mongo/
  Redis/ClickHouse), CDC tail, LiveQuery on a non-leader, webhook and
  notification HTTP delivery, store RPCs (Mongo/Neo4j/Cassandra/Redis/MinIO),
  storage, native workers, sagas, lease fencing, health degradation.
- A live test whose backend DSN is missing now FAILS in the CI live lane
  instead of skipping. The native live step publishes backend DSNs as
  `UDB_LIVE_*` aliases.

### Documentation

- Asset EMBED is described as a metadata feature hash, not a content
  embedding; `UDB_XA_MYSQL_MIRROR_INSTANCES` documented.

## [0.5.25] - 2026-10-06

### Fixed

- **Services could not call most native methods.** A bearer exchanged from an
  API key (`Authenticate{api_key}`) was classified `API_KEY`, which almost no
  native method accepted, so a service following the documented path was
  denied (`reason=credential_type`) on Lock, Config `EvaluateFlags`, Authn
  `CreateUser`, Authz `PutRoleBinding` and more. Now:
  - a raw service API key and the bearer it is exchanged for are one
    SERVICE_ACCOUNT principal: a method that admits either admits both
    (Storage declared only `API_KEY`; most services only `SERVICE_ACCOUNT`);
  - `account_kind` and `acr` survive the server's preresolved-credential path
    (they were dropped, so classification only worked in unit tests), and the
    two credential classifiers are now one;
  - about 130 service-callable native methods allow SERVICE_ACCOUNT (Lock,
    Config reads, Scheduler, Search, Workflow, Metering, Embedding, Vault
    secret/crypto, LiveQuery, Storage, Cache data ops, Notification send /
    delivery report, Asset pipeline, Authz `Authorize`/`CheckAccess`/
    `PutRoleBinding`, Authn user/session/OTP/`IntrospectToken`, SCIM,
    `GetTenant`, WebRTC room orchestration). Administrative writes stay
    human-only;
  - `CreateUser`/`UpdateUser`/`ChangeUserStatus` accept the method's own
    descriptor scope (they also demanded an `authn.user.*` scope a service
    grant could not carry);
  - scope checks are case-insensitive, and a scope denial names the scope the
    method needs instead of always `udb:admin`.
- **Native admin mutations were denied for every non-admin once any policy
  existed.** CreateUser / UpdateUser / ChangeUserStatus / AdminResetPassword
  consult the authz engine and are meant to refuse only on an EXPLICIT matched
  Deny, but they treated the default-deny's evaluated candidates as a match.
  A default-deny now falls through to the method-scope authorization; an
  explicit Deny or an engine error still refuses.
- **API-key and session events had no envelope tenant.** `udb.apikey.revoked`
  / `updated` and `udb.authn.session.revoked` were emitted with an empty
  tenant, so CDC tenant-scope validation rejected them. They now carry the
  key's / caller's tenant.
- **14 data-plane actions could not be granted.** `udb authz seed` rejected
  PublishCDC, EnqueueOutboxEvent, the vector and object RPCs, the typed store
  tokens (`cache.*`, `document.*`, `graph.*`, `timeseries.*`,
  `analytical.query`) and `CreateMaterializedView`. The Casbin deny message
  names the exact `--action` to seed.
- **SDK streams were cut off by the call timeout** (Go, Python, Java, C#, PHP,
  TypeScript). Server and bidi streams (LiveQuery, PublishCDC, Signal) no
  longer inherit the default deadline; a per-call deadline is still honored.
- **TS/Python API-key sessions died after ~15 minutes.** The key was discarded
  after the exchange and the bearer has no refresh token. The SDKs keep the key
  privately and re-exchange before expiry, falling back to raw `x-api-key`.
- **Container paths.** `udb manifest-export` accepts `UDB_MANIFEST_EXPORT_PATH=-`;
  `udb authz seed --emit` writes before seeding (and `--emit -` returns the
  policies); the image creates `db_ops`, `audit` and `run` dirs under
  `/var/lib/udb` and sets `UDB_DB_OPS_ROOT`; the audit file sink creates its
  directory; the image exposes 50061/50071.
- **Preflight** flags a missing `UDB_JWT_PRIVATE_KEY` (Authenticate issues no
  token), a session-secret-derived API-key hash secret (rotating it invalidates
  every key), and an unexposed WebRTC listener.

### Security

- **Casbin object globs over-matched.** Allow policies were matched with
  `keyMatch2`, an unescaped regex: `acme.hr.v1.*` also granted
  `acme.hr.v10.Secret`, and every `.` matched any character, while the same
  text as an explicit deny did not. Allow and deny now share one matcher
  (`udbMatch`): exact, `*`, or a `pkg.*` package glob with literal dots.
  Path-style objects containing `/` keep `keyMatch2`.
- **A policy on the object `message` acted like `*`.** Every data request
  carried the generic `message` resource type as a match candidate. It is no
  longer a selector.

### Documentation

- Service auth (both key forms, per-method scopes; `udb:<svc>:*` does not
  match), PublishCDC prerequisites (Kafka, `udb:cdc:read`, per-topic Casbin
  rule), the migrate → StageCatalog → ActivateCatalog step, and corrected
  container port / socket / audit-path examples.

## [0.5.24] - 2026-10-05

A security and correctness release. A full audit of the native features found
that the same defect recurred across the codebase: every unit was correct and
unit-tested, but nothing tested the whole path from a served request through
the worker to the store and back as a tenant-scoped read. This release fixes
what that audit found and adds the seam tests that were missing.

### Security

- **Upsert could move another tenant's row into the caller's tenant.** The
  conflict update had no tenant guard and rewrote the tenant column; Postgres
  RLS does not stop a table owner. Every upsert (planner, Postgres/MySQL/SQLite/
  MSSQL IR, BeginTx) now updates only a row in the caller's own tenant/project,
  never rewrites those columns, and a blocked conflict returns
  `FAILED_PRECONDITION` instead of success.
- **A `"*"` message type skipped data-plane authorization.** Data and store
  RPCs now reject it; control RPCs use a separate internal gate. Typed store RPCs
  authorize the collection they actually execute.
- **BeginTx and PutObject were not authorized per resource.** BeginTx now
  authorizes every streamed mutation before applying any; PutObject authorizes
  its bucket.
- **Select fell back to unscoped SQL** for filters the IR could not compile
  (`$contains`, `$has_key`, …) or with the bridged emitter off. The fallback now
  binds the verified tenant/project.
- **CAS and BulkCas read locked rows by primary key only** — a cross-tenant
  existence/value oracle. Locked reads are tenant-scoped; BulkCas no longer
  reports `changed` for a zero-row update.
- **Encrypted and PII columns left the database in plaintext** through CDC
  events and projections, and **Update wrote encrypted columns in plaintext**.
  Every write path now encrypts (and refreshes blind-index tokens) before
  binding, and CDC/projections receive the stored ciphertext with manifest
  redaction applied. Update no longer projects `***MASKED***` placeholders.
- **Vector search tenant filters could be bypassed** on Elasticsearch, Weaviate
  and Pinecone (a `must` object instead of an array; Pinecone `any`). The scope
  now always wraps the caller filter; system (`_`-prefixed) keys are rejected;
  untranslatable clauses fail instead of being dropped.
- **Embedding and projected vector points collided across tenants** (bare row
  ids). Ids are tenant/project-scoped; Weaviate isolation fields use exact-match
  tokenization; Pinecone uses project namespaces plus a collection filter.
- **Projections to Mongo, S3 and Redis were unscoped** (0.5.23 fixed only Qdrant
  and Neo4j); Redis deletes could wildcard across tenants. All projection targets
  are now scoped, and deletes carry the verified tenant.
- **Raw dispatch to S3/Redis/Memcached accepted caller-chosen keys** and could
  set `compiler_mediated` to unlock DDL. Keys are forced under the caller's
  tenant prefix and the marker is stripped. Non-SQL IR compilers fail closed on
  an empty tenant.
- **Authz:** PutAuthzPolicy enforces the tenant boundary; allow rules honor
  project scope; CheckAccess ignores caller-supplied roles and identities;
  `UDB_ABAC_DEFAULT_ALLOW` is refused in production; SAML test mode is refused in
  production; a policy snapshot older than `UDB_AUTHZ_SNAPSHOT_MAX_STALENESS_SECS`
  fails closed.
- **GraphQuery could run writes** under a read permission — it is now read-only.
- **The TURN secret fell back to the data-at-rest master key.** Production now
  requires an explicit `UDB_TURN_SECRET`.
- **Tenant suspension was per-process memory**; the gate now reads the tenant row
  (5 s cache), so every replica enforces it.
- **A hard tenant purge left every vector behind** (with embedding chunk text);
  admin and self-service purges now delete the tenant's vectors first.

### Fixed

- Fixed `PauseCdc` SQL while retaining tenant/project ownership checks; SDK
  benchmarks now register their owned control slot before reading its status.
- Restored references to shared system roles only after verifying their live
  global provenance. Cross-tenant role references still fail and roll back.
- Seeded SDK policy fixtures after governance setup in the authenticated project,
  and kept PHP broker-policy seeds independent of failed authz-policy seeds.
- Updated the HA CDC smoke to recognize unique broker process identities.
- Added a CI candidate benchmark lane for the complete SDK surface before release.
- Restored the browser playground build by sharing Neo4j label resolution with
  the portable compiler; CI now tests the portable crate and the built WASM.
- Rebound served auth-test tenant gates to each test's live Postgres pool,
  preventing a previous Tokio runtime's closed pool from rejecting valid grants.
- Configured durable Postgres audit storage and sessions for HA/CDC smoke brokers.
- Preserved HA diagnostics and stopped each smoke stack before starting the next,
  preventing fixed host ports from colliding between smoke scenarios.
- Provisioned benchmark buckets with the pinned MinIO container's bundled client,
  replacing the retired client download endpoint.
- Allowed backend provisioning recovery for older releases while keeping their
  SDK and protobuf benchmark harness pinned to the released tag.
- Allowed npm publishing recovery from immutable release tags and added an
  authenticated-account diagnostic for publishing permission failures.
- Replaced the retired OpenAI Assistants publisher with downloadable Responses
  API profiles, verified against the API when credentials are configured.

- **Workflows were marked COMPLETED on a timer**, whether or not any step ran.
  Steps now complete only on `AckWorkflowStep`; no ack within the step timeout
  takes the timeout/compensation path. New event `udb.workflow.step.dispatched.v1`.
- **Saga crash recovery read a different table than the data plane wrote**, so a
  crashed cross-backend transaction was never compensated. One relation now, with
  per-node ownership so a restart no longer marks a peer's sagas indeterminate; a
  failed `saga_begin` aborts the request.
- **The projection write path filed tasks under the tenant id**; projection tasks
  stuck IN_PROGRESS forever; older tasks could overwrite newer ones. Workers now
  reclaim expired leases, retry completion, and skip superseded tasks.
- **Read fences cleared on unknown task keys** — they now stay closed.
- **LiveQuery was silent on non-leader replicas** — every replica now tails the
  shared CDC journal.
- **Webhooks:** a new endpoint no longer receives the tenant's entire history; an
  undecryptable signing secret dead-letters instead of signing with ciphertext.
- **Typed document/time-series/analytical RPCs** now go through the tenant-scoped
  IR; Neo4j/ClickHouse/Cassandra report real affected-row counts; Cassandra
  accepts `{table, rows}` time-series writes.
- **Neo4j:** IR, projection and DDL share one label resolver; uniqueness is
  `(id, _tenant_id, _project_id)` instead of a global id.
- **ClickHouse** reads use `FINAL` on Replacing/Collapsing engines; projections
  refuse deletes unless the target is declared `append_only`, and `udb lint`
  says so.
- **Multi-process HA:** the startup-lock loser now waits instead of exiting, and
  artifact apply runs under the lock. Leader-only workers check their lease
  fencing token before acting; audit degradation now marks the gRPC health probe
  NOT_SERVING.
- **Storage:** the orphan reaper can no longer delete a file finalized mid-sweep;
  soft delete records failed byte deletes; the PutObject fallback is found by
  finalize; quota is reserved at upload-URL time; cache byte budgets are atomic.
- Scheduler jobs are isolated per job; notifications with no provider fail
  instead of staying PENDING forever; lock expiry covers every project; keyset
  pagination handles NULL sort keys; upserting onto a soft-deleted key revives it;
  the read cache key includes the project.
- The `data_plane_live` suite (idempotency, soft delete, CAS, BulkCas, lock
  fencing, BeginTx) now actually runs in CI.

### Added

- `CompleteMultipartUpload` / `AbortMultipartUpload` (S3/MinIO) — multipart
  uploads could previously be started but never finished.
- `AckWorkflowStep`.
- Seam tests that go write → worker → store → tenant-scoped read for projection,
  plus served deny-path authz tests.

### Changed — read before upgrading

- Projected Qdrant point ids, Redis keys and S3 keys are tenant-scoped, and
  embedding/Pinecone ids changed: records projected or embedded before this
  release need a replay or re-embed.
- `RegisterUpload` requires `size_bytes` when a tenant quota is configured.
- A migration-approval quorum of 2+ now requires per-approver keys
  (`UDB_APPROVAL_APPROVER_KEYS`).
- BeginTx 2PC enrolls a MySQL instance only when it is listed in
  `UDB_XA_MYSQL_MIRROR_INSTANCES`.
- `GetExecutorPerformance` / `GetReconciliationAnalytics` return
  `FAILED_PRECONDITION` ("not collected") instead of empty; `JoinSession` fails
  with `SFU_NOT_AVAILABLE` in builds without the `webrtc` feature.
- Compliance evidence export runs only with
  `UDB_COMPLIANCE_EVIDENCE_EXPORT_ENABLED=true`.
- New settings: `UDB_STARTUP_LOCK_WAIT_SECS`, `UDB_NODE_ID`,
  `UDB_SAGA_STALE_THRESHOLD_SECONDS`, `UDB_AUDIT_DEGRADED_HEALTH_WINDOW_SECS`,
  `UDB_PROJECTION_TASK_LEASE_SECS`, `UDB_NOTIFICATION_NO_PROVIDER_GRACE_SECS`,
  `UDB_AUTHZ_SNAPSHOT_MAX_STALENESS_SECS`, `UDB_TURN_SECRET`.

## [0.5.23] - 2026-10-05

Tenant scoping for projected vector and graph records, projected graph edges,
a `udb lint` that rejects backends UDB cannot run, and a relational read
contract that finally says which field is the data. Adds `udb auth role` for
binding users and service accounts to data-plane roles, and proves the Go SDK on
Go 1.27.

### Fixed

- **A relational read could return the right number of records with nothing in
  them.** `RecordSet` carries a page in two parallel fields: `records_json` (the
  records) and `rows` (a compatibility field the broker emits EMPTY). Nothing in
  the proto marked the difference, so reading `rows[i].fields` compiled,
  type-checked, returned the correct record COUNT, and yielded no data — a
  populated table read back as a page of empty entities with no error raised
  anywhere.

  Six SDKs already read `records_json`. The 0.5.21 Rust client read `rows`, and
  its examples counted `set.rows.len()` — the one accessor that still returns the
  right answer when the defect is present.

  The contract now states which field is canonical, `Row` is marked
  compatibility-only, and the Rust client has a supported decoder.

- **A cached read and an uncached read of the same query returned different
  shapes.** `cached_record_set` rebuilt populated `rows` from the cached blobs
  while the relational path left them empty, so a client written against a warm
  cache — or a test fake that mimicked one — passed consistently and then read
  empty records in production the moment the cache missed.

  Both paths now emit the same shape. The population was removed rather than
  added to the other path because it is lossy by construction: rebuilding those
  maps goes through `google.protobuf.Value`, whose only numeric kind is a double,
  so every integer past 2^53 was silently rounded and any value that failed to
  convert was dropped from the map entirely.

- **The Go client skipped an empty record and decoded a compatibility-only page
  as "no rows".** `decodeRecordSet` `continue`d past a zero-length record body (a
  short page beside a full `TotalCount`) and returned zero rows for a set that
  carried `rows` but no `records_json`. Both are now errors that name the record.
  The Python billing example's `record_count`/`records_contain` and the C#
  reporting example fell back to the compatibility `rows` the same way; they read
  `records_json` only.

- **`SelectV2` silently dropped records it could not parse.** The columnar
  encoder used `filter_map(...ok())`, so a malformed record left the batch SHORT
  while `total_count` still reported the full number — a truncated result that
  reads as a complete one. It now fails the call and names the offending record.

- **Projected vector points were invisible to every tenant-scoped search.**
  `VectorSearch` ANDs `_tenant_id` and `_project_id` into every filter, but the
  projection worker wrote the source row as the point payload unchanged — no
  `_tenant_id`, no `_project_id` — so a point projected from a canonical table
  could never match. The worker now stamps both: the tenant from the row's own
  tenant column (the planner already refuses an upsert whose tenant column
  differs from the caller's verified tenant, and replay reads the same column
  back, so the live and replayed stamps agree), the project from the task.

  The write path was also filing every projection task under the caller's
  TENANT id in the `project_id` slot. The worker validates and routes a task by
  that value, so tasks failed catalog validation unless the tenant id happened
  to equal the project key. Tasks now carry the writer's project (empty resolves
  to the default project, as catalog lookup does).

- **Graph edges were never projected.** `GraphStoreOptions.edge_source_field` /
  `edge_target_field` were parsed into the manifest and then read by nothing:
  an edge store's rows became lone nodes. A graph store naming both fields now
  projects one relationship per row (the store label is the relationship type),
  through new Neo4j `upsert_edge` / `delete_edge` operations. Both endpoints must
  exist inside the edge's own tenant/project, so an edge cannot join two
  tenants' nodes; a missing endpoint fails the task so it retries once the node
  projection lands, instead of the old relationship write's silent
  `affected_rows: 1`. When a row's endpoints change, the edge to the old
  endpoints is removed in the same statement.

- **The graph store's tenant field was not enforced.** `tenant_field` only
  reached the bootstrap index. Projected nodes were MERGEd and deleted on `{id}`
  alone, so two tenants' rows sharing an id collapsed into one node, and a
  projected delete could remove another tenant's node. Nodes are now keyed on
  `{id, _tenant_id, _project_id}` (the key the IR compiler already wrote) with the
  tenant read from the declared `tenant_field`, falling back to the table's
  tenant column. A node written before this release, with neither property, is
  adopted into its scope on its next write, in the same transaction, rather than
  duplicated against the unique-`id` constraint. The bootstrap also indexes
  `(_tenant_id, _project_id)`.

- **`udb lint` accepted backends UDB cannot run.** The proto enums name more
  backends than the runtime has (MILVUS, PGVECTOR, OPENSEARCH, MEMGRAPH,
  ARANGODB, DYNAMODB, COSMOSDB, TIMESCALEDB, INFLUXDB, BIGTABLE, …).
  `from_store_kind` fell back to the store kind's default for an unrecognised
  name, so a Milvus store linted as Qdrant (and was provisioned as one), and the
  only rejected state was unreachable for any known backend. Lint now resolves
  the name on its own: unknown → error, compiled out of this binary → warning;
  only an empty or `UNSPECIFIED` backend selects the default. A second rule
  rejects projections the projection worker cannot write (weaviate, pinecone,
  elasticsearch, …), which used to dead-letter every write at runtime.
  `STORAGE_BACKEND_AZURE_BLOB` (`azure_blob`) was also missing from the
  resolver and silently routed to MinIO; it now resolves to Azure Blob.

- **udb's own native tables shared migration orders**, which put three warnings
  in every application's `udb lint` and `serve` log: `api_keys` /
  `webauthn_credentials` (4), `api_key_usages` / `webauthn_challenges` (5), and
  `notification_templates` / `notifications` (1). `webauthn_credentials` and
  `webauthn_challenges` move to 8 and 9, `notifications` to 5; no foreign-key
  order changes. A test now fails if the embedded native catalog reintroduces a
  shared order.

- **Three webhook errors printed a literal `{err}`.** Create, update and delete
  endpoint failures at transaction begin used `{{err}}`, an escaped brace, so
  the cause was dropped from the message.

### Added

- **`udb auth role` can now bind users and service accounts to data-plane roles.**
  `udb authz seed`, its help, the docs and the skill all told operators to run
  `udb auth role bind --principal <id> --role <role> --tenant <uuid>`, but no
  parser accepted those flags, and the only working form (`--user` + a role
  UUID, via AssignRole) needed a Role row that `authz seed` never creates.
  `role bind --principal` now calls PutRoleBinding, the binding the enforcer
  matches seeded policies against, with the bare role code (a `role:` prefix
  is rejected with the right spelling). New verbs: `role unbind` (re-puts the
  binding expired, which the enforcer snapshot drops; there is no
  delete-binding RPC), `role create`, `role list`, `role assignments`. The
  `--user <id> --role <uuid>` form still works.

- **Go SDK: supported on Go 1.22 through 1.27.** CI now vets, builds and runs the
  full Go SDK test suite on Go 1.27 as well as on the 1.22 `go.mod` floor, and
  vets the native-services Go example, whose `go.sum` was missing the
  `genproto/googleapis/api` entry and had stopped building on any toolchain.

- **`Records` / `Record` in the Rust client** — the supported way to read a
  relational result. `Records::decode` reads `records_json`, and
  `UdbClient::select_records` does the call and the decode in one step.

  It fails closed rather than returning a plausible page: a set carrying
  compatibility `rows` with no canonical records is an error, not an empty
  result; misaligned `record_revisions` are rejected rather than attaching a
  record's CAS token to a different record; a malformed or non-object record body
  names its index.

  Integers stay exact. Values are decoded with `serde_json`, whose `Number` holds
  `i64`/`u64` natively, so a `BIGINT` of `9007199254740993` survives. Typed
  accessors (`i64`, `u64`, `i32`, `str`, `bool`, `bytes`, `timestamp`, `object`,
  `array`) reject fractional, out-of-range, and wrong-kind values instead of
  truncating or zeroing, and distinguish an absent column from a NULL one.

- **`udb-client` re-exports `prost`, `prost_types`, `tonic`, and `serde_json`.**
  The public API is made of those crates' types — `UpsertRequest.payload` is a
  `prost_types::Struct`, every failure carries a `tonic::Status` — so without
  re-exports a consumer had to discover which versions the SDK resolved and add
  matching dependencies by hand. Naming them through `udb_client::` always works.

- **Two consumer crates in CI, asserting opposite directions.**
  `sdk/rust-consumer-check` brings its own prost/tonic (so a version-identity
  break fails the build); the new `sdk/rust-reexport-check` brings NOTHING and
  reaches everything through the re-exports (so a hidden direct dependency fails
  the build). The second also asserts on the exact served `RecordSet` shape.

  Neither could have existed before: every prior SDK check ran with `udb-client`
  as the ROOT crate, where nothing conflicts and the compatibility field is never
  exercised against real bytes.

### Changed

- **MinIO images: `minio/minio` and `minio/mc` are no longer published**, on
  Docker Hub or Quay, so every compose file, the CI backend action and the
  `udb init`/scaffold templates referenced images that no longer pull — the live
  native-services CI job could not start its stack. They now use
  `cgr.dev/chainguard/minio` (MinIO server plus `mc`, so the `mc ready`
  healthchecks and bucket bootstrap sidecars are unchanged); CI pins it by
  digest.

- `RecordSet.records_json` is documented as CANONICAL and `RecordSet.rows` /
  `Row.fields` as compatibility-only, deprecated for reads. `rows` is retained,
  and still emitted with one empty entry per record, so its LENGTH stays
  meaningful and existing decoders keep working.

- `UpsertRequest` and `Mutation` now document that `payload` takes precedence
  over `record_json` when both are set — previously undocumented, and silent.
  They also document that `payload` cannot carry an integer beyond 2^53 and
  fails closed for integer columns, with the decimal-string form as the escape
  hatch.

- The Rust and Go `select` examples read a real value instead of counting rows.
  A count is the assertion that survives this class of defect, which is why both
  examples looked correct while the Rust client returned nothing.

## [0.5.22] - 2026-08-26

A single-purpose release: the Rust client shipped in 0.5.21 could not be used by
the consumers it was written for. If you do not depend on `udb-client`, nothing
here changes for you.

### Fixed

- **`udb-client` 0.5.21 was undependable from any crate on current prost.** The
  0.5.21 manifest pinned tonic 0.12 / prost 0.13 to match the broker's own pins.
  That reasoning only helps someone linking a gRPC *server* beside its client,
  and it penalises the ordinary consumer, who is on prost 0.14.

  `UpsertRequest.payload` and `.expected` are `Option<prost_types::Struct>`, so
  the split landed squarely on the main write path: such a consumer could not
  send a payload or express a compare-and-swap at all. The compiler error names
  two paths that look identical, because both types are called
  `prost_types::Struct` — they simply come from different crate versions.

  `udb-client` now tracks tonic 0.14 / prost 0.14. It is a separate artifact with
  separate consumers, and it follows the ecosystem rather than the broker.

  **The broker is untouched.** `sdk/rust` is excluded from the broker workspace,
  so the broker keeps its own tonic 0.12 with no feature unification between the
  two. That isolation is what lets the client move independently.

  **Upgrading:** depend on `udb-client = "0.5.22"` and on `tonic = "0.14"` /
  `prost-types = "0.14"` as ordinary dependencies. If you pinned `tonic =
  "=0.12.3"` to work around 0.5.21, drop the pin. 0.5.21 remains published —
  crates.io versions are immutable, and yanking hides rather than deletes.

### Added

- **A consumer crate that would have caught it.** Every check `udb-client` had —
  unit tests, clippy, fmt, even the standalone build of the packaged crate — ran
  with `udb-client` as the *root* crate, where prost resolves once and nothing can
  conflict. The defect only exists when it is a *dependency* beside a different
  prost, and no such consumer existed in this repo.

  `sdk/rust-consumer-check/` is that consumer: a crate declaring its own
  `prost-types` and `tonic`, exercising both across the SDK's public API. Every
  assertion is the compiler's. It runs in the rust-sdk CI job, so a future drift
  between these pins and the ecosystem fails the build rather than the user.

### Changed

- The path case-collision guard added in 0.5.21 is now registered in the workflow
  posture tables, so editing it re-triggers the workflow lint and removing it
  fails the build. Without that registration the guard protecting every future tag
  could have been deleted silently.

## [0.5.21] - 2026-08-24

The release that made the repository fetchable again, closed the event-loss window
across the native services, and added a Rust client.

Two things here need a decision before you upgrade: the C# namespaces changed
(breaking, see **Changed**), and the tenant purge event dropped two fields.

### Fixed

- **The repository root could not be fetched as a Go module.** Two tracked
  directories differed only in case — `sdk/csharp/gen/Udb` and
  `sdk/csharp/gen/udb` — because protoc derives the C# output directory from
  `option csharp_namespace`, and that option was split across two casings in the
  proto tree. `golang.org/x/mod/zip` refuses to build a module zip whose file set
  cannot be extracted on a case-insensitive filesystem, so every
  `go install github.com/fahara02/udb@vX` failed at zip creation.

  `github.com/fahara02/udb/sdk/go` was never affected, and the CLI's supported
  channel is the release binary, so this blocked exactly one thing: fetching the
  repo root as a Go module.

  The defect was invisible to anyone developing on Windows or macOS — those
  filesystems collapse both index paths into one physical directory and report a
  clean working tree — and invisible to CI, which checks out on Linux where both
  directories coexist happily and never fetches the root module.

  **Earlier tags cannot be repaired.** The Go module proxy caches immutably, so
  every 0.5.x tag before this one stays broken permanently. This release is the
  fix.

- **Native events could be lost after the write they announce had committed.**
  Across tenant, search, webhook, vault, lock, config, backup, metering,
  analytics and embedding, an entity write and its outbox event were separate
  statements: the row committed, the event insert failed, and nothing re-derived
  it. Downstream consumers never learned about state this broker had made
  durable.

  Every call site with a durable Postgres write now commits the write and its
  event in one transaction. Where the write goes through the dispatch layer, a
  dual path co-commits on Postgres and keeps the previous behaviour on every
  other backend, so no RPC was narrowed to Postgres to get this.

  Worst case closed: `PurgeTenant` could erase a tenant while the announcement of
  it vanished. `UpdateTenant` could make a SUSPENDED transition durable while
  consumers kept treating the tenant as ACTIVE.

  Sites that cannot be atomic are documented as such in the code rather than left
  looking like oversights: audits of reads and of pure crypto operations have no
  durable write to join, cache and vector-engine writes are not Postgres, metering
  rollups are derived and recomputable, and the multi-step document ingest has no
  single transaction spanning it.

- **The Go SDK discarded rotated refresh tokens.** `TokenManager.doRefresh`
  copied the access token and expiry but never `resp.GetRefreshToken()`. The
  broker's refresh token is single-use and rotated atomically on every success,
  so a long-running service authenticated, refreshed once, then failed with
  `Unauthenticated: invalid credential` at its second refresh boundary — often a
  day later, far from the cause.

- **The Python SDK could not express a compare-and-swap.** `UpsertRequest` has an
  `expected` precondition the broker enforces under the row lock, but neither the
  sync nor the async `upsert()` accepted or sent it; it was reachable only by
  hand-building the request. All three entry points now accept and forward it.

- **`Principal.attributes` was always empty.** A declared proto field returned an
  empty map on every authentication path while user records carried a profile
  document, so a downstream service could not bind an authenticated human to a
  reviewed identity attribute without a second registry. The passkey path — the
  one that has the user record — now projects those attributes, redacted, with
  only scalar leaves. Paths with no user record (service-account tokens,
  external-IdP mapping, JWT claims) legitimately have nothing to project.

- **A live object-storage test verified nothing, anywhere.** It was gated on an
  environment variable no workflow set, so it returned immediately while looking
  like coverage. It now exercises empty, single-part, boundary and multi-part
  uploads against the live MinIO service.

- **Operator-facing failure messages had wrapped lines collapse into whitespace
  gaps.** Eight messages an operator reads during an outage carried a
  twenty-to-forty space gap mid-sentence, and one split a single log event across
  three lines. Includes the catalog refusals, the audit-sink degradation warning,
  the outbox and webhook-journal loss errors, and the emergency-auto-alter remedy.

### Changed

- **BREAKING (C# SDK): generated namespaces are now PascalCase throughout.**
  Namespaces that began `udb.core.…` are now `Udb.Core.…`, so the whole SDK sits
  under one `Udb.*` root. `using` statements referencing the old lowercase form
  must be updated — for example `using AuthnV1 = udb.core.Authn.Services.V1;`
  becomes `using AuthnV1 = Udb.Core.Authn.Services.V1;`. The lowercase form was
  also non-idiomatic for .NET and mixed casings within a single name.

  Wire compatibility is unaffected: gRPC method paths derive from the proto
  `package`, which is unchanged, so old and new clients interoperate.

- **The `tenant.purged` event no longer carries `tenant_denylisted` or
  `principals_denylisted`.** Those are produced by the best-effort token
  revocation that runs after the purge commits, so including them meant either
  emitting the event late — reopening the loss window this release closes — or
  reporting `false` for a revocation that then succeeded. The `PurgeTenant` RPC
  response still reports all three fields and is unchanged; only the event
  dropped them.

### Added

- **A Rust SDK, `udb-client`, published to crates.io.** UDB is written in Rust and
  had clients for six other languages. The `udb` crate is the broker — its default
  features pull in every backend driver — so a Rust consumer previously either
  compiled a database engine to make a gRPC call, or hand-rolled tonic against the
  protos.

  Identity is fixed per connection and audit context varies per request, matching
  the other SDKs. Tokens rotate correctly. Failures decode the broker's typed
  error trailer, so a caller reads the declared `retryable` flag, the missing
  capability, the correlation id and per-field violations instead of matching on
  message strings. Retry policy is read from the descriptor's `operation_kind` and
  idempotency contract rather than guessed from method names.

  Stubs are generated at build time from the protos, so the crate cannot drift
  from the contract it ships with, and protoc is vendored — no system install
  required.

- **A path case-collision guard**, run in CI. It compares every tracked path
  PREFIX against the git index, because the naive whole-path check reported
  nothing while the repository was broken (the colliding directories contained no
  colliding filenames) and because the working tree cannot represent the collision
  at all on Windows or macOS. Verified to catch the defect as shipped.

- Both SDK codegen gates now fail on **untracked** generated files as well as
  modified ones, and CI removes the C# tree before regenerating so output from a
  previous generator configuration cannot accumulate unnoticed.

## [0.5.20] - 2026-08-21

The release that turned the tests back on. Four suites and 178 CLI tests were
compiled on every push and executed by nothing; enabling them found a customer's
name shipped in published SDK packages, and running the full silent-failure sweep
found auth events being discarded without a trace.

Nothing here changes broker behaviour for a working deployment. Every fix is
either a failure that could not previously be seen, or a gap in what CI checked.

### Fixed

- **Auth domain events were discarded in silence.** If the authn Postgres pool
  failed to resolve, the error was dropped with `.ok()` and the fallback
  `NoopAuthEventSink` validated each event and returned `Ok(())`. Every login,
  MFA, revocation, policy change and admin event then vanished with **no log, no
  metric and no health signal** — the durable audit-sink defect again, this time
  on the auth compliance surface. The resolve failure is now logged with its
  cause, and selecting the no-op sink reports at ERROR that the auth trail has
  gone dark.

- **Seed checkpoints failed invisibly.** `save_seed_checkpoint`,
  `save_seed_row_checkpoint` and `clear_seed_checkpoint` wrote through
  `let _ = sqlx::query(..)`. Those rows exist so an interrupted seed resumes
  without replaying committed rows, so the failure was silent exactly when it
  mattered. The table's `CREATE` and its `ALTER TABLE ... ADD COLUMN row_index`
  backfill were swallowed too — a pre-existing checkpoint table silently lost
  ROW-level resume while statement-level resume kept appearing to work. All five
  now report the consequence.

- **A customer's name shipped in the public API surface.** A comment in
  `storage/entity/v1/file.proto` used a customer as its example project id, and
  it propagated into **all six generated SDK stubs** and
  `api/udb-broker.swagger.json` — published to npm, PyPI, crates.io, Packagist,
  NuGet and Maven. The guard test for exactly this
  (`generic_udb_surface_has_no_forbidden_project_names`) existed and had never
  run. Examples are now `acme.*` for proto packages and `billing` for project
  ids.

- **The Go entity generator emitted duplicate declarations.** Given a proto root
  holding two messages with the same short name — a consumer vendoring UDB's
  protos beside their own has two `MfaChallenge`, two `OTP`, two `Session` — every
  helper is named from the short name, so the output declared
  `MfaChallengeToUDBRecord` twice: `gofmt`-clean and uncompilable. It now refuses
  with both fully-qualified names.

- **`udb proto export` silently flattened a project's `buf.yaml`.** Merging UDB's
  module path and deps into a consumer's `buf.yaml` is the point of the command
  and remains the default, but the merge re-serialises the YAML and a round-trip
  cannot preserve comments. A project that documented its own config lost that
  documentation with nothing said. Creating an absent file still happens
  automatically; rewriting one that exists **and carries comments** now refuses,
  states exactly what it needs, and offers `--yes`, a manual edit, or
  `--no-buf-yaml`.

- **A thirteenth lost string continuation**, in `manifest_index`'s
  `unknown message_type` error — the message a consumer sees when their broker
  image predates an entity they just added.

- Two `parser_tests` assertions were corrected rather than the product: the
  trailing `tenant_id` bind is the **verified-scope predicate** that stops the SQL
  trusting the caller's own tenant filter, and a dotted protobuf FQN is
  deliberately never degraded to its leaf. Both now say so in the test.

### Changed

- **CI runs every test target.** `mod cli` is declared in `main.rs`, so
  `cargo test --lib` never reached `src/cli/**`, and CI named its integration
  targets one at a time. The result: **178 CLI tests and four whole suites**
  (`parser_tests` 50, `phase10_tests`, `neutrality_tests`, `ha`) compiled on every
  push and run by nothing — including all 56 tests in `sdk_gen.rs` written to stop
  the Go emitter shipping uncompilable adapters, which it did anyway, four times.
  `--lib --bins --tests` replaces the hand-listed set; `--tests` discovers new
  `tests/*.rs` automatically, so a suite cannot be orphaned by omission again.

- **The generator's output is compiled in CI.** `render_go_entities_file` claimed
  correctness was "verified by the litmus compile (`go build` on the output)". No
  such gate existed, and the stated substitute mirrors the emitted code by hand —
  a mirror cannot catch an emitter bug. `check-scaffold-compiles.sh` now runs the
  real generator over this repo's proto tree, which contains both a
  message-in-JSONB column and a `map<string, string>` column.

- Docs, the docs site, the architecture SVG and the bench-body pages now agree
  with the embedded descriptor. The README had understated the native RPC surface
  and did not even match the sum of its own per-service rows; `authn`, `tenant`,
  `vault` and `storage` were each stale, as were two bench-body pages and the
  authn/authz inventory's pinned total. The live figures live in
  `docs/generated/native-services.md` and the README's generated block, which are
  the only places allowed to carry them — the `Doc service-count drift guard`
  rejects a hand-written count anywhere else, this entry included.
  `upgrading.md` gained the 0.5.18 and 0.5.19 notes it was missing.

## [0.5.19] - 2026-08-21

**Upgrade from 0.5.18 if you generate Go entity code.** 0.5.18 could not generate
it at all: `udb sdk generate --project-proto <tree> --lang go` failed against any
proto set containing a message-valued JSON column — the exact shape reported three
times by consumers, and the one 0.5.18 set out to fix. Nothing else in 0.5.18 is
affected; the broker, the SDKs and every other surface are unchanged.

This release also turns on a CI step that had been switched off since the CLI
tests were written, which immediately found stale numbers in the public README.

### Fixed

- **The Go entity generator emitted syntactically invalid Go (0.5.18 regression).**
  The protojson helper block is written with `push_str`, but carried `format!`
  escapes, so ten doubled braces reached the generated file verbatim:

  ```go
  func udbEncodeJSONMessage(...) (json.RawMessage, error) {{
  ```

  `gofmt` rejected it, and the generator aborts on that — so generation failed
  outright rather than producing bad output. 0.5.17 succeeds on the same input.

- **A proto `map` column was treated as a message (pre-existing, never caught).**
  `is_message_json_column` matched `map<string, string>` because a map's Go scalar
  kind is also `Unknown`. `map[string]string` does not implement `proto.Message`,
  so the write arm could not compile:

  ```
  cannot use m.GetTemplateData() (map[string]string) as proto.Message
  ```

  0.5.17 was no better — it routed the same column to the *text* arm and emitted
  `json.RawMessage(m.GetTemplateData())`, which also fails to compile. **The Go
  entity generator had therefore never produced compilable output for a proto tree
  containing a map column.** Map columns now marshal with `json.Marshal` and
  unmarshal into a typed `map[K]V`; a map with a message or enum value is skipped
  with a TODO, like the repeated case.

- **README understated UDB's public RPC surface.** The generated *Current Surface*
  block was stale on five counts — control-plane total 302 → **303**, and
  `authn` 59 → **60**, `tenant` 7 → **8**, `vault` 20 → **22**, `storage` 9 → **10**.
  The declared total did not even match the sum of its own rows. Corrected against
  `udb native docs`.

- **The authn/authz inventory test pinned a count four releases stale** (298 vs the
  generated 303).

### Changed

- **CI now runs the binary-target tests.** `mod cli` is declared in `main.rs`, not
  `lib.rs`, so `cargo test --lib` never reaches `src/cli/**`. Every `cargo test` in
  CI was `--lib`, `--test`, or `--no-run`, which meant **178 CLI tests were compiled
  on every push and executed on none of them** — including all 56 in `sdk_gen.rs`,
  written specifically to stop the Go emitter shipping uncompilable adapters. It
  shipped them anyway, four times. `cargo test --locked --bins` turns the detector
  back on; the two failures above are what it found on its first run.

- **The generator's output is now compiled in CI.** `render_go_entities_file`
  claimed its output "is verified by the litmus compile (`go build` on the
  output)". No such gate existed, and the stated substitute mirrors the emitted
  code by hand — a hand-written mirror cannot catch an emitter bug, which is
  exactly how the doubled-brace defect passed. `check-scaffold-compiles.sh` now
  runs the real generator over this repo's proto tree (which contains both a
  message-in-JSONB column and a `map<string, string>` column) and fails on a
  doubled brace.

## [0.5.18] - 2026-08-21

Stability release, from working the open bug-report backlog against source
rather than waiting for the next report. Twenty-five defects. The headline is
tenant isolation on the authorization service itself: a tenant-A credential
holding the right method scope could create roles, assign roles and write policy
rules inside tenant B, and could read every role and rule the service could see
by omitting an optional field. If you run more than one tenant, upgrade.

Also here: the Go entity generator no longer emits uncompilable adapters for a
message stored in a JSON column (reported three times, against 0.5.6, 0.5.8 and
0.5.17), `udb proto fmt` no longer changes what a declaration means, and V050-3
ships — files carry a scan verdict and both download paths check it.

### Fixed

- **Cross-tenant writes and reads through AuthzService.** The RPCs are
  bearer-protected and declare `tenant_required`, but the handlers took tenant
  and project from caller-controlled body fields and bound only the *actor* to
  the claim. Five write paths (`CreateRole`, `AssignRole`, `CreatePolicyRule`,
  role bindings, relationship tuples) now bind the resource scope to the verified
  claim before field validation, because a caller aiming at another tenant should
  be refused, not coached on which field is malformed. Tuple writes check tenant
  and project *as supplied*, rather than after `tuple_scope_tenant` substitutes
  one for the other.

  The reads were worse in one respect. `GetRole`, `ListRoles`, `GetPolicyRule`
  and `ListPolicyRules` filtered on an optional caller-supplied domain, so
  omitting it returned everything. `UpdateRole`, `DeleteRole`, `RevokeRole` and
  `DeletePolicyRule` addressed records by globally unique UUID with no tenant
  predicate at all — possession of an id was sufficient, and an id is not a
  secret. `UpdateRole` needed the predicate inside the statement: it issued
  `UPDATE ... WHERE role_id = $1` and only then read the row back, so no
  post-read check could have helped.

  A genuine cross-tenant admin still passes, and the claim-less in-process path
  is untouched, so broker bootstrap is unaffected.

- **`EnqueueOutboxEvent` accepted a forged tenant.** The envelope was built from
  the caller's payload and only checked for a non-empty `tenant_id`, so any
  principal allowed to publish on a topic could emit a CDC envelope attributed to
  any tenant — forged provenance on the event stream, which is why a
  tenant-scoped read check never caught it.

- **`ListDlqEvents` and `GetDlqEvent` required no admin scope**, though every DLQ
  *mutation* did. A dead-letter record carries the failed event verbatim,
  unredacted, so the more sensitive half of the surface was the less protected
  half.

- **SSRF through IdP configuration.** `issuer`, `jwks_url` and
  `saml_metadata_url` are set by a tenant administrator and then fetched from the
  *broker's* network. The fetch built a default client: redirects followed, any
  host accepted, no address-range check, no DNS pinning, unbounded body — so a
  stored public URL could redirect, or DNS-rebind after validation, onto
  loopback, RFC1918 or the cloud metadata endpoint. It now reuses the hardened
  resolver UDB already had one module away, pins the resolved addresses, refuses
  redirects, and bounds the body both by declared `Content-Length` and as bytes
  arrive.

- **`GetHealthReport` could report `passed: true` with a dead backend.** Each
  probe's `ok` flag was serialized into `probes_json` and never read; only the
  Postgres write-authority probe folded into `errors`. Redis, Qdrant, S3 or Kafka
  could be unreachable while the broker reported itself healthy — which is what
  stops anything from taking it out of rotation.

- **CDC pause could be used against another tenant, and then reported healthy.**
  `resume_cdc` guarded its upsert by tenant/project; `pause_cdc` did not. A
  replication slot is keyed by name alone, so any tenant could pause another
  tenant's pipeline — and could not un-pause it, because resume *is* guarded.
  Both now carry the guard and both report when the upsert matched nothing
  instead of returning success for a control that did nothing. `GetCdcStatus`
  followed from the same mismatch: the tenant whose row had been overwritten was
  told `paused=false, depth=0` — a healthy empty pipeline, while it was stopped.
  Unknown is now not-found, the RPC requires the admin scope `PauseCdc` already
  demanded, and `updated_at` is reported rather than defaulted.

- **The CDC leader kept publishing when it could not read its own pause flag.** A
  failed control-row read was treated as not-paused; the comment called it
  safe-fail while doing the opposite, continuing publication precisely when the
  broker could not verify it had been told to stop. It now tolerates a bounded
  number of unreadable heartbeats and then steps down, and if a pause was already
  known to be in force the first unreadable heartbeat steps down — an unknown
  state can never *resume* a pause.

- **Dry runs returned success before the checks that decide anything.**
  `EnsureResource`, `DropResource` and `GenericDispatch` returned before the
  capability guard, project target resolution, the RLS-bypass guard, the
  neutral-IR compile and the raw-dispatch gate. `GenericDispatch` even returned an
  `execution_plan` naming those steps as though they had run. A dry run now runs
  every side-effect-free check and skips only the mutation.

- **`StageCatalog` never linted**, while `ValidateCatalog` lints the identical
  payload and reports `valid: false`. A catalog that validation rejects could be
  staged and then activated; staging now fails closed on the same lint.

- **A failed delivery-journal insert made the webhook worker redeliver forever.**
  The loader selects outbox events with no DELIVERED/DEAD row, so an unwritten
  journal entry meant the same webhook was POSTed again on every pass against a
  receiver that already had it. The insert now retries with backoff and, if it
  still cannot be written, says plainly that redelivery will continue.

- **A committed native write could emit no CDC event at all.** The outbox insert
  logged at WARN and returned, and nothing re-derives that event, so a transient
  pool blip left the row present and the event permanently missing. The insert now
  retries with backoff and otherwise reports at ERROR naming the consequence. This
  narrows the window rather than closing it — emitting the event inside the
  caller's transaction requires the dispatch layer to accept a caller-supplied
  transaction, which it does not yet do.

- **The Postgres audit sink accepted a table it could not write to, and reported
  ready.** `ensure_pg_audit_table` creates with `CREATE TABLE IF NOT EXISTS`, which
  is a no-op against a pre-existing relation of *any* shape — so the startup
  readiness check proved the table was **creatable** and never that it was
  **writable**. Pointing `UDB_AUDIT_PG_TABLE` at an existing table of the wrong
  shape booted healthy and then failed every insert: one live broker logged 4,326
  failed writes in six hours with zero rows durably stored, which is exactly the
  0.4.34 failure mode the check was written to prevent.

  Boot now verifies the columns the sink binds actually exist and names the missing
  ones. It also refuses a table carrying a `NOT NULL` column the sink never
  populates and that has no default — the same defect wearing a different hat. The
  check is read-only by design; a trial insert would burn a sequence value and
  could fire triggers on a table UDB does not own.

  Two related points. `udb_admin_audit_log` is the documented default of UDB's own
  hash-chained *admin* audit, so it is exactly the name an operator reaches for; the
  refusal now says outright that the table is UDB-owned rather than implying the
  remedy is to `ALTER TABLE` it. And a failed table check no longer re-runs on every
  event — a shape mismatch never heals on its own, so it is retried on an interval
  instead of costing three failed round trips per audit event.

- **A degraded audit sink is now observable — the reason this recurred.** This was
  the *second* time the same outcome reached production: 0.4.34 lost every audit
  event because the writer task exited, and that was fixed as its own mechanism.
  What let the outcome come back through a different door is that the data-plane
  audit module recorded **no metric, exposed no health signal, and counted
  nothing**, while the auth plane's sink had all three. Nothing could observe a
  broker losing every audit event for days.

  Every fallback path now runs through one chokepoint that counts the event,
  records an actionable reason, logs on a throttle, and always writes the event to
  stdout. `GetHealthReport` reads that and **fails**, so an audit gap takes the
  broker out of rotation instead of sitting in a log. A future failure mechanism is
  visible the moment it appears, without needing its own wiring.

  Auditing those paths found two the incident report did not mention: the **File
  sink dropped events outright** on both its failure paths — an unset
  `UDB_AUDIT_FILE_PATH` and an append error — logging and returning without writing
  the event anywhere, in a module documented as never dropping one. A third arm, an
  unusable table identifier, fell back with no warning at all.

- **The auth-plane audit sink had the identical hole.**
  `PostgresAuditLogSink::ensure_table` self-creates the same way, and is worse: its
  `ensured` flag latches on success and never resets, so a wrong-shaped table would
  fail every export for the life of the process without re-checking. Both planes now
  share one shape check.

- **Twenty-six system tables were bootstrapped without shape verification.**
  `ensure_system_catalog` issues 26 `CREATE TABLE IF NOT EXISTS` statements for
  relations that are all operator-overridable (`UDB_CDC_OUTBOX_TABLE`,
  `UDB_DLQ_TABLE`, `UDB_IDEMPOTENCY_KEYS_TABLE`, …). Pointing any of them at an
  existing table of the wrong shape bootstrapped clean and then failed on first
  write. Each is now verified at startup and any mismatch is reported at ERROR
  naming the relation and its missing columns. The expected columns are parsed from
  the bootstrap DDL itself rather than kept in a second list that could drift.

  This one **reports** rather than refusing to start, unlike the audit sink, which
  fails closed. The audit sink loses events silently, so only a hard failure makes
  it visible; these tables fail loudly on write already. Refusing to start would
  also be dangerous here, because existing deployments gain new system-table
  columns through `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` rather than the
  CREATE — so a strict check could brick a working broker on upgrade over a column
  that may never be written.

- **Batch streams were charged one request for unlimited work.** The rate limiter
  ran in the unary prologue, so `BatchSelect`, `BatchUpsert` and
  `VectorBatchUpsert` were metered once at stream open and never again: a tenant
  could hold one authorized stream and push millions of operations past a
  hundred-per-minute quota. Each item is now charged before it is authorized or
  executed, under the same gate as a unary call, and a refusal surfaces as that
  item's error instead of cutting the connection.

- **The Go entity generator emitted uncompilable adapters for a protobuf message
  in a JSON/JSONB column.** Reported three times — against 0.5.6, 0.5.8 and
  0.5.17 — each from a consumer build. Both emitters tested the JSON annotation
  *before* the message-type guard, so a message field reached arms written for
  text and got `json.RawMessage(m.GetX())` on the way out and `m.X = encoded` on
  the way in. Messages now round-trip through protojson, and the read side
  allocates the field's own message via protoreflect, so the generated file never
  names that type or imports its package.

  `ToUDBRecord` now returns `(map[string]any, error)`: `protojson.Marshal` can
  fail and the old signature had nowhere to put that. **This is a source-breaking
  change to generated Go entity code** — regenerate and add the error return at
  call sites.

- **`udb proto fmt` changed what declarations mean.** It collapsed whitespace and
  tightened punctuation across the whole joined line with no notion of string
  literals, so a `default_value` of `draft, review, pending` came back with its
  spacing and commas rewritten — a different SQL DEFAULT than the proto declared.
  The same collapse hit CHECK expressions and regexes. It also destroyed any field
  carrying a `//` comment, pulling the annotation and the closing bracket onto the
  comment line. Reach was wider than the subcommand, because `udb proto export
  --fmt` runs it over a *consumer's* tree.

- **Synthetic audit field numbers blocked upgrades permanently.** The generator
  appends `created_at`/`updated_at`/`created_by` after the highest explicit field;
  adding a field on one of those numbers later was refused as protobuf
  field-number reuse, though a synthetic number was never a wire number. 0.5.14
  exempted this only when the stored manifest recorded `audit_fields` *and* still
  carried the column, so two shapes escaped and stayed stuck.

- **Eleven operator-facing messages rendered with 15–25 space gaps mid-sentence**
  from lost string continuations, including the catalog-bootstrap refusal, the
  schema-drift remedy and the unknown-entity diagnostic.

### Added

- **File scan verdicts (V050-3).** A file carries a scan verdict written only by
  the new privileged `SetScanVerdict`, and **both** download paths check it — the
  presigned URL and the native stream, which is the bypass the report singles out.
  The column defaults to `SCAN_VERDICT_UNSPECIFIED` (never scanned, and distinct
  from `PENDING`), and enforcement is **off** unless
  `UDB_STORAGE_REQUIRE_CLEAN_SCAN` is set, because requiring CLEAN by default
  would refuse every pre-existing file the moment the column appeared. `INFECTED`
  is refused regardless: if something read the bytes and called them malicious,
  serving them is not a configuration choice.

  `NATIVE_CONTRACT_VERSION` moves 7.1.0 → 7.2.0; stubs are regenerated across six
  SDKs plus OpenAPI.

- Documentation for the new-entity startup preflight (`LookupMessageSchema` and
  `GetCatalogManifest`, which already existed and were simply never documented as
  the pattern) and for the storage scanning surface.

## [0.5.17] - 2026-08-17

Isolation release. A caller could reach another project's backend instance by
naming it, on six separate paths. If you label backend instances per project,
upgrade; if you run a single project, nothing here changes behaviour.

**Coming from 0.5.15?** You are not missing a version. 0.5.16 was tagged, but its
release run was cancelled before any artifact was built, so no 0.5.16 was ever
published to GitHub Releases, crates.io, or any SDK registry. Per the release
integrity rule the tag was left where it stood rather than moved, and the work
was carried forward: everything in the 0.5.16 section below ships in this
release.

### Fixed

- **Backend instance project labels are now enforced on every dispatch path.**
  `x-udb-target-instance` is a request header, so the instance name arriving at
  dispatch is caller-supplied. Naming an instance was treated as being entitled
  to it:

  - **Generic dispatch, all 18 backends.** `resolve_dispatch_executor` handed the
    request context to each backend plugin, but every plugin resolved its client
    with the unscoped accessor, which passes an empty project — and an empty
    project short-circuits the entitlement check on its first line. Five backends
    had a project-scoped resolver sitting beside the one being called.
  - **Object streaming (GCS, Azure Blob).** The streaming PutObject/GetObject
    path checked the project for s3/minio and then resolved GCS and Azure Blob by
    raw lookup in the next two arms. Neither had a project-scoped resolver at all.
  - **Vector dispatch (Weaviate, Pinecone, Elasticsearch).** All five vector entry
    points check the project in their Qdrant arm and discarded it in the portable
    fallback. Reachable because `vector_backend` and `vector_instance` are request
    fields on embedding-model registration, so a caller could point a model at
    another project's store, create collections in it and write vectors to it.
  - **Vector erasure.** The portable delete path — GDPR teardown for
    Elasticsearch, Pinecone and Weaviate — held the project and dispatched
    without it.
  - **Instance auto-selection.** With no instance named, a write still picks one,
    and the ClickHouse, MongoDB, Neo4j, Qdrant and Redis paths picked it without
    consulting project labels.

  This was not confined to strict routing. An explicit label is honoured before
  the routing mode is consulted, so an operator labelling an instance
  `project_id: billing` drew a boundary that held on some paths and not others.
  Unlabeled instances remain available to every project under the default
  Permissive mode, so no working deployment changes behaviour — what changes is
  that a label you did set is enforced everywhere.

  Enforcement lives at the dispatch chokepoint rather than in each plugin, so a
  new backend cannot omit it.

- **`GetAdminSummary` disclosed every backend instance in the deployment.** It
  resolves a single project and filters CDC status and DLQ events by it, then
  listed the name, backend, transport and connection state of every enabled
  instance — so a project administrator could read another project's topology.
  Now filtered to the caller's project.

- **Configurable gRPC message size, defaulting to 10 MB.** The 4 MiB tonic
  default rejected legitimate payloads with an opaque decode error. Set
  `UDB_GRPC_MAX_MESSAGE_BYTES` (or `UDB_GRPC_MAX_RECV_BYTES`) to change it; it
  applies to all three listeners.

- **Two migration tests never ran.** A doc comment and its `#[test]` had drifted
  apart, leaving the tests for the two defects that blocked the 0.5.6 → 0.5.14
  upgrade — the index that deleted itself, and the audit-block relocation
  reported as field-number reuse — compiled but never executed. A regression in
  either would have shipped silently.

- **`endpoint_security.owner_field` is rejected until its guard is wired.** The
  ownership guard exists and is tested but no handler calls it, so declaring the
  annotation granted no ownership check while reading like one. `udb native lint`
  now refuses it. `audit_event_type` is documented as declarative metadata rather
  than a runtime gate, because no audit writer reads it.

- **A racy job-quota helper was removed.** It counted a tenant's jobs and then
  refused at budget — a check-then-insert race. The budget is enforced inside the
  guarded INSERT under a per-tenant advisory lock, which is the wired path.

- **Clearer diagnostics for two recurring dead ends.** An unknown entity now
  names the entities the catalog does know and its checksum; a stale SDK
  generator is named rather than producing a confusing diff.

## [0.5.16] - 2026-08-17

Usability release for changing a schema that already holds data, from operator
notes taken during a real upgrade. Adds the commands that were missing, and
fixes one silent failure that made a no-op change look like a hundred.

### Added

- **`udb verify --live --dsn <dsn>`** — compares your protos against the LIVE
  database using the same check startup runs, read-only and before any DDL.
  `udb drift --prior` compares protos against a prior *manifest*; the divergence
  that actually stops a startup is protos against the real database (a column
  someone made `NOT NULL` by hand, an index added during an incident), and that
  was invisible to every offline tool. Exits 1 when findings exist, so it can
  gate a deploy.
- **`udb catalog bootstrap --project <id>`** — gives a project an ACTIVE
  catalog. Since 0.5.9 the data plane refuses a principal whose project has no
  catalog rather than serving another project's schema; a deployment created
  before that model has no catalog rows, so after upgrading every service under
  a named project failed its first call and the only remedy was writing a gRPC
  client. Idempotent, so it is safe to re-run and safe on a healthy deployment.
- **`udb env [--profile dev|enterprise]`** — writes a `.env` that boots, with
  the variables that decide whether a broker starts, one line of reasoning each,
  and secrets generated per file from the OS CSPRNG. `.env.example` documents
  ~270 variables: the right reference, the wrong starting point.
- **`data_destructive` on every planned operation.** Gate deploy pipelines on
  this rather than the operation name. A rule like "reject anything starting
  with Drop" also rejects `DropIndex`/`DropPolicy`, which UDB reissues on
  ordinary upgrades each paired with a `Create`, and `DropNotNull`, a widening —
  such a rule makes every UDB upgrade impossible.

### Fixed

- **An unusable `--prior` manifest is now an error instead of a warning.**
  Passing the output of `udb catalog` (a proto catalog) where a
  `CatalogManifest` is required made the tool warn on stderr and continue
  "without diff". With no prior every table diffs as new, so a tree with NO
  changes reported **100 auto-safe operations and `has_drift: true`** while the
  only hint went to stderr — a pipeline reading the exit code or the JSON saw a
  hundred phantom changes. Both `udb plan` and `udb drift` now exit 1 and name
  the cause and the command that produces a correct prior
  (`udb manifest-export`).
- Startup applies open and close a `udb_migration_runs` record. A run that
  applied hundreds of artifacts and then failed verification previously left the
  ledger empty — no durable record of what an upgrade did to the database.
- Failed startup verification logs each finding with its schema, table and
  column instead of burying them in a JSON blob, and names the repair path.
- The catalog refusal names the project and the command that fixes it.
- `migration.emergency_auto_alter` is settable by env
  (`UDB_MIGRATION_EMERGENCY_AUTO_ALTER`); an operator hitting the fail-closed
  startup is crash-looping, often with config baked into an image.

### Documentation

- `docs/upgrading.md` — upgrading UDB against a database with data in it.
- `examples/schema_change` — changing your own model once it holds rows, worked
  end to end. Every example before this one started from an empty database.
- The README quick start gained the day-2 loop; `udb plan`/`udb drift` are no
  longer filed under "inspect".

## [0.5.15] - 2026-08-17

Patch release fixing an upgrade that applied its whole migration and then
refused to start against it. Anyone upgrading a pre-0.5.9 database should go
straight to 0.5.15.

### Fixed

- **A redefined index no longer deletes itself.** `CreateIndex` and `DropIndex`
  shared one migration priority, and the differ emits every create before any
  drop. For an index whose definition changed but whose name did not, both
  operations carried the same sort key, so the stable sort kept that order and
  the migration emitted `CREATE INDEX x` followed by `DROP INDEX x`. The index
  was destroyed by the same run that built it, the apply still reported success,
  and startup verification then failed on an index the manifest requires — with
  the schema already modified. Index drops now sort before index creates, the
  same ordering policy changes have always used.

- **A failed startup verification names the differing objects.** Every other
  failure path emitted each finding as its own log line; the drift path
  serialized its report inline and skipped that, so the findings — which do name
  schema, table and column — reached the operator only inside a compact JSON
  blob. On a deployment with hundreds of schemas that made the failure
  effectively undiagnosable. It now uses the same path as every other failure and
  states explicitly that the DDL has been applied while the manifest was not
  recorded, so a restart repeats the same verification.

- **A stricter live column no longer blocks startup forever.** When the manifest
  allows NULL but the live column is `NOT NULL`, the live schema is stricter than
  UDB requires: no read can break, and the planner never emits a `DROP NOT NULL`
  to reconcile it, so startup could never converge. This check first shipped in
  0.5.9, so every database created before it met the condition on its first
  upgrade — after the DDL had already been applied. That direction is a warning
  now. The opposite direction, where the manifest requires `NOT NULL` but the
  live column is nullable and may already hold NULLs the contract forbids,
  remains a blocking error.

### Notes

- `udb drift --prior` diffs a proto catalog against a prior manifest offline,
  with no database, and surfaces this class of problem before any broker touches
  a deployment. It is the recommended pre-upgrade gate.

## [0.5.14] - 2026-08-16

Patch release restoring the in-place upgrade path, recovering poisoned Redis
connections, and closing two backup restore-key authority gaps. (0.5.13 was
skipped.)

### Fixed

- **In-place upgrade is possible again.** The auto-appended audit block
  (`created_at`, `updated_at`, `created_by`) was numbered `max(explicit) + 1`, so
  appending an explicit field to any message with `audit_fields: true` slid the
  block upward and handed the new fields the numbers a deployed manifest had
  recorded for the audit trio. The drift gate then reported field-number reuse —
  against fields the schema author never numbered — and blocked startup
  unconditionally, so the broker crash-looped and every dependent service lost
  its database, for a table that could be empty. A database created by 0.5.6
  could not start any broker from 0.5.8 onward.

  The block is now allocated from a reserved base (9000), far above hand-written
  fields and below protobuf's reserved range, so appending explicit fields never
  moves it. Existing deployments are unblocked as well: relocating a generated
  audit column is no longer treated as field-number reuse, because audit columns
  are synthesized into the manifest and appear in no `.proto` — their number was
  never a real protobuf field number. The exemption is narrow, so a hand-written
  column that was genuinely renumbered is still blocked, and when a conflict does
  involve an audit column the message now says so instead of telling the operator
  to reserve a number they never wrote. 45 entities declared `audit_fields` and
  each was a latent instance of this.

- **Poisoned shared Redis connections recover.** A broken shared connection was
  reused indefinitely; the client now uses a connection manager that reconnects
  in the background, and rate-limit infra failures keep their typed retryable
  detail so callers still fall back rather than fail hard.

- **Backup restore preserves partition-aware unique keys** and closes the
  restore-key authority gaps found in the post-release audit.

### Notes

- `udb drift` diffs a proto catalog against a prior manifest offline, with no
  database, and surfaces the upgrade block before any broker touches a
  deployment. It is the recommended pre-upgrade gate.

## [0.5.12] - 2026-08-16

Patch release making the opaque-project-id guarantee true for the last path
that still contradicted it.

### Fixed

- **`DeleteFile` with `DELETE_MODE_HARD` accepts an opaque project id.** The
  hard-delete path inserts a durable GC intent, and that insert still bound the
  verified project as `NULLIF($3,'')::uuid`. Both the Storage entity and the
  `udb_storage.gc_intents` ledger are `VARCHAR(120)`, so a real project code
  turned a valid hard delete into `INTERNAL`:

  ```text
  storage GC-intent insert failed: invalid input syntax for type uuid: "billing"
  ```

  The bind is `varchar(120)` now. Tenant, file and intent identities stay
  UUID-typed, the empty-project-to-NULL behaviour and the handler's 120-byte
  validation are unchanged, and the tombstone half of the transaction is scoped
  by tenant and file so it was never affected. The served two-project live
  Storage test now performs a HARD delete under a real opaque project and reads
  the exact project back from the durable intent, so reverting the bind fails at
  the reported statement.
- **Cross-tenant Backup restore preserves unique-key authority.** Manifest and
  live PostgreSQL unique keys stay grouped, partition auxiliaries are preserved
  once another member is safely remapped, expression and partial keys are
  evaluated fail closed, numeric identities still require their owned sequence,
  and bounded text remaps retain an alphabetic 128-bit value. Parent maps are
  preallocated; nullable self-references are rebound after insertion so neither
  artifact row order nor a mutual cycle can retain source-tenant identities.
- **Shared Redis connections recover after transport loss without replaying a
  mutation.** Long-lived executor, canonical-store, rate-limit, and CDC handles
  use the reconnecting connection manager. The failed command is returned as an
  uncertain outcome and only a later request uses the replacement connection;
  rate-limit Lua is never replayed in-call. An open circuit is reported as
  retryable `UNAVAILABLE`, not as a false missing-executor configuration error.

### Notes

- 0.5.10 and 0.5.11 both stated that native services accept opaque project ids
  end to end. That was true of every path except this one; deployments that use
  project codes and rely on hard delete should move to 0.5.12.
- The v0.5.11 post-release benchmark proved all 381 canonical RPC identities for
  each measured SDK but correctly withheld Pages publication after four Backup
  restore failures and one Redis transport failure plus its circuit follow-on.
  v0.5.12 must pass the focused Backup/Redis live regressions and the automatic
  1,524-attempt Release → Benchmark → Pages evidence chain before it is called
  complete.

## [0.5.11] - 2026-08-16

Patch release closing the remaining product and benchmark-fixture defects exposed
by the strict v0.5.10 post-release 1,524-RPC evidence gate.

### Fixed

- **Asset registration preserves its effective project authority.** A blank
  request-body project now inherits and persists the verified bearer/header
  project, so the returned asset id is immediately visible to project-scoped
  GetAsset/ListAssets while remaining invisible to other projects.
- **Identifier-only Authz mutations retain tenant scope.** RevokeRole,
  DeleteRole, and DeletePolicyRule compile their typed mutations under the
  verified claim-first tenant context instead of a default context, preserving
  same-tenant success and making foreign-tenant identifiers no-ops.
- **Cross-tenant Backup restore remaps numeric identities safely.** Integral
  serial/identity unique keys receive fresh values from their trusted PostgreSQL
  sequence inside the restore transaction, and typed old-to-new mappings are
  propagated to child foreign keys without overwriting source rows.
- **TypeScript and PHP governance benchmarks use audited authority.** Their
  platform seed actors and reviewers bind to the verified platform user, carry
  explicit short-lived break-glass reason/expiry, and preserve original seed
  failures as complete SEED_BLOCKED evidence rather than sending placeholder ids.

### Verification

- No local Cargo build, test, formatter, SDK generation, or protocol generation
  was run. CI must compile the complete matrix, execute the focused live Asset,
  Authz, and Backup regressions, then prove 381 canonical RPCs across each of Go,
  Python, TypeScript, and PHP (1,524 attempts, zero fatal rows) before Pages can
  publish fresh benchmark evidence.

## [0.5.10] - 2026-08-16

Patch release closing the product, authority, SDK-fixture, and release-evidence
defects exposed by the strict v0.5.9 post-release benchmark.

### Fixed

- **Platform authority can no longer be minted by a tenant.** Reserved platform
  roles require active system/global provenance, tenant role and governance APIs
  cannot create or bind them, and service/API-key grants reject the explicit
  platform scope. A separate direct-Postgres, offline-only bootstrap provisions
  the verified platform principal used by cross-tenant control-plane tests.
- **Tenant revocation has a safe issuance boundary.** After Redis acknowledges
  an inclusive tenant cutoff, the revoke RPC does not complete until a fresh JWT
  can only receive a later `iat`. Logout refresh-family cleanup also carries the
  validated tenant/project authority instead of compiling tenant-scoped IR with
  an empty context.
- **Authn mutation and migration contracts match execution.** MFA challenge
  verification is classified as a mutation, WebAuthn credential lifecycle uses
  exact tenant/project routing, and migration planning no longer emits native
  resource operations for logical-only Redis namespaces.
- **All four live SDK benchmarks use real, authority-correct fixtures.** Actor
  attribution is derived from the authenticated caller, global governance,
  Analytics, cross-tenant restore, and admin purge use a distinct verified
  platform session, Vault credential revocation uses a real disposable lease,
  and WebAuthn mutation fixtures own separate real credentials. PHP reports a
  complete surface even when a prerequisite fails, while TypeScript reports the
  canonical generated wire identity rather than an SDK alias.
- **Failed benchmark artifacts cannot claim complete evidence.** The collector
  stamps `canonical_complete` only after the central gate succeeds; an uploaded
  diagnostic artifact from a failed run remains explicitly incomplete.
- **Release, Benchmark, and Pages evidence is bound end to end.** Pages resolves
  the immutable release tag instead of confusing it with mutable
  `workflow_run.head_sha`. The runner audit requires exact downstream run IDs,
  downloads both artifacts, verifies byte-identical benchmark evidence, and
  binds it to the audited release tag, commit, asset, checksum, and run attempt.
- **CI repair artifacts cover every generated authority.** Native-contract repair
  now regenerates the canonical codebase map and synchronized bundled skill
  reference alongside the manifest, docs, and binary baseline.
- **Native contract governance advances to 7.1.0.** Operation-kind drift is a
  behavioral contract change, and the regenerated Authn contract records
  `VerifyMfaChallenge` as a mutation.
- **Native services accept opaque project ids end to end.** v0.5.9 widened
  `project_id` to `VARCHAR(120)` on Storage, Asset, Scheduler and Workflow (in
  place, through a `using_expression`, so no deployment loses rows) but left four
  call sites casting the bind to `::UUID`: the scheduler and workflow scope
  predicates and the `CreateJob`/`StartWorkflow` inserts. Against the widened
  column that is a type error, and against a human project code the cast itself
  fails — so callers using the documented project-code shape got `INTERNAL`
  instead of the previous `InvalidArgument`. All four now compare and bind the
  project as the opaque string it is; the tenant arm keeps its UUID cast because
  tenants really are UUIDs. An over-length project is refused rather than
  truncated, and a non-empty project authority is never downgraded to
  tenant-wide.
- **`ListAssets` and `GetAsset` no longer return other projects' assets.** Both
  read through a tenant-only native context, and the project predicate had been
  dropped as a workaround for the UUID-typed column — but the asset read carried
  no project filter of its own, leaving the two RPCs with no project confinement
  at all, so a project-scoped caller could list and fetch every project's assets
  inside its tenant. The read now applies the owning project explicitly, and the
  list total carries the same clause so the count cannot disagree with the page.
- **A revoked certificate binding cannot fall through to a weaker selector.** An
  unused request-time lookup filtered inactive rows out in SQL, so an expired or
  revoked binding on a strong selector (SPIFFE URI, fingerprint) would have
  fallen through to a DNS/CN selector on the same certificate had it been wired.
  Removed in favour of the candidate lookup the live path already uses, which
  returns the row together with whether it is usable.
- **Stale cache entries cannot be written back.** An unstamped cache setter
  remained callable beside the LSN-stamped, project-scoped setters; an entry it
  wrote could not be invalidated by the freshness check every reader uses.
- **Vault no longer carries a false capability refusal.** A dead error
  constructor still announced that dynamic database credential issuance is
  disabled. Issuance is bounded instead — every alias is checked against the
  verified tenant, project and instance, and PUBLIC table and SECURITY DEFINER
  grants are audited before a login is minted.
- **SAML signed-element digests compare in constant time.**

## [0.5.9] - 2026-08-15

Patch release correcting the exact-project catalog publication defect exposed
by the v0.5.8 post-release benchmark and restoring trustworthy release evidence.

### Fixed

- **Catalog activation and rollback publish the requested project.** The served
  handlers no longer reload a global last manifest or call the default-project
  activation shim after committing a customer-project row. They reconcile the
  exact durable ACTIVE row into the exact project slot, and recovery cannot
  report default fallback as a successful customer-project activation.
- **Catalog rollback restores a prior version.** Rollback transitions an
  explicitly selected `ROLLED_BACK` row instead of aliasing the STAGED-only
  activation path. Project advisory locking, a one-ACTIVE invariant, durable
  idempotency fingerprints, and recorded replay results prevent concurrent or
  stale retries from toggling a later version.
- **Catalog authority is durable, project-bound, and replica-safe.** Stage and
  activation verify payload integrity, the semantic schema checksum, canonical
  validation, real compatibility-diff evidence, the exact prior binding, and
  project identity. Startup and replica reload publish only matching catalog,
  binding, compatibility-evidence, and transition rows; split or stale
  authority fails closed.
- **Catalog consumers no longer trust raw/default authority.** Capabilities,
  health, schema discovery, admin summary, projection drift, migrations, and
  long-lived workers resolve an exact claim-bound project. Health identifies
  unproven raw ACTIVE rows instead of reporting them as healthy.
- **The release benchmark activates its customer catalog.** Every clean reset
  performs StageCatalog, ActivateCatalog, durable verification, and an
  authority-sensitive served preflight before any SDK seed runs. The Backup and
  Vault fail-closed project checks remain intact.
- **Release benchmark evidence is cryptographically bound to the published
  binary.** The reusable suite accepts only an anchored SemVer tag, verifies the
  downloaded binary and manifest against both published checksum sidecars,
  checks the manifest asset identity and `udb --version`, and records the binary
  SHA-256 in the benchmark JSON. PR-time quick CI and workflow lint compile and
  track the catalog bootstrap script.
- **Pages deploys only exact post-release benchmark proof.** Manual and push-only
  benchmark runs cannot trigger release-evidence publication. Pages binds the
  artifact to the successful post-Release benchmark run and trigger SHA, resolves
  the release tag to the benchmarked commit, and verifies its recorded binary
  digest against the checksum published on that exact tag.
- **Benchmark evidence must cover the complete generated RPC surface.** The
  collector derives the canonical wire-RPC set from the generated benchmark
  manifest and requires Go, Python, TypeScript, and PHP to report every identity
  exactly once with matching aliases, operation ids, dynamic counts, and
  independently normalized zero-failure rows. C# and Java remain explicit skips.
  Pages reruns the same gate against the manifest from the exact benchmarked
  commit before deploying release evidence. Schema v2 separately recomputes
  attempted, successful, capability-skipped, and failed counts, requires real
  finite latency/iteration evidence and exact fatal/history sets, and preserves
  capability skips as nonfatal evidence. Push/manual Pages runs without a fresh
  artifact accept only the pinned v0.4.28 JSON digest and reject committed
  schema-v2 green claims, closing predecessor-diff bypasses. The historical
  surface remains visibly non-green; new evidence must come through Release ->
  Benchmark.
- **Relational wire reads remain type-exact.** PostgreSQL arrays are decoded
  before broad scalar-name matches, preserving supported non-text arrays, NULL
  elements, and SQL NULL while decoder mismatches fail closed. MySQL
  `DATETIME(6)` remains zone-less and microsecond-exact instead of gaining an
  invented UTC offset.
- **Backup inventory remains readable during topology repair.** ListBackups
  requires an exact active project/store binding but no longer demands the full
  backup-execution topology merely to list its durable journal.
- **Backup state is isolated by tenant and project.** Run and policy schemas,
  RLS, indexes, conflicts, CRUD, export/import, scheduling, and retention carry
  first-class project ownership. Blank legacy ownership is quarantined, and a
  same-tenant project cannot list, guess, mutate, restore, or prune another
  project's backup state.
- **Vault secret destruction and its audit evidence commit together.** The
  irreversible multi-version crypto-shred now enqueues its exact-project outbox
  event inside the same PostgreSQL transaction, so an audit failure rolls the
  shred back instead of leaving an unaudited destroyed secret.
- **Notification event contracts match served delivery semantics.** Sent events
  partition by `recipient_ref`, opt-out suppression is a conditional durable
  event, and `RetryNotification` accepts only `FAILED` rows instead of
  resurrecting terminal `SUPPRESSED` decisions. Logs, templates, preferences,
  and delivery attempts now enforce first-class project ownership with
  tenant+project RLS and uniqueness; blank legacy ownership is quarantined
  rather than assigned to `default`.
- **The native contract advances to 7.0.0.** Backup's persisted tenant+project
  security boundary and Notification's corrected partition/emission contract
  are intentional database- and event-contract breaks. The independent native
  contract major and descriptor baseline move together instead of hiding either
  change behind the package patch version.
- **The declared Rust minimum is 1.88.** Repository source already relies on
  Rust 1.88 let-chains across core runtime and generation paths; CI now compiles
  all targets with that exact MSRV instead of advertising an untested 1.85.
- **PHP benchmark seed failures remain observable.** A failed native seed keeps
  its original gRPC code and detail, marks only dependent RPCs `SEED_BLOCKED`,
  and still emits a complete 381-RPC PHP report. Catalog lifecycle ordering is
  pinned as Stage, Activate, then Rollback.
- **Materialized views use the customer project's database.** Creation and TTL
  refresh route through the exact project PostgreSQL write authority, and the
  scheduler observes catalog activation/reload instead of capturing the default
  manifest at startup.
- **Projection repair is project-scoped.** Dead-letter grouping/requeue carries
  `project_id` through every canonical-store adapter, and projection workers do
  not dispatch through stale/default catalog or backend authority.
- **Native body projects are bound to the verified claim.** Config flag,
  Metering quota, and LiveQuery handlers validate tenant and project together
  before constructing their runtime context; a same-tenant request can no
  longer substitute another project's body identifier.
- **Unknown API-key usage remains zero and non-enumerating.** Usage statistics
  for an identifier with no key row return the empty/zero response instead of
  `NotFound`, preserving the endpoint contract without creating a key-existence
  oracle. Existing keys still pass the exact tenant/project authority guard.
- **Project-routing typos fail closed.** Startup rejects unknown routing-mode
  tokens and a blank `strict_with_default:` project; direct runtime parsing
  falls back to strict isolation instead of silently authorizing permissive
  access to unlabeled backend instances.

### Changed

- Exact project catalog state, rather than default fallback, is now the control-
  plane authority for activation responses and strict native-service admission.
- Maintained README/site/diagram inventory text matches the generated descriptor,
  while the coding skill links that inventory instead of duplicating a stale
  count. Current release/Python publishing examples use 0.5.9, and the version
  propagator now governs them; the consumer skill's Vault inventory reflects the
  generated 22-RPC surface. Historical v0.4.28 benchmark evidence keeps its
  original label.

## [0.5.8] - 2026-08-15

Patch release restoring tenant-backup import availability and closing the
release-evidence drift exposed by the v0.5.7 post-release benchmark. No wire
protocol change.

### Fixed

- **`RestoreTenant` no longer rejects every fresh destination because of its own
  journal row.** Restore deliberately records a target-scoped `RUNNING`
  `BackupRun` before opening the freshness transaction, but the guard then
  counted that exact row as pre-existing tenant state. The descriptor-resolved
  backup journal probe now excludes only the current restore id. Older backup or
  restore history and every tenant-authored relation still make the target
  non-fresh.
- **The release benchmark follows canonical project and credential contracts.**
  All SDKs use one UUID project identity, rotate a refresh token only once, run
  tenant-wide session revocation last, and authenticate again before the final
  self-purge. The harness therefore measures served RPC behavior instead of
  stale project codes or deliberately invalidated bearer tokens.
- **Pages cannot publish stale benchmark evidence from a validation-only run.**
  Push validation of the benchmark workflow no longer triggers a deployment.
  A genuine manual or post-release benchmark must succeed and supply its fresh
  `sdk-benchmark-results` artifact; a missing artifact fails the Pages build
  instead of falling back to the committed historical dashboard JSON.
- **Windows release builds no longer depend on a single mutable NASM feed.** CI
  uses the runner-provided Perl and first downloads a checksum-pinned NASM 3.02
  archive from the official distribution. If that host is unavailable, it uses
  the direct versioned Chocolatey package endpoint and verifies both the package
  and embedded official-installer hashes before use.
- **Generated UDB skill wrappers and references now match the 0.5.8 canonical
  guidance.** The OpenAI, Ollama, and plugin-reference copies no longer
  advertise 0.5.6 package commands; copied codebase/API inventories include the
  completed Vault lifecycle surface; and PR quick-gate CI now rejects future
  wrapper or reference drift before merge.

### Changed

- Maintained security, operations, native-service, changelog, generated-map,
  example, and site version references now describe the completed v0.5.7 audit
  wave and identify v0.5.8 as the current product/SDK release.

## [0.5.7] - 2026-08-14

Patch release closing a production-reported migration defect and a cluster of
defects found by the cross-subsystem audit it triggered. Two of them are
isolation boundaries on the served write path, and one returns PII to callers
that the `Select` verb masks it from, so `^0.5.6` consumers should upgrade. No
wire-protocol change. Operators running non-relational stores should read the
migration entry closely: an approved backend change that UDB cannot apply now
refuses to start instead of recording itself as done.

### Fixed
- **An approved `RequiresReview` migration operation is executed.** The startup
  gate accepted an approval plan, then `generate_delta_sql` filtered the very
  set it had just authorized down to `SafeAuto`, discarding every reviewed
  operation before rendering. A replaced foreign key therefore added its new
  constraint, silently kept the old one, and saved the manifest as current — so
  the next boot fast-started over the divergence and deletion stayed blocked by
  a constraint the plan said was gone. The startup lifecycle now selects its
  generator explicitly from the authorization decision, rendering review-required
  work only once the exact canonical change set has passed the approval gate;
  unattended paths still emit only `SafeAuto`, and `Blocked` work remains
  unrenderable on every path.
- **The migration plan shows the SQL that will run.** `udb plan` rendered its
  artifacts with the unattended generator, so an operator approved a plan whose
  SQL omitted the destructive DDL `serve` would then execute.
- **New operator control: `UDB_ACK_MANUAL_BACKEND_RECONCILIATION`.** Set it to
  `true` to assert that a backend change UDB cannot apply itself has been
  reconciled by hand; startup then proceeds and records the new manifest, and
  the assertion is reported as a startup warning rather than applied silently.
  This is the recovery path for the refusal below, and it is required: the diff
  is computed against the STORED manifest, which only advances after a
  successful start, so reconciling the store by hand does NOT clear the refusal
  on its own. It is deliberately independent of `allow_degraded_backend_startup`
  — degraded backend health must never imply "the operator fixed the schema".
- **A migration that cannot be applied refuses to start.** The approval gate
  validates the canonical change set (relational **plus** Qdrant / MongoDB /
  Neo4j / ClickHouse / S3), but the executor recomputed the relational half
  alone and dropped the rest after they had been counted, approved and hashed.
  Creates are covered by desired-state provisioning; the update and drop kinds
  have no executor at all, and now fail startup with the operations named
  instead of recording the manifest as applied over a store that never changed.
- **The delta renderer no longer fails open.** `render_delta_operation` ended in
  `_ => String::new()`, so any change kind without an arm produced empty SQL
  with no error — the mechanism by which approved work could vanish. The match
  is now exhaustive, making an unhandled kind a compile error.
- **`BeginTx` deletes are tenant-scoped.** The transaction apply loop executes
  planner SQL directly: it consults no bridged emitter and installs no request
  GUC, and the planner only checked that the caller *mentioned* the tenant
  column — the value came from the caller. A delete naming another tenant's id
  deleted that tenant's rows and reported success. Delete and update plans now
  carry a verified tenant **and** project predicate derived from the request
  context, so a cross-tenant or cross-project filter matches zero rows.
- **Soft-delete tables are tenant-scoped on `Delete`.** The bridged emitter
  declines every soft-delete table by design, so those deletes always fell back
  to the same unprotected planner SQL. Same fix, same seam.
- **`Update` is project-scoped.** It had a verified tenant predicate but none
  for project, so a caller in one project could update another's rows inside its
  own tenant. `Update` has no bridged emitter, so this was its only boundary.
- **`return_record: true` no longer returns unmasked PII.** Masking was a
  parameter of the row serializer and four of its five callers passed an empty
  set, so `Upsert`/`Update` returned `is_pii` columns in clear text to callers
  whose `Select` masked them — reachable by anyone holding `udb:write` via a
  no-op update. The mask is now derived from the table and the only remaining
  choice is an explicit `ClientVisible` / `InternalUnmasked` intent, the latter
  used solely by compare-and-swap preconditions.
- **Native aggregates fail closed.** The count/sum helpers ended in
  `.unwrap_or(0)`, making a missing row or absent alias indistinguishable from a
  real zero — which is how a quota check reads "nothing used" and admits a write,
  and why a typed-aggregate defect could not be diagnosed from its symptom. A
  shape defect is now an error; SQL `NULL` remains a legitimate zero.
  `GetThroughput` likewise surfaces a decode failure instead of reporting `0`.
- **Open CDC subscriptions no longer outlive their authority.** Long-running
  `PublishCDC` streams periodically re-resolve bearer sessions, API keys, mTLS
  bindings, tenant status, scopes, and the current policy decision. Revocation,
  suspension, policy withdrawal, credential expiry, or a changed scope set now
  terminates the existing stream instead of permitting delivery until disconnect.
  Admission permits, inflight accounting, and the effective deadline also live
  for the lifetime of the lazy response stream rather than ending at RPC return.
- **CDC replay and topic-policy failures now fail closed.** Malformed or pruned
  resume cursors are rejected instead of rewinding to the Unix epoch; journal
  SQL/decode failures terminate replay instead of looking like an idle stream.
  Topic policies load and reload as complete immutable generations, include
  disabled rows, share one ingress/publish/subscriber matcher, and make CDC
  unavailable when the current generation cannot be loaded.
- **Backups are coherent and project-authoritative.** `BackupService` resolves
  one active project catalog and canonical PostgreSQL write instance, then reads
  all tenant tables in one `REPEATABLE READ READ ONLY` transaction. The durable
  run and immutable manifest record the exact project, catalog checksum,
  instance, snapshot/WAL provenance, destination, and object keys. Restore and
  retention use that recorded identity instead of mutable process defaults;
  unsupported multi-instance project topologies refuse completion rather than
  advertising a fuzzy backup as atomic.
- **Vault cannot unseal from plaintext DEK material.** Secret/transit DEKs must
  be protected by an authenticated master-KEK envelope. Every served secret and
  transit operation pins one active-project PostgreSQL write authority before
  its first typed or raw access, and its outbox evidence reuses that same pin so
  weighted routing cannot split key material from its audit event.
- **Dynamic database credentials are tenant- and project-bound.** Issued
  PostgreSQL logins are read-only, have no memberships or RLS-bypass authority,
  receive only explicit relation grants, and enforce restrictive fixed-literal
  tenant/project policies independent of caller-mutable GUCs. Lease issuance is
  idempotent and replay-safe; revoke and emergency project revoke terminate
  sessions, remove policy/grant/role state, prove absence, emit durable evidence,
  and shred the KEK-wrapped recovery envelope at terminal revocation.
- **Native project ownership is enforced consistently.** Storage file
  operations, Scheduler jobs, and Workflow instances bind claim-first project
  authority on creation and apply the same ownership predicate to reads,
  mutations, idempotency replay, and outbox lineage. Non-representable project
  authority fails before database access instead of widening to tenant scope.
- **Storage GC-ledger readiness is scoped to its physical store.** A service or
  database that created `udb_storage.gc_intents` can no longer mark a different
  pool or a later schema lifetime ready through process-global state. Service
  clones share readiness for one binding; a newly bound service rechecks and
  recreates its ledger as required.

### Changed
- **`native_service_context(.., "")` is banned.** The empty project argument fell
  back to the `x-udb-project-id` request header, which the native entity layer
  then applied as a query predicate — a pattern that had already shipped three
  silent read defects. It was guarded by a ratchet holding 77 allowed call sites,
  which only ever stopped the 78th. All 77 were audited against their entity's
  proto and migrated: 58 to `tenant_only_native_service_context` (their entities
  declare no project column), 19 to an explicit
  `project_scoped_native_service_context` (they genuinely need it — `NOT NULL`
  project columns, write stamping, vector-store routing). The allowance list is
  deleted and the pattern is now a hard build failure.
- **Request scope resolves from the validated claim first.** `metadata_tenant_id`
  and `metadata_project_id` consulted the raw header before the bearer claim;
  they now prefer the claim and fall back to the header only where no claim
  context exists (the in-process loopback path).

## [0.5.6] - 2026-08-13

Patch release fixing three PostgreSQL data-plane defects reported from
production — one of which silently violated a declared unique key — plus two
internally-found gaps in the write boundary and the migration manifest. No
wire-protocol change; `^0.5.5` consumers should upgrade. Any consumer upserting
a partitioned entity should read the first entry closely, because the fix
converts a silent data-integrity failure into a refusal.

### Fixed
- **A PostGIS point can be written through `Update`.** The binder classified
  integer columns by substring, and `GEOGRAPHY(POINT,4326)` contains `INT`
  inside `POINT`, so a valid EWKB value was routed through the integer parser
  and refused with `expected integer, got "0101000020…"`. Type dispatch now
  matches the base type token, so `INTERVAL` and `MULTIPOINT` are covered too.
  Fixing the classifier alone was not enough: these columns have no assignment
  cast from a bound `text` parameter, so the statement then failed with SQLSTATE
  42804. `Select`/`Upsert`/`Delete` never hit this because they lower to neutral
  IR and get the compiler's `$n::TYPE` cast — `Update` alone is served from
  planner SQL and had no bridged emitter. It now casts through that same shared
  classifier, so the two write verbs cannot drift apart. `INET`, `CIDR`,
  `MACADDR` and `MACADDR8` shared the identical `Update`-only defect and are
  fixed by the same change.
- **`Upsert` on a partitioned table no longer silently writes a duplicate.**
  PostgreSQL cannot carry a unique index that omits the partition key, so UDB
  widens the generated primary key — and the emitted `ON CONFLICT` arbiter —
  with the partition column. When that column is server-owned
  (`exclude_from_insert`, generated, identity, auto-increment) the caller
  structurally cannot supply it, every insert receives a fresh server value, and
  the arbiter matches no existing row. PostgreSQL reported nothing: the upsert
  degenerated into a plain `INSERT` and wrote a second row for a key the entity
  declares unique. Such an upsert is now refused, naming both ways forward —
  include the partition column in `conflict_fields` and supply it, or use
  `Update`, which targets rows by filter and cannot insert. A caller-supplied
  partition column keeps working.
- **`null` and an empty array are typed by the column, not by the value.** The
  bridged emitter derived each parameter's type from the value it carried: a
  `null` bound as a `text` null, which a `VARCHAR` column accepted and an
  `INTEGER` column refused, and an empty array had no element to infer from so
  it bound as `jsonb`, which a `TEXT[]` column refused. Both surfaced as
  SQLSTATE 42804 (`value type does not match column`), while omitting the field
  instead tripped `NOT NULL` — so a nullable integer and an empty `TEXT[]` were
  unsaveable either way. A write placeholder is now cast to its declared column
  type whenever the bound value carries no type of its own, and an empty array
  takes its element type from that cast.
- **A native integer survives the protobuf wire boundary on every backend.**
  `google.protobuf.Value` carries one numeric kind (double), so a client sending
  a native integer arrived as `25.0` and every backend's binder saw a float
  where an `INTEGER` column was declared. v0.5.5 fixed this at the PostgreSQL
  binder alone; the integer is now recovered at the wire boundary, so MySQL,
  MSSQL, SQLite, MongoDB and Qdrant agree with PostgreSQL and both mutation
  verbs mean the same thing by a native integer. Only exactly-representable
  values inside JSON's interoperable safe-integer range are recovered — anything
  larger stays a float and still fails closed, where the documented
  decimal-string form covers the full `int64` range. Note for `JSONB` columns: a
  payload of `25.0` now stores as `25`, because protobuf cannot distinguish the
  two on the wire.
- **Native services own their migrations again.** The migration manifest
  resolved a schema's owning service through a hardcoded switch that mapped 8 of
  the 20 `udb_*` schemas the native protos declare. The other twelve — backup,
  config, control, embedding, idp, lock, metering, scheduler, search, vault,
  webhook and workflow — resolved to no owner and were filtered out. Their
  tables were still created, because bootstrap DDL is generated from the
  unfiltered schema set, but the diff/apply engine and the ledger manifest never
  saw them: schema evolution went unmanaged and `udb plan` / `drift` /
  `manifest-export` produced a manifest missing those tables. Owners now resolve
  from the descriptor-derived service registry, so adding a native service no
  longer requires extending a switch for its tables to migrate.

## [0.5.5] - 2026-08-11

Patch release fixing a mutation-verb inconsistency reported from production, a
WebAuthn assertion failure, and a restore path that could never succeed. No
wire-protocol change; `^0.5.4` consumers should upgrade.

### Fixed
- **`Update` now accepts a native client integer, exactly as `Upsert` does.**
  protobuf `Struct` carries every number as a double, so a client sending a
  native integer (Go `25`, JS `25`) reached the binder as `25.0`. `Update`
  refused it with `expected integer, got 25.0` while `Upsert` accepted the same
  value on the same column, so the correct encoding depended on which verb you
  called and a mistake surfaced as a server error rather than a constraint at
  the call site. Integral doubles now bind; a fractional or out-of-range double
  is still refused rather than silently truncated.
- **`AuthnService.FinishWebAuthnAuthentication` completes.** Consuming the
  WebAuthn challenge read a tenant-scoped message with an empty tenant, which
  the IR compiler refuses (`tenant_scope_required`), so a valid assertion still
  returned INTERNAL. The authenticated user's tenant is now threaded through.
- **`BackupService.RestoreTenant` can restore onto a fresh tenant again.** The
  fresh-target guard probed every tenant-scoped table, including
  `udb_metering.usage_events` — which metering populates for the target tenant
  when the restore RPC is admitted, before the probe runs. The guard therefore
  detected the broker's own bookkeeping and refused every cross-tenant restore.
  Platform-bookkeeping relations are now excluded from the probe; they are not
  restored from a backup either, so no tenant data can be masked.
- **Restore refusals name the blocking relations**, instead of only reporting a
  row count that gave an operator nothing to act on.

### Added
- A build-time ratchet (`cargo test`) over every
  `native_service_context(.., "")` call site. That helper falls back to the
  `x-udb-project-id` header, which the entity layer then applies as a query
  predicate — the defect behind three broken reads in 0.5.4. New occurrences now
  fail the build.

## [0.5.4] - 2026-08-11

Patch release fixing four native-service reads that failed against real
multi-project traffic, all surfaced by the post-release SDK benchmark. No
wire-protocol change; `^0.5.3` consumers should upgrade.

### Fixed
- **Native reads no longer inherit the request-context project as a filter.**
  `AssetService.GetAsset`/`ListAssets` and `NotificationService.GetNotification`
  built their read context with a helper that falls back to the
  `x-udb-project-id` header, which then reached the query as an extra predicate.
  Against a UUID-typed `project_id` a human project code (for example the
  default project) failed the bind outright with `INVALID_ARGUMENT`
  ("uuid params must be UUID strings"); where the column is textual it silently
  filtered out rows the caller owns, returning `NOT_FOUND` for a real record.
  These reads are now scoped by tenant only, matching `StorageService`. Writes
  are unaffected — they persist the project supplied on the request.
- **`AuthnService.FinishWebAuthnAuthentication` no longer fails INTERNAL.** The
  post-assertion passkey update (sign count, `last_used_at`) went through the
  generic native-store seam with an empty tenant, which that seam refuses
  fail-closed, so a successful assertion still surfaced
  "update WebAuthn passkey failed". The authenticated user's tenant is now
  threaded into the update.

### Changed
- The post-release SDK live benchmark harness seeds a disposable tenant for the
  privileged `AdminPurgeTenant`, a dedicated grantless service account for
  `TransferServiceAccountGrant`, and register-consistent descriptors for
  `FinalizeUpload`; the results collector no longer aborts on the Go harness's
  `NO-BODY` status. These are test-harness and CI changes only.

## [0.5.3] - 2026-08-09

Patch release making insert-via-Upsert reliable for database-generated keys and
making default-deny authorization substantially easier to bootstrap and debug.
No wire-protocol change; `^0.5.2` consumers should upgrade.

### Fixed
- **Upsert identity with generated serial primary keys.** When a record omitted
  its database-assigned primary key and contained two or more `*_id` fields, UDB
  could not name the returned row reliably. The planner now distinguishes the
  generated key from usable identity fields, honors explicit `conflict_fields`
  for disambiguation, and returns a named diagnostic when identity remains
  ambiguous instead of silently choosing the wrong field.
- **Conflict-field diagnostics.** Invalid `conflict_fields` errors now identify
  the accepted fields and the insert-via-Upsert shape needed for a generated
  primary key.

### Added
- **`udb authz seed`.** A straightforward offline Casbin policy seeder writes
  the enforced `udb_authz.policy_rules` rows atomically and idempotently, rejects
  obsolete `data.*` action aliases, and can emit a reproducible policy seed.
- **Actionable authorization denials.** Default-deny and no-matching-policy
  errors now name the three common mismatches—RPC action token, canonical tenant
  UUID, and proto message type—and point operators to `udb authz seed`.
- **UDB agent skills and operator guidance.** The Claude/OpenAI/Ollama skill
  package now covers service authentication, the three authorization surfaces,
  native-service routing, RPC/security inventories, and the UDB contributor
  codebase map, with deterministic wrapper/reference drift checks.

## [0.5.2] - 2026-08-07

Patch release closing a live-reported audit-integrity and write-path correctness
defect, each with a deliberate fail-without-fix regression test. No behavior
changes for correct callers; `^0.5.1` consumers should upgrade.

### Fixed
- **Audit log no longer records mutations that did not happen.** An `Update` (or
  `Delete`) whose filter matched zero rows returned success *and* emitted an
  `update`/`delete` audit event carrying a `resource_uri` and `checksum_sha256`
  that implied a modified record — the audit trail, a regulator-facing artefact,
  claimed a write that never occurred. No audit event is now emitted when a
  mutation affects zero rows, gated at every emission site: unary
  upsert/update/delete, bulk compare-and-set, and the `BeginTx` transaction path
  (which carried the same bug).
- **`column = NULL` filters are rejected on writes, symmetric with reads.** A bare
  `null` filter value — which every SDK produces when a caller passes a language
  `nil`/`None` — compiled to `col = NULL` on the update/delete path. That is always
  UNKNOWN in SQL, so it matched zero rows and reported success while changing
  nothing. The write path now returns a `Malformed` error directing callers to the
  `IsNull` operator (e.g. `{"col": {"$is_null": true}}`), the same guard the read
  path already enforced.

## [0.5.1] - 2026-08-07

Patch release closing seven consumer-reported defects that blocked upgrade,
schema evolution, and service-account deploys — each with a deliberate
fail-without-fix regression test. No behavior changes beyond the fixes; `^0.5.0`
consumers should upgrade.

### Fixed
- **Composite-key writes.** The row-revision store bound a composite primary key's
  NUL separator into the `text` `row_key`; PostgreSQL rejects `0x00` during bind
  decode, so every write to a multi-column-key entity failed fail-closed
  (`row revision store unavailable`). The diagnostic `row_key` now renders the
  separator as U+001F (the unique `revision_key` still hashes the original).
- **Service-account login.** `AuthnService/Login` → `AuthenticateBearer` now returns
  `ACCOUNT_KIND_SERVICE_ACCOUNT` instead of `ACCOUNT_KIND_UNSPECIFIED`: the account
  kind is minted as a JWT claim, decoded on the verified principal, and carried
  through every login/validate path.
- **Migration approval — dual-gate deadlock.** Startup no longer runs two
  independent approval gates that demanded incompatible operation counts (a
  from-empty artifact subset vs the full prior→current diff), which deadlocked any
  upgrade — and every subsequent schema change — carrying both bootstrap artifacts
  and a schema diff. One canonical change set is computed and approved once, before
  any mutation, and both apply phases authorize from it.
- **Migration approval — producer/consumer divergence.** `udb plan` and `serve` now
  share one `canonical_change_set` (`diff_manifests` + `diff_all_backends`), so the
  CLI and the startup gate agree on operation count. `udb plan --emit-approval-plan
  <path>` writes the exact `ExportedPlan` serve accepts (same `operations_hash`,
  `blocked` as an array) — so approving a migration no longer requires a deliberate
  failed startup to read serve's expected hash. On rejection serve now names the
  operations it computed.
- **DropUnique dropped the wrong object.** Removing a column-level `unique: true`
  emitted `DROP INDEX IF EXISTS "<schema>"."<column>"` — the column name, not the
  `uidx_<schema>_<table>_<column>` index UDB created — so it silently no-op'd under
  `IF EXISTS`, recorded itself `applied`, and left the unique index (and its
  409-on-the-second-row) in place forever. It now names the generated index.
- **Concurrent bootstrap DDL race.** Startup applied bootstrap SQL artifacts in
  parallel by default, racing on shared PostgreSQL catalog rows
  (`tuple concurrently updated`) and crash-looping non-deterministically. DDL
  concurrency now defaults to **serial**; opt into parallelism with
  `UDB_DDL_CONCURRENCY=N`, which additionally retries the transient error and names
  the cause on exhaustion.
- **Cross-package enum codegen.** `udb sdk generate` (Go entity layer) now qualifies
  an enum declared in a different proto package by importing that package via its
  own `go_package`, instead of failing closed on a NOT NULL cross-package enum.

## [0.5.0] - 2026-08-05

First "usable" stable release: a broad security/correctness remediation across the
served path plus new native primitives, with a revert-proof, served-path end-to-end
test for every fix. Semver-minor (behavior changes), so `^0.4.x` consumers do not
auto-pull it.

### Fixed
- **Cross-tenant isolation.** Object-store keys and search/vector point-ids are now
  tenant-namespaced (a tenant can no longer read/overwrite/delete another tenant's
  objects or clobber their vectors); the Postgres IR compiler AND's a
  defense-in-depth tenant predicate into reads/updates/deletes, so a body-supplied
  foreign `tenant_id` filter affects zero rows.
- **Wire-codec round-trip.** Postgres `real`/non-text arrays, MySQL/MSSQL temporal
  columns (incl. bare MSSQL `DATE`/`TIME`), Cassandra typed columns, `BYTEA` bytes,
  and JSONB structured values now round-trip exactly instead of collapsing to NULL,
  empty, or double-encoded strings.
- **Idempotency.** Mutation dedup binds a canonical request hash — the same key with
  different inputs conflicts (`FAILED_PRECONDITION`) instead of replaying a bogus
  success; the claim runs before CAS, so a response-loss retry replays the stored
  outcome rather than a spurious precondition failure.
- **Soft-delete.** A Delete on a `soft_delete` entity stamps the tombstone column via
  an UPDATE instead of physically deleting the row, and ordinary reads exclude
  tombstoned rows by default.
- **2PC recovery.** XA commit/rollback are idempotent (an already-terminal xid is no
  longer false-escalated to manual review) + a MySQL orphan-prepare sweep.
- **Projection read fence.** Read-your-writes matches projection work by its natural
  key and counts FAILED/DEAD_LETTER tasks as pending, so a projection-backed read
  genuinely waits (or fails honestly) instead of clearing vacuously.
- **JWKS bearer verification.** The JWKS fetch is timeout-bounded and forced refreshes
  are rate-limited, closing an unauthenticated blocking-DoS on JWKS-mode brokers.
- Resource-op SQL-injection guard; webhook signing secret sealed at rest; OIDC issuer
  locked to the resolved provider; CDC events carry verified actor/correlation.

### Added
- Opaque broker-managed **row revision** with expected-revision CAS on Update/Delete.
- **Lock-fencing at mutation commit** (`lock_name` + `fencing_token` validated against
  LockService in the same transaction).
- Bounded, request-hash-idempotent **bulk CAS** (`DataBroker.BulkCas`).
- Durable, GC-converging **hard delete** for storage objects.
- Privileged cross-tenant **`TenantService.AdminPurgeTenant`**.
- **`BeginTx` expected-CAS** + `cdc_required` fail-closed delivery.
- Atomic **`AuthnService.TransferServiceAccountGrant`** (service-identity cutover under
  revision CAS) + enterprise native-connection SDK facades.

## [0.4.37] - 2026-08-04

Go SDK consumer fixes. Two independent defects — each confirmed against the
checksum-verified official v0.4.36 release — blocked proto-driven Go consumers:
one made generated entity code uncompilable, the other put a stale second
tenant/project identity on every enterprise call. No proto changes; no Rust
runtime data-path changes (the fixes are the Go code generator and the Go SDK).

### Fixed
- **`sdk generate --project-proto --lang go` emitted uncompilable Go.** Two
  generator defects in `src/cli/sdk_gen.rs`:
  - Go field/getter identifiers were derived by a home-grown
    underscore-to-PascalCase pass that mishandled letter/digit boundaries, so a
    legal proto field like `proj4text` produced `Proj4text` / `GetProj4text`
    where `protoc-gen-go` emits `Proj4Text` / `GetProj4Text`. `go_pascal` is now
    a faithful port of `protoc-gen-go`'s `GoCamelCase`, verified against real
    generated getters (`checksum_sha256`→`ChecksumSha256`,
    `int64_values`→`Int64Values`, `p99_execution_ms`→`P99ExecutionMs`, …).
  - Every typed repository `List` declared an `int64` count but returned
    `udbclient.Page.TotalCount` (`int32`) directly, which does not compile. The
    count is now widened with `int64(page.TotalCount)`.
  Guarded by Rust unit tests (`go_pascal` contract + rendered-List widening) and
  a Go compile-contract test (`TestEntityRepoGeneratedContract`) pinning the
  generated repository call shapes against the shipping SDK.
- **`ConnectEnterprise` carried a stale pre-login tenant/project identity.** The
  enterprise connection's metadata interceptor was owned by a `GeneratedClient`
  distinct from `Udb.Generated`, so tenant adoption and bearer refresh updated a
  different object while the connection kept appending the pre-login
  `x-tenant-id` / `x-udb-project-id` hints next to the canonical values — so
  `DataContext` / `NativeContext` calls carried conflicting repeated identity
  headers. Fixed by (a) exposing the single interceptor-owning `GeneratedClient`
  as `Udb.Generated` (`sdk/go/udbclient/project.go`) so adoption/refresh update
  the object the connections actually read, and (b) making the interceptor
  idempotent (`sdk/go/udbclient/generated_client.go`) so it injects a header only
  when the caller has not already set it — restoring the "each identity header
  exactly once" contract. Guarded by a served-path test
  (`TestConnectEnterpriseEmitsCanonicalSingletonMetadata`) asserting singleton
  canonical headers on data + native calls across separate targets and after a
  forced bearer refresh.

## [0.4.36] - 2026-08-02

Capability-lie remediation release. A 10-agent capability-lie sweep found ~24
confirmed cases where a capability was configured, advertised, or security-gated
but its runtime was a stub, no-op, or silent fallback (the same bug class as the
0.4.34/0.4.35 audit-sink saga). This release fixes them, adds two anti-drift
lints so they cannot silently return, and repairs a migration-ledger schema skew.
No proto changes.

### Security
- **CRITICAL — SAML XML Signature Wrapping (XSW) authentication bypass.**
  `validate_response` verified *a* signature over the SAML response but never
  bound the signed reference to the assertion it returned, so an attacker could
  wrap a validly-signed assertion around an injected, unsigned attacker
  assertion and authenticate as anyone. `idp/saml.rs` now rejects any response
  that does not carry exactly one assertion, and requires the signed reference to
  point at either the `Response` (single-assertion-guaranteed) or the exact
  `Assertion` it returns — appended/wrapped assertions are refused fail-closed.
  Covered by `saml_wrapped_response_is_rejected`,
  `saml_appended_second_assertion_is_rejected`, and a positive
  `saml_single_signed_assertion_still_passes`.

### Fixed
- **Cross-tenant read/write leaks in several compilers and executors.** Tenant/
  project scope predicates were dropped on paths that advertised tenant
  isolation: MySQL/SQLite/MSSQL read+delete+search (`scoped_where_clause` now
  ANDs the context predicate into every filter), MongoDB and Neo4j aggregate
  (`$match`/`WHERE` now inject the tenant predicate), Redis (executor is now
  namespaced `udb:{project}:{tenant}:` and scans are scoped), and Qdrant search
  (tenant filter is ANDed into the query). Pinecone by-id fetch/delete now
  **fail closed** under a tenant context instead of silently returning an
  unscoped point. Each is covered by a predicate-injection test.
- **Security annotations that were decorative are now enforced.** The
  `method_security` tower layer projected only 12 of the 16 authored
  `EndpointSecurityContract` fields; assurance-level (AAL/`acr`), owner-field,
  rate-limit policy ref, and audit-event-type are now carried onto
  `MethodSecurity` and enforced (`required_assurance_level` gate, body-owner
  guard, policy-keyed public rate-limit bucket). A new exhaustive
  `every_endpoint_security_field_is_enforced_or_whitelisted` test destructures
  the contract so a newly-added field fails to compile until it is wired.
- **Fail-closed / honest-close corrections.** `UDB_AUDIT_SINK=kafka` is now
  rejected at config-validate time (the Kafka audit transport is unimplemented,
  previously a silent stdout fallback); Weaviate `NOT` filters are rejected
  instead of silently dropped; capability advertisements corrected to match
  runtime (ClickHouse `supports_rls=false`, object stores `supports_ttl=false`,
  Cassandra `supports_schema_migration=false`); the signing-provider and
  compliance-encryption facts are now derived from real configuration at startup
  (fail-closed) rather than advertised unconditionally; the local rate-limiter
  path no longer opens wide when Redis is absent.
- **Two anti-drift lints** (`plugin.rs`, `method_security.rs`) assert every
  advertised backend capability matches a runtime allowlist and every security
  contract field is enforced-or-whitelisted, so this bug class fails the build
  if it returns.
- **Migration ledger: `migration_runtime_state.last_error_id` schema skew.** The
  Go UDB migration service's runtime-state upsert writes `last_error_id`, but the
  canonical DDL (`control::tracker`) never declared the column and — unlike
  `schema_migrations` — carried no `ALTER ... ADD COLUMN IF NOT EXISTS` upgrade
  guard, so a database bootstrapped by an older UDB failed at bring-up with
  `cannot persist initial runtime state: pq: column "last_error_id" ... does not
  exist`. The DDL now declares `last_error_id BIGINT NULL` (soft reference to
  `migration_error_log.id BIGSERIAL`) and adds the idempotent upgrade guard so
  pre-existing tables self-heal on the next bootstrap.

## [0.4.35] - 2026-07-31

### Fixed
- **Durable Postgres audit sink: silent-failure hardening + startup validation.**
  0.4.34 wired the sink correctly (verified: a real-crate test now exercises
  `UdbConfig::from_env()` + `emit_audit` against Postgres and asserts a row
  persists), but its background writer **exited on the first `ensure_table`/insert
  error and never came back** — so a transient or misconfigured sink silently sent
  every subsequent audit to stdout, indistinguishable from a working sink. Three
  changes make it robust + observable:
  - The writer **never exits** — it lazily (re)creates the table until it sticks and,
    on any failure, falls back to stdout *visibly* and retries the next event
    (self-healing instead of permanently dead).
  - New **startup fail-closed validation** (`serve()`): when `UDB_AUDIT_SINK=postgres`
    the audit table is created at boot; success logs `durable Postgres audit sink
    ready`, failure logs the exact reason and, under fail-closed, **refuses to
    start** — a broken sink can no longer masquerade as working.
  - The audit table PK is now `BIGSERIAL` (no `gen_random_uuid`/pgcrypto dependency;
    works on older Postgres).
  Covered by `runtime::core::audit::tests::repro_real_config_and_emit_persists`
  (env-gated live test).

## [0.4.34] - 2026-07-31

### Fixed
- **The Postgres audit sink now actually persists (was a stub → stdout).** With
  `UDB_AUDIT_SINK=postgres` the data-plane audit emitter had never written to
  Postgres — it fell back to stdout with a "transport not yet wired" warning, while
  the fail-closed startup gate accepted `UDB_AUDIT_SINK=postgres` as a *durable*
  sink. That was a capability lie: enabling fail-closed left the audit trail going
  to stdout. `core::audit` now wires a real, self-creating durable sink — a bounded
  background writer creates the configured `UDB_AUDIT_PG_TABLE`
  (`CREATE SCHEMA`/`CREATE TABLE IF NOT EXISTS`, mirroring the auth-plane
  `PostgresAuditLogSink`) and INSERTs each committed mutation off the request path.
  Best-effort: a full queue / unreachable audit DB falls back to stdout with a
  warning (never silently dropped) and never blocks the write. The table name is
  validated as a safe qualified identifier before interpolation. `UDB_AUDIT_SINK`
  (data-plane mutations) and `UDB_AUDIT_EXPORT_POSTGRES=1` (auth-plane
  `udb_system.auth_audit_log`) are two independent sinks — both documented in
  `docs/enterprise-deployment.md` §2.1.
- **Fail-closed durable-audit gate is now honest.** `durable_audit_sink_declared()`
  no longer accepts `UDB_AUDIT_SINK=database`/`durable` (which resolve to
  `AuditSinkKind::None` — *no* sink); it accepts only the values that actually
  persist (`postgres`/`pg`, now real) plus the auth-plane export
  (`UDB_AUDIT_EXPORT_POSTGRES=1`). Kafka remains an honestly-warned stdout fallback.

## [0.4.33] - 2026-07-31

Closes the three items that shipped deferred in 0.4.32 (no-deferral follow-through)
plus a fail-closed enterprise-bring-up ergonomics fix. No proto changes.

### Fixed
- **`UDB_FAIL_CLOSED` no longer forces the broker to terminate its own TLS.** The
  fail-closed AUDIT posture (deny-on-error + durable audit sink) was coupled to the
  full production transport checklist, so enabling it demanded TLS + service identity
  even behind an edge TLS proxy / service mesh. New **`UDB_TRUSTED_TRANSPORT=true`**
  is an explicit, auditable operator acknowledgment that transport is secured
  upstream — it satisfies the TLS + service-identity gates while every other gate
  (auth, durable audit sink, header-scopes) stays enforced. Unset, transport gates
  are unchanged. The startup gate already lists all unmet requirements at once; the
  new escape hatch + a from-scratch fail-closed recipe are documented in
  `docs/enterprise-deployment.md` §2.1. Covered by a `validate_production` unit test.

### Added / Changed (deferred-item completion)
- **Scheduler per-job timezone / DST.** Cron next-fire is now DST-correct: a job
  carries an IANA timezone in its existing opaque `payload` JSON (`{"timezone":
  "America/New_York"}`, no proto change), evaluated via the newly-vendored
  `chrono-tz`. Spring-forward gaps resolve to the post-transition instant and
  fall-back overlaps to the earlier instant; a process default is set with
  `UDB_SCHEDULER_TZ`; an invalid zone name is rejected at `CreateJob`. No timezone =
  UTC (unchanged).
- **Backup retention + scheduled backups now actually run.** A leader-elected
  maintenance worker (`WORKER_BACKUP_RETENTION`, interval `UDB_BACKUP_MAINTENANCE_INTERVAL_SECS`,
  default 300s) enumerates every enabled `BackupPolicy` cross-tenant and enforces
  `retention_days`/`max_retained_backups` (prunes old runs + their objects) and fires
  due scheduled backups (`schedule_cron`) via the internal backup routine — closing
  the previously-inert policy columns / unbounded run accumulation.
- **Vault: full encrypt-vs-HMAC key isolation.** A dedicated `hmac-sha256` transit
  algorithm makes the three purposes mutually exclusive — an `aes256-gcm-siv` key
  encrypts/decrypts only, `ed25519` signs only, `hmac-sha256` MACs only (0.4.32
  separated signing from HMAC but still let one symmetric key both encrypt and MAC).

## [0.4.32] - 2026-07-30

Native-service upgrade — batch 2, plus a full cross-service gap-review hardening
pass. Continues the no-deferrals plan implementation across all five services
(transactional Vault, Embedding erasure + Matryoshka, richer Notification delivery,
Search/vector tenant-filter completeness, LiveQuery knobs) plus a fail-closed
audit-sink ergonomics fix — and then closes a read-only gap review spanning every
native service (see the security-hardening section below). No proto changes.

### Fixed
- **Fail-closed startup now accepts the durable Postgres audit sink.**
  `UDB_FAIL_CLOSED=true` previously refused to start unless an external HTTP sink
  (`UDB_AUDIT_SINK_URL`) was set. It now also accepts the always-on durable
  Postgres audit log via `UDB_AUDIT_SINK=postgres` (the append-only
  `udb_system.auth_audit_log` that `udb compliance evidence` chain-exports), so a
  single-node Postgres deployment can enable fail-closed with no external endpoint.
- **Weaviate/Pinecone vector search now enforce the tenant filter** (same
  cross-tenant leak class fixed for Elasticsearch in 0.4.30): the Weaviate GraphQL
  `where` and the Pinecone metadata `filter` now AND in the tenant scope, over the
  `_tenant_id` the generic upsert already stamps.
- **Vault `PutSecret` CAS is now a true compare-and-swap** — a concurrent
  duplicate on `(tenant_id, secret_path, version)` returns a clean retryable
  `ABORTED` (was an opaque Postgres `23505`). `rotate_transit_key` and multi-version
  `DestroySecret` are now single transactions (no observable "zero ACTIVE key"
  window; accurate destroyed count). `get_secret` no longer returns soft-DELETED
  values for an explicit version.
- **Embedding right-to-erasure completes on non-Qdrant backends.** Teardown /
  row-delete / stale-chunk cleanup now dispatch portable deletes for
  Elasticsearch / Pinecone / Weaviate (previously Qdrant-only, so a delete event
  stayed pending forever). ES also gains a real collection alias at register
  (fixing ES Retrieve).
- **Notification: a missing recipient address no longer loops forever** — an
  EMAIL/SMS/PUSH intent with no address is recorded FAILED with a clear reason
  (IN_APP, legitimately address-less, is unaffected).

### Added / Changed
- **Vault:** per-tenant transit-op quota (`UDB_VAULT_TRANSIT_QUOTA_PER_MINUTE`);
  keyset-paginated `ListSecrets` with a correct `total_count`; dedicated audit
  topics for `GenerateDataKey`/`Rewrap`. DEKs, the AEAD nonce, and dynamic DB
  passwords now draw from the OS CSPRNG (`random_32_bytes`/`random_bytes`) instead
  of concatenated UUIDs.
- **Embedding:** Matryoshka truncated-dim serving is now active end-to-end
  (`UDB_EMBEDDING_MATRYOSHKA_STRATEGY`); `parent_window` neighbor-text gathering is
  one payload-only query instead of N ANN searches; the two duplicate similarity
  implementations are one shared metric-aware `similarity`; registry/chunking/
  backoff defaults are `UDB_EMBEDDING_*` knobs.
- **Notification:** per-provider auth schemes (bearer / api-key / basic /
  hmac-SHA256), a provider idempotency key (crash-retry can't double-send), real
  response message-id extraction (header or JSON path), and a bounded HTTP
  delivery timeout (`UDB_NOTIFICATION_DELIVERY_TIMEOUT_SECS`).
- **Search:** operator-tunable RRF `k` and per-index/modality `fusion_weights`
  (`UDB_SEARCH_RRF_K`, `UDB_SEARCH_FUSION_WEIGHTS`); per-index vector distance and
  text analyzer resolved from the index `metadata_json`.
- **LiveQuery:** `UDB_`-prefixed buffer knob (with a deprecated alias),
  snapshot-limit env overrides, and an idle-stream keepalive
  (`UDB_LIVEQUERY_KEEPALIVE_SECS`) so LB idle timeouts don't reap healthy streams.
- **Shared:** a constant-time byte-slice compare (`constant_time_eq_bytes`).
- **Search full-text execution (`SEARCH_MODE_TEXT`).** A text-only query now
  executes a real Elasticsearch `multi_match` (BM25) over the stored text,
  tenant-scoped, via a new mediated `vector_text_search` seam (no proto change) —
  previously it failed closed. Qdrant text-only stays fail-closed with a typed
  capability error (needs a payload full-text index) pending its mediated path.
- **Notification exponential backoff + DLQ.** The delivery worker now spaces
  retries with capped exponential backoff + equal jitter (keyed off the attempt
  row's `attempt_count`/`updated_at`, no schema change;
  `UDB_NOTIFICATION_BACKOFF_BASE_SECS`/`_CAP_SECS`), and emits a once-per-log
  dead-letter event (`udb.notification.delivery.dead_lettered.v1`) when a log is
  exhausted, so operators can alert on DLQ depth.
- **LiveQuery durable resume + metrics + one tenant-scope boundary.** `Subscribe`
  accepts an `x-udb-livequery-resume` cursor and replays missed changes from the
  durable CDC journal (bounded by `UDB_LIVEQUERY_RESUME_REPLAY_LIMIT`) before
  handing off to the live feed, stamping each change's `event_id`. The delta path
  is now metered (forwarded / dropped-by-scope / dropped-by-filter / backpressure
  / lag counters + a per-tenant active-stream gauge). The tenant-scope check now
  delegates to the canonical engine-tail matcher (one leak boundary, no divergent
  copy).
- **Vault fail-closed sealing.** `UDB_VAULT_REQUIRE_MASTER_KEY=true` seals the
  vault when only a dev plaintext passthrough is available, so a secrets engine
  never silently stores DEKs in the clear regardless of the global dev default.
  (The concrete external `AwsKmsProvider` remains omitted by the project's
  documented offline-vendoring constraint.)

### Security hardening (cross-service gap-review pass)
A read-only gap review spanning every native service surfaced (and this release
fixes) the following. No proto changes; all fixes are fail-closed.

- **Backup: cross-tenant restore is now gated on the caller's verified claim, not a
  request bool.** `RestoreTenant` previously trusted `allow_cross_tenant` from the
  wire; it now requires the caller to be a cross-tenant admin (`is_cross_tenant_admin()`)
  and derives the privileged flag from the claim — closing an inject-A's-rows-into-B
  path (principals/api-keys/credentials). Restore also verifies the backup manifest
  against its recorded SHA-256 and treats an empty per-table checksum as a failure
  (an object-store writer can no longer repoint objects at another tenant's artifact),
  and the fresh-target guard now runs inside the restore transaction.
- **Webhook: SSRF hardening.** Delivery no longer follows redirects
  (`redirect::Policy::none()`, so a `302`→link-local/metadata is refused), pins the
  validated IP for the connection (closes a DNS-rebind TOCTOU), applies a per-delivery
  timeout (`UDB_WEBHOOK_DELIVERY_TIMEOUT_MS`) with bounded per-tenant concurrency
  (`UDB_WEBHOOK_DELIVERY_CONCURRENCY`, no head-of-line blocking), and signs a
  timestamp with the body (`X-Udb-Timestamp`) to bound replay.
- **Auth: break-glass can no longer be self-asserted.** The governance authorizer now
  authorizes `break_glass` against the caller's VERIFIED `break_glass_admin` role
  (over-the-wire path) instead of the request-supplied `actor.break_glass` bool — a
  caller can no longer skip the standing-scope / SoD gate.
- **Tenant: SUSPENDED/INACTIVE now has enforcement teeth.** A fail-closed request-time
  status gate rejects a suspended tenant's live tokens immediately (not at TTL);
  `CreateTenant` now validates/authorizes `parent_tenant_id` and no longer discloses an
  existing tenant's UUID/status (or emits a spurious `tenant.created`) on a duplicate code.
- **Workflow: sagas actually compensate.** A timed-out/failed saga with completed steps
  now transitions to COMPENSATING (reverse-order compensation) instead of settling FAILED
  with steps left applied; COMPENSATING instances are non-signalable; the signal path
  serializes with `SELECT … FOR UPDATE` (no lost signal); and the previously-dead
  `WAITING_SIGNAL`/`pending_signal` path is now a working opt-in signal-gated wait.
- **Vault: transit hardening.** `BatchDecrypt` is bounded
  (`UDB_VAULT_MAX_BATCH_DECRYPT_ITEMS`); the per-tenant transit quota now also charges
  the KEK-unwrapping RPCs (`Decrypt`/`BatchDecrypt`/`GenerateDataKey`/`Rewrap`/`Verify`);
  transit keys are purpose-separated (an Ed25519 signing key is refused for HMAC and vice
  versa); the fixed-window quota counter evicts idle tenants.
- **Embedding/Search (portable vector backends): reachable read bugs fixed.** Weaviate
  vector search was a silent stub returning `[]` — it now parses the response (cosine-
  normalized) and reads/writes the same physical class; Elasticsearch-backed hits are
  unwrapped to the flat point shape, fixing empty provenance AND an own-tenant leak of
  internal keys + the raw vector; ES vector scores are de-offset to true cosine; and
  `parent_window` neighbor scoping is honored on portable backends.
- **LiveQuery durable resume: no lost sends, filter parity.** Replay now accumulates up
  to the limit of the subscriber's OWN in-scope rows via a bounded paginated scan
  (previously the SQL `LIMIT` was applied before the tenant filter, so a busy shared
  entity could dilute a tenant's replay to empty), and replayed changes now pass the
  subscriber's `user_filter` like the live path.
- **Notification: exactly-once dead-letter + opt-out on retry.** `RetryNotification` now
  resets the delivery-attempt budget in the same transaction as the resurrection (no more
  double dead-letter / one-shot retry), and recipient opt-out is enforced by the delivery
  worker and retry path, not only at send.
- **Scheduler:** atomic per-tenant job quota (advisory-lock + guarded insert, no TOCTOU),
  quadrennial/leap-day crons resolve instead of being rejected/dead-lettered, fired events
  carry a stable `(job_id, scheduled_slot)` idempotency key, and CRUD outbox events are
  enqueued inside the mutation transaction.
- **Storage/Asset/Lock:** derived asset writes stamp server-side encryption
  (`UDB_STORAGE_SERVER_SIDE_ENCRYPTION`; native presign-PUT fails closed when SSE is
  required), object keys reject path traversal, `StartPipeline` compensates to FAILED
  instead of stranding RUNNING rows, and lock fencing tokens are per-lock monotonic under
  the lease (independent of the outbox) and bumped on lapsed re-acquire.

Known fast-follow (tracked, not shipped in 0.4.32): the leader-elected trigger for backup
retention pruning + scheduled backups (the tested `prune_tenant_backups` primitive ships,
its cross-tenant scheduler spawn does not); per-job scheduler timezone/DST (needs a proto
field + a vendored IANA-tz crate); and full encrypt-vs-HMAC key isolation on a shared
symmetric key (this release separates signing from HMAC).

## [0.4.31] - 2026-07-30

Native-service upgrade release. Implements the tractable items from the
native-service upgrade review across all five reviewed services (notification,
vault, search, live-query, embedding): correctness/robustness fixes, per-tenant
fairness, and operator-tunable knobs. No proto changes; no feature removed.

### Added / Changed
- **Notification — bounded delivery retries.** A failing provider was re-POSTed
  every interval forever. A delivery attempt now moves the log to `FAILED` once
  `attempt_count` reaches `UDB_NOTIFICATION_DELIVERY_MAX_ATTEMPTS` (default 6),
  removing it from the PENDING work queue; below the ceiling it stays PENDING
  (bounded auto-retry). `RetryNotification` now retries only the `FAILED` state
  (resetting the retry budget) — it no longer resurrects `SUPPRESSED` (opted-out)
  rows, closing an opt-out-bypass compliance gap. Delivery batch size is now
  `UDB_NOTIFICATION_DELIVERY_BATCH`. (Exponential backoff + DLQ need a
  `next_attempt_at` schema column and remain deferred.)
- **Vault — hardening.** `DestroySecret` now requires the `confirmation_token`
  to equal the target `secret_path` (an irreversible crypto-shred must name its
  path). The DB-lease reaper logs-and-continues on a single un-droppable role
  instead of aborting the batch. `BatchEncrypt` rejects oversized input
  (`UDB_VAULT_MAX_BATCH_ENCRYPT`, default 256). New knobs
  `UDB_VAULT_MAX_VERSIONS_SCAN` and `UDB_VAULT_DB_LEASE_REAPER_BATCH`.
- **Search — pagination, robustness, mode.** Deep pagination is fixed: each index
  now fetches `offset + page_size` candidates (a fixed `top_k` made page 2+
  empty) and a `next_page_token` is emitted only when a further page truly
  exists. A single failing index is skipped (logged) so a multi-index search
  still returns the healthy indexes; the whole search fails only if every target
  errors. `SearchRequest.mode` is now enforced (a mode that contradicts the
  supplied `query_text`/`query_vector` is rejected). New knobs
  `UDB_SEARCH_MAX_TOP_K`, `UDB_SEARCH_MAX_INDEXES_PER_TENANT`.
- **LiveQuery — global cap + classification.** A process-wide concurrent-stream
  ceiling (`UDB_LIVEQUERY_MAX_STREAMS_GLOBAL`, default 4096) now bounds total
  streams across tenants (the per-tenant budget alone did not). `change_op` now
  classifies `upsert` by the topic verb (created/inserted → INSERT) instead of
  always UPDATE. Predicate values coerce to numeric only in canonical form, so a
  leading-zero business string (e.g. `"0123"`) binds as text, not `123`.
- **Embedding — unified similarity + fairness.** The two duplicate cosine/
  similarity implementations are consolidated into one metric-aware
  `similarity(metric, a, b)` (higher-is-better for every metric), making the
  fresh-buffer and MMR paths consistent (fixing EUCLID read-your-writes ordering).
  The read-your-writes fresh buffer is now sharded per tenant, so a write-heavy
  tenant can no longer evict another tenant's entries. The rerank URL, candidate
  cap, MMR over-fetch, and rerank timeout are now config knobs
  (`UDB_EMBEDDING_RERANK_URL`/`_MAX_CANDIDATES`/`_MMR_OVERFETCH`/
  `_RERANK_TIMEOUT_SECS`).

### Deferred (tracked in the private upgrade plan)
- Notification exponential backoff + DLQ; shared native-delivery worker.
- Vault transactional `PutSecret` CAS / atomic `rotate_transit_key`; KMS master KEK.
- Search full-text-only execution path (`SEARCH_MODE_TEXT`).
- LiveQuery durable resume from the CDC journal; delta-path metrics.
- Embedding non-Qdrant portable teardown; Matryoshka truncated-dim cutover.

## [0.4.30] - 2026-07-30

Native-service hardening release. A rigorous review of the incomplete native
thin-layer services (vault, search, embedding, live-query, notification) fixed
one CRITICAL cross-tenant data leak, two cross-tenant/isolation bugs, and two
correctness bugs, plus a security-crypto de-duplication. No feature was removed.

### Breaking / wire changes
- None. No proto changes; all fixes are behavioral/internal.

### Fixed
- **CRITICAL — Search (Elasticsearch) cross-tenant read leak.** The Elasticsearch
  vector-search path ran `match_all` and ignored the tenant filter entirely, and
  ES documents carried no tenant tag — so an ES-backed index could return other
  tenants' documents. The generic (non-Qdrant) vector upsert now stamps
  `_tenant_id`/`_project_id` onto every point payload (mirroring the Qdrant
  executor's write-time stamp), and the ES `_search` query now AND's in a `term`
  filter on `payload._tenant_id.keyword`. (Operators with a custom ES mapping must
  ensure `_tenant_id` is keyword-indexed.)
- **Notification cross-tenant denial-of-delivery.** `ReportDelivery` never
  verified the `log_id` belonged to the caller's tenant, and the delivery worker's
  dedup had no tenant predicate — so one tenant could stamp a `DELIVERED` attempt
  on another tenant's notification and suppress its real delivery. `ReportDelivery`
  now checks log ownership (returns `NotFound` otherwise) and the worker dedup is
  tenant-scoped.
- **LiveQuery filtered deltas silently dropped.** The change-row extractor did not
  unwrap the UDB CDC envelope's `payload`, so every *filtered* live subscription
  evaluated predicates against the envelope (never the row) and dropped all
  matching deltas; change frames also shipped the wrong shape. `payload` is now a
  recognised row key.
- **Embedding hybrid `Retrieve` returned nothing under a score threshold.** A
  cosine `score_threshold` was applied to RRF-fused hybrid scores (a different
  scale), wiping every hybrid result. The threshold is now applied only on the
  vector-only path (where the engine already enforces it) and skipped on the
  hybrid path.
- **Search discarded engine relevance scores.** A single-index search had its
  cosine score overwritten by the positional RRF value; single-index results now
  keep the engine's own relevance score (RRF still fuses across multiple indexes).

### Changed
- **Notification delivery status now transitions** `PENDING → SENT → DELIVERED`
  (forward-only, tenant-scoped) when a delivery succeeds or is reported, so
  `GetNotification`/`GetDeliveryStats` reflect real outcomes instead of reporting
  every delivered notification as `PENDING`.
- **Vault HMAC-SHA256 de-duplicated** onto the shared, test-covered
  `runtime::security::hmac_sha256` primitive (verified byte-identical via an
  RFC 4231 known-answer test) instead of a second hand-rolled copy. No behavior
  change.

## [0.4.29] - 2026-07-29

The rate-limit ergonomics + per-key release. Fixes a discoverability trap where
the DataBroker per-tenant limit read as an un-overridable hardcoded 1000/60s, and
adds opt-in per-key budgets so one principal can no longer exhaust a whole
tenant.

### Breaking / wire changes
- None. All changes are additive and config-only; there are no proto changes.
  The per-key limiter is opt-in (`UDB_RATE_LIMIT_PER_KEY`, default off) and the
  default per-tenant behavior is byte-identical to 0.4.28.

### Fixed
- The DataBroker per-tenant rate limit is now discoverable. The governing knob
  `UDB_RATE_LIMIT_MAX_PER_WINDOW` additionally accepts the short alias
  `UDB_RATE_LIMIT_MAX`, and `UDB_RATE_LIMIT_WINDOW_SECS` accepts
  `UDB_RATE_LIMIT_WINDOW` — the obvious names operators reach for now take effect
  instead of silently doing nothing (which made the limit read as hardcoded). The
  `RESOURCE_EXHAUSTED` deny message now names the governing env knob and the
  offending tenant, so operators can attribute pressure and raise the ceiling
  without grepping the binary.

### Added
- Opt-in per-key DataBroker rate limiting (`UDB_RATE_LIMIT_PER_KEY=true`). When
  enabled the limiter buckets per `(tenant, credential, operation)` instead of
  `(tenant, operation)`, so one noisy principal no longer exhausts the tenant's
  shared budget. A key's `api_keys.rate_limit_per_minute` column — settable via
  `CreateApiKey`'s `rate_limit_per_minute` field or a direct `UPDATE`, and
  preserved across key rotation — RAISES that key's budget above the tenant
  default (`per_minute × window ÷ 60`). It is **raise-only**: because the column
  is `NOT NULL DEFAULT 60`, a low/default value never lowers a key below
  `UDB_RATE_LIMIT_MAX_PER_WINDOW`, so enabling the feature can only relax
  pressure, never strangle default keys. Default (flag off) behavior is unchanged.

### Docs
- `docs/enterprise-deployment.md` and the `using-udb` skill guide now document
  every `UDB_RATE_LIMIT_*` knob, the per-tenant vs per-key semantics, and the trap
  that the `UDB_API_KEY_*` / `UDB_PUBLIC_BOOTSTRAP_*` limiters are separate from
  DataBroker. The guidance is embedded in the skill (what a consumer's agent sees
  after installing an SDK), not only in the repo.

## [0.4.28] - 2026-07-26

The transaction-completeness release: `BeginTx` now supports partial `update`
mutations and returns a read-your-writes write-receipt, closing the two deferred
BeginTx-vs-unary parity gaps left after 0.4.27.

### Breaking / wire changes
- None. Additive proto fields only: `Mutation.changes` + `Mutation.increments`
  (the partial-update payload for a transactional update) and
  `TxStatus.write_receipt` (the read-your-writes fence). Existing clients that
  do not set or read these fields are unaffected.

### Added
- `update` is now a supported `BeginTx` operation. A transactional mutation with
  `operation = "update"` SETs the named `changes` columns and/or applies atomic
  `increments` on the rows matched by `filter`, atomically with the rest of the
  transaction. The unary `Update` and the transactional update now share one
  `execute_update_in_tx` core (plan → bind → execute → projection enqueue → CDC
  emit), so the two paths cannot diverge on side-effects. Scope: runs under the
  default saga / best-effort strategy; an explicit `two_phase` strategy with an
  update mutation fails closed, and the unary `expected` compare-and-swap
  precondition is intentionally not carried on the transactional path (rather
  than silently ignored).
- `TxStatus.write_receipt`: a committed `BeginTx` now returns a `WriteReceipt`
  (source LSN + outbox sequence + manifest checksum), so a client can fence a
  following read for read-your-writes exactly as `MutationResponse.write_receipt`
  does on the unary verbs. Previously `BeginTx` returned no receipt at all. The
  LSN is read post-commit so it reflects the transaction's durable position;
  per-projection-task fencing for transactions is left for a follow-up.

## [0.4.27] - 2026-07-26

The transaction-parity release: writes through `BeginTx` now perform the same
post-commit side-effects as the unary DataBroker verbs, and the object-store
`server_side_encryption` annotation is finally enforced on the wire.

### Breaking / wire changes
- None.

### Fixed
- `BeginTx` transactional writes did not invalidate the SELECT read-cache, so a
  cached full-primary-key `Select` kept serving the pre-transaction row after a
  committed transactional upsert/delete — a read-your-writes violation that
  persisted until the cache entry's TTL lapsed. The transaction commit path now
  drops the same select-cache entries the unary upsert/update/delete paths do,
  one per touched table, gated on an actual commit (plain COMMIT and 2PC alike).
- `BeginTx` transactional writes emitted no CDC change event: a CDC-enabled
  entity written inside a transaction never reached the outbox → tailer →
  subscribers/journal, unlike the identical write over the unary RPC. The
  transaction path now emits the transactional-outbox event in the same tx for
  each committed upsert/delete.
- `BeginTx` transactional writes left no audit trail: they were never recorded
  to the configured audit sink — a compliance blind spot for exactly the batched
  writes that belong in a transaction. Each committed transactional
  upsert/delete is now audited like the unary paths.
- The object-store `server_side_encryption` annotation was computed by the
  planner (`ObjectStreamPlan.requires_server_side_encryption`) but never applied:
  S3/MinIO uploads went out with no server-side encryption requested. The S3
  executor and both object PUT paths (streaming and transactional) now request
  SSE-S3 (AES-256) when the annotation is set, so at-rest encryption is enforced
  on the wire instead of being a silent no-op; a backend that cannot honor SSE
  now fails the write loudly rather than storing plaintext. (GCS and Azure Blob
  encrypt at rest by platform default, satisfying the requirement there.)

## [0.4.26] - 2026-07-25

The migration-gate release: the documented four-eyes plan-approval flow now
actually governs schema-diff changes, and `udb plan` produces a diff that
hash-matches what `serve` applies.

### Breaking / wire changes
- None.

### Fixed
- Startup schema-diff migrations aborted on ANY non-`SafeAuto` change *before*
  the `migration.require_approval_plan` gate was consulted, so the documented
  export-plan → approve → apply flow was unreachable for `RequiresReview`
  schema changes (drop-unique / drop-index / drop-column / drop-table): the
  gate only ever governed review-required SQL artifacts. The startup path now
  runs a single gate mirroring the SQL-artifact branch — `Blocked` changes
  always abort, while `RequiresReview` changes apply when (and only when) a
  configured approved plan matches the current diff. Removing a column-level
  `unique: true` (a drop-unique) now also honors an `allow_drop` annotation,
  matching drop-column / drop-index.
- `udb plan`, `udb drift`, and `udb manifest-export` built their "new" manifest
  from the application proto root only, while `serve` merges the embedded
  internal `udb_*` schemas before diffing. A CLI-exported plan therefore listed
  dozens of phantom drop-table operations against the internal schemas and
  could never hash-match the serve-side diff the approval gate verifies
  against. The three CLI commands now merge the embedded native schemas exactly
  as `serve` does.

### CI / release integrity
- Two posture guards still pinned pre-fix strings left by the 0.4.25 release (a
  stale benchmark-listing placeholder token, and a Pages benchmark-fallback URL
  that was intentionally removed to stop republishing a stale board), which had
  held `main` CI red. Both guards now assert the shipped state.

## [0.4.25] - 2026-07-25

The embedding-retrieval fix release: a freshly registered embedding model is
now immediately retrievable.

### Breaking / wire changes
- None.

### Fixed
- `EmbeddingService.RegisterModel` created the physical vector collection but
  not the Qdrant alias that the model advertises as its query target
  (`StoredModel::collection()` prefers `collection_alias`). Every
  `EmbeddingService.Retrieve` against a just-registered model therefore
  returned `FailedPrecondition` (Qdrant HTTP 404) until an unrelated
  activation/cutover happened to create the alias — a divergence that only
  surfaced against a fresh vector store. RegisterModel now points the alias at
  the active collection on registration (Qdrant-only; idempotent).

## [0.4.24] - 2026-07-25

The Update-verb hardening release: the 0.4.23 `DataBroker.Update` verb now
survives projected entities, and the SDK benchmark measures the full 376-RPC
surface with per-language service-account seeding.

### Breaking / wire changes
- None. All changes are fixes to existing surfaces.

### Fixed
- `DataBroker.Update` on an entity with projection targets (vector / cache /
  object) returned INTERNAL: the projection task was enqueued under an
  `operation` the task table's CHECK constraint rejects, with the request
  FILTER as its payload. Update now returns the post-update rows and enqueues
  each one as an `upsert` task with the real row payload, so projections
  re-materialize correctly.
- AuthnService lookups that receive a non-UUID `user_id` (for example a
  service NAME) return typed not-found instead of a raw database INTERNAL.

### Benchmarks / conformance
- The Python and TypeScript live harnesses seed a real ACTIVE service
  account (owner UUID + typed grant + certificate binding) for the
  apikey/grant RPC family, matching Go and PHP — the benchmark's measured
  bodies no longer fall back to unseeded placeholder values.
- The Go perf report's failure table carries the server error message
  (detail column), so a CI-only failure is diagnosable from the artifact.

## [0.4.23] - 2026-07-24

The consumption-seam wave: every improvement from the a downstream consumer
deep-dive, in one release.

### Breaking / wire changes
- None. The `Update` verb and all new surfaces are additive.

### Generated-output changes (regenerate with `udb sdk generate --project-proto`)
- The entities file now stamps `udb <version> - project-proto manifest sha256`
  plus a `GeneratedManifestHash` const; verify freshness in CI with the new
  `udb sdk diff --project-proto <dir> --against <file>`.
- Typed repositories are generated per entity (`List`/`Get`/`UpdateGuarded`/
  `DeleteGuarded`) plus a per-entity `UDBColumn` column-policy table.
- Enum reads tolerate BOTH short tokens and full enum names (dual-read window
  for `udb migrate-enum-tokens`).

### New surface
- `DataBroker.Update`: partial update (`changes`) + atomic `increments`, with
  CAS (`expected`) and keyed idempotent replay. SDK: `Entity.Update`,
  `Entity.Increment`.
- Filters on AEAD-encrypted columns now FAIL CLOSED with the blind-index
  column named — and string-equality lookups are transparently rewritten
  through the blind index, which the broker now populates server-side on
  write (consumers delete their hand-rolled HMAC derivation).
- Authorization denials name the evaluated (action, resource, tenant) tuple
  and the miss class.
- `rate_limit_failure_mode = closed|local|open` declares the limiter's
  Redis-outage posture (default stays `closed`), with a degraded metric and
  health-report warning.
- `udb migrate-enum-tokens --entity <FQN> --column <col> [--dry-run]`:
  batched, idempotent rewrite of legacy enum wire forms to short tokens.
- `udb doctor --consumer --key <api-key> --entity <FQN>`: one-command
  reachability + broker-health + authn/authz-chain diagnosis.
- Post-release SDK benchmarks now pin the harness tree to the released tag
  (results always match the release they are labeled with).

## [0.4.22] - 2026-07-24

### New surface
- Drift/blocked-migration errors and the startup log name the migration
  LEDGER database (host/database/relation) and prior checksum.
- Serving a vendored `udb proto export` tree that conflicts with the embedded
  system catalog fails at intake with the actual fix.
- A serve whose input has zero custom schemas while the prior manifest still
  records custom tables aborts BEFORE planning a drop-everything migration
  (`UDB_ALLOW_EMPTY_CUSTOM_INPUT=1` overrides).
- `udb requirements` surfaces the native StorageService bucket contract so a
  green run cannot be followed by a presigned-PUT 404 on a missing bucket.

## [0.4.21] - 2026-07-24

### Breaking / wire changes
- Broker-rendered timestamps now use the canonical `Z` suffix instead of
  `+00:00`. All shipped SDK decoders already parse both forms.

### Generated-output changes
- Enum columns resolve from file-level enum declarations (same package); an
  unresolved enum, message-typed, or repeated column is now skipped with a
  TODO on BOTH write and read — never written raw.
- Marshalling covers only proto-declared fields (no more phantom audit-column
  getters); DATE columns write date-only values.

### New surface
- The rate-limit Redis connection recovers automatically after a Redis
  restart (no more broker-restart-to-heal).

## [0.4.20] - 2026-07-23

### New surface
- `DeleteRequest.expected`: compare-and-swap deletes (`WithDeleteExpected`).
- Keyset pagination on the relational read path + `Entity.SelectPage`.
- Go SDK: `IsCASConflict`, `Error.RetryAfter()`, `Error.Reason()`.
- SDK templates are embedded in the binary — `udb sdk generate` works from an
  installed binary without a source checkout.
- Notification providers accept a `body_template` for non-default APIs.

## [0.4.19] - 2026-07-23

### Generated-output changes
- proto3 `optional` fields marshal presence-aware (pointer reads, omitted
  unset writes).
- Empty nullable strings are omitted so SQL NULL round-trips as NULL.
- Generated `udbAsTime` carries the six-layout timestamp ladder.

### New surface
- Typed `ErrorDetail` on DataBroker and Authn authentication failures;
  api-key store outages surface as retryable UNAVAILABLE, never
  Unauthenticated.
- CDC leader fencing, journal-before-broadcast ordering, idempotency-key
  retention sweeping, and the data-plane audit emitter.
- Cache keys fold in limit/sort; tenant isolation requires the tenant
  predicate OUTSIDE any `$or`.

## Unreleased - hardening (from v0.3.7)

The private masterplan/todo board re-grounded every tracked item in real v0.3.7
source, adversarially verified it against code anchors, and closed the majority of the
0.3.7 follow-up gates. This section records the source/proof work landed on top of
the 0.3.7 baseline; it is not yet a new release tag.

### Fixed

- **Postgres promoted-primary read fence:** `wait_for_token` used a stale non-null
  replay LSN on a promoted primary; it now gates on `pg_is_in_recovery()` so a
  promoted primary reports the current WAL LSN.
- **SQL Server migration-audit backfill:** wrapped the guarded backfill in
  `EXEC(...)` so SQL Server defers compile-time name resolution (code 207).
- **MySQL XA crash-recovery:** `XA RECOVER` ran over the prepared-statement
  protocol (MySQL error 1295); switched to the text protocol, and in-doubt
  transactions now recover.
- **Metering `QueryUsage` under-report:** the generic native aggregate read never
  installed the `app.current_tenant_id` RLS GUC, so the RLS predicate matched zero
  rows; the tenant GUC is now installed in the read transaction before the SUM.
- **WebAuthn attestation:** ErrorDetail metadata was decoded as protobuf without
  `.to_bytes()` (a base64 bug, not a proto mismatch), and empty attestation
  signatures were misclassified; both fixed.
- **Embedding backfill worker:** the leader work-emitter produced zero
  `work.v1` from real rows because of a missing project-isolation filter in the
  served select plus two CDC journal-envelope read bugs (the loader and the
  completion dedup read top-level payload keys that the CDC tailer nests under
  `payload.payload`); all three fixed and proven live.
- **Storage quota bypass:** the storage aggregate quota read is tenant-scoped so
  it can no longer under-count usage.

### Added

- **Live canonical conformance:** all nine canonical stores verified 9/9 green
  backend-by-backend against real infrastructure.
- **Distributed CAS:** Keeper-backed ClickHouse canonical contracts and
  Elasticsearch native compare-and-set observed green; Qdrant fail-closed proof is
  green; Weaviate/Pinecone are terminally fail-closed (no usable CAS primitive).
- **Media plane proofs:** vendored ffmpeg transcode and the LiveKit SFU served
  WebRTC smoke observed green over the broker three-listener topology
  (public / native-bearer / webrtc-peer).
- **IR mediation by default:** raw dispatch gated, compiler classification
  single-sourced, SDK IR builders shipped in templates and committed SDKs, served
  `GenericDispatch` cross-language byte parity and the PG planner/IR merge A-B
  oracle observed green.
- **Typed error contract:** a public `udb.entity.v1.ErrorDetail` wire trailer with
  decoders and convenience accessors across all six SDKs, plus structured
  validation/quota/policy detail across the native services.
- **Durable idempotency dedup:** keyed Upsert/Delete and BatchUpsert claim a
  tenant/project/type/operation-scoped dedup row in the same transaction and replay
  the stored first-writer response with `was_duplicate=true`, fail-closed when the
  dedup store is unavailable.
- **`udb scaffold`:** first-class CLI alias for `init-project` so the
  six-language `scaffold-compiles` gate can emit and compile all six examples.

## 0.3.7 - 2026-06-27

### Added

- Added the post-v0.3.2 native-service wave to the broker source: Vault, Lock,
  Scheduler, Webhook, Search, Cache, LiveQuery, Config, Metering, Backup,
  Embedding, Workflow, and notification-delivery adapter surfaces are now
  represented in source and service wiring. Committed generated SDK stubs and
  descriptor artifacts still depend on the Linux/Docker codegen pass.
- Added SDK ergonomics and conformance work across all six language SDKs:
  replay-safe metadata, DownloadFile helpers, neutral-IR query builder surfaces,
  cross-language naming contracts, bench body manifests, and mock-transport
  facade sequence gates.
- Added the six-language scaffold compile gate: `udb scaffold` emits Go,
  Python, TypeScript, C#, Java, and PHP examples, and CI now has a
  `scaffold-compiles` job that validates all six against real toolchains.
- Added WebRTC media-plane progress: egress contracts, an `SfuBridge` seam,
  embedded-SFU cleanup hooks, and a LiveKit token backend that binds join tokens
  to `{tenant,room,peer}` and exposes them as gRPC metadata.

### Fixed

- Closed the v0.3.2 release-blocker class from the June 10 audit:
  cross-tenant auth-plane reads, join-fusion tenant binding, MongoDB/ClickHouse
  raw-dispatch posture claims, CDC publish-loss paths, StateMachine publishing
  recovery, XA write-ahead decision/recovery handling, and migration approval
  token enforcement.
- Hardened tenant/session revocation, including tenant and principal deny-after
  checks on token validation.
- Hardened secrets posture with redacting `Debug` implementations and descriptor
  coverage checks for storage-only output fields.
- Consolidated CI/workflow duplication around build-once broker artifacts,
  shared SDK toolchain setup, offline SDK conformance, and benchmark ownership.
- Fixed multiple SDK/client alignment gaps: credential threading, AuthzCache TTL
  semantics, native-control-plane target selection, retry/idempotency behavior,
  DownloadFile streaming fallback, and canonical helper naming.

### Changed

- The v0.3.2 tag decision is superseded by the v0.3.7 code reality. The old
  audit/fix-plan inputs remain archived under
  `private/archive/2026-06-10-release-audit/`; this changelog is the public
  release-history fold-up of those sources.
- CI now treats generated scaffold compilation as a hard source gate once the
  `scaffold-compiles` job runs in GitHub Actions.
- Beta route and SDK alias migrations are documented in
  `docs/api-sdk-beta-migration.md`; public docs and Swagger artifacts are guarded
  so retired route shapes stay out of current examples and published API docs.

### Known Follow-Ups

- Run the maintainer-owned Linux/Docker codegen pass: `buf generate`, native
  contract/docs regeneration, `udb sdk generate`, and generated fixture refresh.
- Observe the new scaffold compile job and existing native live-conformance CI
  steps green before marking their plan items fully done.
- Complete host-infra proof items: LiveKit container lifecycle test, vendored
  ffmpeg transcode, multi-process HA/fault-injection rigs, and live
  backend-by-backend conformance.

## 0.3.2 Audit Line - 2026-06-10

### Security and Correctness Blockers Identified

- The v0.3.2 pre-release audit identified release blockers in tenant isolation,
  CDC durability, XA recovery, migration approval enforcement, backend posture
  honesty, and CI/live-verification coverage.
- The remediation plan split fixes into release-blocker, auth/hot-path,
  CDC/outbox, migration/governance, SDK, CI, and hygiene tiers, with each item
  requiring source evidence before being marked done.

### Outcome

- Most v0.3.2 blockers were fixed before the codebase advanced to the v0.3.7
  baseline. Remaining work moved into the private masterplan/todo board as
  explicit gates rather than being treated as closed release hygiene.
