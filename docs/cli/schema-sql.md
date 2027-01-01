<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Schema & SQL

[All commands](README.md)

## udb lint

Lint the catalog built from your annotated protos (CI-safe; nonzero on errors).

**Effect:** Read only.

```text
udb lint [--human]
```

## udb drift

Diff the manifest against a prior one; flags destructive/blocked changes.

**Effect:** Read only.

```text
udb drift [--prior <manifest.json> | --dsn <dsn>]
```

```text
With --dsn it compares with the schema UDB last applied to that database, and counts the rows that would make the change fail (exit 1 when there are any). It only reads.
```

## udb sql

Emit the generated bootstrap SQL artifacts as JSON (no DB touched).

**Effect:** Read only. Touches no database.

```text
udb sql
```

## udb plan sign

Sign an exported plan as one approver.

**Effect:** Writes one new signature file.

```text
udb plan sign --plan <plan.json> --approver <id> --reason <text> [--role <role>] --out <signature.json>
```

```text
The key comes from UDB_APPROVAL_APPROVER_KEYS, or UDB_APPROVAL_SIGNING_KEY for a single approver, never from a flag. The output file must not exist yet.
```

## udb plan seal

Check the signatures and write the signed plan `serve` accepts.

**Effect:** Writes one new approval file.

```text
udb plan seal --plan <plan.json> --signature <signature.json> [--signature ...] --out <approved.json>
```

```text
Applies the approval policy serve applies: UDB_APPROVAL_QUORUM_SIZE, UDB_APPROVAL_ALLOWED_ROLES and the approver keys. The approval expires after UDB_APPROVAL_EXPIRY_SECS. Point migration.require_approval_plan at the output.
```

## udb plan

Build a migration plan (optionally vs a prior manifest) as JSON.

**Effect:** Read only on the database; writes a file only with --emit-approval-plan.

```text
udb plan [--prior <manifest.json> | --dsn <dsn>] [--emit-approval-plan <path>] [--policies <policies.yaml>] [--tenant <uuid>]
```

```text
--dsn compares with the schema UDB last applied to that database, and counts the rows that would make the change fail; with any it exits 1 and writes no approval plan. It only reads. --emit-approval-plan writes the exact approval-plan file serve accepts (same canonical change set + operations_hash), so migration.require_approval_plan can point at it directly — no failed startup needed to discover the hash. With --policies (or UDB_ABAC_POLICY_FILE) it warns on stderr for every role that has grants elsewhere but none on an entity the plan creates, with the policies-file entry and the `udb policy apply` command that grants it.
```

## udb migrate-enum-tokens

Rewrite stored enum values in a text column to one form.

**Effect:** Rewrites the stored values of that column in the database.

```text
udb migrate-enum-tokens --entity <Message> --column <column> [--to full|short] [--dry-run] [--batch <n>]
```

```text
For a column whose enum_values list full proto value names: the SDKs write the form the list declares, and the generated CHECK allows only that form. Rows written as short tokens (the value without the enum's common prefix) by older SDKs break that CHECK on update and do not match filters on the full name; `--to full` (the default) converts them. `--to short` converts back. Prints a histogram first; --dry-run stops there. Batched and idempotent: a re-run rewrites nothing.
```

## udb catalog

Dump the parsed proto catalog as JSON.

**Effect:** Read only.

```text
udb catalog
```

## udb dsn

Print the unified DSN catalog derived from the protos.

**Effect:** Read only.

```text
udb dsn
```

## udb manifest-export

Export the current CatalogManifest to JSON (for CI plan-approval).

**Effect:** Writes one JSON file, or prints it.

```text
udb manifest-export [<proto-root>]
```

```text
  Writes udb_catalog_manifest.json in the working directory by default. Set
  UDB_MANIFEST_EXPORT_PATH to choose the file, or to `-` to stream the JSON to
  stdout (use this in the container image, whose working directory is not
  writable by the runtime user).
```

## udb check

One verdict over catalog lint, policy lint and entity/policy coverage.

**Effect:** Read only.

```text
udb check [--policies <policies.yaml|json>] [--code <go dir> --identities <identities.yaml> --identity <service> [--purpose <p>] [--role <role>]] [--service-role <role>]…
  udb check --policies <file> --identities <file> --identity <service> [--method <Service/Method>]… [--table <message>:<Action>[,<Action>]]…
```

```text
  Runs the catalog lint (including projection options: unknown keys, and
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
    udb check --policies policies.yaml --identities identities.yaml --identity svc-billing \
      --method VaultService/GetSecret --table billing.v1.Invoice:Select,Upsert
```

## udb schema change

Plan, check, approve, apply, activate and verify one schema change.

**Effect:** Without --yes it stores a plan and stops. With --yes it changes the tables and the served catalog.

```text
udb schema change [-f udb.yaml] [--project <id>] [--tenant <uuid>] [--dsn <dsn>] [--proto <dir>] [--target <broker>] [--policies <policies.yaml>] [--yes] [--accept-restore-only] [--json] [--rehearse (--rehearse-dsn <dsn> | --copy --copy-server <dsn> [--copy-free-path <dir>] [--copy-without-space-check] [--drop-copy])]
```

```text
  Without --yes it checks the existing rows, plans the reviewed transition and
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
  3 waiting for --yes, 1 a step failed, 2 inputs missing.
```

## udb schema drop-copy

Drop a rehearsal copy that `udb schema change --copy` made.

**Effect:** Drops the copy database. Refuses every other database.

```text
udb schema drop-copy --copy-server <dsn> --database <name>
```

```text
  Refuses a database this command did not create.
```
