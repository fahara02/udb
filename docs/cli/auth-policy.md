<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Auth & policy

[All commands](README.md)

## udb auth signing-key

List, rotate or retire the JWT signing key; running brokers follow within seconds, no restart.

**Effect:** `list` is read only. `rotate` adds a key in the database; tokens signed before stay valid for the grace time. `retire` ends a key, and with it every token it signed.

```text
udb auth signing-key list  |  rotate --reason <text> [--grace-seconds <n>]  |  retire --key-id <id> --reason <text>
```

```text
Offline against the database: run it with the broker's own environment
  (UDB_PG_DSN and the UDB_ENCRYPTION_KEYS that seal the new key).
  rotate creates a key inside UDB. It signs after 10 seconds, once every broker can
  verify it. The key it replaces (also a UDB_JWT_PRIVATE_KEY file) still verifies for
  --grace-seconds (default: the access-token lifetime), then is refused.
  retire refuses a replaced key's tokens at once. For a LEAKED key use
  EmergencyRevoke. Every broker on the database must run 0.6.26 or later.
```

## udb auth migrate-grants

Migrate legacy profile-attribute service grants into the typed service_account_grants table.

**Effect:** Writes one typed grant per service account; nothing with --dry-run.

```text
udb auth migrate-grants [--dry-run]
```

```text
Needs UDB_PG_DSN. Deterministic: scans ACTIVE service accounts, validates each
  profile grant (admin/wildcard scopes and duplicate identities are REJECTED and
  reported, never partially written), and creates one typed grant per account.
  --dry-run reports without writing. After migration the typed grant is the
  authoritative source for password login, API keys, and mTLS bindings.
```

## udb auth bootstrap user

Mint the FIRST admin OFFLINE (no running broker needed); prints the canonical tenant UUID.

**Effect:** Creates the tenant, the first user and its rights in the database.

```text
udb auth bootstrap user --username <u> --email <e> --password-file <file> | --password <p> --tenant <code> --project <p> [--platform-admin]
```

```text
Prefer --password-file (one line, chmod 600): a --password value is visible to
  every user of the host in the process list while the command runs.
  Needs UDB_PG_DSN + UDB_PASSWORD_HASH_SECRET. Defaults: --username admin,
  --tenant acme, --project default. CAPTURE the printed tenant_id (UUID) —
  it, not the human code, goes in the login JWT and tenant-scoped filters.
  --platform-admin is a direct-Postgres, offline-only operator action that binds
  the principal to the reserved active system/global platform role. It is
  rejected for served bootstrap and is intended for separate control identities.
  After this you MUST seed ABAC (default-deny) before any data CRUD works.
```

## udb auth api-key create

Mint an API key (tenant-scoped).

**Effect:** Creates a key. It is shown or written once and cannot be read again.

```text
udb auth api-key create --owner <id> --name <n> --scope <s> [--scope <s>…] --out <file>
```

```text
  Calls a running broker: sign in first (`udb login`), or set UDB_AUTH_TARGET and
  UDB_AUTH_TOKEN. The one-time key goes to --out (a new owner-only file; an existing one is
  never overwritten), or to stdout with UDB_SHOW_SECRET=1. With neither, no key
  is created.
```

## udb auth api-key list/revoke

List an owner's API keys or revoke one OFFLINE (UDB-AUTH-009 rotation/reconciliation).

**Effect:** `list` is read only. `revoke` ends the key at once.

```text
udb auth api-key list --owner <id>  |  udb auth api-key revoke --key <key_prefix>
```

```text
  Needs UDB_PG_DSN (offline, same operator trust model as `auth bootstrap user`).
  list prints every key for the owner (prefix/name/tenant/scopes/revoked) so a
  provisioner can reconcile instead of minting duplicates; revoke deactivates by
  key prefix. Create now rejects a duplicate ACTIVE name for the same owner.
```

## udb auth service-account

Create a service-account user and make it ACTIVE through the authenticated native API.

**Effect:** Creates an account and makes it ACTIVE.

```text
udb auth service-account <create|activate|set-password> --tenant <tenant-id> [flags]
```

```text
Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN.
  create:   --tenant <tenant-id> --username <u> --email <e>
            (--password-env <VAR> | --password-file <path>) [--project <p>] [--reason <r>]
            Creates the account, then activates it, and prints its user_id. The password
            is never a flag; a file must be private to its owner.
  activate: --tenant <tenant-id> --user <uuid> [--reason <r>]
            Moves a SERVICE_ACCOUNT from PENDING_VERIFICATION to ACTIVE. It refuses a
            person and a suspended or locked account; ACTIVE is a no-op.
  Next: `udb auth grant create --tenant <tenant-id> --user <user_id> --identity <svc-id>
  --scope <s>`. `udb identity apply` does all of this from a declaration file.
```

## udb auth user

Create, disable, re-enable, deactivate or erase a user.

**Effect:** `create` makes an ACTIVE account with a temporary password the person must replace at the first sign-in. `disable` and `deactivate` end every session of the user at once. `erase` removes the person's data and cannot be undone.

```text
udb auth user create --tenant <id> --username <u> (--email <e> | --phone <p>) --reason <r> [--name <full name>] [--project <p>] [--password-file <f>] | udb auth user <disable|enable|deactivate> --user <uuid> [--reason <r>] | udb auth user erase --user <uuid> [--confirm <uuid> --reason <r>] [--delete-files]
```

```text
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
              last active admin, and lists what it does not reach. It cannot be undone.
```

## udb login

Sign in to a broker once; later commands use and renew the sign-in.

**Effect:** Opens a session at the broker and writes ~/.udb/login.json (UDB_LOGIN_FILE), readable by you only.

```text
udb login [--url <https://host:port>] --tenant <id or code> [--project <id>] [--user <name> [--password-file <file>]] [--allow-plaintext]
```

```text
Without --user it shows a code to approve in a browser where you are signed in; the
  tenant's sign-in policy must allow device sign-in. With --user it asks for the password
  and, when the account has one, the second factor; neither is ever an argument.
  --url is the control-plane address (UDB_AUTH_TARGET). An https:// address with a public
  certificate needs nothing else; a private CA is given with --tls-ca.
  The sign-in is used when the environment sets no UDB_AUTH_TOKEN, and only for this
  broker. For a script or a service use a service account and UDB_AUTH_TOKEN.
```

## udb logout

End the sign-in of `udb login`.

**Effect:** Ends the session at the broker and deletes the saved sign-in.

```text
udb logout
```

## udb auth login

Sign in through AuthnService.Login and save (or print) the access token.

**Effect:** Opens a session at the broker; prints the token or writes it to --out.

```text
udb auth login --username <u> --password-file <path> [--tenant <t>] [--project <p>] [--out <file>] [--addr <host:port>]
```

```text
Connects to --addr, else UDB_AUTH_TARGET (or UDB_GRPC_TARGET / UDB_GRPC_ADDR).
  The password is never a flag: --password-file is one line in a regular file
  that, on Unix, only its owner can read. With --out the token is written to an
  owner-only (0600) file, replacing it whole, and a JSON summary without the
  token is printed; without --out only the token is printed, so
  `export UDB_AUTH_TOKEN=$(udb auth login ...)` works. An account that requires
  a second factor is refused.
```

## udb auth grant

Manage typed service-account grants through the authenticated native API.

**Effect:** `get` and `list` are read only. The others change what the service account may do, at once.

```text
udb auth grant <create|get|list|replace|rotate-identity|transfer|revoke> --tenant <tenant-id> [flags]
```

```text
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
  them until each is reviewed (`udb auth api-key update`).
```

## udb auth api-key rotate

Give a key a new secret, with an optional overlap for a running service.

**Effect:** Creates a successor key. The old key ends at once, or after the overlap.

```text
udb auth api-key rotate --key-id <prefix|uuid> [--overlap-seconds <n>] [--reason <r>] --out <file>
```

```text
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The successor has the
  same owner, name and scopes; its secret is written to --out (a new owner-only file) or,
  with UDB_SHOW_SECRET=1, printed. --overlap-seconds (default 0, at most 604800) keeps the
  old key working that long; `udb auth api-key revoke` ends it at once. An old key that is
  running out cannot be updated or rotated again.
```

## udb auth api-key update

Review a key's scopes against its account's current grant, keeping the secret.

**Effect:** Replaces the scopes of the key at once. The secret stays the same.

```text
udb auth api-key update --key-id <prefix|uuid> --scope <s> [--scope <s>…]
```

```text
  --key-id is the key prefix (`udbk_…`, the key_id every read returns) or the
  key's UUID (the key_id column of udb_authn.api_keys); both name the same key.
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The scopes REPLACE the
  key's scopes and must be within the service account's current grant (a scope
  outside it is refused). The key is re-pinned to the current grant revision.
  To add a scope to a running service: `udb auth grant replace` with the scope
  added, then this command with the key's scopes plus the new one. A token
  minted from the key carries the key's scopes within the grant.
```

## udb auth membership

Approve a service account from another tenant to act in a tenant (or every child tenant).

**Effect:** Changes in which tenants the service account may act.

```text
udb auth membership <create|list|revoke> [flags]
```

```text
  Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN. The caller administers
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
  identities file (platform admin).
```

## udb auth cert-binding

Manage mTLS certificate bindings through the authenticated native API.

**Effect:** `list` is read only. `create` lets a certificate sign in as the account; `revoke` ends that.

```text
udb auth cert-binding <create|list|revoke> --tenant <tenant-id> [flags]
```

```text
Needs UDB_AUTH_TARGET (or UDB_GRPC_TARGET) and UDB_AUTH_TOKEN.
  create: --tenant <tenant-id> --user <uuid> --selector-kind <k> --selector-value <v>
          [--scope <s>…] [--not-before-unix <seconds>] [--not-after-unix <seconds>]
          [--reason <r>]
  list:   --tenant <tenant-id>
  revoke: --tenant <tenant-id> --binding <id> [--reason <r>]
  Selector kinds: SPIFFE_URI, DNS_SAN, SUBJECT_CN, FINGERPRINT_SHA256. The
  account must hold an ACTIVE grant; --scope attenuates it (empty = full grant).
  Re-creating a REVOKED selector supersedes the old row in place (same id).
```

## udb auth role

Bind users and service accounts to data-plane roles; create and list roles.

**Effect:** `list` and `assignments` are read only. `create` makes a role. `bind` gives it to a user or service account; `unbind` and `revoke` take it away.

```text
udb auth role <bind|unbind|create|list|assignments|revoke> [flags]
```

```text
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
  Role row from `role create`; tenant/project from UDB_TENANT_ID/UDB_PROJECT_ID).
All verbs call the native authz API: set UDB_AUTH_TOKEN to an admin bearer
  (an `auth bootstrap user` organization owner is enough). PutRoleBinding is
  refused in governed mode — use the policy draft flow there.
Example: udb auth role bind --principal 3c1f…-sa --role svc_billing --tenant 00000000-0000-0000-0000-0000000d0001
```

## udb auth policy put

Write a control-plane Casbin governance rule (NOT the data-plane ABAC gate).

**Effect:** Writes one governance rule.

```text
udb auth policy put --subject <s> --action <a> --resource <r> --effect <ALLOW|DENY> --tenant <t> --project <p>
```

## udb policy-lint

Lint ABAC policy files from UDB_ABAC_POLICY_FILE (nonzero on broken files).

**Effect:** Read only.

```text
udb policy-lint
```

## udb policy diff

Show how a tenant's live policies differ from a policy file.

**Effect:** Read only.

```text
udb policy diff -f <policies.yaml|json> --tenant <uuid> [--overlay <file>]… [--dsn <dsn>]
```

```text
  Reads a list of policies (or {tenant, policies}) and compares the whole rule,
  purpose, conditions and scopes included, against the tenant's active rows in
  udb_authz.policy_rules. A policy naming another tenant is refused. Postgres-direct
  (UDB_PG_DSN / DATABASE_URL / --dsn).
  decision_changes lists who would lose access (allow_to_deny) and who would gain it
  (deny_to_allow), by role or subject, resource and action, as the broker itself would
  decide; it asks only what a changed rule can reach and says when a limit left
  something out. Role bindings are not followed. A warning is printed when these rules
  end default-allow (UDB_ABAC_DEFAULT_ALLOW, read from this environment).
```

## udb policy apply

Reconcile a tenant's policies to a policy file (one transaction).

**Effect:** Adds the missing rules in one transaction; every broker follows. Removes a rule only when you name it.

```text
udb policy apply -f <policies.yaml|json> --tenant <uuid|*> [--overlay <file>]… [--dsn <dsn>] [--by <name>] [--allow-policy-removal <id>]… [--additive]
```

```text
  Adds the declared rules that are missing, for that tenant only, then appends
  an authz revision so every replica reloads. Applying the same file twice changes
  nothing. Active rules the file no longer declares stop the run with nothing changed;
  --allow-policy-removal <id>, once for every rule, soft-deletes the named ones;
  the refusal lists them. There is no blanket flag. --additive only adds: it never removes or
  changes another rule and lists the rules it kept (a partial file is safe).
  --tenant '*' reconciles the platform-wide rules (tenant '*', applied in every
  tenant) from their own file; it needs the database DSN (platform authority).
  UDB's seeded organization_owner rule is never removed.
```

## udb policy export

Write a tenant's live policy rules as a file `udb policy apply` reads.

**Effect:** Read only on the database; writes a file with -o.

```text
udb policy export --tenant <uuid|*> [-o <policies.yaml|json>] [--dsn <dsn>]
```

```text
  Reads the tenant's active rows in udb_authz.policy_rules (Postgres-direct:
  UDB_PG_DSN / DATABASE_URL / --dsn) and prints {tenant, policies} as JSON, or
  writes it to -o (YAML for .yaml/.yml, else JSON). `udb policy diff -f <file>
  --tenant <uuid>` on the export shows no change.
```

## udb identity diff

Show how service-account grants differ from an identities file.

**Effect:** Read only.

```text
udb identity diff -f <identities.yaml> [--tenant <uuid>] [--allow-transfer] [--allow-binding-removal]
```

```text
  File: {tenant, service_accounts: [{account, identity, project, scopes, reason}]}.
  Plans create / rotate-identity / replace-scopes per account. An identity held
  by another account is refused (UDB_GRANT_OWNED_BY_OTHER) unless
  --allow-transfer. Grants the file does not declare are reported, never revoked.
  `will_stop` names the API keys and certificate bindings that work now and
  would stop when the file is applied, with the reason.
  An account may declare `tenants: all` (every tenant, now and new; platform
  admin only) or `tenants: [<id>, …]`, with optional `tenant_scopes` (default:
  its scopes without udb:authn:exchange-tenant-token, which it must hold) and
  `tenants_expire_in_days` (default 365). A key may declare `overlap_seconds`
  with `rotate_from`: the old key keeps working that long (at most 604800).
```

## udb identity apply

Reconcile service-account grants to an identities file.

**Effect:** Creates and changes service-account grants, roles and certificate bindings.

```text
udb identity apply -f <identities.yaml> [--tenant <uuid>] [--allow-transfer] [--allow-binding-removal]
```

```text
  Runs the `identity diff` plan through the authn API (UDB_AUTH_TARGET,
  UDB_AUTH_TOKEN). Refuses to change anything if any account is refused. An
  account's optional `roles:` and `cert_bindings:` are added; undeclared ones
  stay unless --allow-binding-removal is given.
```

## udb db check-isolation

Prove that one tenant cannot read, change or delete another's rows.

**Effect:** Tries writes in one transaction and rolls it back; no row changes.

```text
udb db check-isolation [--dsn <dsn>] [--proto <dir>] [--tenant-b <id>] [--project-b <id>] [--blind-max-mb <n>] [--json]
```

```text
  Connect as the role the application queries run as: a superuser or BYPASSRLS
  role is refused, because row security does not apply to it. In one transaction
  that is rolled back it takes, for every tenant-scoped table, a tenant whose
  rows it can see and tries to read, update and delete them as another tenant;
  where a table has its own UPDATE or DELETE policy it also writes without a
  WHERE clause, up to --blind-max-mb (default 64). It holds row locks until the
  rollback and fires the tables' triggers; sequences a trigger uses stay
  advanced. UDB's own tables that do not force row security are listed as not
  checked. It proves the database layer, not the broker's own filtering. Exit
  codes: 0 isolated, 1 a table leaks (each is named), 2 not run or nothing could
  be checked.
```

## udb authz explain

Ask the live policy engine whether a principal may do an action, and why not.

**Effect:** Read only.

```text
udb authz explain <subject> <action> <resource> [--tenant <uuid>] [--project <p>] [--purpose <p>] [--credential <SERVICE_ACCOUNT|BEARER_JWT|SESSION|API_KEY|MTLS>] [--role <code>] [--brief]
```

```text
  Calls AuthzService.CheckAccess against the running broker (UDB_AUTH_TARGET,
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
  `udb auth role bind` step when --role names the role to grant).
```

## udb authz check

`udb authz explain` with flags instead of positionals.

**Effect:** Read only.

```text
udb authz check --user <id> --action <a> --object <r> [--tenant <uuid>] [--project <p>] [--purpose <p>] [--credential <type>] [--role <code>] [--brief]
```

```text
  Same command and output as `udb authz explain`; see `udb help authz explain`.
```

## udb authz simulate

Show which decisions a candidate policy bundle would change (SimulatePolicy).

**Effect:** Read only.

```text
udb authz simulate --bundle <bundle.json> [--draft <id>] [--tenant <uuid>] [--project <p>] [--persist] [--policy-version <id>]
```

```text
  The bundle holds candidate policies, role_bindings, relationship_tuples and
  simulation `cases`; the broker evaluates every case against the active
  snapshot and the candidate and returns the allow/deny diff.
```

## udb authz policy put

Write one data-plane ABAC rule through the broker (PutAuthzPolicy).

**Effect:** Writes one rule; every broker follows.

```text
udb authz policy put --tenant <uuid|*> --action <a> --resource <r> [--subject <s>] [--role <code>] [--project <p>] [--purpose <p>] [--effect ALLOW|DENY] [--priority <n>] [--scope <s>]… [--condition key=value]… [--relationship <rel>] [--id <uuid>] [--disabled]
```

```text
  The same rule `udb policy apply` declares, one at a time, through the
  broker's tenant checks: --tenant '*' (a rule in every tenant) needs a
  cross-tenant admin token. Without --id the row id is derived from the rule,
  so putting the same rule twice writes one row. Malformed values (effect,
  priority, condition) are refused, never defaulted. Needs UDB_AUTH_TOKEN with
  udb:authz:put-authz-policy; refused in governed mode (use the draft flow).
```

## udb authz policy list

List a tenant's data-plane ABAC rules in the policy-file vocabulary.

**Effect:** Read only.

```text
udb authz policy list --tenant <uuid|*> [--subject <s>] [--object <r>] [--all]
```

```text
  ListPolicyRules; --all includes inactive rows. A tenant-bound token only
  sees its own tenant's rules.
```

## udb authz policy delete

Soft-delete one data-plane ABAC rule by id (DeletePolicyRule).

**Effect:** Turns the rule off; every broker follows. It stays in the audit trail.

```text
udb authz policy delete <policy id> [--tenant <uuid>]
```

```text
  The rule stays in the audit trail (deleted_at, is_active=false); every broker
  drops it at its next snapshot reload. Refused in governed mode.
```
