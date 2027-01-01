# Service accounts acting for users

This guide is for the backend service that sits between your users and UDB:
an API server, a worker, a clinic app. It answers five questions.

1. What does my service's token actually contain?
2. How do I ask "may this user do that?" when the caller is my service, not the
   user?
3. How does one service act in more than one tenant?
4. Can I create users who have a phone number and no email?
5. What does it mean when `AcquireLock` says `ALREADY_EXISTS`?

Everything here is available from UDB 0.6.4. Request shapes are written as
protobuf JSON field names; every SDK exposes the same fields on its generated
clients. All of these RPCs live on the native control-plane listener
(`UDB_AUTH_GRPC_ADDR`, default `:50061`).

## Create one

Goal: an account for one backend service, with an API key.

You need the control-plane address in `UDB_AUTH_TARGET` and an admin bearer in
`UDB_AUTH_TOKEN` (or sign in once with `udb login`). Put the password in a file
that only you can read.

```bash
# 1. The account. It prints the user_id.
udb auth service-account create --tenant "$TENANT" --username billing-api \
  --email billing-api@example.com --password-file billing-api.password

# 2. The grant: the most it may ever do.
udb auth grant create --tenant "$TENANT" --user "$USER_ID" --identity billing-api \
  --scope udb:read --scope udb:write

# 3. A key. It is written once, to a new file.
udb auth api-key create --owner "$USER_ID" --name billing-api \
  --scope udb:read --scope udb:write --out billing-api.key

# 4. A role for your data rules (`udb policy apply`).
udb auth role bind --principal "$USER_ID" --role svc_billing --tenant "$TENANT"
```

To declare all of this in a file instead, use `udb identity apply -f
identities.yaml`, or `service_accounts:` in `udb.yaml` with `udb up`
(example file:
`examples/server_setup/udb.yaml`).

It worked when `udb auth grant get --tenant "$TENANT" --user "$USER_ID"` shows
the grant, and the service can call UDB with the key.

| You see | Cause and fix |
|---|---|
| The account cannot sign in at all | It has no ACTIVE grant. Run step 2 |
| `PERMISSION_DENIED` on a data call | No rule allows the role. Ask `udb authz explain <subject> <action> <resource>` |
| A wildcard or admin scope is refused | A grant never holds them. Name each scope |
| A scope outside the grant is refused for a key | Add it with `udb auth grant replace`, then `udb auth api-key update` |

### An account that changes one project's schema

A deploy pipeline does not need a platform admin. Give it the permission for its
own project:

```bash
udb auth grant create --tenant "$TENANT" --user "$USER_ID" --identity shop-deploy \
  --scope udb:schema:migrate:shop
```

| Scope | Allows |
|---|---|
| `udb:schema:migrate:<project>` | Stage, activate and roll back the project's schema; plan and apply its migrations; read both |
| `udb:schema:approve:<project>` | Approve a stored plan that needs approval; read plans and schemas |

Give the two to different accounts when a person should approve what the pipeline
planned. The account's own project must be the one in the scope.

- Only a platform admin can grant either, or make a key for an account that has
  one. A project's schema is shared by all its tenants.
- `udb:admin` and `udb:*` do not include them.
- The schema must stay within the project. These still take a platform admin: SQL
  scripts, triggers, materialized views and `backfill_sql`; database extensions; a
  function call beyond the common ones in a default, check or policy; UDB's own
  tables; a table that already exists but is in no schema of the project; another
  server to store data on. The refusal names what it found. What a platform admin
  staged before may stay.

## A service account in one minute

A service account is two records, and it needs both:

- a **user** created with `CreateUser` and
  `account_kind: ACCOUNT_KIND_SERVICE_ACCOUNT`;
- one **typed grant**, created with `CreateServiceAccountGrant`. It names the
  account's tenant, project, `service_identity` and `approved_scopes`.

Without an ACTIVE grant the account cannot authenticate at all. The grant is the
ceiling: a token never carries a scope the grant does not approve, and a grant
refuses admin, owner and wildcard scopes. The account gets a bearer by password
`Login` or by exchanging an API key with `Authenticate{api_key}`.

## What a service-account token contains

| Claim / field | Where it comes from |
|---|---|
| subject (`user_id`) | the service account's user id |
| tenant and project | the grant's tenant and project |
| scopes | the grant's `approved_scopes`, narrowed to what the login asked for |
| `service_identity` | the grant's service identity |
| roles | the roles bound to the account in that tenant and project, minus the ones a workload may never hold (below) |
| `account_kind` | `ACCOUNT_KIND_SERVICE_ACCOUNT` |

**Scopes come only from the grant.** Roles never add scopes to a service token.

**Roles are filtered.** Before 0.6.4 a service bearer carried no roles. It now
carries the roles you bind to it with `AssignRole`, except roles a workload
credential may never hold:

- platform roles, `platform_admin`, `organization_owner` and every other role
  that projects scopes into a token;
- `break_glass_admin`;
- any role code with a wildcard, `admin`, `owner`, `superuser` or `root`
  segment (for example `ops_admin` or `tenant_owner`).

A withheld role does not fail the login. The account still signs in, just
without that role. The broker logs the withheld role on the `udb.audit.authn`
target and publishes `udb.authn.service.role.withheld.v1`. Authorization
decisions read roles from the authz snapshot, not from the token, so filtering
the token changes what clients see, not what the account may do.

**To tell a service account from a person**, check
`account_kind == ACCOUNT_KIND_SERVICE_ACCOUNT` or a non-empty
`service_identity`. Do not test for an empty `roles` list; that stopped working
in 0.6.4.

**To show who is calling**, call `Authenticate{bearer_token}` or
`ValidateToken`. `Principal.username` (field 15) is the account's username and
`Principal.attributes` holds its redacted profile attributes. Both are read from
the live user row at the moment of the call, never from a token claim, so a
rename or a suspension shows up at once. A credential with no UDB user row (an
external IdP or OIDC token) has an empty `username`.

## Asking "may this user do that?"

`CheckAccess` answers for the **caller**. If an ordinary caller puts someone
else's id in `user_id`, the broker still evaluates the caller. The response
always tells you whom it evaluated, in `evaluated_subject` (field 6). Check it
whenever the answer matters.

A backend that gates its own endpoints on UDB policy needs the user's answer,
not its own. A service account gets it when all of these hold:

1. The caller is a **service account** (a service-account credential carrying
   its grant's service identity). A person, or a raw API key, holding the
   scope is refused with `PERMISSION_DENIED`
   (`delegated_check_requires_service_account`).
2. Its token carries the scope **`udb:authz:check-access-for`**, granted
   literally in the typed grant. `udb:admin` and `udb:*` do not imply it.
3. `user_id` names an **ACTIVE person in the token's tenant**. An unknown id,
   a person in another tenant and a non-person all get the same
   `PERMISSION_DENIED` (`delegated_subject_not_in_tenant`), so the call cannot
   be used to probe which ids exist elsewhere.

The grant for such a service usually approves both
`udb:authz:check-access` (the method's own scope) and
`udb:authz:check-access-for`.

```json
// AuthzService.CheckAccess, with the service account's bearer
{ "user_id": "<the person's user id>", "object": "chart", "action": "read" }

// response
{ "allowed": true, "evaluated_subject": "<the person's user id>", "reason": "..." }
```

What the broker evaluates:

- the person, in the **token's** tenant and project, with the person's own role
  bindings;
- none of the caller's identities, roles, scopes or service identity. A policy
  written for your service never answers for the user;
- no token scopes for the person, so a policy that declares `required_scopes`
  never allows a delegated check.

Every delegated decision, allow and deny alike, is written to the
access-decision audit with the caller in `evaluated_by` and
`evaluated_by_service_identity`, and published as
`udb.authz.check.access.delegated.v1`.

`BatchCheckPermissions` delegates in the same way. `Authorize` does not: it
always decides for the caller.

## Acting in another tenant

A service account belongs to one home tenant and has one grant there. To act in
another tenant, that tenant's administrator approves it with a
**ServiceAccountTenantMembership**, and the account exchanges its home bearer
for a short-lived token in that tenant.

### The target tenant approves

The target tenant's administrator calls
`CreateServiceAccountTenantMembership` with a token **of the target tenant**.
A home-tenant administrator alone cannot approve its own account into someone
else's tenant.

```json
// AuthnService.CreateServiceAccountTenantMembership (target-tenant admin)
{
  "target_tenant_id": "<target tenant UUID: must be the caller's own tenant>",
  "user_id": "<the service account's user id>",
  "home_tenant_id": "<the account's home tenant UUID>",
  "target_project_id": "<project in the target tenant>",
  "approved_scopes": ["udb:authz:check-access"],
  "reason": "billing sync for clinic B",
  "expires_at": "2027-01-31T00:00:00Z"
}
```

- `approved_scopes` are validated like grant scopes (no admin, owner or
  wildcard scopes) and can never include `udb:authn:exchange-tenant-token`.
- `expires_at` is required and at most one year away.
- The account must be an ACTIVE service account with an ACTIVE grant in its
  home tenant.

The same administrator lists memberships with
`ListServiceAccountTenantMemberships` and ends one with
`RevokeServiceAccountTenantMembership`. Approvals and revocations are audited
in both tenants (`udb.authn.service.membership.changed.v1`).

### Every tenant, including new ones

A platform admin can approve an account in every tenant at once: set
`every_tenant: true` on `CreateServiceAccountTenantMembership` (leave
`target_tenant_id` empty), or declare `tenants: all` in the identities file.

- Every tenant that exists gets an approval now, and `CreateTenant` adds one in
  the same transaction as each new tenant.
- A tenant's own approval is left as it is. An approval of this kind that was
  revoked in one tenant stays revoked there.
- `udb auth membership list --target-tenant '*'` shows the declarations.
  `udb auth membership revoke --target-tenant '*' --membership <id> --reason <r>`
  stops new tenants from getting the account; approvals already made stay until
  they are revoked in their tenants.
- A declaration ends at its `expires_at` like any membership. Running
  `udb identity apply` again renews it when 30 days or less are left.

Nothing is approved unless a platform admin declares it.

### Declaring it in the identities file

```yaml
tenant: <home tenant UUID>
service_accounts:
  - account: <user UUID>
    identity: svc-billing
    scopes: [udb:authz:check-access, udb:authn:exchange-tenant-token]
    tenants: all              # or a list of tenant UUIDs
    tenant_scopes: [udb:authz:check-access]   # default: scopes without the exchange scope
    tenants_expire_in_days: 365
    api_keys:
      - name: runtime
        scopes: [udb:authz:check-access, udb:authn:exchange-tenant-token]
        secret_output: secrets/billing.key.2
        rotate_from: udbk_1a2b3c4d5e6f
        overlap_seconds: 3600
```

Changing `scopes` and applying again changes what a running service may do
without a new key: the grant is replaced and the declared keys are reviewed
against it.

### The account exchanges its home bearer

The account's own grant must approve `udb:authn:exchange-tenant-token`. With its
**home** bearer it calls:

```json
// AuthnService.ExchangeServiceTokenForTenant (service account, home bearer)
{
  "target_tenant_id": "<target tenant UUID>",
  "target_project_id": "<the membership's project>",
  "requested_scopes": ["udb:authz:check-access"]
}
```

The reply carries `access_token`, `expires_at_unix`, `tenant_id`, `project_id`,
`scopes` and `membership_id`. The token:

- names the account as its subject and the target tenant and project as its
  tenant and project;
- carries the requested scopes, which must be a subset of the approved ones
  (send none to get all of them);
- keeps the home grant's service identity, and adds the claims
  `home_tenant_id` and `mbr` (`<membership_id>:<revision>`);
- lives at most **15 minutes**, and never past the membership's expiry;
- has no refresh token and no session. Exchange again when it runs out;
- cannot be exchanged again (no chained exchanges).

Send it with `x-tenant-id` set to the target tenant, like any bearer of that
tenant. Exchanges are audited in both tenants
(`udb.authn.service.token.exchanged.v1`).

### Revocation is immediate

Every use of an exchanged token re-checks the membership (still ACTIVE, same
revision), the home grant and the account. Revoking the membership, revoking
the home grant or deactivating the account stops tokens already issued, on
their next call. Approving the account again creates a new revision; tokens of
the old one stay dead.

An exchange with no membership, or an expired or revoked one, gets a single
`PERMISSION_DENIED` (`service_tenant_membership_required`). The message names
the tenant and project asked for and the `udb auth membership create` command
that adds the membership. It reads the same whether that tenant exists or not.
A human, a raw API
key presented as a header (`x-api-key`), or an exchanged token gets
`PERMISSION_DENIED` too: only a service account's home bearer can exchange. The
bearer that `Authenticate{api_key}` mints for a service account's key — what every
SDK sends after connecting with an API key — is a home bearer and can exchange,
provided its grant approves `udb:authn:exchange-tenant-token`.

### Login hints never grant anything

`tenant_hint` and `project_hint` on `Login` or `Authenticate` only pick where to
look up a credential that has no tenant of its own. They never give a token
access to a tenant. When `Authenticate` had to fall back to a hint because the
bearer has no `tenant_id` claim, it says so in `AuthnResponse.warnings` and logs
it on `udb.audit.authn`. A token proves a tenant only through its claims, and a
service account reaches another tenant only through a membership.

A client certificate composes with an exchanged token when the certificate is
bound to the account's home tenant.

## Users with a phone number and no email

`CreateUser` takes `phone` (field 13), an E.164 number: `+` and then 7 to 15
digits, not starting with 0. A user needs a username plus an email or a phone,
or both.

- **Phone only.** The verification code goes out by SMS as a
  `OTP_TYPE_PHONE_VERIFICATION` OTP (`CreateUserResponse.otp_id`).
  `VerifyOTP{otp_id, code}` activates the account and marks the phone verified.
- **Phone-only invite** (`password_setup_required: true`). The password-reset
  code goes by SMS. `ResetPassword` with it sets the first password, activates
  the account and marks the phone verified.
- **Email and phone.** The email is verified as before. The phone is stored
  unverified.

A phone-only `CreateUser` is refused with `FAILED_PRECONDITION`
(`sms_delivery_unavailable`) before anything is written when the broker cannot
send SMS: `UDB_OTP_DELIVERY_WEBHOOK_URL` is not set and no `SMS`
delivery provider is configured ("Delivery providers" in `docs/operations.md`). Signing in with a phone number is
not supported yet; the user signs in with the username.

A request with neither contact fails `INVALID_ARGUMENT` with field violations
on `email` and `phone`. Match on those fields, not on the message text.

## LockService: "the lock is busy" is not an error

`AcquireLock{tenant_id, lock_name, owner_id, lease_ttl_seconds, metadata_json}`
either grants the lease or tells you someone else holds it.

**Success** returns:

| Field | Meaning |
|---|---|
| `acquired` | `true` |
| `fencing_token` | a per-lock number, strictly greater than any token this lock granted before. Pass it to fenced writes. |
| `lock_name` | the lock you asked for |
| `expires_at_unix` | when the lease lapses unless you renew it |
| `message` | `lock acquired` |

The lease lasts `lease_ttl_seconds`: 30 seconds when you send 0 or less, at
most 3600. The same `owner_id` acquiring again refreshes its own lease and gets
a new, higher fencing token. A lease that has expired can be taken over by
anyone.

**Held by another owner.** When another `owner_id` holds a live lease, the call
fails with gRPC **`ALREADY_EXISTS`**. The message is
`lock is already held by another owner`, and the error detail (trailer
`udb-error-detail-bin`) carries `capability_required: "lock_already_held"`.
That means **busy**, not broken:

- retry with exponential backoff and jitter, bounded by your own deadline or
  attempt budget;
- or give up and report "busy" to your caller;
- never treat it as a failure of the lock service.

The detail is marked not retryable, so the SDKs do **not** retry it for you.
Your code decides whether waiting is worth it.

Other refusals mean something else:

| Code | Reason | What to do |
|---|---|---|
| `RESOURCE_EXHAUSTED` | the tenant already holds 256 active locks | release locks you no longer need |
| `INVALID_ARGUMENT` | empty `lock_name` or `owner_id` | fix the request |
| `FAILED_PRECONDITION` (`stale_fencing_token`) | a fenced write presented a token older than the lock's current one | you lost the lease; stop writing and acquire again |

Renew with `RenewLock` before `expires_at_unix`, and release with
`ReleaseLock` when you are done.

## Where to go next

This page is also bundled with the UDB agent skill, so these are repository
paths:

- `docs/security.md`: request context, the authorization surfaces and identity
  settings.
- `docs/native-services.md`: every native service, including AuthnService,
  AuthzService and LockService.
- `docs/generated/authn-authz-rpc-inventory.md`: the scope each RPC requires.
- `docs/error-reasons.md`: every refusal reason with its fix.
