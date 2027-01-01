# Native Control Plane


```text
┌────────────────────────────────────────────────────────────────────────────┐
│                                                                            │
│    ██    ██  ██████   ██████                                               │
│    ██    ██  ██   ██  ██   ██                                              │
│    ██    ██  ██   ██  ██████                                               │
│    ██    ██  ██   ██  ██   ██                                              │
│     ██████   ██████   ██████                                               │
│                                                                            │
│    UNIVERSAL DATA BROKER                                                   │
│    gRPC data plane | native control plane | tenant/project scope guard     │
│                                                                            │
│    crate v0.6.34 | protocol v1.0.0                                          │
└────────────────────────────────────────────────────────────────────────────┘
```
Alongside the data plane that reads and writes your app's tables, UDB 0.6.34 includes a native control plane
— a set of built-in gRPC services that handle the plumbing
most applications end up building anyway. If you need login and access control, file
storage, asset pipelines, realtime coordination, multi-tenancy, notifications,
analytics, or policy distribution, these services are already here — you call them
instead of standing up your own.

You don't have to memorize the service list. The exact native service surface is
descriptor-owned, so the source of truth is always the generated native-service
docs rather than this page.

<p align="center">
  <img src="assets/control-plane.svg" alt="UDB public data-plane listener and separate native control-plane listener" width="940">
</p>

The native control plane runs on its own listener, separate from the public
`DataBroker` listener your app clients talk to. Treat it as internal: bind it to a
private network or put it behind a trusted gateway.

**Address:** the control-plane listener is `UDB_AUTH_GRPC_ADDR`, which defaults to
**loopback `127.0.0.1:50061`** (the public data port **+10**); the WebRTC peer
plane is `127.0.0.1:50071` (+20). Dial native services at the auth address, not
the data port — calling a native RPC at `:50051` returns `UNIMPLEMENTED`, and
reaching a loopback `:50061` from another host returns `ECONNREFUSED` (expose it
with `UDB_AUTH_GRPC_ADDR=0.0.0.0:50061` on a trusted interface).

**Authorization is by token scope, not by data policy.** Every native RPC declares
an `endpoint_security` requirement — a bearer (or scoped API key / mTLS where the
RPC opts in) whose `scopes` contain the method's scope (`udb:<service>:<method>`,
e.g. `udb:vault:put-secret`) or a broad admin scope (`udb:*`, `udb:admin`). This
is a **different** gate than the data-plane Casbin `policy_rules` that authorize
`DataBroker` CRUD: a Casbin policy grants nothing to a native RPC, and a token
scope authorizes nothing on the data plane. The authoritative per-RPC scope map is
`docs/generated/authn-authz-rpc-inventory.md`. A `SERVICE_ACCOUNT` caller can only
hold scopes present in its `ServiceAccountGrant`. Some native services also
degrade to `FAILED_PRECONDITION "disabled"` when their backend is unconfigured
(Vault unseal, Redis, Kafka, object store, metering ledger) — a capability gap,
not an authorization failure.

## Client layers

Every UDB SDK gives you three ways to call these services, from most convenient to
most raw. Reach for the highest layer that fits your task — most app code should
never hand-build a raw RPC request body.

1. **Workflow client (recommended).** The `UdbProject` facade does the stitching for
   you. It bundles the multi-step flows most apps need — login + tenant adoption,
   file upload (register → HTTP PUT → finalize), asset pipelines, WebRTC join,
   notification templates, read-after-write fences — into single calls, so you never
   wire the RPCs together by hand or re-send body authority. Identity always flows
   from the verified token, never from the request body.
   Per language: [`sdk/go/udbclient/project.go`](../sdk/go/udbclient/project.go),
   [`sdk/python/udb_client/project.py`](../sdk/python/udb_client/project.py),
   [`sdk/typescript/project.ts`](../sdk/typescript/project.ts),
   [`sdk/php/src/UdbProject.php`](../sdk/php/src/UdbProject.php).

   ```go
   // First-page example (Go) — workflow helpers, never a raw GenericDispatch body:
   s, err := udbclient.ConnectEnterprise(ctx, udbclient.EnterpriseConfig{ // [Login, AuthenticateBearer]
       Target: "127.0.0.1:50051", AuthTarget: "127.0.0.1:50061",
       TenantCode: "acme", Username: username, Password: password,
   })
   if err != nil { return err }
   defer s.Close()
   file, err := s.Storage.UploadFile(ctx, name, data,
       udbclient.WithContentType("application/pdf"))           // [RegisterUpload, PUT, FinalizeUpload]
   session, err := s.WebRTC.JoinSession(ctx, roomID, displayName, "", "", 0) // [JoinSession]
   ```

2. **Thin generated client (advanced / admin / bench).** This is the raw generated
   robustness client (`generatedClient.ts`, `generated_client.go`,
   `generated_client.py`, `Generated/GeneratedClient.php`). It maps every RPC
   one-to-one, including `GenericDispatch` for arbitrary data-plane SQL. Reach for it
   when you need a one-off admin call, a conformance or bench harness, or an RPC the
   workflow layer hasn't wrapped yet. When you do, watch the per-RPC **lifecycle
   preconditions** spelled out in the contract — for example, an approve→apply token,
   or an EnsureBaseline before a migration.

   One firm rule: Do **not** point `GenericDispatch` at the broker's internal `udb_*` schemas
   to repair native state. This is the No-Internal-Tables rule, enforced by
   `scripts/check-no-internal-tables.py`.

3. **Broker contracts (post-mutation guarantees).** This layer isn't code you call
   directly — it's the machine-readable per-RPC contract the other two layers rely
   on. The generated native-service docs describe each RPC's `operation_kind`/`read_only`
   (retry safety), its readback and lifecycle preconditions, its idempotency contract
   (`request_key_field`/`replay_safe`), and its typed error detail, all sourced from
   [`docs/generated/udb-native-contract.json`](generated/udb-native-contract.json).
   The workflow helpers read these contracts so they can honor write receipts and read
   fences for you — which is how a create or update becomes durably visible without a
   hot-path proof `Get`/`List`.

## Service Table

The native service surface is descriptor-rendered. The table below is a map: it
names each service and what it covers, so you can find the right one at a glance.
For the exact per-service RPC counts and listeners, read the generated table — those
numbers are descriptor-owned, not hand-maintained here.

| Service | Purpose |
|---|---|
| `AuthnService` | Login, sessions, JWT/JWKS, refresh tokens, MFA, OTP, devices, WebAuthn, user admin |
| `AuthzService` | RBAC, ABAC, ReBAC, access checks, policy bundles, native access, governance |
| `ApiKeyService` | API key creation, validation, rotation, revocation, usage stats |
| `IdentityProviderService` | OIDC, SAML, SCIM, JIT, external identity links |
| `ControlPlaneService` | Versioned policy/resource distribution with ACK/NACK |
| `TenantService` | Tenant and tenant config CRUD |
| `NotificationService` | Notifications, templates, preferences, delivery stats |
| `AnalyticsService` | Pipeline, executor, reconciliation, throughput, and SLA metrics |
| `StorageService` | Upload registration, finalize, download URLs, file metadata and lifecycle |
| `AssetService` | Asset records, pipeline definitions, pipeline runs, step completion |
| `VaultService` | Secret storage, transit encrypt/decrypt/sign/verify/HMAC, dynamic DB credential leases, seal status |
| `MeteringService` | Usage recording, quota policy, and usage/quota queries |
| `SchedulerService` | Cron and one-shot scheduled jobs (create, pause, resume, delete) |
| `SearchService` | Search index lifecycle, reindex, and query |
| `WebhookService` | SSRF-guarded outbound webhook endpoints and delivery tracking |
| `WorkflowService` | Durable workflows/sagas: start, signal, cancel, compensation |
| `LockService` | Distributed advisory locks with fencing tokens (acquire, renew, release) |
| `LiveQueryService` | Server-streaming subscriptions to live data-plane changes |
| `ConfigService` | Feature flags and flag evaluation |
| `BackupService` | Tenant backup/restore, platform backup/restore of shared tables, and backup policies |
| `EmbeddingService` | Embedding sources, backfill enumeration, and vector retrieval |
| `MessagingService` | End-to-end-encrypted (MLS) messaging: devices, key packages, groups, commits, inbox streaming, encrypted backups |
| `CacheService` | Tenant-scoped cache namespaces plus a shared namespace every tenant reads: get, set, increment, delete, scan, namespace stats |
| `RoomService` / `PeerService` / `TrackService` | WebRTC room, peer, and track lifecycle (incl. egress/SFU) |
| `TurnService` / `SignalingService` | TURN credential issuance and the bidirectional signaling bridge |

Generated table with exact counts, per-RPC scopes, accepted credentials and tenant
rules: [generated/native-services.md](generated/native-services.md) (`udb native docs`).

## Platform Services

Beyond auth, identity, storage, and WebRTC, the native control plane ships a set of
platform services that cover the infrastructure many applications reach for. Each is
a first-class gRPC service on the native listener, and each gets the same tenant and
project scope guard, typed errors, and native-store persistence as the rest of the
control plane.

| Service | What it does | Representative RPCs |
|---|---|---|
| `VaultService` | Encrypted secrets, transit crypto, and short-lived database credentials | `PutSecret`, `GetSecret`, `Encrypt`/`Decrypt`, `Sign`/`Verify`, `Hmac`, `GenerateDatabaseCredentials`, `RevokeDatabaseCredentials`, `EmergencyRevokeDatabaseCredentials`, `SealStatus` |
| `MeteringService` | Records usage events and enforces per-tenant quotas | `RecordUsage`, `QueryUsage`, `PutQuota`, `GetQuota`, `CheckQuota` |
| `SchedulerService` | Durable cron / one-shot job scheduling | `CreateJob`, `GetJob`, `ListJobs`, `PauseJob`, `ResumeJob`, `DeleteJob` |
| `SearchService` | Managed search indexes over app data | `CreateIndex`, `Reindex`, `Search`, `ListIndexes`, `DeleteIndex` |
| `WebhookService` | Outbound webhooks with SSRF-guarded endpoints and delivery logs ([retries](#webhook-deliveries-and-retries)) | `CreateEndpoint`, `UpdateEndpoint`, `DeleteEndpoint`, `ListDeliveries` |
| `WorkflowService` | Long-running workflows / sagas with signals and compensation | `StartWorkflow`, `SignalWorkflow`, `CancelWorkflow`, `GetWorkflow`, `ListWorkflows` |
| `LockService` | Distributed advisory locks with monotonic fencing tokens | `AcquireLock`, `RenewLock`, `ReleaseLock` |
| `LiveQueryService` | Streams live changes to a subscribed query | `Subscribe` (server-streaming) |
| `ConfigService` | Feature flags and evaluation | `PutFlag`, `GetFlag`, `ListFlags`, `EvaluateFlags`, `DeleteFlag` |
| `BackupService` | Tenant-scoped backup and restore | `StartTenantBackup`, `RestoreTenant`, `ListBackups`, `PutBackupPolicy` |
| `EmbeddingService` | Embedding sources and vector retrieval, with a leader-driven backfill enumerator | `RegisterSource`, `ReportEmbedding`, `Backfill`, `Retrieve`, `ListSources` |

UDB 0.5.7 tightens the operational boundary behind several of these surfaces:

- Vault secrets/transit operations and their outbox evidence pin one
  active-project write authority; unsealing requires authenticated master-KEK
  envelopes. Dynamic database credentials are read-only, fixed-policy,
  tenant/project/instance/database/relation-bound leases with replay-safe issue
  and durable single/project-wide revoke.
- Backup export uses one project-pinned PostgreSQL repeatable-read snapshot and
  records immutable topology and destination provenance. Unsupported
  multi-instance project snapshots fail closed.
- Storage, Scheduler, and Workflow apply claim-first project ownership to
  creation, lookup, mutation, replay, and event lineage. Tenant-wide behavior is
  retained only for credentials that intentionally carry no project authority.

`EmbeddingService` itself never runs inference. It emits `udb.embedding.work.v1`
work items, and a sidecar computes the vectors and reports them back through the
internal-only `ReportEmbedding`, `ReportEmbeddingBatch` and
`ReportEmbeddingFailure` RPCs. Since 0.5.28, UDB ships that consumer. Set
`UDB_EMBEDDING_SIDECAR_MODE=consumer` in the environment of the bundled embedding
sidecar (`sidecars/embedding`) — the sidecar reads it; the broker does not — and it
does the following:

- reads the topic in a consumer group;
- makes one batched provider call per (tenant, project, provider, model,
  dimensions, endpoint) group;
- retries 429, 5xx and timeouts with jittered backoff;
- reports successes and failures to the broker;
- commits offsets only after those reports are delivered, which gives
  at-least-once delivery.

The sidecar needs three things:

- a loopback or mTLS path to the native listener;
- a bearer for each tenant with scope `udb:embedding:report-embedding`;
- `UDB_KAFKA_BROKERS` set on the broker.

[`sidecars/embedding/README.md`](../sidecars/embedding/README.md) lists every
setting.

Most of these services don't have `UdbProject` workflow facades yet. The exceptions:
feature flags (`flags.evaluate` / `flags.enabled`) in TypeScript, Go and Python, and
distributed locks (`lock.acquire` / `renew` / `release` / `get` / `list`) in TypeScript
(Go's `EnterpriseSession.LockService()` wraps the same RPCs). For the rest, call them
through the **thin generated client** — the generated robustness layer
(`generatedClient.ts`, `generated_client.go`, `generated_client.py`,
`Generated/GeneratedClient.php`) reaches every RPC. Python also exposes a per-service
stub (`VaultServiceClient`, `MeteringServiceClient`, …), and every language offers a
generic unary-by-full-method-path escape hatch. For example:

```python
# Python — per-service generated stub, verified identity flows from the token.
vault = VaultServiceClient(channel)
vault.create_transit_key(CreateTransitKeyRequest(tenant_id=tid, key_name="docs"))
enc = vault.encrypt(EncryptRequest(tenant_id=tid, key_name="docs", plaintext=b"..."))
```

```ts
// TypeScript / Go — generic unary by full method path (same auth + retry path):
core.unary("udb.core.vault.services.v1.VaultService", "Encrypt", request, call);
// Go: gc.InvokeUnary(ctx, "/udb.core.vault.services.v1.VaultService/Encrypt", req, &reply)
```

The generated per-RPC contract for each of these — `operation_kind`/`read_only`,
idempotency key field, replay safety, and typed error detail — lives in
[`docs/generated/udb-native-contract.json`](generated/udb-native-contract.json).
To be clear, these are native-service RPCs: calling them is **not** the banned
`GenericDispatch` against internal `udb_*` schemas. You are calling each service's
own public API.

## Webhook Deliveries And Retries

`ListDeliveries` shows one row per event and endpoint. A tenant admin, or a
service of the tenant holding `udb:webhook:list-deliveries`, can read it.

| Field | Meaning |
|---|---|
| `status` | `FAILED` (another try is scheduled), `DELIVERED`, `DEAD` (given up), `PENDING` (queued to be sent again) |
| `attempt_count` | Tries made so far |
| `last_error`, `response_status` | The last failure |
| `next_attempt_at` | When the next try is due |
| `delivered_at` | When the delivery reached `DELIVERED` or `DEAD` |

The row is written after each failed try, so a broker restart continues the
count instead of starting again. Deliveries of an inactive endpoint wait until
it is active.

To send a `DEAD` delivery again, call `UpdateEndpoint` with `tenant_id`,
`endpoint_id` and `redeliver_delivery_id` only (scope
`udb:webhook:update-endpoint`). It gets a fresh attempt budget.

## Rotating An API Key Without A Gap

`RotateApiKey` takes `overlap_seconds` (at most 604800). The old key keeps
working that long and is then refused; `RevokeApiKey` ends it at once. A bearer
exchanged from a key with an expiry does not outlive the key. The CLI is
`udb auth api-key rotate --key-id <prefix> --overlap-seconds 3600 --out <file>`.

## Native Store Path

The native-store control-plane work (introduced in 0.3.5) aligns native services with
UDB's canonical descriptor pipeline. In practice, native services persist their state
through typed native entity stores and native runtime bindings — not through one-off
SQL strings or a separate KV-only shortcut.

Why go to that trouble? Because service state then inherits the same contract that
your app entities do: generated table metadata, tenant/project scope checks, conflict
and return-field semantics, CDC/outbox behavior, native-service event contracts, and
manifest drift gates. Notification and analytics have already moved to this model;
storage and asset flows follow the same runtime direction, while the object bytes
themselves stay in the configured object backend.

0.3.6 adds `StorageService.DownloadFile`, a server-streaming RPC that returns a
finalized file's bytes in `DownloadFileChunk` frames. On the happy path, SDK clients
prefer the presigned `GetDownloadUrl` and only fall back to `DownloadFile` streaming
when presigned-HTTP access isn't available — so on the common path, file bytes never
have to transit the broker. The storage service resolves the object bucket it
reads and writes from `UDB_STORAGE_BUCKET` / `UDB_STORAGE_OBJECT_BACKEND` (defaulting
to `minio` / `udb-storage`), which is independent of the data-plane object module's
`UDB_OBJECT_BUCKET`.

For operators, two things follow: native-service startup should fail closed when a
declared backend is missing, and release branches should keep
`docs/generated/udb-native-contract.json` synchronized with `udb native manifest`.

## Consistency, Write Receipts, And Read Fences

Ever written a row, read it back immediately, and gotten stale data? UDB makes
read-after-write correctness explicit instead of hoping a replica or projection has
caught up. Every mutation returns a **write receipt**; a later read can carry a
**read fence** built from that receipt, request a specific **consistency mode**, or
both. The SDK workflow helpers wire all of this for you, but the contract is public,
so advanced callers can drive it directly.

**Consistency mode** (`RequestContext.consistency_mode`, enum `ConsistencyMode`)
tells the broker how fresh a read must be:

| Mode | Meaning |
|---|---|
| `STRONG` | Read the primary; never a replica or projection |
| `READ_YOUR_WRITES` | Honor a read fence so the caller sees its own prior write |
| `BOUNDED_STALENESS` | Replica read within a bounded lag |
| `REPLICA_BOUNDED` | Replica read with an explicit max-lag budget |
| `EVENTUAL` | Any replica |
| `PROJECTION_OK` / `CACHE_OK` | A projection or cache may serve the read |

**Write receipt** (`MutationResponse.write_receipt`, message `WriteReceipt`) is the
durability proof a mutation returns:

| Field | Meaning |
|---|---|
| `source_lsn` | Backend log position of the commit |
| `outbox_seq` | Monotonic outbox sequence for the emitted event |
| `projection_task_ids` | Projection tasks that must finish for the write to be visible in a projection |
| `manifest_checksum` | Catalog manifest the write was validated against |
| `written_at_unix_ms` | Commit timestamp |

**Read fence** (`RequestContext.read_fence`, message `ReadFence`) is what a
follow-up read carries so the broker waits for the write to be visible:

| Field | Meaning |
|---|---|
| `min_outbox_lsn` | Minimum log position the read must observe |
| `projection_task_ids` | Projection tasks that must complete before the read returns |
| `max_wait_ms` | How long the read may block waiting for the fence |

**Durable idempotency and `was_duplicate`.** When you give a `Upsert`/`Delete` an
idempotency key (a non-empty key on a replay-safe mutation), UDB deduplicates it in
the same transaction as the write. If the same key arrives again, the replay returns
the stored first-writer response with `MutationResponse.was_duplicate = true` — so a
client retry or an accidental duplicate send never double-applies the write. A keyed
BatchUpsert dedups per item the same way.

**SDK helpers.** You rarely touch these fields by hand. The canonical ergonomic
surface (method names follow each language's conventions) is:

- `metadata.afterWrite(receipt)` — stamp the next request's read fence from a
  receipt (alias `withReadFence`), so the following read is read-your-writes.
- `readFenceFromReceipt(receipt)` — build a `ReadFence` without mutating metadata.
- the mutation result exposes `was_duplicate` so a caller can tell a replay from a
  fresh write.
- a replay-safe mutation is retried on a transient error **only when the caller
  supplies an idempotency key**. Without a key the SDK fails closed (no retry)
  rather than risk a double-apply — supply an idempotency key to make a mutation
  safely retryable.

## Authn And Authz

Authn covers login, logout, server-side sessions, refresh tokens, JWT validation,
UDB-issued JWTs, JWKS, password login, MFA, OTP, recovery codes, devices,
WebAuthn/passkeys, and user lifecycle APIs.

Authz covers RBAC, ABAC, simple ReBAC, role and relationship management, access
decision audits, policy bundles, native access grants, policy drafts, approvals,
activation, rollback, canaries, simulation, explanation, revisions, and bundle
invalidation.

`GetNativeAccess` lets a trusted server-side caller request short-lived, restricted
database access after an authz decision has been made. SDKs expose this as a native
access helper — keep it server-side, and never hand it to a browser or mobile client.

Authn capabilities include:

- static public-key or JWKS-based JWT validation;
- UDB-issued access tokens and refresh tokens;
- server-side session lifecycle;
- password login with MFA-ready account state;
- OTP and recovery-code workflows;
- device inventory and WebAuthn/passkey state;
- user lifecycle administration.

Authz capabilities include:

- role and role-binding management;
- attribute and relationship-aware checks;
- batch access decisions;
- access decision audit records;
- signed policy bundles for SDK-side caching;
- policy draft, approval, activation, rollback, simulation, and explanation
  workflows;
- native access grants after a successful decision.

Native access is for trusted server-side use. Browser or mobile clients should
call application APIs or the broker rather than receiving direct backend access.

### Whose account a caller may act on

A method's scope says that a caller may use the method. Whose account it may use it on is a
separate check:

| Caller | Own account | Another account in the tenant | Another tenant |
|---|---|---|---|
| Person | yes | no | no |
| Person with `udb:admin` or `udb:auth:admin` | yes | yes | no |
| Service account | yes | yes | no |
| Platform admin | yes | yes | yes |

- So you can give everybody `udb:authn:enroll-mfa` to set up their own second factor.
- `Logout`, `ChangePassword` and the person's own
  [quick-unlock PIN](#quick-unlock-pin) need no scope.
- For the admin methods (`UpdateUser`, `ChangeUserStatus`, `AdminResetMfa`,
  `AdminResetPassword`, `AdminSetTemporaryPassword`, `AdminRevokeSession`), the method's own
  scope is enough to act on other accounts in the tenant.
- Only a platform admin can change how a platform admin signs in, and only a platform admin
  can revoke a signing key.
- A session from `CreateSession` holds only what its account holds.

The same boundary holds for operator calls. An administrator of a tenant sees the sagas,
audit entries and rules of that tenant, publishes events for that tenant, and sets that
tenant's message templates. Records of other tenants, and the templates all tenants fall
back to, take a platform admin.

### Erasing a person

`AuthnService.EraseUser` (scope `udb:authn:erase-user`) removes a person from the native
services and keeps the account id, deactivated for good. `udb auth user erase --user <uuid>`
does the same: without `--confirm` it only counts.

| | |
| --- | --- |
| Removed | password, second factors, passkeys, devices, sessions, API keys, linked identities, roles, authorization rules that name the person, invitations, notifications and their logs, message devices and inbox |
| Emptied | username, email, phone, name, profile and attributes of the account |
| Kept | the account id, uploaded files (unless `delete_files`), published events and audit entries until their retention ends, backups |

- The username and the email address can be used again.
- The reply lists each store with its number of rows, and what remains.
- It refuses a service account, the last active admin of the tenant, and, unless the caller
  is a platform admin, an account of another tenant or a platform admin.
- Repeat the call after an error: it continues, and a second erasure changes nothing.
- Your own tables are not touched. `udb subject purge` erases a subject's rows there.
- Deleting a user through SCIM removes the same data.

### Quick-unlock PIN

For a screen that several people share: the app locks an open session, and the
person unlocks it with a short PIN.

A PIN is not a sign-in. A right PIN only answers that the calling session may be
unlocked. It issues and extends no token, is no second factor, satisfies no
`CheckStepUp`, and does not lift a required password change. The app, not the
broker, keeps the screen locked: the session's token stays valid while the
screen is locked.

| Method | Who | What it does |
| --- | --- | --- |
| `SetQuickUnlockPin` | the signed-in person | Sets or replaces the PIN, after `current_password` or a `step_up_token` for the action `authn.quick_unlock_pin.set` |
| `VerifyQuickUnlockPin` | the signed-in person | Says whether the calling session may be unlocked |
| `RemoveQuickUnlockPin` | the signed-in person | Removes the PIN |
| `GetQuickUnlockPinStatus` | the person; a tenant admin (`udb:authn:read-quick-unlock-pin`) | Whether a PIN is set and locked, and the tenant's rules |
| `AdminResetQuickUnlockPin` | a tenant admin (`udb:authn:admin-reset-quick-unlock-pin`) | Clears a person's PIN. The admin never sets or learns one |

The person needs no scope for their own PIN. Service accounts, API keys and
delegated tokens have none.

- A PIN is 4 to 12 digits. One repeated digit (`0000`) and straight runs
  (`1234`, `4321`, `7890`) are refused. It is stored as a salted Argon2id hash.
- `PutTenantAuthPolicy` sets `pin_min_length` (4 to 12, default 4) and
  `pin_max_attempts` (3 to 10, default 5).
- Wrong tries are counted in the database, so parallel guesses on several
  brokers cannot exceed the limit. At the limit the PIN is locked until the
  person signs in again with the full method, or an admin resets it.
- The two calls that check a secret share a per-client rate limit,
  `UDB_ABUSE_POLICY_AUTHN_QUICK_UNLOCK_ABUSE` (requests per minute).
- A password change or reset, a temporary password, suspending or deactivating
  the account, SCIM deprovisioning and `EraseUser` clear the PIN.
- Events: `udb.authn.user.pin.set.v1`, `removed.v1`, `locked.v1` and
  `reset.v1`, never with the PIN.

| Refusal | Meaning |
| --- | --- |
| `quick_unlock_pin_wrong` | Wrong PIN; the message says how many tries are left |
| `quick_unlock_pin_not_set` | No PIN is set, or the password changed since it was set |
| `quick_unlock_pin_locked` | Too many wrong tries |
| `quick_unlock_no_open_session` | The token's session is closed; sign in again |

## API Keys, Tenants, Notifications, And Analytics

`ApiKeyService` manages hashed API keys, scopes, validation, rotation,
revocation, and usage statistics.

`TenantService` manages tenant records and tenant configuration. Tenant status
and configuration are part of runtime admission and native-service checks.

`NotificationService` manages notification records, templates, preferences, and
delivery statistics. Notification events can flow through the same event/outbox
path as other UDB events.

`AnalyticsService` exposes operational summaries for pipelines, executors,
reconciliation, throughput, and SLA-style views. It's built for control-plane and
operator-facing dashboards, not for application-domain analytics.

## Identity Providers And SCIM

`IdentityProviderService` covers:

- OIDC provider registry and discovery;
- SAML metadata, login, and ACS flows;
- SCIM users and groups;
- JIT provisioning;
- external identity linking;
- group-to-role mapping previews.

Typical SCIM flow:

1. Create an IdP provider for the tenant.
2. Configure SCIM credentials and mapping rules.
3. Provision users and groups.
4. Map external groups to UDB roles through configured mappings.
5. Verify decisions with `CheckAccess` or SDK `can()`.

## Storage And Asset Workflows

`StorageService` manages object metadata and presigned access:

- register upload;
- finalize upload;
- get download URL;
- get/update/delete/list file metadata;
- enforce tenant scope and optional quotas;
- record and enforce a content-scan verdict.

### Content scanning

A file carries a scan verdict — `UNSPECIFIED` (never scanned), `PENDING`,
`CLEAN`, `INFECTED` or `FAILED`. Only `SetScanVerdict` writes it, and that RPC
requires `udb:storage:set-scan-verdict`, a scope deliberately not bundled with
any ordinary storage scope: a caller that can upload must not be able to declare
its own upload clean. The identity credited with a verdict is taken from the
verified principal, never the request body.

Both download paths check it — the presigned `GetDownloadUrl` and the native
`DownloadFile` stream. Gating only in your own HTTP layer leaves the native
stream open, which reads object bytes directly.

| Setting | Purpose |
|---|---|
| `UDB_STORAGE_REQUIRE_CLEAN_SCAN` | Require a `CLEAN` verdict before any download. Off by default |
| `udb:storage:set-scan-verdict` | Scope the scanner presents to record a verdict |
| `udb:storage:download-unscanned` | Scope that overrides the gate, for quarantine review |

Enforcement is off by default on purpose. Turning it on for every deployment at
upgrade would refuse every pre-existing file the moment the column appeared,
because nothing has scanned them. Enable it once a scanner is actually writing
verdicts.

`INFECTED` is refused whether or not enforcement is enabled: if something read
the bytes and called them malicious, serving them is not a configuration choice.
Only the override scope reaches such an object.

`AssetService` builds on storage metadata:

- asset registration;
- reusable pipeline definitions;
- pipeline instances;
- step completion;
- asset listing and fetch;
- a metadata feature-hash step (`STEP_TYPE_EMBED`).

The `EMBED` pipeline step is a **metadata feature hash**, not a content
embedding. It hashes the asset's name and metadata text into a 64-dimension
signed feature vector and records `embedding_model: "metadata_feature_hash_v1"`,
`embedding_input: "asset_name+metadata"` and `semantic: false` on the step
result. It never reads the asset's bytes and uses no neural model, so it is only
useful for near-exact metadata similarity. For semantic or content search, embed
the content through `EmbeddingService` instead.

## WebRTC And Signalling

For audio and video calls in a web page start with [calls.md](calls.md):
`udb gen calls` writes the client and your server's side.

WebRTC services cover rooms, peers, tracks, TURN credentials, and bidirectional
signaling. Durable room/peer/track data is stored through the native control
plane; signaling fan-out is transient.

Optional WebSocket signalling is available for clients that cannot use gRPC
signaling directly.

| Setting | Purpose |
|---|---|
| `UDB_WEBRTC_GRPC_ADDR` | Optional peer-facing WebRTC listener |
| `UDB_TURN_URLS` | TURN servers advertised to clients |
| `UDB_TURN_SECRET` | TURN credential secret |
| `UDB_WS_SIGNALLING_ADDR` | Enables the WebSocket bridge |
| `UDB_WS_SIGNALLING_PROTOCOL` | `pixelstreaming` or `json-relay` |
| `UDB_WS_SIGNALLING_TOKEN` | Optional shared handshake token |
| `UDB_LIVEKIT_URL`, `UDB_LIVEKIT_API_KEY`, `UDB_LIVEKIT_API_SECRET` | The LiveKit media server that carries the calls |
| `UDB_LIVEKIT_PUBLIC_URL` | Its `wss://` address for browsers, when it differs from the broker's |
| `UDB_WEBRTC_STALE_PEER_TIMEOUT_SECS` | Silence after which a participant counts as gone (default 120, with LiveKit 30; 0 = never) |
| `UDB_WEBRTC_REAP_INTERVAL_SECS` | How often that is checked (default 60, with LiveKit 15; 0 = never). With a media server, a participant it still has in the call is kept |

TLS for `wss://` is normally terminated by a gateway such as nginx or Envoy.

### Guests without an account

A guest pass lets someone without a UDB account join one room.

1. A signed-in member calls `RoomService.CreateGuestPass` for an open room. The answer
   holds the guest token, once; UDB stores only its keyed hash. `ttl_seconds` is 24 hours
   by default and at most 30 days. `max_uses` limits the joins (0 = any number); coming back
   with the join's `resume_token` is not another one. With `wait_for_member` guests are let in
   only while a member is in the call, and wait again when the last one leaves.
2. Your application gives the token to the guest, for example in a link.
3. The guest's client calls `RoomService.JoinRoomAsGuest` with the token and a display name.
   The call is public: the token is the credential, and it opens that room only.

`ListGuestPasses` shows a room's passes without their tokens. `RevokeGuestPass` ends one and
removes the guests who came in with it, unless `keep_connected` is set. A refused join says
why: `GUEST_PASS_INVALID`, `GUEST_PASS_EXPIRED`, `GUEST_PASS_REVOKED`, `GUEST_PASS_USED_UP` or
`NO_MEMBER_PRESENT`.
Guest passes need `UDB_SESSION_HASH_SECRET`.

### Coming back into a call

`JoinSession` and `JoinRoomAsGuest` answer with a `resume_token`. `PeerService.ResumeSession`
(for a guest: `JoinRoomAsGuest` with the token) returns the same participant after a reload or
a lost connection, also when they were counted out in the meantime, as long as the room has a
place. `PeerService.LeaveSession` is public: the token is the credential, and it ends that
participant only. `CALL_ENDED` means they left, were removed, or the room was closed.

### Who may do what in a call

A participant is a host, a member, a guest or a viewer. `PeerService.ControlCall` is what a
host does: admit or refuse someone who waits outside, mute, remove, change a role, end the
call. The host's `resume_token` says who asks. A room can keep people outside until a host
lets them in, let one person use one device at a time, and be recorded by the media server.
[Audio and video calls](calls.md) has the settings, the refusals and the generated client and
server files (`udb gen calls`).

## Control Distribution

`ControlPlaneService` provides a versioned distribution API for policy and
resource state. It supports state-of-the-world and delta-style resource delivery
with ACK/NACK status.

Reach for it when gateways, SDK caches, or sidecars need to receive a known
policy/resource version and report back whether they accepted or rejected it.

## Event Model

Native services emit descriptor-declared events for lifecycle, audit, and operational
workflows. Every event envelope preserves the tenant id, project id, correlation id,
actor/service identity, operation, resource, schema version, and redaction context —
so downstream consumers always know who did what, to which resource, on whose behalf.

To inspect the events in machine-readable form, use the generated contract:

```bash
udb native manifest
```

## Configuration

| Setting | Purpose |
|---|---|
| `UDB_AUTH_GRPC_ADDR` | Native control-plane listener |
| `UDB_WEBRTC_GRPC_ADDR` | Optional peer-facing WebRTC listener |
| `UDB_JWT_PUBLIC_KEY` / `UDB_JWT_JWKS_URL` | JWT validation |
| `UDB_JWT_PRIVATE_KEY` | UDB-issued token signing |
| `UDB_POLICY_BUNDLE_SECRET` | Signed SDK policy bundles |
| `UDB_STORAGE_OBJECT_BACKEND` | Object backend used by storage service |
| `UDB_TURN_URLS` / `UDB_TURN_SECRET` | TURN credential configuration |

## SDK Facades

SDKs provide generated clients plus ergonomic facades.

| Facade | Examples |
|---|---|
| Auth | login, refresh, token validation |
| Authz | `can`, `require`, batch checks, native access |
| API keys | create, rotate, revoke |
| Tenant | tenant and config helpers |
| Notification | send, templates, preferences |
| Analytics | pipeline and SLA views |
| Storage | upload registration, finalize, download URLs, metadata |
| Asset | pipeline definitions, runs, step completion |
| WebRTC | rooms, peers, tracks, TURN, signaling |

Framework adapters are available for common server frameworks, including
Express, Fastify, Next.js, FastAPI, Starlette, Go HTTP/gRPC middleware, Spring,
ASP.NET Core, and Laravel.

## Inspect The Contract

```bash
udb native list --json
udb native manifest
udb native docs
```
