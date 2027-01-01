# UDB C# SDK

<!-- UDB_BRAND_HEADER_START -->
<p align="center">
  <img src="../../docs/assets/udb_logo.svg" alt="UDB logo" width="96">
</p>

<p align="center">
  <strong>UDB :: Universal Data Broker</strong><br>
  <sub>gRPC data plane | native control plane | tenant/project scope guard<br>crate v0.6.34 | protocol v1.0.0</sub>
</p>
<!-- UDB_BRAND_HEADER_END -->

`Udb.Client` is the .NET client for UDB. Use it from .NET services that need to
read/write through the broker or call UDB auth/authz with the right request
metadata.

## Install

```powershell
dotnet add package Udb.Client --version 0.6.34
```

Runtime: .NET 8

The companion CLI tool is `Udb.Cli`:

```powershell
dotnet tool install --global Udb.Cli --version 0.6.34
```

The tool exposes `udb` and resolves the version-matched UDB binary.

## Export UDB Protos For Your App

From your application repo:

```powershell
udb proto export --fmt
```

Then your app protos can import:

```proto
import "udb/core/common/v1/db.proto";
```

Run `udb proto fmt` after export or edits to keep long UDB field annotations on
one line for easier review.

## Connect And Query

```csharp
using Udb.Client;
using Udb.Entity.V1;
using AuthzV1 = udb.core.Authz.Services.V1;

var meta = new UdbMetadata(
    TenantId: "acme",
    Purpose: "web.request",
    CorrelationId: "request-001",
    Scopes: new[] { "udb:read", "udb:write" },
    ServiceIdentity: "billing.api",
    UserId: "user-1",
    ProjectId: "billing");

await using var udb = new UdbClient("http://localhost:50051", meta);

RecordSet rows = await udb.SelectAsync(new SelectRequest
{
    MessageType = "acme.billing.v1.Invoice",
    Limit = 50
});

await using var auth = new UdbAuthClient("http://localhost:50051", meta);
var (allowed, decision) = await auth.CanAsync(
    new AuthzV1.ResourceRef { MessageType = "acme.billing.v1.Invoice" },
    "read");
```

## TLS, A Private CA, And Mutual TLS

An `https://` target dials with the system trust store. For a private CA or a
mutual-TLS endpoint (for example nginx with `ssl_verify_client on`), set
`TlsTrustedRoots` and `TlsClientCertificate`; every channel the project opens uses
them. `UdbChannel.ForAddress(address, roots, clientCertificate)` builds a single
channel the same way.

```csharp
await using var project = UdbProject.Open(new UdbProjectConfig
{
    Target = "https://udb.example.com:443",
    TlsTrustedRoots = UdbChannel.LoadTrustedRoots("/etc/udb/ca.pem"),
    TlsClientCertificate = UdbChannel.LoadClientCertificate("/etc/udb/client.pem", "/etc/udb/client.key"),
});
```

## Service Accounts: An API Key That Renews Itself

A `UdbProject` configured with `ApiKey` (and no `BearerToken`) exchanges the key
with `AuthnService.Authenticate` when it opens; the key is never sent as a
header. `Headers()` and every facade carry the resulting bearer, which is
exchanged again before it expires. Concurrent calls share one exchange. A
refused (revoked) key is thrown at once and is not tried again until a backoff
(1s doubling to 60s) has passed; a temporary outage keeps the bearer that is
still valid. For your own channels, attach a `UdbApiKeySession` with
`UdbCredentials.UseApiKeySession(...)`.

In code that serves many calls at once, use `await project.HeadersAsync()`: `Headers()` blocks its
thread while the key is exchanged.

## A Job That Acts For A User: Delegated Job Tokens

A durable job (an export, a report, a nightly sync) that must act for the user
who started it, after that user's short-lived token expired, exchanges the
user's token for a delegated job token. Call it on a client carrying the
SERVICE's own bearer (a service account whose grant holds `udb:token:delegate`,
in the user's tenant):

```csharp
using Grpc.Core;
using Udb.Client;

await using var auth = new UdbAuthClient("http://localhost:50051", serviceMeta);
try
{
    // ttlSeconds 0 = the broker's maximum (24 hours by default).
    DelegatedJobToken job = await auth.ExchangeTokenForJobAsync(
        userAccessToken, purpose: "export", jobId: "export-42");
    // Run the job's calls with job.AccessToken; job.Subject is the user,
    // job.Actor the service.
}
catch (RpcException e) when (UdbAuthClient.IsTokenRevoked(e))
{
    // UDB_TOKEN_REVOKED: the user, the token or the service's grant was revoked: stop.
}
```

The token has no refresh token and cannot be exchanged again. A job call refused
with `UdbAuthClient.IsTokenExpired(e)` (`UDB_TOKEN_EXPIRED`) needs a fresh user
token; `IsTokenRevoked(e)` (`UDB_TOKEN_REVOKED`) means stop. Both read the
broker's typed reason (from an `RpcException` or a generated client's
`UdbRpcException`), never the message text.

## Consistency, Idempotency Replay, And Platform Services

A mutation returns a `WriteReceipt`; a follow-up read can carry a fence built
from it. A keyed replay-safe mutation the broker deduplicated reports
`was_duplicate` (full contract: [docs/native-services.md](../../docs/native-services.md)).

```csharp
var outcome = MutationOutcome.From(await udb.UpsertAsync(upsertRequest));
if (outcome.WasDuplicate)
{
    // durable-idempotency replay — no new side effect occurred
}

// Read-your-writes: metadata carrying a fence derived from the receipt.
var fenced = meta.AfterWrite(outcome.WriteReceipt);
```

Retry contract: a replay-safe mutation is retried on transient errors **only
when the request carries a non-empty idempotency key** — keyless mutations fail
closed rather than risk a double apply.

Vault, Metering, Scheduler, Search, Webhook, Workflow, Lock, LiveQuery, Config,
Backup, and Embedding have no workflow facade yet — wrap their buf-generated
stubs with the generated robustness clients
(`GeneratedVaultServiceClient`, `GeneratedMeteringServiceClient`, …):

```csharp
using udb.core.Vault.Services.V1; // buf-generated namespace

var channel = UdbChannel.ForAddress("http://localhost:50051");
var vault = new GeneratedVaultServiceClient(
    new VaultService.VaultServiceClient(channel),
    () => meta.Headers());
var enc = await vault.EncryptAsync(new EncryptRequest
{
    TenantId = tenant,
    KeyName = "docs",
    Plaintext = "secret",
});
```

The per-RPC retry class and idempotency contract are listed in
[docs/generated/udb-native-contract.json](../../docs/generated/udb-native-contract.json).

## Performance

Each `UdbClient` / `UdbAuthClient` / `UdbProject` holds a **single long-lived
`GrpcChannel`** — construct the client once and reuse it across every RPC. Never
create a client per call: a fresh channel forces a TCP+TLS+HTTP/2 handshake every
time, which dominates per-RPC latency.

Channels are created via `UdbChannel.ForAddress(...)`, which applies:

- **Keepalive** through a `SocketsHttpHandler` (`KeepAlivePingDelay = 30s`,
  `KeepAlivePingTimeout = 10s`) so an idle connection stays warm instead of dropping
  to IDLE and re-handshaking. `EnableMultipleHttp2Connections` is on, so the channel
  pools connections past the server's max-concurrent-streams without raising that
  server limit.
- No channel-wide retry policy. Generated wrappers retry only read-only unary RPCs
  using proto-derived `operation_kind`; mutating RPCs are never replayed by default.

Use `UdbChannel.DefaultOptions()` / `UdbChannel.ForAddress(...)` if you build a
`GrpcChannel` yourself and want the same behaviour.

Generated RPC wrappers raise `UdbRpcException`, which keeps the gRPC status,
raw `udb-error-detail-bin` bytes, decoded `Udb.Entity.V1.ErrorDetail`, and
`Retryable`/`RetryAfterMs`/`Kind` convenience properties.

## Local SDK Development

Consumers do not need this. Use it only when editing this repository:

```powershell
dotnet build sdk\csharp\Udb.Client\Udb.Client.csproj
dotnet build sdk\csharp\Udb.Cli\Udb.Cli.csproj
```
