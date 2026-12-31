# Operations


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
│    crate v0.6.33 | protocol v1.0.0                                          │
└────────────────────────────────────────────────────────────────────────────┘
```
This is the guide for running UDB in production. If you operate a UDB
deployment — day to day, or on call when something breaks — this page is for
you. It covers how to run the broker, what to check before going live, the
service objectives (SLOs) to hold yourself to, the runbooks to reach for when
things go wrong, and how to validate that a release is ready.

## Check code coverage

Before deployment, check a service's generated table calls against the same
identity and policy declarations used to provision it:

```bash
udb check app-proto --code ./... --identities identities.yaml \
  --identity billing --purpose invoicing --policies policies.yaml
```

The identities file must name the canonical tenant UUID and the selected
service account's UUID, service identity, project and grant scopes. The checker
reads that grant rather than assuming wildcard scopes. Add `--role` when the
service has a known role binding; confirm those bindings with live authorization
checks after deployment.

The embedded analyzer requires Go on PATH and uses `go/parser` and `go/ast`.
It compiles only its own standard-library program, then parses application
source as data. Module, toolchain and dependency downloads are disabled. It
resolves generated table constructors, variable aliases, typed parameters and
receiver fields, including sibling-file declarations. Syntax/read failures and
symlinked source directories fail the scan instead of producing an empty pass.
A literal `WithMetadata(..., Metadata{Purpose: "..."})` overrides the deployment
purpose. A dynamic purpose, an ambiguous entity or a permission depending on
runtime attributes/relationships produces a finding. This checks the resolved
table call sites; it does not establish the deployment's live policy state.

## Runtime Shape

The control-plane distribution subscriber wakes on PostgreSQL notifications
from committed resource writes. It checks for missed changes every 30 seconds
(`UDB_CONTROL_RELOAD_INTERVAL_MS` overrides that fallback). An unchanged world
skips full config re-sourcing; `udb_control_resync_total` counts completed resyncs,
including the startup baseline. Listener reconnects check the durable world to
recover changes from a connection gap.

All gRPC listeners send HTTP/2 keepalive pings every 30 seconds and close a
connection if its peer does not acknowledge within 20 seconds. This applies to
the public, native control-plane, WebRTC peer and optional Unix socket listeners.
LiveQuery additionally sends an explicit `Heartbeat` payload while idle, at the
`UDB_LIVEQUERY_KEEPALIVE_SECS` cadence (default 30 seconds; zero disables it).
Heartbeats contain no data or resume cursor and should be ignored by row handlers.

LiveQuery subscriptions share one 500 ms journal poll per tenant, project and
topic. Each stream applies its own IN/OR predicates to snapshots and deltas.
The default concurrent-stream limits are 1,024 per tenant and 4,096 per process;
override them with `UDB_LIVEQUERY_MAX_STREAMS_PER_TENANT` and
`UDB_LIVEQUERY_MAX_STREAMS_GLOBAL`. Delta channels remain bounded, and lagging
streams catch up from their own journal watermark. Monitor
`udb_livequery_journal_scans_total{source="shared"}` and `{source="catch_up"}` to
distinguish the shared polling load from reconnect or slow-subscriber recovery.

UDB runs four listeners. Ports below assume the data plane on `50051`; the
others follow it:

| Listener | Default | Override | Serves |
|---|---|---|---|
| Data plane | `0.0.0.0:50051` | serve argument, `UDB_GRPC_ADDR` / `UDB_GRPC_BIND_ADDR` | `DataBroker` (answers `UNIMPLEMENTED` for native RPCs) |
| Control plane | `127.0.0.1:` data port + 10 (`50061`) | `UDB_AUTH_GRPC_ADDR` | Every native service (authn, authz, API keys, storage, …) |
| WebRTC peer | `127.0.0.1:` data port + 20 (`50071`) | `UDB_WEBRTC_GRPC_ADDR` | Peer-token WebRTC RPCs for browser/app peers |
| Metrics | `0.0.0.0:50052` | `UDB_METRICS_ADDR` (`UDB_METRICS_ALLOWED_CIDR` restricts callers) | Prometheus metrics |

The **data plane** is the public gRPC endpoint your application clients talk
to. Run it where those clients can reach it:

```bash
udb serve proto "" 0.0.0.0:50051
```

If you'd rather pull the address from the environment, set `UDB_GRPC_ADDR` or
`UDB_GRPC_BIND_ADDR`.

The **control plane** — the native services that handle auth, storage, and the
rest — is more sensitive, so keep it off the public internet. By default it
binds loopback (`127.0.0.1:50061`), so only processes on the broker's host can
reach it. SDKs and services on other hosts need it on an internal interface:

```bash
export UDB_AUTH_GRPC_ADDR=10.0.0.5:50061   # the broker's internal IP; never 0.0.0.0 on a public host
udb serve proto "" 0.0.0.0:50051
```

Clients then set `authTarget` / `auth_target` / `AuthTarget` to that address.
Calling a native service on the data-plane port returns `UNIMPLEMENTED`.

### Rate limits and version pins

The broker logs the effective rate-limit window, tenant default, operation
ceilings, bucket scope and Redis failure policy when its runtime starts. A build
without Redis support logs that rate limiting is disabled. With Redis support,
a missing backend uses the configured local fallback unless `open` is explicit.

Set `UDB_RATE_LIMIT_<OP>_MAX_PER_WINDOW` for a specific RPC, for example
`UDB_RATE_LIMIT_SELECT_MAX_PER_WINDOW=250`. `<OP>` is the uppercase RPC name
(`BEGINTX`, `BATCHSELECT`, `VECTORSEARCH`); these explicit ceilings also take
precedence over a per-key budget raise. The equivalent configuration map is
`service.rate_limit_max_per_operation`. Other RPCs retain the tenant default.

A refusal carries `UDB_RATE_LIMITED`, its effective `bucket`, `limit`, `window`
and verified `principal`, plus `retry_after_ms`. Batch lookups such as
`{"id":{"$in":["a","b"]}}` charge one Select instead of one request per id.
API-key Create/Get/List/Rotate responses report the persisted per-key budgets.

`UDB_EXPECTED_VERSION` pins the broker build (an optional `v` prefix is allowed).
A mismatch refuses `serve` before proto parsing or backend startup. Every gRPC
response carries `x-udb-version`, including refusals, so clients can identify the
build that answered.

Go clients send their compiled `SDKVersion` as `x-udb-sdk-version` on unary and
streaming calls. A broker in the same major and minor release is compatible,
including different patches and prereleases. A different, missing, malformed,
or repeated `x-udb-version` warns by default; `OnVersionWarning` replaces the
standard logger. Set `StrictServerVersion: true` in `Config`, `EnterpriseConfig`,
or low-level `Options` to return a typed `VersionMismatchError` instead. This
checks response headers: a write may already have completed when its mismatch
is detected, so the SDK never retries that refusal. Existing RPC failures retain
their original typed error and detail trailer.

### Auth-code delivery and invitation setup

Auth codes (`authn.email_verification`, `authn.password_reset`, `authn.otp`)
are delivered one of two ways:

- **Your webhook.** When `UDB_OTP_DELIVERY_WEBHOOK_URL` is set, every code is
  POSTed there as JSON `{channel, address, code, otp_type, user_id}` (with
  `UDB_OTP_DELIVERY_AUTH_HEADER` as the `Authorization` header when set), and
  NotificationService is not used for codes.
- **NotificationService.** Otherwise codes are queued through the
  NotificationService mounted on the same listener. Shipped English (`en`) and
  Bangla (`bn`) templates render `{{code}}`, `{{expires_in_minutes}}`, and
  `{{user_name}}`; an active tenant template takes precedence. A message
  renders in the user's locale (the `locale` column of the user row, else a
  `locale` profile attribute): the exact locale (`bn-BD`), then its language
  (`bn`), then `en`. Templates are unique per event, channel and locale, so an
  `en` and a `bn` template for the same event coexist. A queued message is only sent when
  a [delivery provider](#delivery-providers) is configured for its channel;
  without one it fails after the no-provider grace window.

Issuance remains a durable operation when delivery is unavailable, with one
exception: an SMS code a person is waiting for (phone verification, second-factor
sign-in and enrolment, step-up, and ResendOTP of an SMS code) is sent before the
call answers. If no SMS route is configured the call fails `FAILED_PRECONDITION`
(`sms_delivery_unavailable`); if the gateway does not accept the message it fails
`UNAVAILABLE` (`sms_delivery_failed`), the code is invalidated, and the cooldown
applies before the next try.

Notification read/send responses redact auth-code subjects and bodies. The
worker retains the delivery material while retries are pending and scrubs it
when delivery reaches a terminal result. Channel opt-outs do not suppress
requested authentication codes. A terminal notification whose code has been
scrubbed cannot be manually retried; request a fresh authentication code.

Create an invitation with `password_setup_required=true` and an empty password.
Login returns `UDB_PASSWORD_SETUP_REQUIRED` until ResetPassword consumes the
emailed invitation code and sets the first password. ForgotPassword and
AdminResetPassword share the configured OTP cooldown; public repeat requests
keep the non-enumerating response shape and do not issue another code.
Cooldown checks and OTP persistence serialize on the durable user row, so
concurrent requests across broker replicas issue one code per user/type window.
SendOTP, ResendOTP and phone verification use the same issuance boundary.
A `PHONE_VERIFICATION` code always goes by SMS to the phone number on the account,
whichever call asks for it.

#### Delivery providers

A provider is any HTTP gateway you describe; UDB ships no vendor integration.
Configure one per channel (`EMAIL`, `SMS`, `PUSH`, `IN_APP`, `WEBHOOK`) as a JSON
array in `UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON`, or as
`notification_delivery_providers` in the file `UDB_CONFIG_PATH` names:

```json
{
  "notification_delivery_providers": [
    {
      "channel": "SMS",
      "provider": "sms-gateway",
      "endpoint_url": "https://sms-gateway.example.com/v1/messages",
      "method": "POST",
      "headers": { "X-Account": "1042" },
      "wrapped_credential": "udb-aead:...",
      "auth": { "scheme": "api_key", "header": "X-API-Key" },
      "body_format": "json",
      "body_template": "{\"to\": \"{{to}}\", \"text\": \"{{body}}\"}",
      "success": { "statuses": [200, 202], "json_path": "status", "equals": ["queued", "sent"] },
      "message_id_json_path": "id"
    }
  ]
}
```

| Key | Meaning |
| --- | --- |
| `channel`, `provider`, `endpoint_url`, `wrapped_credential` | Required. `provider` is a name you choose. |
| `method` | `POST` (default), `PUT` or `PATCH`. `GET` is refused: it would put the code in the URL. |
| `headers` | Fixed headers that are not secret. `Authorization`, `Content-Type` and `Host` are set by UDB. |
| `auth` | Where the credential goes: `bearer` (default), `basic` (`username`), `api_key` (`header`), `hmac` (`header`, signs the body), or `body` (the template's `{{credential}}`). |
| `body_template` | JSON with `{{to}}`, `{{subject}}`, `{{body}}` and, when the gateway wants it there, `{{credential}}`. Values are escaped. Default: `{to, subject, body}`. |
| `body_format` | `json` (default), or `form` to send the template's top-level fields form-encoded. |
| `success` | Default: any 2xx. `statuses` narrows it; `json_path` must be present in the JSON answer and, with `equals`, hold one of the values. Set it for a gateway that answers 200 to a message it refused. |
| `idempotency_header`, `message_id_header`, `message_id_json_path` | Optional. The idempotency key goes in `Idempotency-Key` unless you rename it (`""` turns it off). |

`wrapped_credential` is decrypted with the broker's encryption key only at the
moment of sending. A value without the `udb-aead:` prefix is used as it is, so
protect the file or variable that holds it like any other secret. The endpoint
must be https on a public address, and redirects are not followed. An entry that
cannot work, or a key UDB does not know, is named in a startup warning.

To change providers without a restart, keep them in the config file, edit it and
send the broker `SIGHUP`. The next message uses the new list. The environment
variable wins over the file, so leave it unset for this; a running process
cannot see a changed variable. On Windows a restart is needed. When
`UDB_OTP_DELIVERY_WEBHOOK_URL` is set, auth codes go to that webhook and not to
these providers.

#### SMS as a second factor

SMS is weaker than an authenticator app or a passkey, because phone numbers can be
taken over. It is off until a tenant allows it:

1. A tenant admin calls `PutMfaPolicy` with `allow_sms: true`. `false` refuses SMS
   everywhere, step-up challenges included. A tenant that never set it has no SMS
   enrolment or sign-in, and its existing `SMS_OTP` step-up challenges keep working.
2. The user verifies a phone (`SendPhoneVerification`, then `VerifyOTP`), calls
   `EnrollMFA` with `AUTH_FACTOR_KIND_SMS_OTP`, and confirms with
   `ConfirmMFAEnrollment` (`otp_id` = the returned `verify_otp_id`, plus the code).
3. `Login` with the password answers `mfa_required: true` and `mfa_factors`. When
   SMS is the only factor, the code is already sent and `mfa_otp_id` is set; with
   other factors, ask for it with `mfa_factor: AUTH_FACTOR_KIND_SMS_OTP`. Call
   `Login` again with the password, `mfa_otp_id` and the code in `totp_code`. The
   token then has `acr: aal2` and `amr: ["pwd", "sms"]`.

A code works once, for 10 minutes and 5 guesses, and a new one can be requested
once per cooldown (60 seconds by default). Changing the phone removes the factor,
and so does `DisableMfaFactor`; if it was the only factor, sign-in needs the
password alone until another one is enrolled. Set `require_mfa` to prevent that.
If a tenant turns `allow_sms` off, a user with no other factor is refused with
`sms_factor_not_allowed` and needs a recovery code or an admin reset.

Public auth RPCs also enforce a per-client-IP budget using the transport peer.
Forwarded IP headers affect the budget when `UDB_TRUST_PROXY_IP_HEADERS=true`
is configured for a trusted gateway. RPCs declaring the same `abuse_policy_ref` share an additional
budget; `UDB_ABUSE_POLICY_<REF>` sets its per-minute ceiling (uppercase the
reference and replace punctuation with underscores).

### Device sign-in

A client without a browser or keyboard (a command-line tool on a server, a TV,
a kiosk) can ask a person who is already signed in to sign it in. This is the
OAuth 2.0 device authorization grant (RFC 8628).

1. An administrator turns it on for the tenant: `PutTenantAuthPolicy` with
   `device_sign_in_enabled=true`. Put replaces the whole policy, so send the
   other fields too. It is off by default.
2. The device calls `StartDeviceAuthorization` with `tenant_hint` and
   `client_name`. It keeps the secret `device_code` and shows the `user_code`
   (for example `WDJB-MJHT`). When the tenant has a `magic_link_base_url`, the
   answer also holds the page to open: `<magic_link_base_url>/device`. You
   build that page. Both codes work for 10 minutes.
3. The person signs in on another device and types the code. Your page calls
   `GetDeviceAuthorization` to show which client asks and from where, then
   `ApproveDeviceAuthorization` or `DenyDeviceAuthorization`.
4. The device calls `PollDeviceAuthorization` every `interval_seconds` (5 at
   first) and reads `status`:

| `status` | Meaning | Device does |
| --- | --- | --- |
| `AUTHORIZATION_PENDING` | nobody decided yet | polls again after `interval_seconds` |
| `SLOW_DOWN` | it polled too early; the interval grew by 5 seconds | waits the new `interval_seconds` |
| `ACCESS_DENIED` | the person denied it | stops |
| `EXPIRED` | the 10 minutes are over | starts again |
| `APPROVED` | signed in; this answer holds the same credentials as `Login` | stores them, stops |

`APPROVED` is answered once. After that the `device_code` is refused with
`UNAUTHENTICATED`, like an unknown one. If the device loses that answer, it
starts again.

What to know when you build it:

- **Who can approve.** A person with a live sign-in session in the same tenant
  whose token carries the scope `udb:authn:approve-device-sign-in` (or an admin
  scope). Give it to people through a role's `token_scopes`. Service accounts,
  API keys and delegated tokens cannot approve. A code of another tenant is
  `NOT_FOUND`.
- **Second factor.** If the person or the tenant needs two factors, the approver
  must have signed in with two factors, or send a `step_up_token` for the action
  `authn.device_sign_in.approve` (`IssueMfaChallenge`, then
  `VerifyMfaChallenge`). A refreshed token does not say how the person signed
  in, so it needs the step-up token. `step_up_required` in the lookup answer
  says so in advance. To ask for it every time, add a step-up rule for that
  action to the tenant policy.
- **What the session says.** It is the approver's session, with the approver's
  roles. Its token states how and when the approver signed in (`amr`, `acr`,
  `auth_time`), or nothing when the approver's token did not say.
- **Changes after the approval.** The account, the tenant policy and the
  approver's session are checked again when the device collects its session. If
  the person signed out or was suspended in between, the device is refused.
- **Phishing.** Anyone can start a device sign-in and send the code to a person.
  Show `client_name`, `device_name` and `ip_address` before the approve button,
  say that the device stated them itself, and never approve on page load, not
  even when the code came from `verification_uri_complete`.
- **Many devices behind one address.** Polls count against the per-client-IP
  budget (60 a minute by default). For more than about five waiting devices
  behind one gateway, raise
  `UDB_RATE_LIMIT_POLICY_AUTHN_DEVICE_SIGN_IN_POLL_PUBLIC`.

The broker stores only keyed hashes of both codes and keeps them out of logs and
events. Events: `udb.authn.device.signin.approved.v1`,
`udb.authn.device.signin.denied.v1`, and the usual login events when the session
opens or is refused.

## Local Playground

Want a broker running on your laptop in one command? These bring one up, poke it
with a smoke test, tail its logs, and tear it back down:

```bash
udb dev up
udb dev smoke
udb dev logs
udb dev down
```

## Health And Diagnostics

Three commands answer "is this broker healthy, and can it do what my projects
need?"

```bash
udb doctor --human
udb health-check
udb compat-matrix
udb native list --json
```

Reach for `doctor` when you want an operator-readable readiness report,
`health-check` for a lightweight liveness probe, and `compat-matrix` to see
whether each backend is configured and which operations it supports.

## Production Checklist

Walk this list before you send real traffic. Each row is one thing that will
hurt in production if it isn't handled up front.

| Area | Check |
|---|---|
| Transport | TLS for public traffic; internal or gateway-protected native listener |
| Outbound | Every backend DSN and webhook URL is encrypted and verified (see [Outbound connections](#outbound-connections)) |
| Identity | JWT issuer/audience/key source configured; MFA for privileged accounts |
| Metadata | SDKs or gateway middleware attach tenant, project, purpose, scopes, correlation id, and service identity |
| Backends | Every project backend is configured, reachable, and visible in `udb compat-matrix` |
| State | UDB system/native state has backups, restore practice, and migration ownership |
| Secrets | Keys, tokens, backend passwords, and policy bundle secrets live in a secret manager |
| Events | Audit, CDC, DLQ, replay, and retention are configured before production traffic |
| Scale | Broker replicas, admission limits, and backend pools are sized together |
| CI | Rust, proto, SDK, descriptor, and conformance checks run before release |
| Recovery | Runbooks exist for backend outage, auth failures, CDC lag, and policy rollback |

## Outbound connections

UDB connects out to PostgreSQL, Redis, the other backends, object storage, the
OTLP collector and several webhooks. At startup the broker reads every one of
those DSNs and URLs, decides whether the connection is encrypted and whether it
checks the server's certificate, and refuses to start when a connection that
must be protected is not. The refusal names the connection, the DSN parameter to
set, and the flag that turns the check off. It never prints the DSN.

### Flags

| Flag | Default | Covers |
|---|---|---|
| `UDB_PG_TLS_REQUIRED` | `true` under `UDB_ENV=production`, else `false` | PostgreSQL: primary, backup, signal, read replicas (`UDB_PG_REPLICA_DSNS`), every `postgres` backend instance, the CDC source (`UDB_CDC_POSTGRES_SOURCE_DSN`) |
| `UDB_REDIS_TLS_REQUIRED` | same | Redis (`UDB_REDIS_DSN` / `REDIS_URL`, `redis` backend instances) |
| `UDB_OUTBOUND_TLS_REQUIRED` | same | Everything else: Qdrant, Elasticsearch, Weaviate, MongoDB, Neo4j, ClickHouse, MySQL, SQL Server, Cassandra, Memcached, Kafka (`UDB_KAFKA_BROKERS`), MinIO/S3, `OTEL_EXPORTER_OTLP_ENDPOINT`, `UDB_OTP_DELIVERY_WEBHOOK_URL`, `UDB_AUDIT_SINK_URL`, `UDB_AUDIT_EXPORT_WEBHOOK_URL`, `UDB_SCHEMA_REGISTRY_URL`, `UDB_EMBEDDING_RERANK_URL`, `UDB_JWT_JWKS_URL`, `UDB_OIDC_ISSUER`, `UDB_VAULT_ADDR`, `UDB_LIVEKIT_URL`, the migration notification URL |

`0`, `false`, `no` and `off` turn a flag off; any other value turns it on. An
explicit value always wins over the production default.

A backend marked as a cloud deployment (`UDB_<BACKEND>_DEPLOY_MODE=cloud`, a
well-known managed hostname such as `*.neon.tech`, or `tls_override: true` in the
config file) must be at least encrypted even with its flag off. `sslmode=require`
is enough for that; the flag asks for more.

Hosts that never leave the machine are always allowed: `localhost`,
`127.0.0.0/8`, `::1` and unix sockets. A TLS tunnel or sidecar listening on
loopback is the supported way to reach a backend this build cannot speak TLS to.

### What passes

| Backend | Passes with the flag on | Refused |
|---|---|---|
| PostgreSQL | `sslmode=verify-full` or `sslmode=verify-ca` | no `sslmode` (the driver default is `prefer`), `disable`, `allow`, `prefer`, `require` (encrypts but does not check the certificate) |
| Redis | `rediss://` | `redis://`, `rediss://…#insecure` |
| HTTP backends, webhooks, OTLP, Vault, LiveKit | `https://`, `wss://` | `http://`, `ws://` |
| MySQL | `ssl-mode=VERIFY_IDENTITY` or `VERIFY_CA` | no `ssl-mode` (default `PREFERRED`), `DISABLED`, `PREFERRED`, `REQUIRED` |
| SQL Server | `encrypt=true` | no `encrypt`, `encrypt=false`, `TrustServerCertificate=true` |
| MongoDB | `mongodb+srv://`, or `mongodb://…?tls=true` | `tls=false`, `tlsInsecure=true`, `tlsAllowInvalidCertificates=true`, `tlsAllowInvalidHostnames=true` |
| Neo4j | `neo4j+s://`, `bolt+s://`, `https://` | `neo4j://`, `bolt://`, `+ssc` schemes, `http://` |
| ClickHouse | `https://` in `UDB_COLUMN_DSN` or `UDB_COLUMN_HTTP_URL` | `http://`, `clickhouse://` (sent as plain HTTP) |
| Kafka | `UDB_KAFKA_SECURITY_PROTOCOL=ssl`, with certificate and hostname checks left on | no `UDB_KAFKA_SECURITY_PROTOCOL` (plaintext), `plaintext`, `UDB_KAFKA_SSL_CERTIFICATE_VERIFICATION=false`, `UDB_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM=none`; every broker in `UDB_KAFKA_BROKERS` must be loopback to pass in plaintext |
| Cassandra, Memcached | loopback only: this build has no TLS for them | any non-loopback host; `memcache+tls://` is refused at connect |

`PGSSLMODE` is honoured when a PostgreSQL DSN carries no `sslmode`, because the
driver does the same.

### Providing a CA file

When the server's certificate is signed by a public CA nothing else is needed.
For a private CA, put the CA file path in the DSN:

```bash
# PostgreSQL (also works with PGSSLROOTCERT)
UDB_PG_DSN='postgresql://udb:…@db.internal:5432/udb?sslmode=verify-full&sslrootcert=/etc/udb/pg-ca.pem'
# MySQL
UDB_MYSQL_DSN='mysql://udb:…@mysql.internal/udb?ssl-mode=VERIFY_IDENTITY&ssl-ca=/etc/udb/mysql-ca.pem'
# MongoDB
UDB_NOSQL_DSN='mongodb://udb:…@mongo.internal:27017/udb?tls=true&tlsCAFile=/etc/udb/mongo-ca.pem'
```

Amazon RDS and Aurora sign with the Amazon RDS CA, which is not in the public
root store: download the region bundle and point `sslrootcert` at it.

Redis and the HTTPS clients verify against the system root store; add a private
CA to the container's trust store (`/usr/local/share/ca-certificates` plus
`update-ca-certificates` on Debian-based images).

### Kafka over TLS

Kafka has no DSN, so its security has its own settings. They apply to every
Kafka client UDB opens: the CDC and outbox relay, the transactional CDC
producer, the asset-service consumers and the `udb doctor` probe.

| Setting | Default | Meaning |
|---|---|---|
| `UDB_KAFKA_SECURITY_PROTOCOL` | `plaintext` | `ssl` turns TLS on. SASL is not supported. |
| `UDB_KAFKA_SSL_CA_LOCATION` | system roots | CA file that signed the brokers' certificates |
| `UDB_KAFKA_SSL_CERTIFICATE_LOCATION` | unset | Client certificate, for mutual TLS |
| `UDB_KAFKA_SSL_KEY_LOCATION` | unset | Client private key, for mutual TLS. Set it together with the certificate. |
| `UDB_KAFKA_SSL_KEY_PASSWORD` | unset | Password of an encrypted client key |
| `UDB_KAFKA_SSL_CERTIFICATE_VERIFICATION` | `true` | `false` stops checking the broker certificate. The startup check refuses it. |
| `UDB_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM` | `https` | `none` stops checking the broker hostname. The startup check refuses it. |

```bash
UDB_KAFKA_BROKERS=kafka-1.internal:9093,kafka-2.internal:9093
UDB_KAFKA_SECURITY_PROTOCOL=ssl
UDB_KAFKA_SSL_CA_LOCATION=/etc/udb/kafka-ca.pem
# Mutual TLS, when the brokers ask for a client certificate:
UDB_KAFKA_SSL_CERTIFICATE_LOCATION=/etc/udb/kafka-client.pem
UDB_KAFKA_SSL_KEY_LOCATION=/etc/udb/kafka-client.key
```

The broker refuses to start on settings it cannot apply: a CA or client
certificate while the protocol is still `plaintext`, a certificate without its
key, or a value it does not know. It never falls back to plaintext.

### Clients that send secrets

Independently of the startup check, the clients that carry a credential or a
secret refuse a plaintext, non-loopback URL while `UDB_OUTBOUND_TLS_REQUIRED` is
on. That covers the OTP and magic-link webhook (the code is not sent; an error
is logged), the SIEM audit export webhook (the export fails), the schema
registry when it has an auth header, the OIDC issuer and its JWKS URL (the login
fails), the Qdrant api-key (withheld), and the ClickHouse, Neo4j, MongoDB Data
API and Elasticsearch clients when they send credentials (built HTTPS-only).
The OTP, audit export, schema registry and OIDC clients also have connect and
request timeouts and do not follow redirects.

Under `UDB_ENV=production`, `UDB_DEV_MODE` no longer allows a plaintext
`UDB_VAULT_ADDR` (a Vault agent on loopback is still fine), and
`UDB_LIVEKIT_ALLOW_INSECURE` is refused.

## Configuration

Start from these files:

- `configs/database.yaml`
- `configs/backends.yaml`
- `configs/services.yaml`
- `.env.example`

Keep secrets in environment variables, and never commit real credentials to any
of these.

These environment settings control the broker's core wiring — listeners, JWT
validation, and the optional media services:

| Setting | Purpose |
|---|---|
| `UDB_GRPC_ADDR` / `UDB_GRPC_BIND_ADDR` | Public broker listener |
| `UDB_AUTH_GRPC_ADDR` | Native control-plane listener (default `127.0.0.1:` data port + 10) |
| `UDB_METRICS_ADDR` / `UDB_METRICS_ALLOWED_CIDR` | Metrics listener (default `0.0.0.0:50052`) and the CIDR allowed to scrape it |
| `UDB_NATIVE_SERVICES_ENABLED` | Global switch for the native services; `UDB_NATIVE_SERVICES=authn,authz,…` serves only the listed ones |
| `UDB_TLS_CERT_PATH` / `UDB_TLS_KEY_PATH` | Server certificate and key (`UDB_TLS_CERT_PEM` / `UDB_TLS_KEY_PEM` for inline PEM) |
| `UDB_MTLS_CLIENT_CA_PATH` / `UDB_MTLS_REQUIRED` | Client-certificate CA and the mTLS requirement (forced on under `UDB_ENV=production`) |
| `UDB_MTLS_CLIENT_CERT` / `UDB_TLS_ACCEPT_PLAINTEXT` | Staged move to TLS: `optional` accepts a TLS client without a certificate, `true` also serves plaintext on the same ports. Refused next to a setting that requires what they relax. See [Moving clients to TLS](enterprise-deployment.md#23-moving-clients-to-tls-and-certificates) |
| `UDB_CDC_ENABLED` | `false` stops UDB's own side-effect events (see [Events And CDC](#events-and-cdc)) |
| `UDB_OUTBOUND_DELIVERY` | (from 0.6.31; an older broker ignores it) `false` is for a broker on a copy of a real database: no message, sign-in code, webhook, Kafka event, audit or evidence export or migration notice leaves it. It serves and records as usual, what is due stays queued, and a call that has to send is refused. Live streams of events (`PublishCDC`, the SDKs' consumers) end too, unless `UDB_CDC_JOURNAL_ONLY=true`: then events go to the journal and to streams, and nowhere else. Any value other than `true`, `1`, `yes`, `on` counts as off. The copy still needs its own object store, cache and other backends: this setting does not separate those |
| `UDB_CDC_JOURNAL_ONLY` | `true` delivers events through the durable PostgreSQL journal and local streams, without Kafka |
| `UDB_CDC_STREAM_MAX_SECS` | Ceiling on the life of an open CDC stream (default `0`: until its credential expires or is revoked, checked every 5 seconds). `UDB_CDC_TIMEOUT_SECS` bounds opening a stream, not its life |
| `UDB_TOTP_ISSUER` | The name authenticator apps show for an enrolled account (default `UDB`) |
| `UDB_MIGRATE_ENABLED` / `UDB_MIGRATION_APPROVAL_PLAN` | Startup migration switch and the approved plan it may apply (see [Reviewed catalog transitions](#reviewed-catalog-transitions)) |
| `UDB_JWT_ISSUER` / `UDB_JWT_AUDIENCE` | JWT validation expectations |
| `UDB_JWT_PUBLIC_KEY` / `UDB_JWT_JWKS_URL` | JWT validation key source |
| `UDB_JWT_PRIVATE_KEY` | UDB-issued token signing |
| `UDB_POLICY_BUNDLE_SECRET` | Signed policy bundles |
| `UDB_REQUIRE_SECURE_TRANSPORT` | Require secure transport in strict deployments |
| `UDB_STORAGE_OBJECT_BACKEND` | Object backend for native storage |
| `UDB_WEBRTC_GRPC_ADDR` | Optional peer-facing WebRTC listener |
| `UDB_TURN_URLS` / `UDB_TURN_SECRET` | TURN credential configuration |
| `UDB_WS_SIGNALLING_ADDR` | Optional WebSocket signalling bridge |

And these point the broker at whichever backends your deployment uses:

| Backend | Settings |
|---|---|
| Postgres | `UDB_PG_DSN` (or `DATABASE_URL`, or the libpq `PGHOST`/`PGDATABASE`/… variables) |
| MySQL | `UDB_MYSQL_DSN` |
| SQLite | `UDB_SQLITE_DSN` |
| SQL Server | `UDB_MSSQL_DSN` |
| Redis | `UDB_REDIS_DSN` (or `REDIS_URL`) |
| Memcached | `UDB_MEMCACHED_DSN` |
| ClickHouse | `UDB_COLUMN_DSN`, `UDB_COLUMN_HTTP_URL` |
| Cassandra / Scylla | `UDB_CASSANDRA_DSN` |
| MongoDB | `UDB_NOSQL_DSN`, `UDB_NOSQL_API_URL` |
| Neo4j | `UDB_GRAPH_DSN`, `UDB_GRAPH_HTTP_URL` |
| Elasticsearch | `UDB_ELASTIC_DSN` |
| Qdrant | `UDB_QDRANT_URL` (or `QDRANT_URL`), `UDB_QDRANT_API_KEY` |
| Weaviate | `UDB_WEAVIATE_DSN` (the API key travels in the DSN) |
| Pinecone | `UDB_PINECONE_DSN` in the form `apikey://<key>@<host>` |
| S3 / MinIO | `UDB_MINIO_ENDPOINT` (or `S3_ENDPOINT`), `UDB_MINIO_ACCESS_KEY`, `UDB_MINIO_SECRET_KEY`, `UDB_MINIO_REGION`; `UDB_STORAGE_BUCKET` for native storage |
| Azure Blob | `UDB_AZUREBLOB_DSN` |
| Google Cloud Storage | `UDB_GCS_DSN` |
| Kafka / CDC | `UDB_KAFKA_BROKERS` (or `KAFKA_BROKERS`); TLS with `UDB_KAFKA_SECURITY_PROTOCOL` and `UDB_KAFKA_SSL_*` (see [Kafka over TLS](#kafka-over-tls)) |

### Transaction refusals and replay

`BeginTx` emits a `TX_STATE_ERROR` frame with the original gRPC `code` and
`error_detail`, then ends with the same refusal in its trailer. Classify the
stable detail reason; an earlier `TX_STATE_OPEN` frame does not prove commit.
Any failed mutation rolls the whole transaction back.

Relational `upsert`, `update` and `delete` mutations may set an
`idempotency_key`. The receipt commits in the same PostgreSQL transaction as
the writes. An identical retry returns its original mutation ID and affected
count before checking CAS, without repeating entity writes, revisions,
projection tasks, CDC events or write audit. A changed payload, predicate,
precondition, conflict target or delivery/count requirement returns
`UDB_IDEMPOTENCY_REUSE`. Keys are scoped to tenant, project, entity and BeginTx
operation; unary keys have a separate namespace. A rolled-back transaction
keeps no fresh receipts, so retrying it can execute the writes.

Set `require_affected` to a non-zero exact count when a relational mutation must
match rows. A mismatch returns `NOT_FOUND`/`UDB_NO_ROWS_AFFECTED` and rolls the
transaction back. An upsert's `conflict_fields` select its conflict target and
the row its CAS precondition checks, with the same semantics as unary Upsert.

### Two-phase commit and MySQL mirrors

With `UDB_2PC_ENABLED=true`, a two-phase `BeginTx` commits PostgreSQL through
an XA ledger. By default PostgreSQL is the only participant. Configuring a
MySQL instance does not enrol it.

A MySQL participant is a **mirror**. It does not receive mutations of its own.
Between `XA START` and `XA END` it replays the transaction's PostgreSQL
statements, translated to MySQL, so the same rows land in both stores
atomically. That is only correct for a MySQL database that actually holds a copy
of those tables. To opt one in, name it explicitly:

| Setting | Purpose |
|---|---|
| `UDB_XA_MYSQL_MIRROR_INSTANCES` | Comma-separated MySQL instance names (for example `primary,reporting`) that mirror the relational tables and join two-phase `BeginTx` as replay participants. Unset or empty means no MySQL participant. |

How it behaves:

- The variable is read once at startup. Changing it needs a restart.
- Names are trimmed, de-duplicated and sorted, so the order participants are
  recorded in the XA ledger is stable.
- A listed name that is not a configured MySQL instance fails the transaction
  before any `XA PREPARE`, and the error names the missing instance. The broker
  never silently drops a participant you declared.
- Unlisted MySQL instances never take part, however many are configured.
- In-doubt transactions are resolved by the XA recovery worker. It runs on one
  replica at a time, under a fenced singleton lease, and drives each ledger row
  to commit or abort on the participants recorded for it.

## Migrations And Database Ops

Schema changes flow from your proto definitions. Lint them, plan the change
against the previous manifest to see what will move, then sync it to a backend:

```bash
udb lint proto --human
udb plan proto --prior previous-manifest.json
udb dbops sync --backend postgres
```

Always read the generated SQL and migration artifacts before you apply them to
production.

Where you can, use separate credentials for runtime access, migrations, and
short-lived native access — a leaked runtime credential shouldn't be able to
rewrite your schema.

### One command for one schema change

On a running project (it has an ACTIVE catalog), with the broker serving and an
operator bearer (`UDB_AUTH_TOKEN`, or `operator:` in `udb.yaml`):

```sh
udb schema change --project billing --tenant "$TENANT"         # checks and plans, then stops
udb schema change --project billing --tenant "$TENANT" --yes   # applies that run
```

It checks the existing rows, plans the reviewed catalog transition, approves it
(`--yes`), applies, stages, activates, verifies the live schema and counts the
rows of every touched table before and after. `--dsn` (or `UDB_PG_DSN`) must be
a role that reads every one of those rows. The report names each step; after a
failure it says what state the database is in and the command that continues.
Running it again continues the same run. It fails when a table holds fewer rows
than before although the change removes none (an application that deletes rows
while it runs also trips this). New tables that no rule lets a service use are
listed. Exit codes: 0 done, 3 waiting for `--yes`, 1 failed, 2 inputs missing.

Rehearse it on a copy first:

```sh
udb schema change ... --rehearse --rehearse-dsn "$COPY_DSN"
udb schema change ... --rehearse --copy --copy-server "$OTHER_SERVER_DSN" --drop-copy
```

The rehearsal starts no broker and passes the copy no queue, cache, object store
or provider setting, so nothing leaves it. It gives the copy its own database
identity, ends the live system's pending runs and leases in it, switches off
webhook endpoints, scheduled jobs and pending notifications, and empties its
outbox. It refuses the live database, compared by server system identifier and
database, not by DSN text. `--copy` needs `pg_dump` and `pg_restore` on the path
and free space of the database size plus a fifth and 1 GiB; when that cannot be
read (give `--copy-free-path <data dir>`), `--copy-without-space-check` accepts
the risk. A copy is kept unless `--drop-copy`; `udb schema drop-copy` removes one
later and refuses any database it did not create.

### Removing policy rules

`udb policy apply` and `udb up` never remove an active rule just because the file
no longer has it. The refusal lists each one; name each with
`--allow-policy-removal <id>` (repeatable). There is no blanket flag.

### When a broker refuses to start on the schema

A broker whose protos are older than the database (for example after an
application rollback) changes nothing, names the ACTIVE catalog and what its
protos lack, and exits **78**. The same code covers every refusal that only a
person can resolve: a blocked change, a change held by
`UDB_MIGRATE_ENABLED=false`, and protos without any project table. A restart
cannot help, so tell the supervisor:

```ini
# systemd
[Service]
Restart=on-failure
RestartPreventExitStatus=78
```

Compose restart policies cannot test the exit code. Bound the retries with
`restart: "on-failure:5"`, or map the code to success so the container stays
stopped:

```yaml
restart: on-failure
entrypoint: ["sh", "-c", "udb serve /app/proto; code=$$?; [ $$code -eq 78 ] && exit 0; exit $$code"]
```

### One physical table per project

Table names carry no project prefix. A project declares `shop.orders`, and
UDB creates exactly `shop.orders`. Under the default routing mode
(`UDB_PROJECT_ROUTING_MODE=permissive`), a backend instance with no project
label serves every project. So if two projects both declare `shop.orders` on
the same PostgreSQL, they get the same table and each one reads and writes the
other's rows.

UDB refuses this when a catalog is staged or activated. That covers
`udb catalog bootstrap`, `udb catalog stage` / `activate`, `udb up`, the
reviewed transition and rollback. If another project's ACTIVE catalog already
declares the table on a backend instance this project can also reach, the call
fails with `FAILED_PRECONDITION` (`catalog_relation_claimed_by_other_project`).
The error names the table, the other project and the shared instance.
Re-applying a project's own catalog is never refused.

A table may be declared by two projects in only two cases:

- **Rows are scoped by project in both declarations.** Both give the table the
  same project column (`db_table_security { project_isolation_mode: "column"
  project_column: "project_id" }`, or a field marked
  `project_column: true`). The data plane adds `project_id = <caller's
  project>` to every statement, so each project sees only its own rows.
- **Sharing is deliberate on both sides.** Both projects set
  `cross_project_shared: true` on the table:

  ```proto
  option (udb.core.common.v1.pg_table) = {
    table_name: "currency_rates" schema_name: "reference"
    cross_project_shared: true
  };
  ```

  If only one project sets the flag, the call is still refused. The error says
  which side is missing it.

Any of these also resolves a refusal: rename the table (`table_name`), move it
to another schema (`schema_name`), or give each project its own backend
instance. To do that, label the instance `project_id=<project>` (or
`projects=a,b`), or set `UDB_PROJECT_ROUTING_MODE=strict`.

UDB's own native-service tables (`udb_*`) are in every project catalog by
design and are not checked.

At startup, and in `udb doctor`, UDB warns about two things. The first is a
backend instance with no project label under permissive routing while more
than one project has an ACTIVE catalog. The second is a table that ACTIVE
catalogs of different projects already share, because they were activated
before this check existed. Such a table is not changed automatically. Rename
it, scope it by project, or mark it `cross_project_shared` in both projects.

### Would this version start

Before an upgrade or a downgrade, run the version you are about to start, with
the protos and environment the broker gets:

```bash
udb upgrade can-start proto --dsn postgres://udb_broker:...@db/udb
```

It runs the refusals of `udb serve` itself and changes nothing: the version pin,
the security posture, the stored catalogs, lint, blocked changes, a missing or
stale approval plan, `UDB_MIGRATE_ENABLED=false` with a pending change, existing
rows that break a new rule, and a refused downgrade. It also prints the release
recorded in the schema ledger and each pending change with its safety. Exit 0: it
would start; 1: it would refuse, with the reason the start would give. `--json`
gives the report as JSON. Only a real start finds out whether the role may apply
what is pending; the report lists what it did not check.

## Deployment Profiles

Most deployments look like one of these shapes. Find the one closest to yours
and use it as a starting point.

| Profile | Shape |
|---|---|
| Local developer | SQLite or Postgres, `udb dev up`, insecure local gRPC |
| Reference SaaS | Postgres system state, configured object storage, TLS, audit events, SDK metadata injection |
| Multi-backend application | Project catalog routes relational, object, vector, cache, graph, and analytics operations to configured instances |
| Enterprise identity | Internal native listener, OIDC/SAML, SCIM, MFA, signed policy bundles, audit retention |
| High-availability broker | Multiple broker replicas, singleton leases for background workers, external load balancer, backend-specific pool sizing |

On Kubernetes, treat UDB objects — broker deployments, project catalogs, backend
instances, migration runs, CDC streams, and projection workers — as separate
operational concerns, even when one repository applies them all together. They
fail and scale independently, so manage them that way.

## Native Service Operations

All broker gRPC listeners send HTTP/2 keepalive pings every 30 seconds and wait
20 seconds for an acknowledgment. LiveQuery subscriptions additionally send an
explicit `Heartbeat` frame while idle. A heartbeat carries no row or event ID;
clients ignore it without advancing their resume cursor. The Go helper also
accepts the empty Change heartbeat from older brokers.

Use `AuthzService.PutAuthzPolicy` or `udb policy apply` to manage authorization.
`DataBroker.PutPolicy` and its `UDB_ALLOW_LEGACY_PUT_POLICY` override were removed
in 0.6.0: the legacy ABAC table it wrote never granted access.

The native services are the control-plane building blocks (auth, storage, WebRTC,
and more). List what's running, check the health of specific ones, or scaffold a
client app wired to the services you name:

```bash
udb native list
udb native doctor auth storage webrtc
udb app init --lang typescript --framework express --services auth,storage
```

Each service is descriptor-driven, so you can enable exactly the ones a given
deployment needs. The selection lives in the `native_services:` section of the
target directory's `udb.yaml` (`udb native add|remove` edit only that section).
Since 0.6.0 a leftover `.udb/native-services.json` is refused with directions to
move it there; `udb upgrade --check` flags it as well.

## SLO Lanes

A service-level objective (SLO) is the performance and reliability target you
promise for a given slice of traffic. Track each lane below on its own — a
healthy read path doesn't tell you anything about CDC lag.

| Lane | Useful signals |
|---|---|
| DataBroker reads/writes | latency, error rate, backend pool pressure, admission rejection |
| Authn | login, refresh, validate latency and failures |
| Authz | check/batch latency, denial rate, policy revision and bundle version |
| Storage | presign, finalize, list latency and object backend errors |
| Asset | pipeline start, step completion, executor failures |
| WebRTC | join, signalling latency, TURN issuance failures |
| CDC | lag, DLQ depth, publish failures, replay count |
| Policy distribution | ACK/NACK count, version lag, rollback count |

Set separate objectives for public data-plane traffic and internal control-plane
traffic — they have different users and different stakes. And treat any tenant
isolation, audit, or method-security failure not as a performance blip but as a
correctness incident: those are the guarantees UDB exists to keep.

## Events And CDC

CDC (change data capture) streams every write out as an event. Before you turn it
on — or enable native-service event publishing — configure your Kafka and outbox
settings. Once it's live, watch lag, DLQ (dead-letter queue) depth, replay count,
and publish failures.

In practice, track:

- outbox depth by tenant/project;
- publish latency and publish failure count;
- DLQ enqueue and replay count;
- topic-policy rejection count;
- topic-policy generation, age, and availability;
- consumer lag;
- schema/catalog version attached to emitted events.

Kafka is optional. When your services only use `PublishCDC` (the SDK consumers)
and LiveQuery, set `UDB_CDC_JOURNAL_ONLY=true` and run no Kafka. While a
configured Kafka broker is unreachable, its client's connection errors are logged
at most once a minute per kind.

Two switches decide where events go:

- `UDB_CDC_ENABLED=false` is a full stop for UDB's own events. No side-effect
  event (data mutations, auth and native-service events) is written to the outbox,
  and the tailer that drains it does not start. An event a caller enqueues by name
  (`EnqueueOutboxEvent`) is still stored and waits for a tailer, and a mutation
  that requires CDC is refused. The default is enabled.
- `UDB_CDC_JOURNAL_ONLY=true` delivers through the durable PostgreSQL journal and
  local stream fan-out, without Kafka. It is an explicit transport choice, never a
  fallback for failed Kafka delivery.

`udb verify --live` reports delivery health (outbox backlog, consumer lag against
the journal, projection queue age) and exits 1 when a check fails.

Treat an authorization or topic-policy change as a stream-lifetime event, not
only a connect-time check. Open CDC streams periodically revalidate their
credential lineage, tenant status, scopes, and policy decision; revocation or a
changed scope set closes the stream and requires reconnect. Disabling the final
topic policy or failing to load a complete replacement generation makes CDC
unavailable. Do not "recover" a missing/pruned cursor by starting at epoch: ask
the caller to choose an explicit retained position or a new subscription.

### Outbox vacuuming

Delivery deletes each outbox row, and tracked Kafka delivery updates it on the
way, so `udb_system.outbox_events` produces dead rows as fast as events. On
PostgreSQL the broker sets `autovacuum_vacuum_scale_factor = 0.01` on this table
at startup (the server default is `0.2`), so autovacuum starts at about 1% dead
rows also while a backlog makes the table large. This rewrites nothing.

A value you set yourself wins: when the table already has
`autovacuum_vacuum_scale_factor` or `autovacuum_vacuum_threshold`, or the
server-wide scale factor is `0.01` or lower, the broker changes nothing. To go
back to the server default, set that value explicitly (a `RESET` is filled in
again at the next start):

```sql
ALTER TABLE udb_system.outbox_events SET (autovacuum_vacuum_scale_factor = 0.2);
```

Updates per delivered event, before the delete: none with
`UDB_CDC_JOURNAL_ONLY=true` or in the default at-least-once mode; two
(`publishing`, `published`) in the `state_machine` and `kafka_transactional`
modes, which need them to recover an interrupted publish.

### Journal retention

The CDC journal (`udb_system.udb_cdc_event_journal`) keeps every published
event for replay. The CDC leader prunes it about once a minute, in batches of
5,000 rows (at most 20 batches per pass).

| Setting | Default | Meaning |
| --- | --- | --- |
| `UDB_CDC_JOURNAL_RETENTION` | `7d` | Published and acknowledged rows older than this are deleted. Accepts seconds or `s`/`m`/`h`/`d` (`36h`, `30d`). |
| `UDB_CDC_JOURNAL_RETENTION_OVERRIDES` | `udb.lock.*=1h` | Comma-separated `pattern=duration` pairs for shorter retention on busy topics. Setting it replaces the default list; set it to an empty string to turn overrides off. |
| `UDB_CDC_KEEP_UNACKED_CONSUMER_ORIGIN` | unset | Read once, on the first 0.6.2 startup. When `1`, named consumers that never acknowledged anything stay at the start of the journal instead of moving to its head. |

What is never deleted:

- dead-lettered rows (`delivery_state = 'dlq'`);
- the newest row of each topic, so a client can always resume from a topic's
  latest event;
- the durable journal head, so positions never restart.

An override deletes a row only when it is also at or below the position of
every named consumer that could read that topic and acknowledged anything within
`UDB_CDC_JOURNAL_RETENTION`. A consumer that has been silent for longer than the
global retention no longer holds rows back.

An anonymous stream that resumes with `since_event_id` gets `NotFound` once
that event is pruned. Durable consumers (`consumer_name`) keep their position
across retention, and a progress marker's token (below) is always accepted.

### The cleanup service: UDB's own tables

UDB writes a few tables of its own on busy paths. The cleanup service keeps
them small. It is a leader-elected worker, so one broker in the cluster runs
it; it is on by default.

| Table | What writes a row | Default retention |
| --- | --- | --- |
| `udb_authz.access_decision_audits` (monthly partitions) | every deny; a delegated allow (a service checking access for a user) once per window for the same decision | `declared`: 30 days, for allows and denies (`access_decision_audits:deny` can keep denies longer) |
| `udb_system.auth_audit_log` (monthly partitions; see below for a log created before 0.6.22) | every auth event, when `UDB_AUDIT_EXPORT_POSTGRES=1` | `declared`: same as the decision audit |
| `udb_metering.usage_events` | every native-service call | `declared`: 400 days |
| `udb_apikey.api_key_usages`, `udb_notification.notification_logs` (monthly partitions) | every API-key call; every notification sent | `declared`: 365 and 90 days |
| other time-partitioned UDB tables (analytics summaries, ...) | | kept; listed tables only |
| `udb_authn.sessions` (default partition included) | every login | `declared` (180 days) after the session expires |
| other native tables whose rows end: `token_revocations`, `token_families`, `mfa_challenges`, `oidc_login_states`, `device_authorizations`, `devices`, `user_roles`, `locks`, `webhook_deliveries`, `inbox`, `saml_replay_entries`, ... | | `declared`, counted from the row's end (below) |
| `udb_system.udb_projection_tasks` | every projected write | completed tasks: 7 days |
| `udb_system.udb_cdc_dlq_events` | every dead-lettered event | replayed or dismissed: 30 days; open, retrying and quarantined stay |
| `udb_system` sagas and XA ledger | every saga and two-phase commit | committed or compensated sagas, committed or rolled-back decisions: 30 days; in-doubt stays |
| `udb_system.udb_catalog_versions` | every catalog staged | 30 days, but never the active version, a bound version, nor the newest `UDB_CLEANUP_KEEP_VERSIONS` (20) per project, nor one that a remaining version was validated against or a reviewed catalog transition staged |
| `udb_system.udb_catalog_reload_log` | every stage, activation, reload | 90 days, but never the activation record of an active version nor the newest row |
| `udb_system.udb_migration_runs` (and each run's operations in `udb_migration_op_ledger`) | every migration plan and apply | completed and dry runs: 90 days from the start, but never a project's newest completed run nor a run a reviewed catalog transition names; runs in flight, awaiting approval or failed stay |
| `udb_system.udb_admin_audit_log` | every admin operation the broker records | 365 days, oldest first and never the head of the hash chain. Each prune records an anchor (the id, time and hash of the newest row removed, and how many rows were removed) in `udb_system.evidence_export_state`, in the same statement; chain verification starts from it, and rows missing from the front without a matching anchor fail it (`pruned_without_anchor`, `anchor_mismatch`) |
| `udb_system.udb_cdc_event_journal` | every published event | `UDB_CDC_JOURNAL_RETENTION` (above, 7 days); dead-lettered rows `UDB_CDC_JOURNAL_DLQ_RETENTION` (30 days) once the DLQ entry is resolved |

`declared` is the table's proto `retention_days`. `udb cleanup show` prints the
retention in force for every table and every setting below.

A native table without a time partition follows its declared retention when
its rows have an end: the age is counted from the first of `expires_at`,
`occurred_at`, `revoked_at`, `consumed_at`, `acked_at`, `delivered_at`,
`completed_at`, `finished_at` it has. `expires_at` comes first, so a token
revocation is kept until the token it blocks has expired for the retention,
never only from when it was revoked. A row whose end column is empty (a
session not yet expired, a device not revoked, a delivery still pending) is
never deleted. Not touched: soft-deleted entity tables (users, API keys,
tenants, ...), tables other tables reference, tables with only a creation
time (configuration, policies), `vault_db_credential_leases` (a lease row is
how its database login is revoked).

These tables and UDB's bookkeeping tables are swept once per
`UDB_CLEANUP_SWEEP_INTERVAL` (daily), in one pass over each table in page
ranges, so no index on the time column is needed. They are outside
`UDB_CLEANUP_MAX_SIZE`. A table whose rows the broker's database role cannot
see across tenants (row-level security applies to the role and the policy has
no `app.platform_admin` clause) is reported on every pass instead of silently
keeping everything: add the clause
`current_setting('app.platform_admin', true) = 'true'` to that table's policy.
Do not give the broker's role `BYPASSRLS`.

Every setting is an environment variable, an entry in `.env`, or a `udb serve`
flag. A flag wins over the environment and `.env`.

| Setting | `udb serve` flag | Default | Meaning |
| --- | --- | --- | --- |
| `UDB_CLEANUP_ENABLED` | `--cleanup-enabled` | `true` | `false` stops the worker. `udb cleanup run` still works. |
| `UDB_CLEANUP_RETENTION` | `--cleanup-retention` | each table's default above | Comma-separated `table=value`, merged over the defaults entry by entry: `access_decision_audits=90d,usage_events=keep,webhook_deliveries=90d,udb_projection_tasks=2d`. A table two schemas share a name for (`devices`) is named `schema.table`. A table is named by its table name or `schema.table`. A value is a duration (`d` or `h`, at least `1d`), `declared` or `keep`. `access_decision_audits:deny=value` keeps denied decisions longer than allows (`=keep` keeps them for good); a class is never kept shorter than its table. A bad entry is logged on every pass and pauses removal for the table it names (an unknown table pauses nothing); the table never falls back to the default retention. Partitions are still created. |
| `UDB_CLEANUP_MAX_SIZE` | `--cleanup-max-size` | `1GB` | Cap on the estimated size of the log tables above (`500MB`, `10GB`, `off`). Over it, each pass deletes their oldest rows, each table in proportion to its size, down to 90% of the cap, even rows inside retention. Never deleted for the cap: rows of the last hour, denied decisions while `access_decision_audits:deny` keeps them, and `auth_audit_log` rows the evidence export has not exported; when those alone exceed the cap the pass logs it. A table set to `keep` is outside the cap. `usage_events` is inside it: a project that bills from it raises the cap or sets `usage_events=keep`. |
| `UDB_CLEANUP_INTERVAL` | `--cleanup-interval` | `10m` | How often a pass runs (`30s`, `10m`, `1h`). |
| `UDB_CLEANUP_STATEMENT_TIMEOUT` | `--cleanup-statement-timeout` | `0` (none) | `statement_timeout` for cleanup's own deletes, sweeps and VACUUMs (`30min`, `2h`, `0`). The pool's own 30 s per-connection timeout (or a database or role timeout) would otherwise cancel a large sweep or VACUUM FULL. |
| `UDB_CLEANUP_SWEEP_PAGES` | `--cleanup-sweep-pages` | `4096` | Heap pages one sweep statement covers (4096 = 32 MiB). Lower it for very wide rows. |
| `UDB_CLEANUP_SWEEP_INTERVAL` | | `24h` | How often the kept partitions, the native tables whose rows end and the bookkeeping tables are swept (`6h`, `30m`). `udb cleanup run` always sweeps. |
| `UDB_CLEANUP_KEEP_VERSIONS` | | `20` | Catalog versions each project always keeps, newest first (at least 1), besides the active and bound ones and those a remaining version was validated against. 0.6.21 to 0.6.29 deleted the last kind too, and the next start then failed with "references missing compatibility baseline": set this to `1000` on those releases. |
| `UDB_CDC_JOURNAL_DLQ_RETENTION` | | `30d` | Dead-lettered CDC journal rows older than this go once their DLQ entry is replayed or dismissed (`keep` keeps them). The newest row of a topic always stays. |
| `UDB_CDC_JOURNAL_SWEEP_MAX_ROWS` | | `100000` | Most journal rows one retention sweep deletes per CDC maintenance tick (5000 per statement); a larger backlog goes over the next ticks. |
| `UDB_IDEMPOTENCY_SWEEP_MAX_ROWS` | | `100000` | Most expired idempotency keys deleted per CDC maintenance tick, 5000 per statement, found through the `created_at` index. |
| `UDB_CLEANUP_APP_RETENTION` | | `off` | App tables: `declared` drops UDB-named partitions of time-partitioned application tables past the table's declared `retention_days`. By default app partitions are only created ahead of writes, never dropped. |
| `UDB_CLEANUP_BATCH` | `--cleanup-batch` | `5000` | Rows one scheduled delete removes from an unpartitioned table; at most 20 deletes per table per pass. `udb cleanup run` is not capped. |
| `UDB_CLEANUP_RECLAIM` | `--cleanup-reclaim` | `vacuum` | After rows were deleted from a table: `vacuum` runs `VACUUM (ANALYZE)` (the space is reused at once, nothing is locked); `full` runs `VACUUM FULL` (the space goes back to the operating system, the table is locked while it runs); `online` also gives the space back but keeps the table in use: it copies the live rows into a compact twin and swaps the two under a lock held only for the swap (3 s `lock_timeout`, retried while the table is busy), and refuses, with the reason, a table it cannot move faithfully (triggers, foreign keys, identity columns, views over it, no primary key); `off` leaves it to autovacuum. |
| `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW` | `--delegated-allow-audit-window` | `1h` | Identical delegated allows inside this window are audited once. The next written row carries the count of the others as `suppressed_identical_allows` in `decision_input`. `0` audits every allow. Denies are always audited. |
| `UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_MAX_TRACKED` | `--delegated-allow-audit-max-tracked` | `100000` | Distinct decisions one broker tracks for the window. When full, allows are written (never dropped). |
| `UDB_CDC_JOURNAL_RETENTION` | `--cdc-journal-retention` | `7d` | See journal retention above. |

Each pass:

1. **Keeps time partitions ahead of writes** on every time-partitioned UDB
   table. Without pg_partman, the migration creates only a few partitions from
   the day it runs, and a write past the last one fails. The pass creates the
   current period and the declared number of future ones. A table pg_partman
   manages is left to pg_partman.
2. **Applies the retention.** A partitioned table drops each partition whose
   whole range is older than the retention, which frees its disk space at once.
   Only partitions UDB created (`<table>_p_<period>`) are dropped, never a
   default or hand-made one; with pg_partman the retention is written to
   `partman.part_config` instead. A partition is dropped once its
   longest-kept rows are past retention (denies, when they are kept longer).
   Rows past retention inside the partitions that stay (the current month,
   for one) are deleted too: once a day, in one pass over each partition, 32
   MiB of the table per statement. `auth_audit_log` and `usage_events` delete
   old rows in batches; the other native and bookkeeping tables are swept once
   per `UDB_CLEANUP_SWEEP_INTERVAL`. When the compliance evidence export is on
   (`UDB_COMPLIANCE_EVIDENCE_EXPORT_ENABLED`), `auth_audit_log` rows it has not
   exported yet are kept, so the exported hash chain stays complete.
3. **Reclaims space** as `UDB_CLEANUP_RECLAIM` says.
4. **Keeps the log tables under `UDB_CLEANUP_MAX_SIZE`** (default 1 GB). The
   size is estimated from a sample of each table (stored row size, TOAST
   included). Deleted rows make room for new ones, so the tables stop
   growing at the cap; a database that is already larger shrinks on disk only
   after `udb cleanup run --reclaim full`.
5. **Keeps application tables' partitions ahead of writes.** Every time-partitioned
   PostgreSQL table of every active app catalogue gets its current period and its
   declared `partition_premake` future partitions, named as the migration names
   them, so a write past the window the migration created does not fail. A table
   pg_partman manages is left to it. Old app partitions are dropped only with
   `UDB_CLEANUP_APP_RETENTION=declared`; app rows are never deleted one by one.

Run a pass by hand:

```sh
udb cleanup show                      # what is in force
udb cleanup run                       # one pass now that takes the whole backlog (UDB_PG_DSN or --dsn)
udb cleanup run --reclaim vacuum      # also VACUUM every log table and the CDC journal (no lock)
udb cleanup run --reclaim full        # also VACUUM FULL them: maintenance window
```

`udb cleanup run` is safe next to running brokers: it deletes in short
transactions and sweeps the tables in page ranges, so a large backlog is read
once. Deleting rows frees space for new rows but does not shrink the files;
`udb cleanup run --reclaim full` gives the disk back to the operating system,
including the space the CDC journal sweep freed. It locks each table while it
rewrites it, so run it in a quiet window; `pg_repack`, if installed, does the
same without the lock. `VACUUM FULL` needs free disk about the size of the
rows that are kept in the table it rewrites.

#### The partitioned auth audit log

From 0.6.22 a new `udb_system.auth_audit_log` is partitioned by month on
`occurred_at`, with a default partition so a write never fails for want of a
month. Retention then drops a whole month (`auth_audit_log_p_YYYYMM`) once
every row in it is past retention, and with the evidence export on, once every
row in it was exported; the disk comes back at once and nothing is locked for
long. Rows in the default partition are deleted one by one as before. The
primary key is `(audit_id, occurred_at)`.

A log created by an older release stays one plain table until you convert it:

```sh
udb cleanup partition-audit-log       # UDB_PG_DSN or --dsn
```

It runs next to live brokers. It builds two indexes without blocking writes,
checks that every row is older than the first day of the month after next,
then swaps in the partitioned table in one short transaction (3 s
`lock_timeout`, retried; a busy table gives up with "busy, retry later" and
nothing changed). No row is moved: the old table becomes the default
partition `auth_audit_log_legacy` with its rows, grants, row-level security
and policies, and the months start at the month after next. It prints what it
did. A table with triggers, foreign keys, views over it or other constraints
it cannot carry over is refused with the reason.

### Consumer start and progress markers

A new `consumer_name` starts at the journal head: it receives only events
committed after its first subscription. Set
`CDCSubscriptionRequest.start = CDC_CONSUMER_START_EARLIEST` on that first
subscription to replay the retained history instead (Go
`ConsumeOptions{FromEarliest: true}`, TypeScript
`consume(…, { fromEarliest: true })`). A name that already has a position
ignores `start`.

With `progress_markers` set, a stream also sends progress markers:
`CDCEnvelope.progress_only = true`, topic `udb.cdc.progress.v1`, and
`journal_position` set to the position the stream has read through. One marker
follows the end of replay; later ones follow polls that passed events the
stream did not deliver, at most every 5 seconds or every 1,000 positions. A
durable consumer acknowledges the marker's `event_id` (a token, not an event id)
with `AckCdcEvents` after every earlier event, so a consumer of a quiet topic
keeps its stored position close to the head. The Go, TypeScript, Python and PHP
SDK consumers request markers and keep them away from your handlers. The Go,
TypeScript and Python consumers report the first marker of a connection through
`OnCaughtUp` / `onCaughtUp` / `on_caught_up`, and an accepted subscription through
`OnConnected`. For a live feed in every replica, set `Ephemeral`: no position is
stored, and a reconnect continues after the last event handled. Publishing
to `udb.cdc.progress.v1` is refused.

### Consumer groups

Several instances of one service can share a change stream as a named group, so
that each event goes to one of them. `ClaimCdcEvents` leases events to a member;
`SettleCdcEvents` acknowledges them, reports failures, renews the lease or gives
the rest back. The Go, TypeScript and Python SDKs do this for you:

```go
err := udbclient.ConsumeGroup[*myservice.OrderEvent](ctx, u, "order-workers", "orders.*", handle)
```

```ts
await udb.consumeGroup("order-workers", "orders.*", handle, { signal });
```

```python
consume_group(db, "order-workers", "orders.*", handle, stop=stop)
```

A group needs no Kafka and no setup. It uses the CDC journal, and the first claim
creates it: at the journal head, at the retained history with
`start = CDC_CONSUMER_START_EARLIEST`, or at the position of a named consumer with
the same name, topic pattern and credential. Stop that consumer before you start
the group; it keeps its own position and would handle the same events.

What a group guarantees:

- **At least once.** An event that is not acknowledged before its lease ends
  (`lease_seconds`, default 30, at most 3600) is delivered again, to any member. A
  member that stalls past its lease can still be working on an event another member
  has by then, so handlers must be idempotent.
- **Order per key.** Events with the same partition key are with one member at a
  time, in journal order. Every key belongs to one of 64 slots, and a claim leases
  whole slots, so at most 64 members hold events at once; more members wait. Events
  without a partition key share one slot.
- **Durable position.** The state is in PostgreSQL
  (`udb_cdc_consumer_cursors` and `udb_cdc_consumer_group_slots`), so members and
  brokers can restart.
- **No silent skip.** A failed event is delivered again after 1 second, doubled up
  to 1 minute. After `max_delivery_attempts` (default 5) deliveries that failed or
  ended with their lease, it goes to the dead-letter queue, as with
  `NackCdcEvents`. Until then the later events of its slot wait. An event that was
  already delivered twice is delivered alone, so one that crashes its member does
  not take its neighbours along.
- **Isolation.** Both calls check the tenant, the `PublishCDC` policy on the topic
  pattern, the CDC read scope and the topic policy, as a subscription does. A group
  belongs to the verified principal that created it, so all members use the
  credential of one service.

`GetCdcStatus` and the health report list a group as the consumer
`group/<name>` with its lag, and journal retention treats it as any named consumer.
If retention removes events that were delivered but not acknowledged, the next claim
or settlement counts them in `pruned_events` and the broker logs a warning.

A claim is one short transaction however many events it returns, and a settlement
is another; neither runs a statement per event. Only an event that is dead-lettered
costs its own writes. A waiting member (`wait_ms`, at most 5000) reads one row per
`UDB_CDC_STREAM_JOURNAL_POLL_MS` (default 500) while nothing is new and no other
member holds events, which is also the delay before it sees a new event.

An older broker next to a new one is safe: it does not serve the two calls
(`UNIMPLEMENTED`) and sees a group as a named consumer.

### Calls per table

`udb_entity_operations_total{entity, operation, decision}` counts data operations
by catalog table (`schema.table`). Every mutation of a transaction and every item
of a batch call counts, so it shows what a table costs where
`udb_grpc_requests_total` shows one `BeginTx`. Only tables of the active catalog
become a label.

### Broker journal readers

The webhook dispatcher and the cache invalidator each keep their position in
`udb_system.udb_journal_reader_cursors` (`webhook.dispatch`,
`cache.invalidate`) and read at most 5,000 journal positions per tick from
there. With no active webhook endpoint the dispatcher does not read the journal
at all; it moves its position to the head.

The embedding work emitter (`embedding.work`), the search freshness worker
(`search.freshness`) and the search reindex worker (`search.reindex`) keep
their positions in the same table. Each reads 5,000 positions per query and,
while a window holds nothing to do, moves on to the next one in the same tick,
up to 20. With no ACTIVE embedding source naming a CDC topic, no ACTIVE search
index naming one, or no search index that is not deleted, the matching worker
does not read the journal and moves its position to the head. A failed event
holds its worker's position just before it until it succeeds. A source or index
registered later does not receive changes published before its worker's
position; use `Backfill` or `Reindex`.

## Common Runbooks

When something breaks, start here. Each row pairs a symptom with the first things
worth checking — not an exhaustive fix, but the fastest path to the cause.

| Situation | First checks |
|---|---|
| Broker not ready | `udb doctor --human`, listener env vars, backend reachability |
| Backend operation rejected | `udb compat-matrix`, project catalog, operation capability |
| A signing key leaked | `EmergencyRevoke{signing_key_id}`, called by a platform admin: every broker stops signing, verifying and publishing it (this one at once, the others within 5 seconds). If it was the only key, no token can be issued until you create one with `udb auth signing-key rotate` |
| Planned signing-key change | `udb auth signing-key rotate --reason <text>`, run with the broker's own environment. No restart: the new key signs after 10 seconds, the old one verifies for `--grace-seconds` more (default: the access-token lifetime). Replacing the `UDB_JWT_*` files alone rotates nothing while the registry holds an ACTIVE key. `udb auth signing-key list` shows which key signs |
| An account is locked after failed sign-ins | `udb auth user enable --user <uuid>` (`ChangeUserStatus` to ACTIVE) clears the lock |
| PostgreSQL refuses to start with `undefined symbol` from PostGIS | The PostGIS package was built for a newer PostgreSQL 16 minor than the image runs. Use matching versions (for example 16.16 with PostGIS 3.7.0): install PostGIS from the same apt source as the server, or start from the `postgis/postgis` image |
| Auth login failures | JWT/IdP settings, native listener reachability, clock skew, audit events |
| Unexpected authorization denial | request scopes, tenant/project ids, policy revision, `CheckAccess` result |
| CDC lag | event sink health, outbox depth, DLQ depth, replay workers |
| Storage presign failure | object backend config, tenant quotas, native storage state |
| WebRTC join/signalling issue | TURN config, room/peer state, gRPC or WebSocket listener health |
| Policy rollout issue | active bundle version, ACK/NACK status, rollback command path |
| CDC backlog | outbox depth, consumer lag, broker publish errors, replay worker capacity |
| DLQ recovery | failed event reason, replay eligibility, topic policy, idempotency state |
| Native service dependency outage | native listener health, backing store health, secret/config availability |
| Object/vector backend partial failure | affected project bindings, backend capability matrix, degraded-operation policy |
| Leader-election failover | singleton lease holder, lease age, standby readiness, worker resume state |
| Bad policy rollout rollback | active and previous bundle versions, NACK reason, rollback audit event |
| Access review workflow | privileged principals, stale grants, service identities, approval evidence |

## A New Server In One Step

1. A database administrator prepares the role, the database and the extensions.
   The command prints SQL and connects to nothing:

   ```sh
   udb db prepare-sql --proto proto --role udb_broker --database app > prepare.sql
   psql -v ON_ERROR_STOP=1 -v password='<choose one>' -f prepare.sql
   ```

2. Fill the broker's environment (`udb env fill`), then describe the server in
   `udb.yaml` (a complete file is in `examples/server_setup/udb.yaml`).
3. `udb up` on the empty database creates the schema, the first catalog, the
   declared administrator and the policies. With `UDB_ENV=production` it needs
   `--yes`. A database that holds only some of the tables is not touched.
4. Start the broker (`udb serve proto`).
5. `udb up` again: it signs in as `operator:` (or `admin:`), then reconciles
   service accounts, Vault transit keys, embedding sources and seed rows. Until
   a broker answers, these steps end in `[next]`.

Running `udb up` once more changes nothing:

- an existing seed row is left as it is; `--overwrite-seed` writes the declared
  values over rows that differ;
- role and certificate bindings the file does not declare stay;
  `--allow-binding-removal` revokes them, and re-issues a binding that was
  reviewed at an older grant revision;
- a transit key is created when missing and never rotated; a key with another
  algorithm is refused;
- a `generate: true` password file is written once, owner-only, and never
  changed. Keep it: it is the account's password.

## Database Role

The broker can run as an ordinary role that owns its database: `NOSUPERUSER
NOBYPASSRLS NOREPLICATION`. PostgreSQL then applies `FORCE ROW LEVEL SECURITY`
to it, which a superuser silently skips. `udb doctor` prints whether the role is
a superuser or has `BYPASSRLS`; both should read false.

An administrator prepares the database once:

```sql
CREATE ROLE udb_broker LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '<password>';
CREATE DATABASE udb OWNER udb_broker;
\c udb
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS btree_gin;
-- Only when pg_partman is installed on the server:
CREATE SCHEMA partman;
CREATE EXTENSION pg_partman SCHEMA partman;
GRANT USAGE, CREATE ON SCHEMA partman TO udb_broker;
GRANT ALL ON ALL TABLES IN SCHEMA partman TO udb_broker;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA partman TO udb_broker;
GRANT EXECUTE ON ALL PROCEDURES IN SCHEMA partman TO udb_broker;
```

Create any other extension your protos declare (for example `vector` or
`postgis`) the same way. Publications and replication slots are not needed.

Rules:

- Never give the role `BYPASSRLS`, and never set `app.platform_admin` with
  `ALTER ROLE` or `ALTER DATABASE`: every tenant query would then see every
  tenant. The broker sets it itself, per transaction or on its identity pool.
- An owner is filtered only by tables that force row security. A table that only
  enables it does not restrict the owner.
- `udb_authn`, `udb_authz` and `udb_idp` tables may be forced; see below.
- A forced table of your own needs the `app.platform_admin` clause in its
  policy if tenant purge, tenant backup or online compaction must work on it.
  Without it they refuse and name the table.
- A custom setting is not a boundary against someone who can run arbitrary SQL
  as a role the policy applies to. Do not give such access to the broker's role.

### Forcing row security on identity tables

UDB does not force row security on its identity tables, but you may:

```sql
ALTER TABLE udb_authn.users FORCE ROW LEVEL SECURITY;
```

Restart the broker afterwards. Sign-in, sessions, keys and authorization look
rows up before any tenant is known, so when row security filters the broker's
role on any table of those schemas, the identity services get their own
connection pool whose sessions carry `app.platform_admin`. The data plane never
uses that pool: it still sees only what its tenant setting allows. `udb doctor`
prints `Identity pool : OK` when it is in use.

The pool doubles the identity connections a broker may open, so size
`max_connections` for it. It needs a direct connection or session pooling. A
transaction-pooling proxy loses the session setting or hands it to another
client; the broker checks for this and refuses to start.

### Moving a live database off a superuser

The initial superuser cannot be demoted, and `REASSIGN OWNED BY postgres` fails:
"cannot reassign ownership of objects ... required by the database system". So a
new role is created and the owner is changed object by object. No row is copied
or rewritten; only catalog entries change.

**What is offline.** Stop every broker of this database first and start them
again with the new DSN afterwards. The move is one transaction that holds an
exclusive lock on each object it changes until it commits, so any other reader
of those tables waits too. Its duration grows with the number of objects, not
with the number of rows. With thousands of tables and partitions it can stop
with "out of shared memory"; nothing is changed then, so raise
`max_locks_per_transaction` and run it again. Take a backup first
(`udb db backup-drill` proves one).

1. Create the role, as the superuser:

<!-- owner-role-create -->
```sql
CREATE ROLE udb_broker LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '<password>';
```

2. Save this as `move.sql` and run it as the superuser, connected to the broker's
   database: `psql -v ON_ERROR_STOP=1 -d udb -f move.sql`. It moves what the old
   owner holds (the database, schemas, tables, partitions, views, sequences,
   functions, types and publications), repeats the old owner's default
   privileges for the new role, and grants the use of pg_partman. Extensions and
   their objects stay with the superuser.

<!-- owner-role-move -->
```sql
BEGIN;
SET LOCAL udb_move.old_owner = '';            -- empty: the role running this
SET LOCAL udb_move.new_owner = 'udb_broker';
DO $move$
DECLARE
  old_owner text := COALESCE(NULLIF(current_setting('udb_move.old_owner'), ''), current_user);
  new_owner text := current_setting('udb_move.new_owner');
  old_oid oid;
  new_oid oid;
  item record;
BEGIN
  SELECT oid INTO STRICT old_oid FROM pg_roles WHERE rolname = old_owner;
  SELECT oid INTO STRICT new_oid FROM pg_roles WHERE rolname = new_owner;
  IF old_oid = new_oid THEN
    RAISE EXCEPTION 'udb_move.old_owner and udb_move.new_owner are both %', new_owner;
  END IF;

  IF EXISTS (SELECT 1 FROM pg_database WHERE datname = current_database() AND datdba = old_oid) THEN
    EXECUTE format('ALTER DATABASE %I OWNER TO %I', current_database(), new_owner);
  END IF;

  FOR item IN
    SELECT nspname FROM pg_namespace
     WHERE nspowner = old_oid AND nspname !~ '^pg_' AND nspname <> 'information_schema'
  LOOP
    EXECUTE format('ALTER SCHEMA %I OWNER TO %I', item.nspname, new_owner);
  END LOOP;

  -- A sequence a column owns follows its table and cannot be altered by itself.
  FOR item IN
    SELECT c.oid::regclass AS name,
           CASE c.relkind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW'
                          WHEN 'f' THEN 'FOREIGN TABLE' WHEN 'S' THEN 'SEQUENCE'
                          ELSE 'TABLE' END AS kind
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relowner = old_oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
       AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
       AND NOT EXISTS (SELECT 1 FROM pg_depend d
                        WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid
                          AND (d.deptype = 'e' OR (c.relkind = 'S' AND d.deptype IN ('a', 'i'))))
  LOOP
    EXECUTE format('ALTER %s %s OWNER TO %I', item.kind, item.name, new_owner);
  END LOOP;

  FOR item IN
    SELECT p.oid::regprocedure AS name
      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE p.proowner = old_oid
       AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
       AND NOT EXISTS (SELECT 1 FROM pg_depend d
                        WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid
                          AND d.deptype IN ('e', 'i'))
  LOOP
    EXECUTE format('ALTER ROUTINE %s OWNER TO %I', item.name, new_owner);
  END LOOP;

  FOR item IN
    SELECT t.oid::regtype AS name
      FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
     WHERE t.typowner = old_oid AND t.typtype IN ('c', 'd', 'e', 'r')
       AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
       AND (t.typrelid = 0 OR (SELECT relkind FROM pg_class WHERE oid = t.typrelid) = 'c')
       AND NOT EXISTS (SELECT 1 FROM pg_depend d
                        WHERE d.classid = 'pg_type'::regclass AND d.objid = t.oid
                          AND d.deptype = 'e')
  LOOP
    EXECUTE format('ALTER TYPE %s OWNER TO %I', item.name, new_owner);
  END LOOP;

  FOR item IN SELECT pubname FROM pg_publication WHERE pubowner = old_oid AND NOT puballtables
  LOOP
    EXECUTE format('ALTER PUBLICATION %I OWNER TO %I', item.pubname, new_owner);
  END LOOP;

  -- Default privileges belong to the role that creates an object.
  FOR item IN
    SELECT d.defaclnamespace AS namespace,
           CASE d.defaclobjtype WHEN 'r' THEN 'TABLES' WHEN 'S' THEN 'SEQUENCES'
                                WHEN 'f' THEN 'FUNCTIONS' WHEN 'T' THEN 'TYPES'
                                ELSE 'SCHEMAS' END AS what,
           a.privilege_type AS privilege, a.grantee, a.is_grantable
      FROM pg_default_acl d CROSS JOIN LATERAL aclexplode(d.defaclacl) a
     WHERE d.defaclrole = old_oid AND d.defaclobjtype IN ('r', 'S', 'f', 'T', 'n')
       AND a.grantee <> old_oid AND a.grantee <> new_oid
  LOOP
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I %s GRANT %s ON %s TO %s %s',
      new_owner,
      CASE WHEN item.namespace = 0 THEN ''
           ELSE format('IN SCHEMA %I', (SELECT nspname FROM pg_namespace WHERE oid = item.namespace)) END,
      item.privilege, item.what,
      CASE WHEN item.grantee = 0 THEN 'PUBLIC'
           ELSE (SELECT quote_ident(rolname) FROM pg_roles WHERE oid = item.grantee) END,
      CASE WHEN item.is_grantable THEN 'WITH GRANT OPTION' ELSE '' END);
  END LOOP;

  -- pg_partman stays the superuser's; the broker creates and maintains partitions with it.
  FOR item IN
    SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
     WHERE e.extname = 'pg_partman'
  LOOP
    EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO %I', item.nspname, new_owner);
  END LOOP;
  FOR item IN
    SELECT d.classid, d.objid
      FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
     WHERE d.refclassid = 'pg_extension'::regclass AND e.extname = 'pg_partman'
       AND d.deptype = 'e' AND d.classid IN ('pg_class'::regclass, 'pg_proc'::regclass)
  LOOP
    IF item.classid = 'pg_proc'::regclass THEN
      EXECUTE format('GRANT EXECUTE ON ROUTINE %s TO %I', item.objid::regprocedure, new_owner);
    ELSIF EXISTS (SELECT 1 FROM pg_class WHERE oid = item.objid AND relkind IN ('r', 'p', 'v')) THEN
      EXECUTE format('GRANT ALL ON TABLE %s TO %I', item.objid::regclass, new_owner);
    END IF;
  END LOOP;
END
$move$;
COMMIT;
```

3. Check that nothing is left with the old owner. This returns no row:

<!-- owner-role-check -->
```sql
SELECT 'relation' AS kind, c.oid::regclass::text AS name
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relowner = 'postgres'::regrole AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
   AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass
                    AND d.objid = c.oid AND d.deptype = 'e')
UNION ALL
SELECT 'schema', nspname::text FROM pg_namespace
 WHERE nspowner = 'postgres'::regrole AND nspname !~ '^pg_' AND nspname <> 'information_schema'
UNION ALL
SELECT 'routine', p.oid::regprocedure::text
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE p.proowner = 'postgres'::regrole
   AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass
                    AND d.objid = p.oid AND d.deptype IN ('e', 'i'))
UNION ALL
SELECT 'database', datname::text FROM pg_database
 WHERE datname = current_database() AND datdba = 'postgres'::regrole;
```

4. Before starting the brokers, with the new DSN (`postgres://udb_broker:...`):
   `udb upgrade can-start` (the version and protos you run), `udb doctor` (the
   role reads neither superuser nor `BYPASSRLS`) and `udb db check-isolation`.

What the move does not carry over: settings made with `ALTER ROLE postgres SET
...` (repeat them for the new role, but never `app.platform_admin`),
`pg_hba.conf` entries, event triggers and subscriptions (only a superuser may
own them), large objects, and owned collations or text search objects, which
UDB does not create. For Vault dynamic credentials also give the role
`CREATEROLE` and the grants `udb db prepare-sql` prints, and `ADMIN OPTION` on
the roles the broker created earlier.

**The way back.** Start the brokers with the old DSN again: the superuser can use
everything, whoever owns it. To give the ownership back as well, stop the
brokers and run `move.sql` with `udb_move.old_owner = 'udb_broker'` and
`udb_move.new_owner = 'postgres'`.

### Checking tenant isolation

`udb db check-isolation --dsn <dsn> --proto <dir>` proves against a live database
that one tenant cannot read, change or delete another tenant's rows. It checks
the database and not a running broker: row security is what holds when a query
forgets its tenant filter, and only a database connection can attempt a write and
take it back. Connect as the role the queries run as; a superuser or `BYPASSRLS`
role is refused, because no policy applies to it.

Everything happens in one transaction that is rolled back. For each table the
protos declare with a tenant column (and any other table with a `tenant_id`
column, and each partition) it finds a tenant B whose rows are visible as B, then
reads, updates and deletes them as tenant A. A table with its own `UPDATE` or
`DELETE` policy is also written without a `WHERE` clause, since PostgreSQL does
not apply the read policy to such a statement; tables over `--blind-max-mb`
(64) are reported instead. It takes row locks until the rollback and fires the
tables' triggers; a sequence a trigger uses stays advanced.

It exits 1 and names each table that leaks, and lists every table it could not
check: an empty table, a tenant it cannot find (pass `--tenant-b` and
`--project-b`), or one of UDB's own tables that does not force row security. It
exits 2 when it could not run or checked nothing. In CI, run it against a
database that holds rows of at least one tenant.

### Backing up the database

`pg_dump` as the broker's role stops with "query would be affected by row-level
security policy". Do not add `--enable-row-security`: it succeeds and leaves
rows out. Run database backups as a separate role that reads everything:

```sql
CREATE ROLE udb_backup LOGIN BYPASSRLS PASSWORD '<password>';
GRANT pg_read_all_data TO udb_backup;
```

Roles and grants are not part of `pg_dump`; save them with
`pg_dumpall --globals-only`. UDB's tenant backup below is not a database backup.

### Proving a backup

A backup that was never restored is a guess. `udb db backup-drill` takes one,
restores it and compares:

```bash
udb db backup-drill --dsn postgres://udb_backup:...@db/udb \
  --target-server postgres://postgres:...@scratch-db/postgres
```

It reads the source in one `REPEATABLE READ READ ONLY` snapshot that `pg_dump`
shares, so a database in use still compares exactly, and never writes to it. It
creates a new database on the target server (`--database` names it; an existing
one is refused), restores with `pg_restore`, compares the row count and a
checksum of the rows of every table, prints the time of each step, and drops what
it created, also when a step fails. `--json` gives the same report as JSON. Exit
codes: 0 the backup restores, 1 it does not or a table differs, 2 inputs missing.

Both roles must read every row. It needs `pg_dump` and `pg_restore` of the
server's version or newer, and room for the dump and for a second copy of the database. It
proves the dump it takes itself, not the files another tool wrote, and it covers
PostgreSQL only: not roles, object storage or other backends.

## Backup And Recovery

Back up the canonical store that owns UDB system state for your deployment. Make
sure that backup includes:

- catalog versions and project bindings;
- migration run and operation ledgers;
- native auth/authz/tenant/storage/asset/WebRTC state;
- CDC outbox, offsets, DLQ, and topic policy state;
- saga and projection task state;
- audit/event retention stores.

The actual file bytes live in object storage, not in that store. Back up object
metadata and object storage under the same retention policy, so that when you
restore, metadata and bytes come back together and stay consistent.

`BackupService` resolves the active project catalog and exactly one canonical
PostgreSQL write instance at operation start. It exports tenant tables inside
one `REPEATABLE READ READ ONLY` transaction and records the project, catalog
checksum, instance, snapshot/WAL provenance, destination, manifest key, and
checksums in durable run metadata. A project that spans multiple canonical
PostgreSQL instances is refused until a coordinated snapshot protocol exists;
do not describe that topology as an atomic backup.

Restore and retention must follow the immutable run metadata, never current
process defaults. Restore preflights project, catalog, and instance compatibility
before writing. Retention stops at the first provider error, preserves the
manifest and run journal for retry, and deletes the manifest only after every
referenced table artifact has been removed and verified.

### Backing up shared tables

A tenant backup (`StartTenantBackup`) copies one tenant's rows. Shared (global)
tables, the ones declared with tenant isolation `none`, `global`, `disabled` or
`off` and no tenant column, belong to no tenant, so a tenant backup lists them
under `excluded` and never copies them. Back them up separately, as a platform
admin, with the shared scope:

```json
{ "tenant_id": "<your admin tenant>", "scope": "BACKUP_SCOPE_SHARED",
  "object_backend": "minio", "object_bucket": "udb-backups" }
```

- **Who:** only a platform admin (`udb:platform_admin`). `udb:global:write` lets
  a loader write shared rows, but not copy or replace all of them. Anyone else
  gets `PERMISSION_DENIED` (`shared_backup_platform_admin_required`).
- **What:** every row of every shared table in the project's active catalog.
  Tenant tables are listed under `excluded`, with the reason.
- **How:** the same pipeline as a tenant backup: one read-only snapshot,
  encrypted files per table with checksums, a manifest, object storage under
  `backups/shared/...`, and a run in the journal. The run is recorded under the
  `tenant_id` you sent. `ListBackups` and `GetBackup` show it with
  `scope: BACKUP_SCOPE_SHARED` and `source_tenant_id: "*shared*"`.

To restore, call `RestoreTenant` with `scope: BACKUP_SCOPE_SHARED`,
`source_tenant_id` set to the tenant the backup was recorded under, the
`backup_id` and a `confirmation_token`. Leave `target_tenant_id` and
`allow_cross_tenant` empty: shared rows go back into the shared tables, not
into a tenant.

A shared restore refuses to run while any shared table still holds rows, just
as a tenant restore refuses a tenant that already has data. The error names the
tables. Clear them first (or restore into a fresh database). A shared backup can
only be restored with the shared scope, and a tenant backup only with the
tenant scope.

Retention: shared runs are journaled under the tenant you sent, so that
tenant's backup policy also prunes them. Scheduled backups never take the
shared scope; run shared backups from your own schedule.

## Load And Soak

Load tests only mean something if they hit the real broker path — the shipped
request pipeline, not isolated helper functions. These profiles each stress a
different part of that path:

| Profile | Goal |
|---|---|
| `read-heavy` | steady relational/document/vector reads |
| `write-heavy` | mutation latency, audit, and CDC behavior |
| `mixed-projection` | canonical writes plus projection/search refresh |
| `tenant-noisy-neighbor` | admission and fairness under one busy tenant |
| `backend-outage` | degraded backend behavior and refusal paths |
| `reload-during-traffic` | catalog/config reload behavior |
| `multi-project-smoke` | independent project routing through one broker |

A local run looks like this:

```bash
UDB_HOST=localhost:50051 CONCURRENCY=50 TOTAL_REQUESTS=10000 PROFILE=read-heavy ./scripts/load_test.sh
```

There are load helpers for the native services too:

```bash
./scripts/auth-load-test.sh
./scripts/native-load-test.sh
```

## Performance Baseline

Any performance claim should come with a measured before-and-after number, not a
hunch. The benchmark suite covers both CPU hot paths and live backend execution
paths:

```bash
python data/gen_bench_data.py --target-mb 512
cargo bench --features bench-internals --bench hotpath_bench
UDB_BENCH_LIVE=1 cargo bench --features bench-internals --bench live_backends_bench
python scripts/bench_snapshot.py --label "release-0.6.33"
```

Once you record a snapshot, its history is kept under `bench-history/`, and the
raw Criterion output lands under `target/criterion/`.

## Password CPU budget

Password hashes and verification run on Tokio blocking workers behind one shared
admission semaphore. Its default concurrency is the detected available CPU count
minus one, with a minimum of one. Detection happens once. Set
`UDB_PASSWORD_KDF_MAX_CONCURRENCY` to a positive integer to lower that budget;
values above the detected budget do not increase it. Invalid values refuse
password operations with a typed internal error.

Each Argon2id hash holds about 19 MiB. When the process runs under a cgroup
memory limit (`memory.max`, or v1 `memory.limit_in_bytes`) and no cap is set,
the default is also lowered so concurrent hashes fit in a quarter of that limit
(at least one), and the broker logs a startup warning naming
`UDB_PASSWORD_KDF_MAX_CONCURRENCY`. It also warns when the limit is under
512 MiB, and when an explicit cap exceeds the quarter-of-memory budget.

Available parallelism estimates affinity and container CPU limits where the host
exposes them. It does not measure VM steal or changing host contention. On a
throttled host, lower the operator cap and compare concurrent login/read latency
with CPU steal and quota measurements. Request cancellation releases queued work;
already running hashes retain their admission slot until computation finishes.

## Validation

These run quickly and catch most regressions before they leave your machine:

```bash
cargo test --lib
buf lint
buf build
node scripts/check-versions.mjs
node sdk-conformance/run.mjs
```

The heavier checks — live backends, high availability, and load — need matching
infrastructure, so run them in an environment that mirrors your production
topology rather than a laptop.

Before you call a release ready, gather evidence: the SDK conformance runner
(`sdk-conformance/run.mjs`), native-service load coverage
(`scripts/native-load-test.sh` or `scripts/native-load-test.ps1`), a multi-node
broker exercise, and compliance-mode checks that confirm audit, method security,
and redaction all behave.

## Reviewed catalog transitions

A `backward` catalog transition may contain operations classified `RequiresReview`.
Use `udb catalog transition` with the matching broker/CLI release to review an
immutable candidate **before staging**. Ordinary `catalog stage` and `activate`
retain their compatibility checks. Blocked or data-destructive changes cannot use
this workflow.

Every start runs the startup migration. With `UDB_MIGRATE_ENABLED=true` (the default),
safe changes apply on their own, and changes that need review apply only with an
approval plan. With `UDB_MIGRATE_ENABLED=false`, a start applies no change to the
project's own schemas unless the approval plan in `UDB_MIGRATION_APPROVAL_PLAN` covers
it, and refuses to start while one is pending, naming the changes. UDB's own system and
native-service tables still migrate, because the broker cannot run without them. Set
`UDB_STARTUP_DRY_RUN=true` to start without executing any schema change at all.

When a startup migration (with an approval plan) has
already applied the changes, only the catalog is behind. For changes that need no review,
use `udb catalog stage` and `udb catalog activate`, which run no DDL. When `stage` answers
that the ACTIVE catalog is behind the live schema, for example by removed row policies, use
`udb catalog transition`: `plan`, `approve`, `apply`, then stage and activate with its run.
`apply` first compares the tables with the catalog. Where they already match it runs
nothing and records that it verified them.

A reviewed transition takes new tables, columns, defaults, `NOT NULL`, unique rules, foreign
keys, indexes, `CHECK` rules, enum values, triggers, row policies, and turning row security
on. It refuses a change that can lose data, turning row security (or `FORCE`) off, a change
of the isolation settings, and a change of the partitioning. Use a startup migration for
those. When the tables do not match after `apply`, the refusal names the table and what
differs.

To see what a staged catalog changes before you activate it, run
`udb catalog diff --project <id> --catalog-id <id>`. It compares the stored catalog with
the ACTIVE one (or with `--against <id>`) and lists each operation: add, drop or alter,
the table and column, and its safety class. It then says whether `udb catalog activate`
would accept the catalog now, and why not. `--json` prints the same as JSON. The command
only reads; it exits 0 when it could compare, whatever the answer is. `udb catalog stage`
prints the same counts as `operation_counts`.

The source path of each entity is stored relative to the proto root, so it does not matter
whether the root is given as `proto`, `./proto` or `/srv/app/proto`. Catalogs stored by an
earlier release may still have the root in the path. They stay valid, and the path is never an
operation in a diff.

To go back to a catalog that was ACTIVE before, run
`udb catalog rollback --project <id> --catalog-id <id> --reason <text>`, or call
`RollbackCatalog` with a new `idempotency_key`. `udb catalog activate` takes only a staged
catalog. A rollback changes which catalog the brokers serve; it does not undo table
changes. A later catalog that only added tables or columns can be left. A rollback past an
incompatible change, such as a new column type, is refused. Keep the newer protos mounted on
the broker after a rollback: at startup it compares the mounted protos with the last
migration, and refuses to start when they lack a table that migration created. Check the result
with `udb catalog status --project <id>`.

`udb up --project PROJECT --tenant TENANT` drives this whole sequence. When the
ACTIVE catalog differs from the protos it runs `status` and `plan` (with an
idempotency key derived from the ACTIVE catalog and the target, so re-running
replays the same broker run), prints the operations and the review command, and
stops with exit code 3 and `Next: udb up … --approve RUN_ID`. Rerun with that
flag after reviewing to approve, apply, stage and activate; at a terminal you
can confirm instead. `--yes` never approves a reviewed plan. Approving needs a platform
admin, which the first admin of a tenant is not: make that account on its own with
`udb auth bootstrap user --platform-admin ...`. The response files
are kept under `.udb/transitions/`, and an existing file means its step is done.
The manual steps below are what it runs.

Set `UDB_AUTH_TOKEN` (or `UDB_BEARER_TOKEN`) to an authorized operator bearer,
`UDB_TENANT_ID` to its tenant and `UDB_GRPC_TARGET` to its project broker. For an
HTTPS endpoint, pass `--tls-ca` (or set `UDB_TLS_CA_FILE`) with the trusted CA file, and
`--tls-cert` / `--tls-key` when the broker requires a client certificate. The broker verifies
the actual actor, tenant, project and permissions. Every mutation needs its own
stable `--idempotency-key`; retries of that same request reuse the same key.

1. Discover the current durable ACTIVE catalog with
   `udb catalog transition status --project PROJECT`. Retain its `catalog_id` and
   `manifest_integrity_sha256`. The latter is the stored **outer integrity hash**;
   `checksum_sha256` is a different selector and cannot substitute for it.
2. Plan the exact generated candidate:
   `udb catalog transition plan --project PROJECT --manifest candidate.json --expected-active-catalog-id ACTIVE_ID --expected-active-manifest-integrity-sha256 OUTER_HASH --idempotency-key PLAN_KEY --out plan.json`.
   The broker stores the candidate, original ACTIVE binding, complete operation
   hash and reviewed fingerprint set. It does not require a staged target.
3. Read what it does: `udb catalog show-plan --run RUN_ID` (on a host that reaches the
   database) prints every change with its safety class and the exact SQL. For a dropped
   row policy it names the policies the table keeps. Then authorize that exact plan:
   `udb catalog transition approve --project PROJECT --plan plan.json --idempotency-key APPROVAL_KEY --out approval.json`.
   The broker persists approval from the verified actor. The opaque approval
   token is written to a new file with Unix mode `0600`; stdout omits it.
4. Apply or verify the real routed PostgreSQL target:
   `udb catalog transition apply --project PROJECT --approval approval.json --idempotency-key APPLY_KEY`.
   Continue only after the native run reaches `COMPLETED`. Actual broker DDL
   records `APPLIED`; an already-applied exact target records `VERIFIED` after
   native shape verification. A filesystem receipt cannot authorize either.
5. Stage the same immutable candidate with that run reference:
   `udb catalog transition stage --project PROJECT --manifest candidate.json --run-id RUN_ID --idempotency-key STAGE_KEY`.
   Retain the returned staged `catalog_id`.
6. Activate that exact staged catalog:
   `udb catalog transition activate --project PROJECT --catalog-id STAGED_ID --run-id RUN_ID --idempotency-key ACTIVATE_KEY`.
   Inspect the durable run with
   `udb catalog transition status --project PROJECT --run-id RUN_ID`.

The broker checks native approval and application evidence under the project
lock at staging and activation. Missing or foreign evidence, changed candidate
content, incomplete/failed application, altered target authority, or a changed
ACTIVE base are refused. After a base change, create and review a new plan;
reusing the old receipt cannot establish authority. Restart/retry consumes the
durable run and its verified native target receipts, preserving transactional
audit and idempotency.

The initial reviewed application path supports transactional PostgreSQL schema,
table and column changes, existing-table foreign-key additions, nullable
widening and plain-index changes, plus retention-class metadata changes.
Partial indexes require native PostgreSQL predicate verification. Concurrent or
expression indexes, custom operator classes/parameters, unsupported physical
objects and other table-security changes are refused until their application
and verification paths exist. Keep approval files private and retain the exact
candidate and plan for release review. Response files cache server evidence;
they are not canonical stores.

### Restoring cleared transition receipts

Every start re-proves the active reviewed transition from its receipts in
`public.schema_migrations`. When they are gone the broker refuses to start with
"native target/application receipt is incomplete or mismatched". Rebuild them:

```bash
udb catalog restore-receipts --run RUN_ID [--dsn "$UDB_PG_DSN"]
```

It regenerates each receipt from the transition's stored plan and keeps them only
if they reproduce the stored application evidence, which commits to every filename
and checksum. Otherwise it writes nothing. Find the run id in
`udb_system.udb_catalog_reviewed_transitions`.

### Moving a transition to a restored or relocated database

A reviewed transition is bound to its routing and to the database's UDB identity: one
row in `udb_system.udb_database_identity`, created on first use, that travels with the
data. A recreated Postgres container, a new server address, a restore of the same data
(under any database name) and a rotated login role all keep the binding, and the broker
starts. A different database is refused with "routed native target authority changed".

A transition bound by an earlier release (to the server address) is moved to the
identity by the first start whose address still matches. A copy taken before that, for
example a rehearsal clone of a database that has not run this release yet, still
refuses. Move the transition on the copy:

```bash
udb catalog rebind-target --run RUN_ID --actor OPERATOR --reason "rehearsal copy" [--dsn "$UDB_PG_DSN"]
```

It moves the transition when the copy proves it holds the transition's application: its
receipts in `public.schema_migrations` reproduce the stored evidence, the same proof
every start makes, so it works after later changes moved the schema on. When the
receipts are gone it falls back to comparing the transition's reviewed schema. It
records who moved it, why, and from which identity in
`udb_system.udb_catalog_reviewed_target_rebinds`, and otherwise writes nothing. Run it
with the broker's own settings and network, so the database answers as it does to the
broker. Run it once for each applied transition (find them in
`udb_system.udb_catalog_reviewed_transitions`).
