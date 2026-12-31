# Settings by feature

Goal: know which settings a feature needs before you turn it on.

Settings are environment variables. The broker and the CLI also read a `.env`
file from the current folder or a parent folder; a variable already set in the
environment wins. `udb env --profile dev --out .env --dsn <dsn>` writes a new
file with generated secrets, `udb env fill` completes one, and
`udb doctor --enterprise` lists what is missing. The long list is
[`.env.example`](../.env.example).

## Always

| Setting | Default | Without it |
|---|---|---|
| `UDB_PG_DSN` | none | The broker cannot start |
| `UDB_ENCRYPTION_KEY` | none | Encrypted columns and secrets are refused. In production or fail-closed mode the broker does not start |

## Sign-in, sessions and API keys

| Setting | Default | Without it |
|---|---|---|
| `UDB_JWT_PRIVATE_KEY`, `UDB_JWT_PUBLIC_KEY` | none | Sign-in and API-key exchange return no access token |
| `UDB_SESSION_ENABLED` | off | Sign-in fails with "sessions disabled" |
| `UDB_SESSION_HASH_SECRET` | none | Sign-in fails; guests of calls cannot join |
| `UDB_PASSWORD_HASH_SECRET` | the session secret | If both are missing, passwords cannot be created or checked |
| `UDB_API_KEY_HASH_SECRET` | the session secret | If both are missing, API keys cannot be made or checked. Changing the secret in use breaks every API key |
| `UDB_AUTH_GRPC_ADDR` | `127.0.0.1:<data port + 10>` | Other hosts cannot reach sign-in |

## Authorization

| Setting | Default | Meaning |
|---|---|---|
| `UDB_ABAC_DEFAULT_ALLOW` | `false` | Calls with no rule are refused. `true` is for local work only; production refuses it |

## Email and SMS codes

| Setting | Without it |
|---|---|
| `UDB_OTP_DELIVERY_WEBHOOK_URL` (and `UDB_OTP_DELIVERY_AUTH_HEADER`), or `UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON` | Queued messages fail; a call that needs an SMS code fails `sms_delivery_unavailable` |

[Format of a provider](operations.md#delivery-providers).

## Passkeys (WebAuthn)

| Setting | Without it |
|---|---|
| `UDB_WEBAUTHN_RP_ID`, `UDB_WEBAUTHN_ORIGIN` | Passkey calls are refused. In production the origin must be `https` |

## Files and tenant backups

`UDB_MINIO_ENDPOINT`, `UDB_MINIO_ACCESS_KEY`, `UDB_MINIO_SECRET_KEY`,
`UDB_STORAGE_BUCKET` (default `udb-storage`), `UDB_STORAGE_OBJECT_BACKEND`
(default `minio`). Without an object store, uploads get no upload link. Backups
also need the encryption key. See [files.md](files.md).

## Audio and video calls

`UDB_LIVEKIT_URL`, `UDB_LIVEKIT_API_KEY`, `UDB_LIVEKIT_API_SECRET`, and
`UDB_LIVEKIT_PUBLIC_URL` when browsers use another address. `UDB_TURN_URLS` and
`UDB_TURN_SECRET` for your own relay. Without a LiveKit server, joining fails
`SFU_NOT_AVAILABLE`. See [calls.md](calls.md).

## Vault

Secrets and keys need the encryption key. Expiring database logins also need
`UDB_VAULT_DB_ROLES_JSON`; without it they are refused as not configured. See
[vault.md](vault.md).

## Events

| Setting | Without it |
|---|---|
| `UDB_KAFKA_BROKERS` | No publishing to Kafka. `UDB_CDC_ENABLED=true` with `UDB_CDC_JOURNAL_ONLY=true` delivers from the PostgreSQL journal to subscribers (`udb dev up --embedded` sets this) |

## Cache and rate limits

| Setting | Without it |
|---|---|
| `UDB_REDIS_DSN` | `CacheService` has no store. Rate limits count per broker process, so N brokers admit N times the limit |

## Embeddings and vector search

| Setting | Default or need |
|---|---|
| `UDB_EMBEDDING_DEFAULT_VECTOR_BACKEND` | `qdrant`; set `UDB_QDRANT_URL` |
| `UDB_KAFKA_BROKERS` | Needed for the embedding work topic |
| The embedding sidecar | UDB computes no vectors itself. See [sidecars/embedding](../sidecars/embedding/README.md) |
| `UDB_EMBEDDING_RERANK_URL` | Only for reranking; without it a rerank request is refused |

## Server and production

| Setting | Meaning |
|---|---|
| `UDB_ENV=production` | Requires TLS and mutual TLS |
| `UDB_TLS_CERT_PATH`, `UDB_TLS_KEY_PATH`, `UDB_MTLS_CLIENT_CA_PATH` | The certificates |
| `UDB_MIGRATE_ENABLED=false` | A start changes none of your tables without an approved plan ([schema-change.md](schema-change.md)) |
| `UDB_METRICS_ADDR` | Metrics address |

See [enterprise-deployment.md](enterprise-deployment.md).
