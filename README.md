<p align="center">
  <img src="docs/assets/udb_logo.svg" alt="UDB logo" width="160">
</p>

<h1 align="center">Universal Data Broker</h1>

<p align="center">
  <strong>UDB :: Universal Data Broker</strong><br>
  <sub>gRPC data plane | native control plane | tenant/project scope guard<br>crate v0.6.34 | protocol v1.0.0</sub>
</p>

<p align="center">
  <a href="Cargo.toml"><img alt="Rust 2024" src="https://img.shields.io/badge/Rust-2024-b7410e?logo=rust&logoColor=white"></a>
  <a href="proto/README.md"><img alt="gRPC + Protobuf" src="https://img.shields.io/badge/API-gRPC%20%2B%20Protobuf-2563eb?logo=grpc&logoColor=white"></a>
  <a href="sdk/UDB_PROTOCOL_VERSION"><img alt="Protocol 1.0.0" src="https://img.shields.io/badge/protocol-1.0.0-059669"></a>
  <a href="#sdks"><img alt="SDKs" src="https://img.shields.io/badge/SDKs-Go%20%C2%B7%20Python%20%C2%B7%20TypeScript%20%C2%B7%20Java%20%C2%B7%20C%23%20%C2%B7%20PHP%20%C2%B7%20Rust-334155"></a>
  <a href="LICENSE"><img alt="License MIT" src="https://img.shields.io/badge/license-MIT-555"></a>
</p>

UDB is a server that stands between your application and your databases.
You describe your data in `.proto` files, and UDB creates the tables and gives you
one gRPC API (and seven SDKs) to read and write them, with each tenant seeing only
its own rows. The same server also provides the parts most applications need
around the data: sign-in, permissions, files, secrets, scheduled jobs, events and
video calls.

<p align="center">
  <img src="docs/assets/architecture-pipeline.svg" alt="UDB architecture pipeline from proto files to catalog generation, runtime authorization, routing, and backend execution" width="940">
</p>

## Quick start

You need the `udb` command. You do not need Docker or an installed PostgreSQL.

```bash
# Get the command: a release binary from the GitHub releases page, or the Go launcher.
go install github.com/fahara02/udb/sdk/go/cmd/udb@latest

# Terminal 1: a local PostgreSQL and a broker. Leave it running.
mkdir my-app && cd my-app
udb dev up --embedded

# Terminal 2, in the same folder: add UDB's annotation protos to ./proto.
udb proto export --fmt
```

The first start downloads PostgreSQL once. It prints the password of the user
`admin` of the tenant `dev`, and saves it in `.udb/dev/bootstrap.json`.

Next, write a message such as this one in `proto/billing/v1/invoice.proto`:

```proto
syntax = "proto3";
package billing.v1;

import "udb/core/common/v1/db.proto";

message Invoice {
  option (udb.core.common.v1.table) = {
    schema_name: "billing"
    table_name: "invoices"
    is_table: true
  };

  string invoice_id = 1 [(udb.core.common.v1.column) = {
    column_name: "invoice_id" sql_type: "UUID" primary_key: true
  }];
  string tenant_id = 2 [(udb.core.common.v1.column) = {
    column_name: "tenant_id" sql_type: "UUID" tenant_column: true not_null: true
  }];
  int64 amount_cents = 3 [(udb.core.common.v1.column) = {
    column_name: "amount_cents" sql_type: "BIGINT" not_null: true
  }];
}
```

Check it with `udb lint --human`, then stop the broker (Ctrl-C) and run
`udb dev up --embedded` again to create the table.
**[First project](docs/first-project.md)** continues from here: permissions, the
first write and read from code, and the errors you may meet.

## What is inside

| Part | What you get |
|---|---|
| Data API | Select, upsert, delete, transactions, change events, and schema changes, on port `50051` |
| Native services | Sign-in, permissions, API keys, tenants, files, vault, jobs, calls and more, on port `50061` |
| Schema | Tables, row security and migrations generated from your `.proto` files |
| Databases | `postgres`, `mysql`, `sqlite`, `sqlserver`, `clickhouse`, `redis`, `memcached`, `qdrant`, `weaviate`, `pinecone`, `minio`, `s3`, `azureblob`, `gcs`, `mongodb`, `elasticsearch`, `neo4j`, `cassandra`. PostgreSQL is required. Run `udb compat-matrix` to see what each supports |
| SDKs | Go, Python, TypeScript, Java, C#, PHP/Laravel, Rust, generated from the same protos |
| CLI | `udb`: [all commands](docs/cli/README.md) |

## Where to go next

| I want to | Read |
|---|---|
| Build a first project | [docs/first-project.md](docs/first-project.md) |
| Change a model that already has data | [docs/schema-change.md](docs/schema-change.md) |
| Give a backend service its own account | [docs/service-accounts.md](docs/service-accounts.md) |
| Upload and download files | [docs/files.md](docs/files.md) |
| Add audio and video calls | [docs/calls.md](docs/calls.md) |
| Keep secrets and keys | [docs/vault.md](docs/vault.md) |
| Back up and restore | [docs/backup.md](docs/backup.md) |
| Stop running as a database superuser | [docs/superuser-move.md](docs/superuser-move.md) |
| Know which settings a feature needs | [docs/settings-by-feature.md](docs/settings-by-feature.md) |
| Run it in production | [docs/operations.md](docs/operations.md) |
| See everything | [docs/README.md](docs/README.md) |

## Service counts

These counts are generated from the service descriptors. `udb native docs` writes
them and also [docs/generated/native-services.md](docs/generated/native-services.md),
which lists every RPC with its scope and accepted credentials.

<!-- BEGIN GENERATED:services -->
| Area | Surface |
|---|---|
| Data plane | 87 `DataBroker` RPCs |
| Native control plane | 28 services, 362 RPCs |

Per-service RPC counts (native control plane):

| Service | RPCs |
|---|---|
| `analytics` | 7 |
| `apikey` | 9 |
| `asset` | 8 |
| `authn` | 90 |
| `authz` | 41 |
| `backup` | 8 |
| `cache` | 8 |
| `config` | 5 |
| `control` | 6 |
| `embedding` | 19 |
| `idp` | 27 |
| `livequery` | 1 |
| `lock` | 5 |
| `messaging` | 15 |
| `metering` | 6 |
| `notification` | 12 |
| `scheduler` | 6 |
| `search` | 5 |
| `storage` | 10 |
| `tenant` | 8 |
| `vault` | 27 |
| `webhook` | 6 |
| `webrtc_peer` | 8 |
| `webrtc_room` | 13 |
| `webrtc_signaling` | 1 |
| `webrtc_track` | 4 |
| `webrtc_turn` | 1 |
| `workflow` | 6 |
<!-- END GENERATED:services -->

| Area | Surface |
|---|---|
| Release | crate/SDK version `0.6.34`, wire protocol `1.0.0` |

## SDKs

| Language | Install |
|---|---|
| Go | `go get github.com/fahara02/udb/sdk/go@v0.6.34` |
| Python | `pip install udb-client==0.6.34` |
| TypeScript / Node | `npm i @udb_plus/sdk@0.6.34` |
| PHP / Laravel | `composer require fahara02/udb-laravel:^0.6.34` |
| C# | `dotnet add package Udb.Client --version 0.6.34` |
| Rust | `cargo add udb-client` |
| Java | `io.github.fahara02:udb-java-client` (`0.6.34` target; build from checkout until publishing lands) |

Start here: [sdk/README.md](sdk/README.md).

## Examples

| Example | Shows |
|---|---|
| [examples/go_enterprise](examples/go_enterprise), [python_enterprise](examples/python_enterprise), [ts_enterprise](examples/ts_enterprise) | Sign-in, tenant-scoped create, read, update and delete |
| [examples/schema_change](examples/schema_change) | Adding, removing and renaming fields on a table with rows |
| [examples/csharp_quickstart](examples/csharp_quickstart/README.md) | C#: one proto generates tables, configuration and classes |
| [examples/php_quickstart](examples/php_quickstart/README.md) | PHP: CRUD, authorization scopes and relationships |
| [examples/go_arbitary_project](examples/go_arbitary_project/README.md), [python_arbitary_project](examples/python_arbitary_project/README.md), [php_arbitary_project](examples/php_arbitary_project/README.md) | An application with its own protos |
| [examples/native-services](examples/native-services/README.md) | Sign-in, authorization and API keys |
| [examples/multi_project](examples/multi_project/README.md) | One broker serving several projects |
| [examples/toy_backend_plugin](examples/toy_backend_plugin/README.md) | A small backend plugin |

## Development

```bash
cargo test --lib
buf lint
buf build
node scripts/check-versions.mjs
node sdk-conformance/run.mjs      # SDK conformance
```

Tests against live databases are described in [TESTING.md](TESTING.md) and
[docs/testing.md](docs/testing.md). Versions: [VERSIONING.md](VERSIONING.md).

## License

MIT. See [LICENSE](LICENSE).
