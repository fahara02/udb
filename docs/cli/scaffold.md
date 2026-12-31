<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Scaffold

[All commands](README.md)

## udb gen calls

Write the client and server files of audio and video calls.

**Effect:** Writes the call files into your project.

```text
udb gen calls [--server go|ts|python|none] [--client react|web|none] [--server-dir <dir>] [--client-dir <dir>] [--package <go package>] [--force]
```

```text
  The client (udb-call.js with types; --client react, the default, adds a hook
  and a view) joins, reconnects and comes back after a reload over routes on
  your own server, so the page never holds a UDB credential. --server writes
  the file that serves those routes; fill in its `authorize`, until then it
  refuses everyone. Files go to ./calls-client and ./calls.
  Running it again updates udb-call.js and keeps the files that are yours to
  change; --force replaces those too. See docs/calls.md.
```

## udb gen edge

Print the proto for an edge table projected as a graph relationship.

**Effect:** Prints the proto. Writes nothing.

```text
udb gen edge <source table> -[REL{prop:type,...}]-> <target table> [--package <pkg>] [--message <Name>]
```

```text
  Emits a message with a UUID key, the tenant column, a foreign key to each
  endpoint and a graph_store declaring the relationship type (REL) and the
  endpoint fields; the listed properties (string, int64, int32, double, bool,
  timestamp) become relationship properties. Example:
    udb gen edge notes -[RELATED{weight:double}]-> notes --package acme.notes.v1
```

## udb init

Project-aware scaffold planner/executor.

**Effect:** Writes the files of the scaffold into the project; nothing with --dry-run.

```text
udb init [--profile <p>] [--backend <b>…] [--native-service <s>…] [--yes] [--dry-run]
```

## udb init-project

Scaffold a minimal project (sample proto, config, DDL, docker-compose).

**Effect:** Writes the files of a small project into this folder.

```text
udb init-project
```

## udb app init

Scaffold an app integration wiring the UdbProject facade.

**Effect:** Writes files into --out.

```text
udb app init --lang <l> --services <s,…> --tenant <t> --project <p> --out <dir>
```

## udb dev up

Start/stop/test the local sandbox: Docker compose, or --embedded with no Docker.

**Effect:** Starts a local database and broker on this machine.

```text
udb dev <up|down|smoke> [<service>] [--yes] | udb dev <up|down> --embedded [--pg-version <v>] [--pg-port <p>]
```

```text
  --embedded downloads a PostgreSQL build for this platform once (sha256-checked,
  cached in ~/.udb/postgresql; UDB_POSTGRES_BINARIES_URL for a mirror), runs a
  private cluster under .udb/dev/, starts `udb serve` against it and, on first
  start, bootstraps tenant `dev` with user `admin` (credentials printed once and
  saved in .udb/dev/bootstrap.json). Without UDB_KAFKA_BROKERS, CDC uses the
  durable PostgreSQL journal and authenticated subscriber streams.
```
