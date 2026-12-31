<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Diagnostics

[All commands](README.md)

## udb messaging bench-fixture

Mint the MLS objects the MessagingService benchmark rows need (offline JSON).

**Effect:** Read only. Talks to no broker.

```text
udb messaging bench-fixture --tenant <tenant-id> --subject <subject-id> [--prefix <p>] [--out <path>]
```

```text
  Builds, with the udb-mls client crate, the devices, KeyPackages, groups,
  commit, Welcome and message ciphertext for one tenant and subject. Talks to no
  broker: `setup` lists the requests a benchmark seed sends first, `fixtures`
  the <seed:KEY> values the bench bodies consume. Use the canonical tenant id
  and the subject the benchmark token resolves to.
```

## udb events tail

Print the events on a topic as JSON lines (optionally decoded).

**Effect:** Read only.

```text
udb events tail <topic pattern> [--since <event id>] [--decode] [--max <n>]
```

```text
  Subscribes with PublishCDC on UDB_GRPC_TARGET (bearer in UDB_AUTH_TOKEN) and
  prints one JSON line per event. --decode unwraps the outbox envelope into the
  domain event; --since resumes after an event id; --max stops after n events.
```

## udb resources list

List the collections, graphs, indexes or buckets a backend holds.

**Effect:** Read only.

```text
udb resources list --backend <qdrant|neo4j|elasticsearch|s3|…>
```

```text
  Calls ListResources on the data plane; use it to inspect vector collections
  (--backend qdrant) and graphs (--backend neo4j) the projections created.
```

## udb compat-matrix

Print the authoritative supported proto-annotation matrix as JSON.

**Effect:** Read only.

```text
udb compat-matrix
```

## udb explain

Explain the generated DDL/DSN/policies for a message type.

**Effect:** Read only.

```text
udb explain
```

## udb health-check

Lightweight Docker HEALTHCHECK — exit 0 if healthy.

**Effect:** Read only.

```text
udb health-check
```

## udb tracker-ddl

Emit the migration-ledger table DDL to stdout.

**Effect:** Read only.

```text
udb tracker-ddl
```

## udb config-skeleton

Emit a default MigrationOptions config skeleton as JSON.

**Effect:** Read only.

```text
udb config-skeleton
```
