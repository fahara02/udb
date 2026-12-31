<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# SDK & native

[All commands](README.md)

## udb proto export

Vendor UDB's annotation protos so app protos can import udb/core/common/v1/db.proto.

**Effect:** Writes the annotation protos into the output folder.

```text
udb proto export --out <dir> [--no-buf-yaml] [--yes] [--fmt]
```

```text
Sibling verb: `udb proto fmt [<dir>] [--check]` re-wraps long UDB field
  annotations onto one physical line (narrower than `buf format`).
```

## udb sdk generate

Generate/refresh a language SDK from the embedded RPC manifest + templates.

**Effect:** Writes the generated SDK files; nothing with --check.

```text
udb sdk generate --lang <ts|python|go|java|csharp|php|rust|all> [--entities-only] [--out <dir>] [--surface <…>] [--check]
```

```text
--check renders the requested output and exits 1 if any generated file is
  missing or stale, without changing the output tree. Use the same selectors,
  --templates, --project-proto and --go-package as normal generation.
  Sibling verbs: `udb sdk manifest` (dump the RPC surface as JSON),
  `udb sdk list-langs` (available template dirs).
```

## udb native list

Inspect the descriptor-derived native-service contract.

**Effect:** Read only.

```text
udb native <list|manifest|docs|lint|contract-diff|contract-baseline> [--json]
```
