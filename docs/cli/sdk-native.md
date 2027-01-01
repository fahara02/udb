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

**Effect:** Writes the generated SDK files (with --per-package also removes generated files of proto packages that have no entity left); nothing with --check.

```text
udb sdk generate --lang <ts|python|go|java|csharp|php|rust|all> [--entities-only] [--per-package [--only <package,…>]] [--out <dir>] [--surface <…>] [--check]
```

```text
--check renders the requested output and exits 1 if any generated file is
  missing or stale, without changing the output tree. Use the same selectors,
  --templates, --project-proto and --go-package as normal generation.
  --per-package (with --project-proto, --lang go, ts or python) writes one entity
  file per proto package, udb_entities_<package>_gen.<ext>, and only the entity
  files. For Go, udb_entities_gen.go then holds what the package files share. The
  output is sorted and has no timestamps. --only regenerates the named packages
  and leaves the other files unchanged; an unknown name is refused.
  Sibling verbs: `udb sdk manifest` (dump the RPC surface as JSON),
  `udb sdk list-langs` (available template dirs).
```

## udb native list

Inspect the descriptor-derived native-service contract.

**Effect:** Read only.

```text
udb native <list|manifest|docs|lint|contract-diff|contract-baseline> [--json]
```
