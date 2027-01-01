# Change a model that has data

Goal: add, remove or rename a field on a table with rows, without losing data.

You need:

- a serving broker;
- an ACTIVE catalog for the project (`udb catalog status --project <id>` exits 3
  when there is none; `udb catalog bootstrap --project <id>` creates the first one
  from the protos the database already matches);
- an operator bearer in `UDB_AUTH_TOKEN`, or `operator:` in `udb.yaml`: a platform
  admin, or an account with the
  [schema permission of this project](service-accounts.md#an-account-that-changes-one-projects-schema);
- `--dsn` (or `UDB_PG_DSN`) with a database role that can read every row of the
  touched tables.

## Rules for editing the proto

| You want to | Edit |
|---|---|
| Add a column that may be empty | Add the field |
| Add a `NOT NULL` column | Add the field with `default_value` or `backfill_sql` |
| Rename a column and keep its values | Rename the field, keep its number, set `previous_column_name: "<old name>"` |
| Remove a column | Delete the field, `reserved` its number and name, set `allow_drop: true` on the table. This loses the values |

Without `allow_drop`, a removal is **Blocked** and refused. Remove `allow_drop`
and `previous_column_name` again in your next change.

## 1. Rehearse on a copy

```bash
udb schema change --project billing --tenant "$TENANT" --rehearse --copy --copy-server "$OTHER_SERVER_DSN" --drop-copy
```

It copies the database with `pg_dump` and `pg_restore` and runs the change on the
copy, without a broker: no event, webhook or notification is sent. The live
database itself is refused. To use a copy you made yourself:
`--rehearse --rehearse-dsn "$COPY_DSN"`.

## 2. Plan

```bash
udb schema change --project billing --tenant "$TENANT"
```

It checks the existing rows, stores a plan and stops with exit code 3. Nothing has
changed yet. Read the plan:

```bash
udb catalog show-plan --run <run id>
```

## 3. Apply

```bash
udb schema change --project billing --tenant "$TENANT" --yes
```

It applies the change, makes the new catalog ACTIVE, and compares the database
with the protos.

## Going back to the broker that runs now

A broker compares its schema with the last one recorded in the database. After a
change, a broker with the earlier protos refuses to start. When the database has
such a record, `udb schema change` and `udb up` say so before they apply
anything, name the release, and name the way back:

| The change | Way back | What you must pass |
|---|---|---|
| Only adds things | Stop newer brokers, `udb upgrade step-back --yes`. Nothing is lost | `--yes` as usual |
| Anything `step-back` refuses (a removed, renamed or retyped column, a column that became required, a new unique index) | Restore a database backup taken before ([backup.md](backup.md)) | `--yes` and `--accept-restore-only` |

A reviewed transition applied while the recorded release is older than 0.6.32, or
not recorded, also counts as the second row.

In a deploy script nothing is asked. The warning goes to stderr. Without
`--accept-restore-only` a change of the second kind applies nothing and exits 3.
A first install and a run that changes no schema say nothing.

## How to see it worked

```bash
udb verify --live --dsn "$UDB_PG_DSN"        # exit 0: database and protos match
udb catalog status --project billing          # the ACTIVE catalog
```

The command also counts the rows of each touched table before and after.

## Refusals and exit codes

| Exit | Meaning |
|---|---|
| 0 | Done |
| 3 | A plan is stored; it waits for `--yes` |
| 1 | A step failed. The report says what state the database is in and which command continues. Running the command again continues the same run |
| 2 | An input is missing: project, tenant or DSN |

| You see | Cause and fix |
|---|---|
| "has no ACTIVE catalog" | Run `udb catalog bootstrap --project <id>` |
| A `Blocked` change | A destructive change without `allow_drop`, or a reused `reserved` number |
| Rows that would make the change fail | Fix those rows, or give the column a default |
| Fewer rows after than before | Rows were deleted while it ran. Check the application before you continue |
| A new table no rule lets a service use | Add a rule with `udb policy apply` |

## The other way: apply at start

Without reviewed transitions, a broker applies changes when it starts
(`UDB_MIGRATE_ENABLED`). With `UDB_MIGRATE_ENABLED=false` it refuses to start
until you give it an approval plan. That path, with every step run for real, is in
[examples/schema_change](../examples/schema_change). For upgrading UDB itself, see
[upgrading.md](upgrading.md).
