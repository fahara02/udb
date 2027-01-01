# Backup and restore

Goal: have a database backup that is proven to restore.

There are two different things:

| | Copies | Use it to |
|---|---|---|
| Database backup (`pg_dump`) | The whole PostgreSQL database | Recover a lost server |
| Tenant backup (`StartTenantBackup`) | One tenant's rows, to object storage | Restore or move one tenant |

A tenant backup is **not** a database backup. Neither copies the bytes of your
files in object storage: back up the bucket too.

## 1. Create a backup role

`pg_dump` as the broker's role stops with "query would be affected by row-level
security policy". Do not add `--enable-row-security`: rows would be missing. An
administrator creates a role that reads everything:

```sql
CREATE ROLE udb_backup LOGIN BYPASSRLS PASSWORD '<password>';
GRANT pg_read_all_data TO udb_backup;
```

## 2. Back up

```bash
pg_dump -Fc -d postgres://udb_backup:...@db/udb -f udb.dump
pg_dumpall --globals-only -h db -U postgres > globals.sql   # roles are not in pg_dump
```

## 3. Prove it

```bash
udb db backup-drill --dsn postgres://udb_backup:...@db/udb \
  --target-server postgres://postgres:...@scratch-db/postgres
```

The drill takes its own dump, restores it into a new database on the target
server, compares the row count and a checksum of every table, and drops what it
created. The source is only read. You need `pg_dump` and `pg_restore` of the
server's version or newer, and disk space for a second copy.

It worked when the exit code is 0. Exit 1: the backup does not restore or a table
differs. Exit 2: an input is missing. It proves the dump it takes itself, not a
file another tool wrote.

## Before an upgrade or a schema change

`udb up` and `udb schema change` warn when an older broker will no longer start
afterwards. When only a restore leads back they also need
`--accept-restore-only`. Take the database backup before you pass it.

## Restore a database

Restore with `pg_restore` into an empty database, then check before you start the
broker:

```bash
pg_restore -d postgres://.../udb_restored udb.dump
udb upgrade can-start --dsn postgres://.../udb_restored
```

If the broker then says "routed native target authority changed", see
`udb help catalog rebind-target`.

## Tenant backups

```bash
udb backup start
udb backup list
udb backup show <backup id>
udb backup restore <backup id> --target-tenant <tenant> --confirm <tenant>
```

The commands use the saved sign-in (`udb login`) or `UDB_AUTH_TOKEN`, and the
tenant and project of `--tenant` / `--project`. A restore into another tenant
than the one backed up also needs `--source-tenant`, `--allow-cross-tenant` and a
platform administrator. Retention policies have no command: use
`PutBackupPolicy`.

`BackupService` (`StartTenantBackup`, `ListBackups`, `GetBackup`,
`RestoreTenant`, `PutBackupPolicy`) writes encrypted files and a manifest to
object storage. It needs an encryption key (`UDB_ENCRYPTION_KEY`) and an object
store ([files.md](files.md#settings)). A restore refuses a tenant that already has
data. Shared tables are not part of a tenant backup; see
[Backing up shared tables](operations.md#backing-up-shared-tables).

## Refusals

| You see | Cause and fix |
|---|---|
| "query would be affected by row-level security policy" | Use the backup role |
| The drill refuses a database name | `--database` names a database that exists. Use a new name |
| Version error from `pg_dump` | Use client tools at least as new as the server |
