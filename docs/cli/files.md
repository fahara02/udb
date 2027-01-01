<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Files

[All commands](README.md)

## udb file

Upload, download and list files through the broker's storage service.

**Effect:** `upload` stores a new file; `download` writes the local file named by --out; `list` is read only.

```text
udb file upload <path> [--name <filename>] [--content-type <type>] [--file-type <type>] [--owner <user id>]
udb file download <file id> --out <path> [--force]
udb file list [--prefix <filename start>] [--owner <user id>]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.
```

```text
It uses the saved sign-in (`udb login`) or UDB_AUTH_TOKEN, like `udb vault`.
  `upload` registers the file, sends the bytes to the link the broker signs and
  finalizes with their size and SHA-256. The object store must be reachable from
  this computer. `download` streams through the broker into a temporary file
  next to --out and gives it that name only when size and checksum are right; it
  replaces an existing file only with --force. The stored filename never decides
  where anything is written. Scopes: udb:storage:register-upload,
  udb:storage:finalize-upload, udb:storage:get-file,
  udb:storage:get-download-url, udb:storage:list-files. See docs/files.md.
```

## udb backup

Back up one tenant's rows to object storage, list the backups, restore one.

**Effect:** `start` writes a backup to object storage; `restore` writes rows into the target tenant; `list` and `show` are read only.

```text
udb backup start [--policy <name>]
udb backup list [--kind BACKUP|RESTORE]
udb backup show <backup id>
udb backup restore <backup id> --target-tenant <id> --confirm <target tenant id>
                   [--source-tenant <id>] [--allow-cross-tenant]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.
```

```text
It calls the broker's backup service with the saved sign-in or UDB_AUTH_TOKEN.
  The broker needs UDB_ENCRYPTION_KEY, an object store and an ACTIVE catalog for
  the project. This is not a database backup. A restore refuses a tenant that
  already has data; --confirm repeats the target tenant id. Restoring into
  another tenant than the source takes --allow-cross-tenant and a platform
  administrator. Scopes: udb:backup:start-tenant-backup,
  udb:backup:list-backups, udb:backup:get-backup, udb:backup:restore-tenant.
  See docs/backup.md.
```
