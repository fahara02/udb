# Files

Goal: upload a file, then give someone a link to download it.

UDB keeps the record of each file (tenant, name, size, status) in PostgreSQL. The
bytes go to an object store. The client normally sends them straight to the store
with a link UDB signs.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `UDB_STORAGE_OBJECT_BACKEND` | `minio` | Object store used for files |
| `UDB_STORAGE_BUCKET` | `udb-storage` | Bucket. Create it first |
| `UDB_MINIO_ENDPOINT`, `UDB_MINIO_ACCESS_KEY`, `UDB_MINIO_SECRET_KEY`, `UDB_MINIO_REGION` | none | An S3-compatible store |
| `UDB_STORAGE_TENANT_QUOTA_BYTES` | `0` (no limit) | Bytes per tenant |
| `UDB_STORAGE_REQUIRE_CLEAN_SCAN` | off | Refuse downloads until a scanner marked the file `CLEAN` |

`udb requirements` shows the backend and bucket the broker will use.

## Rights

The caller needs these scopes: `udb:storage:register-upload`,
`udb:storage:finalize-upload`, `udb:storage:get-download-url`,
`udb:storage:get-file`, `udb:storage:list-files`, `udb:storage:delete-file`
(only the ones it uses). A service gets them from its grant
([service-accounts.md](service-accounts.md)); a person from a role.

## From the command line

```bash
udb file upload report.pdf --content-type application/pdf
udb file list --prefix report
udb file download <file id> --out ./report.pdf
```

The commands use the saved sign-in (`udb login`) or `UDB_AUTH_TOKEN`, and the
tenant and project of `--tenant` / `--project`. `upload` needs the object store
to be reachable from your computer; it records the SHA-256 of the file.
`download` streams through the broker, checks size and SHA-256 before the file
gets its name, and replaces an existing file only with `--force`. A file uploaded
without a `sha256:` checksum is checked by size only, and the command says so.

## Upload

The steps are `RegisterUpload`, an HTTP `PUT` to the returned `upload_url`, then
`FinalizeUpload`. The SDKs do all three in one call.

```go
session, err := udbclient.ConnectEnterprise(ctx, udbclient.EnterpriseConfig{
    Target: "127.0.0.1:50051", AuthTarget: "127.0.0.1:50061",
    TenantCode: "dev", Username: "admin", Password: os.Getenv("UDB_PASS"),
})
if err != nil {
    return err
}
defer session.Close()

file, err := session.Storage.UploadFile(ctx, "report.pdf", data,
    udbclient.WithContentType("application/pdf"))
```

The same helper is `upload_file` in Python, `uploadFile` in TypeScript, Java and
PHP, and `UploadFileAsync` in C#.

## Download

`GetDownloadUrl` returns a link that works for a limited time:

```go
link, err := session.Storage.DownloadFile(ctx, fileID, 15) // minutes
```

A client that cannot reach the object store can stream the bytes through the
broker (`DownloadFile`; `DownloadFileBytes` in Go).

## How to see it worked

`FinalizeUpload` succeeds, `ListFiles` shows the file, and the download link
returns the same bytes.

## Refusals

| You see | Cause and fix |
|---|---|
| Empty `upload_url`, "object store not configured" | Set the `UDB_MINIO_*` settings |
| `PUT` returns HTTP 404 | The bucket does not exist. Create it |
| `OBJECT_NOT_PRESENT` at finalize | The `PUT` did not reach the store |
| `UPLOAD_SIZE_MISMATCH` | The stored size is not the size you sent |
| `STORAGE_QUOTA_EXCEEDED` | The tenant is over its quota |
| `ALREADY_FINALIZED` | The upload was finalized before with other values |
| Download refused after upload | A scan verdict is required or the file is `INFECTED` ([content scanning](native-services.md#content-scanning)) |

`udb auth user erase --user <uuid> --confirm <uuid> --reason <text> --delete-files`
erases a person and also deletes the files that the person uploaded. Without
`--confirm` it only reports what it would erase.
