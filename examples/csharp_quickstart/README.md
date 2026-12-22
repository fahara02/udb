# C# quickstart: write one proto, let UDB generate the rest

You describe your tables in one proto file. UDB and `dotnet build` generate
everything else: the SQL, the configuration and its secrets, a running database
and broker with an admin user, and the C# classes.

| You write | Generated | By |
|---|---|---|
| [`proto/clinic/v1/clinic.proto`](proto/clinic/v1/clinic.proto) | `Organization` and `Bed` C# classes | `dotnet build` |
| | tables, keys, indexes (SQL) | `udb sync-migrations`, `udb dev up` |
| | `.env` with fresh secrets | `udb env` |
| | PostgreSQL, broker, first admin | `udb dev up --embedded` |
| [`Program.cs`](Program.cs) | | |

**You need** the .NET SDK, 8 or newer. No Docker, no `buf`, no `protoc`.
Run every command from this folder.

## Step 1: install the `udb` command

```powershell
dotnet tool install --global Udb.Cli
udb --version
```

## Step 2: get UDB's annotations

```powershell
udb proto export --out proto --yes
```

This writes `proto/udb/**`, so your proto can
`import "udb/core/common/v1/db.proto"`. It is generated: do not edit it or commit it.

## Step 3: describe your tables

Open `proto/clinic/v1/clinic.proto`. One message is one table, one field is one column:

```proto
message Organization {
  option (udb.core.common.v1.pg_table) = {
    schema_name: "clinic"
    table_name: "organizations"
    migration_order: 10
    is_table: true
  };

  string code = 2 [(udb.core.common.v1.pg_column) = {
    column_name: "code"
    sql_type: "VARCHAR(30)"
    not_null: true
    unique: true
  }];
```

Check it. This finds mistakes before any database exists:

```powershell
udb lint proto
```

Look for `lint: passed` in the output. UDB's own tables are checked too, so expect a
long list of notes about them.

## Step 4: generate the SQL and read it

```powershell
$env:UDB_DB_OPS_ROOT = "db_ops"        # bash: export UDB_DB_OPS_ROOT=db_ops
udb sync-migrations proto
```

Open `db_ops/postgres/migrations/clinic/001_organizations.sql`:

```sql
CREATE TABLE IF NOT EXISTS "clinic"."organizations" (
    "organization_id" UUID DEFAULT gen_random_uuid() NOT NULL,
    "code" VARCHAR(30) NOT NULL,
    "name" TEXT NOT NULL,
    CONSTRAINT "pk_organizations" PRIMARY KEY ("organization_id")
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_clinic_organizations_code"
    ON "clinic"."organizations" USING BTREE ("code");
```

These files are for you to read. You never run them: the broker applies the schema itself.

## Step 5: generate the configuration

```powershell
udb env --profile dev --out .env
udb requirements proto
```

`udb env` writes the settings a broker needs, each with a one-line reason, and new
random secrets. Never commit `.env`. `udb requirements` lists the backends your
protos need; this project needs only PostgreSQL. The Redis and MinIO lines marked
`degraded` are optional.

The next step brings its own database settings. You need `.env` when you run
`udb serve` against a PostgreSQL of your own: set `UDB_PG_DSN` in it first.

## Step 6: start everything

```powershell
udb dev up --embedded
```

The first start downloads PostgreSQL once, creates your tables, starts the broker, and
creates an admin whose password it saves in `.udb/dev/bootstrap.json`. Wait for
`dev: bootstrapped tenant`, then leave this terminal open.

## Step 7: run the C# program

In a second terminal:

```powershell
dotnet run
```

```text
1. signed in
2. saved City Hospital and bed A-101
3. read 1 bed(s): A-101, occupied=False
4. updated: occupied=True
5. deleted: 0 bed(s) left
CSHARP QUICKSTART OK
```

`dotnet build` generated `Clinic.V1.Organization` and `Clinic.V1.Bed` from your proto.
The `<Protobuf>` line in [`CsharpQuickstart.csproj`](CsharpQuickstart.csproj) does that.
Your program is a **client** of the UDB broker; it does not need its own gRPC server.

## Step 8: change the schema

This is what you will do every day. Save the current state, then add a field to `Bed`:

```powershell
$env:UDB_MANIFEST_EXPORT_PATH = "before.manifest.json"
udb manifest-export proto
```

```proto
  int32 floor = 5 [(udb.core.common.v1.pg_column) = {
    column_name: "floor"
    sql_type: "INTEGER"
    not_null: true
    default_value: "1"
  }];
```

Ask UDB what will change:

```powershell
udb drift proto --prior before.manifest.json
```

```text
drift (with prior manifest): 1 auto-safe, 0 requires-review, 0 blocked
```

`auto-safe` changes are applied on the next start. UDB refuses to drop a table or
column silently: that shows as `blocked`. Now stop `udb dev up` with Ctrl+C, start
it again, and use the new property. No SQL and no class to edit:

```csharp
var bed = new Bed { BedNumber = "A-101", Floor = 2 };
```

## Your own project

1. Copy this folder, and replace `proto/clinic` with your own package.
2. Give each proto an `option csharp_namespace`.
3. Point the `<Protobuf Include=…>` line at your folder. Leave `proto/udb` out: those
   classes already come with the `Udb.Client` package.

| Problem | Cause |
|---|---|
| `Could not find ... bootstrap.json` | `udb dev up --embedded` has not finished, or runs in another folder |
| `Connection refused` | the broker is not running; look at its terminal |
| `google/api/annotations.proto: File not found` | `<Protobuf>` also compiles `proto/udb`; list only your folder |
| Start over with an empty database | stop `udb dev up`, delete `.udb`, start again |

For production, generate that configuration too: `udb env --profile enterprise`, then
`udb env fill`. See the [enterprise deployment guide](../../docs/enterprise-deployment.md).
