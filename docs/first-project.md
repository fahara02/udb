# First project

Goal: start UDB on your machine, define one table, and write and read a row from
code.

You need the `udb` command ([README](../README.md#quick-start)) and Python 3 for
the client step. Other languages: [SDKs](../sdk/README.md).

## 1. Start a local database and broker

```bash
mkdir my-app && cd my-app
udb dev up --embedded
```

Leave this terminal open. The command downloads PostgreSQL once, keeps its data in
`.udb/dev/`, creates an empty `proto/` folder and starts the broker:

- data API: `127.0.0.1:50051`
- native services (sign-in and the rest): `127.0.0.1:50061`

On the first start it prints the tenant id and the password of the user `admin`
(tenant code `dev`, project `default`). Both are saved in
`.udb/dev/bootstrap.json`, with the database address (`dsn`). Do not commit the
`.udb/` folder.

## 2. Describe a table

In a second terminal, in the same folder:

```bash
udb proto export --fmt
```

This writes UDB's annotation protos under `proto/udb/`. Now write
`proto/billing/v1/invoice.proto`:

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

Check it before the broker reads it:

```bash
udb lint --human     # problems in the model
udb sql              # the SQL UDB will run
```

Stop the broker (Ctrl-C in the first terminal) and run `udb dev up --embedded`
again. The start creates the table.

## 3. Allow the calls

UDB refuses every data call that no rule allows. UDB seeds one rule of its own, for
the role `organization_owner`, which the first admin has. Every other caller needs
your rules. Write `policies.yaml`:

```yaml
- {effect: allow, subject: "*", resource: "*", action: Select, required_scopes: ["udb:read"]}
- {effect: allow, subject: "*", resource: "*", action: Upsert, required_scopes: ["udb:write"]}
- {effect: allow, subject: "*", resource: "*", action: Delete, required_scopes: ["udb:write"]}
```

```bash
udb policy apply -f policies.yaml --tenant <tenant_id> --dsn <dsn>
```

Take `<tenant_id>` and `<dsn>` from `.udb/dev/bootstrap.json`. These rules are
wide. Narrow `subject` and `resource` before real use
([security.md](security.md)).

## 4. Write and read from code

```bash
pip install udb-client
```

`app.py`:

```python
import os, uuid
from udb_client import create_udb

udb = create_udb(
    target="127.0.0.1:50051",
    auth_target="127.0.0.1:50061",
    tenant_id="dev",            # the tenant code; sign-in replaces it with the tenant id
    project_id="default",
    purpose="billing-app",
    scopes=["udb:read", "udb:write"],
)
udb.login_and_adopt_tenant("admin", os.environ["UDB_PASS"])
tenant = udb.config.tenant_id

invoice_id = str(uuid.uuid4())
udb.data.upsert(
    message_type="billing.v1.Invoice",
    record={"invoice_id": invoice_id, "tenant_id": tenant, "amount_cents": 4999},
    conflict_fields=("invoice_id",),
)
result = udb.data.select(
    message_type="billing.v1.Invoice",
    filter={"invoice_id": invoice_id, "tenant_id": tenant},
)
print(len(result.records_json), "row(s)")
udb.close()
```

```bash
UDB_PASS='<password from bootstrap.json>' python app.py
```

It works when the program prints `1 row(s)`.

## What the refusals mean

| You see | Cause | Do |
|---|---|---|
| `PERMISSION_DENIED` on a data call | No rule allows it | Apply a policy. `udb help authz explain` shows how to ask why |
| `UNIMPLEMENTED` on sign-in | The sign-in went to the data port | Set `auth_target` to port `50061` |
| `unknown message_type` | The broker started before the message existed | Restart the broker |
| `UDB_TENANT_MISMATCH` | The request names another tenant than the signed-in one | Use `udb.config.tenant_id`, not the tenant code |
| PostgreSQL does not start on Windows | The terminal runs as administrator | Use a terminal that is not elevated |

Every refusal reason is listed in [error-reasons.md](error-reasons.md).

## Stop, and next steps

```bash
udb dev down --embedded
```

- Change the model once it has rows: [schema-change.md](schema-change.md).
- Give your backend its own account: [service-accounts.md](service-accounts.md).
- A real server: [operations.md](operations.md#a-new-server-in-one-step).
