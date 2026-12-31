# The vault

UDB keeps three kinds of secrets for you:

- **Secrets**: a value under a name, with every version kept. Passwords, API keys, settings.
- **Keys**: UDB encrypts, signs and checks for you. The key itself never leaves the broker.
- **Database logins**: a user and password made for one person or service, which end by themselves.

Every value is sealed with its own key, and that key with the broker's master key.

## 1. Open the vault

Give the broker a master key once, 32 random bytes in base64:

```bash
export UDB_ENCRYPTION_KEY="$(openssl rand -base64 32)"
```

`udb env --profile enterprise` writes one for you. **Keep a copy in a safe place.** Without it
nothing in the vault can be read again, not even from a backup.

```bash
udb vault status
```

It also says when no policy rule limits who may use which secret, key or database login.

A project needs its catalog before it can keep anything: `udb up` makes it, or
`udb catalog bootstrap --project <id>`.

## 2. Sign in

```bash
udb login --url https://udb.example.com:50061 --tenant acme --project billing
```

You approve a code in the browser. If your tenant does not allow that, add `--user <name>` and type
your password and second factor. The sign-in is kept in `~/.udb/login.json`, readable by you only,
and renews itself. `udb logout` ends it.

A service does not sign in like this: it uses its service account and `UDB_AUTH_TOKEN`.

## 3. Your first secret

```bash
udb vault secret put payments/stripe          # asks for the value, without showing it
udb vault secret list payments/
udb vault secret get payments/stripe --out stripe.key
udb vault secret versions payments/stripe
```

A value is never an argument, because arguments stay in the shell history. In a script use
`--value-file <file>` or standard input. `get` prints only with `--show`.

| Command | Effect | Can be undone |
|---|---|---|
| `secret put` | stores a new version; old versions stay | yes, put the old value again |
| `secret delete` | the secret can no longer be read, except an older version by its number | yes, `secret undelete` |
| `secret destroy` | every version is gone | **no** |
| `key rotate` | new text uses the new version; old text still decrypts | not needed |
| `db-login create` | creates a user in the database | ends by itself, or `db-login revoke` |

## 4. Who may use which secret

A scope is the right to make a call: `udb:vault:get-secret` lets somebody read secrets. A policy
rule says **which** secrets:

```yaml
tenant: "<your tenant id>"
policies:
  - role: db_engineer
    action: vault.secret.read
    resource: env/billing/prod/postgres/*
  - role: db_engineer
    action: vault.secret.list
    resource: env/billing/prod/postgres/*
  - role: ai_engineer
    action: vault.secret.read
    resource: env/billing/prod/ai/*
```

```bash
udb policy diff -f policies.yaml
udb policy apply -f policies.yaml
```

| Action | Allows |
|---|---|
| `vault.secret.read` | read the value |
| `vault.secret.write` | store a new version |
| `vault.secret.list` | see the name, the versions and their state |
| `vault.secret.delete` | delete, bring back, destroy |
| `vault.secret.lease` | get an access token from a stored OAuth credential, without seeing the credential |
| `vault.key.use` | encrypt, decrypt, sign, verify, HMAC, data keys |
| `vault.key.manage` | create and rotate |
| `vault.key.read` | see the name, versions and public key |
| `vault.db_login.issue` | create a database login of that role |
| `vault.db_login.list` | see the issued logins of that role |

What to know:

- **Without any rule, the scope alone decides**, as in earlier versions. From the first rule about
  secrets on, every secret no rule allows is refused in that tenant. Keys and database logins count
  separately. So write the rules for everybody who uses secrets today, services included, and apply
  them together.
- A refused name gets the same answer whether the secret exists or not, and lists leave it out.
- A name in a rule is the whole name, or a folder followed by `/*`. `env/prod/*` covers everything
  under `env/prod/`, and `pg-*` covers nothing, so give keys and secrets folders: `pg/backup`.
- A rule with `effect: deny` always wins, also when it is the only rule.
- An administrator (`udb:admin`) is not limited, because they could change the rules.

### Set up a person

The whole example, done once by an administrator who is signed in with `udb login`:

```bash
# 1. the role, and what its members may call
udb auth role create --code db_engineer --tenant $T \
  --scope udb:vault:get-secret --scope udb:vault:list-secrets --scope udb:vault:seal-status
# 2. which secrets: the policies.yaml above
udb policy apply -f policies.yaml
# 3. the person, with a temporary password they replace at the first sign-in
udb auth user create --tenant $T --username dana --email dana@example.com --reason "joined the team"
# 4. the person gets the role
udb auth role bind --principal <user_id from step 3> --role db_engineer --tenant $T
```

`udb auth role unbind` takes the role away again; the vault follows within seconds. A service account gets its scopes from its grant
(`udb auth grant`) instead of a role; the policy rules are the same.

## 5. The vault as a web page

```bash
udb vault ui
```

Open the address it prints and sign in with your UDB account, second factor included. You see the
secrets, keys and database logins your rights allow, and nothing else: the page has no rights of its
own. A value is hidden again after 30 seconds, and an unused page signs you out after 15 minutes
(`--idle-minutes`).

It answers on this computer only. For a team, give it an https address:

```bash
# with its own certificate
udb vault ui --listen 0.0.0.0:8250 --public-url https://vault.example.com:8250 \
  --page-cert cert.pem --page-key key.pem
# behind a proxy that has the certificate
udb vault ui --listen 0.0.0.0:8250 --public-url https://vault.example.com
```

`UDB_AUTH_TARGET` says which broker. The page is part of the `udb` program; nothing else is needed.

## 6. Settings of a project

Keep the `.env` of each environment in the vault, one folder per group:

```bash
udb env push --env prod --group postgres --from postgres.env
udb env push --env prod --group ai       --from ai.env
```

`PG_DSN` is now the secret `env/billing/prod/postgres/PG_DSN`. With the rules above a database
engineer gets the database settings and never sees the AI keys:

```bash
udb env list --env prod
udb run --env prod -- go run ./cmd/api      # best: nothing is written to disk
udb env pull --env prod --out .env.prod     # when a tool needs a file
```

A value is passed exactly as it was written; `$` has no meaning. If a value cannot be written to a
file without changing it, `pull` refuses and names it; `udb run` always works.

Somebody who has read a value may keep it. When a person leaves, put new values in place, or use
database logins that end by themselves:

```bash
udb vault db-login create readonly --ttl 3600 --out login.json
udb vault db-login list
```

The roles for these logins are set on the broker with `UDB_VAULT_DB_ROLES_JSON`.

## 7. From your code

```go
// conn is a connection to the control-plane listener (UDB_AUTH_TARGET).
vault := vaultpb.NewVaultServiceClient(conn)
secret, err := vault.GetSecret(ctx, &vaultpb.GetSecretRequest{
    TenantId: tenant, SecretPath: "payments/stripe",
})
```

[examples/native-services](../examples/native-services) runs this call and others.

The service account needs the scope `udb:vault:get-secret` and, once the tenant has rules about
secrets, a rule for the path.

## Who did what

Every change and every read of a secret is an event with the user, the name and the version, never
the value:

```bash
udb events tail "udb.vault.secret.*" --decode
```

## When it does not work

| Answer | Meaning |
|---|---|
| `no rule allows you 'vault.secret.read' on …` | add a rule, or check the role: `udb authz explain <user> vault.secret.read <path>` |
| the vault is closed | the broker has no `UDB_ENCRYPTION_KEY` |
| the version is not the expected one | somebody stored a version meanwhile; read it and put again |
