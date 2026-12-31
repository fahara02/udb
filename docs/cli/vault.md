<!-- Written by `udb help --write-docs docs/cli`. Do not edit. -->
# Vault

[All commands](README.md)

## udb vault

Secrets, encryption keys and expiring database logins.

**Effect:** `put`, `delete`, `rotate` and `db-login create` change the vault; see below. `secret destroy` cannot be undone.

```text
udb vault status
udb vault secret put <path> [--value-file <file>] [--expected-version <n>]
udb vault secret get <path> [--version <n>] (--show | --out <file>)
udb vault secret list [<prefix>]
udb vault secret versions <path>
udb vault secret delete <path>
udb vault secret undelete <path>
udb vault secret destroy <path> --confirm <path>
udb vault key create <name> [--algorithm aes256-gcm-siv|ed25519|hmac-sha256]
udb vault key list [<prefix>]
udb vault key show <name>
udb vault key rotate <name>
udb vault encrypt <key> [--in <file>] [--out <file>]
udb vault decrypt <key> [--in <file>] (--show | --out <file>)
udb vault db-login create <role> --out <file> [--ttl <seconds>]
udb vault db-login list [--role <role>] [--all]
udb vault db-login revoke <lease id> --reason <text>
udb vault ui [--listen 127.0.0.1:8250] [--public-url https://<host>] [--page-cert <pem> --page-key <pem>] [--idle-minutes <n>]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.
```

```text
A secret value is never an argument: it comes from --value-file, standard input or a
  hidden prompt. It is printed only with --show; --out writes a file only you can read.
  `ui` serves the vault as a web page on this computer; people sign in there with their own
  UDB account and see what their rights allow. For a team, give --public-url https://<host>
  with a certificate (--page-cert, --page-key) or behind a proxy that has one.
  Effects: `put` stores a new version and keeps the old ones. `delete` hides a secret and
  `undelete` brings it back. `destroy` cannot be undone. `key rotate` makes a new version;
  text encrypted before still decrypts. `db-login create` creates a login in the database
  that ends by itself.
  Who may use which name is a policy rule (`udb policy apply`), for example:
    - role: db_engineer
      action: vault.secret.read      # read write list delete lease
      resource: env/billing/prod/postgres/*
  Keys: vault.key.use, .manage, .read. Database logins: vault.db_login.issue, .list.
  A tenant without such a rule is governed by the scopes alone. See docs/vault.md.
```

## udb env list

List the settings of a project you may see in the vault.

**Effect:** Read only. Shows names and groups, never values.

```text
udb env list --env <name> [--group <group>] [--project <id>]
```

## udb env push

Store the settings of a .env file in the vault.

**Effect:** Stores one secret per line, at env/&lt;project>/&lt;env>/&lt;group>/&lt;NAME>.

```text
udb env push --env <name> --group <group> --from <file> [--replace] [--project <id>]
```

```text
Refused when one of the names exists, unless --replace, which stores new versions. Values are taken exactly as
  written; `$` has no meaning. The group is what the policy rules are about, so put the
  database settings in one group and the AI keys in another.
```

## udb env pull

Write the settings you may read to a .env file.

**Effect:** Writes a new file only you can read. An existing file is never changed.

```text
udb env pull --env <name> [--group <group>] --out <file> [--project <id>]
```

```text
Names you may list but not read are told, without a value. `udb run` needs no file at all.
```

## udb run

Start a program with the settings you may read, without a file.

**Effect:** Starts the program with the settings in its environment. Nothing is written to disk.

```text
udb run --env <name> [--group <group>] [--project <id>] -- <command> [arguments]
```

```text
Ends with the exit code of the command.
  Example: udb run --project billing --env dev -- go run ./cmd/api
```
