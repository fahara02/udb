# Move a live database off a superuser

Goal: run the broker as an ordinary role. PostgreSQL skips row security for a
superuser, so tenants are only separated by the broker until you do this.

Check first: `udb doctor` says whether the role is a superuser or has
`BYPASSRLS`. Both should be false.

A new server does not need this page: run `udb db prepare-sql` before the first
start ([operations.md](operations.md#a-new-server-in-one-step)).

## Plan for downtime

Stop every broker of this database. The move is one transaction. Its time grows
with the number of tables, not with the number of rows. No row is copied.

## Steps

1. Prove a backup: [backup.md](backup.md).
2. Print the SQL for the new role, the database and the extensions, to compare
   with what you have. It connects to nothing:

   ```bash
   udb db prepare-sql --proto proto --role udb_broker --database udb
   ```

   The database already exists, so do not run this file as it is.
3. As the superuser, create the role, run `move.sql`, then run the check query. All
   three are in
   [Moving a live database off a superuser](operations.md#moving-a-live-database-off-a-superuser).
   The check query returns no row when everything moved.
4. Before you start the brokers, with the new DSN:

   ```bash
   udb upgrade can-start --dsn "$NEW_DSN"
   udb doctor
   udb db check-isolation --dsn "$NEW_DSN" --proto proto
   ```

5. Start the brokers with the new DSN.

## How to see it worked

`udb doctor` reads neither superuser nor `BYPASSRLS`, and
`udb db check-isolation` exits 0.

## Refusals

| You see | Cause and fix |
|---|---|
| "cannot reassign ownership of objects ..." | You used `REASSIGN OWNED`. Use `move.sql` |
| "out of shared memory" | Many tables. Nothing changed. Raise `max_locks_per_transaction` and run it again |
| `check-isolation` refuses the role | It is still a superuser or has `BYPASSRLS` |
| `check-isolation` exits 1 | A table lets one tenant reach another's rows; it is named |
| `check-isolation` exits 2 | It could not run or had nothing to check |

## Go back

Start the brokers with the old DSN again. A superuser can use everything, whoever
owns it.
