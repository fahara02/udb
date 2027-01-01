#!/usr/bin/env python3
"""The vault, file and backup commands against a served broker, with people who have
different rights.

Needs: UDB (the binary), UDB_AUTH_TARGET, UDB_PG_DSN and the broker's secrets in the
environment, and an empty database behind the broker. The file and backup commands
run when UDB_MINIO_ENDPOINT names the broker's object store. It creates a tenant, a database
engineer and an AI engineer, and checks what each of them can and cannot do.
Writes page.json (the accounts) for page.mjs into the working directory.
"""

import json
import os
import pty
import re
import subprocess
import sys

UDB = os.environ["UDB"]
WORK = os.getcwd()
ADMIN = {"name": "vault_admin", "password": "CorrectHorse1!"}
checks = 0


def run(args, login=None, ok=True, stdin=None, env=None):
    """Run udb; `login` names whose saved sign-in is used."""
    full = dict(os.environ, **(env or {}))
    full["UDB_LOGIN_FILE"] = f"{WORK}/{login or 'nobody'}.json"
    done = subprocess.run([UDB, *args], env=full, input=stdin, capture_output=True, text=True, timeout=120)
    if (done.returncode == 0) != ok:
        sys.exit(f"udb {' '.join(args)} as {login}: exit {done.returncode}\n{done.stdout}\n{done.stderr}")
    return done.stdout if ok else done.stderr


def check(what, holds, got=""):
    global checks
    if not holds:
        sys.exit(f"FAILED: {what}\n{got}")
    checks += 1
    print(f"ok  {what}")


def private(name, text):
    path = f"{WORK}/{name}"
    with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as file:
        file.write(text)
    return path


def answer_prompts(args, login, answers):
    """Run udb in a terminal and answer its hidden questions; returns what was shown."""
    pid, terminal = pty.fork()
    if pid == 0:
        os.environ["UDB_LOGIN_FILE"] = f"{WORK}/{login}.json"
        os.execv(UDB, [UDB, *args])
    shown, waiting = "", list(answers)
    while True:
        try:
            part = os.read(terminal, 4096).decode(errors="replace")
        except OSError:
            break
        if not part:
            break
        shown += part
        if waiting and re.search(waiting[0][0] + r"\s*$", shown):
            os.write(terminal, (waiting.pop(0)[1] + "\n").encode())
    code = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
    if code != 0:
        sys.exit(f"udb {' '.join(args)}: exit {code}\n{shown}")
    return shown


def files_and_backups():
    """`udb file` and `udb backup`, as the administrator."""
    sent = b"line one\n" + os.urandom(300_000)
    with open(f"{WORK}/report.bin", "wb") as file:
        file.write(sent)
    shown = run(["file", "upload", f"{WORK}/report.bin", "--content-type", "application/octet-stream"], "admin")
    file_id = re.search(r"Uploaded (\S+):", shown)[1]
    listed = run(["file", "list", "--prefix", "report"], "admin")
    check("an uploaded file is listed", file_id in listed and "ACTIVE" in listed, listed)
    out = f"{WORK}/copy.bin"
    run(["file", "download", file_id, "--out", out], "admin")
    check("the download is the same file", open(out, "rb").read() == sent)
    run(["file", "download", file_id, "--out", out], "admin", ok=False)
    run(["file", "download", file_id, "--out", out, "--force"], "admin")
    check("a download replaces a file only with --force", True)
    run(["file", "list"], "dana", ok=False)
    check("a person without the right sees no file", True)

    shown = run(["backup", "start"], "admin")
    backup_id = re.search(r"Backup ([^:\s]+):", shown)[1]
    check("the backup is listed", backup_id in run(["backup", "list"], "admin"))
    detail = json.loads(run(["backup", "show", backup_id], "admin"))
    check("and has the rows of the tenant", detail["rows"] > 0 and detail["tables"], detail)
    own = json.load(open(f"{WORK}/admin.json"))["tenant_id"]
    refused = run(["backup", "restore", backup_id, "--target-tenant", own], "admin", ok=False)
    check("a restore needs the tenant repeated", "--confirm" in refused, refused)
    refused = run(["backup", "restore", backup_id, "--target-tenant", own, "--confirm", own], "admin", ok=False)
    check("a restore never writes over a tenant that has data", refused.strip() != "", refused)


def main():
    booted = run(["auth", "bootstrap", "user", "--username", ADMIN["name"], "--email", "admin@example.com",
                  "--password-file", private("admin.pw", ADMIN["password"]), "--tenant", "smoke", "--project", "billing"])
    tenant = re.search(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", json.loads(booted)["tenant_id"])[0]
    run(["catalog", "bootstrap", "--project", "billing"])
    shown = run(["login", "--tenant", tenant, "--project", "billing", "--user", ADMIN["name"],
                 "--password-file", f"{WORK}/admin.pw"], "admin")
    check("an administrator signs in", "Signed in" in shown, shown)
    check("the sign-in file is private", os.stat(f"{WORK}/admin.json").st_mode & 0o077 == 0)
    status = run(["vault", "status"], "admin")
    check("the vault is open", "master key is set" in status, status)

    # Secrets, before any rule: the scope alone decides.
    run(["vault", "secret", "put", "env/billing/prod/ai/OPENAI_API_KEY"], "admin", stdin="sk-ai\n")
    run(["env", "push", "--env", "prod", "--group", "postgres", "--from",
         private("pg.env", "PG_DSN=postgres://a:p$x@h/db\nPG_POOL=\"5\"\n")], "admin")
    again = run(["env", "push", "--env", "prod", "--group", "postgres", "--from", f"{WORK}/pg.env"], "admin", ok=False)
    check("push does not cover a stored setting", "--replace" in again, again)
    path = "env/billing/prod/postgres/PG_DSN"
    value = run(["vault", "secret", "get", path, "--show"], "admin")
    check("a value comes back as it was written", value == "postgres://a:p$x@h/db", value)
    run(["vault", "secret", "put", path], "admin", stdin="second")
    versions = run(["vault", "secret", "versions", path], "admin")
    check("both versions are listed", len(versions.strip().splitlines()) == 3, versions)
    old = run(["vault", "secret", "get", path, "--version", "1", "--show"], "admin")
    check("an old version can be read", old == "postgres://a:p$x@h/db", old)
    stale = run(["vault", "secret", "put", path, "--expected-version", "1"], "admin", stdin="third", ok=False)
    check("a stale version is refused", stale.strip() != "", stale)
    run(["vault", "secret", "delete", path], "admin")
    run(["vault", "secret", "get", path, "--show"], "admin", ok=False)
    run(["vault", "secret", "undelete", path], "admin")
    check("a deleted secret comes back", run(["vault", "secret", "get", path, "--show"], "admin") == "second")
    run(["vault", "secret", "put", "old/one"], "admin", stdin="x")
    run(["vault", "secret", "destroy", "old/one"], "admin", ok=False)
    run(["vault", "secret", "destroy", "old/one", "--confirm", "old/one"], "admin")
    run(["vault", "secret", "undelete", "old/one"], "admin", ok=False)
    check("destroy needs the name and is final", True)

    # Keys.
    run(["vault", "key", "create", "billing/cards"], "admin")
    sealed = run(["vault", "encrypt", "billing/cards"], "admin", stdin="4111").strip()
    run(["vault", "key", "rotate", "billing/cards"], "admin")
    opened = run(["vault", "decrypt", "billing/cards", "--show"], "admin", stdin=sealed)
    check("text encrypted before a rotation decrypts", opened == "4111" and "4111" not in sealed, opened)
    keys = run(["vault", "key", "list"], "admin")
    check("the key is listed", "billing/cards" in keys, keys)
    check("no database login is open", "No database login" in run(["vault", "db-login", "list"], "admin"))

    # Two people with two roles.
    scopes = [flag for s in ("get-secret", "list-secrets", "seal-status") for flag in ("--scope", f"udb:vault:{s}")]
    rules = []
    accounts = {}
    for name, role, group in (("dana", "db_engineer", "postgres"), ("ali", "ai_engineer", "ai")):
        run(["auth", "role", "create", "--code", role, "--tenant", tenant, *scopes], "admin")
        made = run(["auth", "user", "create", "--tenant", tenant, "--project", "billing", "--username", name,
                    "--email", f"{name}@example.com", "--reason", "smoke test",
                    "--password-file", private(f"{name}.pw", "Temporary-Pass1!")], "admin")
        accounts[name] = json.loads(made)["user_id"]
        run(["auth", "role", "bind", "--principal", accounts[name], "--role", role, "--tenant", tenant], "admin")
        rules += [{"role": role, "action": f"vault.secret.{right}", "resource": f"env/billing/prod/{group}/*"}
                  for right in ("read", "list")]
    policies = private("policies.yaml", json.dumps({"tenant": tenant, "policies": rules}))
    run(["policy", "apply", "-f", policies, "--tenant", tenant])
    # Brokers read new rules and bindings within their refresh time.
    subprocess.run(["sleep", "12"], check=True)

    for name in accounts:
        shown = answer_prompts(["login", "--tenant", tenant, "--project", "billing", "--user", name,
                                "--password-file", f"{WORK}/{name}.pw"], name,
                               [("New password:", f"Own-Password-{name}1!"), ("New password again:", f"Own-Password-{name}1!")])
        check(f"{name} replaces the temporary password and signs in", "Signed in" in shown, shown)
        check("no password is shown", "Own-Password" not in shown, shown)

    dana = run(["env", "list", "--env", "prod"], "dana")
    check("a database engineer sees the database settings", "PG_DSN" in dana, dana)
    check("and not even the name of an AI key", "OPENAI" not in dana and "ai" not in dana.lower().split(), dana)
    ai = "env/billing/prod/ai/OPENAI_API_KEY"
    refused = run(["vault", "secret", "get", ai, "--show"], "dana", ok=False)
    missing = run(["vault", "secret", "get", "env/billing/prod/ai/NOT_THERE", "--show"], "dana", ok=False)
    check("a refusal does not say whether the secret exists",
          refused.replace("OPENAI_API_KEY", "X") == missing.replace("NOT_THERE", "X"), refused + missing)
    check("the AI engineer reads the AI key", run(["vault", "secret", "get", ai, "--show"], "ali") == "sk-ai")
    run(["vault", "secret", "get", path, "--show"], "ali", ok=False)
    run(["vault", "secret", "put", path], "dana", stdin="mine", ok=False)
    check("reading does not allow writing", True)

    printed = run(["run", "--env", "prod", "--", "sh", "-c", 'printf "%s|%s|%s" "$PG_DSN" "$PG_POOL" "$OPENAI_API_KEY"'], "dana")
    check("run hands over the allowed settings only", printed == "second|5|", printed)
    failed = subprocess.run([UDB, "run", "--env", "prod", "--", "sh", "-c", "exit 7"],
                            env=dict(os.environ, UDB_LOGIN_FILE=f"{WORK}/dana.json"), capture_output=True)
    check("run ends with the command's exit code", failed.returncode == 7, failed.stderr)
    out = f"{WORK}/pulled.env"
    run(["env", "pull", "--env", "prod", "--out", out], "dana")
    text = open(out).read()
    check("pull writes a private file with the allowed settings",
          "PG_DSN=" in text and "OPENAI" not in text and os.stat(out).st_mode & 0o077 == 0, text)
    run(["env", "pull", "--env", "prod", "--out", out], "dana", ok=False)
    check("pull never covers a file", open(out).read() == text)

    if os.environ.get("UDB_MINIO_ENDPOINT"):
        files_and_backups()

    run(["auth", "role", "unbind", "--principal", accounts["ali"], "--role", "ai_engineer", "--tenant", tenant], "admin")
    subprocess.run(["sleep", "12"], check=True)
    run(["vault", "secret", "get", ai, "--show"], "ali", ok=False)
    check("a removed role ends the access without a new sign-in", True)

    token = json.load(open(f"{WORK}/ali.json"))["access_token"]
    run(["logout"], "ali")
    check("logout deletes the saved sign-in", not os.path.exists(f"{WORK}/ali.json"))
    run(["vault", "status"], ok=False, env={"UDB_AUTH_TOKEN": token, "UDB_TENANT_ID": tenant})
    check("and ends it at the broker", True)

    private("page.json", json.dumps({
        "tenant": tenant,
        "admin": {"username": ADMIN["name"], "password": ADMIN["password"]},
        "dana": {"username": "dana", "password": "Own-Password-dana1!"},
    }))
    print(f"{checks} checks passed")


main()
