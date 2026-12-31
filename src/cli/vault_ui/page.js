"use strict";
// Every text is set as text, never as markup, and no value is stored in the browser.

const HIDE_AFTER_SECONDS = 30;
const byId = (id) => document.getElementById(id);
let me = null;
let view = "secrets";
let hideTimer = 0;
let idleTimer = 0;

/** An element: attributes, listeners (functions) and children. */
function el(tag, attributes, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (typeof value === "function") node.addEventListener(name, value);
    else if (value === true) node.setAttribute(name, "");
    else if (value !== false && value != null) node.setAttribute(name, value);
  }
  node.append(...children.flat().filter((child) => child != null && child !== false));
  return node;
}

function note(text, bad) {
  const line = el("div", { class: bad ? "bad" : null }, text);
  byId("notes").append(line);
  setTimeout(() => line.remove(), bad ? 9000 : 4000);
}

async function ask(call, body) {
  const response = await fetch("api/" + call, {
    method: "POST",
    headers: { "content-type": "application/json", "x-udb-vault": (me && me.guard) || "1" },
    body: JSON.stringify(body || {}),
  });
  let answer = {};
  try { answer = await response.json(); } catch { /* the status says enough */ }
  if (response.ok) { watchIdle(); return answer; }
  const error = new Error(answer.error || "The page's server did not answer (" + response.status + ").");
  if (response.status === 401 && call !== "sign-in" && call !== "own-password") {
    signedOut();
    error.message = "Your sign-in has ended. Sign in again.";
  }
  throw error;
}

/** Run an action of a button: one at a time, with its result or fault shown. */
function doing(action) {
  return async (event) => {
    event.preventDefault();
    const button = event.submitter || event.currentTarget;
    if (button.disabled) return;
    button.disabled = true;
    try { await action(event); } catch (error) { note(error.message, true); } finally { button.disabled = false; }
  };
}

// The broker decides. This only leaves out what it would refuse anyway.
const ADMIN = ["*", "udb:*", "udb:admin", "udb:auth:admin"];
function can(right) {
  const scopes = (me && me.scopes) || [];
  return scopes.some((scope) => ADMIN.includes(scope) || scope === "udb:vault:*" || scope === "udb:vault:" + right);
}

const when = (seconds) => (seconds ? new Date(seconds * 1000).toLocaleString() : "");

function dialog(title, ...content) {
  const box = byId("dialog");
  clearTimeout(hideTimer);
  box.replaceChildren(el("h2", {}, title), ...content.flat());
  if (!box.open) box.showModal();
}
// A closed dialog must not keep a value in the page. The browser reports a close
// (Escape as well) a moment later, so the button empties it at once.
function emptyDialog() { clearTimeout(hideTimer); byId("dialog").replaceChildren(); }
function closeDialog() { byId("dialog").close(); emptyDialog(); }
document.addEventListener("DOMContentLoaded", () => {
  byId("dialog").addEventListener("close", () => { if (!byId("dialog").open) emptyDialog(); });
  start();
});
const cancel = (text) => el("button", { type: "button", click: closeDialog }, text || "Cancel");

function field(label, input) { return el("label", {}, label, input); }

/** A form in the dialog; `send` gets the form's fields. */
function form(title, fields, action, send, danger) {
  dialog(title, el("form", {
    submit: doing(async (event) => {
      const values = Object.fromEntries(new FormData(event.target));
      await send(values);
    }),
  }, fields, el("div", { class: "bar" }, el("button", { class: danger ? "bad" : "main" }, action), cancel())));
}

function showValue(title, value, about) {
  const left = el("span", { class: "soft" });
  dialog(title, about ? el("p", { class: "soft" }, about) : null, el("code", { class: "value mono" }, value),
    el("div", { class: "bar" },
      el("button", { type: "button", class: "main", click: doing(async () => {
        await navigator.clipboard.writeText(value);
        note("Copied. Your clipboard keeps it until you copy something else.");
      }) }, "Copy"), cancel("Close"), left));
  let seconds = HIDE_AFTER_SECONDS;
  const tick = () => {
    left.textContent = "Hidden in " + seconds + " s";
    if (seconds-- <= 0) closeDialog(); else hideTimer = setTimeout(tick, 1000);
  };
  tick();
}

function table(columns, rows, empty) {
  if (!rows.length) return el("p", { class: "soft" }, empty);
  return el("div", { class: "wide" }, el("table", {},
    el("thead", {}, el("tr", {}, columns.map((name) => el("th", { scope: "col" }, name)))),
    el("tbody", {}, rows.map((cells) => el("tr", {}, cells.map((cell, at) =>
      el("td", { class: at === cells.length - 1 && Array.isArray(cell) ? "act" : null }, cell)))))));
}

/** A list that loads page by page. */
function listing(call, columns, row, empty, body) {
  const box = el("div", {}, el("p", { class: "soft" }, "Loading ..."));
  const rows = [];
  let token = "";
  const more = async () => {
    const page = await ask(call, { ...body, page_token: token });
    rows.push(...page.rows);
    token = page.page_token || "";
    box.replaceChildren(table(columns, rows.map(row), empty),
      token ? el("div", { class: "bar" }, el("button", { type: "button", click: doing(more) }, "Show more")) : "");
  };
  more().catch((error) => box.replaceChildren(el("p", { class: "bad" }, error.message)));
  return box;
}

// ---- secrets ---------------------------------------------------------------

let prefix = "";
function secretsView() {
  const search = el("input", { type: "search", placeholder: "Names that start with ...", "aria-label": "Names that start with", value: prefix });
  return el("section", { class: "card" }, el("h2", {}, "Secrets"),
    el("form", { class: "bar", submit: (event) => { event.preventDefault(); prefix = search.value.trim(); show(); } },
      search, el("button", {}, "Search"),
      can("put-secret") && el("button", { type: "button", class: "main", click: () => putSecret("", 0) }, "New secret")),
    listing("secrets", ["Name", "Version", "State", ""], (secret) => [
      el("button", { class: "link mono", click: doing(() => openSecret(secret.name)) }, secret.name),
      String(secret.version), secret.state,
      [can("get-secret") && secret.state === "ACTIVE" && el("button", { click: doing(() => readSecret(secret.name, 0)) }, "Show")].filter(Boolean),
    ], prefix ? "No name you may see starts like this." : "There is no secret you may see.", { prefix }));
}

async function readSecret(name, version) {
  const secret = await ask("secret-value", { name, version });
  showValue(name, secret.value, "Version " + secret.version);
}

function putSecret(name, version) {
  form(name ? "New version of " + name : "New secret", [
    name ? null : field("Name, with folders: payments/stripe", el("input", { name: "name", required: true, autocomplete: "off", spellcheck: "false" })),
    field("Value", el("textarea", { name: "value", required: true, autocomplete: "off", spellcheck: "false" })),
  ], "Store", async (values) => {
    // A form turns line ends into CR LF; the value must stay as it was typed.
    const stored = await ask("secret-put", {
      name: name || values.name.trim(), value: values.value.replaceAll("\r\n", "\n"), expected_version: version,
    });
    closeDialog(); note("Stored, version " + stored.version + "."); show();
  });
}

async function openSecret(name) {
  const rows = can("list-secrets") ? (await ask("secret-versions", { name })).rows : [];
  const latest = rows.length ? rows[0].version : 0;
  const state = rows.length ? rows[0].state : "";
  const then = (call, text) => doing(async () => { await ask(call, { name }); closeDialog(); note(text); show(); });
  dialog(name,
    table(["Version", "State", "Stored", ""], rows.map((row) => [
      String(row.version), row.state, when(row.at),
      [can("get-secret") && el("button", { click: doing(() => readSecret(name, row.version)) }, "Show")].filter(Boolean),
    ]), "No version."),
    el("div", { class: "bar" },
      can("put-secret") && el("button", { class: "main", click: () => putSecret(name, latest) }, "New version"),
      can("undelete-secret") && state === "DELETED" && el("button", { click: then("secret-undelete", "It is back.") }, "Bring back"),
      can("delete-secret") && state !== "DELETED" && state !== "DESTROYED" && el("button", { click: then("secret-delete", "Deleted. It can be brought back.") }, "Delete"),
      can("destroy-secret") && state !== "DESTROYED" && el("button", { class: "bad", click: () => destroySecret(name) }, "Destroy"),
      cancel("Close")));
}

function destroySecret(name) {
  form("Destroy " + name, [
    el("p", {}, "Every version is deleted for good. No backup of the vault can open it again."),
    field("Type the name to go on", el("input", { name: "confirm", required: true, autocomplete: "off", spellcheck: "false" })),
  ], "Destroy", async (values) => {
    if (values.confirm !== name) throw new Error("That is not the name.");
    await ask("secret-destroy", { name, confirm: values.confirm });
    closeDialog(); note("Destroyed."); show();
  }, true);
}

// ---- keys ------------------------------------------------------------------

function keysView() {
  return el("section", { class: "card" }, el("h2", {}, "Encryption keys"),
    el("p", { class: "soft" }, "UDB encrypts and signs with them. The key itself never leaves the broker."),
    can("create-transit-key") && el("div", { class: "bar" }, el("button", { class: "main", click: newKey }, "New key")),
    listing("keys", ["Name", "Algorithm", "Active version", "Versions", ""], (key) => [
      el("span", { class: "mono" }, key.name), key.algorithm, String(key.version), String(key.versions),
      [
        key.algorithm.startsWith("aes") && can("encrypt") && el("button", { click: () => tryKey(key.name, "encrypt") }, "Encrypt"),
        " ",
        key.algorithm.startsWith("aes") && can("decrypt") && el("button", { click: () => tryKey(key.name, "decrypt") }, "Decrypt"),
        " ",
        can("rotate-transit-key") && el("button", { click: () => rotateKey(key.name) }, "Rotate"),
      ].filter(Boolean),
    ], "There is no key you may see."));
}

function newKey() {
  form("New key", [
    field("Name, with folders: billing/cards", el("input", { name: "name", required: true, autocomplete: "off", spellcheck: "false" })),
    field("What for", el("select", { name: "algorithm" },
      el("option", { value: "aes256-gcm-siv" }, "Encrypt and decrypt (aes256-gcm-siv)"),
      el("option", { value: "ed25519" }, "Sign and verify (ed25519)"),
      el("option", { value: "hmac-sha256" }, "Check codes (hmac-sha256)"))),
  ], "Create", async (values) => {
    await ask("key-create", { name: values.name.trim(), algorithm: values.algorithm });
    closeDialog(); note("Created."); show();
  });
}

function rotateKey(name) {
  form("Rotate " + name, [el("p", {}, "New text is encrypted with a new version. Text encrypted before still decrypts.")],
    "Rotate", async () => {
      const key = await ask("key-rotate", { name });
      closeDialog(); note(name + " now uses version " + key.version + "."); show();
    });
}

function tryKey(name, call) {
  const encrypt = call === "encrypt";
  form((encrypt ? "Encrypt with " : "Decrypt with ") + name,
    [field(encrypt ? "Text" : "Encrypted text", el("textarea", { name: "text", required: true, spellcheck: "false" }))],
    encrypt ? "Encrypt" : "Decrypt", async (values) => {
      const text = encrypt ? values.text.replaceAll("\r\n", "\n") : values.text.trim();
      const answer = await ask(call, { name, text });
      showValue(encrypt ? "Encrypted text" : "Text", answer.text);
    });
}

// ---- database logins -------------------------------------------------------

function loginsView() {
  return el("section", { class: "card" }, el("h2", {}, "Database logins"),
    el("p", { class: "soft" }, "A database user made for you, which ends by itself."),
    can("generate-db-credentials") && el("div", { class: "bar" }, el("button", { class: "main", click: newLogin }, "New login")),
    listing("logins", ["User", "Role", "State", "Ends", ""], (login) => [
      el("span", { class: "mono" }, login.name), login.role, login.state, when(login.ends),
      [can("revoke-db-credentials") && el("button", { class: "bad", click: () => endLogin(login) }, "End")].filter(Boolean),
    ], "No login is open that you may see."));
}

function newLogin() {
  form("New database login", [
    field("Role", el("input", { name: "role", required: true, autocomplete: "off", spellcheck: "false" })),
    field("Minutes", el("input", { name: "minutes", type: "number", min: "1", max: "1440", value: "60", required: true })),
  ], "Create", async (values) => {
    const login = await ask("login-create", { name: values.role.trim(), ttl_seconds: Number(values.minutes) * 60 });
    show();
    showValue("Database login", "user: " + login.name + "\npassword: " + login.password,
      "It ends in " + Math.round(login.ttl_seconds / 60) + " minutes. The password is shown only now.");
  });
}

function endLogin(login) {
  form("End " + login.name, [field("Reason, kept in the audit log", el("input", { name: "reason", required: true }))],
    "End it", async (values) => {
      await ask("login-revoke", { lease: login.lease, reason: values.reason });
      closeDialog(); note("The login no longer works."); show();
    }, true);
}

// ---- status ----------------------------------------------------------------

function statusView() {
  const state = el("p", { class: "soft" }, "Loading ...");
  if (can("seal-status")) {
    ask("status").then((status) => {
      state.className = status.closed || !status.master_key ? "bad" : "";
      state.textContent = status.closed
        ? "The vault is closed: the broker has no master key. Set UDB_ENCRYPTION_KEY on the broker and start it again."
        : status.master_key ? "The vault is open, and its master key is set."
          : "The vault is open WITHOUT a master key. That is for development only.";
    }).catch((error) => { state.className = "bad"; state.textContent = error.message; });
  } else state.textContent = "You may not see the state of the vault (udb:vault:seal-status).";
  const rights = me.scopes.filter((scope) => scope.startsWith("udb:vault:") || ADMIN.includes(scope));
  return [
    el("section", { class: "card" }, el("h2", {}, "Vault"), state),
    el("section", { class: "card" }, el("h2", {}, "Your account"),
      table(["", ""], [["User", me.user], ["Tenant", me.tenant], ["Project", me.project || "none"], ["Broker", me.broker]], ""),
      el("p", {}, rights.length ? "What you may do in the vault:" : "Your account may do nothing in the vault. Ask for a scope that starts with udb:vault:."),
      el("p", { class: "mono soft" }, rights.join("  ")),
      el("p", { class: "soft" }, "Rules can limit this to some names. A name you may not list is not shown.")),
  ];
}

// ---- frame -----------------------------------------------------------------

const VIEWS = {
  secrets: ["Secrets", secretsView, "list-secrets"],
  keys: ["Keys", keysView, "read-key"],
  logins: ["Database logins", loginsView, "list-db-credentials"],
  status: ["Status", statusView, null],
};

function show() {
  const open = Object.entries(VIEWS).filter(([, [, , right]]) => !right || can(right));
  if (!open.some(([name]) => name === view)) view = open[0][0];
  byId("app").replaceChildren(
    el("header", {}, el("h1", {}, "UDB vault"),
      el("nav", {}, open.map(([name, [title]]) => el("button", {
        "aria-current": name === view ? "page" : null, click: () => { view = name; show(); },
      }, title))),
      el("div", { class: "who" }, el("div", { class: "soft" }, me.broker),
        el("button", { click: doing(async () => { await ask("sign-out"); signedOut(); note("Signed out."); }) }, "Sign out"))),
    el("main", {}, VIEWS[view][1]()));
}

function signedOut() {
  me = null; prefix = "";
  clearTimeout(idleTimer);
  if (byId("dialog").open) closeDialog();
  signInView({});
}

function watchIdle() {
  clearTimeout(idleTimer);
  if (me && me.idle_seconds) {
    idleTimer = setTimeout(() => {
      ask("sign-out").catch(() => {});
      signedOut(); note("You were signed out because the page was not used.", true);
    }, me.idle_seconds * 1000);
  }
}

function signInView(known) {
  let second = null;
  const code = el("div", { hidden: true }, field("Code", el("input", { name: "code", inputmode: "numeric", autocomplete: "one-time-code" })));
  const own = el("div", { hidden: true },
    field("New password", el("input", { name: "new_password", type: "password", autocomplete: "new-password" })),
    field("New password again", el("input", { name: "new_again", type: "password", autocomplete: "new-password" })));
  const about = el("p", { class: "soft" });
  const password = el("input", { name: "password", type: "password", required: true, autocomplete: "current-password" });
  byId("app").replaceChildren(el("form", {
    class: "card sign-in",
    submit: doing(async (event) => {
      const values = Object.fromEntries(new FormData(event.target));
      if (!own.hidden) {
        if (values.new_password !== values.new_again) throw new Error("The two new passwords differ.");
        await ask("own-password", values);
        password.value = values.new_password; values.password = values.new_password; values.code = "";
        own.hidden = true; second = null; code.hidden = true; about.textContent = "";
        for (const input of own.querySelectorAll("input")) input.value = "";
        note("Your password was changed.");
      }
      const answer = await ask("sign-in", { ...values, code_id: second ? second.code_id : "" });
      if (answer.new_password) {
        own.hidden = false;
        about.textContent = "This password was given to you for the first sign-in only. Choose your own.";
        own.querySelector("input").focus();
        return;
      }
      if (answer.second_factor) {
        if (second) throw new Error("That code was not accepted.");
        second = answer; code.hidden = false;
        about.textContent = answer.sent_to ? "A code was sent to " + answer.sent_to + "." : "Enter the code of your authenticator app.";
        code.querySelector("input").focus();
        return;
      }
      me = answer; password.value = ""; watchIdle(); show();
    }),
  }, el("h1", {}, "UDB vault"), el("p", { class: "soft" }, "Sign in with your UDB account", known.broker ? " at " + known.broker : "", "."),
    field("Tenant", el("input", { name: "tenant", value: known.tenant || "", autocomplete: "organization", required: true })),
    field("Project (when your account has several)", el("input", { name: "project", value: known.project || "", autocomplete: "off" })),
    field("User name", el("input", { name: "username", required: true, autocomplete: "username" })),
    field("Password", password), code, about, own,
    el("div", { class: "bar" }, el("button", { class: "main" }, "Sign in"))));
}

async function start() {
  try {
    const answer = await ask("me");
    if (answer.user) { me = answer; watchIdle(); show(); } else signInView(answer);
  } catch (error) { signInView({}); note(error.message, true); }
}
