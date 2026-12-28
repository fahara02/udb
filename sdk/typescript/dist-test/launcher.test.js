"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
// Recursion guard for the `udb` CLI launcher (bin/udb.js).
//
// Inside an npm script PATH starts with node_modules/.bin, so `which udb` finds
// the launcher's own shim. Probing a launcher with `--version` used to start the
// launcher again, which probed PATH again: unbounded recursion. These tests run
// the real launcher with launcher copies and shims on PATH and count every
// process the fake binary and the shims see.
const node_assert_1 = require("node:assert");
const node_child_process_1 = require("node:child_process");
const fs = __importStar(require("node:fs"));
const os = __importStar(require("node:os"));
const path = __importStar(require("node:path"));
const node_test_1 = require("node:test");
const LAUNCHER = path.resolve(__dirname, "..", "bin", "udb.js");
const POSIX = process.platform !== "win32";
function launcherVersion() {
    const m = /const UDB_VERSION = "([^"]+)"/.exec(fs.readFileSync(LAUNCHER, "utf8"));
    node_assert_1.strict.ok(m, "launcher declares UDB_VERSION");
    return m[1];
}
function lines(file) {
    if (!fs.existsSync(file))
        return [];
    return fs.readFileSync(file, "utf8").split(/\r?\n/).filter((l) => l.length > 0);
}
function rig() {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "udb-launcher-test-"));
    const record = path.join(root, "record.log");
    const cache = path.join(root, "cache");
    fs.mkdirSync(cache);
    const env = { ...process.env };
    delete env.UDB_BIN;
    delete env.UDB_LAUNCHER_ACTIVE;
    // Windows spells it `Path`; drop every spelling so the PATH set below is the only one.
    for (const k of Object.keys(env))
        if (k.toUpperCase() === "PATH")
            delete env[k];
    env.UDB_CACHE_DIR = cache;
    env.UDB_NO_DOWNLOAD = "1";
    return { root, record, cache, env };
}
function writeExec(file, body) {
    fs.writeFileSync(file, body);
    fs.chmodSync(file, 0o755);
}
// A copy of the launcher that records each time it runs (it still names the
// guard variable, as every launcher copy does).
function launcherCopy(dir, record) {
    const src = fs.readFileSync(LAUNCHER, "utf8").split("\n");
    src.splice(1, 0, `require("fs").appendFileSync(${JSON.stringify(record)}, "launcher-copy\\n");`);
    const copy = path.join(dir, "udb");
    writeExec(copy, src.join("\n"));
    return copy;
}
function runLauncher(r, pathDirs, args) {
    // Only the test dirs plus what `which`/`where` and `node` need: a real `udb`
    // elsewhere on the developer's PATH must not leak into the result.
    const base = POSIX
        ? [path.dirname(process.execPath), "/usr/bin", "/bin"]
        : [path.dirname(process.execPath), path.join(process.env.SystemRoot ?? "C:\\Windows", "System32")];
    const env = { ...r.env, PATH: [...pathDirs, ...base].join(path.delimiter) };
    const started = Date.now();
    const res = (0, node_child_process_1.spawnSync)(process.execPath, [LAUNCHER, ...args], {
        env,
        encoding: "utf8",
        timeout: 30_000,
    });
    return { res, elapsedMs: Date.now() - started };
}
(0, node_test_1.test)("launcher skips its own copy, symlink and npm shim on PATH and runs the cached binary", { skip: !POSIX }, () => {
    const r = rig();
    try {
        const version = launcherVersion();
        // The real binary, served from the cache dir: records every invocation.
        writeExec(path.join(r.cache, "udb"), `#!/bin/sh\necho "fake guard=$UDB_LAUNCHER_ACTIVE $*" >> '${r.record}'\n` +
            `if [ "$1" = "--version" ]; then echo "udb ${version}"; exit 0; fi\nexit 3\n`);
        const copyDir = path.join(r.root, "copy");
        const linkDir = path.join(r.root, "link");
        const shimDir = path.join(r.root, "proj", "node_modules", ".bin");
        for (const d of [copyDir, linkDir, shimDir])
            fs.mkdirSync(d, { recursive: true });
        launcherCopy(copyDir, r.record);
        fs.symlinkSync(LAUNCHER, path.join(linkDir, "udb"));
        writeExec(path.join(shimDir, "udb"), `#!/bin/sh\necho "npm-shim" >> '${r.record}'\nexec node '${LAUNCHER}' "$@"\n`);
        const { res, elapsedMs } = runLauncher(r, [shimDir, linkDir, copyDir], ["status", "--x"]);
        node_assert_1.strict.equal(res.error, undefined, String(res.error));
        node_assert_1.strict.ok(elapsedMs < 10_000, `launcher took ${elapsedMs} ms`);
        node_assert_1.strict.equal(res.status, 3, `exit code propagated; stderr: ${res.stderr}`);
        // Exactly one probe of the cached binary and one exec: no launcher ran again.
        node_assert_1.strict.deepEqual(lines(r.record), ["fake guard=1 --version", "fake guard=1 status --x"]);
    }
    finally {
        fs.rmSync(r.root, { recursive: true, force: true });
    }
});
(0, node_test_1.test)("a launcher shim it cannot recognise is probed at most a bounded number of times", { skip: !POSIX }, () => {
    const r = rig();
    try {
        const version = launcherVersion();
        writeExec(path.join(r.cache, "udb"), `#!/bin/sh\necho "fake $*" >> '${r.record}'\n` +
            `if [ "$1" = "--version" ]; then echo "udb ${version}"; exit 0; fi\nexit 0\n`);
        // A wrapper that does not name the guard variable and is not in node_modules/.bin.
        const wrapDir = path.join(r.root, "wrap");
        fs.mkdirSync(wrapDir);
        writeExec(path.join(wrapDir, "udb"), `#!/bin/sh\necho "wrapper" >> '${r.record}'\nexec node '${LAUNCHER}' "$@"\n`);
        const { res, elapsedMs } = runLauncher(r, [wrapDir], ["ping"]);
        node_assert_1.strict.equal(res.error, undefined, String(res.error));
        node_assert_1.strict.ok(elapsedMs < 10_000, `launcher took ${elapsedMs} ms`);
        node_assert_1.strict.equal(res.status, 0, res.stderr);
        // Probe: wrapper -> nested launcher (skips PATH, checks the cache, runs the
        // cached binary with --version). Exec: the same once more with the real args.
        node_assert_1.strict.deepEqual(lines(r.record), [
            "wrapper",
            "fake --version",
            "fake --version",
            "wrapper",
            "fake --version",
            "fake ping",
        ]);
    }
    finally {
        fs.rmSync(r.root, { recursive: true, force: true });
    }
});
(0, node_test_1.test)("a nested launcher never probes PATH", () => {
    const r = rig();
    try {
        const dir = path.join(r.root, "copy");
        fs.mkdirSync(dir);
        launcherCopy(dir, r.record);
        if (!POSIX) {
            fs.writeFileSync(path.join(dir, "udb.cmd"), `@echo launcher-cmd>>"${r.record}"\r\n@node "${LAUNCHER}" %*\r\n`);
        }
        r.env.UDB_LAUNCHER_ACTIVE = "1";
        const { res, elapsedMs } = runLauncher(r, [dir], ["--help"]);
        node_assert_1.strict.equal(res.error, undefined, String(res.error));
        node_assert_1.strict.ok(elapsedMs < 10_000, `launcher took ${elapsedMs} ms`);
        // No cached binary and downloads disabled: the launcher gives up cleanly.
        node_assert_1.strict.equal(res.status, 127, res.stderr);
        node_assert_1.strict.deepEqual(lines(r.record), []);
    }
    finally {
        fs.rmSync(r.root, { recursive: true, force: true });
    }
});
(0, node_test_1.test)("top-level launcher never runs a launcher copy or Windows shim found on PATH", () => {
    const r = rig();
    try {
        const dir = path.join(r.root, "copy");
        fs.mkdirSync(dir);
        launcherCopy(dir, r.record);
        if (!POSIX) {
            fs.writeFileSync(path.join(dir, "udb.cmd"), `@echo launcher-cmd>>"${r.record}"\r\n@node "${LAUNCHER}" %*\r\n`);
        }
        const { res, elapsedMs } = runLauncher(r, [dir], ["--help"]);
        node_assert_1.strict.equal(res.error, undefined, String(res.error));
        node_assert_1.strict.ok(elapsedMs < 10_000, `launcher took ${elapsedMs} ms`);
        node_assert_1.strict.equal(res.status, 127, res.stderr);
        node_assert_1.strict.deepEqual(lines(r.record), []);
    }
    finally {
        fs.rmSync(r.root, { recursive: true, force: true });
    }
});
