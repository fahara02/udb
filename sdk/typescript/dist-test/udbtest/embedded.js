"use strict";
// Runs the installed real broker with its embedded PostgreSQL, for tests that need
// what a fake cannot give: real SQL, real policies, real events.
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.approvalPlanArgs = approvalPlanArgs;
exports.embeddedEnvironment = embeddedEnvironment;
exports.start = start;
exports.startPair = startPair;
const node_child_process_1 = require("node:child_process");
const node_crypto_1 = require("node:crypto");
const node_fs_1 = __importDefault(require("node:fs"));
const node_net_1 = __importDefault(require("node:net"));
const node_os_1 = __importDefault(require("node:os"));
const node_path_1 = __importDefault(require("node:path"));
const project_1 = require("../project");
const STARTUP_LIMIT_MS = 10 * 60_000;
// The broker reloads its authz snapshot on a timer; offline-written admins and
// policies are invisible until then, so wait for two reloads before the first login.
const AUTHZ_RELOAD_MS = 5_000;
function findOnPath(name) {
    const extensions = process.platform === "win32" ? [".exe", ".cmd", ""] : [""];
    for (const dir of (process.env.PATH ?? "").split(node_path_1.default.delimiter)) {
        for (const extension of extensions) {
            const candidate = node_path_1.default.join(dir, name + extension);
            if (dir && node_fs_1.default.existsSync(candidate))
                return candidate;
        }
    }
    return undefined;
}
async function reserve(reservations) {
    const server = node_net_1.default.createServer();
    await new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(0, "127.0.0.1", resolve);
    });
    reservations.push(server);
    return `127.0.0.1:${server.address().port}`;
}
function run(binary, args, options) {
    const result = (0, node_child_process_1.spawnSync)(binary, args, { cwd: options.cwd, env: options.env, stdio: ["ignore", options.log, options.log], timeout: options.timeoutMs });
    return { ok: result.status === 0, error: result.error?.message ?? `exit ${result.status}` };
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
function isListening(address) {
    const [host, port] = address.split(":");
    return new Promise((resolve) => {
        const socket = node_net_1.default.connect({ host, port: Number(port) });
        const done = (result) => {
            socket.destroy();
            resolve(result);
        };
        socket.setTimeout(1000, () => done(false));
        socket.once("connect", () => done(true));
        socket.once("error", () => done(false));
    });
}
/** The `udb` arguments that write the approval plan for the current schema. */
function approvalPlanArgs(planFile) {
    return ["plan", "--emit-approval-plan", planFile];
}
/** The child environment: the caller's environment without another project's
 *  listeners, database DSNs or credentials (every UDB_* variable and DATABASE_URL), then
 *  the acquisition settings an isolated broker may share, the proto root and, when
 *  given, the approval plan. */
function embeddedEnvironment(source, protoRoot, approvalPlan) {
    const environment = {};
    for (const [key, value] of Object.entries(source)) {
        const upper = key.toUpperCase();
        if (!upper.startsWith("UDB_") && upper !== "DATABASE_URL")
            environment[key] = value;
    }
    for (const key of ["UDB_HOME", "UDB_POSTGRES_BINARIES_URL", "UDB_EMBEDDED_PG_ARCHIVE"]) {
        if (source[key] !== undefined)
            environment[key] = source[key];
    }
    environment.UDB_PROTO_ROOT = protoRoot;
    if (approvalPlan)
        environment.UDB_MIGRATION_APPROVAL_PLAN = approvalPlan;
    return environment;
}
async function startBroker(t, protoRootArg, policyFileArg, withPeer, options = {}) {
    const binary = node_path_1.default.resolve(process.env.UDB_TEST_BINARY || findOnPath("udb") || "");
    if (!process.env.UDB_TEST_BINARY && !findOnPath("udb")) {
        throw new Error("udbtest.start: install an embedded-capable udb or set UDB_TEST_BINARY");
    }
    const project = node_fs_1.default.mkdtempSync(node_path_1.default.join(node_os_1.default.tmpdir(), "udbtest-"));
    let protoRoot = protoRootArg;
    if (!protoRoot) {
        protoRoot = node_path_1.default.join(project, "proto");
        node_fs_1.default.mkdirSync(protoRoot, { mode: 0o700 });
    }
    protoRoot = node_path_1.default.resolve(protoRoot);
    const policyFile = policyFileArg ? node_path_1.default.resolve(policyFileArg) : undefined;
    const approvalPlan = options.approveReviewRequired ? node_path_1.default.join(project, "approval.json") : undefined;
    const environment = embeddedEnvironment(process.env, protoRoot, approvalPlan);
    // Hold reservations until every port is selected, so listeners in the same child
    // cannot receive the same ephemeral port.
    const reservations = [];
    const pgAddress = await reserve(reservations);
    const pgPort = pgAddress.split(":")[1];
    const addresses = {};
    for (const key of ["UDB_GRPC_ADDR", "UDB_AUTH_GRPC_ADDR", "UDB_WEBRTC_GRPC_ADDR", "UDB_HTTP_ADDR", "UDB_METRICS_ADDR"]) {
        addresses[key] = await reserve(reservations);
        environment[key] = addresses[key];
    }
    const logPath = node_path_1.default.join(project, "broker.log");
    const log = node_fs_1.default.openSync(logPath, "wx", 0o600);
    if (approvalPlan) {
        // A fresh cluster can hold review-required work, which the broker runs only under
        // an approved plan. Write that plan with the same binary and proto root, before
        // the broker that reads it starts.
        const planEnv = { ...environment, UDB_MIGRATION_APPROVAL_PLAN: undefined };
        const planned = run(binary, approvalPlanArgs(approvalPlan), { cwd: project, env: planEnv, log, timeoutMs: 120_000 });
        if (!planned.ok) {
            node_fs_1.default.closeSync(log);
            throw new Error(`udbtest.start: write the approval plan: ${planned.error} (private log: ${logPath})`);
        }
    }
    await Promise.all(reservations.map((server) => new Promise((resolve) => server.close(resolve))));
    const child = (0, node_child_process_1.spawn)(binary, ["dev", "up", "--embedded", "--pg-port", pgPort], {
        cwd: project,
        env: environment,
        stdio: ["ignore", log, log],
    });
    let exited = false;
    let exitError = "";
    const exit = new Promise((resolve) => {
        child.once("exit", (code, signal) => {
            exited = true;
            if (code !== 0 && code !== null)
                exitError = `exit ${code}`;
            else if (signal)
                exitError = `signal ${signal}`;
            resolve();
        });
        child.once("error", (err) => {
            exited = true;
            exitError = err.message;
            resolve();
        });
    });
    const clients = [];
    const stop = async () => {
        for (const client of clients)
            client.close();
        const stopped = run(binary, ["dev", "down", "--embedded"], { cwd: project, env: environment, log, timeoutMs: 45_000 });
        const finished = await Promise.race([exit.then(() => true), sleep(45_000).then(() => false)]);
        if (!finished)
            child.kill("SIGKILL");
        node_fs_1.default.closeSync(log);
        if (!stopped.ok)
            throw new Error(`udbtest.start: stop embedded broker: ${stopped.error} (private log: ${logPath})`);
        if (!finished)
            throw new Error("udbtest.start: embedded broker did not stop within 45 seconds");
        if (exitError)
            throw new Error(`udbtest.start: broker exit: ${exitError} (private log: ${logPath})`);
        for (const address of [pgAddress, addresses.UDB_GRPC_ADDR, addresses.UDB_AUTH_GRPC_ADDR]) {
            if (await isListening(address))
                throw new Error(`udbtest.start: shutdown left ${address} listening`);
        }
    };
    t.after(stop);
    const marker = node_path_1.default.join(project, ".udb", "dev", "bootstrap.json");
    const deadline = Date.now() + STARTUP_LIMIT_MS;
    let credentials;
    for (;;) {
        try {
            const parsed = JSON.parse(node_fs_1.default.readFileSync(marker, "utf8"));
            if (parsed.password && parsed.tenant_id) {
                credentials = parsed;
                break;
            }
        }
        catch {
            // Not written yet.
        }
        if (exited)
            throw new Error(`udbtest.start: broker exited during startup: ${exitError} (private log: ${logPath})`);
        if (Date.now() > deadline)
            throw new Error(`udbtest.start: startup exceeded 10 minutes (private log: ${logPath})`);
        await sleep(200);
    }
    const creds = credentials;
    const peerId = (0, node_crypto_1.randomUUID)();
    const peerUsername = `udbtest-peer-${peerId}`;
    const peerPassword = `UdbTestPeer#${(0, node_crypto_1.randomUUID)()}`;
    const peerTenant = (0, node_crypto_1.randomUUID)();
    if (withPeer) {
        // The peer is created offline against the dev cluster, so it needs the secrets
        // the dev broker hashes passwords and encrypts with.
        const devSecret = (file) => node_fs_1.default.readFileSync(node_path_1.default.join(project, ".udb", "dev", file), "utf8").trim();
        const provisioned = run(binary, ["auth", "bootstrap", "user", "--username", peerUsername, "--email", `${peerUsername}@udbtest.invalid`, "--password", peerPassword, "--tenant", peerTenant, "--project", "default"], {
            cwd: project,
            env: { ...environment, UDB_SESSION_HASH_SECRET: devSecret("session-secret"), UDB_ENCRYPTION_KEY: devSecret("encryption-key"), UDB_PG_DSN: creds.dsn },
            log,
            timeoutMs: 60_000,
        });
        if (!provisioned.ok)
            throw new Error(`udbtest.startPair: provision peer tenant: ${provisioned.error} (private log: ${logPath})`);
    }
    if (policyFile) {
        // Every provisioned tenant gets the same policy: the shared contract writes as both.
        for (const tenant of withPeer ? [creds.tenant_id, peerTenant] : [creds.tenant_id]) {
            const applied = run(binary, ["policy", "apply", "-f", policyFile, "--tenant", tenant], { cwd: project, env: { ...environment, UDB_PG_DSN: creds.dsn }, log, timeoutMs: 60_000 });
            if (!applied.ok)
                throw new Error(`udbtest.start: apply policy file for tenant ${tenant}: ${applied.error} (private log: ${logPath})`);
        }
    }
    await sleep(2 * AUTHZ_RELOAD_MS + 1000);
    const connect = async (username, password, tenantId) => {
        const session = await project_1.UdbProject.connectEnterprise({
            target: addresses.UDB_GRPC_ADDR,
            authTarget: addresses.UDB_AUTH_GRPC_ADDR,
            username,
            password,
            tenantId,
            projectId: "default",
            purpose: "udbtest.embedded",
            deadlineMs: 30_000,
        });
        clients.push(session);
        return session;
    };
    // Bootstrap credentials and the DSN are never printed to test output.
    const session = await connect(creds.username, creds.password, creds.tenant_id);
    return [session, withPeer ? await connect(peerUsername, peerPassword, peerTenant) : undefined];
}
/** Run the installed real broker with its embedded PostgreSQL, log in as the
 *  bootstrapped administrator, and return its tenant-scoped client. Everything stops
 *  when `t` ends. `UDB_TEST_BINARY` selects a broker binary; otherwise `udb` on PATH.
 *  It never builds a broker or runs Docker.
 *
 *  `protoRoot` names the application's proto directory; omitted, an empty project
 *  serves only the broker's native models. `policyFile` (JSON or YAML) is applied
 *  through the real `udb policy apply` command. `options.approveReviewRequired`
 *  approves review-required migration work (see StartOptions). */
async function start(t, protoRoot, policyFile, options = {}) {
    return (await startBroker(t, protoRoot, policyFile, false, options))[0];
}
/** One isolated embedded broker with two independently provisioned tenant
 *  administrators, for the full shared isolation contract. */
async function startPair(t, protoRoot, policyFile, options = {}) {
    const [first, second] = await startBroker(t, protoRoot, policyFile, true, options);
    return [first, second];
}
