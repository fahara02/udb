"use strict";
// Live broker-restart recovery (parity with the Go SDK's TestLiveBrokerRestartRecovery).
// Skipped unless UDB_LIVE_SDK_TESTS=1 and UDB_LIVE_BROKER_RESTART_CMD names a
// command (run with sh -c) that restarts the broker on the same addresses and
// KEEPS its database (sessions, users and tenant ids survive); a reset that
// recreates the database is a different scenario.
//
// The same connectEnterprise session must reconnect by itself and keep working
// on the data plane (GetCapabilities) and the native control plane
// (ValidateSession). While the broker is down a call may fail UNAVAILABLE; any
// other failure, or no recovery within 90s, fails the test.
//
// Across that restart the sessions are also revoked (the client must sign in
// again by itself), and the grant of a running service account is replaced (the
// client must adopt the new scopes and carry on).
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
const node_assert_1 = require("node:assert");
const node_child_process_1 = require("node:child_process");
const node_test_1 = require("node:test");
const grpc = __importStar(require("@grpc/grpc-js"));
const project_1 = require("./project");
const RECOVERY_MS = 90_000;
const AUTHN = "udb.core.authn.services.v1.AuthnService";
const AUTHZ = "udb.core.authz.services.v1.AuthzService";
const restartCommand = process.env.UDB_LIVE_BROKER_RESTART_CMD?.trim() ?? "";
function requiredEnv(name) {
    const value = process.env[name]?.trim();
    if (!value)
        throw new Error(`${name} is required when UDB_LIVE_SDK_TESTS=1`);
    return value;
}
function runRestart(command) {
    return new Promise((resolve, reject) => {
        const child = (0, node_child_process_1.spawn)("sh", ["-c", command], { stdio: "inherit" });
        child.on("error", reject);
        child.on("exit", (code, signal) => code === 0 ? resolve() : reject(new Error(`UDB_LIVE_BROKER_RESTART_CMD exited with ${code ?? signal}`)));
    });
}
/** Create an ACTIVE service account with a typed grant as `admin` and sign it in. */
async function grantedServiceSession(admin, scopes) {
    const username = `sdk-restart-ts-${Date.now()}`;
    const password = `Restart#${Date.now()}`;
    const tenant = admin.canonicalTenantId;
    const project = admin.canonicalProjectId;
    const native = (method, request) => admin.nativeCore.unary(AUTHN, method, request);
    const created = await native("CreateUser", {
        username,
        email: `${username}@example.invalid`,
        password,
        full_name: "SDK live restart account",
        tenant_id: tenant,
        project_id: project,
        account_kind: "ACCOUNT_KIND_SERVICE_ACCOUNT",
    });
    const userId = created.user.user_id;
    await native("ChangeUserStatus", { user_id: userId, new_status: "USER_STATUS_ACTIVE", reason: "sdk live broker restart" });
    const granted = await native("CreateServiceAccountGrant", {
        tenant_id: tenant,
        user_id: userId,
        project_id: project,
        service_identity: `spiffe://ci.udb/${username}`,
        approved_scopes: scopes,
        reason: "sdk live broker restart",
    });
    const session = await project_1.UdbProject.connectEnterprise({
        target: requiredEnv("UDB_GRPC_TARGET"),
        authTarget: requiredEnv("UDB_AUTH_GRPC_TARGET"),
        username,
        password,
        tenantCode: requiredEnv("UDB_LIVE_TENANT"),
        projectId: project,
        purpose: "ts.live.broker-restart.service",
        deadlineMs: 5_000,
    });
    return { session, userId, revision: granted.grant.revision };
}
async function revokeSession(udb) {
    const token = await udb.currentToken();
    await udb.nativeCore.unary(AUTHN, "Logout", { session_id: token?.sessionId ?? "", revoke_reason: "sdk live broker restart" });
}
/** Let the stored bearer come due, so the next call has to renew it. */
async function expireBearer(udb) {
    const store = udb.tokenStore;
    await store.save({ ...(await store.load()), expiresAt: Date.now() - 1_000 });
}
(0, node_test_1.test)("live broker restart: the same session recovers on the data and native planes", {
    skip: process.env.UDB_LIVE_SDK_TESTS === "1" && restartCommand
        ? false
        : "requires a live broker and UDB_LIVE_BROKER_RESTART_CMD",
    timeout: 4 * 60_000,
}, async () => {
    const target = requiredEnv("UDB_GRPC_TARGET");
    const session = await project_1.UdbProject.connectEnterprise({
        target,
        authTarget: requiredEnv("UDB_AUTH_GRPC_TARGET"),
        username: requiredEnv("UDB_LIVE_USERNAME"),
        password: requiredEnv("UDB_LIVE_PASSWORD"),
        tenantCode: requiredEnv("UDB_LIVE_TENANT"),
        projectId: requiredEnv("UDB_LIVE_PROJECT"),
        purpose: "ts.live.broker-restart",
        deadlineMs: 5_000,
    });
    let service = null;
    try {
        service = await grantedServiceSession(session, ["udb:authz:check-access", "udb:authz:check-access-for"]);
        const svc = service.session;
        const serviceUserId = service.userId;
        const serviceProbe = () => svc.nativeCore.unary(AUTHZ, "CheckAccess", { user_id: serviceUserId, object: "sdk-live-restart", action: "read" });
        const probes = [
            ["data GetCapabilities", () => session.data.get_capabilities({})],
            ["native ValidateSession", () => session.validateSession(session.bearer())],
        ];
        for (const [name, call] of probes) {
            try {
                await call();
            }
            catch (err) {
                node_assert_1.strict.fail(`before restart, ${name}: code=${err.code}`);
            }
        }
        await serviceProbe();
        // Replacing the grant ends the service's bearer too, so it signs out first.
        await revokeSession(svc);
        const narrowed = ["udb:authz:check-access"];
        await session.nativeCore.unary(AUTHN, "ReplaceServiceAccountGrant", {
            tenant_id: session.canonicalTenantId,
            user_id: service.userId,
            project_id: session.canonicalProjectId,
            approved_scopes: narrowed,
            expected_revision: service.revision,
            reason: "sdk live broker restart",
        });
        await revokeSession(session);
        await runRestart(restartCommand);
        await expireBearer(svc);
        await expireBearer(session);
        probes.push(["service CheckAccess", serviceProbe]);
        for (const [name, call] of probes) {
            const deadline = Date.now() + RECOVERY_MS;
            for (;;) {
                try {
                    await call();
                    break;
                }
                catch (err) {
                    const code = err.code;
                    if (code !== grpc.status.UNAVAILABLE) {
                        node_assert_1.strict.fail(`after restart, ${name} on the same session: code=${String(code)} err=${String(err)}`);
                    }
                    if (Date.now() > deadline)
                        node_assert_1.strict.fail(`after restart, ${name} stayed UNAVAILABLE for 90s: ${String(err)}`);
                    await new Promise((resolve) => setTimeout(resolve, 250));
                }
            }
        }
        node_assert_1.strict.equal(session.credentialError(), null, "the session reports a credential failure after the restart");
        node_assert_1.strict.equal(svc.credentialError(), null, "the service session reports a credential failure");
        node_assert_1.strict.deepEqual(svc.principal().scopes, narrowed, "the replaced grant's scopes are adopted");
    }
    finally {
        service?.session.close();
        session.close();
    }
});
