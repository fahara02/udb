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

import { strict as assert } from "node:assert";
import { spawn } from "node:child_process";
import { test } from "node:test";
import * as grpc from "@grpc/grpc-js";

import { UdbProject } from "./project";

const RECOVERY_MS = 90_000;
const AUTHN = "udb.core.authn.services.v1.AuthnService";
const AUTHZ = "udb.core.authz.services.v1.AuthzService";
const restartCommand = process.env.UDB_LIVE_BROKER_RESTART_CMD?.trim() ?? "";

function requiredEnv(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`${name} is required when UDB_LIVE_SDK_TESTS=1`);
  return value;
}

function runRestart(command: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn("sh", ["-c", command], { stdio: "inherit" });
    child.on("error", reject);
    child.on("exit", (code, signal) =>
      code === 0 ? resolve() : reject(new Error(`UDB_LIVE_BROKER_RESTART_CMD exited with ${code ?? signal}`)),
    );
  });
}

/** Create an ACTIVE service account with a typed grant as `admin` and sign it in. */
async function grantedServiceSession(admin: UdbProject, scopes: string[]) {
  const username = `sdk-restart-ts-${Date.now()}`;
  const password = `Restart#${Date.now()}`;
  const tenant = admin.canonicalTenantId;
  const project = admin.canonicalProjectId;
  const native = (method: string, request: any): Promise<any> => admin.nativeCore.unary(AUTHN, method, request);
  const created = await native("CreateUser", {
    username,
    email: `${username}@example.invalid`,
    password,
    full_name: "SDK live restart account",
    tenant_id: tenant,
    project_id: project,
    account_kind: "ACCOUNT_KIND_SERVICE_ACCOUNT",
  });
  const userId: string = created.user.user_id;
  await native("ChangeUserStatus", { user_id: userId, new_status: "USER_STATUS_ACTIVE", reason: "sdk live broker restart" });
  const granted = await native("CreateServiceAccountGrant", {
    tenant_id: tenant,
    user_id: userId,
    project_id: project,
    service_identity: `spiffe://ci.udb/${username}`,
    approved_scopes: scopes,
    reason: "sdk live broker restart",
  });
  const session = await UdbProject.connectEnterprise({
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

async function revokeSession(udb: UdbProject): Promise<void> {
  const token = await udb.currentToken();
  await udb.nativeCore.unary(AUTHN, "Logout", { session_id: token?.sessionId ?? "", revoke_reason: "sdk live broker restart" });
}

/** Let the stored bearer come due, so the next call has to renew it. */
async function expireBearer(udb: UdbProject): Promise<void> {
  const store = (udb as any).tokenStore;
  await store.save({ ...(await store.load()), expiresAt: Date.now() - 1_000 });
}

test("live broker restart: the same session recovers on the data and native planes", {
  skip:
    process.env.UDB_LIVE_SDK_TESTS === "1" && restartCommand
      ? false
      : "requires a live broker and UDB_LIVE_BROKER_RESTART_CMD",
  timeout: 4 * 60_000,
}, async () => {
  const target = requiredEnv("UDB_GRPC_TARGET");
  const session = await UdbProject.connectEnterprise({
    target,
    authTarget: requiredEnv("UDB_AUTH_GRPC_TARGET"),
    username: requiredEnv("UDB_LIVE_USERNAME"),
    password: requiredEnv("UDB_LIVE_PASSWORD"),
    tenantCode: requiredEnv("UDB_LIVE_TENANT"),
    projectId: requiredEnv("UDB_LIVE_PROJECT"),
    purpose: "ts.live.broker-restart",
    deadlineMs: 5_000,
  });
  let service: Awaited<ReturnType<typeof grantedServiceSession>> | null = null;
  try {
    service = await grantedServiceSession(session, ["udb:authz:check-access", "udb:authz:check-access-for"]);
    const svc = service.session;
    const serviceUserId = service.userId;
    const serviceProbe = () => svc.nativeCore.unary(AUTHZ, "CheckAccess", { user_id: serviceUserId, object: "sdk-live-restart", action: "read" });
    const probes: Array<[string, () => Promise<unknown>]> = [
      ["data GetCapabilities", () => session.data.get_capabilities({})],
      ["native ValidateSession", () => session.validateSession(session.bearer())],
    ];
    for (const [name, call] of probes) {
      try {
        await call();
      } catch (err) {
        assert.fail(`before restart, ${name}: code=${(err as { code?: unknown }).code}`);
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
        } catch (err) {
          const code = (err as { code?: unknown }).code;
          if (code !== grpc.status.UNAVAILABLE) {
            assert.fail(`after restart, ${name} on the same session: code=${String(code)} err=${String(err)}`);
          }
          if (Date.now() > deadline) assert.fail(`after restart, ${name} stayed UNAVAILABLE for 90s: ${String(err)}`);
          await new Promise((resolve) => setTimeout(resolve, 250));
        }
      }
    }
    assert.equal(session.credentialError(), null, "the session reports a credential failure after the restart");
    assert.equal(svc.credentialError(), null, "the service session reports a credential failure");
    assert.deepEqual(svc.principal().scopes, narrowed, "the replaced grant's scopes are adopted");
  } finally {
    service?.session.close();
    session.close();
  }
});
