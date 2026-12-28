"use strict";
// UdbProject.forTenant (parity with the Go SDK's tenant_exchange_test.go). A
// service connected to its home tenant gets a client in a member tenant whose
// short-lived exchanged token (no refresh token) is exchanged again before it
// expires, and at once when the broker refuses it; while that re-exchange is
// refused calls fail locally. Run with Node's built-in runner over compiled JS:
// npx tsc -p tsconfig.test.json && node --test dist-test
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
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const node_assert_1 = require("node:assert");
const node_path_1 = __importDefault(require("node:path"));
const node_test_1 = require("node:test");
const grpc = __importStar(require("@grpc/grpc-js"));
const protoLoader = __importStar(require("@grpc/proto-loader"));
const project_1 = require("./project");
const protoRoot_1 = require("./protoRoot");
const HOME_TENANT = "11111111-1111-4111-8111-111111111111";
const MEMBER_TENANT = "22222222-2222-4222-8222-222222222222";
const MEMBER_PROJECT = "33333333-3333-4333-8333-333333333333";
const SERVICE_USER = "44444444-4444-4444-8444-444444444444";
const CACHE = "udb.core.cache.services.v1.CacheService";
const root = (0, protoRoot_1.defaultProtoRoot)();
const loaded = grpc.loadPackageDefinition(protoLoader.loadSync(["udb/core/authn/services/v1/authn_service.proto", "udb/core/cache/services/v1/cache_service.proto"], {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [root, node_path_1.default.resolve(root, "../third_party/googleapis")],
}));
function principal(tenant, project) {
    return { principal_id: "svc", subject: "svc", tenant_id: tenant, project_id: project, user_id: SERVICE_USER, scopes: [] };
}
function failure(code, message) {
    return Object.assign(new Error(message), { code, details: message, metadata: new grpc.Metadata() });
}
function unixIn(ms) {
    return String(Math.floor((Date.now() + ms) / 1000));
}
/** Issues a home bearer for an API key, mints member-tenant tokens for that home
 *  bearer, and serves an Increment that accepts only the newest member token. */
class ExchangeBroker {
    target = "";
    server = null;
    ttlMs = 3_600_000;
    homeBearer = "";
    keyExchanges = 0;
    memberToken = "";
    exchanges = 0;
    exchangeAttempts = 0;
    exchangeTenantHeaders = [];
    incrementTenantHeaders = [];
    refused = 0;
    refuseExchange = false;
    wrongTenant = "";
    async start() {
        const server = new grpc.Server();
        const unary = (reply) => (call, callback) => {
            try {
                callback(null, reply(call.request, call.metadata));
            }
            catch (err) {
                callback(err);
            }
        };
        server.addService(loaded.udb.core.authn.services.v1.AuthnService.service, {
            Authenticate: unary((request) => {
                if (request.api_key === "svc-key") {
                    this.keyExchanges += 1;
                    this.homeBearer = this.keyExchanges === 1 ? "home-key" : `home-key-${this.keyExchanges}`;
                    return { access_token: this.homeBearer, expires_at_unix: unixIn(3_600_000), principal: principal(HOME_TENANT, "") };
                }
                if (String(request.bearer_token ?? "").startsWith("member-")) {
                    return { expires_at_unix: unixIn(this.ttlMs), principal: principal(MEMBER_TENANT, MEMBER_PROJECT) };
                }
                throw failure(grpc.status.UNAUTHENTICATED, "unknown credential");
            }),
            ExchangeServiceTokenForTenant: unary((request, headers) => {
                this.exchangeAttempts += 1;
                this.exchangeTenantHeaders.push(headers.get("x-tenant-id").map(String));
                if (headers.get("authorization")[0] !== `Bearer ${this.homeBearer}`) {
                    throw failure(grpc.status.UNAUTHENTICATED, "the exchange requires the home bearer");
                }
                if (this.refuseExchange)
                    throw failure(grpc.status.PERMISSION_DENIED, "no active membership");
                this.exchanges += 1;
                this.memberToken = `member-${this.exchanges}`;
                return {
                    access_token: this.memberToken,
                    expires_at_unix: unixIn(this.ttlMs),
                    tenant_id: this.wrongTenant || request.target_tenant_id,
                    project_id: MEMBER_PROJECT,
                    membership_id: "membership-1",
                };
            }),
        });
        server.addService(loaded.udb.core.cache.services.v1.CacheService.service, {
            Increment: unary((_request, headers) => {
                this.incrementTenantHeaders.push(headers.get("x-tenant-id").map(String));
                if (headers.get("authorization")[0] !== `Bearer ${this.memberToken}`) {
                    this.refused += 1;
                    throw failure(grpc.status.UNAUTHENTICATED, "invalid credential");
                }
                return { value: "1" };
            }),
        });
        const port = await new Promise((resolve, reject) => server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (err, bound) => err ? reject(err) : resolve(bound)));
        this.target = `127.0.0.1:${port}`;
        this.server = server;
    }
    stop() {
        this.server?.forceShutdown();
        this.server = null;
    }
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
function increment(udb) {
    return udb.core.unary(CACHE, "Increment", { namespace: "limits", key: "gateway", delta: 1 });
}
async function connectHome(broker) {
    return project_1.UdbProject.connect({
        target: broker.target,
        tenantId: HOME_TENANT,
        purpose: "ts.test.for-tenant",
        deadlineMs: 2_000,
        credentials: { apiKey: "svc-key" },
    });
}
(0, node_test_1.test)("forTenant exchanges the home bearer and keeps the member token fresh", async () => {
    const broker = new ExchangeBroker();
    broker.ttlMs = 3_000;
    await broker.start();
    const home = await connectHome(broker);
    let member = null;
    try {
        member = await home.forTenant(MEMBER_TENANT, MEMBER_PROJECT);
        node_assert_1.strict.equal(member.canonicalTenantId, MEMBER_TENANT);
        node_assert_1.strict.equal(member.canonicalProjectId, MEMBER_PROJECT);
        node_assert_1.strict.equal(member.principal()?.user_id, SERVICE_USER);
        node_assert_1.strict.equal(member.bearer(), "Bearer member-1");
        node_assert_1.strict.ok(member.bearerExpiresAt(), "the member client reports its token expiry");
        node_assert_1.strict.equal(home.bearer(), "Bearer home-key", "forTenant must not change the home credential");
        for (let i = 0; i < 3; i += 1)
            await increment(member);
        node_assert_1.strict.equal(broker.exchanges, 1, "three calls on a fresh token exchanged again");
        node_assert_1.strict.deepEqual(broker.incrementTenantHeaders[0], [MEMBER_TENANT]);
        node_assert_1.strict.deepEqual(broker.exchangeTenantHeaders[0], [HOME_TENANT]);
        // A 3s token renews at 80% of its life: a re-exchange before it expires.
        const deadline = Date.now() + 6_000;
        while (broker.exchanges < 2) {
            if (Date.now() > deadline)
                node_assert_1.strict.fail("the member token was not exchanged again before it expired");
            await sleep(50);
        }
        await increment(member);
        node_assert_1.strict.equal(member.bearer(), `Bearer member-${broker.exchanges}`);
        node_assert_1.strict.equal(member.credentialError(), null);
        node_assert_1.strict.equal(broker.refused, 0, "a member call carried a stale token");
    }
    finally {
        member?.close();
        home.close();
        broker.stop();
    }
});
(0, node_test_1.test)("forTenant: a refused member token fails closed while the re-exchange backs off", async () => {
    const broker = new ExchangeBroker();
    await broker.start();
    const home = await connectHome(broker);
    let member = null;
    try {
        member = await home.forTenant(MEMBER_TENANT);
        broker.memberToken = "revoked";
        broker.refuseExchange = true;
        await node_assert_1.strict.rejects(increment(member), (e) => e.code === grpc.status.UNAUTHENTICATED);
        for (let i = 0; i < 20; i += 1) {
            await node_assert_1.strict.rejects(increment(member), (e) => e.code === grpc.status.UNAUTHENTICATED);
        }
        node_assert_1.strict.ok(member.credentialError(), "the refused member client reports its credential failure");
        node_assert_1.strict.equal(broker.refused, 1, "the refused member token was resent");
        node_assert_1.strict.ok(broker.exchangeAttempts <= 4, `${broker.exchangeAttempts} exchange attempts: one per call`);
        broker.refuseExchange = false;
        const deadline = Date.now() + 10_000;
        while (member.credentialError()) {
            if (Date.now() > deadline)
                node_assert_1.strict.fail(`no recovery: ${member.credentialError()?.message}`);
            await sleep(50);
        }
        await increment(member);
    }
    finally {
        member?.close();
        home.close();
        broker.stop();
    }
});
(0, node_test_1.test)("forTenant refuses a token for another tenant and a non-canonical tenant id", async () => {
    const broker = new ExchangeBroker();
    broker.wrongTenant = "55555555-5555-4555-8555-555555555555";
    await broker.start();
    const home = await connectHome(broker);
    try {
        await node_assert_1.strict.rejects(home.forTenant(MEMBER_TENANT), /returned a token for tenant/);
        for (const bad of ["", "acme", "ABCDEF01-2345-4678-89AB-CDEF01234567"]) {
            await node_assert_1.strict.rejects(home.forTenant(bad), /canonical/);
        }
        node_assert_1.strict.equal(broker.exchangeAttempts, 1, "a non-canonical tenant reached the broker");
    }
    finally {
        home.close();
        broker.stop();
    }
});
(0, node_test_1.test)("forTenant renews a refused home bearer and repeats the exchange once", async () => {
    const broker = new ExchangeBroker();
    await broker.start();
    const home = await connectHome(broker);
    let member = null;
    try {
        broker.homeBearer = "lost-by-the-broker";
        member = await home.forTenant(MEMBER_TENANT);
        node_assert_1.strict.equal(broker.exchangeAttempts, 2);
        node_assert_1.strict.equal(broker.exchanges, 1);
    }
    finally {
        member?.close();
        home.close();
        broker.stop();
    }
});
