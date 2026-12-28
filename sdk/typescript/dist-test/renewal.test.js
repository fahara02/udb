"use strict";
// A refused bearer on a stream, and a grant that changes while the client runs.
// Run with Node's built-in runner over compiled JS:
// npx tsc -p tsconfig.test.json && node --test dist-test/renewal.test.js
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
const liveQuery_1 = require("./liveQuery");
const project_1 = require("./project");
const protoRoot_1 = require("./protoRoot");
const stores_1 = require("./stores");
const TENANT = "11111111-1111-4111-8111-111111111111";
const PROJECT = "22222222-2222-4222-8222-222222222222";
const CACHE = "udb.core.cache.services.v1.CacheService";
const root = (0, protoRoot_1.defaultProtoRoot)();
const loaded = grpc.loadPackageDefinition(protoLoader.loadSync([
    "udb/core/authn/services/v1/authn_service.proto",
    "udb/core/cache/services/v1/cache_service.proto",
    "udb/core/livequery/services/v1/livequery_service.proto",
    "udb/services/v1/data_broker.proto",
], {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [root, node_path_1.default.resolve(root, "../third_party/googleapis")],
}));
function refusal(code, message) {
    return Object.assign(new Error(message), { code, details: message, metadata: new grpc.Metadata() });
}
/** Accepts only the newest bearer, on unary calls and streams, for a service
 *  account or a person whose grant can change. */
class RevocableBroker {
    target = "";
    server = null;
    issued = 0;
    current = "";
    scopes = ["data:read"];
    since = [];
    sentScopes = "";
    loginScopes = [];
    principal(requested = []) {
        return {
            tenant_id: TENANT,
            project_id: PROJECT,
            user_id: "user-1",
            principal_id: "principal-1",
            subject: "gateway",
            service_identity: "",
            scopes: requested.length ? requested : this.scopes,
        };
    }
    /** The broker refuses a requested scope the account no longer has. */
    grant(requested) {
        if (requested.some((scope) => !this.scopes.includes(scope))) {
            throw refusal(grpc.status.PERMISSION_DENIED, "requested scope is not granted");
        }
    }
    check(headers) {
        this.sentScopes = String(headers.get("x-scopes")[0] ?? "");
        if (headers.get("authorization")[0] !== `Bearer ${this.current}`) {
            throw refusal(grpc.status.UNAUTHENTICATED, "invalid credential");
        }
    }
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
        const streaming = (serve) => (call) => {
            try {
                this.check(call.metadata);
                serve(call);
            }
            catch (err) {
                call.emit("error", err);
            }
        };
        const next = () => {
            this.issued += 1;
            this.current = `tok-${this.issued}`;
            return this.current;
        };
        const expires = () => String(Math.floor(Date.now() / 1000) + 3600);
        server.addService(loaded.udb.core.authn.services.v1.AuthnService.service, {
            Authenticate: unary((request) => {
                if (!request.api_key)
                    return { expires_at_unix: expires(), principal: this.principal() };
                this.grant(request.requested_scopes ?? []);
                return { access_token: next(), expires_at_unix: expires(), principal: this.principal(request.requested_scopes) };
            }),
            Login: unary((_request, headers) => {
                const requested = String(headers.get("x-scopes")[0] ?? "").split(",").filter(Boolean);
                this.loginScopes.push(requested.join(","));
                this.grant(requested);
                return { access_token: next(), refresh_token: "refresh", session_id: "session", access_token_expires_in: 3600 };
            }),
            RefreshToken: unary(() => {
                throw refusal(grpc.status.UNAUTHENTICATED, "refresh token is not known");
            }),
        });
        server.addService(loaded.udb.core.cache.services.v1.CacheService.service, {
            Increment: unary((_request, headers) => {
                this.check(headers);
                return { value: "1" };
            }),
        });
        // Each subscription delivers one change; the first one then loses the session.
        server.addService(loaded.udb.services.v1.DataBroker.service, {
            PublishCDC: streaming((call) => {
                this.since.push(call.request.since_event_id);
                const first = !call.request.since_event_id;
                call.write({ event_id: first ? "e1" : "e2", topic: "t", payload_json: '{"envelope_version":2,"event_type":"x","payload":{}}' });
                if (first) {
                    this.current = "revoked";
                    setTimeout(() => call.emit("error", refusal(grpc.status.UNAUTHENTICATED, "the session is gone")), 20);
                }
            }),
        });
        server.addService(loaded.udb.core.livequery.services.v1.LiveQueryService.service, {
            Subscribe: streaming((call) => {
                this.since.push(call.request.since_event_id);
                const first = !call.request.since_event_id;
                call.write({ change: { event_id: first ? "c1" : "c2", op: "LIVE_QUERY_CHANGE_OP_INSERT", row_json: "{}" } });
                if (first) {
                    this.current = "revoked";
                    setTimeout(() => call.emit("error", refusal(grpc.status.UNAUTHENTICATED, "the session is gone")), 20);
                }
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
async function newBroker(scopes) {
    const broker = new RevocableBroker();
    if (scopes)
        broker.scopes = scopes;
    await broker.start();
    return broker;
}
function connectService(broker, extra = {}) {
    return project_1.UdbProject.connect({
        target: broker.target,
        tenantId: TENANT,
        purpose: "ts.test.renewal",
        deadlineMs: 2_000,
        credentials: { apiKey: "svc-key" },
        ...extra,
    });
}
function increment(udb) {
    return udb.core.unary(CACHE, "Increment", { namespace: "limits", key: "gateway", delta: 1 });
}
(0, node_test_1.test)("consume renews a refused bearer and continues from its position", async () => {
    const broker = await newBroker();
    const udb = await connectService(broker);
    const stop = new AbortController();
    const timer = setTimeout(() => stop.abort(), 6_000);
    const seen = [];
    try {
        await udb
            .consume("", "t", (event) => {
            seen.push(event.id);
            if (event.id === "e2")
                stop.abort();
        }, { ephemeral: true, backoffMs: 20, signal: stop.signal })
            .catch((err) => console.log("consume ended", String(err)));
        node_assert_1.strict.deepEqual(seen, ["e1", "e2"]);
        node_assert_1.strict.deepEqual(broker.since, ["", "e1"]);
        node_assert_1.strict.equal(broker.issued, 2);
    }
    finally {
        clearTimeout(timer);
        udb.close();
        broker.stop();
    }
});
(0, node_test_1.test)("liveQuery renews a refused bearer and resumes", async () => {
    const broker = await newBroker();
    const udb = await connectService(broker);
    const stop = new AbortController();
    const timer = setTimeout(() => stop.abort(), 6_000);
    const seen = [];
    try {
        await (0, liveQuery_1.liveQuery)(udb, "acme.v1.Row", { backoffMs: 20, signal: stop.signal }, (event) => {
            seen.push(event.eventId);
            if (event.eventId === "c2")
                stop.abort();
        }).catch(() => undefined);
        node_assert_1.strict.deepEqual(seen, ["c1", "c2"]);
        node_assert_1.strict.equal(broker.issued, 2);
    }
    finally {
        clearTimeout(timer);
        udb.close();
        broker.stop();
    }
});
for (const [name, before, after, requested] of [
    ["scope removed", ["data:read", "data:write"], ["data:read"], undefined],
    ["scope added", ["data:read"], ["data:read", "data:write"], undefined],
    ["configured subset", ["data:read", "data:write"], ["data:read"], ["data:read"]],
    ["all scopes removed", ["data:read"], [], undefined],
]) {
    (0, node_test_1.test)(`service account adopts changed scopes: ${name}`, async () => {
        const broker = await newBroker(before);
        const udb = await connectService(broker, { scopes: requested });
        try {
            broker.scopes = after;
            broker.current = "revoked";
            await increment(udb);
            await increment(udb);
            node_assert_1.strict.equal(broker.sentScopes, after.join(","));
            node_assert_1.strict.deepEqual(udb.principal().scopes, after);
            node_assert_1.strict.equal(udb.credentialError(), null);
        }
        finally {
            udb.close();
            broker.stop();
        }
    });
}
(0, node_test_1.test)("password session signs in with its configured scopes and adopts the new grant", async () => {
    const broker = await newBroker(["data:read", "data:write"]);
    const udb = await project_1.UdbProject.connectEnterprise({
        target: broker.target,
        username: "gateway",
        password: "secret",
        tenantCode: "acme",
        purpose: "ts.test.renewal",
        deadlineMs: 2_000,
    });
    try {
        broker.scopes = ["data:read"];
        broker.current = "revoked";
        await increment(udb);
        node_assert_1.strict.equal(broker.sentScopes, "data:read");
        node_assert_1.strict.deepEqual(udb.principal().scopes, ["data:read"]);
        node_assert_1.strict.deepEqual(broker.loginScopes, ["", ""], "a re-login must not ask for the scopes last granted");
    }
    finally {
        udb.close();
        broker.stop();
    }
});
(0, node_test_1.test)("strictOmittedFields on the client applies to every table", async () => {
    for (const [client, table, strict] of [
        [true, undefined, true],
        [undefined, undefined, false],
        [true, false, false],
        [undefined, true, true],
    ]) {
        const udb = new project_1.UdbProject({ target: "127.0.0.1:1", tenantId: TENANT, purpose: "t", strictOmittedFields: client });
        udb.core.unary = async () => ({ records_json: [], omitted_fields: ["secret"] });
        const read = udb.tableOf("acme.v1.Row", { strictOmittedFields: table }).select();
        if (strict)
            await node_assert_1.strict.rejects(read, stores_1.FieldsOmittedError);
        else
            await read;
        udb.close();
    }
});
