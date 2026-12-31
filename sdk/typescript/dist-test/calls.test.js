"use strict";
// The calls handler answers the shared cases of sdk/conformance/calls-cases.json
// through a real gRPC server, as every SDK's handler does.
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
const node_fs_1 = require("node:fs");
const node_http_1 = __importDefault(require("node:http"));
const node_path_1 = __importDefault(require("node:path"));
const node_test_1 = require("node:test");
const grpc = __importStar(require("@grpc/grpc-js"));
const protoLoader = __importStar(require("@grpc/proto-loader"));
const calls_1 = require("./calls");
const project_1 = require("./project");
const protoRoot_1 = require("./protoRoot");
const here = __dirname.endsWith("dist-test") ? node_path_1.default.dirname(__dirname) : __dirname;
const cases = JSON.parse((0, node_fs_1.readFileSync)(node_path_1.default.join(here, "../conformance/calls-cases.json"), "utf8")).cases;
const root = (0, protoRoot_1.defaultProtoRoot)();
const loaded = grpc.loadPackageDefinition(protoLoader.loadSync(["udb/core/webrtc/services/v1/webrtc_service.proto", "udb/entity/v1/error.proto"], {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [root, node_path_1.default.resolve(root, "../third_party/googleapis")],
}));
let current;
let seen = [];
let server;
let project;
/** ErrorDetail with capability_required (3) and policy_decision_id (6). */
function trailer(error) {
    const field = (tag, value) => value ? Buffer.concat([Buffer.from([tag, value.length]), Buffer.from(value)]) : Buffer.alloc(0);
    const metadata = new grpc.Metadata();
    metadata.set("udb-error-detail-bin", Buffer.concat([field(0x1a, error.capability_required), field(0x32, error.policy_decision_id)]));
    return metadata;
}
function answer(method) {
    return (call, callback) => {
        seen.push(method);
        const rpc = current.rpc;
        try {
            node_assert_1.strict.equal(method, rpc?.method);
            for (const [name, want] of Object.entries(rpc.request))
                node_assert_1.strict.deepEqual(call.request[name], want, name);
        }
        catch (error) {
            callback({ code: grpc.status.INTERNAL, details: String(error) });
            return;
        }
        if (rpc.error) {
            callback({
                code: grpc.status[rpc.error.code],
                details: "operator words the page must not see",
                metadata: trailer(rpc.error),
            });
            return;
        }
        const expires = rpc.answer.sfu_token_expires_at;
        callback(null, { ...rpc.answer, sfu_token_expires_at: expires && { seconds: Date.parse(expires) / 1000 } });
    };
}
(0, node_test_1.before)(async () => {
    server = new grpc.Server();
    const services = loaded.udb.core.webrtc.services.v1;
    server.addService(services.PeerService.service, {
        JoinSession: answer("JoinSession"),
        ResumeSession: answer("ResumeSession"),
        LeaveSession: answer("LeaveSession"),
        ControlCall: answer("ControlCall"),
    });
    server.addService(services.RoomService.service, { JoinRoomAsGuest: answer("JoinRoomAsGuest") });
    const port = await new Promise((resolve, reject) => server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) => error ? reject(error) : resolve(bound)));
    project = new project_1.UdbProject({
        target: `127.0.0.1:${port}`,
        tenantId: "11111111-1111-4111-8111-111111111111",
        purpose: "calls-test",
    });
});
(0, node_test_1.after)(() => {
    project.close();
    server.forceShutdown();
});
function authorize(kind) {
    switch (kind) {
        case "named":
            return { displayName: "Rina", metadata: '{"role":"doctor"}' };
        case "waits":
            return { role: "host", personId: "u1", needsAdmission: true };
        case "forbid":
            throw new calls_1.CallRefusal("FORBIDDEN");
        case "unauthenticated":
            throw new calls_1.CallRefusal("UNAUTHENTICATED");
        case "custom":
            throw new calls_1.CallRefusal("PAY_FIRST", "The invoice is open", 402);
        case "crash":
            throw new Error("the database is on fire");
        default:
            return {};
    }
}
function requestOf(c) {
    const method = c.method ?? "POST";
    return {
        method,
        headers: { "content-type": c.content_type ?? "application/json", "user-agent": "test-page" },
        body: method === "GET" ? undefined : typeof c.body === "string" ? c.body : JSON.stringify(c.body),
    };
}
for (const c of cases) {
    (0, node_test_1.test)(`calls handler: ${c.name}`, async () => {
        const failures = [];
        const handler = (0, calls_1.createCallsHandler)({
            webrtc: project.webrtc,
            authorize: () => authorize(c.authorize),
            onError: (error) => failures.push(error),
        });
        const check = async (response) => {
            node_assert_1.strict.deepEqual([response.status, await response.json()], [c.status, c.answer]);
            node_assert_1.strict.equal(response.headers.get("cache-control"), "no-store");
            if (!c.rpc)
                node_assert_1.strict.deepEqual(seen, []);
            node_assert_1.strict.equal(failures.length > 0, c.status === 500 || c.status === 503);
        };
        current = c;
        seen = [];
        await check(await handler(new Request(`http://app.example${c.path}`, requestOf(c))));
        // The same through node:http, as Express mounts it.
        failures.length = 0;
        seen = [];
        const web = node_http_1.default.createServer((req, res) => void (0, calls_1.nodeCallsHandler)(handler)(req, res));
        await new Promise((resolve) => web.listen(0, "127.0.0.1", resolve));
        try {
            const { port } = web.address();
            await check(await fetch(`http://127.0.0.1:${port}${c.path}`, requestOf(c)));
        }
        finally {
            web.closeAllConnections();
            web.close();
        }
    });
}
(0, node_test_1.test)("nodeCallsHandler takes a body that a parser before it has read", async () => {
    current = cases.find((c) => c.path === "/calls/leave" && c.status === 200);
    const handler = (0, calls_1.nodeCallsHandler)((0, calls_1.createCallsHandler)({ webrtc: project.webrtc, authorize: () => ({}) }));
    const res = { headers: {}, setHeader(n, v) { this.headers[n] = v; }, end(t) { this.text = t; } };
    await handler({ method: "POST", url: "/leave", headers: { "content-type": "application/json" }, body: current.body }, res);
    node_assert_1.strict.deepEqual([res.statusCode, res.text], [200, "{}"]);
});
