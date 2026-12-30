// The calls handler answers the shared cases of sdk/conformance/calls-cases.json
// through a real gRPC server, as every SDK's handler does.

import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import http from "node:http";
import path from "node:path";
import { after, before, test } from "node:test";

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

import { CallPerson, CallRefusal, createCallsHandler, nodeCallsHandler } from "./calls";
import { UdbProject } from "./project";
import { defaultProtoRoot } from "./protoRoot";

const here = __dirname.endsWith("dist-test") ? path.dirname(__dirname) : __dirname;
const cases: any[] = JSON.parse(readFileSync(path.join(here, "../conformance/calls-cases.json"), "utf8")).cases;

const root = defaultProtoRoot();
const loaded: any = grpc.loadPackageDefinition(
  protoLoader.loadSync(["udb/core/webrtc/services/v1/webrtc_service.proto", "udb/entity/v1/error.proto"], {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [root, path.resolve(root, "../third_party/googleapis")],
  }),
);

let current: any;
let seen: string[] = [];
let server: grpc.Server;
let project: UdbProject;

/** ErrorDetail with capability_required (3) and policy_decision_id (6). */
function trailer(error: any): grpc.Metadata {
  const field = (tag: number, value: string) =>
    value ? Buffer.concat([Buffer.from([tag, value.length]), Buffer.from(value)]) : Buffer.alloc(0);
  const metadata = new grpc.Metadata();
  metadata.set(
    "udb-error-detail-bin",
    Buffer.concat([field(0x1a, error.capability_required), field(0x32, error.policy_decision_id)]),
  );
  return metadata;
}

function answer(method: string) {
  return (call: any, callback: grpc.sendUnaryData<any>) => {
    seen.push(method);
    const rpc = current.rpc;
    try {
      assert.equal(method, rpc?.method);
      for (const [name, want] of Object.entries(rpc.request)) assert.deepEqual(call.request[name], want, name);
    } catch (error) {
      callback({ code: grpc.status.INTERNAL, details: String(error) } as any);
      return;
    }
    if (rpc.error) {
      callback({
        code: (grpc.status as any)[rpc.error.code],
        details: "operator words the page must not see",
        metadata: trailer(rpc.error),
      } as any);
      return;
    }
    const expires = rpc.answer.sfu_token_expires_at;
    callback(null, { ...rpc.answer, sfu_token_expires_at: expires && { seconds: Date.parse(expires) / 1000 } });
  };
}

before(async () => {
  server = new grpc.Server();
  const services = loaded.udb.core.webrtc.services.v1;
  server.addService(services.PeerService.service, {
    JoinSession: answer("JoinSession"),
    ResumeSession: answer("ResumeSession"),
    LeaveSession: answer("LeaveSession"),
    ControlCall: answer("ControlCall"),
  } as any);
  server.addService(services.RoomService.service, { JoinRoomAsGuest: answer("JoinRoomAsGuest") } as any);
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error ? reject(error) : resolve(bound),
    ),
  );
  project = new UdbProject({
    target: `127.0.0.1:${port}`,
    tenantId: "11111111-1111-4111-8111-111111111111",
    purpose: "calls-test",
  });
});

after(() => {
  project.close();
  server.forceShutdown();
});

function authorize(kind?: string): CallPerson {
  switch (kind) {
    case "named":
      return { displayName: "Rina", metadata: '{"role":"doctor"}' };
    case "waits":
      return { role: "host", personId: "u1", needsAdmission: true };
    case "forbid":
      throw new CallRefusal("FORBIDDEN");
    case "unauthenticated":
      throw new CallRefusal("UNAUTHENTICATED");
    case "custom":
      throw new CallRefusal("PAY_FIRST", "The invoice is open", 402);
    case "crash":
      throw new Error("the database is on fire");
    default:
      return {};
  }
}

function requestOf(c: any): { method: string; headers: Record<string, string>; body?: string } {
  const method = c.method ?? "POST";
  return {
    method,
    headers: { "content-type": c.content_type ?? "application/json", "user-agent": "test-page" },
    body: method === "GET" ? undefined : typeof c.body === "string" ? c.body : JSON.stringify(c.body),
  };
}

for (const c of cases) {
  test(`calls handler: ${c.name}`, async () => {
    const failures: unknown[] = [];
    const handler = createCallsHandler({
      webrtc: project.webrtc,
      authorize: () => authorize(c.authorize),
      onError: (error) => failures.push(error),
    });
    const check = async (response: Response) => {
      assert.deepEqual([response.status, await response.json()], [c.status, c.answer]);
      assert.equal(response.headers.get("cache-control"), "no-store");
      if (!c.rpc) assert.deepEqual(seen, []);
      assert.equal(failures.length > 0, c.status === 500 || c.status === 503);
    };
    current = c;
    seen = [];
    await check(await handler(new Request(`http://app.example${c.path}`, requestOf(c))));

    // The same through node:http, as Express mounts it.
    failures.length = 0;
    seen = [];
    const web = http.createServer((req, res) => void nodeCallsHandler(handler)(req, res));
    await new Promise<void>((resolve) => web.listen(0, "127.0.0.1", resolve));
    try {
      const { port } = web.address() as any;
      await check(await fetch(`http://127.0.0.1:${port}${c.path}`, requestOf(c)));
    } finally {
      web.closeAllConnections();
      web.close();
    }
  });
}

test("nodeCallsHandler takes a body that a parser before it has read", async () => {
  current = cases.find((c) => c.path === "/calls/leave" && c.status === 200);
  const handler = nodeCallsHandler(createCallsHandler({ webrtc: project.webrtc, authorize: () => ({}) }));
  const res: any = { headers: {}, setHeader(n: string, v: string) { this.headers[n] = v; }, end(t: string) { this.text = t; } };
  await handler({ method: "POST", url: "/leave", headers: { "content-type": "application/json" }, body: current.body }, res);
  assert.deepEqual([res.statusCode, res.text], [200, "{}"]);
});
