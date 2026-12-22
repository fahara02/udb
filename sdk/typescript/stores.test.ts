import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import * as grpc from "@grpc/grpc-js";

import {
  ConflictError,
  ErrorKind,
  ErrorCode,
  FieldsOmittedError,
  InMemoryDataPlane,
  NotFoundError,
  Table,
  TxScope,
  codeOf,
  decodeEnvelope,
  inspect,
  tx,
  consume,
} from "./stores";
import { UdbError } from "./generatedClient";
import { runStoreCases, storeCaseKeys } from "./test-support/store-conformance";

// T2: the cross-SDK typed-store cases (shared with the Go runner).
test("Table meets the shared conformance cases", async (t) =>
  runStoreCases(t, () => new InMemoryDataPlane(storeCaseKeys)));

test("a key reused for changed input is not a retryable CAS conflict", () => {
  const cause = Object.assign(new Error("request refused"), {
    code: grpc.status.FAILED_PRECONDITION, details: "request refused", metadata: new grpc.Metadata(),
  });
  const err = new UdbError("DataBroker/Update", cause, {
    reason: "UDB_IDEMPOTENCY_REUSE", kind: ErrorKind.CONFLICT,
  });
  assert.equal(codeOf(err), ErrorCode.Precondition);
  const typedOnly = new UdbError("DataBroker/Update", cause, {
    reason: "UDB_FUTURE_CONSTRAINT", kind: ErrorKind.UNIQUE,
  });
  assert.equal(codeOf(typedOnly), ErrorCode.Unique);
});

test("a zero-affected scope guard response is not a successful typed upsert", async () => {
  for (const affected_rows of [0, "0", undefined]) {
    const plane = { unary: async () => ({ affected_rows }) };
    const table = new Table<Record<string, unknown>>(plane, "udb.core.storage.entity.v1.File", { key: ["file_id"] });
    await assert.rejects(table.upsert({ file_id: "foreign-row" }), NotFoundError);
  }
});

test("inspect maps reason codes and the new detail fields", () => {
  const cause: any = Object.assign(new Error("dup"), { code: 6 });
  const err = new UdbError("DataBroker/Upsert", cause, {
    reason: "UDB_UNIQUE_VIOLATION",
    constraint: "users_email_key",
    column: "email",
    fix_hint: "use the existing row",
    missing: { scope: "udb:data:write" },
  });
  const info = inspect(err);
  assert.equal(info.code, ErrorCode.Unique);
  assert.equal(info.constraint, "users_email_key");
  assert.equal(info.column, "email");
  assert.deepEqual(info.missing, { scope: "udb:data:write" });
  assert.equal(codeOf(new NotFoundError("x")), ErrorCode.NotFound);
  assert.equal(codeOf(new ConflictError("x")), ErrorCode.Conflict);
  assert.equal(codeOf(new Error("plain")), ErrorCode.Unknown);
});

test("tx scope emits a versioned envelope with the writes", () => {
  const scope = new TxScope("corr-1");
  scope.upsert("acme.v1.Order", { id: "o1" });
  scope.emit({ topic: "acme.order.placed.v1", eventType: "acme.OrderPlaced", documentId: "o1", payload: { id: "o1" } });
  assert.equal(scope.mutations.length, 2);
  const event = scope.mutations[1];
  assert.equal(event.operation, "enqueue_outbox_event");
  assert.equal(event.collection, "acme.order.placed.v1");
  assert.equal(event.payload.envelope_version, 2);
  assert.equal(event.payload.correlation_id, "corr-1");
});

test("decodeEnvelope unwraps a nested journal envelope and refuses unversioned, old and newer versions", () => {
  const nested = JSON.stringify({ payload: { event_type: "x", payload: { a: 1 }, envelope_version: 2 } });
  assert.deepEqual(decodeEnvelope(nested).payload, { a: 1 });
  assert.throws(() => decodeEnvelope(JSON.stringify({ event_type: "x", payload: {}, envelope_version: 3 })), /upgrade the SDK/);
  assert.throws(() => decodeEnvelope(JSON.stringify({ event_type: "x", payload: {} })), /no envelope_version/);
  assert.throws(() => decodeEnvelope(JSON.stringify({ event_type: "x", payload: {}, envelope_version: 1 })), /not supported/);
});

test("tx requires a commit acknowledgement and preserves the typed failure trailer", async () => {
  const conflict = new UdbError("DataBroker/BeginTx", Object.assign(new Error("CAS failed"), { code: 10 }) as any, { reason: "UDB_CAS_CONFLICT" });
  const run = (statuses: any[], error?: unknown) => tx({
    unary: async () => ({}),
    bidiStream: () => {
      const stream = Object.assign(new EventEmitter(), {
        write: () => {},
        end: () => queueMicrotask(() => {
          for (const status of statuses) stream.emit("data", status);
          if (error) stream.emit("error", error);
          stream.emit("end");
        }),
      });
      return stream;
    },
  }, (scope) => scope.delete("acme.v1.Order", { id: "o1" }));
  await assert.rejects(run([{ state: "TX_STATE_OPEN" }]), /without a commit acknowledgement/);
  await assert.rejects(run([{ state: "TX_STATE_ERROR", message: "CAS failed" }], { udb: conflict }), (err) => codeOf(err) === ErrorCode.Conflict);
  await assert.rejects(run([{ state: "TX_STATE_ERROR", message: "opaque operator text", code: 9,
    error_detail: { reason: "UDB_CAS_CONFLICT" } }]), (err) => codeOf(err) === ErrorCode.Conflict);
  await run([{ state: "TX_STATE_COMMITTED" }]);
});

test("a failed consumer handler cannot acknowledge a queued later event", async () => {
  const controller = new AbortController();
  const handled: string[] = [];
  const acked: string[] = [];
  await consume({
    unary: async (_service, _method, request) => { acked.push(request.event_id); return {}; },
    serverStream: () => {
      const stream = Object.assign(new EventEmitter(), { cancel: () => stream.emit("error", { code: 1 }) });
      queueMicrotask(() => {
        for (const event_id of ["head", "tail"]) stream.emit("data", { event_id, payload_json: JSON.stringify({ envelope_version: 2, payload: {} }) });
        stream.emit("end");
      });
      return stream;
    },
  }, "consumer", "topic", async (event) => {
    handled.push(event.id);
    throw new Error("head failed");
  }, { signal: controller.signal, onError: () => controller.abort() });
  assert.deepEqual(handled, ["head"]);
  assert.deepEqual(acked, []);
});

test("consumer acknowledges progress markers in order without handling them", async () => {
  const controller = new AbortController();
  const handled: string[] = [];
  const acked: string[] = [];
  let subscribed: any;
  const event = (event_id: string) => ({ event_id, payload_json: JSON.stringify({ envelope_version: 2, payload: {} }) });
  await consume({
    unary: async (_service, _method, request) => { acked.push(request.event_id); return {}; },
    serverStream: (_service, _method, request) => {
      subscribed = request;
      const stream = Object.assign(new EventEmitter(), { cancel: () => stream.emit("error", { code: 1 }) });
      queueMicrotask(() => {
        stream.emit("data", event("a"));
        stream.emit("data", { event_id: "marker", topic: "udb.cdc.progress.v1", progress_only: true,
          payload_json: JSON.stringify({ kind: "progress", journal_position: "7", caught_up: true }) });
        stream.emit("data", event("b"));
        stream.emit("end");
      });
      return stream;
    },
  }, "consumer", "topic", async (consumed) => {
    handled.push(consumed.id);
  }, { signal: controller.signal, onError: () => controller.abort(), fromEarliest: true });
  assert.deepEqual(handled, ["a", "b"]);
  assert.deepEqual(acked, ["a", "marker", "b"]);
  assert.equal(subscribed.progress_markers, true);
  assert.equal(subscribed.start, "CDC_CONSUMER_START_EARLIEST");
});

test("consumer stops on an unsupported envelope version without acknowledging it", async () => {
  let acked = false;
  await assert.rejects(consume({
    unary: async () => { acked = true; return {}; },
    serverStream: () => {
      const stream = Object.assign(new EventEmitter(), { cancel: () => stream.emit("error", { code: 1 }) });
      queueMicrotask(() => stream.emit("data", { event_id: "new", payload_json: JSON.stringify({ envelope_version: 3, payload: {} }) }));
      return stream;
    },
  }, "consumer", "topic", async () => assert.fail("unknown envelope cannot be delivered")), /upgrade the SDK/);
  assert.equal(acked, false);
});

const USER = "udb.core.authn.entity.v1.User";

test("an ephemeral consumer drives a live feed across a reconnect", async () => {
  const controller = new AbortController();
  const log: string[] = [];
  const requests: any[] = [];
  const bearers: string[] = [];
  let settled = 0;
  let tokens = 0;
  const event = (event_id: string) => ({ event_id, payload_json: JSON.stringify({ envelope_version: 2, payload: {} }) });
  const marker = (event_id: string) => ({ event_id, progress_only: true, payload_json: JSON.stringify({ kind: "progress", caught_up: true }) });
  await consume({
    unary: async () => { settled += 1; return {}; },
    serverStream: (_service, _method, request, call) => {
      requests.push(request);
      bearers.push(String(call?.headers?.authorization));
      const connection = requests.length;
      const stream = Object.assign(new EventEmitter(), { cancel: () => stream.emit("error", { code: 1 }) });
      queueMicrotask(() => {
        if (connection === 2) return void stream.emit("error", { code: grpc.status.UNAVAILABLE });
        stream.emit("metadata", new grpc.Metadata());
        stream.emit("data", marker(`m${connection}`));
        stream.emit("data", event(connection === 1 ? "a" : "b"));
        if (connection === 1) stream.emit("error", { code: grpc.status.UNAUTHENTICATED });
      });
      return stream;
    },
  }, "", "topic", async (consumed) => {
    log.push(`event ${consumed.id}`);
    if (consumed.id === "b") controller.abort();
  }, {
    signal: controller.signal, ephemeral: true, backoffMs: 1,
    onConnected: () => log.push("connected"),
    onCaughtUp: () => log.push("caught up"),
    onError: () => log.push("down"),
    token: async () => `token-${(tokens += 1)}`,
  });
  assert.deepEqual(log, ["connected", "caught up", "event a", "down", "down", "connected", "caught up", "event b"]);
  assert.deepEqual(bearers, ["Bearer token-1", "Bearer token-2", "Bearer token-3"]);
  assert.deepEqual(requests.map((r) => [r.consumer_name, r.since_event_id]), [[undefined, ""], [undefined, "a"], [undefined, "a"]]);
  assert.equal(settled, 0);
});

test("a typed read reports left-out columns and keeps the stored row", async () => {
  const requests: any[] = [];
  const plane = {
    unary: async (_service: string, _method: string, request: any) => {
      requests.push(request);
      return { records_json: [Buffer.from('{"user_id":"u1","username":null}')], omitted_fields: ["email"] };
    },
  };
  const page = await new Table<any>(plane, USER).select();
  assert.deepEqual(page.omitted, ["email"]);
  assert.equal(page.records[0].username, null);
  await assert.rejects(new Table<any>(plane, USER, { strictOmittedFields: true }).select(), FieldsOmittedError);
  await new Table<any>(plane, USER).select({}, { allFields: true });
  assert.ok(requests.at(-1).fields.includes("email"));
  await assert.rejects(new Table<any>(plane, USER).select({}, { allFields: true, fields: ["email"] }), /not both/);
});

test("selectAll takes options and refuses a repeated page token", async () => {
  const requests: any[] = [];
  const tokens = ["p1", "p2", "p1"];
  const table = new Table<any>({
    unary: async (_service, _method, request) => {
      requests.push(request);
      return { records_json: [Buffer.from('{"user_id":"u1"}')], has_more: true, next_page_token: tokens[requests.length - 1] };
    },
  }, USER);
  let rows = 0;
  await assert.rejects(table.selectAll({}, () => { rows += 1; }, { limit: 1, orderBy: ["-username"], fields: ["user_id"] }), /repeated a page token/);
  assert.equal(rows, 3);
  for (const request of requests) {
    assert.equal(request.limit, 1);
    assert.deepEqual(request.sort, [{ field: "username", descending: true }]);
    assert.deepEqual(request.fields, ["user_id"]);
  }
});

test("deleteIf carries its guard and refuses an empty one", () => {
  const scope = new TxScope("c");
  scope.deleteIf(USER, { user_id: "u1" }, { username: "ada" });
  assert.deepEqual(scope.mutations[0].expected, { username: "ada" });
  assert.equal(scope.mutations[0].require_affected, 1);
  assert.throws(() => new TxScope("c").deleteIf(USER, { user_id: "u1" }, {}), /non-empty expected/);
});

test("a typed consumer never reads a batch summary as an empty row", async () => {
  const run = (onBatch?: (batch: any) => void) => consume({
    unary: async () => ({}),
    serverStream: () => {
      const stream = Object.assign(new EventEmitter(), { cancel: () => stream.emit("error", { code: 1 }) });
      queueMicrotask(() => {
        stream.emit("data", { event_id: "b1", payload_json: JSON.stringify({ envelope_version: 2, operation: "bulk_upsert", payload: { row_count: 3 } }) });
        stream.emit("error", { code: grpc.status.NOT_FOUND, message: "done" });
      });
      return stream;
    },
  }, "consumer", "topic", () => assert.fail("a batch summary reached the row handler"), { messageType: USER, onBatch });
  await assert.rejects(run(), /carries no rows/);
  let rows = 0;
  await assert.rejects(run((batch) => { rows = batch.payload.row_count; }), (err: any) => !/carries no rows/.test(String(err.message)));
  assert.equal(rows, 3);
});
