"use strict";
// The shape `udb sdk generate --project-proto --lang ts` emits, written out for one
// entity and run against the in-memory broker.
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const node_test_1 = require("node:test");
const strict_1 = __importDefault(require("node:assert/strict"));
const entity_1 = require("./entity");
const udbtest_1 = require("./udbtest");
const RunFields = {
    workflowId: "workflow_id",
    workflowType: "workflow_type",
    status: "status",
    currentStep: "current_step",
    lastError: "last_error",
};
const RunWhere = { currentStep: new entity_1.UdbColumn("current_step") };
function RunToFields(row) {
    const r = {};
    if (row.workflowId !== undefined)
        r["workflow_id"] = row.workflowId;
    if (row.workflowType !== undefined)
        r["workflow_type"] = row.workflowType;
    if (row.status !== undefined)
        r["status"] = (0, entity_1.udbEnumToText)(row.status, "WORKFLOW_STATUS_");
    if (row.currentStep !== undefined)
        r["current_step"] = row.currentStep;
    if (row.lastError !== undefined)
        r["last_error"] = row.lastError;
    return r;
}
function RunFromUDBRow(row) {
    const m = {};
    for (const [property, field] of Object.entries(RunFields)) {
        const v = row[field];
        if (v !== null && v !== undefined) {
            m[property] = property === "status" ? (0, entity_1.udbEnumFromText)(v, "WORKFLOW_STATUS_") : v;
        }
    }
    return m;
}
const RunSpec = {
    messageType: "udb.core.workflow.entity.v1.WorkflowInstance",
    key: ["workflow_id"],
    uniqueKeys: [["workflow_type", "current_step"], ["last_error"]],
    updateExcluded: [],
    fields: RunFields,
    toRecord: RunToFields,
    toFields: RunToFields,
    fromRow: RunFromUDBRow,
};
const RunTable = (db) => new entity_1.TypedTable(db, RunSpec);
const RunRepo = (db) => new entity_1.TypedRepo(db, RunSpec);
const id = (n) => `0190f1b2-0000-4000-8000-${String(n).padStart(12, "0")}`;
(0, node_test_1.test)("a generated repository counts, pages, clears a field and refuses a widened write", async (t) => {
    const fake = await (0, udbtest_1.createFake)(t, [RunSpec.messageType]);
    const project = await fake.client("0190f1b2-0000-4000-8000-0000000000aa");
    const table = RunTable(project);
    const repo = RunRepo(project);
    for (let n = 1; n <= 3; n += 1) {
        await table.insert({
            workflowId: id(n),
            workflowType: "typed",
            status: "WORKFLOW_STATUS_PENDING",
            currentStep: n,
            lastError: "boom",
        });
    }
    strict_1.default.equal(await repo.count(), 3);
    strict_1.default.equal(await repo.count({ workflowType: "typed", ...RunWhere.currentStep.gt(1) }), 2);
    strict_1.default.equal(await repo.count({ workflowType: "absent" }), 0);
    const first = await repo.list({ workflowType: "typed" }, { limit: 2 });
    strict_1.default.equal(first.rows.length, 2);
    const rest = await repo.list({ workflowType: "typed" }, { limit: 2, pageToken: first.nextPageToken });
    strict_1.default.equal(rest.rows.length, 1);
    strict_1.default.equal(new Set([...first.rows, ...rest.rows].map((row) => row.workflowId)).size, 3);
    // A property that is not set is left alone; null clears it.
    await table.patch({ workflowId: id(1) }, { currentStep: 9, lastError: undefined });
    strict_1.default.equal((await table.get({ workflowId: id(1) })).lastError, "boom");
    await table.patch({ workflowId: id(1) }, { lastError: null });
    strict_1.default.equal("lastError" in (await table.get({ workflowId: id(1) })), false);
    await strict_1.default.rejects(repo.count({ workflowTyp: "typed" }), /has no column 'workflowTyp'/);
    await strict_1.default.rejects(table.upsert({ workflowId: id(1), stauts: "x" }), /has no column 'stauts'/);
    // None of these may reach the broker with part of the condition missing.
    const noKey = { workflowId: undefined };
    await strict_1.default.rejects(table.delete(noKey), /no value for key column workflowId/);
    await strict_1.default.rejects(table.delete({}), /key is empty/);
    const half = { workflowType: "typed" };
    await strict_1.default.rejects(table.delete(half), /covers neither the primary key nor a unique key/);
    await strict_1.default.rejects(table.patch(half, { currentStep: 1 }), /covers neither/);
    await strict_1.default.rejects(table.get(noKey), /no value for key column/);
    await strict_1.default.rejects(table.patch(noKey, { currentStep: 1 }), /no value for key column/);
    await strict_1.default.rejects(table.increment(noKey, { currentStep: 1 }), /no value for key column/);
    await strict_1.default.rejects(repo.deleteGuarded({ workflowId: undefined }, { workflowType: "typed" }), /where.workflowId is undefined/);
    await strict_1.default.rejects(repo.updateGuarded({ workflowId: id(2) }, { currentStep: 1 }, { currentStep: 2, lastError: undefined }), /expected.lastError is undefined/);
    await strict_1.default.rejects(table.updateIf({ workflowId: id(2), currentStep: 1 }, { lastError: undefined, currentStep: 2 }), /expected.lastError is undefined/);
    strict_1.default.equal(await repo.count(), 3);
    strict_1.default.equal((await table.get({ workflowId: id(2) })).currentStep, 2);
    const composite = { workflowType: "typed", currentStep: 2 };
    strict_1.default.equal((await table.get(composite)).workflowId, id(2));
    // @ts-expect-error a unique key needs a value for each of its columns
    const empty = {};
    await strict_1.default.rejects(table.get(empty), /key is empty/);
});
(0, node_test_1.test)("a write replayed by its idempotency key succeeds, an untouched one does not", async () => {
    const hostAnswering = (response) => ({
        entity: () => ({ write: async () => response }),
    });
    const row = { workflowId: id(1), workflowType: "typed" };
    await RunTable(hostAnswering({ affected_rows: "0", was_duplicate: true })).upsert(row);
    await strict_1.default.rejects(RunTable(hostAnswering({ affected_rows: "0", was_duplicate: false })).upsert(row), { name: "UdbNotFoundError" });
});
(0, node_test_1.test)("a generated table writes only a changed row and says so", async () => {
    const requests = [];
    const hostAnswering = (response) => ({
        entity: () => ({
            write: async (_rpc, _record, opts) => (requests.push(opts), response),
            update: async (_key, _changes, opts) => (requests.push(opts), response),
        }),
    });
    const row = { workflowId: id(1), workflowType: "typed" };
    const same = RunTable(hostAnswering({ affected_rows: "0", unchanged: true }));
    strict_1.default.equal(await same.upsertIfChanged(row), false);
    strict_1.default.equal(await same.patchIfChanged({ workflowId: id(1) }, { currentStep: 1 }), false);
    strict_1.default.deepEqual(requests.map((opts) => opts.skipUnchanged), [true, true]);
    const other = RunTable(hostAnswering({ affected_rows: "1", unchanged: false }));
    strict_1.default.equal(await other.upsertIfChanged(row), true);
    await other.upsert(row);
    strict_1.default.equal(requests.at(-1)?.skipUnchanged, false, "a plain upsert always writes");
});
(0, node_test_1.test)("a generated table says which protected columns a read left out", async () => {
    const hostWith = (strictOmittedFields) => ({
        strictOmittedFields,
        entity: () => ({
            selectPage: async () => ({
                rows: [], nextPageToken: "", hasMore: false, total: 4, redactedFields: [], omittedFields: ["last_error"],
            }),
        }),
    });
    const warn = console.warn;
    const warnings = [];
    console.warn = (text) => void warnings.push(text);
    try {
        const page = await RunTable(hostWith(false)).select();
        strict_1.default.deepEqual(page.omittedFields, ["last_error"]);
        await RunTable(hostWith(false)).select();
        strict_1.default.equal(warnings.length, 1, "one warning per entity");
        strict_1.default.match(warnings[0], /last_error/);
    }
    finally {
        console.warn = warn;
    }
    await strict_1.default.rejects(RunTable(hostWith(true)).select(), { name: "FieldsOmittedError" });
    strict_1.default.equal(await RunTable(hostWith(true)).count(), 4, "a count needs no column");
});
