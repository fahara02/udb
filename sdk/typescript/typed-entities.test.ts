// The shape `udb sdk generate --project-proto --lang ts` emits, written out for one
// entity and run against the in-memory broker.

import { test } from "node:test";
import assert from "node:assert/strict";

import {
  EntityHost,
  TypedRepo,
  TypedTable,
  TypedTableSpec,
  UdbColumn,
  udbEnumFromText,
  udbEnumToText,
} from "./entity";
import { createFake } from "./udbtest";

interface Run {
  workflowId: string;
  workflowType: string;
  status?: string | null;
  currentStep?: number | null;
  lastError?: string | null;
}
type RunKey = Pick<Run, "workflowId">;
type RunByError = { [K in "lastError"]: NonNullable<Run[K]> };

const RunFields = {
  workflowId: "workflow_id",
  workflowType: "workflow_type",
  status: "status",
  currentStep: "current_step",
  lastError: "last_error",
} as const;

const RunWhere = { currentStep: new UdbColumn<number>("current_step") };

function RunToFields(row: Partial<Run>): Record<string, unknown> {
  const r: Record<string, unknown> = {};
  if (row.workflowId !== undefined) r["workflow_id"] = row.workflowId;
  if (row.workflowType !== undefined) r["workflow_type"] = row.workflowType;
  if (row.status !== undefined) r["status"] = udbEnumToText(row.status, "WORKFLOW_STATUS_");
  if (row.currentStep !== undefined) r["current_step"] = row.currentStep;
  if (row.lastError !== undefined) r["last_error"] = row.lastError;
  return r;
}

function RunFromUDBRow(row: Record<string, unknown>): Run {
  const m: Record<string, unknown> = {};
  for (const [property, field] of Object.entries(RunFields)) {
    const v = row[field];
    if (v !== null && v !== undefined) {
      m[property] = property === "status" ? udbEnumFromText(v, "WORKFLOW_STATUS_") : v;
    }
  }
  return m as unknown as Run;
}

const RunSpec: TypedTableSpec<Run> = {
  messageType: "udb.core.workflow.entity.v1.WorkflowInstance",
  key: ["workflow_id"],
  uniqueKeys: [["workflow_type", "current_step"], ["last_error"]],
  updateExcluded: [],
  fields: RunFields,
  toRecord: RunToFields,
  toFields: RunToFields,
  fromRow: RunFromUDBRow,
};

const RunTable = (db: EntityHost) => new TypedTable<Run, RunKey | RunByError>(db, RunSpec);
const RunRepo = (db: EntityHost) => new TypedRepo<Run>(db, RunSpec);

const id = (n: number) => `0190f1b2-0000-4000-8000-${String(n).padStart(12, "0")}`;

test("a generated repository counts, pages, clears a field and refuses a widened write", async (t) => {
  const fake = await createFake(t, [RunSpec.messageType]);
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

  assert.equal(await repo.count(), 3);
  assert.equal(await repo.count({ workflowType: "typed", ...RunWhere.currentStep.gt(1) }), 2);
  assert.equal(await repo.count({ workflowType: "absent" }), 0);

  const first = await repo.list({ workflowType: "typed" }, { limit: 2 });
  assert.equal(first.rows.length, 2);
  const rest = await repo.list({ workflowType: "typed" }, { limit: 2, pageToken: first.nextPageToken });
  assert.equal(rest.rows.length, 1);
  assert.equal(new Set([...first.rows, ...rest.rows].map((row) => row.workflowId)).size, 3);

  // A property that is not set is left alone; null clears it.
  await table.patch({ workflowId: id(1) }, { currentStep: 9, lastError: undefined });
  assert.equal((await table.get({ workflowId: id(1) })).lastError, "boom");
  await table.patch({ workflowId: id(1) }, { lastError: null });
  assert.equal("lastError" in (await table.get({ workflowId: id(1) })), false);

  await assert.rejects(repo.count({ workflowTyp: "typed" }), /has no column 'workflowTyp'/);
  await assert.rejects(table.upsert({ workflowId: id(1), stauts: "x" } as any), /has no column 'stauts'/);

  // None of these may reach the broker with part of the condition missing.
  const noKey = { workflowId: undefined } as unknown as RunKey;
  await assert.rejects(table.delete(noKey), /no value for key column workflowId/);
  await assert.rejects(table.delete({} as RunKey), /key is empty/);
  const half = { workflowType: "typed" } as unknown as RunKey;
  await assert.rejects(table.delete(half), /covers neither the primary key nor a unique key/);
  await assert.rejects(table.patch(half, { currentStep: 1 }), /covers neither/);
  await assert.rejects(table.get(noKey), /no value for key column/);
  await assert.rejects(table.patch(noKey, { currentStep: 1 }), /no value for key column/);
  await assert.rejects(table.increment(noKey, { currentStep: 1 }), /no value for key column/);
  await assert.rejects(
    repo.deleteGuarded({ workflowId: undefined }, { workflowType: "typed" }),
    /where.workflowId is undefined/,
  );
  await assert.rejects(
    repo.updateGuarded({ workflowId: id(2) }, { currentStep: 1 }, { currentStep: 2, lastError: undefined }),
    /expected.lastError is undefined/,
  );
  await assert.rejects(
    table.updateIf({ workflowId: id(2), currentStep: 1 }, { lastError: undefined, currentStep: 2 }),
    /expected.lastError is undefined/,
  );
  assert.equal(await repo.count(), 3);
  assert.equal((await table.get({ workflowId: id(2) })).currentStep, 2);
  const composite = { workflowType: "typed", currentStep: 2 } as unknown as RunKey;
  assert.equal((await table.get(composite)).workflowId, id(2));

  // @ts-expect-error a unique key needs a value for each of its columns
  const empty: RunByError = {};
  await assert.rejects(table.get(empty), /key is empty/);
});

test("a write replayed by its idempotency key succeeds, an untouched one does not", async () => {
  const hostAnswering = (response: Record<string, unknown>): EntityHost => ({
    entity: () => ({ write: async () => response }) as any,
  });
  const row = { workflowId: id(1), workflowType: "typed" };
  await RunTable(hostAnswering({ affected_rows: "0", was_duplicate: true })).upsert(row);
  await assert.rejects(
    RunTable(hostAnswering({ affected_rows: "0", was_duplicate: false })).upsert(row),
    { name: "UdbNotFoundError" },
  );
});

test("a generated table writes only a changed row and says so", async () => {
  const requests: Record<string, unknown>[] = [];
  const hostAnswering = (response: Record<string, unknown>): EntityHost => ({
    entity: () =>
      ({
        write: async (_rpc: string, _record: unknown, opts: Record<string, unknown>) => (requests.push(opts), response),
        update: async (_key: unknown, _changes: unknown, opts: Record<string, unknown>) => (requests.push(opts), response),
      }) as any,
  });
  const row = { workflowId: id(1), workflowType: "typed" };
  const same = RunTable(hostAnswering({ affected_rows: "0", unchanged: true }));
  assert.equal(await same.upsertIfChanged(row), false);
  assert.equal(await same.patchIfChanged({ workflowId: id(1) }, { currentStep: 1 }), false);
  assert.deepEqual(requests.map((opts) => opts.skipUnchanged), [true, true]);
  const other = RunTable(hostAnswering({ affected_rows: "1", unchanged: false }));
  assert.equal(await other.upsertIfChanged(row), true);
  await other.upsert(row);
  assert.equal(requests.at(-1)?.skipUnchanged, false, "a plain upsert always writes");
});

test("a generated table says which protected columns a read left out", async () => {
  const hostWith = (strictOmittedFields: boolean): EntityHost => ({
    strictOmittedFields,
    entity: () =>
      ({
        selectPage: async () => ({
          rows: [], nextPageToken: "", hasMore: false, total: 4, redactedFields: [], omittedFields: ["last_error"],
        }),
      }) as any,
  });
  const warn = console.warn;
  const warnings: string[] = [];
  console.warn = (text: string) => void warnings.push(text);
  try {
    const page = await RunTable(hostWith(false)).select();
    assert.deepEqual(page.omittedFields, ["last_error"]);
    await RunTable(hostWith(false)).select();
    assert.equal(warnings.length, 1, "one warning per entity");
    assert.match(warnings[0], /last_error/);
  } finally {
    console.warn = warn;
  }
  await assert.rejects(RunTable(hostWith(true)).select(), { name: "FieldsOmittedError" });
  assert.equal(await RunTable(hostWith(true)).count(), 4, "a count needs no column");
});
