"""The shape `udb sdk generate --project-proto --lang python` emits, written out for one
entity and run against the in-memory broker."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, Mapping
import uuid

import pytest

from udb.core.workflow.entity.v1 import workflow_instance_pb2
from udb_client import AsyncRepo, Repo, Table, UdbConflict, UdbNotFound, udbtest
from udb_client.table import TableSpec, udb_record_fields, udb_row_from_record

WORKFLOW = "udb.core.workflow.entity.v1.WorkflowInstance"
FIELDS = ("workflow_id", "workflow_type", "status", "current_step", "last_error")
ENUMS = {"status": "WORKFLOW_STATUS_"}


def to_fields(row: Mapping[str, Any]) -> dict[str, Any]:
    return udb_record_fields(row, FIELDS, ENUMS)


SPEC: TableSpec[dict[str, Any]] = TableSpec(
    message_type=WORKFLOW,
    key=("workflow_id",),
    unique_keys=(("workflow_type", "current_step"),),
    fields=FIELDS,
    to_record=to_fields,
    to_fields=to_fields,
    from_row=lambda row: udb_row_from_record(row, FIELDS, ENUMS, ()),
)


def run(n: int) -> dict[str, Any]:
    return {
        "workflow_id": f"0190f1b2-0000-4000-8000-{n:012d}",
        "workflow_type": "typed",
        "status": "WORKFLOW_STATUS_PENDING",
        "current_step": n,
        "last_error": "boom",
    }


def test_a_repository_counts_pages_and_clears() -> None:
    with udbtest.new(workflow_instance_pb2.WorkflowInstance) as served:
        client = served.client(str(uuid.uuid4()))
        table, repo = Table(client, SPEC), Repo(client, SPEC)
        for n in (1, 2, 3):
            table.insert(run(n))

        assert repo.count() == 3
        assert repo.count({"current_step": {"$gt": 1}}) == 2
        assert repo.count({"workflow_type": "absent"}) == 0
        with pytest.raises(ValueError, match="has no column 'workflow_typ'"):
            repo.count({"workflow_typ": "typed"})

        first = repo.list({"workflow_type": "typed"}, limit=2)
        rest = repo.list({"workflow_type": "typed"}, limit=2, page_token=first.next_page_token)
        assert len({row["workflow_id"] for row in [*first.rows, *rest.rows]}) == 3

        key = {"workflow_id": run(1)["workflow_id"]}
        table.patch(key, {"current_step": 9})
        assert table.get(key)["last_error"] == "boom"  # not named, so not touched
        table.patch(key, {"last_error": None})
        assert "last_error" not in table.get(key)
        assert table.get({"workflow_type": "typed", "current_step": 2})["workflow_id"]


def test_a_key_or_condition_with_a_part_missing_never_reaches_the_broker() -> None:
    with udbtest.new(workflow_instance_pb2.WorkflowInstance) as served:
        client = served.client(str(uuid.uuid4()))
        table, repo = Table(client, SPEC), Repo(client, SPEC)
        for n in (1, 2):
            table.insert(run(n))

        for key, message in (
            ({}, "key is empty"),
            ({"workflow_id": None}, "no value for key column workflow_id"),
            ({"workflow_type": "typed"}, "covers neither the primary key nor a unique key"),
        ):
            for call in (
                lambda: table.get(key),
                lambda: table.delete(key),
                lambda: table.patch(key, {"current_step": 5}),
                lambda: table.increment(key, {"current_step": 1}),
            ):
                with pytest.raises(ValueError, match=message):
                    call()

        first = {"workflow_id": run(1)["workflow_id"]}
        with pytest.raises(ValueError, match="expected precondition is empty"):
            table.update_if({**first, "current_step": 7}, {})
        # None in a condition means NULL: it is sent, so a row holding a value loses.
        with pytest.raises((UdbConflict, UdbNotFound)):
            table.update_if({**first, "current_step": 7}, {"last_error": None})
        with pytest.raises((UdbConflict, UdbNotFound)):
            repo.update_guarded(first, {"current_step": 7}, {"last_error": None})
        with pytest.raises((UdbConflict, UdbNotFound)):
            repo.delete_guarded(first, {"last_error": None})
        assert repo.count() == 2
        assert table.get(first)["current_step"] == 1


def test_a_replayed_write_succeeds_and_an_untouched_one_does_not() -> None:
    def table_answering(duplicate: bool) -> Table[dict[str, Any]]:
        response = SimpleNamespace(affected_rows=0, was_duplicate=duplicate, unchanged=False)
        return Table(
            SimpleNamespace(call=lambda rpc, request: response, remember_write=lambda r: None), SPEC
        )

    table_answering(True).upsert(run(1), idempotency_key="k")
    with pytest.raises(UdbNotFound):
        table_answering(False).upsert(run(1))


def test_the_async_repository_counts() -> None:
    async def count() -> int:
        response = SimpleNamespace(
            records_json=[], rows=[], omitted_fields=[], redacted_fields=[],
            has_more=False, next_page_token="", exact_total=4,
        )

        async def call(rpc: str, request: Any) -> Any:
            assert request.include_total
            return response

        client = SimpleNamespace(call=call, read_fence=lambda: None)
        return await AsyncRepo(client, SPEC).count({"workflow_type": "typed"})

    assert asyncio.run(count()) == 4
