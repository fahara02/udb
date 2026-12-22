"""Live-feed consumers and what a typed read tells its caller."""

from __future__ import annotations

import asyncio
import json
import threading
from types import SimpleNamespace
from typing import Any

import grpc
import pytest

from udb.core.storage.entity.v1 import file_pb2
from udb.entity.v1 import types_pb2
from udb.events.v1 import udb_events_pb2
from udb_client import UdbError, UdbFieldsOmitted
from udb_client.consume import ConsumeOptions, consume, consume_async
from udb_client.table import Table, TableSpec
from udb_client.tx import TxScope


class Refused(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode):
        self._code = code

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return "refused"

    def trailing_metadata(self) -> tuple[Any, ...]:
        return ()


def event(event_id: str) -> Any:
    return udb_events_pb2.CDCEnvelope(
        event_id=event_id, payload_json=json.dumps({"envelope_version": 2, "payload": {}})
    )


def marker(event_id: str) -> Any:
    return udb_events_pb2.CDCEnvelope(
        event_id=event_id, progress_only=True, payload_json=json.dumps({"kind": "progress", "caught_up": True})
    )


class Stream:
    def __init__(self, items: list[Any], refused: bool = False):
        self.items, self.refused, self.cancelled = items, refused, threading.Event()

    def initial_metadata(self) -> tuple[Any, ...]:
        return ()

    def done(self) -> bool:
        return self.refused

    def cancel(self) -> None:
        self.cancelled.set()

    def __iter__(self) -> Any:
        for item in self.items:
            if isinstance(item, Exception):
                raise item
            yield item
        self.cancelled.wait(10)


class AsyncStream(Stream):
    async def initial_metadata(self) -> tuple[Any, ...]:  # type: ignore[override]
        return ()

    async def __aiter__(self) -> Any:
        for item in self.items:
            if isinstance(item, Exception):
                raise item
            yield item
        while not self.cancelled.is_set():
            await asyncio.sleep(0.01)


class Feed:
    def __init__(self, stream: type[Stream]):
        self.connections = [
            stream([marker("m1"), event("a"), Refused(grpc.StatusCode.UNAUTHENTICATED)]),
            stream([Refused(grpc.StatusCode.UNAVAILABLE)], refused=True),
            stream([marker("m2"), event("b")]),
        ]
        self.requests: list[Any] = []
        self.bearers: list[str] = []
        self.log: list[str] = []
        self.stub = SimpleNamespace(PublishCDC=self.publish)

    def publish(self, request: Any, metadata: Any) -> Stream:
        self.requests.append(request)
        self.bearers.append(dict(metadata)["authorization"])
        return self.connections.pop(0)

    def _with_context(self, request: Any, _metadata: Any) -> Any:
        return request

    def _call_metadata(self, _metadata: Any) -> tuple[tuple[str, str], ...]:
        return (("authorization", "Bearer stale"), ("x-tenant-id", "acme"))

    def options(self) -> ConsumeOptions:
        return ConsumeOptions(
            ephemeral=True, backoff=0.001,
            on_connected=lambda: self.log.append("connected"),
            on_caught_up=lambda: self.log.append("caught up"),
            on_error=lambda _error: self.log.append("down"),
            token=lambda: f"token-{len(self.requests) + 1}",
        )

    def check(self) -> None:
        assert self.log == ["connected", "caught up", "a", "down", "down", "connected", "caught up", "b"]
        assert self.bearers == ["Bearer token-1", "Bearer token-2", "Bearer token-3"]
        assert [(r.consumer_name, r.since_event_id) for r in self.requests] == [("", ""), ("", "a"), ("", "a")]


def test_ephemeral_consumer_drives_a_live_feed_across_a_reconnect() -> None:
    feed, stop = Feed(Stream), threading.Event()

    def handle(consumed: Any) -> None:
        feed.log.append(consumed.id)
        if consumed.id == "b":
            stop.set()

    consume(feed, "", "topic", handle, options=feed.options(), stop=stop)
    feed.check()


def test_ephemeral_consumer_drives_a_live_feed_async() -> None:
    async def run() -> None:
        feed, stop = Feed(AsyncStream), asyncio.Event()

        async def handle(consumed: Any) -> None:
            feed.log.append(consumed.id)
            if consumed.id == "b":
                stop.set()

        await consume_async(feed, "", "topic", handle, options=feed.options(), stop=stop)
        feed.check()

    asyncio.run(run())


def test_ephemeral_consumer_refuses_from_earliest() -> None:
    with pytest.raises(ValueError, match="journal head"):
        consume(Feed(Stream), "", "topic", print, options=ConsumeOptions(ephemeral=True, from_earliest=True))


class Reads:
    """A client whose Select answers the given pages in turn."""

    def __init__(self, *pages: Any, strict: bool = False):
        self.pages, self.requests, self.strict_omitted_fields = list(pages), [], strict

    def read_fence(self) -> None:
        return None


SPEC: TableSpec[dict[str, Any]] = TableSpec(
    message_type="acme.v1.Person", key=("id",), fields=("id", "name", "email"),
    to_record=dict, to_fields=dict, from_row=dict,
)


def table(reads: Reads, monkeypatch: pytest.MonkeyPatch) -> Table[dict[str, Any]]:
    out = Table(reads, SPEC)

    def call(_rpc: str, request: Any) -> Any:
        reads.requests.append(request)
        return reads.pages[min(len(reads.requests), len(reads.pages)) - 1]

    monkeypatch.setattr(out, "_call", call)
    return out


def test_read_reports_left_out_columns_and_keeps_the_stored_row(monkeypatch: pytest.MonkeyPatch) -> None:
    page = types_pb2.RecordSet(records_json=[b'{"id":"1","name":null}'], omitted_fields=["email"])
    got = table(Reads(page), monkeypatch).select()
    assert got.omitted_fields == ["email"]
    assert got.records == [{"id": "1", "name": None}]
    with pytest.raises(UdbFieldsOmitted, match="email"):
        table(Reads(page, strict=True), monkeypatch).get({"id": "1"})


def test_select_all_takes_options_and_refuses_a_repeated_page_token(monkeypatch: pytest.MonkeyPatch) -> None:
    pages = [
        types_pb2.RecordSet(records_json=[b'{"id":"1"}'], has_more=True, next_page_token=token)
        for token in ("p1", "p2", "p1")
    ]
    reads, rows = Reads(*pages), []
    with pytest.raises(UdbError, match="repeated a page token"):
        table(reads, monkeypatch).select_all(None, rows.append, limit=1, order_by=["-name"], fields=["id"])
    assert len(rows) == 3
    for request in reads.requests:
        assert request.limit == 1 and request.sort[0].descending and list(request.fields) == ["id"]


def test_delete_if_carries_its_guard() -> None:
    added: list[Any] = []
    scope = TxScope.__new__(TxScope)
    scope._add = added.append  # type: ignore[method-assign]
    scope._fail = lambda error: error  # type: ignore[method-assign]
    scope.delete_if("acme.v1.Person", {"id": "1"}, {"name": "ada"})
    assert added[0].operation == "delete" and added[0].expected["name"] == "ada"
    with pytest.raises(ValueError, match="non-empty expected"):
        scope.delete_if("acme.v1.Person", {"id": "1"}, {})


def test_typed_consumer_never_reads_a_batch_summary_as_an_empty_row() -> None:
    summary = json.dumps({"envelope_version": 2, "operation": "bulk_upsert", "payload": {"row_count": 3}})

    def run(**options: Any) -> list[int]:
        feed, stop, rows = Feed(Stream), threading.Event(), []
        feed.connections = [Stream([udb_events_pb2.CDCEnvelope(event_id="b1", payload_json=summary)])]

        def on_batch(batch: Any) -> None:
            rows.append(batch.payload["row_count"])
            stop.set()

        consume(
            feed, "", "topic", lambda _event: pytest.fail("a batch summary reached the row handler"),
            message_type=file_pb2.File, stop=stop,
            options=ConsumeOptions(ephemeral=True, on_batch=on_batch if options else None),
        )
        return rows

    with pytest.raises(UdbError, match="carries no rows"):
        run()
    assert run(on_batch=True) == [3]
