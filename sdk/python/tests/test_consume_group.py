"""Consumer group members against a scripted broker. Sync and async run the same
assertions; the Go and TypeScript SDKs test the same cases."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from types import SimpleNamespace
from typing import Any

import grpc
import pytest

from udb.entity.v1 import types_pb2
from udb.events.v1 import udb_events_pb2
from udb_client import ConsumeGroupOptions, consume_group, consume_group_async

LEASE = "00000000-0000-4000-8000-00000000000a"


class Refusal(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode):
        super().__init__(code.name)
        self._code = code

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return "refused"

    def trailing_metadata(self) -> tuple[Any, ...]:
        return ()


def claimed(position: int, slot: int = 0, attempt: int = 1, version: int = 2) -> types_pb2.ClaimedCdcEvent:
    return types_pb2.ClaimedCdcEvent(
        event=udb_events_pb2.CDCEnvelope(
            event_id=f"event-{position}",
            topic="fixture",
            partition_key=f"key-{slot}",
            journal_position=position,
            payload_json=json.dumps(
                {"envelope_version": version, "event_type": "fixture.event", "payload": {"n": position}}
            ),
        ),
        slot=slot,
        delivery_attempt=attempt,
    )


class Broker:
    """Answers claims from a script and records every call."""

    def __init__(self, *script: Any):
        self.script = list(script)
        self.claims: list[Any] = []
        self.settled: list[Any] = []
        self.metadata: list[Any] = []
        self.settle_script: list[Any] = []
        self.on_empty: Any = None

    def claim(self, request: Any, metadata: Any) -> Any:
        self.claims.append(request)
        self.metadata.append(metadata)
        if not self.script:
            self.on_empty()
            return types_pb2.ClaimCdcEventsResponse()
        step = self.script.pop(0)
        if isinstance(step, Exception):
            raise step
        return types_pb2.ClaimCdcEventsResponse(lease_id=LEASE, events=step, lease_seconds=30)

    def settle(self, request: Any) -> Any:
        self.settled.append(request)
        step = self.settle_script.pop(0) if self.settle_script else None
        if isinstance(step, Exception):
            raise step
        return step or types_pb2.SettleCdcEventsResponse(lease_held=not request.release)

    def client(self, is_async: bool) -> Any:
        def claim(request: Any, metadata: Any, timeout: float) -> Any:
            return self.claim(request, metadata)

        def settle(request: Any, metadata: Any, timeout: float) -> Any:
            return self.settle(request)

        async def claim_async(request: Any, metadata: Any, timeout: float) -> Any:
            return self.claim(request, metadata)

        async def settle_async(request: Any, metadata: Any, timeout: float) -> Any:
            return self.settle(request)

        return SimpleNamespace(
            stub=SimpleNamespace(
                ClaimCdcEvents=claim_async if is_async else claim,
                SettleCdcEvents=settle_async if is_async else settle,
            ),
            _with_context=lambda request, _: request,
            _call_metadata=lambda _: (("authorization", "Bearer client"),),
        )


@pytest.fixture(params=["sync", "async"])
def consume(request: pytest.FixtureRequest) -> Any:
    def run(broker: Broker, handle: Any, **options: Any) -> list[str]:
        errors: list[str] = []
        settings = ConsumeGroupOptions(
            member="m", backoff=0.001, on_error=lambda error: errors.append(str(error)), **options
        )
        if request.param == "sync":
            stop = threading.Event()
            broker.on_empty = stop.set
            consume_group(broker.client(False), "g", "fixture", lambda e: handle(e, stop), options=settings, stop=stop)
            return errors

        async def main() -> None:
            stop = asyncio.Event()
            broker.on_empty = stop.set
            await consume_group_async(
                broker.client(True), "g", "fixture", lambda e: handle(e, stop), options=settings, stop=stop
            )

        asyncio.run(main())
        return errors

    return run


def acked(broker: Broker) -> list[int]:
    return [position for request in broker.settled for position in request.acked_positions]


def test_handled_events_are_acknowledged_together(consume: Any) -> None:
    broker = Broker([claimed(1), claimed(2, slot=1), claimed(3)])
    seen: list[int] = []
    consume(broker, lambda event, _: seen.append(event.payload["n"]), max_events=50, from_earliest=True)
    assert seen == [1, 2, 3]
    assert len(broker.settled) == 1, "one call settles the claim"
    assert acked(broker) == [1, 2, 3]
    assert broker.settled[0].release and broker.settled[0].lease_id == LEASE
    first = broker.claims[0]
    assert (first.group_name, first.member_name, first.topic_pattern) == ("g", "m", "fixture")
    assert (first.max_events, first.lease_seconds, first.max_delivery_attempts, first.wait_ms) == (50, 30, 5, 5000)
    assert first.start == types_pb2.CDC_CONSUMER_START_EARLIEST


def test_a_failure_holds_back_its_slot_only(consume: Any) -> None:
    broker = Broker([claimed(1), claimed(2, attempt=3), claimed(3, slot=1), claimed(4)])
    seen: list[int] = []

    def handle(event: Any, _: Any) -> None:
        seen.append(event.payload["n"])
        if event.payload["n"] == 2:
            raise RuntimeError("poison pill")

    errors = consume(broker, handle)
    assert seen == [1, 2, 3], "4 waits behind 2 in its slot"
    failure = broker.settled[0]
    assert [(f.journal_position, f.reason) for f in failure.failures] == [(2, "poison pill")]
    assert list(failure.acked_positions) == [1]
    assert acked(broker) == [1, 3]
    assert any("event-2 delivery 3" in error for error in errors)


def test_a_stopped_member_gives_the_rest_back(consume: Any) -> None:
    broker = Broker([claimed(1), claimed(2)])
    consume(broker, lambda _, stop: stop.set())
    assert len(broker.claims) == 1
    assert acked(broker) == [1] and broker.settled[-1].release


def test_a_long_handler_keeps_its_lease_and_a_lost_lease_starts_nothing_more(consume: Any) -> None:
    broker = Broker([claimed(1), claimed(2)])
    broker.settle_script = [types_pb2.SettleCdcEventsResponse(lease_held=False)]
    seen: list[int] = []

    def handle(event: Any, _: Any) -> Any:
        seen.append(event.payload["n"])
        if threading.current_thread() is threading.main_thread():
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                time.sleep(0.6)
                return None
            return asyncio.sleep(0.6)
        return None

    consume(broker, handle, lease_seconds=1)
    assert broker.settled[0].renew_lease_seconds == 1
    assert seen == [1], "another member has event 2 now"


def test_a_lost_settlement_is_retried_without_running_the_handler_again(consume: Any) -> None:
    broker = Broker([claimed(1)], [claimed(1, attempt=2)])
    broker.settle_script = [Refusal(grpc.StatusCode.UNAVAILABLE)]
    seen: list[int] = []
    consume(broker, lambda event, _: seen.append(event.payload["n"]))
    assert seen == [1]
    assert acked(broker) == [1, 1, 1], "the retry, then the redelivery"


def test_refusals_stop_and_transient_errors_retry(consume: Any) -> None:
    broker = Broker(Refusal(grpc.StatusCode.UNAVAILABLE), [claimed(1)])
    errors = consume(broker, lambda *_: None)
    assert acked(broker) == [1] and any("retrying" in error for error in errors)
    with pytest.raises(Exception) as refused:
        consume(Broker(Refusal(grpc.StatusCode.PERMISSION_DENIED)), lambda *_: None)
    assert refused.value.code == grpc.StatusCode.PERMISSION_DENIED


def test_an_envelope_this_sdk_cannot_read_stops_the_member(consume: Any) -> None:
    broker = Broker([claimed(1), claimed(2, version=99)])
    with pytest.raises(Exception, match="newer than this SDK understands"):
        consume(broker, lambda *_: None)
    assert acked(broker) == [1] and broker.settled[-1].release
    assert not any(request.failures for request in broker.settled), "not charged as a failure"


def test_a_token_source_is_asked_before_every_claim(consume: Any) -> None:
    tokens = iter(["first", "Bearer second"])
    broker = Broker([claimed(1)])
    consume(broker, lambda *_: None, token=lambda: next(tokens))
    assert [dict(metadata)["authorization"] for metadata in broker.metadata] == ["Bearer first", "Bearer second"]


def test_options_are_bounded_and_the_default_member_is_a_valid_name() -> None:
    options = ConsumeGroupOptions(max_events=5000, lease_seconds=9999, max_delivery_attempts=1).normalized()
    assert (options.max_events, options.lease_seconds, options.max_delivery_attempts) == (1000, 3600, 2)
    assert 1 <= len(options.member) <= 120
    assert all(char.isalnum() or char in "_.:-" for char in options.member)
