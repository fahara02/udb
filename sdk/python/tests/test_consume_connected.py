"""`on_connected` says the broker accepted the subscription, and nothing else."""

from __future__ import annotations

import asyncio
import threading
from concurrent import futures

import grpc
import pytest
from udb.services.v1 import data_broker_pb2_grpc as data_grpc
from udb_client import Metadata, UdbAsyncClient, UdbClient, UdbError
from udb_client.consume import ConsumeOptions, consume, consume_async

META = Metadata(tenant_id="acme", purpose="test", correlation_id="c-1")


class Broker(data_grpc.DataBrokerServicer):
    accept = False

    def PublishCDC(self, request, context):
        if not self.accept:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "CDC is off")
        context.send_initial_metadata((("x-udb-version", "0.0.0"),))
        while context.is_active():
            threading.Event().wait(0.02)
        yield from ()


@pytest.fixture
def served():
    broker = Broker()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    data_grpc.add_DataBrokerServicer_to_server(broker, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    yield broker, f"127.0.0.1:{port}"
    server.stop(None).wait()


def run(target: str, mode: str, on_connected, stop) -> None:
    options = ConsumeOptions(on_connected=on_connected)
    if mode == "sync":
        with UdbClient(target, META) as db:
            consume(db, "c", "orders.*", lambda _: None, options=options, stop=stop)
        return

    async def go() -> None:
        async with UdbAsyncClient(target, META) as db:
            await consume_async(db, "c", "orders.*", lambda _: None, options=options, stop=stop)

    asyncio.run(asyncio.wait_for(go(), 10))


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_a_refused_subscription_is_never_reported_as_connected(served, mode: str) -> None:
    _, target = served
    connected: list[int] = []
    # The status of a refusal can arrive just after its (empty) headers, so one
    # attempt proves little.
    for _ in range(20):
        with pytest.raises(UdbError):
            run(target, mode, lambda: connected.append(1), None)
    assert connected == []


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_a_quiet_topic_is_connected_before_its_first_event(served, mode: str) -> None:
    broker, target = served
    broker.accept = True
    connected: list[int] = []
    stop = threading.Event() if mode == "sync" else asyncio.Event()

    def on_connected() -> None:
        connected.append(1)
        stop.set()

    run(target, mode, on_connected, stop)
    assert connected == [1]
