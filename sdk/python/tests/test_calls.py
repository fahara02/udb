"""The calls handler answers the shared cases of ``sdk/conformance/calls-cases.json``
through a real gRPC server, as every SDK's handler does."""

from __future__ import annotations

import asyncio
import json
from concurrent import futures
from pathlib import Path

import grpc
import pytest
from google.protobuf import json_format
from udb.core.webrtc.services.v1 import webrtc_service_pb2 as pb
from udb.core.webrtc.services.v1 import webrtc_service_pb2_grpc as pb_grpc
from udb.entity.v1 import error_pb2
from udb_client import UdbProject
from udb_client.calls import CallPerson, CallRefusal, CallsHandler

CASES = json.loads(
    (Path(__file__).resolve().parents[2] / "conformance" / "calls-cases.json").read_text("utf-8")
)["cases"]


class Broker(pb_grpc.PeerServiceServicer, pb_grpc.RoomServiceServicer):
    """Answers the one RPC of the running case."""

    def __init__(self) -> None:
        self.case: dict = {}
        self.seen: list[str] = []
        self.wrong: list[str] = []

    def _answer(self, method, request, context, answer):
        self.seen.append(method)
        rpc = self.case.get("rpc") or {}
        if rpc.get("method") != method:
            context.abort(grpc.StatusCode.INTERNAL, "not the expected call")
        for name, want in rpc["request"].items():
            got = getattr(request, name)
            enum = request.DESCRIPTOR.fields_by_name[name].enum_type
            if enum:
                got = enum.values_by_number[got].name
            if got != want:
                self.wrong.append(f"{name}: {got!r} != {want!r}")
        error = rpc.get("error")
        if error:
            detail = error_pb2.ErrorDetail(
                policy_decision_id=error["policy_decision_id"],
                capability_required=error["capability_required"],
            )
            context.set_trailing_metadata((("udb-error-detail-bin", detail.SerializeToString()),))
            context.abort(grpc.StatusCode[error["code"]], "operator words the page must not see")
        return json_format.ParseDict(rpc["answer"], answer)

    def JoinSession(self, request, context):
        return self._answer("JoinSession", request, context, pb.JoinSessionResponse())

    def ResumeSession(self, request, context):
        return self._answer("ResumeSession", request, context, pb.ResumeSessionResponse())

    def LeaveSession(self, request, context):
        return self._answer("LeaveSession", request, context, pb.LeaveSessionResponse())

    def ControlCall(self, request, context):
        return self._answer("ControlCall", request, context, pb.ControlCallResponse())

    def JoinRoomAsGuest(self, request, context):
        return self._answer("JoinRoomAsGuest", request, context, pb.JoinRoomAsGuestResponse())


@pytest.fixture(scope="module")
def served():
    broker = Broker()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pb_grpc.add_PeerServiceServicer_to_server(broker, server)
    pb_grpc.add_RoomServiceServicer_to_server(broker, server)
    target = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    server.start()
    project = UdbProject.connect(
        target=target,
        webrtc_target=target,
        tenant_id="11111111-1111-4111-8111-111111111111",
        purpose="calls-test",
    )
    yield broker, project
    project.close()
    server.stop(None).wait()


def authorize(kind: str | None) -> CallPerson:
    if kind == "named":
        return CallPerson(display_name="Rina", metadata='{"role":"doctor"}')
    if kind == "waits":
        return CallPerson(role="host", person_id="u1", needs_admission=True)
    if kind == "forbid":
        raise CallRefusal("FORBIDDEN")
    if kind == "unauthenticated":
        raise CallRefusal("UNAUTHENTICATED")
    if kind == "custom":
        raise CallRefusal("PAY_FIRST", "The invoice is open", 402)
    if kind == "crash":
        raise RuntimeError("the database is on fire")
    return CallPerson()


async def asgi(handler: CallsHandler, method: str, path: str, headers: dict, body: bytes):
    """One request in two chunks, as a server sends it."""
    half = len(body) // 2
    messages = [
        {"type": "http.request", "body": body[:half], "more_body": True},
        {"type": "http.request", "body": body[half:], "more_body": False},
    ]
    sent: list[dict] = []

    async def receive():
        return messages.pop(0)

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "headers": [(k.encode(), v.encode()) for k, v in headers.items()],
    }
    await handler(scope, receive, send)
    answered = {k.decode(): v.decode() for k, v in sent[0]["headers"]}
    return sent[0]["status"], answered, sent[1]["body"]


@pytest.mark.parametrize("through", ["handle", "asgi"])
@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
def test_calls_handler(served, case: dict, through: str) -> None:
    broker, project = served
    broker.case, broker.seen, broker.wrong = case, [], []
    failures: list[BaseException] = []
    handler = CallsHandler(
        webrtc=project.webrtc,
        authorize=lambda _request, _room: authorize(case.get("authorize")),
        on_error=failures.append,
    )
    body = case["body"] if isinstance(case["body"], str) else json.dumps(case["body"])
    headers = {
        "content-type": case.get("content_type", "application/json"),
        "user-agent": "test-page",
    }
    method = case.get("method", "POST")
    if through == "handle":
        status, answered, raw = handler.handle(case["path"], headers, body.encode(), method=method)
    else:
        status, answered, raw = asyncio.run(
            asgi(handler, method, case["path"], headers, body.encode())
        )
    assert (status, json.loads(raw)) == (case["status"], case["answer"])
    assert answered["cache-control"] == "no-store"
    assert broker.wrong == []
    if "rpc" not in case:
        assert broker.seen == []
    assert bool(failures) == (case["status"] in (500, 503))
