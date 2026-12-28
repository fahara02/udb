"""A refused bearer on a stream or an async call, and a grant that changes while
the client runs."""

from __future__ import annotations

import asyncio
import threading
import time
from concurrent import futures
from typing import Any

import grpc
import pytest

from udb_client import UdbConfig, UdbProject
from udb_client.consume import ConsumeOptions, consume, consume_async
from udb_client.enterprise import EnterpriseConfig, connect_enterprise
from udb_client.project import UdbAsyncProject

authn_pb = pytest.importorskip("udb.core.authn.services.v1.core_pb2")
authn_grpc = pytest.importorskip("udb.core.authn.services.v1.authn_service_pb2_grpc")
cache_pb = pytest.importorskip("udb.core.cache.services.v1.cache_service_pb2")
cache_grpc = pytest.importorskip("udb.core.cache.services.v1.cache_service_pb2_grpc")
livequery_pb = pytest.importorskip("udb.core.livequery.services.v1.livequery_service_pb2")
livequery_grpc = pytest.importorskip("udb.core.livequery.services.v1.livequery_service_pb2_grpc")
events_pb = pytest.importorskip("udb.events.v1.udb_events_pb2")
broker_grpc = pytest.importorskip("udb.services.v1.data_broker_pb2_grpc")

TENANT = "11111111-1111-4111-8111-111111111111"
PROJECT = "22222222-2222-4222-8222-222222222222"


class RevocableBroker(
    authn_grpc.AuthnServiceServicer,
    cache_grpc.CacheServiceServicer,
    broker_grpc.DataBrokerServicer,
    livequery_grpc.LiveQueryServiceServicer,
):
    """Accepts only the newest bearer, on unary calls and streams, for an account
    whose grant can change."""

    def __init__(self) -> None:
        self.issued = 0
        self.current = ""
        self.scopes = ["data:read"]
        self.since: list[str] = []
        self.sent_scopes = ""
        self.login_scopes: list[str] = []
        self._server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
        authn_grpc.add_AuthnServiceServicer_to_server(self, self._server)
        cache_grpc.add_CacheServiceServicer_to_server(self, self._server)
        broker_grpc.add_DataBrokerServicer_to_server(self, self._server)
        livequery_grpc.add_LiveQueryServiceServicer_to_server(self, self._server)
        port = self._server.add_insecure_port("127.0.0.1:0")
        self.target = f"127.0.0.1:{port}"
        self._server.start()

    def stop(self) -> None:
        self._server.stop(None).wait()

    def _principal(self, requested: Any = ()) -> Any:
        return authn_pb.Principal(
            principal_id="principal-1",
            subject="gateway",
            user_id="user-1",
            tenant_id=TENANT,
            project_id=PROJECT,
            scopes=list(requested) or self.scopes,
        )

    def _grant(self, requested: Any, context: Any) -> None:
        if any(scope not in self.scopes for scope in requested):
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "requested scope is not granted")

    def _next(self) -> str:
        self.issued += 1
        self.current = f"tok-{self.issued}"
        return self.current

    def _check(self, context: Any) -> None:
        headers = dict(context.invocation_metadata())
        self.sent_scopes = headers.get("x-scopes", "")
        if headers.get("authorization") != f"Bearer {self.current}":
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid credential")

    def Authenticate(self, request: Any, context: Any) -> Any:
        expires = int(time.time()) + 3600
        if not request.api_key:
            return authn_pb.AuthnResponse(expires_at_unix=expires, principal=self._principal())
        self._grant(request.requested_scopes, context)
        return authn_pb.AuthnResponse(
            access_token=self._next(),
            expires_at_unix=expires,
            principal=self._principal(request.requested_scopes),
        )

    def Login(self, request: Any, context: Any) -> Any:
        raw = dict(context.invocation_metadata()).get("x-scopes", "")
        requested = [scope for scope in raw.split(",") if scope]
        self.login_scopes.append(",".join(requested))
        self._grant(requested, context)
        return authn_pb.LoginResponse(
            access_token=self._next(), refresh_token="refresh", session_id="session", access_token_expires_in=3600
        )

    def RefreshToken(self, request: Any, context: Any) -> Any:
        context.abort(grpc.StatusCode.UNAUTHENTICATED, "refresh token is not known")

    def Increment(self, request: Any, context: Any) -> Any:
        self._check(context)
        return cache_pb.IncrementResponse(value=1)

    # Each subscription delivers one change; the first one then loses the session.
    def PublishCDC(self, request: Any, context: Any) -> Any:
        self._check(context)
        self.since.append(request.since_event_id)
        first = not request.since_event_id
        yield events_pb.CDCEnvelope(
            event_id="e1" if first else "e2",
            topic="t",
            payload_json='{"envelope_version":2,"event_type":"x","payload":{}}',
        )
        if first:
            self.current = "revoked"
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "the session is gone")
        while context.is_active():
            time.sleep(0.02)

    def Subscribe(self, request: Any, context: Any) -> Any:
        self._check(context)
        self.since.append(request.since_event_id)
        first = not request.since_event_id
        yield livequery_pb.SubscribeResponse(
            change=livequery_pb.LiveQueryChange(
                event_id="c1" if first else "c2", op="LIVE_QUERY_CHANGE_OP_INSERT", row_json="{}"
            )
        )
        if first:
            self.current = "revoked"
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "the session is gone")
        while context.is_active():
            time.sleep(0.02)


@pytest.fixture
def broker():
    b = RevocableBroker()
    try:
        yield b
    finally:
        b.stop()


def _service(broker: RevocableBroker, **extra: Any) -> UdbProject:
    return UdbProject(UdbConfig(target=broker.target, tenant_id=TENANT, api_key="svc-key", deadline=2.0, **extra))


def _increment(project: UdbProject) -> Any:
    request = cache_pb.IncrementRequest(namespace="limits", key="gateway", delta=1)
    return cache_grpc.CacheServiceStub(project._ctl_channel).Increment(
        request, metadata=project.metadata.to_grpc_metadata(), timeout=5
    )


def test_consume_renews_a_refused_bearer_and_keeps_its_position(broker) -> None:
    with _service(broker) as project:
        stop = threading.Event()
        watchdog = threading.Timer(6.0, stop.set)
        watchdog.start()
        seen: list[str] = []

        def handle(event: Any) -> None:
            seen.append(event.id)
            if event.id == "e2":
                stop.set()

        consume(project, "", "t", handle, options=ConsumeOptions(ephemeral=True, backoff=0.05), stop=stop)
        watchdog.cancel()
    assert seen == ["e1", "e2"]
    assert broker.since == ["", "e1"]
    assert broker.issued == 2


def test_consume_async_renews_a_refused_bearer(broker) -> None:
    seen: list[str] = []

    async def run() -> None:
        project = UdbAsyncProject.from_project(_service(broker))
        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(6.0, stop.set)

        def handle(event: Any) -> None:
            seen.append(event.id)
            if event.id == "e2":
                stop.set()

        try:
            await consume_async(
                project, "", "t", handle, options=ConsumeOptions(ephemeral=True, backoff=0.05), stop=stop
            )
        finally:
            await project.close()

    asyncio.run(run())
    assert seen == ["e1", "e2"]


def test_live_query_renews_a_refused_bearer_and_resumes(broker) -> None:
    with _service(broker) as project:
        query = project.live_query("acme.v1.Row", backoff=0.05)
        watchdog = threading.Timer(6.0, query.cancel)
        watchdog.start()
        seen: list[str] = []
        for event in query:
            seen.append(event.event_id)
            if event.event_id == "c2":
                query.cancel()
        watchdog.cancel()
    assert seen == ["c1", "c2"]


def test_async_unary_call_renews_a_refused_bearer(broker) -> None:
    async def run() -> None:
        project = UdbAsyncProject.from_project(_service(broker))
        try:
            broker.current = "revoked"
            stub = cache_grpc.CacheServiceStub(project._async_control_channel())
            request = cache_pb.IncrementRequest(namespace="limits", key="gateway", delta=1)
            await stub.Increment(request, metadata=project.metadata.to_grpc_metadata(), timeout=5)
        finally:
            await project.close()

    asyncio.run(run())
    assert broker.issued == 2


@pytest.mark.parametrize(
    ("before", "after", "requested"),
    [
        (["data:read", "data:write"], ["data:read"], ()),
        (["data:read"], ["data:read", "data:write"], ()),
        (["data:read", "data:write"], ["data:read"], ("data:read",)),
        (["data:read"], [], ()),
    ],
    ids=["removed", "added", "configured-subset", "all-removed"],
)
def test_service_account_adopts_changed_scopes(broker, before, after, requested) -> None:
    broker.scopes = before
    with _service(broker, scopes=requested) as project:

        async def follow() -> UdbAsyncProject:
            return UdbAsyncProject.from_project(project, owns=False)

        follower = asyncio.run(follow())  # an async channel is made inside a loop
        stale = project.metadata.with_purpose("other")
        broker.scopes = after
        broker.current = "revoked"
        _increment(project)
        _increment(project)
        assert broker.sent_scopes == ",".join(after)
        assert list(project.principal().scopes) == after
        assert list(project.metadata.scopes) == after
        assert list(follower.metadata.scopes) == after
        assert dict(stale.to_grpc_metadata())["x-scopes"] == ",".join(after)
        assert project.api_key_renewal_error() is None


def test_password_session_signs_in_with_configured_scopes_and_adopts_the_grant(broker) -> None:
    broker.scopes = ["data:read", "data:write"]
    session = connect_enterprise(
        EnterpriseConfig(target=broker.target, username="gateway", password="secret", tenant_code="acme", deadline=2.0)
    )
    with session:
        broker.scopes = ["data:read"]
        broker.current = "revoked"
        _increment(session)
        assert broker.sent_scopes == "data:read"
        assert list(session.principal().scopes) == ["data:read"]
        assert list(session.metadata.scopes) == ["data:read"]
        assert list(session.config.scopes) == ["data:read"]
    assert broker.login_scopes == ["", ""], "a re-login must not ask for the scopes last granted"


def test_strict_omitted_fields_applies_to_the_whole_client() -> None:
    config = UdbConfig(target="127.0.0.1:1", tenant_id=TENANT, strict_omitted_fields=True)
    with UdbProject(config) as project:
        assert project.data.strict_omitted_fields is True
    with UdbProject(UdbConfig(target="127.0.0.1:1", tenant_id=TENANT)) as project:
        assert project.data.strict_omitted_fields is False

    async def run() -> None:
        follower = UdbAsyncProject(config)
        assert follower.data.strict_omitted_fields is True
        await follower.close()

    asyncio.run(run())
