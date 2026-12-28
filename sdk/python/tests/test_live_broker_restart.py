"""Live broker-restart recovery (parity with the Go SDK's TestLiveBrokerRestartRecovery).

Skipped unless ``UDB_LIVE_SDK_TESTS=1`` and ``UDB_LIVE_BROKER_RESTART_CMD`` names a
command (run with ``sh -c``) that restarts the broker on the same addresses and
KEEPS its database (sessions, users and tenant ids survive); a reset that recreates
the database is a different scenario.

The same ``connect_enterprise`` session must reconnect by itself and keep working on
the data plane (GetCapabilities) and the native control plane (ValidateSession).
While the broker is down a call may fail UNAVAILABLE; any other failure, or no
recovery within 90s, fails the test.

Across that restart the sessions are also revoked (the client must sign in again by
itself), and the grant of a running service account is replaced (the client must
adopt the new scopes and carry on).
"""

from __future__ import annotations

import os
import subprocess
import time
from typing import Any, Callable

import grpc
import pytest

from udb.core.authn.entity.v1 import enums_pb2 as authn_enums
from udb.core.authn.services.v1 import authn_service_pb2 as authn_service_pb
from udb.core.authn.services.v1 import core_pb2 as authn_pb
from udb.core.authz.services.v1 import authz_service_pb2_grpc as authz_grpc
from udb.core.authz.services.v1 import core_pb2 as authz_pb
from udb_client._reconnect import status_code
from udb_client.enterprise import EnterpriseConfig, connect_enterprise

RESTART_CMD = os.getenv("UDB_LIVE_BROKER_RESTART_CMD", "").strip()
RECOVERY_S = 90.0

pytestmark = pytest.mark.skipif(
    os.getenv("UDB_LIVE_SDK_TESTS") != "1" or not RESTART_CMD,
    reason="requires a live broker and UDB_LIVE_BROKER_RESTART_CMD",
)


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise AssertionError(f"{name} is required when UDB_LIVE_SDK_TESTS=1")
    return value


def granted_service_session(admin: Any, scopes: list[str]) -> tuple[Any, Any]:
    """Create an ACTIVE service account with a typed grant as ``admin`` and sign it in."""
    username = f"sdk-restart-py-{time.time_ns()}"
    password = f"Restart#{time.time_ns()}"
    tenant, project = admin.canonical_tenant_id, admin.canonical_project_id
    headers = lambda: admin.native_metadata().to_grpc_metadata()  # noqa: E731
    user_id = admin.auth.authn.CreateUser(
        authn_pb.CreateUserRequest(
            username=username,
            email=f"{username}@example.invalid",
            password=password,
            full_name="SDK live restart account",
            tenant_id=tenant,
            project_id=project,
            account_kind=authn_enums.ACCOUNT_KIND_SERVICE_ACCOUNT,
        ),
        metadata=headers(),
        timeout=20,
    ).user.user_id
    admin.auth.authn.ChangeUserStatus(
        authn_pb.ChangeUserStatusRequest(
            user_id=user_id, new_status=authn_enums.USER_STATUS_ACTIVE, reason="sdk live broker restart"
        ),
        metadata=headers(),
        timeout=20,
    )
    grant = admin.auth.authn.CreateServiceAccountGrant(
        authn_service_pb.CreateServiceAccountGrantRequest(
            tenant_id=tenant,
            user_id=user_id,
            project_id=project,
            service_identity=f"spiffe://ci.udb/{username}",
            approved_scopes=scopes,
            reason="sdk live broker restart",
        ),
        metadata=headers(),
        timeout=20,
    ).grant
    session = connect_enterprise(
        EnterpriseConfig(
            target=required_env("UDB_GRPC_TARGET"),
            auth_target=required_env("UDB_AUTH_GRPC_TARGET"),
            username=username,
            password=password,
            tenant_code=required_env("UDB_LIVE_TENANT"),
            project_id=project,
            purpose="python.live.broker-restart.service",
            deadline=5.0,
        )
    )
    return session, grant


def revoke_session(session: Any) -> None:
    session.auth.authn.Logout(
        authn_pb.LogoutRequest(session_id=session._token.session_id, revoke_reason="sdk live broker restart"),
        metadata=session.native_metadata().to_grpc_metadata(),
        timeout=20,
    )


def expire_bearer(session: Any) -> None:
    """Let the bearer come due, so the next call has to renew it."""
    with session._state_lock:
        session._token.expires_at = time.time() - 1


def test_live_broker_restart_recovery() -> None:
    sess = connect_enterprise(
        EnterpriseConfig(
            target=required_env("UDB_GRPC_TARGET"),
            auth_target=required_env("UDB_AUTH_GRPC_TARGET"),
            username=required_env("UDB_LIVE_USERNAME"),
            password=required_env("UDB_LIVE_PASSWORD"),
            tenant_code=required_env("UDB_LIVE_TENANT"),
            project_id=required_env("UDB_LIVE_PROJECT"),
            purpose="python.live.broker-restart",
            deadline=5.0,
        )
    )
    with sess:
        service, grant = granted_service_session(sess, ["udb:authz:check-access", "udb:authz:check-access-for"])

        def service_probe() -> Any:
            stub = authz_grpc.AuthzServiceStub(service.native_channel)
            return stub.CheckAccess(
                authz_pb.CheckAccessRequest(user_id=grant.user_id, object="sdk-live-restart", action="read"),
                metadata=service.native_metadata().to_grpc_metadata(),
                timeout=5,
            )

        probes: list[tuple[str, Callable[[], Any]]] = [
            ("data GetCapabilities", lambda: sess.data.get_capabilities(metadata=sess.data_metadata())),
            (
                "native ValidateSession",
                lambda: sess.auth.validate_session(sess.bearer(), metadata=sess.native_metadata()),
            ),
        ]
        for name, call in probes:
            try:
                call()
            except Exception as exc:  # noqa: BLE001 - reported with its status
                pytest.fail(f"before restart, {name}: code={status_code(exc)} err={exc}")

        service_probe()
        # Replacing the grant ends the service's bearer too, so it signs out first.
        revoke_session(service)
        narrowed = ["udb:authz:check-access"]
        sess.auth.authn.ReplaceServiceAccountGrant(
            authn_service_pb.ReplaceServiceAccountGrantRequest(
                tenant_id=sess.canonical_tenant_id,
                user_id=grant.user_id,
                project_id=sess.canonical_project_id,
                approved_scopes=narrowed,
                expected_revision=grant.revision,
                reason="sdk live broker restart",
            ),
            metadata=sess.native_metadata().to_grpc_metadata(),
            timeout=20,
        )
        revoke_session(sess)

        subprocess.run(["sh", "-c", RESTART_CMD], check=True)

        expire_bearer(service)
        expire_bearer(sess)
        probes.append(("service CheckAccess", service_probe))

        for name, call in probes:
            deadline = time.monotonic() + RECOVERY_S
            while True:
                try:
                    call()
                    break
                except Exception as exc:  # noqa: BLE001 - only UNAVAILABLE is tolerated
                    code = status_code(exc)
                    if code != grpc.StatusCode.UNAVAILABLE:
                        pytest.fail(f"after restart, {name} on the same session: code={code} err={exc}")
                    if time.monotonic() > deadline:
                        pytest.fail(f"after restart, {name} stayed UNAVAILABLE for 90s: {exc}")
                    time.sleep(0.25)
        assert sess.refresh_error() is None, "the session reports a credential failure after the restart"
        assert service.refresh_error() is None, "the service session reports a credential failure"
        assert list(service.principal().scopes) == narrowed, "the replaced grant's scopes are adopted"
        service.close()
