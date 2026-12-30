"""The server side of the call client that ``udb gen calls`` writes.

:class:`CallsHandler` answers its requests, as an ASGI app (FastAPI, Starlette)
or through :meth:`CallsHandler.handle` in any other framework. The browser gets a
place in the room and a media-server token, never a UDB credential.

======================  =====================================
``POST …/join``          ``{ room_id, display_name }``
``POST …/resume``        ``{ room_id, resume_token }``
``POST …/guest/join``    ``{ guest_token, display_name }``
``POST …/guest/resume``  ``{ guest_token, resume_token }``
``POST …/leave``         ``{ resume_token }``
======================  =====================================
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

import grpc

from .error_code import inspect

__all__ = ["CallPerson", "CallRefusal", "CallRequest", "CallsHandler"]

_log = logging.getLogger("udb_client.calls")
_MAX_BODY = 16 * 1024

_KINDS: dict[str, tuple[int, str]] = {
    "INVALID": (400, "the request is not valid"),
    "UNAUTHENTICATED": (401, "sign in first"),
    "FORBIDDEN": (403, "you may not join this call"),
    "GUEST_PASS_INVALID": (403, "the link is not valid"),
    "RESUME_TOKEN_INVALID": (403, "the call has to be joined again"),
    "NOT_FOUND": (404, "there is no such call"),
    "ROOM_FULL": (409, "the call is full or not open"),
    "NO_MEMBER_PRESENT": (409, "nobody is there yet"),
    "CALL_ENDED": (410, "the call has ended"),
    "GUEST_PASS_EXPIRED": (410, "the link has expired"),
    "GUEST_PASS_REVOKED": (410, "the link was turned off"),
    "GUEST_PASS_USED_UP": (410, "the link has been used as often as it allows"),
    "RATE_LIMITED": (429, "too many tries, wait a moment"),
    "INTERNAL": (500, "the call could not be started"),
    "SFU_NOT_AVAILABLE": (501, "calls are not set up on this server"),
    "TURN_NOT_CONFIGURED": (501, "calls are not set up on this server"),
    "UNAVAILABLE": (503, "calls are not reachable right now"),
}

#: The broker's own name for a refusal and the page's code for it.
_DECISIONS = {
    "room_not_joinable": "ROOM_FULL",
    "no_member_present": "NO_MEMBER_PRESENT",
    "call_ended": "CALL_ENDED",
    "resume_token_invalid": "RESUME_TOKEN_INVALID",
    "guest_pass_invalid": "GUEST_PASS_INVALID",
    "guest_pass_expired": "GUEST_PASS_EXPIRED",
    "guest_pass_revoked": "GUEST_PASS_REVOKED",
    "guest_pass_used_up": "GUEST_PASS_USED_UP",
    "webrtc_sfu": "SFU_NOT_AVAILABLE",
    "turn_secret": "TURN_NOT_CONFIGURED",
}

_GRPC_CODES = {
    grpc.StatusCode.INVALID_ARGUMENT: "INVALID",
    grpc.StatusCode.NOT_FOUND: "NOT_FOUND",
    grpc.StatusCode.RESOURCE_EXHAUSTED: "RATE_LIMITED",
    grpc.StatusCode.UNAVAILABLE: "UNAVAILABLE",
    grpc.StatusCode.DEADLINE_EXCEEDED: "UNAVAILABLE",
    grpc.StatusCode.ABORTED: "UNAVAILABLE",
}


@dataclass(frozen=True)
class CallPerson:
    """What the server says about the person who joins."""

    #: The name the others see. Without it the one the page sent is used.
    display_name: str = ""
    #: JSON kept with the peer.
    metadata: str = ""
    #: Act as this client instead of the handler's (for example the person's own
    #: sign-in instead of a service account).
    webrtc: Any = None


class CallRefusal(Exception):
    """Raise it from ``authorize``; the page gets the code and the message."""

    def __init__(self, code: str, message: str = "", status: int = 0):
        usual_status, usual_message = _KINDS.get(code, (403, code))
        self.code = code
        self.status = status or usual_status
        self.message = message or usual_message
        super().__init__(f"{code}: {self.message}")


@dataclass(frozen=True)
class CallRequest:
    """What ``authorize`` sees of the page's request."""

    path: str
    #: Names in lower case.
    headers: Mapping[str, str] = field(default_factory=dict)
    #: The ASGI scope when there is one (``scope["state"]``, ``scope["user"]``).
    scope: Mapping[str, Any] = field(default_factory=dict)


def _code_of(error: BaseException) -> str:
    current: BaseException | None = error
    while current is not None:
        detail = getattr(current, "error_detail", None)
        for name in ("policy_decision_id", "capability_required"):
            code = _DECISIONS.get(getattr(detail, name, "") or "")
            if code:
                return code
        current = current.__cause__
    # Anything else is the server's own credential, permissions or a defect:
    # nothing the person did.
    return _GRPC_CODES.get(inspect(error).grpc_code, "INTERNAL")  # type: ignore[arg-type]


def _grant(joined: Any, room_id: str, peer_id: str) -> dict[str, Any]:
    if not joined.sfu_join_token:
        raise CallRefusal("SFU_NOT_AVAILABLE")
    return {
        "room_id": room_id,
        "peer_id": peer_id,
        "sfu_url": joined.sfu_url,
        "sfu_token": joined.sfu_join_token,
        "sfu_token_expires_at": joined.sfu_token_expires_at.seconds,
        "ice_servers": [
            {"urls": list(s.urls), "username": s.username, "credential": s.credential}
            for s in joined.ice_servers
        ],
        "resume_token": joined.resume_token,
    }


class CallsHandler:
    """Answers the browser's call client. Mount it so that the client's
    ``endpoint`` leads here; only the end of the path is looked at.

    ``webrtc`` is ``project.webrtc``: a service account or whoever may join on a
    person's behalf. ``authorize(request, room_id)`` says who asks and returns a
    :class:`CallPerson`, or raises a :class:`CallRefusal`; it is asked on every
    join and on every return. ``on_error`` is told about failures that are not
    refusals.
    """

    def __init__(
        self,
        *,
        webrtc: Any,
        authorize: Callable[[CallRequest, str], CallPerson],
        on_error: Callable[[BaseException], None] | None = None,
    ):
        self._webrtc = webrtc
        self._authorize = authorize
        self._on_error = on_error or (lambda error: _log.error("udb calls: %s", error))

    def handle(
        self,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        *,
        method: str = "POST",
        scope: Mapping[str, Any] | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        """``(status, headers, body)`` for one request."""
        request = CallRequest(path, {k.lower(): v for k, v in headers.items()}, scope or {})
        status = 200
        try:
            answer = self._answer(request, method, body)
        except CallRefusal as refusal:
            status = refusal.status
            answer = {"error": {"code": refusal.code, "message": refusal.message}}
        except Exception as error:  # noqa: BLE001 - every failure needs an answer
            refusal = CallRefusal(_code_of(error))
            if refusal.code in ("INTERNAL", "UNAVAILABLE"):
                self._on_error(error)
            status = refusal.status
            answer = {"error": {"code": refusal.code, "message": refusal.message}}
        return (
            status,
            {"content-type": "application/json", "cache-control": "no-store"},
            json.dumps(answer).encode(),
        )

    def _answer(self, request: CallRequest, method: str, raw: bytes) -> dict[str, Any]:
        if method != "POST":
            raise CallRefusal("INVALID", "use POST", 405)
        # A form or an image on another site cannot send this content type, so a
        # signed-in person cannot be made to join by visiting one.
        content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if content_type != "application/json":
            raise CallRefusal("INVALID", "send application/json", 415)
        if len(raw) > _MAX_BODY:
            raise CallRefusal("INVALID", "the request is too large", 413)
        try:
            body = json.loads(raw)
        except ValueError:
            raise CallRefusal("INVALID") from None
        if not isinstance(body, dict):
            raise CallRefusal("INVALID")

        def text(name: str) -> str:
            value = body.get(name)
            return value.strip() if isinstance(value, str) else ""

        def required(name: str) -> str:
            value = text(name)
            if not value:
                raise CallRefusal("INVALID", f"{name} is required")
            return value

        user_agent = request.headers.get("user-agent", "")[:255]
        steps = [step for step in request.path.split("/") if step]
        step = steps[-1] if steps else ""
        guest = len(steps) > 1 and steps[-2] == "guest"
        if step == "leave":
            self._webrtc.peer.leave_session(required("resume_token"))
            return {}
        if step not in ("join", "resume"):
            raise CallRefusal("NOT_FOUND")
        if guest:
            joined = self._webrtc.room.join_room_as_guest(
                required("guest_token"),
                display_name=required("display_name") if step == "join" else "",
                resume_token=required("resume_token") if step == "resume" else "",
                user_agent=user_agent,
            )
            return _grant(joined, joined.room_id, joined.peer_id)

        room_id = required("room_id")
        person = self._authorize(request, room_id)
        webrtc = person.webrtc or self._webrtc
        if step == "join":
            joined = webrtc.peer.join_session(
                room_id,
                display_name=person.display_name or text("display_name"),
                peer_metadata=person.metadata,
                user_agent=user_agent,
            )
        else:
            joined = webrtc.peer.resume_session(required("resume_token"))
            # The person was checked for the room they named, not for another one.
            if joined.peer.room_id != room_id:
                raise CallRefusal("RESUME_TOKEN_INVALID")
        return _grant(joined, joined.peer.room_id, joined.peer.peer_id)

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """The ASGI app."""
        if scope["type"] != "http":
            return
        body = b""
        more = True
        while more:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            if len(body) <= _MAX_BODY:
                body += message.get("body", b"")
            more = message.get("more_body", False)
        headers = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope["headers"]}
        # The client is synchronous: keep it off the event loop.
        status, answer_headers, answer = await asyncio.to_thread(
            self.handle, scope["path"], headers, body, method=scope["method"], scope=scope
        )
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [(k.encode(), v.encode()) for k, v in answer_headers.items()],
            }
        )
        await send({"type": "http.response.body", "body": answer})
