"""Consumer groups.

:func:`consume_group` is :func:`~udb_client.consume` for several instances of one
service: each event goes to one of them. The broker leases events to a member, keeps
every partition key with one member at a time, and delivers an event again when its
lease ends without an acknowledgement.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from inspect import isawaitable
import os
import re
import secrets
import socket
import threading
import time
from typing import Any, Callable

import grpc

from udb.entity.v1 import types_pb2

from .consume import (
    _MAX_ATTEMPTS,
    _MAX_BACKOFF_S,
    _SETTLEMENT_TIMEOUT_S,
    ConsumedEvent,
    _accept_token,
    _attempt_error,
    _delivery,
    _failure_reason,
    _is_fatal,
    _metadata,
    _Progress,
    _report,
    _unwrap,
    _wait_or_stop,
)
from .error_code import map_rpc_error
from .exceptions import UdbError

_MAX_CLAIM = 1000
# The longest the broker holds a claim open for an event.
_CLAIM_WAIT_S = 5
# The time a claim may take beyond its wait.
_CLAIM_GRACE_S = 15


@dataclass
class ConsumeGroupOptions:
    """Tune a group member. The defaults are sensible."""

    #: Names this instance for operators (1-120 characters of ``[A-Za-z0-9_.:-]``). The
    #: default is the host name, process id and a random suffix.
    member: str = ""
    #: The most events one claim takes (default 100, at most 1000). They are handled one
    #: after another, so a smaller claim leaves more for the other members.
    max_events: int = 100
    #: How long, in whole seconds, the broker waits for a member that stopped before it
    #: delivers its events again (default 30, 1 to 3600). Renewed while a handler runs.
    lease_seconds: int = 30
    #: How often an event is delivered before the broker dead-letters it (default 5, 2 to
    #: 1000). A failing handler and a member that disappeared both count.
    max_delivery_attempts: int = 5
    #: The first delay in seconds after a failed call, doubled up to 30.
    backoff: float = 0.5
    #: Bound on each settlement in seconds, the one at shutdown included (at most 30).
    ack_timeout: float = _SETTLEMENT_TIMEOUT_S
    #: Makes a group that does not exist yet replay the retained journal. By default it
    #: starts at the journal head, or at the position of a ``consume`` consumer with the
    #: same name, pattern and credential.
    from_earliest: bool = False
    #: Observes handler failures, failed calls, ended leases and events the broker
    #: dead-lettered. :func:`consume_group` may call it from another thread.
    on_error: Callable[[Exception], None] | None = None
    #: Returns the bearer to use, asked before every claim. Without it the client's own
    #: credential is used. ``consume_group_async`` also accepts an async function.
    token: Callable[[], Any] | None = None
    #: Handles a BulkUpsert batch summary; see ``ConsumeOptions.on_batch``.
    on_batch: Callable[[ConsumedEvent], Any] | None = None

    def normalized(self) -> "ConsumeGroupOptions":
        def whole(value: float, default: int, low: int, high: int) -> int:
            return min(max(int(value if value > 0 else default), low), high)

        return replace(
            self,
            member=self.member.strip() or _default_member(),
            max_events=whole(self.max_events, 100, 1, _MAX_CLAIM),
            lease_seconds=whole(self.lease_seconds, 30, 1, 3600),
            max_delivery_attempts=whole(self.max_delivery_attempts, 5, 2, _MAX_ATTEMPTS),
            backoff=min(self.backoff if self.backoff > 0 else 0.5, _MAX_BACKOFF_S),
            ack_timeout=min(self.ack_timeout if self.ack_timeout > 0 else _SETTLEMENT_TIMEOUT_S, _MAX_BACKOFF_S),
        )


def _default_member() -> str:
    host = re.sub(r"[^A-Za-z0-9.-]", "-", socket.gethostname())[:80]
    return f"{host}:{os.getpid()}:{secrets.token_hex(4)}"


def _claim_request(group: str, pattern: str, options: ConsumeGroupOptions) -> types_pb2.ClaimCdcEventsRequest:
    return types_pb2.ClaimCdcEventsRequest(
        group_name=group,
        member_name=options.member,
        topic_pattern=pattern,
        start=(
            types_pb2.CDC_CONSUMER_START_EARLIEST
            if options.from_earliest
            else types_pb2.CDC_CONSUMER_START_LATEST
        ),
        max_events=options.max_events,
        lease_seconds=options.lease_seconds,
        max_delivery_attempts=options.max_delivery_attempts,
        wait_ms=_CLAIM_WAIT_S * 1000,
    )


def _report_counts(group: str, options: ConsumeGroupOptions, counts: tuple[tuple[int, str], ...]) -> None:
    for count, what in counts:
        if count:
            _report(options, UdbError(f"udb: consumer group {group}: {count} {what}"))


def _report_claim(group: str, options: ConsumeGroupOptions, claim: Any) -> None:
    _report_counts(group, options, (
        (claim.dead_lettered_events, "event(s) dead-lettered after their last lease ended"),
        (claim.pruned_events, "unacknowledged event(s) were removed by journal retention"),
    ))


class _Batch:
    """What a member knows about one claim. It makes no calls, so the sync and async
    members share it."""

    def __init__(self, group: str, pattern: str, claim: Any, options: ConsumeGroupOptions):
        self.group = group
        self.pattern = pattern
        self.lease_id = claim.lease_id
        self.events = claim.events
        self.options = options
        self.acked: list[int] = []
        self.returned: set[int] = set()
        # Later than the broker's end by the reply's travel time; the first renewal
        # corrects it, and the broker decides every settlement.
        self.until = time.monotonic() + options.lease_seconds

    def ended(self) -> bool:
        """The lease ran out without a renewal the broker confirmed."""
        return time.monotonic() >= self.until

    def request(self, **settlement: Any) -> types_pb2.SettleCdcEventsRequest:
        """A settlement with every unsent acknowledgement."""
        return types_pb2.SettleCdcEventsRequest(
            group_name=self.group,
            topic_pattern=self.pattern,
            lease_id=self.lease_id,
            acked_positions=self.acked,
            **settlement,
        )

    def settled(self, request: Any, reply: Any) -> None:
        del self.acked[: len(request.acked_positions)]
        _report_counts(self.group, self.options, (
            (
                len(reply.rejected_positions),
                "event(s) were settled after their lease ended or twice; they may be delivered again",
            ),
            (reply.dead_lettered_events, "event(s) dead-lettered after their last delivery failed"),
            (
                reply.pruned_events,
                "failed event(s) were removed by journal retention before they could be dead-lettered",
            ),
        ))

    def renewed(self, sent: float, reply: Any) -> None:
        self.until = sent + self.options.lease_seconds if reply.lease_held else 0.0

    def failure(self, item: Any, error: Exception) -> dict[str, Any]:
        """Return the event's slot to the broker now, so its retry delay starts and
        another member can take the slot's other keys."""
        _report(
            self.options,
            UdbError(f"event {item.event.event_id} delivery {item.delivery_attempt}: {error}"),
        )
        self.returned.add(item.slot)
        return {
            "failures": [
                types_pb2.CdcEventFailure(
                    journal_position=item.event.journal_position, reason=_failure_reason(error)
                )
            ]
        }

    def retry_settlement(self, error: Exception, delay: float, stopped: bool) -> bool:
        """Retry a settlement while the lease lasts: after that the broker delivers the
        events again anyway. A stopping member tries once."""
        if _is_fatal(error) or stopped or self.until - time.monotonic() <= delay:
            return False
        _report(self.options, error)
        return True

    def renew_failed(self, error: Exception) -> None:
        _report(self.options, UdbError(f"udb: consumer group {self.group} renew: {_unwrap(error)}"))


class _Member:
    """State one member keeps between claims."""

    def __init__(self, group: str, options: ConsumeGroupOptions):
        self.group = group
        self.options = options
        self.progress = _Progress()
        self.delay = options.backoff

    def retry_delay(self, error: BaseException, claimed: bool) -> float:
        if claimed:
            self.delay = self.options.backoff
        _report(self.options, UdbError(f"udb: consumer group {self.group} retrying: {error}"))
        delay = self.delay
        self.delay = min(delay * 2, _MAX_BACKOFF_S)
        return delay

    def token_error(self, error: Exception) -> UdbError:
        return UdbError(f"udb: consumer group {self.group} token: {error}")


def _handle_batch(
    client: Any,
    batch: _Batch,
    member: _Member,
    handle: Callable[[ConsumedEvent], Any],
    message_type: Any,
    stop: threading.Event,
) -> None:
    options = batch.options
    # Keeps the renewal and the settlements of the handler loop from overlapping.
    lock = threading.Lock()
    finished = threading.Event()

    def settle(**settlement: Any) -> Any:
        request = batch.request(**settlement)
        try:
            reply = client.stub.SettleCdcEvents(
                client._with_context(request, None),
                metadata=_metadata(client, member.progress),
                timeout=options.ack_timeout,
            )
        except grpc.RpcError as error:
            raise _attempt_error(map_rpc_error("SettleCdcEvents", error)) from error
        batch.settled(request, reply)
        return reply

    def settle_until_end(**settlement: Any) -> None:
        delay = options.backoff
        while True:
            try:
                with lock:
                    settle(**settlement)
                return
            except Exception as error:
                if not batch.retry_settlement(error, delay, stop.is_set()):
                    raise
            stop.wait(delay)
            delay = min(delay * 2, _MAX_BACKOFF_S)

    def renew() -> None:
        while not finished.wait(options.lease_seconds / 3):
            with lock:
                sent = time.monotonic()
                try:
                    batch.renewed(sent, settle(renew_lease_seconds=options.lease_seconds))
                except Exception as error:
                    batch.renew_failed(error)

    heartbeat = threading.Thread(target=renew, name=f"udb-group-{batch.group}", daemon=True)
    heartbeat.start()
    try:
        try:
            for item in batch.events:
                if item.slot in batch.returned:
                    continue
                if stop.is_set() or batch.ended():
                    break
                # A redelivery after a lost acknowledgement is acknowledged without
                # running the handler again.
                if item.event.event_id not in member.progress.handled:
                    event, deliver = _delivery(batch.group, item.event, message_type, handle, options)
                    try:
                        deliver(event)
                    except Exception as error:
                        settle_until_end(**batch.failure(item, error))
                        continue
                    member.progress.add(event.id)
                with lock:
                    batch.acked.append(item.event.journal_position)
        finally:
            finished.set()
            heartbeat.join()
    except Exception:
        try:
            settle_until_end(release=True)
        except Exception as error:
            _report(options, UdbError(f"udb: consumer group {batch.group} release: {_unwrap(error)}"))
        raise
    # Acknowledges what is handled and gives everything else back.
    settle_until_end(release=True)


def consume_group(
    db: Any,
    group: str,
    topic_pattern: str,
    handle: Callable[[ConsumedEvent], Any],
    *,
    message_type: Any = None,
    options: ConsumeGroupOptions | None = None,
    stop: threading.Event | None = None,
) -> None:
    """Deliver events on ``topic_pattern`` to ``handle``, sharing them with every other
    member of ``group``, until ``stop`` is set. ``db`` is a ``UdbProject`` or
    ``UdbClient``; ``message_type`` decodes payloads as in :func:`~udb_client.consume`.

    Delivery is at-least-once: ``handle`` must be idempotent. Events with the same
    partition key reach one member at a time, in order. An event whose handler fails is
    delivered again after a delay the broker keeps (1s, doubled up to 1 minute), to any
    member, and later events of its slot wait for it; after ``max_delivery_attempts`` it
    goes to the broker's dead-letter queue. A running handler is not interrupted when its
    lease is lost; no further event of that claim is started. An envelope newer than this
    SDK understands stops the member.

    Returns once ``stop`` is set, after the running handler or the open claim (up to 5
    seconds) ended, with handled events acknowledged and the rest given back. Raises on a
    refusal trying again cannot fix, or when that last settlement fails.
    """
    client = getattr(db, "data", db)
    options = (options or ConsumeGroupOptions()).normalized()
    stop = stop or threading.Event()
    member = _Member(group, options)
    while not stop.is_set():
        claimed = False
        try:
            if options.token is not None:
                try:
                    token = options.token()
                except Exception as error:
                    raise member.token_error(error) from error
                _accept_token(f"group {group}", token, member.progress)
            try:
                claim = client.stub.ClaimCdcEvents(
                    client._with_context(_claim_request(group, topic_pattern, options), None),
                    metadata=_metadata(client, member.progress),
                    timeout=_CLAIM_WAIT_S + _CLAIM_GRACE_S,
                )
            except grpc.RpcError as error:
                raise _attempt_error(map_rpc_error("ClaimCdcEvents", error)) from error
            claimed = True
            _report_claim(group, options, claim)
            if claim.events:
                batch = _Batch(group, topic_pattern, claim, options)
                _handle_batch(client, batch, member, handle, message_type, stop)
            member.delay = options.backoff
        except Exception as error:
            if _is_fatal(error) or (claimed and stop.is_set()):
                raise _unwrap(error) from None
            if stop.wait(member.retry_delay(error, claimed)):
                return


async def _handle_batch_async(
    client: Any,
    batch: _Batch,
    member: _Member,
    handle: Callable[[ConsumedEvent], Any],
    message_type: Any,
    stop: asyncio.Event,
) -> None:
    options = batch.options
    lock = asyncio.Lock()
    finished = asyncio.Event()

    async def settle(**settlement: Any) -> Any:
        request = batch.request(**settlement)
        try:
            reply = await client.stub.SettleCdcEvents(
                client._with_context(request, None),
                metadata=_metadata(client, member.progress),
                timeout=options.ack_timeout,
            )
        except grpc.RpcError as error:
            raise _attempt_error(map_rpc_error("SettleCdcEvents", error)) from error
        batch.settled(request, reply)
        return reply

    async def settle_until_end(**settlement: Any) -> None:
        delay = options.backoff
        while True:
            try:
                async with lock:
                    await settle(**settlement)
                return
            except Exception as error:
                if not batch.retry_settlement(error, delay, stop.is_set()):
                    raise
            await _wait_or_stop(stop, delay)
            delay = min(delay * 2, _MAX_BACKOFF_S)

    async def renew() -> None:
        while not await _wait_or_stop(finished, options.lease_seconds / 3):
            async with lock:
                sent = time.monotonic()
                try:
                    batch.renewed(sent, await settle(renew_lease_seconds=options.lease_seconds))
                except Exception as error:
                    batch.renew_failed(error)

    heartbeat = asyncio.ensure_future(renew())
    try:
        try:
            for item in batch.events:
                if item.slot in batch.returned:
                    continue
                if stop.is_set() or batch.ended():
                    break
                if item.event.event_id not in member.progress.handled:
                    event, deliver = _delivery(batch.group, item.event, message_type, handle, options)
                    try:
                        outcome = deliver(event)
                        if isawaitable(outcome):
                            await outcome
                    except Exception as error:
                        await settle_until_end(**batch.failure(item, error))
                        continue
                    member.progress.add(event.id)
                batch.acked.append(item.event.journal_position)
            finished.set()
            await heartbeat
        finally:
            heartbeat.cancel()
    except Exception:
        try:
            await settle_until_end(release=True)
        except Exception as error:
            _report(options, UdbError(f"udb: consumer group {batch.group} release: {_unwrap(error)}"))
        raise
    await settle_until_end(release=True)


async def consume_group_async(
    db: Any,
    group: str,
    topic_pattern: str,
    handle: Callable[[ConsumedEvent], Any],
    *,
    message_type: Any = None,
    options: ConsumeGroupOptions | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    """See :func:`consume_group`. ``db`` is a ``UdbAsyncProject`` or ``UdbAsyncClient``,
    and ``handle`` may be sync or async; a sync handler that blocks the loop also blocks
    the renewal of its lease. Cancelling the task stops the member too, but only ``stop``
    acknowledges handled events and gives the rest back; otherwise they wait for the lease
    to end."""
    client = getattr(db, "data", db)
    options = (options or ConsumeGroupOptions()).normalized()
    stop = stop or asyncio.Event()
    member = _Member(group, options)
    while not stop.is_set():
        claimed = False
        try:
            if options.token is not None:
                try:
                    token = options.token()
                    if isawaitable(token):
                        token = await token
                except Exception as error:
                    raise member.token_error(error) from error
                _accept_token(f"group {group}", token, member.progress)
            try:
                claim = await client.stub.ClaimCdcEvents(
                    client._with_context(_claim_request(group, topic_pattern, options), None),
                    metadata=_metadata(client, member.progress),
                    timeout=_CLAIM_WAIT_S + _CLAIM_GRACE_S,
                )
            except grpc.RpcError as error:
                raise _attempt_error(map_rpc_error("ClaimCdcEvents", error)) from error
            claimed = True
            _report_claim(group, options, claim)
            if claim.events:
                batch = _Batch(group, topic_pattern, claim, options)
                await _handle_batch_async(client, batch, member, handle, message_type, stop)
            member.delay = options.backoff
        except Exception as error:
            if _is_fatal(error) or (claimed and stop.is_set()):
                raise _unwrap(error) from None
            if await _wait_or_stop(stop, member.retry_delay(error, claimed)):
                return
