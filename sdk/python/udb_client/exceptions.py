from __future__ import annotations

import grpc


class UdbError(Exception):
    """Base exception for the UDB Python SDK."""


class UdbConfigurationError(UdbError):
    """Raised when client configuration is invalid."""


class UdbRpcError(UdbError):
    """Raised when the broker returns a non-OK gRPC status.

    ``error_detail`` is the broker's decoded ``ErrorDetail`` when it sent one, which
    arrives as the :class:`~udb_client.generated_client.UdbDetailedRpcError` subclass.
    Read it through :func:`udb_client.error_code.inspect`.
    """

    error_detail: object | None = None

    def __init__(self, rpc_name: str, error: grpc.RpcError):
        self.rpc_name = rpc_name
        self.raw = error
        self.code = error.code()
        self.details = error.details() or ""
        super().__init__(
            f"UDB {rpc_name} failed: gRPC status={self.code.name} details={self.details}"
        )


class UdbNotFound(UdbError):
    """Raised when the addressed row does not exist or the caller cannot see it."""


class UdbFieldsOmitted(UdbError):
    """Raised under ``strict_omitted_fields`` when a read that named no ``fields`` left
    protected columns out. Name them in ``fields``, or pass ``include_pii=True``."""

    def __init__(self, message_type: str, omitted: list[str]):
        super().__init__(
            f"udb: a read of {message_type} left out protected columns {', '.join(omitted)}; "
            "name them in fields or pass include_pii=True"
        )
        self.omitted = omitted


class UdbRowEventsUnsupported(UdbError):
    """Raised when the broker is older than 0.6.26 and ignored ``row_events``. The batch
    IS committed (``response``), with one summary event instead of one event per row, so
    consumers of the topic did not receive the rows."""

    def __init__(self, response: object):
        super().__init__(
            "udb: the broker does not support row_events (needs UDB 0.6.26): the batch is "
            "committed, but consumers received one batch event without the rows"
        )
        self.response = response


class UdbConflict(UdbError):
    """Raised when a conditional write lost: the row changed since it was read.

    Read it again and retry, which ``Table.update_with_retry`` does.
    """


class UdbPolicyBundleError(UdbError):
    """Raised when a signed policy bundle fails verification.

    Carries the offending :class:`SignedPolicyBundle` (typed as ``object`` to
    avoid importing the generated authz module into this leaf module) so callers
    can inspect ``key_id`` / ``algorithm`` / ``issued_at_unix`` when triaging a
    signature mismatch or an unsupported algorithm.
    """

    def __init__(self, message: str, *, bundle: object | None = None):
        self.bundle = bundle
        super().__init__(f"udb: policy bundle verification failed: {message}")


class UdbAuthzDenied(UdbError):
    """Raised by :meth:`UdbAuthClient.require` when authorization is denied.

    Carries the full server :class:`Decision` so callers can inspect the
    ``deny_reason``, ``required_scopes``, ``matched_policy_ids`` and
    ``decision_id`` without re-issuing the check.
    """

    def __init__(self, resource: str, action: str, decision: object | None = None):
        self.resource = resource
        self.action = action
        # ``decision`` is an authz ``Decision`` proto; typed as ``object`` to
        # avoid importing the generated module into this leaf module.
        self.decision = decision
        reason = getattr(decision, "deny_reason", "") or "access denied"
        super().__init__(f"udb: authz denied for {action} on {resource}: {reason}")
