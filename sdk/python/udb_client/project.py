"""Unified UDB facade (Phase 7 SDK ergonomics).

:class:`UdbProject` ties the hand-written DataBroker client
(:class:`udb_client.client.UdbClient`), the auth ergonomics
(:class:`udb_client.auth.UdbAuthClient` + :class:`AuthzCache`), and the native
control-plane services (apikey / tenant / notification / analytics) behind one
shared :class:`Metadata` and one :class:`UdbConfig`.

Design notes
------------
* One config, many channels. The DataBroker, AuthN/AuthZ and the native
  control-plane services may live behind different listeners (the broker on
  ``target``; the auth + control plane on ``auth_target``). The facade opens at
  most two channels and shares them across the sub-clients.
* Every sub-client receives the SAME :class:`Metadata`, so tenant / identity /
  scope / purpose context is consistent across data, authz and control-plane
  calls. Rebinding via :meth:`UdbProject.bind_metadata` updates all of them.
* Raw clients stay reachable as escape hatches: ``.data``, ``.auth`` and the
  per-service stub accessors expose the underlying generated stubs.
* Sub-clients are only wired when their generated stubs exist in this checkout.
  The StorageService, AssetService and WebRTC (Room/Peer/Track/Turn/Signaling)
  stubs are now generated, so ``.storage`` exposes the StorageService file
  lifecycle (with the Wave-1 object/vector data-plane helpers kept reachable as
  escape hatches), ``.asset`` exposes the AssetService pipeline lifecycle, and
  ``.webrtc`` exposes the Room/Peer/Track/Turn sub-clients plus a thin
  ``Signal`` bidi-stream helper.

Async parity: :func:`create_udb_async` / :class:`UdbAsyncProject` mirror the
data-plane surface using :class:`udb_client.client.UdbAsyncClient`. The control
plane stubs are synchronous gRPC stubs, so the async facade exposes the data
helpers and shares config/metadata; auth + control-plane calls remain on the
sync clients (documented on the class).
"""

from __future__ import annotations

import logging
import re
import threading
import time
import urllib.request
import weakref
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Sequence

import grpc

from ._channel import merge_channel_options, ssl_credentials
from ._reconnect import (
    AUTHN_SERVICE_PREFIX,
    TENANT_EXCHANGE_METHOD,
    REJECTED_RENEW_INTERVAL_S,
    OwnedBearerInterceptor,
    WakeableStop,
)
from ._credentials import (
    RenewalFlight,
    UdbCredentialBindingError,
    UdbCredentialError,
    check_renewed_principal,
    credential_refusal,
    identity_from_principal,
    without_credentials,
)
from ._surface import _AsyncProjectSurface, _ProjectSurface
from .auth import AuthzCache, UdbAuthClient, as_resource
from .client import UdbAsyncClient, UdbClient
from .exceptions import UdbConfigurationError, UdbError, UdbRpcError
from .generated_client import RPC_OPERATION_KIND, invoke_unary
from .metadata import Metadata

_LOG = logging.getLogger("udb_client")

# API-key bearer renewal tuning (parity with the TypeScript SDK refresher). An
# API key exchanged via Authn.Authenticate yields a short-lived bearer with NO
# refresh token, so the project re-exchanges the retained key before expiry.
_API_KEY_REFRESH_SKEW_S = 60.0  # renew at least this long before expiry
_API_KEY_LIFETIME_FRACTION = 0.8  # ...or at 80% of the lifetime, if earlier
_API_KEY_MIN_DELAY_S = 1.0  # floor between attempts (never busy-loop)
_API_KEY_MAX_BACKOFF_S = 60.0  # cap of the exponential failure backoff
_API_KEY_IDLE_S = 300.0  # cadence when the bearer carries no expiry
# A canonical tenant id: a lowercase hyphenated UUID.
_CANONICAL_TENANT_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

# Native control-plane stubs + request messages. Imported defensively so a
# checkout missing a particular generated service simply omits that sub-client
# rather than breaking the whole facade import.
try:  # pragma: no cover - presence depends on codegen having run
    from udb.core.apikey.services.v1 import apikey_service_pb2_grpc as _apikey_grpc
    from udb.core.apikey.services.v1 import core_pb2 as _apikey

    _HAS_APIKEY = True
except ImportError:  # pragma: no cover
    _HAS_APIKEY = False

try:  # pragma: no cover
    from udb.core.tenant.services.v1 import tenant_service_pb2 as _tenant
    from udb.core.tenant.services.v1 import tenant_service_pb2_grpc as _tenant_grpc

    _HAS_TENANT = True
except ImportError:  # pragma: no cover
    _HAS_TENANT = False

try:  # pragma: no cover
    from udb.core.notification.entity.v1 import enums_pb2 as _notif_status
    from udb.core.notification.services.v1 import core_pb2 as _notif
    from udb.core.notification.services.v1 import notification_service_pb2_grpc as _notif_grpc

    _HAS_NOTIFICATION = True
except ImportError:  # pragma: no cover
    _HAS_NOTIFICATION = False

try:  # pragma: no cover
    from udb.core.analytics.services.v1 import analytics_service_pb2_grpc as _analytics_grpc

    _HAS_ANALYTICS = True
except ImportError:  # pragma: no cover
    _HAS_ANALYTICS = False

try:  # pragma: no cover
    from udb.core.storage.services.v1 import storage_service_pb2 as _storage
    from udb.core.storage.services.v1 import storage_service_pb2_grpc as _storage_grpc

    _HAS_STORAGE = True
except ImportError:  # pragma: no cover
    _HAS_STORAGE = False

try:  # pragma: no cover
    from udb.core.asset.entity.v1 import enums_pb2 as _asset_status
    from udb.core.asset.services.v1 import asset_service_pb2 as _asset
    from udb.core.asset.services.v1 import asset_service_pb2_grpc as _asset_grpc

    _HAS_ASSET = True
except ImportError:  # pragma: no cover
    _HAS_ASSET = False

try:  # pragma: no cover
    from udb.core.webrtc.services.v1 import webrtc_service_pb2 as _webrtc
    from udb.core.webrtc.services.v1 import webrtc_service_pb2_grpc as _webrtc_grpc

    _HAS_WEBRTC = True
except ImportError:  # pragma: no cover
    _HAS_WEBRTC = False


@dataclass
class UdbConfig:
    """Shared connection + request configuration for :class:`UdbProject`.

    ``target`` is the DataBroker listener. ``auth_target`` is the AuthN/AuthZ +
    native control-plane listener; it defaults to ``target`` when unset (single
    process deployments).
    """

    target: str
    auth_target: str = ""
    # WebRTC signalling/peer endpoint. Defaults to ``auth_target`` (the
    # native control-plane listener that also serves Room/Peer/Track/Turn).
    # When set and distinct, the ``.webrtc`` facade dials a dedicated channel.
    webrtc_target: str = ""

    # Request context (becomes the shared Metadata).
    tenant_id: str = ""
    project_id: str = "default"
    user_id: str = ""
    service_identity: str = "python.app"
    purpose: str = "python.request"
    correlation_id: str = ""
    scopes: Sequence[str] = field(default_factory=tuple)
    bearer_token: str = ""
    api_key: str = ""

    # Transport.
    tls: bool = False
    root_certificates: bytes | None = None
    # PEM client certificate chain + private key for a mutual-TLS endpoint (for
    # example nginx with ssl_verify_client on). Both or neither.
    client_certificate_chain: bytes | None = None
    client_private_key: bytes | None = field(default=None, repr=False)
    deadline: float | None = 30.0  # per-call timeout, seconds
    channel_options: Sequence[tuple[str, Any]] | None = None

    # HMAC secret for verifying signed policy bundles (M5.3). When set, the auth
    # client verifies every SignedPolicyBundle it fetches before returning it.
    policy_bundle_secret: str | bytes | None = None

    # The data plane's retry policy (generated_client.RetryPolicy); None uses its
    # defaults. Reads retry on transient codes; mutations only when replay-safe and
    # idempotency-keyed.
    retry: Any = None

    # A catalog version to pin. Blank sends no pin, and the broker skips the comparison.
    client_catalog_version: str = ""

    # Make every typed-table read that names no ``fields`` raise UdbFieldsOmitted
    # when the broker leaves protected columns out, instead of logging it once per
    # entity. The left-out fields decode as empty, which is not what the database holds.
    strict_omitted_fields: bool = False

    def metadata(self) -> Metadata:
        """Build the shared :class:`Metadata` from this config."""
        return Metadata(
            tenant_id=self.tenant_id,
            purpose=self.purpose,
            correlation_id=self.correlation_id,
            scopes=tuple(self.scopes),
            service_identity=self.service_identity,
            user_id=self.user_id,
            project_id=self.project_id,
            client_catalog_version=self.client_catalog_version,
            bearer_token=self.bearer_token,
            api_key="",
        )

    def effective_auth_target(self) -> str:
        return self.auth_target or self.target

    def effective_webrtc_target(self) -> str:
        return self.webrtc_target or self.effective_auth_target()


def _http_put(url: str, data: bytes, content_type: str) -> None:
    """Default PUT of ``data`` to a presigned ``url`` (stdlib urllib, no new dep)."""
    req = urllib.request.Request(  # noqa: S310 - presigned URL from the broker
        url, data=data, method="PUT", headers={"Content-Type": content_type}
    )
    with urllib.request.urlopen(req):  # noqa: S310
        pass


def _http_get(url: str) -> bytes:
    """Default GET of a presigned ``url`` returning the body bytes (stdlib urllib)."""
    with urllib.request.urlopen(url) as resp:  # noqa: S310 - presigned URL from broker
        return resp.read()


class _StorageFacade:
    """``project.storage`` — StorageService file lifecycle + data-plane helpers.

    Primary surface is the generated ``StorageService`` file lifecycle
    (register/finalize upload, download URL, get/update/delete/list files) when
    its stubs exist in this checkout. The Wave-1 DataBroker object + vector
    streaming helpers stay reachable on the same namespace as escape hatches
    (``put_object`` / ``get_object`` / ``generate_presigned_url`` /
    ``vector_*``) so existing callers keep working.

    ``tenant_id`` / ``project_id`` default from the shared :class:`Metadata`;
    the underlying stub is reachable as :attr:`stub` and per-call metadata is
    applied via the owning project's ``_ctl_metadata``.
    """

    def __init__(
        self,
        data: UdbClient | UdbAsyncClient,
        *,
        stub: Any = None,
        owner: "UdbProject | None" = None,
    ):
        self._data = data
        self.stub = stub
        self._owner = owner

    # ── data-plane escape hatches (Wave 1) ────────────────────────────────
    def put_object(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.put_object(*args, **kwargs)

    def get_object(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.get_object(*args, **kwargs)

    def generate_presigned_url(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.generate_presigned_url(*args, **kwargs)

    def vector_upsert(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.vector_upsert(*args, **kwargs)

    def vector_search(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.vector_search(*args, **kwargs)

    def vector_hybrid_search(self, *args: Any, **kwargs: Any) -> Any:
        return self._data.vector_hybrid_search(*args, **kwargs)

    # ── StorageService file lifecycle ─────────────────────────────────────
    _SERVICE_FULL = "udb.core.storage.services.v1.StorageService"

    def _call(self, rpc: str, request: Any, metadata: Metadata | None) -> Any:
        if self.stub is None or self._owner is None:
            raise UdbConfigurationError("StorageService stubs are not generated")
        return self._owner._invoke(self._SERVICE_FULL, rpc, self.stub, request, metadata)

    def _ids(self, metadata: Metadata | None) -> tuple[str, str]:
        meta = metadata or (self._owner._metadata if self._owner else None)
        if meta is None:
            return "", ""
        return meta.tenant_id, meta.project_id

    def register_upload(
        self,
        filename: str,
        *,
        content_type: str = "",
        file_type: str = "",
        reference_id: str = "",
        reference_type: str = "",
        is_public: bool | None = None,
        expires_in_minutes: int = 0,
        size_bytes: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.RegisterUpload`` — reserve a presigned PUT slot.

        ``is_public`` is a proto3 ``optional bool``: left ``None`` (the default)
        it stays UNSET on the wire (the broker keeps its own default); pass
        ``True``/``False`` to set it explicitly.
        """
        tenant_id, project_id = self._ids(metadata)
        kwargs: dict[str, Any] = dict(
            tenant_id=tenant_id,
            project_id=project_id,
            filename=filename,
            content_type=content_type,
            file_type=file_type,
            reference_id=reference_id,
            reference_type=reference_type,
            expires_in_minutes=expires_in_minutes,
            size_bytes=size_bytes,
        )
        if is_public is not None:
            kwargs["is_public"] = is_public
        request = _storage.RegisterUploadRequest(**kwargs)
        return self._call("RegisterUpload", request, metadata)

    def finalize_upload(
        self,
        file_id: str,
        *,
        content_type: str = "",
        file_type: str = "",
        reference_id: str = "",
        reference_type: str = "",
        is_public: bool | None = None,
        size_bytes: int = 0,
        checksum: str = "",
        etag: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.FinalizeUpload`` — mark a reserved upload complete.

        ``is_public`` is a proto3 ``optional bool`` — see :meth:`register_upload`.
        """
        tenant_id, _ = self._ids(metadata)
        kwargs: dict[str, Any] = dict(
            tenant_id=tenant_id,
            file_id=file_id,
            content_type=content_type,
            file_type=file_type,
            reference_id=reference_id,
            reference_type=reference_type,
            size_bytes=size_bytes,
        )
        if is_public is not None:
            kwargs["is_public"] = is_public
        if checksum:
            kwargs["checksum"] = checksum
        if etag:
            kwargs["etag"] = etag
        request = _storage.FinalizeUploadRequest(**kwargs)
        return self._call("FinalizeUpload", request, metadata)

    def upload_file(
        self,
        filename: str,
        data: bytes,
        opts: dict[str, Any] | None = None,
        *,
        metadata: Metadata | None = None,
        http_put: Callable[[str, bytes, str], None] | None = None,
    ) -> Any:
        """One-call upload: RegisterUpload → HTTP PUT bytes → FinalizeUpload.

        Canonical signature ``upload_file(filename, data, opts)`` (D13, parity
        with Go/TS/PHP). ``opts`` carries ``content_type``/``is_public``/
        ``file_type``/``reference_id``/``reference_type``/``expires_in_minutes``.
        Exactly three honest ops with NO proof Get/List. Raises
        :class:`UdbRpcError` when the broker returns no ``upload_url`` (degraded
        mode — surfaced from the typed ``RegisterUploadResponse.error``).
        """
        opts = dict(opts or {})
        content_type = str(opts.get("content_type", "") or "application/octet-stream")
        register = self.register_upload(
            filename,
            content_type=content_type,
            file_type=str(opts.get("file_type", "") or ""),
            reference_id=str(opts.get("reference_id", "") or ""),
            reference_type=str(opts.get("reference_type", "") or ""),
            is_public=opts.get("is_public"),
            expires_in_minutes=int(opts.get("expires_in_minutes", 0) or 0),
            size_bytes=len(data),
            metadata=metadata,
        )
        upload_url = getattr(register, "upload_url", "")
        if not upload_url:
            err = getattr(register, "error", None)
            msg = getattr(err, "message", "") or "RegisterUpload returned no upload_url (storage degraded)"
            raise UdbConfigurationError(f"upload_file: {msg}")
        put = http_put or _http_put
        put(upload_url, data, content_type)
        return self.finalize_upload(
            register.file_id,
            content_type=content_type,
            file_type=str(opts.get("file_type", "") or ""),
            reference_id=str(opts.get("reference_id", "") or ""),
            reference_type=str(opts.get("reference_type", "") or ""),
            is_public=opts.get("is_public"),
            size_bytes=len(data),
            metadata=metadata,
        )

    def get_download_url(
        self,
        file_id: str,
        *,
        expires_in_minutes: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.GetDownloadUrl`` — presigned GET for a stored file."""
        tenant_id, _ = self._ids(metadata)
        request = _storage.GetDownloadUrlRequest(
            tenant_id=tenant_id,
            file_id=file_id,
            expires_in_minutes=expires_in_minutes,
        )
        return self._call("GetDownloadUrl", request, metadata)

    def download_stream(
        self,
        file_id: str,
        *,
        chunk_size_bytes: int = 0,
        metadata: Metadata | None = None,
    ) -> bytes:
        """``StorageService.DownloadFile`` — stream object bytes THROUGH the broker.

        Server-streaming fallback for clients that cannot egress to the object
        store (no public download URL, corporate proxy, etc.). Issues EXACTLY one
        ``DownloadFile`` RPC and reassembles every :class:`DownloadFileChunk`'s
        ``data`` into the full file body. Prefer the presigned ``GetDownloadUrl``
        path (no bytes through the broker) when egress is available.
        """
        if self.stub is None or self._owner is None:
            raise UdbConfigurationError("StorageService stubs are not generated")
        tenant_id, _ = self._ids(metadata)
        request = _storage.DownloadFileRequest(
            tenant_id=tenant_id,
            file_id=file_id,
            chunk_size_bytes=chunk_size_bytes,
        )
        chunks: list[bytes] = []
        try:
            for chunk in self.stub.DownloadFile(
                request,
                metadata=self._owner._ctl_metadata(metadata),
                timeout=self._owner.config.deadline,
            ):
                chunks.append(chunk.data)
        except grpc.RpcError as exc:  # pragma: no cover - mapped for parity with _invoke
            raise UdbRpcError("DownloadFile", exc) from exc
        return b"".join(chunks)

    def download_file(
        self,
        file_id: str,
        *,
        expires_in_minutes: int = 0,
        fetch: bool = False,
        stream: bool = False,
        chunk_size_bytes: int = 0,
        http_get: Callable[[str], bytes] | None = None,
        metadata: Metadata | None = None,
    ) -> Any:
        """Resolve a download for ``file_id`` (canonical naming-contract name).

        PREFERS the presigned ``StorageService.GetDownloadUrl`` path (no bytes
        through the broker): emits EXACTLY one ``GetDownloadUrl`` RPC (no proof
        Get/List) and returns the ``GetDownloadUrlResponse`` (carrying the
        presigned ``download_url``) by default.

        When bytes are requested there are two fallbacks:

        * ``fetch=True`` — resolve the presigned URL, then HTTP GET it and return
          the raw bytes. The byte transfer is an HTTP GET against the presigned
          URL, NOT an extra gRPC round trip.
        * ``stream=True`` — bypass the presigned URL entirely and stream the
          object bytes THROUGH the broker via the server-streaming
          ``DownloadFile`` RPC (reassembled). For clients with no object-store
          egress. ``stream`` wins if both are set.
        """
        if stream:
            return self.download_stream(
                file_id, chunk_size_bytes=chunk_size_bytes, metadata=metadata
            )
        response = self.get_download_url(
            file_id, expires_in_minutes=expires_in_minutes, metadata=metadata
        )
        if not fetch:
            return response
        url = getattr(response, "download_url", "")
        if not url:
            err = getattr(response, "error", None)
            msg = (
                getattr(err, "message", "")
                or "GetDownloadUrl returned no download_url (storage degraded)"
            )
            raise UdbConfigurationError(f"download_file: {msg}")
        getter = http_get or _http_get
        return getter(url)

    def get_file(self, file_id: str, *, metadata: Metadata | None = None) -> Any:
        """``StorageService.GetFile`` — file metadata record."""
        tenant_id, _ = self._ids(metadata)
        request = _storage.GetFileRequest(tenant_id=tenant_id, file_id=file_id)
        return self._call("GetFile", request, metadata)

    def update_file(
        self,
        file_id: str,
        *,
        filename: str = "",
        content_type: str = "",
        file_type: str = "",
        reference_id: str = "",
        reference_type: str = "",
        is_public: bool | None = None,
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.UpdateFile`` — mutate file metadata.

        ``is_public`` is a proto3 ``optional bool`` — see :meth:`register_upload`.
        """
        tenant_id, _ = self._ids(metadata)
        kwargs: dict[str, Any] = dict(
            tenant_id=tenant_id,
            file_id=file_id,
            filename=filename,
            content_type=content_type,
            file_type=file_type,
            reference_id=reference_id,
            reference_type=reference_type,
        )
        if is_public is not None:
            kwargs["is_public"] = is_public
        request = _storage.UpdateFileRequest(**kwargs)
        return self._call("UpdateFile", request, metadata)

    def delete_file(self, file_id: str, *, metadata: Metadata | None = None) -> Any:
        """``StorageService.DeleteFile`` — delete file + backing object."""
        tenant_id, _ = self._ids(metadata)
        request = _storage.DeleteFileRequest(tenant_id=tenant_id, file_id=file_id)
        return self._call("DeleteFile", request, metadata)

    def delete_file_mode(
        self,
        file_id: str,
        mode: Any,
        *,
        reason: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.DeleteFile`` with an explicit mode.

        ``DELETE_MODE_SOFT`` keeps the metadata tombstoned and removes the bytes
        best-effort; ``DELETE_MODE_HARD`` records a durable object-GC intent.
        ``reason`` is recorded on a HARD delete.
        """
        tenant_id, _ = self._ids(metadata)
        request = _storage.DeleteFileRequest(
            tenant_id=tenant_id, file_id=file_id, mode=mode, reason=reason
        )
        return self._call("DeleteFile", request, metadata)

    def list_files(
        self,
        *,
        file_type: str = "",
        reference_id: str = "",
        reference_type: str = "",
        uploaded_by: str = "",
        page: int = 0,
        page_size: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``StorageService.ListFiles`` — paginated file listing."""
        tenant_id, _ = self._ids(metadata)
        request = _storage.ListFilesRequest(
            tenant_id=tenant_id,
            file_type=file_type,
            reference_id=reference_id,
            reference_type=reference_type,
            uploaded_by=uploaded_by,
            page=page,
            page_size=page_size,
        )
        return self._call("ListFiles", request, metadata)


class _AssetFacade:
    """``project.asset`` — AssetService pipeline + asset lifecycle.

    Wraps the generated ``AssetService`` stub. ``tenant_id`` / ``project_id``
    default from the shared :class:`Metadata`. The raw stub stays reachable as
    :attr:`stub`.
    """

    _SERVICE_FULL = "udb.core.asset.services.v1.AssetService"

    def __init__(self, stub: Any, owner: "UdbProject"):
        self.stub = stub
        self._owner = owner

    def _call(self, rpc: str, request: Any, metadata: Metadata | None) -> Any:
        if self.stub is None:
            raise UdbConfigurationError("AssetService stubs are not generated")
        return self._owner._invoke(self._SERVICE_FULL, rpc, self.stub, request, metadata)

    def create_pipeline_definition(
        self,
        name: str,
        *,
        description: str = "",
        media_type: str = "",
        steps: str = "",
        version: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``AssetService.CreatePipelineDefinition``.

        ``steps`` is the JSON-encoded pipeline step list (the proto ``steps``
        field is a string per the generated contract).
        """
        meta = metadata or self._owner._metadata
        request = _asset.CreatePipelineDefinitionRequest(
            tenant_id=meta.tenant_id,
            name=name,
            description=description,
            media_type=media_type,
            steps=steps,
            version=version,
        )
        return self._call("CreatePipelineDefinition", request, metadata)

    def get_pipeline_definition(
        self, definition_id: str, *, metadata: Metadata | None = None
    ) -> Any:
        """``AssetService.GetPipelineDefinition``."""
        meta = metadata or self._owner._metadata
        request = _asset.GetPipelineDefinitionRequest(
            tenant_id=meta.tenant_id, definition_id=definition_id
        )
        return self._call("GetPipelineDefinition", request, metadata)

    def register_asset(
        self,
        file_id: str,
        *,
        name: str = "",
        media_type: str = "",
        asset_metadata: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``AssetService.RegisterAsset`` — register a stored file as an asset.

        ``asset_metadata`` is the JSON-encoded asset metadata (the proto
        ``metadata`` field is a string per the generated contract); the kwarg is
        renamed to avoid colliding with the shared-:class:`Metadata` ``metadata``
        argument used for per-call request context.
        """
        meta = metadata or self._owner._metadata
        request = _asset.RegisterAssetRequest(
            tenant_id=meta.tenant_id,
            project_id=meta.project_id,
            file_id=file_id,
            name=name,
            media_type=media_type,
            metadata=asset_metadata,
        )
        return self._call("RegisterAsset", request, metadata)

    def start_pipeline(
        self,
        definition_id: str,
        asset_id: str,
        *,
        context: str = "",
        correlation_id: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``AssetService.StartPipeline`` — launch a pipeline over an asset."""
        meta = metadata or self._owner._metadata
        request = _asset.StartPipelineRequest(
            tenant_id=meta.tenant_id,
            definition_id=definition_id,
            asset_id=asset_id,
            context=context,
            correlation_id=correlation_id or meta.correlation_id,
        )
        return self._call("StartPipeline", request, metadata)

    def get_pipeline(self, instance_id: str, *, metadata: Metadata | None = None) -> Any:
        """``AssetService.GetPipeline`` — pipeline instance state."""
        meta = metadata or self._owner._metadata
        request = _asset.GetPipelineRequest(
            tenant_id=meta.tenant_id, instance_id=instance_id
        )
        return self._call("GetPipeline", request, metadata)

    def complete_step(
        self,
        step_id: str,
        *,
        status: str = "",
        result: str = "",
        error_message: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``AssetService.CompleteStep`` — report a pipeline step result."""
        meta = metadata or self._owner._metadata
        request = _asset.CompleteStepRequest(
            tenant_id=meta.tenant_id,
            step_id=step_id,
            status=status,
            result=result,
            error_message=error_message,
        )
        return self._call("CompleteStep", request, metadata)

    def list_assets(
        self,
        *,
        media_type: str = "",
        status: str = "",
        page: int = 0,
        page_size: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``AssetService.ListAssets`` — paginated asset listing."""
        meta = metadata or self._owner._metadata
        request = _asset.ListAssetsRequest(
            tenant_id=meta.tenant_id,
            media_type=media_type,
            status=status,
            page=page,
            page_size=page_size,
        )
        return self._call("ListAssets", request, metadata)

    def get_asset(self, asset_id: str, *, metadata: Metadata | None = None) -> Any:
        """``AssetService.GetAsset``."""
        meta = metadata or self._owner._metadata
        request = _asset.GetAssetRequest(tenant_id=meta.tenant_id, asset_id=asset_id)
        return self._call("GetAsset", request, metadata)

    # ── workflow helpers (§2A asset SDK) ──────────────────────────────────
    def define_pipeline(
        self,
        name: str,
        steps: str,
        *,
        description: str = "",
        media_type: str = "",
        version: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """Create a pipeline definition (alias of :meth:`create_pipeline_definition`).

        ``steps`` is the JSON-encoded typed step list per the generated contract.
        """
        return self.create_pipeline_definition(
            name,
            description=description,
            media_type=media_type,
            steps=steps,
            version=version,
            metadata=metadata,
        )

    def register_from_storage_file(
        self,
        file_id: str,
        *,
        name: str = "",
        media_type: str = "",
        asset_metadata: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """Register a stored file as an asset (alias of :meth:`register_asset`)."""
        return self.register_asset(
            file_id,
            name=name,
            media_type=media_type,
            asset_metadata=asset_metadata,
            metadata=metadata,
        )

    def start_and_wait(
        self,
        definition_id: str,
        asset_id: str,
        *,
        context: str = "",
        correlation_id: str = "",
        deadline_s: float = 60.0,
        poll_interval_s: float = 0.5,
        metadata: Metadata | None = None,
    ) -> tuple[Any, Any]:
        """StartPipeline (reading inline ``steps``) then poll instance to terminal.

        Issues exactly one ``StartPipeline`` and reads the inline ``resp.steps``
        (04.2.1) WITHOUT an immediate ``GetPipeline`` proof read. Then bounded,
        status-driven polling via ``GetPipeline`` until status is
        COMPLETED/FAILED or the deadline. Returns ``(start_response, last_get)``
        where ``last_get`` is ``None`` if it terminated synchronously.
        """
        start = self.start_pipeline(
            definition_id,
            asset_id,
            context=context,
            correlation_id=correlation_id,
            metadata=metadata,
        )
        # Inline steps are read from the StartPipeline response (no proof Get).
        _ = list(getattr(start, "steps", []))
        terminal = {
            _asset_status.PIPELINE_STATUS_COMPLETED,
            _asset_status.PIPELINE_STATUS_FAILED,
        }
        deadline = time.monotonic() + deadline_s
        last = None
        while True:
            last = self.get_pipeline(start.instance_id, metadata=metadata)
            if last.instance.status in terminal or time.monotonic() >= deadline:
                return start, last
            time.sleep(min(poll_interval_s, max(0.0, deadline - time.monotonic())))


class _WebRtcRoomFacade:
    """``project.webrtc.room`` — RoomService."""

    _SERVICE_FULL = "udb.core.webrtc.services.v1.RoomService"

    def __init__(self, stub: Any, owner: "UdbProject"):
        self.stub = stub
        self._owner = owner

    def _call(self, rpc: str, request: Any, metadata: Metadata | None) -> Any:
        if self.stub is None:
            raise UdbConfigurationError("RoomService stubs are not generated")
        return self._owner._invoke(self._SERVICE_FULL, rpc, self.stub, request, metadata)

    def create_room(
        self,
        name: str,
        *,
        max_participants: int = 0,
        config: str = "",
        created_by: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.CreateRoom``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.CreateRoomRequest(
            tenant_id=meta.tenant_id,
            name=name,
            max_participants=max_participants,
            config=config,
            created_by=created_by or meta.user_id,
        )
        return self._call("CreateRoom", request, metadata)

    def get_room(self, room_id: str, *, metadata: Metadata | None = None) -> Any:
        """``RoomService.GetRoom``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.GetRoomRequest(tenant_id=meta.tenant_id, room_id=room_id)
        return self._call("GetRoom", request, metadata)

    def update_room(
        self,
        room_id: str,
        *,
        name: str = "",
        state: str = "",
        config: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.UpdateRoom``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.UpdateRoomRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            name=name,
            state=state,
            config=config,
        )
        return self._call("UpdateRoom", request, metadata)

    def close_room(self, room_id: str, *, metadata: Metadata | None = None) -> Any:
        """``RoomService.CloseRoom``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.CloseRoomRequest(tenant_id=meta.tenant_id, room_id=room_id)
        return self._call("CloseRoom", request, metadata)

    def list_rooms(
        self,
        *,
        state: str = "",
        page: int = 0,
        page_size: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.ListRooms``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ListRoomsRequest(
            tenant_id=meta.tenant_id, state=state, page=page, page_size=page_size
        )
        return self._call("ListRooms", request, metadata)

    def create_guest_pass(
        self,
        room_id: str,
        *,
        label: str = "",
        ttl_seconds: int = 0,
        max_uses: int = 0,
        wait_for_member: bool = False,
        needs_admission: bool = False,
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.CreateGuestPass``: let people without an account into
        this room. ``guest_token`` is in this answer only."""
        meta = metadata or self._owner._metadata
        request = _webrtc.CreateGuestPassRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            label=label,
            ttl_seconds=ttl_seconds,
            max_uses=max_uses,
            wait_for_member=wait_for_member,
            needs_admission=needs_admission,
        )
        return self._call("CreateGuestPass", request, metadata)

    def list_guest_passes(
        self,
        room_id: str,
        *,
        page_size: int = 0,
        page_token: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.ListGuestPasses``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ListGuestPassesRequest(
            tenant_id=meta.tenant_id, room_id=room_id, page_size=page_size, page_token=page_token
        )
        return self._call("ListGuestPasses", request, metadata)

    def start_room_composite(
        self,
        room_id: str,
        *,
        options: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.StartRoomComposite``: record the whole call. ``options``
        is JSON such as ``{"layout":"speaker"}``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.StartRoomCompositeRequest(
            tenant_id=meta.tenant_id, room_id=room_id, options=options
        )
        return self._call("StartRoomComposite", request, metadata)

    def start_track_egress(
        self,
        room_id: str,
        track_id: str,
        *,
        options: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.StartTrackEgress``: record one track of a call."""
        meta = metadata or self._owner._metadata
        request = _webrtc.StartTrackEgressRequest(
            tenant_id=meta.tenant_id, room_id=room_id, track_id=track_id, options=options
        )
        return self._call("StartTrackEgress", request, metadata)

    def stop_egress(self, egress_id: str, *, metadata: Metadata | None = None) -> Any:
        """``RoomService.StopEgress``: stop a recording."""
        meta = metadata or self._owner._metadata
        request = _webrtc.StopEgressRequest(tenant_id=meta.tenant_id, egress_id=egress_id)
        return self._call("StopEgress", request, metadata)

    def list_egress(
        self,
        room_id: str = "",
        *,
        page_size: int = 0,
        page_token: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.ListEgress``: the recordings of a room, or of all rooms."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ListEgressRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            page_size=page_size,
            page_token=page_token,
        )
        return self._call("ListEgress", request, metadata)

    def revoke_guest_pass(
        self,
        guest_pass_id: str,
        *,
        keep_connected: bool = False,
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.RevokeGuestPass``: end a pass and, unless
        ``keep_connected``, put its guests out."""
        meta = metadata or self._owner._metadata
        request = _webrtc.RevokeGuestPassRequest(
            tenant_id=meta.tenant_id, guest_pass_id=guest_pass_id, keep_connected=keep_connected
        )
        return self._call("RevokeGuestPass", request, metadata)

    def join_room_as_guest(
        self,
        guest_token: str,
        *,
        display_name: str = "",
        resume_token: str = "",
        user_agent: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``RoomService.JoinRoomAsGuest``: the pass is the only credential."""
        request = _webrtc.JoinRoomAsGuestRequest(
            guest_token=guest_token,
            display_name=display_name,
            resume_token=resume_token,
            user_agent=user_agent,
        )
        return self._call("JoinRoomAsGuest", request, metadata)


def _peer_role(name: str) -> str:
    """``host`` as the name of its ``PeerRole``."""
    return f"PEER_ROLE_{(name or 'unspecified').upper().removeprefix('PEER_ROLE_')}"


class _WebRtcPeerFacade:
    """``project.webrtc.peer`` — PeerService."""

    _SERVICE_FULL = "udb.core.webrtc.services.v1.PeerService"

    def __init__(self, stub: Any, owner: "UdbProject"):
        self.stub = stub
        self._owner = owner

    def _call(self, rpc: str, request: Any, metadata: Metadata | None) -> Any:
        if self.stub is None:
            raise UdbConfigurationError("PeerService stubs are not generated")
        return self._owner._invoke(self._SERVICE_FULL, rpc, self.stub, request, metadata)

    def join_room(
        self,
        room_id: str,
        *,
        display_name: str = "",
        peer_metadata: str = "",
        user_agent: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``PeerService.JoinRoom``.

        ``peer_metadata`` is the JSON-encoded peer metadata (the proto
        ``metadata`` field is a string per the generated contract); renamed to
        avoid colliding with the per-call request-context ``metadata``.
        """
        meta = metadata or self._owner._metadata
        request = _webrtc.JoinRoomRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            display_name=display_name,
            metadata=peer_metadata,
            user_agent=user_agent,
        )
        return self._call("JoinRoom", request, metadata)

    def join_session(
        self,
        room_id: str,
        *,
        display_name: str = "",
        peer_metadata: str = "",
        user_agent: str = "",
        ttl_seconds: int = 0,
        role: str = "",
        person_id: str = "",
        take_over: bool = False,
        needs_admission: bool = False,
        metadata: Metadata | None = None,
    ) -> Any:
        """``PeerService.JoinSession``: join and get everything the call needs in
        one answer (peer, ICE servers, media-server address and token, resume
        token).

        ``role`` is ``host``, ``member``, ``viewer`` or ``listener``. With
        ``person_id`` the person is in the room on one device; ``take_over`` puts
        the other one out. With ``needs_admission`` the answer has ``waiting`` set
        and no media until a host lets the person in (:meth:`control_call`)."""
        meta = metadata or self._owner._metadata
        request = _webrtc.JoinSessionRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            display_name=display_name,
            metadata=peer_metadata,
            user_agent=user_agent,
            ttl_seconds=ttl_seconds,
            role=_peer_role(role),
            person_id=person_id,
            take_over=take_over,
            needs_admission=needs_admission,
        )
        return self._call("JoinSession", request, metadata)

    def control_call(
        self,
        room_id: str,
        action: str,
        *,
        peer_id: str = "",
        role: str = "",
        actor_resume_token: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``PeerService.ControlCall``: list a call, let people in or turn them
        away, change a role, mute, remove, or end it. ``action`` is a
        ``CallAction`` name such as ``CALL_ACTION_ADMIT``. With
        ``actor_resume_token`` the holder must be a host of the room; without it
        this client's own rights decide."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ControlCallRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            action=action,
            peer_id=peer_id,
            role=_peer_role(role),
            actor_resume_token=actor_resume_token,
        )
        return self._call("ControlCall", request, metadata)

    def resume_session(
        self, resume_token: str, *, ttl_seconds: int = 0, metadata: Metadata | None = None
    ) -> Any:
        """``PeerService.ResumeSession``: come back as the same peer."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ResumeSessionRequest(
            tenant_id=meta.tenant_id, resume_token=resume_token, ttl_seconds=ttl_seconds
        )
        return self._call("ResumeSession", request, metadata)

    def leave_session(self, resume_token: str, *, metadata: Metadata | None = None) -> Any:
        """``PeerService.LeaveSession``: end the peer the token belongs to."""
        request = _webrtc.LeaveSessionRequest(resume_token=resume_token)
        return self._call("LeaveSession", request, metadata)

    def leave_room(
        self,
        room_id: str,
        peer_id: str,
        *,
        metadata: Metadata | None = None,
    ) -> Any:
        """``PeerService.LeaveRoom``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.LeaveRoomRequest(
            tenant_id=meta.tenant_id, room_id=room_id, peer_id=peer_id
        )
        return self._call("LeaveRoom", request, metadata)

    def get_peer(self, peer_id: str, *, metadata: Metadata | None = None) -> Any:
        """``PeerService.GetPeer``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.GetPeerRequest(tenant_id=meta.tenant_id, peer_id=peer_id)
        return self._call("GetPeer", request, metadata)

    def list_peers(
        self,
        room_id: str,
        *,
        state: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``PeerService.ListPeers``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ListPeersRequest(
            tenant_id=meta.tenant_id, room_id=room_id, state=state
        )
        return self._call("ListPeers", request, metadata)


class _WebRtcTrackFacade:
    """``project.webrtc.track`` — TrackService."""

    _SERVICE_FULL = "udb.core.webrtc.services.v1.TrackService"

    def __init__(self, stub: Any, owner: "UdbProject"):
        self.stub = stub
        self._owner = owner

    def _call(self, rpc: str, request: Any, metadata: Metadata | None) -> Any:
        if self.stub is None:
            raise UdbConfigurationError("TrackService stubs are not generated")
        return self._owner._invoke(self._SERVICE_FULL, rpc, self.stub, request, metadata)

    def publish_track(
        self,
        room_id: str,
        peer_id: str,
        *,
        kind: str = "",
        label: str = "",
        settings: str = "",
        track_metadata: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``TrackService.PublishTrack``.

        ``kind`` / ``settings`` / ``track_metadata`` are strings per the
        generated contract (``settings`` / ``track_metadata`` are JSON);
        ``track_metadata`` is renamed to avoid colliding with the per-call
        request-context ``metadata``.
        """
        meta = metadata or self._owner._metadata
        request = _webrtc.PublishTrackRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            peer_id=peer_id,
            kind=kind,
            label=label,
            settings=settings,
            metadata=track_metadata,
        )
        return self._call("PublishTrack", request, metadata)

    def unpublish_track(self, track_id: str, *, metadata: Metadata | None = None) -> Any:
        """``TrackService.UnpublishTrack``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.UnpublishTrackRequest(
            tenant_id=meta.tenant_id, track_id=track_id
        )
        return self._call("UnpublishTrack", request, metadata)

    def mute_track(
        self,
        track_id: str,
        *,
        muted: bool = True,
        metadata: Metadata | None = None,
    ) -> Any:
        """``TrackService.MuteTrack``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.MuteTrackRequest(
            tenant_id=meta.tenant_id, track_id=track_id, muted=muted
        )
        return self._call("MuteTrack", request, metadata)

    def list_tracks(
        self,
        room_id: str,
        *,
        peer_id: str = "",
        kind: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """``TrackService.ListTracks``."""
        meta = metadata or self._owner._metadata
        request = _webrtc.ListTracksRequest(
            tenant_id=meta.tenant_id, room_id=room_id, peer_id=peer_id, kind=kind
        )
        return self._call("ListTracks", request, metadata)


class _WebRtcTurnFacade:
    """``project.webrtc.turn`` — TurnService."""

    def __init__(self, stub: Any, owner: "UdbProject"):
        self.stub = stub
        self._owner = owner

    def issue_credentials(
        self,
        room_id: str,
        peer_id: str,
        *,
        ttl_seconds: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """``TurnService.IssueCredentials`` — short-lived TURN credentials."""
        if self.stub is None:
            raise UdbConfigurationError("TurnService stubs are not generated")
        meta = metadata or self._owner._metadata
        request = _webrtc.IssueCredentialsRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            peer_id=peer_id,
            ttl_seconds=ttl_seconds,
        )
        return self._owner._invoke(
            "udb.core.webrtc.services.v1.TurnService",
            "IssueCredentials",
            self.stub,
            request,
            metadata,
        )


class _WebRtcFacade:
    """``project.webrtc`` — Room / Peer / Track / Turn sub-clients + signaling.

    Each sub-client (``.room`` / ``.peer`` / ``.track`` / ``.turn``) wraps the
    matching generated stub. ``project.webrtc.signal(...)`` opens the
    ``SignalingService.Signal`` bidi stream (see :meth:`signal`). Raw stubs are
    reachable via each sub-client's ``stub`` attribute and via
    :attr:`signaling_stub`.
    """

    def __init__(self, owner: "UdbProject"):
        self._owner = owner
        channel = owner._webrtc_channel if _HAS_WEBRTC else None
        self.room = _WebRtcRoomFacade(
            _webrtc_grpc.RoomServiceStub(channel) if _HAS_WEBRTC else None, owner
        )
        self.peer = _WebRtcPeerFacade(
            _webrtc_grpc.PeerServiceStub(channel) if _HAS_WEBRTC else None, owner
        )
        self.track = _WebRtcTrackFacade(
            _webrtc_grpc.TrackServiceStub(channel) if _HAS_WEBRTC else None, owner
        )
        self.turn = _WebRtcTurnFacade(
            _webrtc_grpc.TurnServiceStub(channel) if _HAS_WEBRTC else None, owner
        )
        self.signaling_stub = (
            _webrtc_grpc.SignalingServiceStub(channel) if _HAS_WEBRTC else None
        )

    def make_signal(
        self,
        *,
        room_id: str,
        peer_id: str,
        offer_sdp: str = "",
        answer_sdp: str = "",
        ice_candidate: str = "",
        ping: bool = False,
        metadata: Metadata | None = None,
    ) -> Any:
        """Build a ``SignalRequest`` with ``tenant_id`` filled from metadata.

        Helper for assembling the messages fed to :meth:`signal`.
        """
        meta = metadata or self._owner._metadata
        return _webrtc.SignalRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            peer_id=peer_id,
            offer_sdp=offer_sdp,
            answer_sdp=answer_sdp,
            ice_candidate=ice_candidate,
            ping=ping,
        )

    def signal(self, request_iterator: Any, *, metadata: Metadata | None = None) -> Any:
        """``SignalingService.Signal`` — bidirectional signaling stream.

        ``request_iterator`` is any iterable/generator yielding ``SignalRequest``
        messages (build them with :meth:`make_signal`). Returns the response
        iterator of ``SignalResponse`` messages. Shared :class:`Metadata` is
        applied as gRPC call metadata. This mirrors the streaming pattern used
        by :class:`UdbClient` (pass a request generator to the stub method and
        iterate the returned stream).
        """
        if self.signaling_stub is None:
            raise UdbConfigurationError("SignalingService stubs are not generated")
        return self.signaling_stub.Signal(
            request_iterator,
            metadata=self._owner._ctl_metadata(metadata),
            timeout=self._owner.config.deadline,
        )

    def join_session(
        self,
        room_id: str,
        *,
        display_name: str = "",
        peer_metadata: str = "",
        user_agent: str = "",
        ttl_seconds: int = 0,
        metadata: Metadata | None = None,
    ) -> "_WebRtcSession":
        """Atomic WebRTC join: ONE ``PeerService.JoinSession`` → session handle.

        Consumes the atomic broker ``JoinSession`` RPC (04.3.1.x) which returns
        ``{peer, existing_peers, ice_servers, expires_at}`` in a single call —
        no SDK-side JoinRoom+IssueCredentials fan-out. The returned
        :class:`_WebRtcSession` opens the bidi ``Signal`` stream on demand and
        exposes ``leave()`` (closes the stream + ``LeaveRoom``).
        """
        if self.peer.stub is None:
            raise UdbConfigurationError("PeerService stubs are not generated")
        meta = metadata or self._owner._metadata
        request = _webrtc.JoinSessionRequest(
            tenant_id=meta.tenant_id,
            room_id=room_id,
            display_name=display_name,
            metadata=peer_metadata,
            user_agent=user_agent,
            ttl_seconds=ttl_seconds,
        )
        response = self._owner._invoke(
            "udb.core.webrtc.services.v1.PeerService",
            "JoinSession",
            self.peer.stub,
            request,
            metadata,
        )
        return _WebRtcSession(self, room_id, response, metadata)


class _WebRtcSession:
    """A live WebRTC session returned by :meth:`_WebRtcFacade.join_session`.

    Wraps the atomic ``JoinSession`` result (``peer``/``existing_peers``/
    ``ice_servers``/``expires_at``). The signaling stream is opened lazily by
    :meth:`signal`; :meth:`leave` closes it and issues ``LeaveRoom``. Reconnect
    is denied after the first observed signaling response (guardrail) — the
    broker exposes no resume token yet.
    """

    def __init__(
        self,
        facade: "_WebRtcFacade",
        room_id: str,
        response: Any,
        metadata: Metadata | None,
    ):
        self._facade = facade
        self.room_id = room_id
        self.response = response
        self.peer = response.peer
        self.peer_id = response.peer.peer_id
        self.existing_peers = list(response.existing_peers)
        self.ice_servers = list(response.ice_servers)
        self.expires_at = response.expires_at
        self._metadata = metadata
        self._stream: Any = None
        self._left = False

    def signal(self, request_iterator: Any) -> Any:
        """Open (once) the bidi ``Signal`` stream for this session."""
        if self._stream is None:
            self._stream = self._facade.signal(request_iterator, metadata=self._metadata)
        return self._stream

    def leave(self) -> Any:
        """Close the signaling stream and issue ``PeerService.LeaveRoom``."""
        if self._left:
            return None
        self._left = True
        stream = self._stream
        if stream is not None:
            cancel = getattr(stream, "cancel", None)
            if callable(cancel):
                try:
                    cancel()
                except Exception:  # pragma: no cover - defensive
                    pass
            self._stream = None
        return self._facade.peer.leave_room(
            self.room_id, self.peer_id, metadata=self._metadata
        )


class _EventsSubscription:
    """A live CDC subscription returned by :meth:`_EventsFacade.subscribe`.

    Wraps the ``PublishCDC`` server-stream. :meth:`ready` resolves on the first
    server signal (initial metadata or the first envelope) WITHOUT a timer;
    iterating the subscription yields ``CDCEnvelope`` messages.
    """

    def __init__(self, stream: Any):
        self._stream = stream
        self._iter = iter(stream)
        self._peeked: Any = None
        self._has_peeked = False
        self._ready = False

    def ready(self) -> None:
        """Block until the first server signal (no sleep)."""
        if self._ready:
            return
        # Prefer the server's initial metadata as the readiness boundary; fall
        # back to peeking the first streamed envelope (server-driven, no timer).
        meta_fn = getattr(self._stream, "initial_metadata", None)
        if callable(meta_fn):
            try:
                meta_fn()
                self._ready = True
                return
            except Exception:  # pragma: no cover - defensive, fall through to peek
                pass
        if not self._has_peeked:
            try:
                self._peeked = next(self._iter)
                self._has_peeked = True
            except StopIteration:
                self._peeked = None
                self._has_peeked = True
        self._ready = True

    def __iter__(self) -> Any:
        # Progress markers (``progress_only``) say how far the stream has read
        # the journal; they are not events and never reach the caller.
        if self._has_peeked:
            if self._peeked is not None and not getattr(
                self._peeked, "progress_only", False
            ):
                yield self._peeked
            self._peeked = None
            self._has_peeked = False
        for item in self._iter:
            if getattr(item, "progress_only", False):
                continue
            yield item

    def cancel(self) -> None:
        cancel = getattr(self._stream, "cancel", None)
        if callable(cancel):
            try:
                cancel()
            except Exception:  # pragma: no cover - defensive
                pass


class _EventsFacade:
    """``project.events`` — CDC subscribe + publish-and-wait over ``DataBroker``.

    Thin facade over the generated ``PublishCDC`` (server-stream) and
    ``EnqueueOutboxEvent`` RPCs. ``subscribe(topic).ready()`` opens a
    tenant-scoped stream and resolves on the first server signal;
    ``publish_and_wait`` enqueues then reads the subscription until a match —
    never a sleep.
    """

    def __init__(self, data: UdbClient, owner: "UdbProject"):
        self._data = data
        self._owner = owner

    def subscribe(
        self, topic: str, *, since_event_id: str = "", metadata: Metadata | None = None
    ) -> _EventsSubscription:
        """Open a tenant-scoped ``PublishCDC`` stream for ``topic``."""
        from udb.entity.v1 import types_pb2 as _t

        meta = metadata or self._owner._metadata
        # A progress marker follows replay, so ``ready`` has a server signal
        # even on a quiet topic; iteration drops markers.
        request = _t.CDCSubscriptionRequest(
            context=meta.to_request_context(),
            topic_pattern=topic,
            since_event_id=since_event_id,
            progress_markers=True,
        )
        stream = self._data.stub.PublishCDC(
            request,
            metadata=self._owner._ctl_metadata(metadata),
            timeout=None,
        )
        return _EventsSubscription(stream)

    def publish_and_wait(
        self,
        topic: str,
        payload: Any,
        match: Any = None,
        *,
        partition_key: str = "",
        schema_uri: str = "",
        idempotency_key: str = "",
        subscription: _EventsSubscription | None = None,
        metadata: Metadata | None = None,
    ) -> Any:
        """Enqueue one event, then read the subscription until ``match`` matches.

        Issues exactly one ``EnqueueOutboxEvent``; awaits the matching
        ``CDCEnvelope`` on ``subscription`` (or a freshly opened one). ``match``
        is ``callable(envelope) -> bool``; the default matches the enqueued
        ``event_id``. No sleeps — purely stream-driven.
        """
        sub = subscription or self.subscribe(topic, metadata=metadata)
        enqueued = self._data.enqueue_outbox_event(
            topic=topic,
            partition_key=partition_key,
            payload=payload,
            schema_uri=schema_uri,
            idempotency_key=idempotency_key,
            metadata=metadata,
        )
        if match is None:
            target = enqueued.event_id

            def match(envelope: Any) -> bool:  # noqa: ANN001
                return getattr(envelope, "event_id", None) == target

        for envelope in sub:
            if match(envelope):
                return envelope
        return None


class _AuthzFacade:
    """``project.authz`` — the cached authz decision surface.

    Delegates to :class:`UdbAuthClient` (which routes ``can``/``require``/
    ``explain`` through a shared :class:`AuthzCache`). Provided as its own
    namespace so authz lives apart from authentication on the facade.
    """

    def __init__(self, auth: UdbAuthClient):
        self._auth = auth

    @property
    def cache(self) -> AuthzCache:
        return self._auth.cache

    def can(self, resource: Any, action: str, **kwargs: Any) -> Any:
        return self._auth.can(resource, action, **kwargs)

    def require(self, resource: Any, action: str, **kwargs: Any) -> Any:
        return self._auth.require(resource, action, **kwargs)

    def explain(self, resource: Any, action: str, **kwargs: Any) -> Any:
        return self._auth.explain(resource, action, **kwargs)

    def batch_can(self, checks: Sequence[tuple[str, str]], **kwargs: Any) -> Any:
        return self._auth.batch_can(checks, **kwargs)

    def native_access(self, resource: Any, action: str, **kwargs: Any) -> Any:
        return self._auth.native_access(as_resource(resource), action, **kwargs)

    def get_policy_bundle(self, **kwargs: Any) -> Any:
        return self._auth.get_policy_bundle(**kwargs)

    def allow_role(self, role: str, resource: Any, action: str, **kwargs: Any) -> Any:
        """Grant ``role`` ``action`` on ``resource`` (one ``CreatePolicyRule``)."""
        return self._auth.allow_role(role, resource, action, **kwargs)

    def bind_role(self, subject: str, role: str, **kwargs: Any) -> Any:
        """Bind ``subject`` to ``role`` (one ``AssignRole``)."""
        return self._auth.bind_role(subject, role, **kwargs)


def _make_channel(
    target: str,
    *,
    tls: bool,
    root_certificates: bytes | None,
    options: Sequence[tuple[str, Any]] | None,
    client_certificate_chain: bytes | None = None,
    client_private_key: bytes | None = None,
    owner: Any = None,
) -> grpc.Channel:
    opts = merge_channel_options(options)
    if tls:
        creds = ssl_credentials(root_certificates, client_private_key, client_certificate_chain)
        channel = grpc.secure_channel(target, creds, options=opts)
    else:
        channel = grpc.insecure_channel(target, options=opts)
    if owner is None:
        return channel
    # A unary call whose owned bearer the broker refused is renewed and repeated
    # once; see udb_client._reconnect.
    return grpc.intercept_channel(channel, OwnedBearerInterceptor(owner))


class UdbProject(_ProjectSurface):
    """One-stop synchronous facade over the UDB data plane + control plane.

    Sub-surfaces:

    * ``.data``      — raw :class:`UdbClient` (Select/Upsert/Delete/Batch/...).
    * ``.auth``      — :class:`UdbAuthClient` (authenticate_*/login/refresh).
    * ``.authz``     — cached can/require/batch_can/explain/native_access.
    * ``.storage``   — StorageService file lifecycle (register/finalize upload,
      download URL, get/update/delete/list) PLUS the Wave-1 object + vector
      data-plane helpers as escape hatches.
    * ``.asset``     — AssetService (pipeline definitions, asset registration,
      pipeline run/step lifecycle, listing).
    * ``.webrtc``    — Room / Peer / Track / Turn sub-clients + the
      SignalingService.Signal bidi stream helper.
    * ``.apikey``    — raw ApiKeyService stub (+ create/rotate/revoke helpers).
    * ``.tenant``    — raw TenantService stub (+ create/onboard helpers).
    * ``.notification`` — raw NotificationService stub (+ send helper).
    * ``.analytics`` — raw AnalyticsService stub.

    A sub-client/attribute is only present when its generated stubs exist; when
    a service's stubs are missing the wrapper raises
    :class:`UdbConfigurationError` on use.
    """

    def __init__(self, config: UdbConfig):
        if not config.target:
            raise UdbConfigurationError(
                "UdbConfig.target is required, e.g. '127.0.0.1:50051'"
            )
        self.config = config
        self._metadata = config.metadata()
        # Renewals ask for the configured scopes, not the ones last granted: the
        # broker refuses a scope the account no longer has, and grants no more than
        # asked. A changed grant leaves the former sets behind (see OwnedMetadata),
        # and async projects made from this one are told (see from_project).
        self._configured_scopes = tuple(config.scopes)
        self._former_scopes: set[tuple[str, ...]] = set()
        self._followers: weakref.WeakSet[Any] = weakref.WeakSet()
        # API-key bearer renewal state. The key is retained privately (never
        # logged, scrubbed from ``config``) so the short-lived bearer minted by
        # Authn.Authenticate can be re-exchanged before it expires.
        self._api_key_secret = ""
        self._api_key_warned = False
        self._api_key_issued_at = 0.0
        self._api_key_expires_at = 0.0
        self._api_key_failures = 0
        self._api_key_last_error: BaseException | None = None
        self._api_key_lock = threading.Lock()
        # Wakes the renewal loop early: when the broker refused the bearer, and on close.
        self._api_key_wake = threading.Event()
        self._api_key_stop = WakeableStop(self._api_key_wake)
        # The broker refused the current exchanged bearer before its expiry. Until a
        # re-exchange succeeds a failed one refuses calls locally, and the renewal
        # loop retries with backoff instead of one exchange per call.
        self._api_key_rejected = False
        # The last bearer renewed because the broker refused it, and when (monotonic).
        self._reject_lock = threading.Lock()
        self._last_rejected = ""
        self._last_rejected_at = 0.0
        self._api_key_thread: threading.Thread | None = None
        self._api_key_principal: Any = None
        self._api_key_pinned: Any = None
        self._api_key_flight: RenewalFlight | None = None
        # ``for_tenant``: one member-tenant token exchange (given the exchange
        # metadata, returns an AuthnResponse-shaped reply), used in place of the
        # API-key exchange; ``_exchange_label`` names it in errors.
        self._bearer_exchange: Callable[[Metadata], Any] | None = None
        self._exchange_label = "exchange API key"

        # Data plane (broker) channel.
        self._data_channel = _make_channel(
            config.target,
            tls=config.tls,
            root_certificates=config.root_certificates,
            client_certificate_chain=config.client_certificate_chain,
            client_private_key=config.client_private_key,
            options=config.channel_options,
            owner=self,
        )
        # Control plane (auth + native services) channel; reuse the data
        # channel when the targets coincide so we don't double-dial.
        auth_target = config.effective_auth_target()
        if auth_target == config.target:
            self._ctl_channel = self._data_channel
            self._owns_ctl_channel = False
        else:
            self._ctl_channel = _make_channel(
                auth_target,
                tls=config.tls,
                root_certificates=config.root_certificates,
                client_certificate_chain=config.client_certificate_chain,
                client_private_key=config.client_private_key,
                options=config.channel_options,
                owner=self,
            )
            self._owns_ctl_channel = True

        # WebRTC channel; reuse the control-plane channel unless a distinct
        # webrtc_target is configured.
        webrtc_target = config.effective_webrtc_target()
        if webrtc_target == auth_target:
            self._webrtc_channel = self._ctl_channel
            self._owns_webrtc_channel = False
        elif webrtc_target == config.target:
            self._webrtc_channel = self._data_channel
            self._owns_webrtc_channel = False
        else:
            self._webrtc_channel = _make_channel(
                webrtc_target,
                tls=config.tls,
                root_certificates=config.root_certificates,
                client_certificate_chain=config.client_certificate_chain,
                client_private_key=config.client_private_key,
                options=config.channel_options,
                owner=self,
            )
            self._owns_webrtc_channel = True

        self.data = UdbClient(
            config.target,
            self._metadata,
            timeout=config.deadline,
            channel=self._data_channel,
            retry=config.retry,
        )
        self.data.strict_omitted_fields = config.strict_omitted_fields
        self.auth = UdbAuthClient(
            auth_target,
            self._metadata,
            timeout=config.deadline,
            channel=self._ctl_channel,
            policy_bundle_secret=config.policy_bundle_secret,
        )
        self.authz = _AuthzFacade(self.auth)
        self.storage = _StorageFacade(
            self.data,
            stub=(
                _storage_grpc.StorageServiceStub(self._ctl_channel)
                if _HAS_STORAGE
                else None
            ),
            owner=self,
        )
        self.asset = _AssetFacade(
            _asset_grpc.AssetServiceStub(self._ctl_channel) if _HAS_ASSET else None,
            self,
        )
        self.webrtc = _WebRtcFacade(self)
        self.events = _EventsFacade(self.data, self)

        # Native control-plane stubs (only when generated).
        self.apikey = (
            _apikey_grpc.ApiKeyServiceStub(self._ctl_channel) if _HAS_APIKEY else None
        )
        self.tenant = (
            _tenant_grpc.TenantServiceStub(self._ctl_channel) if _HAS_TENANT else None
        )
        self.notification = (
            _notif_grpc.NotificationServiceStub(self._ctl_channel)
            if _HAS_NOTIFICATION
            else None
        )
        self.analytics = (
            _analytics_grpc.AnalyticsServiceStub(self._ctl_channel)
            if _HAS_ANALYTICS
            else None
        )

        if self.config.api_key and not self.config.bearer_token:
            try:
                self.authenticate_api_key_and_adopt(self.config.api_key)
            except BaseException:
                self.close()
                raise

    # ── lifecycle ─────────────────────────────────────────────────────────
    @property
    def metadata(self) -> Metadata:
        """The shared bound :class:`Metadata` — also the naming-contract fence
        accessor: ``project.metadata.after_write(receipt)`` (read-your-writes,
        mirrors TS's ``udb.metadata.afterWrite``) and
        ``project.metadata.read_fence_from_receipt(receipt)`` both operate on the
        bound tenant/identity/scope context."""
        return self._metadata

    def entity(self, message_type: str, *, key: Sequence[str] = ()) -> Any:
        """Bind an entity on the data plane; see :meth:`UdbClient.entity`."""
        return self.data.entity(message_type, key=key)

    def table(self, name: str, *, key: Sequence[str] = ()) -> Any:
        """Table-shaped alias of :meth:`entity`."""
        return self.data.table(name, key=key)

    def tx(
        self,
        fn: Any,
        *,
        metadata: Metadata | None = None,
        timeout: float | None = None,
        replay_key: str | None = None,
    ) -> None:
        """Commit everything ``fn(tx)`` collects atomically; see :meth:`UdbClient.tx`.
        ``replay_key`` makes a retry after a lost response commit once."""
        self.data.tx(fn, metadata=metadata, timeout=timeout, replay_key=replay_key)

    def select_many(
        self, requests: Sequence[Any], *, metadata: Metadata | None = None, timeout: float | None = None
    ) -> list[Any]:
        """Run several reads, across tables, in ONE broker call; results come back in
        the order of ``requests``. See :meth:`UdbClient.select_many`."""
        return self.data.select_many(requests, metadata=metadata, timeout=timeout)

    def bind_metadata(self, metadata: Metadata) -> None:
        """Rebind the shared metadata across every sub-client."""
        metadata = self._own_metadata(self._with_config_credentials(metadata))
        self._metadata = metadata
        self.data.bind_metadata(metadata)
        self.auth.bind_metadata(metadata)
        self._rebind_generated(metadata)

    def set_credentials(
        self, *, bearer_token: str = "", api_key: str = ""
    ) -> None:
        """Hot-swap the auth headers attached to future facade calls.

        Explicit credentials win over API-key renewal: any retained API key is
        dropped so the renewal thread cannot overwrite them.
        """
        self._api_key_secret = ""
        self._bearer_exchange = None
        self.config.bearer_token = bearer_token
        self.config.api_key = api_key
        self.bind_metadata(
            replace(self._metadata, bearer_token=bearer_token, api_key=api_key)
        )

    def authenticate_api_key_and_adopt(
        self,
        api_key: str | None = None,
        *,
        metadata: Metadata | None = None,
    ) -> Any:
        """Exchange a native API key for a short-lived bearer and adopt it.

        API keys are submitted to Authn.Authenticate, then the returned bearer +
        verified principal metadata are installed across all future calls. The
        broker mints that bearer WITHOUT a refresh token, so the key is retained
        privately and a background daemon thread re-exchanges it at ~80% of the
        bearer lifetime (single-flight, hot-swapped like a normal refresh). A call
        that finds the bearer due joins that same exchange. A renewal must verify as
        the identity adopted here; one that does not is refused and calls fail closed
        until a matching exchange succeeds.

        The key is never sent as a raw ``x-api-key`` header. If the broker
        returns no access token (no JWT signing key configured) the exchange
        raises :class:`UdbConfigurationError`. A failed re-exchange refuses the call
        that needed it (:class:`UdbCredentialError`) rather than send the old bearer;
        renewal keeps retrying with backoff and installs the new bearer on success.
        :meth:`close` stops the renewal thread.
        """
        key = api_key or self.config.api_key or self._api_key_secret
        if not key:
            raise UdbConfigurationError("api_key is required")
        flight = self._join_api_key_flight()
        try:
            authn = self._exchange_api_key(key, metadata, adopting=True)
        except BaseException as exc:
            flight.error = exc
            raise
        finally:
            self._finish_api_key_flight(flight)
        self._start_api_key_renewal()
        return authn

    def _join_api_key_flight(self) -> RenewalFlight:
        """Wait out a running renewal and start a new flight."""
        while True:
            with self._api_key_lock:
                running = self._api_key_flight
                if running is None:
                    self._api_key_flight = RenewalFlight()
                    return self._api_key_flight
            running.done.wait()

    def _finish_api_key_flight(self, flight: RenewalFlight) -> None:
        with self._api_key_lock:
            self._api_key_flight = None
        flight.done.set()

    def _exchange_api_key(self, key: str, metadata: Metadata | None, *, adopting: bool) -> Any:
        """One API-key to bearer exchange, inside a flight.

        ``adopting`` takes the identity from the verified principal and pins it. A
        renewal must verify as that same identity, and installs only the new bearer.
        """
        # Authenticate is a public bootstrap RPC: never present a (possibly
        # expired) bearer alongside the key in the body.
        exchange_meta = replace(without_credentials(metadata or self._metadata), scopes=self._configured_scopes)
        exchange = self._bearer_exchange
        if exchange is not None:
            authn = exchange(exchange_meta)
        else:
            authn = self.auth.authenticate_api_key(key, metadata=exchange_meta)
        token = getattr(authn, "access_token", "")
        if not token:
            # An API key is only ever exchanged for a bearer; there is no raw-key
            # fallback, so a broker that mints no token cannot serve this key.
            if adopting:
                self._api_key_secret = ""
                self._api_key_issued_at = 0.0
                self._api_key_expires_at = 0.0
            if exchange is not None:
                raise UdbConfigurationError(f"udb: {self._exchange_label}: the broker returned no token")
            raise UdbConfigurationError(
                "the broker returned no access token for the API key; configure a "
                "JWT signing key on the broker (API keys are exchanged for a bearer, "
                "never sent raw)"
            )
        expires_at = float(getattr(authn, "expires_at_unix", 0) or 0)
        now = time.time()
        if expires_at <= 0:
            raise UdbConfigurationError(
                f"udb: {self._exchange_label}: the broker returned no bearer expiry "
                "(is the key active and bound to a service account grant?)"
            )
        if not authn.HasField("principal"):
            raise UdbConfigurationError(f"udb: {self._exchange_label}: the broker returned no verified principal")
        if now >= expires_at:
            raise UdbConfigurationError(f"udb: {self._exchange_label}: returned bearer is expired")
        if self._api_key_stop.is_set():
            raise UdbCredentialError("udb: credential owner is closed", code=grpc.StatusCode.CANCELLED)
        principal = authn.principal
        if adopting:
            identity = identity_from_principal(self._metadata, principal, token)
            self._api_key_pinned = identity
        else:
            check_renewed_principal(principal, self._api_key_principal, self._api_key_pinned, self._metadata)
            self._adopt_scopes(principal.scopes)
            identity = replace(self._metadata, bearer_token=token, api_key="")
        self._api_key_secret = key
        self.config.api_key = ""
        self._api_key_issued_at = now
        self._api_key_expires_at = expires_at
        self._api_key_warned = False
        self._api_key_rejected = False
        self._api_key_principal = principal
        self.config.bearer_token = token
        self.bind_metadata(identity)
        return authn

    def _renew_api_key(self) -> None:
        """Re-exchange the retained key if it is due or the last attempt failed.

        Concurrent callers share one exchange and one outcome. A failure is recorded
        and raised. It does not refuse a later call by itself while the bearer is
        valid, but that call renews again rather than send the old bearer.
        """
        with self._api_key_lock:
            key = self._api_key_secret
            if not key and self._bearer_exchange is None:
                return
            running = self._api_key_flight
            if (
                running is None
                and self._api_key_last_error is None
                and not self._api_key_rejected
                and not self._api_key_due(time.time())
            ):
                return
            flight = running or RenewalFlight()
            self._api_key_flight = flight
        if running is not None:
            running.done.wait()
            if running.error is not None:
                raise running.error
            return
        try:
            self._exchange_api_key(key, None, adopting=False)
        except Exception as exc:  # noqa: BLE001 - recorded for every waiter
            flight.error = exc
            self._api_key_failures += 1
            self._api_key_last_error = exc
            if self._api_key_rejected or time.time() >= self._api_key_expires_at:
                self._drop_expired_api_key_bearer()
        else:
            self._api_key_failures = 0
            self._api_key_last_error = None
        finally:
            self._finish_api_key_flight(flight)
        if flight.error is not None:
            raise flight.error

    def _adopt_scopes(self, scopes: Sequence[str]) -> None:
        """Take over the scopes of a verified renewal of the same identity."""
        granted = tuple(scopes)
        if set(granted) == set(self._metadata.scopes):
            return
        self._former_scopes.add(tuple(self._metadata.scopes))
        self.config.scopes = granted
        self.bind_metadata(replace(self._metadata, scopes=granted))
        for follower in list(self._followers):
            follower.bind_metadata(replace(follower.metadata, scopes=granted))
        self.authz.cache.invalidate()

    def _current_bearer(self) -> str:
        """The bearer for a call about to be made. Never returns a stale one."""
        refusal = self._credential_refusal()
        if refusal is not None:
            raise refusal
        try:
            self._renew_api_key()
        except Exception as exc:  # noqa: BLE001 - a failed renewal refuses the call
            raise credential_refusal(exc) from exc
        if self._api_key_expires_at <= time.time():
            raise UdbCredentialError(f"udb: credential renewal failed: {self._exchange_label}: the bearer is expired")
        return f"Bearer {self.config.bearer_token}"

    def _drop_expired_api_key_bearer(self) -> None:
        """Fail closed: remove an expired or refused API-key bearer from every future call."""
        self.config.bearer_token = ""
        self.bind_metadata(replace(self._metadata, bearer_token="", api_key=""))
        if not self._api_key_warned:
            self._api_key_warned = True
            _LOG.warning(
                "udb: API key re-exchange is failing past bearer expiry or refusal; "
                "calls fail closed until a re-exchange succeeds"
            )

    # ── a bearer the broker refused ───────────────────────────────────────
    def _owned_bearer(self) -> str:
        """The ``Bearer <token>`` this project owns and attaches now; "" when none."""
        if not self._exchanges_bearer() or not self.config.bearer_token:
            return ""
        return f"Bearer {self.config.bearer_token}"

    def _invalidate_bearer(self, sent: str) -> None:
        """Mark ``sent`` refused, so the next call re-exchanges the key, and wake
        the renewal loop so a failed re-exchange is retried with backoff."""
        with self._api_key_lock:
            if self._owned_bearer() != sent:
                return
            self._api_key_rejected = True
        self._api_key_wake.set()

    def _bearer_rejected(self, method: str, sent: str) -> bool:
        """The broker answered UNAUTHENTICATED to a call to ``method`` that carried
        ``sent``. Returns True when ``sent`` is the bearer this project owns and it
        is now marked for renewal, so the call may be made once more with the
        renewed bearer. A bearer the project does not own (a configured bearer, an
        ``as_user`` bearer) is never renewed, AuthnService calls are never repeated,
        and a bearer renewed moments ago that is refused again is not renewed again.
        """
        if not sent or (method.startswith(AUTHN_SERVICE_PREFIX) and method != TENANT_EXCHANGE_METHOD):
            return False
        if self._api_key_stop.is_set() or not self._owns_credential():
            return False
        with self._reject_lock:
            if sent == self._last_rejected:
                # Already marked by a concurrent call; its renewal is shared.
                return True
            if sent != self._owned_bearer():
                # Not the owner's bearer, or one an ordinary renewal already replaced.
                return False
            now = time.monotonic()
            if self._last_rejected_at and now - self._last_rejected_at < REJECTED_RENEW_INTERVAL_S:
                return False
            self._last_rejected, self._last_rejected_at = sent, now
        self._invalidate_bearer(sent)
        return True

    def _api_key_skew(self) -> float:
        lifetime = self._api_key_expires_at - self._api_key_issued_at
        if self._api_key_issued_at > 0 and lifetime > 0:
            skew = max(_API_KEY_REFRESH_SKEW_S, lifetime * (1 - _API_KEY_LIFETIME_FRACTION))
            return min(skew, lifetime / 2)
        return _API_KEY_REFRESH_SKEW_S

    def _api_key_due(self, now: float) -> bool:
        exp = self._api_key_expires_at
        return exp > 0 and now >= exp - self._api_key_skew()

    def _api_key_next_delay(self) -> float:
        exp = self._api_key_expires_at
        if exp <= 0:
            return _API_KEY_IDLE_S
        delay = max(exp - self._api_key_skew() - time.time(), _API_KEY_MIN_DELAY_S)
        if self._api_key_rejected:
            # A refused bearer is re-exchanged as soon as the backoff allows.
            delay = _API_KEY_MIN_DELAY_S
        if self._api_key_failures > 0:
            backoff = min(
                _API_KEY_MIN_DELAY_S * 2 ** (self._api_key_failures - 1),
                _API_KEY_MAX_BACKOFF_S,
            )
            delay = max(delay, backoff)
        return delay

    def _api_key_renewal_tick(self) -> None:
        """The background renewal: failures are recorded, never raised here."""
        try:
            self._renew_api_key()
        except Exception:  # noqa: BLE001 - renewal must never crash, and it is recorded
            pass

    def _api_key_renewal_loop(self) -> None:
        while True:
            self._api_key_wake.wait(self._api_key_next_delay())
            self._api_key_wake.clear()
            if self._api_key_stop.is_set():
                return
            if not self._exchanges_bearer() or self._api_key_expires_at <= 0:
                return
            self._api_key_renewal_tick()

    def _start_api_key_renewal(self) -> None:
        if self._api_key_stop.is_set() or self._api_key_expires_at <= 0:
            return
        thread = self._api_key_thread
        if thread is not None and thread.is_alive():
            return  # the running loop re-reads the new expiry on its next wake
        thread = threading.Thread(
            target=self._api_key_renewal_loop, name="udb-api-key-renewal", daemon=True
        )
        self._api_key_thread = thread
        thread.start()

    def api_key_renewal_error(self) -> BaseException | None:
        """The most recent API-key re-exchange failure, or ``None``."""
        return self._api_key_last_error

    # ── member tenants ────────────────────────────────────────────────────
    def for_tenant(self, tenant_id: str, project_id: str = "") -> "UdbProject":
        """A project that acts in the MEMBER tenant ``tenant_id`` (and ``project_id``;
        empty lets the membership choose) with a token exchanged from this project's
        bearer through ``AuthnService.ExchangeServiceTokenForTenant``.

        For a service connected to its home tenant that holds an approved membership
        in another. The exchanged token is short-lived and has no refresh token, so the
        member project exchanges again at ~80% of its life, and at once when the broker
        refuses it early; while that re-exchange is failing its calls are refused
        locally (:class:`UdbCredentialError`) and the renewal thread retries with
        backoff. A token for any other tenant or project than the one asked for is
        refused, never adopted. The member project opens its own channels to the same
        targets; close it before (or with) this project, whose bearer every
        re-exchange uses. ``tenant_id`` must be the tenant's canonical lowercase UUID.
        """
        tenant = (tenant_id or "").strip()
        project = (project_id or "").strip()
        if not _CANONICAL_TENANT_UUID.fullmatch(tenant):
            raise UdbConfigurationError(
                f"udb: for_tenant: tenant {tenant_id!r} is not a canonical (lowercase hyphenated) UUID"
            )
        if self._api_key_stop.is_set():
            raise UdbCredentialError("udb: credential owner is closed", code=grpc.StatusCode.CANCELLED)
        # The member identity comes from the exchanged token's verified principal.
        config = replace(
            self.config,
            tenant_id=tenant,
            project_id=project,
            user_id="",
            scopes=(),
            bearer_token="",
            api_key="",
        )
        member = UdbProject(config)
        member._exchange_label = f"exchange the service token for tenant {tenant}"
        member._bearer_exchange = lambda meta: self._exchange_for_tenant(member, tenant, project, meta)
        flight = member._join_api_key_flight()
        try:
            member._exchange_api_key("", None, adopting=True)
        except BaseException as exc:
            flight.error = exc
            member._finish_api_key_flight(flight)
            member.close()
            raise
        member._finish_api_key_flight(flight)
        member._start_api_key_renewal()
        return member

    def _exchange_for_tenant(self, member: "UdbProject", tenant: str, project: str, meta: Metadata) -> Any:
        """One member-tenant token exchange with this (home) project's bearer,
        verified through ``member``. Returns an ``AuthnResponse``."""
        label = f"udb: exchange the service token for tenant {tenant}"
        resp = self.auth.exchange_service_token_for_tenant(tenant, project)
        if not resp.access_token or not resp.expires_at_unix:
            raise UdbConfigurationError(
                f"{label}: the broker returned no token (does the service have an ACTIVE membership in that tenant?)"
            )
        if resp.tenant_id != tenant:
            raise UdbCredentialBindingError(f"{label}: the broker returned a token for tenant {resp.tenant_id!r}")
        if project and resp.project_id != project:
            raise UdbCredentialBindingError(
                f"{label}: the broker returned a token for project {resp.project_id!r}, want {project!r}"
            )
        verified = member.auth.authenticate_bearer(resp.access_token, metadata=meta)
        if verified.HasField("principal") and verified.principal.tenant_id != tenant:
            raise UdbCredentialBindingError(
                f"{label}: the token authenticates in tenant {verified.principal.tenant_id!r}"
            )
        reply = type(verified)()
        reply.CopyFrom(verified)
        reply.access_token = resp.access_token
        reply.expires_at_unix = resp.expires_at_unix
        return reply
    def login_and_adopt_tenant(
        self,
        username: str,
        password: str,
        *,
        totp_code: str = "",
        mfa_otp_id: str = "",
        max_wait_ms: int = 0,
        metadata: Metadata | None = None,
    ) -> Any:
        """Login, then adopt the identity from the VERIFIED principal.

        Canonical 2-RPC sequence (D11), ALWAYS two RPCs: ``Login``, then
        ``Authenticate(bearer)``. The tenant, project, user, service identity and
        scopes all come from the authenticated principal, replacing what was
        configured, and the bearer is installed across every sub-client. Neither RPC
        presents an earlier credential. Returns the ``AuthnResponse`` (the verified
        principal). A login needing a second factor raises :class:`UdbError`.
        """
        hints = metadata or replace(without_credentials(self._metadata), scopes=self._configured_scopes)
        login = self.auth.login(
            username,
            password,
            totp_code=totp_code,
            mfa_otp_id=mfa_otp_id,
            metadata=hints,
        )
        token = login.access_token
        if not token:
            raise UdbError(f"udb: Login returned no access token (MFA required: {login.mfa_required})")
        authn = self.auth.authenticate_bearer(token, metadata=hints)
        if not authn.HasField("principal"):
            raise UdbError("udb: AuthenticateBearer returned no principal")
        principal = authn.principal
        adopted = identity_from_principal(self._metadata, principal, token)
        # A password session supersedes any API-key identity: stop renewing it.
        self._api_key_secret = ""
        self._bearer_exchange = None
        self._api_key_last_error = None
        self.config.bearer_token = token
        self.config.api_key = ""
        self.config.tenant_id = adopted.tenant_id
        self.config.project_id = adopted.project_id
        self.config.user_id = adopted.user_id
        self.config.service_identity = adopted.service_identity
        self.config.scopes = tuple(adopted.scopes)
        self.bind_metadata(adopted)
        return authn

    def login_session(self, *args: Any, **kwargs: Any) -> Any:
        """Return a :class:`TokenSession` over this project's auth client.

        Canonical naming-contract accessor delegating to
        :meth:`UdbAuthClient.login_session` (login/refresh session lifecycle).
        """
        return self.auth.login_session(*args, **kwargs)

    @classmethod
    def connect(cls, config: "UdbConfig | None" = None, /, **kwargs: Any) -> "UdbProject":
        """Construct a :class:`UdbProject` (canonical naming-contract name).

        Mirrors :func:`create_udb`: pass a :class:`UdbConfig` or the keyword
        args for one. ``create_udb`` / ``UdbProject(config)`` remain as aliases.
        """
        if config is None:
            config = UdbConfig(**kwargs)
        elif kwargs:
            raise UdbConfigurationError(
                "pass either a UdbConfig or keyword args, not both"
            )
        return cls(config)

    def close(self) -> None:
        # Stop the API-key renewal thread and drop the retained key.
        self._api_key_stop.set()
        self._api_key_secret = ""
        self._bearer_exchange = None
        thread = self._api_key_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.0)
        self._api_key_thread = None
        if self._owns_webrtc_channel:
            self._webrtc_channel.close()
        if self._owns_ctl_channel:
            self._ctl_channel.close()
        self._data_channel.close()

    def __enter__(self) -> "UdbProject":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _ctl_metadata(self, metadata: Metadata | None) -> tuple[tuple[str, str], ...]:
        return self._with_config_credentials(metadata or self._metadata).to_grpc_metadata()

    def _with_config_credentials(self, metadata: Metadata) -> Metadata:
        bearer_token = metadata.bearer_token or self.config.bearer_token
        # An API key is exchanged for a bearer; a raw ``x-api-key`` header is
        # never sent, so it is always stripped here.
        if bearer_token == metadata.bearer_token and not metadata.api_key:
            return metadata
        return replace(metadata, bearer_token=bearer_token, api_key="")

    def _invoke(
        self,
        service_full: str,
        rpc: str,
        stub: Any,
        request: Any,
        metadata: Metadata | None,
    ) -> Any:
        """Funnel a control-plane unary RPC through the generated robustness layer.

        Shares the generated client's retry (read-only-gated, from the proto
        ``operation_kind``) and typed error mapping so facade calls behave like
        :class:`udb_client.generated_client._ServiceClientBase` instead of
        hitting the raw stub with a bare ``grpc.RpcError``.
        """
        rpc_path = f"/{service_full}/{rpc}"
        op_kind = RPC_OPERATION_KIND.get(rpc_path, "mutation")
        return invoke_unary(
            getattr(stub, rpc),
            rpc,
            request,
            call_metadata=self._ctl_metadata(metadata),
            timeout=self.config.deadline,
            read_only=(op_kind == "read_only"),
            rpc_path=rpc_path,
        )

    # ── notification convenience ──────────────────────────────────────────
    def send_notification(
        self,
        event_type: str,
        *,
        recipient_id: str = "",
        recipient_address: str = "",
        channels: Sequence[Any] = (),
        variables: dict[str, str] | None = None,
        resource_type: str = "",
        resource_id: str = "",
        resource_name: str = "",
        locale: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """Send a notification via ``NotificationService.SendNotification``.

        ``channels`` are ``NotificationChannel`` enum values. ``tenant_id`` /
        ``project_id`` / ``correlation_id`` / request context are filled from
        the shared metadata.
        """
        if self.notification is None:
            raise UdbConfigurationError("NotificationService stubs are not generated")
        meta = metadata or self._metadata
        request = _notif.SendNotificationRequest(
            event_type=event_type,
            recipient_id=recipient_id,
            recipient_address=recipient_address,
            tenant_id=meta.tenant_id,
            project_id=meta.project_id,
            resource_type=resource_type,
            resource_id=resource_id,
            resource_name=resource_name,
            correlation_id=meta.correlation_id,
            locale=locale,
            variables=dict(variables or {}),
            channels=list(channels),
        )
        return self._invoke(
            "udb.core.notification.services.v1.NotificationService",
            "SendNotification",
            self.notification,
            request,
            metadata,
        )

    def send_template(
        self,
        event_type: str,
        recipient_id: str,
        variables: dict[str, str] | None = None,
        *,
        recipient_address: str = "",
        channels: Sequence[Any] = (),
        resource_type: str = "",
        resource_id: str = "",
        resource_name: str = "",
        locale: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """Template send = one ``SendNotification`` (broker renders the template).

        Delegates to :meth:`send_notification`; the broker resolves the template
        for ``event_type`` and applies ``variables`` (04.4.1). Returns the
        ``SendNotificationResponse`` whose ``logs`` carry the per-channel log ids.
        """
        return self.send_notification(
            event_type,
            recipient_id=recipient_id,
            recipient_address=recipient_address,
            channels=channels,
            variables=variables,
            resource_type=resource_type,
            resource_id=resource_id,
            resource_name=resource_name,
            locale=locale,
            metadata=metadata,
        )

    def retry_failed(self, log_id: str, *, metadata: Metadata | None = None) -> Any:
        """Retry a FAILED notification log (``NotificationService.RetryNotification``)."""
        if self.notification is None:
            raise UdbConfigurationError("NotificationService stubs are not generated")
        request = _notif.RetryNotificationRequest(log_id=log_id)
        return self._invoke(
            "udb.core.notification.services.v1.NotificationService",
            "RetryNotification",
            self.notification,
            request,
            metadata,
        )

    def wait_for_delivery(
        self,
        log_id: str,
        *,
        deadline_s: float = 30.0,
        poll_interval_s: float = 0.5,
        metadata: Metadata | None = None,
    ) -> Any:
        """Read the notification log until its status is terminal or the deadline.

        Bounded, status-driven (NOT a fixed sleep loop): issues only
        ``GetNotification`` reads until status is DELIVERED/FAILED/SUPPRESSED or
        ``deadline_s`` elapses. Returns the last observed ``NotificationLog``.
        """
        if self.notification is None:
            raise UdbConfigurationError("NotificationService stubs are not generated")
        terminal = {
            _notif_status.NOTIFICATION_STATUS_DELIVERED,
            _notif_status.NOTIFICATION_STATUS_FAILED,
            _notif_status.NOTIFICATION_STATUS_SUPPRESSED,
        }
        deadline = time.monotonic() + deadline_s
        last = None
        while True:
            request = _notif.GetNotificationRequest(log_id=log_id)
            resp = self._invoke(
                "udb.core.notification.services.v1.NotificationService",
                "GetNotification",
                self.notification,
                request,
                metadata,
            )
            last = resp.log
            if last.status in terminal or time.monotonic() >= deadline:
                return last
            time.sleep(min(poll_interval_s, max(0.0, deadline - time.monotonic())))

    # ── apikey convenience (only the RPCs the service actually exposes) ────
    def create_api_key(
        self,
        name: str,
        *,
        owner_type: Any = None,
        owner_id: str = "",
        scopes: Sequence[str] = (),
        description: str = "",
        ip_allowlist: Sequence[str] = (),
        rate_limit_per_minute: int = 0,
        rate_limit_per_day: int = 0,
        expires_at: Any = None,
        metadata: Metadata | None = None,
    ) -> Any:
        """Create an API key (``ApiKeyService.CreateApiKey``).

        Returns the ``CreateApiKeyResponse`` whose ``plain_key`` is the only
        time the secret is returned in clear text.
        """
        if self.apikey is None:
            raise UdbConfigurationError("ApiKeyService stubs are not generated")
        # Identity (tenant/project/scopes) flows via the gRPC metadata headers
        # (_ctl_metadata); the broker derives it from the verified claim context,
        # so no redundant body RequestContext is sent (guardrail: SDKs never
        # re-send body authority).
        kwargs: dict[str, Any] = dict(
            name=name,
            description=description,
            owner_id=owner_id,
            scopes=list(scopes),
            ip_allowlist=list(ip_allowlist),
            rate_limit_per_minute=rate_limit_per_minute,
            rate_limit_per_day=rate_limit_per_day,
        )
        if owner_type is not None:
            kwargs["owner_type"] = owner_type
        if expires_at is not None:
            kwargs["expires_at"] = expires_at
        request = _apikey.CreateApiKeyRequest(**kwargs)
        return self._invoke(
            "udb.core.apikey.services.v1.ApiKeyService",
            "CreateApiKey",
            self.apikey,
            request,
            metadata,
        )

    def revoke_api_key(
        self,
        key_id: str,
        *,
        reason: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """Revoke an API key (``ApiKeyService.RevokeApiKey``)."""
        if self.apikey is None:
            raise UdbConfigurationError("ApiKeyService stubs are not generated")
        request = _apikey.RevokeApiKeyRequest(key_id=key_id, revoke_reason=reason)
        return self._invoke(
            "udb.core.apikey.services.v1.ApiKeyService",
            "RevokeApiKey",
            self.apikey,
            request,
            metadata,
        )

    def rotate_api_key(
        self,
        key_id: str,
        *,
        name: str,
        owner_type: Any = None,
        owner_id: str = "",
        scopes: Sequence[str] = (),
        reason: str = "rotated",
        metadata: Metadata | None = None,
    ) -> Any:
        """Rotate a key = create a fresh key, then revoke the old one.

        ApiKeyService has no atomic rotate RPC (only Create/Revoke), so rotation
        is implemented as create-new-then-revoke-old. The NEW key's
        ``CreateApiKeyResponse`` (with ``plain_key``) is returned; the old key is
        revoked with ``reason``. If creation fails the old key is left intact.
        """
        created = self.create_api_key(
            name,
            owner_type=owner_type,
            owner_id=owner_id,
            scopes=scopes,
            metadata=metadata,
        )
        self.revoke_api_key(key_id, reason=reason, metadata=metadata)
        return created

    # ── tenant convenience ────────────────────────────────────────────────
    def create_tenant(
        self,
        code: str,
        name: str,
        *,
        type: str = "",
        parent_tenant_id: str = "",
        config: str = "",
        branding: str = "",
        metadata: Metadata | None = None,
    ) -> Any:
        """Create / onboard a tenant (``TenantService.CreateTenant``).

        ``config`` and ``branding`` are JSON strings per the proto contract.
        """
        if self.tenant is None:
            raise UdbConfigurationError("TenantService stubs are not generated")
        request = _tenant.CreateTenantRequest(
            code=code,
            name=name,
            type=type,
            parent_tenant_id=parent_tenant_id,
            config=config,
            branding=branding,
        )
        return self._invoke(
            "udb.core.tenant.services.v1.TenantService",
            "CreateTenant",
            self.tenant,
            request,
            metadata,
        )

    # ``onboard_tenant`` reads as the intent; delegate to ``create_tenant``.
    onboard_tenant = create_tenant


def create_udb(config: UdbConfig | None = None, /, **kwargs: Any) -> UdbProject:
    """Construct a :class:`UdbProject`.

    Either pass a :class:`UdbConfig`, or pass keyword args matching its fields::

        udb = create_udb(target="127.0.0.1:50051", tenant_id="acme")
        udb = create_udb(UdbConfig(target="127.0.0.1:50051", tenant_id="acme"))
    """
    if config is None:
        config = UdbConfig(**kwargs)
    elif kwargs:
        raise UdbConfigurationError(
            "pass either a UdbConfig or keyword args, not both"
        )
    return UdbProject(config)


class UdbAsyncProject(_AsyncProjectSurface):
    """Async facade mirroring the data-plane surface of :class:`UdbProject`.

    The native control-plane stubs and the auth client are synchronous gRPC
    stubs, so this async facade exposes:

    * ``.data``    — :class:`UdbAsyncClient` (await-able Select/Upsert/...).
    * ``.storage`` — the async object + vector data-plane helpers proxied to the
      async data client.

    The StorageService / AssetService / WebRTC control-plane stubs are
    synchronous (like apikey/tenant/notification/analytics), so they are NOT
    surfaced here; the async ``.storage`` carries only the await-able data-plane
    helpers and raises :class:`UdbConfigurationError` for the sync file
    lifecycle. For StorageService file lifecycle, AssetService, or WebRTC from
    async code, build a sibling :class:`UdbProject` via :meth:`sync_project`
    (they share the same :class:`UdbConfig`) or call the sync stubs in a thread
    executor. This keeps async parity honest rather than pretending the sync
    stubs are awaitable.
    """

    def __init__(self, config: UdbConfig):
        if not config.target:
            raise UdbConfigurationError(
                "UdbConfig.target is required, e.g. '127.0.0.1:50051'"
            )
        self.config = config
        self._metadata = config.metadata()
        self.data = UdbAsyncClient(
            config.target,
            self._metadata,
            secure=config.tls,
            root_certificates=config.root_certificates,
            client_certificate_chain=config.client_certificate_chain,
            client_private_key=config.client_private_key,
            channel_options=config.channel_options,
            timeout=config.deadline,
            retry=config.retry,
            interceptors=self._bearer_interceptors(),
        )
        self.data.strict_omitted_fields = config.strict_omitted_fields
        self.storage = _StorageFacade(self.data)

    @property
    def metadata(self) -> Metadata:
        return self._metadata

    def bind_metadata(self, metadata: Metadata) -> None:
        metadata = self._with_config_credentials(metadata)
        self._metadata = metadata
        self.data.bind_metadata(metadata)

    def set_credentials(
        self, *, bearer_token: str = "", api_key: str = ""
    ) -> None:
        """Hot-swap the auth headers attached to future async data calls."""
        self.config.bearer_token = bearer_token
        self.config.api_key = api_key
        self.bind_metadata(
            replace(self._metadata, bearer_token=bearer_token, api_key=api_key)
        )

    def entity(self, message_type: str, *, key: Sequence[str] = ()) -> Any:
        """Bind an entity on the data plane; see :meth:`UdbAsyncClient.entity`."""
        return self.data.entity(message_type, key=key)

    def table(self, name: str, *, key: Sequence[str] = ()) -> Any:
        """Table-shaped alias of :meth:`entity`."""
        return self.data.table(name, key=key)

    async def tx(
        self,
        fn: Any,
        *,
        metadata: Metadata | None = None,
        timeout: float | None = None,
        replay_key: str | None = None,
    ) -> None:
        """Commit everything ``fn(tx)`` collects atomically; ``fn`` may be sync or async.
        ``replay_key`` makes a retry after a lost response commit once; see :meth:`UdbClient.tx`."""
        await self.data.tx(fn, metadata=metadata, timeout=timeout, replay_key=replay_key)

    async def select_many(
        self, requests: Sequence[Any], *, metadata: Metadata | None = None, timeout: float | None = None
    ) -> list[Any]:
        """See :meth:`UdbProject.select_many`."""
        return await self.data.select_many(requests, metadata=metadata, timeout=timeout)

    def sync_project(self) -> UdbProject:
        """A sync :class:`UdbProject` sharing this config (auth/control plane)."""
        return UdbProject(self.config)

    def _with_config_credentials(self, metadata: Metadata) -> Metadata:
        bearer_token = metadata.bearer_token or self.config.bearer_token
        api_key = "" if bearer_token else ""
        if bearer_token == metadata.bearer_token and api_key == metadata.api_key:
            return metadata
        return replace(metadata, bearer_token=bearer_token, api_key=api_key)

    async def close(self) -> None:
        await self._close_surface()
        await self.data.close()

    async def __aenter__(self) -> "UdbAsyncProject":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


def create_udb_async(config: UdbConfig | None = None, /, **kwargs: Any) -> UdbAsyncProject:
    """Construct a :class:`UdbAsyncProject` (see :func:`create_udb`)."""
    if config is None:
        config = UdbConfig(**kwargs)
    elif kwargs:
        raise UdbConfigurationError(
            "pass either a UdbConfig or keyword args, not both"
        )
    return UdbAsyncProject(config)
