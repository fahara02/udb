from udb.entity.v1 import context_pb2 as _context_pb2
from udb.events.v1 import udb_events_pb2 as _udb_events_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CdcConsumerStart(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CDC_CONSUMER_START_UNSPECIFIED: _ClassVar[CdcConsumerStart]
    CDC_CONSUMER_START_LATEST: _ClassVar[CdcConsumerStart]
    CDC_CONSUMER_START_EARLIEST: _ClassVar[CdcConsumerStart]
CDC_CONSUMER_START_UNSPECIFIED: CdcConsumerStart
CDC_CONSUMER_START_LATEST: CdcConsumerStart
CDC_CONSUMER_START_EARLIEST: CdcConsumerStart

class CDCSubscriptionRequest(_message.Message):
    __slots__ = ("context", "topic_pattern", "since_event_id", "consumer_name", "progress_markers", "start")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    SINCE_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    CONSUMER_NAME_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_MARKERS_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    topic_pattern: str
    since_event_id: str
    consumer_name: str
    progress_markers: bool
    start: CdcConsumerStart
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., topic_pattern: _Optional[str] = ..., since_event_id: _Optional[str] = ..., consumer_name: _Optional[str] = ..., progress_markers: bool = ..., start: _Optional[_Union[CdcConsumerStart, str]] = ...) -> None: ...

class AckCdcEventsRequest(_message.Message):
    __slots__ = ("context", "consumer_name", "topic_pattern", "event_id")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    CONSUMER_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    consumer_name: str
    topic_pattern: str
    event_id: str
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., consumer_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., event_id: _Optional[str] = ...) -> None: ...

class AckCdcEventsResponse(_message.Message):
    __slots__ = ("consumer_name", "topic_pattern", "event_id", "acked_at_unix")
    CONSUMER_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    ACKED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    consumer_name: str
    topic_pattern: str
    event_id: str
    acked_at_unix: int
    def __init__(self, consumer_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., event_id: _Optional[str] = ..., acked_at_unix: _Optional[int] = ...) -> None: ...

class NackCdcEventsRequest(_message.Message):
    __slots__ = ("context", "consumer_name", "topic_pattern", "event_id", "attempts", "failure_reason")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    CONSUMER_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPTS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_REASON_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    consumer_name: str
    topic_pattern: str
    event_id: str
    attempts: int
    failure_reason: str
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., consumer_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., event_id: _Optional[str] = ..., attempts: _Optional[int] = ..., failure_reason: _Optional[str] = ...) -> None: ...

class ClaimCdcEventsRequest(_message.Message):
    __slots__ = ("context", "group_name", "member_name", "topic_pattern", "start", "max_events", "lease_seconds", "max_delivery_attempts", "wait_ms")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    GROUP_NAME_FIELD_NUMBER: _ClassVar[int]
    MEMBER_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    MAX_EVENTS_FIELD_NUMBER: _ClassVar[int]
    LEASE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    MAX_DELIVERY_ATTEMPTS_FIELD_NUMBER: _ClassVar[int]
    WAIT_MS_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    group_name: str
    member_name: str
    topic_pattern: str
    start: CdcConsumerStart
    max_events: int
    lease_seconds: int
    max_delivery_attempts: int
    wait_ms: int
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., group_name: _Optional[str] = ..., member_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., start: _Optional[_Union[CdcConsumerStart, str]] = ..., max_events: _Optional[int] = ..., lease_seconds: _Optional[int] = ..., max_delivery_attempts: _Optional[int] = ..., wait_ms: _Optional[int] = ...) -> None: ...

class ClaimedCdcEvent(_message.Message):
    __slots__ = ("event", "slot", "delivery_attempt")
    EVENT_FIELD_NUMBER: _ClassVar[int]
    SLOT_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    event: _udb_events_pb2.CDCEnvelope
    slot: int
    delivery_attempt: int
    def __init__(self, event: _Optional[_Union[_udb_events_pb2.CDCEnvelope, _Mapping]] = ..., slot: _Optional[int] = ..., delivery_attempt: _Optional[int] = ...) -> None: ...

class ClaimCdcEventsResponse(_message.Message):
    __slots__ = ("lease_id", "events", "lease_seconds", "dead_lettered_events", "pruned_events")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    LEASE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    DEAD_LETTERED_EVENTS_FIELD_NUMBER: _ClassVar[int]
    PRUNED_EVENTS_FIELD_NUMBER: _ClassVar[int]
    lease_id: str
    events: _containers.RepeatedCompositeFieldContainer[ClaimedCdcEvent]
    lease_seconds: int
    dead_lettered_events: int
    pruned_events: int
    def __init__(self, lease_id: _Optional[str] = ..., events: _Optional[_Iterable[_Union[ClaimedCdcEvent, _Mapping]]] = ..., lease_seconds: _Optional[int] = ..., dead_lettered_events: _Optional[int] = ..., pruned_events: _Optional[int] = ...) -> None: ...

class CdcEventFailure(_message.Message):
    __slots__ = ("journal_position", "reason")
    JOURNAL_POSITION_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    journal_position: int
    reason: str
    def __init__(self, journal_position: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class SettleCdcEventsRequest(_message.Message):
    __slots__ = ("context", "group_name", "topic_pattern", "lease_id", "acked_positions", "failures", "renew_lease_seconds", "release")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    GROUP_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    ACKED_POSITIONS_FIELD_NUMBER: _ClassVar[int]
    FAILURES_FIELD_NUMBER: _ClassVar[int]
    RENEW_LEASE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    RELEASE_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    group_name: str
    topic_pattern: str
    lease_id: str
    acked_positions: _containers.RepeatedScalarFieldContainer[int]
    failures: _containers.RepeatedCompositeFieldContainer[CdcEventFailure]
    renew_lease_seconds: int
    release: bool
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., group_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., lease_id: _Optional[str] = ..., acked_positions: _Optional[_Iterable[int]] = ..., failures: _Optional[_Iterable[_Union[CdcEventFailure, _Mapping]]] = ..., renew_lease_seconds: _Optional[int] = ..., release: bool = ...) -> None: ...

class SettleCdcEventsResponse(_message.Message):
    __slots__ = ("rejected_positions", "dead_lettered_events", "lease_held", "pruned_events")
    REJECTED_POSITIONS_FIELD_NUMBER: _ClassVar[int]
    DEAD_LETTERED_EVENTS_FIELD_NUMBER: _ClassVar[int]
    LEASE_HELD_FIELD_NUMBER: _ClassVar[int]
    PRUNED_EVENTS_FIELD_NUMBER: _ClassVar[int]
    rejected_positions: _containers.RepeatedScalarFieldContainer[int]
    dead_lettered_events: int
    lease_held: bool
    pruned_events: int
    def __init__(self, rejected_positions: _Optional[_Iterable[int]] = ..., dead_lettered_events: _Optional[int] = ..., lease_held: bool = ..., pruned_events: _Optional[int] = ...) -> None: ...

class CdcControlRequest(_message.Message):
    __slots__ = ("context", "slot_name", "reason")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    SLOT_NAME_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    context: _context_pb2.RequestContext
    slot_name: str
    reason: str
    def __init__(self, context: _Optional[_Union[_context_pb2.RequestContext, _Mapping]] = ..., slot_name: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class CdcStatusResponse(_message.Message):
    __slots__ = ("slot_name", "is_leader", "paused", "pause_reason", "last_event_id", "lag_seconds", "outbox_depth", "updated_at_unix", "consumers")
    SLOT_NAME_FIELD_NUMBER: _ClassVar[int]
    IS_LEADER_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    PAUSE_REASON_FIELD_NUMBER: _ClassVar[int]
    LAST_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    LAG_SECONDS_FIELD_NUMBER: _ClassVar[int]
    OUTBOX_DEPTH_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    CONSUMERS_FIELD_NUMBER: _ClassVar[int]
    slot_name: str
    is_leader: bool
    paused: bool
    pause_reason: str
    last_event_id: str
    lag_seconds: float
    outbox_depth: int
    updated_at_unix: int
    consumers: _containers.RepeatedCompositeFieldContainer[CdcConsumerStatus]
    def __init__(self, slot_name: _Optional[str] = ..., is_leader: bool = ..., paused: bool = ..., pause_reason: _Optional[str] = ..., last_event_id: _Optional[str] = ..., lag_seconds: _Optional[float] = ..., outbox_depth: _Optional[int] = ..., updated_at_unix: _Optional[int] = ..., consumers: _Optional[_Iterable[_Union[CdcConsumerStatus, _Mapping]]] = ...) -> None: ...

class CdcConsumerStatus(_message.Message):
    __slots__ = ("consumer_name", "topic_pattern", "last_event_id", "lag_seconds", "acked_at_unix", "last_published_at_unix", "tenant_id", "project_id", "owner_identity", "owner_migration_required")
    CONSUMER_NAME_FIELD_NUMBER: _ClassVar[int]
    TOPIC_PATTERN_FIELD_NUMBER: _ClassVar[int]
    LAST_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    LAG_SECONDS_FIELD_NUMBER: _ClassVar[int]
    ACKED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    LAST_PUBLISHED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    OWNER_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    OWNER_MIGRATION_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    consumer_name: str
    topic_pattern: str
    last_event_id: str
    lag_seconds: float
    acked_at_unix: int
    last_published_at_unix: int
    tenant_id: str
    project_id: str
    owner_identity: str
    owner_migration_required: bool
    def __init__(self, consumer_name: _Optional[str] = ..., topic_pattern: _Optional[str] = ..., last_event_id: _Optional[str] = ..., lag_seconds: _Optional[float] = ..., acked_at_unix: _Optional[int] = ..., last_published_at_unix: _Optional[int] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., owner_identity: _Optional[str] = ..., owner_migration_required: bool = ...) -> None: ...
