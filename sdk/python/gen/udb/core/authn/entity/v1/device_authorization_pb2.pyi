import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from udb.core.common.v1 import db_pb2 as _db_pb2
from udb.core.common.v1 import security_pb2 as _security_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class DeviceAuthorizationStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DEVICE_AUTHORIZATION_STATUS_UNSPECIFIED: _ClassVar[DeviceAuthorizationStatus]
    DEVICE_AUTHORIZATION_STATUS_PENDING: _ClassVar[DeviceAuthorizationStatus]
    DEVICE_AUTHORIZATION_STATUS_APPROVED: _ClassVar[DeviceAuthorizationStatus]
    DEVICE_AUTHORIZATION_STATUS_DENIED: _ClassVar[DeviceAuthorizationStatus]
    DEVICE_AUTHORIZATION_STATUS_CONSUMED: _ClassVar[DeviceAuthorizationStatus]

class DevicePollStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DEVICE_POLL_STATUS_UNSPECIFIED: _ClassVar[DevicePollStatus]
    DEVICE_POLL_STATUS_AUTHORIZATION_PENDING: _ClassVar[DevicePollStatus]
    DEVICE_POLL_STATUS_SLOW_DOWN: _ClassVar[DevicePollStatus]
    DEVICE_POLL_STATUS_ACCESS_DENIED: _ClassVar[DevicePollStatus]
    DEVICE_POLL_STATUS_EXPIRED: _ClassVar[DevicePollStatus]
    DEVICE_POLL_STATUS_APPROVED: _ClassVar[DevicePollStatus]
DEVICE_AUTHORIZATION_STATUS_UNSPECIFIED: DeviceAuthorizationStatus
DEVICE_AUTHORIZATION_STATUS_PENDING: DeviceAuthorizationStatus
DEVICE_AUTHORIZATION_STATUS_APPROVED: DeviceAuthorizationStatus
DEVICE_AUTHORIZATION_STATUS_DENIED: DeviceAuthorizationStatus
DEVICE_AUTHORIZATION_STATUS_CONSUMED: DeviceAuthorizationStatus
DEVICE_POLL_STATUS_UNSPECIFIED: DevicePollStatus
DEVICE_POLL_STATUS_AUTHORIZATION_PENDING: DevicePollStatus
DEVICE_POLL_STATUS_SLOW_DOWN: DevicePollStatus
DEVICE_POLL_STATUS_ACCESS_DENIED: DevicePollStatus
DEVICE_POLL_STATUS_EXPIRED: DevicePollStatus
DEVICE_POLL_STATUS_APPROVED: DevicePollStatus

class DeviceAuthorization(_message.Message):
    __slots__ = ("device_authorization_id", "device_code_hash", "user_code_hash", "tenant_id", "project_id", "client_name", "device_name", "device_id", "ip_address", "user_agent", "status", "interval_seconds", "last_polled_at", "decided_by_user_id", "decided_at", "approver_auth_method", "approver_auth_time", "approver_mfa_satisfied", "approver_session_ref", "expires_at", "consumed_at", "created_at")
    DEVICE_AUTHORIZATION_ID_FIELD_NUMBER: _ClassVar[int]
    DEVICE_CODE_HASH_FIELD_NUMBER: _ClassVar[int]
    USER_CODE_HASH_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CLIENT_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    LAST_POLLED_AT_FIELD_NUMBER: _ClassVar[int]
    DECIDED_BY_USER_ID_FIELD_NUMBER: _ClassVar[int]
    DECIDED_AT_FIELD_NUMBER: _ClassVar[int]
    APPROVER_AUTH_METHOD_FIELD_NUMBER: _ClassVar[int]
    APPROVER_AUTH_TIME_FIELD_NUMBER: _ClassVar[int]
    APPROVER_MFA_SATISFIED_FIELD_NUMBER: _ClassVar[int]
    APPROVER_SESSION_REF_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    CONSUMED_AT_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    device_authorization_id: str
    device_code_hash: str
    user_code_hash: str
    tenant_id: str
    project_id: str
    client_name: str
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    status: str
    interval_seconds: int
    last_polled_at: _timestamp_pb2.Timestamp
    decided_by_user_id: str
    decided_at: _timestamp_pb2.Timestamp
    approver_auth_method: str
    approver_auth_time: int
    approver_mfa_satisfied: bool
    approver_session_ref: str
    expires_at: _timestamp_pb2.Timestamp
    consumed_at: _timestamp_pb2.Timestamp
    created_at: _timestamp_pb2.Timestamp
    def __init__(self, device_authorization_id: _Optional[str] = ..., device_code_hash: _Optional[str] = ..., user_code_hash: _Optional[str] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., client_name: _Optional[str] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., status: _Optional[str] = ..., interval_seconds: _Optional[int] = ..., last_polled_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., decided_by_user_id: _Optional[str] = ..., decided_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., approver_auth_method: _Optional[str] = ..., approver_auth_time: _Optional[int] = ..., approver_mfa_satisfied: bool = ..., approver_session_ref: _Optional[str] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., consumed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...
