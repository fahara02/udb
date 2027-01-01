import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf import field_mask_pb2 as _field_mask_pb2
from udb.core.authn.entity.v1 import enums_pb2 as _enums_pb2
from udb.core.authn.entity.v1 import session_pb2 as _session_pb2
from udb.core.authn.entity.v1 import user_pb2 as _user_pb2
from udb.core.authn.entity.v1 import device_pb2 as _device_pb2
from udb.core.authn.entity.v1 import device_authorization_pb2 as _device_authorization_pb2
from udb.core.authn.entity.v1 import tenant_auth_policy_pb2 as _tenant_auth_policy_pb2
from udb.core.common.v1 import dto_pb2 as _dto_pb2
from udb.core.common.v1 import types_pb2 as _types_pb2
from udb.core.common.v1 import domain_types_pb2 as _domain_types_pb2
from udb.core.common.v1 import security_pb2 as _security_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CreateUserRequest(_message.Message):
    __slots__ = ("username", "email", "password", "tenant_id", "full_name", "context", "account_kind", "project_id", "external_provider_id", "external_subject", "profile_attributes", "password_setup_required", "phone", "locale", "password_change_required", "email_verified_by_admin", "admin_reason")
    class ProfileAttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    EMAIL_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    FULL_NAME_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_KIND_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_SUBJECT_FIELD_NUMBER: _ClassVar[int]
    PROFILE_ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_SETUP_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    PHONE_FIELD_NUMBER: _ClassVar[int]
    LOCALE_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_CHANGE_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    EMAIL_VERIFIED_BY_ADMIN_FIELD_NUMBER: _ClassVar[int]
    ADMIN_REASON_FIELD_NUMBER: _ClassVar[int]
    username: str
    email: str
    password: str
    tenant_id: str
    full_name: str
    context: _types_pb2.RequestContext
    account_kind: _enums_pb2.AccountKind
    project_id: str
    external_provider_id: str
    external_subject: str
    profile_attributes: _containers.ScalarMap[str, str]
    password_setup_required: bool
    phone: str
    locale: str
    password_change_required: bool
    email_verified_by_admin: bool
    admin_reason: str
    def __init__(self, username: _Optional[str] = ..., email: _Optional[str] = ..., password: _Optional[str] = ..., tenant_id: _Optional[str] = ..., full_name: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., account_kind: _Optional[_Union[_enums_pb2.AccountKind, str]] = ..., project_id: _Optional[str] = ..., external_provider_id: _Optional[str] = ..., external_subject: _Optional[str] = ..., profile_attributes: _Optional[_Mapping[str, str]] = ..., password_setup_required: bool = ..., phone: _Optional[str] = ..., locale: _Optional[str] = ..., password_change_required: bool = ..., email_verified_by_admin: bool = ..., admin_reason: _Optional[str] = ...) -> None: ...

class CreateUserResponse(_message.Message):
    __slots__ = ("user", "otp_id")
    USER_FIELD_NUMBER: _ClassVar[int]
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    user: _user_pb2.User
    otp_id: str
    def __init__(self, user: _Optional[_Union[_user_pb2.User, _Mapping]] = ..., otp_id: _Optional[str] = ...) -> None: ...

class GetUserRequest(_message.Message):
    __slots__ = ("user_id", "username", "email")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    EMAIL_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    username: str
    email: str
    def __init__(self, user_id: _Optional[str] = ..., username: _Optional[str] = ..., email: _Optional[str] = ...) -> None: ...

class GetUserResponse(_message.Message):
    __slots__ = ("user",)
    USER_FIELD_NUMBER: _ClassVar[int]
    user: _user_pb2.User
    def __init__(self, user: _Optional[_Union[_user_pb2.User, _Mapping]] = ...) -> None: ...

class ListUsersRequest(_message.Message):
    __slots__ = ("tenant_id", "account_kind", "status", "page")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_KIND_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    account_kind: _enums_pb2.AccountKind
    status: _enums_pb2.UserStatus
    page: _dto_pb2.PageRequest
    def __init__(self, tenant_id: _Optional[str] = ..., account_kind: _Optional[_Union[_enums_pb2.AccountKind, str]] = ..., status: _Optional[_Union[_enums_pb2.UserStatus, str]] = ..., page: _Optional[_Union[_dto_pb2.PageRequest, _Mapping]] = ...) -> None: ...

class ListUsersResponse(_message.Message):
    __slots__ = ("users", "page")
    USERS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    users: _containers.RepeatedCompositeFieldContainer[_user_pb2.User]
    page: _dto_pb2.PageResponse
    def __init__(self, users: _Optional[_Iterable[_Union[_user_pb2.User, _Mapping]]] = ..., page: _Optional[_Union[_dto_pb2.PageResponse, _Mapping]] = ...) -> None: ...

class UpdateUserRequest(_message.Message):
    __slots__ = ("user_id", "full_name", "email", "tenant_id", "context", "account_kind", "project_id", "profile_attributes", "external_provider_id", "external_subject", "update_mask", "locale")
    class ProfileAttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    FULL_NAME_FIELD_NUMBER: _ClassVar[int]
    EMAIL_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_KIND_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    PROFILE_ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_SUBJECT_FIELD_NUMBER: _ClassVar[int]
    UPDATE_MASK_FIELD_NUMBER: _ClassVar[int]
    LOCALE_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    full_name: str
    email: str
    tenant_id: str
    context: _types_pb2.RequestContext
    account_kind: _enums_pb2.AccountKind
    project_id: str
    profile_attributes: _containers.ScalarMap[str, str]
    external_provider_id: str
    external_subject: str
    update_mask: _field_mask_pb2.FieldMask
    locale: str
    def __init__(self, user_id: _Optional[str] = ..., full_name: _Optional[str] = ..., email: _Optional[str] = ..., tenant_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., account_kind: _Optional[_Union[_enums_pb2.AccountKind, str]] = ..., project_id: _Optional[str] = ..., profile_attributes: _Optional[_Mapping[str, str]] = ..., external_provider_id: _Optional[str] = ..., external_subject: _Optional[str] = ..., update_mask: _Optional[_Union[_field_mask_pb2.FieldMask, _Mapping]] = ..., locale: _Optional[str] = ...) -> None: ...

class UpdateUserResponse(_message.Message):
    __slots__ = ("user",)
    USER_FIELD_NUMBER: _ClassVar[int]
    user: _user_pb2.User
    def __init__(self, user: _Optional[_Union[_user_pb2.User, _Mapping]] = ...) -> None: ...

class ChangeUserStatusRequest(_message.Message):
    __slots__ = ("user_id", "new_status", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    NEW_STATUS_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    new_status: _enums_pb2.UserStatus
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., new_status: _Optional[_Union[_enums_pb2.UserStatus, str]] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ChangeUserStatusResponse(_message.Message):
    __slots__ = ("user",)
    USER_FIELD_NUMBER: _ClassVar[int]
    user: _user_pb2.User
    def __init__(self, user: _Optional[_Union[_user_pb2.User, _Mapping]] = ...) -> None: ...

class EraseUserRequest(_message.Message):
    __slots__ = ("user_id", "confirm_user_id", "reason", "dry_run", "delete_files", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONFIRM_USER_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    DRY_RUN_FIELD_NUMBER: _ClassVar[int]
    DELETE_FILES_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    confirm_user_id: str
    reason: str
    dry_run: bool
    delete_files: bool
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., confirm_user_id: _Optional[str] = ..., reason: _Optional[str] = ..., dry_run: bool = ..., delete_files: bool = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ErasedStore(_message.Message):
    __slots__ = ("store", "action", "rows")
    STORE_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    ROWS_FIELD_NUMBER: _ClassVar[int]
    store: str
    action: str
    rows: int
    def __init__(self, store: _Optional[str] = ..., action: _Optional[str] = ..., rows: _Optional[int] = ...) -> None: ...

class EraseUserResponse(_message.Message):
    __slots__ = ("user_id", "dry_run", "already_erased", "stores", "remaining", "erased_at")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    DRY_RUN_FIELD_NUMBER: _ClassVar[int]
    ALREADY_ERASED_FIELD_NUMBER: _ClassVar[int]
    STORES_FIELD_NUMBER: _ClassVar[int]
    REMAINING_FIELD_NUMBER: _ClassVar[int]
    ERASED_AT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    dry_run: bool
    already_erased: bool
    stores: _containers.RepeatedCompositeFieldContainer[ErasedStore]
    remaining: _containers.RepeatedScalarFieldContainer[str]
    erased_at: _timestamp_pb2.Timestamp
    def __init__(self, user_id: _Optional[str] = ..., dry_run: bool = ..., already_erased: bool = ..., stores: _Optional[_Iterable[_Union[ErasedStore, _Mapping]]] = ..., remaining: _Optional[_Iterable[str]] = ..., erased_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class AdminResetPasswordRequest(_message.Message):
    __slots__ = ("user_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminResetPasswordResponse(_message.Message):
    __slots__ = ("otp_id",)
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    def __init__(self, otp_id: _Optional[str] = ...) -> None: ...

class SetServiceAccountPasswordRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "new_password", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    NEW_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    new_password: str
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., new_password: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class SetServiceAccountPasswordResponse(_message.Message):
    __slots__ = ("user_id", "changed_at", "revoked_sessions")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CHANGED_AT_FIELD_NUMBER: _ClassVar[int]
    REVOKED_SESSIONS_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    changed_at: _timestamp_pb2.Timestamp
    revoked_sessions: int
    def __init__(self, user_id: _Optional[str] = ..., changed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., revoked_sessions: _Optional[int] = ...) -> None: ...

class AdminSetTemporaryPasswordRequest(_message.Message):
    __slots__ = ("user_id", "temporary_password", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    TEMPORARY_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    temporary_password: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., temporary_password: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminSetTemporaryPasswordResponse(_message.Message):
    __slots__ = ("user_id", "password_change_required_at", "revoked_sessions")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_CHANGE_REQUIRED_AT_FIELD_NUMBER: _ClassVar[int]
    REVOKED_SESSIONS_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    password_change_required_at: _timestamp_pb2.Timestamp
    revoked_sessions: int
    def __init__(self, user_id: _Optional[str] = ..., password_change_required_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., revoked_sessions: _Optional[int] = ...) -> None: ...

class CompleteRequiredPasswordChangeRequest(_message.Message):
    __slots__ = ("username", "current_password", "new_password", "ip_address", "user_agent")
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    CURRENT_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    NEW_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    username: str
    current_password: str
    new_password: str
    ip_address: str
    user_agent: str
    def __init__(self, username: _Optional[str] = ..., current_password: _Optional[str] = ..., new_password: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ...) -> None: ...

class CompleteRequiredPasswordChangeResponse(_message.Message):
    __slots__ = ("user_id", "changed_at")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CHANGED_AT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    changed_at: _timestamp_pb2.Timestamp
    def __init__(self, user_id: _Optional[str] = ..., changed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class SendOTPRequest(_message.Message):
    __slots__ = ("user_id", "otp_type", "correlation_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    OTP_TYPE_FIELD_NUMBER: _ClassVar[int]
    CORRELATION_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    otp_type: _enums_pb2.OTPType
    correlation_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., otp_type: _Optional[_Union[_enums_pb2.OTPType, str]] = ..., correlation_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class SendOTPResponse(_message.Message):
    __slots__ = ("otp_id", "expires_in_seconds", "cooldown_seconds", "dev_otp_code")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    COOLDOWN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    DEV_OTP_CODE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    expires_in_seconds: int
    cooldown_seconds: int
    dev_otp_code: str
    def __init__(self, otp_id: _Optional[str] = ..., expires_in_seconds: _Optional[int] = ..., cooldown_seconds: _Optional[int] = ..., dev_otp_code: _Optional[str] = ...) -> None: ...

class VerifyOTPRequest(_message.Message):
    __slots__ = ("otp_id", "code")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    code: str
    def __init__(self, otp_id: _Optional[str] = ..., code: _Optional[str] = ...) -> None: ...

class VerifyOTPResponse(_message.Message):
    __slots__ = ("verified", "user_id", "otp_type")
    VERIFIED_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    OTP_TYPE_FIELD_NUMBER: _ClassVar[int]
    verified: bool
    user_id: str
    otp_type: _enums_pb2.OTPType
    def __init__(self, verified: bool = ..., user_id: _Optional[str] = ..., otp_type: _Optional[_Union[_enums_pb2.OTPType, str]] = ...) -> None: ...

class ResendOTPRequest(_message.Message):
    __slots__ = ("original_otp_id", "reason")
    ORIGINAL_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    original_otp_id: str
    reason: str
    def __init__(self, original_otp_id: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class ResendOTPResponse(_message.Message):
    __slots__ = ("otp_id", "expires_in_seconds", "cooldown_seconds", "attempts_remaining")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    COOLDOWN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    ATTEMPTS_REMAINING_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    expires_in_seconds: int
    cooldown_seconds: int
    attempts_remaining: int
    def __init__(self, otp_id: _Optional[str] = ..., expires_in_seconds: _Optional[int] = ..., cooldown_seconds: _Optional[int] = ..., attempts_remaining: _Optional[int] = ...) -> None: ...

class Principal(_message.Message):
    __slots__ = ("principal_id", "subject", "user_id", "service_identity", "tenant_id", "project_id", "scopes", "roles", "provider_id", "auth_method", "expires_at_unix", "account_kind", "domain", "attributes", "username")
    class AttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    PRINCIPAL_ID_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SERVICE_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    SCOPES_FIELD_NUMBER: _ClassVar[int]
    ROLES_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    AUTH_METHOD_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_KIND_FIELD_NUMBER: _ClassVar[int]
    DOMAIN_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    principal_id: str
    subject: str
    user_id: str
    service_identity: str
    tenant_id: str
    project_id: str
    scopes: _containers.RepeatedScalarFieldContainer[str]
    roles: _containers.RepeatedScalarFieldContainer[str]
    provider_id: str
    auth_method: str
    expires_at_unix: int
    account_kind: _enums_pb2.AccountKind
    domain: str
    attributes: _containers.ScalarMap[str, str]
    username: str
    def __init__(self, principal_id: _Optional[str] = ..., subject: _Optional[str] = ..., user_id: _Optional[str] = ..., service_identity: _Optional[str] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., scopes: _Optional[_Iterable[str]] = ..., roles: _Optional[_Iterable[str]] = ..., provider_id: _Optional[str] = ..., auth_method: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., account_kind: _Optional[_Union[_enums_pb2.AccountKind, str]] = ..., domain: _Optional[str] = ..., attributes: _Optional[_Mapping[str, str]] = ..., username: _Optional[str] = ...) -> None: ...

class AuthnRequest(_message.Message):
    __slots__ = ("bearer_token", "session_id", "api_key", "external_provider_id", "external_token", "tenant_hint", "project_hint", "requested_scopes", "attributes", "credential_type", "client_id", "audience", "issuer")
    class AttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    BEARER_TOKEN_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    API_KEY_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_TOKEN_FIELD_NUMBER: _ClassVar[int]
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    PROJECT_HINT_FIELD_NUMBER: _ClassVar[int]
    REQUESTED_SCOPES_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_TYPE_FIELD_NUMBER: _ClassVar[int]
    CLIENT_ID_FIELD_NUMBER: _ClassVar[int]
    AUDIENCE_FIELD_NUMBER: _ClassVar[int]
    ISSUER_FIELD_NUMBER: _ClassVar[int]
    bearer_token: str
    session_id: str
    api_key: str
    external_provider_id: str
    external_token: str
    tenant_hint: str
    project_hint: str
    requested_scopes: _containers.RepeatedScalarFieldContainer[str]
    attributes: _containers.ScalarMap[str, str]
    credential_type: _enums_pb2.AuthCredentialType
    client_id: str
    audience: str
    issuer: str
    def __init__(self, bearer_token: _Optional[str] = ..., session_id: _Optional[str] = ..., api_key: _Optional[str] = ..., external_provider_id: _Optional[str] = ..., external_token: _Optional[str] = ..., tenant_hint: _Optional[str] = ..., project_hint: _Optional[str] = ..., requested_scopes: _Optional[_Iterable[str]] = ..., attributes: _Optional[_Mapping[str, str]] = ..., credential_type: _Optional[_Union[_enums_pb2.AuthCredentialType, str]] = ..., client_id: _Optional[str] = ..., audience: _Optional[str] = ..., issuer: _Optional[str] = ...) -> None: ...

class AuthnResponse(_message.Message):
    __slots__ = ("principal", "session_id", "access_token", "expires_at_unix", "relationship_version", "warnings")
    PRINCIPAL_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    RELATIONSHIP_VERSION_FIELD_NUMBER: _ClassVar[int]
    WARNINGS_FIELD_NUMBER: _ClassVar[int]
    principal: Principal
    session_id: str
    access_token: str
    expires_at_unix: int
    relationship_version: str
    warnings: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, principal: _Optional[_Union[Principal, _Mapping]] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., relationship_version: _Optional[str] = ..., warnings: _Optional[_Iterable[str]] = ...) -> None: ...

class LoginRequest(_message.Message):
    __slots__ = ("username", "password", "device_type", "device_name", "ip_address", "user_agent", "device_id", "mfa_otp_id", "totp_code", "tenant_hint", "project_hint", "access_surface", "recovery_code", "webauthn_challenge_id", "webauthn_assertion_json", "mfa_factor")
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_FIELD_NUMBER: _ClassVar[int]
    DEVICE_TYPE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    TOTP_CODE_FIELD_NUMBER: _ClassVar[int]
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    PROJECT_HINT_FIELD_NUMBER: _ClassVar[int]
    ACCESS_SURFACE_FIELD_NUMBER: _ClassVar[int]
    RECOVERY_CODE_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_ASSERTION_JSON_FIELD_NUMBER: _ClassVar[int]
    MFA_FACTOR_FIELD_NUMBER: _ClassVar[int]
    username: str
    password: str
    device_type: _enums_pb2.DeviceType
    device_name: str
    ip_address: str
    user_agent: str
    device_id: str
    mfa_otp_id: str
    totp_code: str
    tenant_hint: str
    project_hint: str
    access_surface: str
    recovery_code: str
    webauthn_challenge_id: str
    webauthn_assertion_json: str
    mfa_factor: _enums_pb2.AuthFactorKind
    def __init__(self, username: _Optional[str] = ..., password: _Optional[str] = ..., device_type: _Optional[_Union[_enums_pb2.DeviceType, str]] = ..., device_name: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., device_id: _Optional[str] = ..., mfa_otp_id: _Optional[str] = ..., totp_code: _Optional[str] = ..., tenant_hint: _Optional[str] = ..., project_hint: _Optional[str] = ..., access_surface: _Optional[str] = ..., recovery_code: _Optional[str] = ..., webauthn_challenge_id: _Optional[str] = ..., webauthn_assertion_json: _Optional[str] = ..., mfa_factor: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ...) -> None: ...

class LoginResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id", "mfa_factors", "mfa_otp_destination_masked", "mfa_otp_expires_in_seconds")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    MFA_FACTORS_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_DESTINATION_MASKED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_EXPIRES_IN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    mfa_factors: _containers.RepeatedScalarFieldContainer[_enums_pb2.AuthFactorKind]
    mfa_otp_destination_masked: str
    mfa_otp_expires_in_seconds: int
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ..., mfa_factors: _Optional[_Iterable[_Union[_enums_pb2.AuthFactorKind, str]]] = ..., mfa_otp_destination_masked: _Optional[str] = ..., mfa_otp_expires_in_seconds: _Optional[int] = ...) -> None: ...

class RefreshTokenRequest(_message.Message):
    __slots__ = ("refresh_token", "session_id")
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    refresh_token: str
    session_id: str
    def __init__(self, refresh_token: _Optional[str] = ..., session_id: _Optional[str] = ...) -> None: ...

class RefreshTokenResponse(_message.Message):
    __slots__ = ("access_token", "access_token_expires_in", "refresh_token", "refresh_token_expires_in", "session_public_id")
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    access_token: str
    access_token_expires_in: int
    refresh_token: str
    refresh_token_expires_in: int
    session_public_id: str
    def __init__(self, access_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., refresh_token: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ...) -> None: ...

class LogoutRequest(_message.Message):
    __slots__ = ("session_id", "all_sessions", "revoke_reason", "context")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ALL_SESSIONS_FIELD_NUMBER: _ClassVar[int]
    REVOKE_REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    all_sessions: bool
    revoke_reason: str
    context: _types_pb2.RequestContext
    def __init__(self, session_id: _Optional[str] = ..., all_sessions: bool = ..., revoke_reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class LogoutResponse(_message.Message):
    __slots__ = ("sessions_revoked",)
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    sessions_revoked: int
    def __init__(self, sessions_revoked: _Optional[int] = ...) -> None: ...

class ChangePasswordRequest(_message.Message):
    __slots__ = ("user_id", "current_password", "new_password", "otp_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CURRENT_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    NEW_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    current_password: str
    new_password: str
    otp_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., current_password: _Optional[str] = ..., new_password: _Optional[str] = ..., otp_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ChangePasswordResponse(_message.Message):
    __slots__ = ("user_id", "changed_at", "operation_id")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CHANGED_AT_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    changed_at: _timestamp_pb2.Timestamp
    operation_id: str
    def __init__(self, user_id: _Optional[str] = ..., changed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., operation_id: _Optional[str] = ...) -> None: ...

class ValidateTokenRequest(_message.Message):
    __slots__ = ("token", "token_type")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    TOKEN_TYPE_FIELD_NUMBER: _ClassVar[int]
    token: str
    token_type: _enums_pb2.TokenType
    def __init__(self, token: _Optional[str] = ..., token_type: _Optional[_Union[_enums_pb2.TokenType, str]] = ...) -> None: ...

class ValidateTokenResponse(_message.Message):
    __slots__ = ("valid", "user_id", "session_id", "account_kind", "tenant_id", "roles", "expires_at", "access_surface", "device_id", "token_id", "session_type", "principal", "project_id", "scopes", "attributes", "session_public_id", "acr", "amr", "auth_time", "step_up_action")
    class AttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    VALID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_KIND_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    ROLES_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    ACCESS_SURFACE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_TYPE_FIELD_NUMBER: _ClassVar[int]
    PRINCIPAL_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    SCOPES_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    ACR_FIELD_NUMBER: _ClassVar[int]
    AMR_FIELD_NUMBER: _ClassVar[int]
    AUTH_TIME_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_ACTION_FIELD_NUMBER: _ClassVar[int]
    valid: bool
    user_id: str
    session_id: str
    account_kind: _enums_pb2.AccountKind
    tenant_id: str
    roles: _containers.RepeatedScalarFieldContainer[str]
    expires_at: _timestamp_pb2.Timestamp
    access_surface: str
    device_id: str
    token_id: str
    session_type: _enums_pb2.SessionType
    principal: Principal
    project_id: str
    scopes: _containers.RepeatedScalarFieldContainer[str]
    attributes: _containers.ScalarMap[str, str]
    session_public_id: str
    acr: str
    amr: _containers.RepeatedScalarFieldContainer[str]
    auth_time: int
    step_up_action: str
    def __init__(self, valid: bool = ..., user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., account_kind: _Optional[_Union[_enums_pb2.AccountKind, str]] = ..., tenant_id: _Optional[str] = ..., roles: _Optional[_Iterable[str]] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., access_surface: _Optional[str] = ..., device_id: _Optional[str] = ..., token_id: _Optional[str] = ..., session_type: _Optional[_Union[_enums_pb2.SessionType, str]] = ..., principal: _Optional[_Union[Principal, _Mapping]] = ..., project_id: _Optional[str] = ..., scopes: _Optional[_Iterable[str]] = ..., attributes: _Optional[_Mapping[str, str]] = ..., session_public_id: _Optional[str] = ..., acr: _Optional[str] = ..., amr: _Optional[_Iterable[str]] = ..., auth_time: _Optional[int] = ..., step_up_action: _Optional[str] = ...) -> None: ...

class CreateSessionRequest(_message.Message):
    __slots__ = ("principal", "ttl_seconds", "client_fingerprint")
    PRINCIPAL_FIELD_NUMBER: _ClassVar[int]
    TTL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    CLIENT_FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    principal: Principal
    ttl_seconds: int
    client_fingerprint: str
    def __init__(self, principal: _Optional[_Union[Principal, _Mapping]] = ..., ttl_seconds: _Optional[int] = ..., client_fingerprint: _Optional[str] = ...) -> None: ...

class CreateSessionResponse(_message.Message):
    __slots__ = ("session_id", "expires_at_unix")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    expires_at_unix: int
    def __init__(self, session_id: _Optional[str] = ..., expires_at_unix: _Optional[int] = ...) -> None: ...

class RefreshSessionRequest(_message.Message):
    __slots__ = ("session_id", "ttl_seconds")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    TTL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    ttl_seconds: int
    def __init__(self, session_id: _Optional[str] = ..., ttl_seconds: _Optional[int] = ...) -> None: ...

class RefreshSessionResponse(_message.Message):
    __slots__ = ("expires_at_unix", "active")
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_FIELD_NUMBER: _ClassVar[int]
    expires_at_unix: int
    active: bool
    def __init__(self, expires_at_unix: _Optional[int] = ..., active: bool = ...) -> None: ...

class GetSessionRequest(_message.Message):
    __slots__ = ("session_id",)
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    def __init__(self, session_id: _Optional[str] = ...) -> None: ...

class GetSessionResponse(_message.Message):
    __slots__ = ("session",)
    SESSION_FIELD_NUMBER: _ClassVar[int]
    session: _session_pb2.Session
    def __init__(self, session: _Optional[_Union[_session_pb2.Session, _Mapping]] = ...) -> None: ...

class ListSessionsRequest(_message.Message):
    __slots__ = ("user_id", "active_only", "page")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_ONLY_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    active_only: bool
    page: _dto_pb2.PageRequest
    def __init__(self, user_id: _Optional[str] = ..., active_only: bool = ..., page: _Optional[_Union[_dto_pb2.PageRequest, _Mapping]] = ...) -> None: ...

class ListSessionsResponse(_message.Message):
    __slots__ = ("sessions", "page")
    SESSIONS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    sessions: _containers.RepeatedCompositeFieldContainer[_session_pb2.Session]
    page: _dto_pb2.PageResponse
    def __init__(self, sessions: _Optional[_Iterable[_Union[_session_pb2.Session, _Mapping]]] = ..., page: _Optional[_Union[_dto_pb2.PageResponse, _Mapping]] = ...) -> None: ...

class RevokeSessionRequest(_message.Message):
    __slots__ = ("session_id", "revoke_reason", "context", "principal_id", "all_for_principal")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    REVOKE_REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    PRINCIPAL_ID_FIELD_NUMBER: _ClassVar[int]
    ALL_FOR_PRINCIPAL_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    revoke_reason: str
    context: _types_pb2.RequestContext
    principal_id: str
    all_for_principal: bool
    def __init__(self, session_id: _Optional[str] = ..., revoke_reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., principal_id: _Optional[str] = ..., all_for_principal: bool = ...) -> None: ...

class RevokeSessionResponse(_message.Message):
    __slots__ = ("session_id", "revoked_at", "operation_id", "revoked_count")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    REVOKED_AT_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    REVOKED_COUNT_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    revoked_at: _timestamp_pb2.Timestamp
    operation_id: str
    revoked_count: int
    def __init__(self, session_id: _Optional[str] = ..., revoked_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., operation_id: _Optional[str] = ..., revoked_count: _Optional[int] = ...) -> None: ...

class ValidateCSRFRequest(_message.Message):
    __slots__ = ("session_id", "csrf_token")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    csrf_token: str
    def __init__(self, session_id: _Optional[str] = ..., csrf_token: _Optional[str] = ...) -> None: ...

class ValidateCSRFResponse(_message.Message):
    __slots__ = ("valid",)
    VALID_FIELD_NUMBER: _ClassVar[int]
    valid: bool
    def __init__(self, valid: bool = ...) -> None: ...

class EnrollMFARequest(_message.Message):
    __slots__ = ("user_id", "mfa_type", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    MFA_TYPE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    mfa_type: _enums_pb2.AuthFactorKind
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., mfa_type: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class EnrollMFAResponse(_message.Message):
    __slots__ = ("totp_secret", "totp_qr_uri", "verify_otp_id")
    TOTP_SECRET_FIELD_NUMBER: _ClassVar[int]
    TOTP_QR_URI_FIELD_NUMBER: _ClassVar[int]
    VERIFY_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    totp_secret: str
    totp_qr_uri: str
    verify_otp_id: str
    def __init__(self, totp_secret: _Optional[str] = ..., totp_qr_uri: _Optional[str] = ..., verify_otp_id: _Optional[str] = ...) -> None: ...

class ConfirmMFAEnrollmentRequest(_message.Message):
    __slots__ = ("user_id", "otp_id", "code", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    otp_id: str
    code: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., otp_id: _Optional[str] = ..., code: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ConfirmMFAEnrollmentResponse(_message.Message):
    __slots__ = ("enrolled",)
    ENROLLED_FIELD_NUMBER: _ClassVar[int]
    enrolled: bool
    def __init__(self, enrolled: bool = ...) -> None: ...

class GenerateRecoveryCodesRequest(_message.Message):
    __slots__ = ("user_id", "count", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    count: int
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., count: _Optional[int] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GenerateRecoveryCodesResponse(_message.Message):
    __slots__ = ("codes", "generated")
    CODES_FIELD_NUMBER: _ClassVar[int]
    GENERATED_FIELD_NUMBER: _ClassVar[int]
    codes: _containers.RepeatedScalarFieldContainer[str]
    generated: int
    def __init__(self, codes: _Optional[_Iterable[str]] = ..., generated: _Optional[int] = ...) -> None: ...

class PutMfaPolicyRequest(_message.Message):
    __slots__ = ("tenant_id", "require_mfa", "context", "allow_sms")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUIRE_MFA_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    ALLOW_SMS_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    require_mfa: bool
    context: _types_pb2.RequestContext
    allow_sms: bool
    def __init__(self, tenant_id: _Optional[str] = ..., require_mfa: bool = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., allow_sms: bool = ...) -> None: ...

class PutMfaPolicyResponse(_message.Message):
    __slots__ = ("tenant_id", "require_mfa", "allow_sms")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUIRE_MFA_FIELD_NUMBER: _ClassVar[int]
    ALLOW_SMS_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    require_mfa: bool
    allow_sms: bool
    def __init__(self, tenant_id: _Optional[str] = ..., require_mfa: bool = ..., allow_sms: bool = ...) -> None: ...

class GetMfaPolicyRequest(_message.Message):
    __slots__ = ("tenant_id", "context")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    context: _types_pb2.RequestContext
    def __init__(self, tenant_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GetMfaPolicyResponse(_message.Message):
    __slots__ = ("tenant_id", "require_mfa", "allow_sms")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUIRE_MFA_FIELD_NUMBER: _ClassVar[int]
    ALLOW_SMS_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    require_mfa: bool
    allow_sms: bool
    def __init__(self, tenant_id: _Optional[str] = ..., require_mfa: bool = ..., allow_sms: bool = ...) -> None: ...

class ForgotPasswordRequest(_message.Message):
    __slots__ = ("identifier", "context")
    IDENTIFIER_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    identifier: str
    context: _types_pb2.RequestContext
    def __init__(self, identifier: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ForgotPasswordResponse(_message.Message):
    __slots__ = ("otp_id", "dev_otp_code")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    DEV_OTP_CODE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    dev_otp_code: str
    def __init__(self, otp_id: _Optional[str] = ..., dev_otp_code: _Optional[str] = ...) -> None: ...

class ResetPasswordRequest(_message.Message):
    __slots__ = ("otp_id", "code", "new_password", "context")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    NEW_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    code: str
    new_password: str
    context: _types_pb2.RequestContext
    def __init__(self, otp_id: _Optional[str] = ..., code: _Optional[str] = ..., new_password: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ResetPasswordResponse(_message.Message):
    __slots__ = ("user_id", "changed_at_unix")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CHANGED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    changed_at_unix: int
    def __init__(self, user_id: _Optional[str] = ..., changed_at_unix: _Optional[int] = ...) -> None: ...

class IntrospectTokenRequest(_message.Message):
    __slots__ = ("token", "context")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    token: str
    context: _types_pb2.RequestContext
    def __init__(self, token: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class IntrospectTokenResponse(_message.Message):
    __slots__ = ("active", "subject", "tenant_id", "service_identity", "scopes", "expires_at_unix", "key_id", "token_type", "session_id", "revocation_reason")
    ACTIVE_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    SERVICE_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    SCOPES_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    KEY_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_TYPE_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    REVOCATION_REASON_FIELD_NUMBER: _ClassVar[int]
    active: bool
    subject: str
    tenant_id: str
    service_identity: str
    scopes: _containers.RepeatedScalarFieldContainer[str]
    expires_at_unix: int
    key_id: str
    token_type: str
    session_id: str
    revocation_reason: str
    def __init__(self, active: bool = ..., subject: _Optional[str] = ..., tenant_id: _Optional[str] = ..., service_identity: _Optional[str] = ..., scopes: _Optional[_Iterable[str]] = ..., expires_at_unix: _Optional[int] = ..., key_id: _Optional[str] = ..., token_type: _Optional[str] = ..., session_id: _Optional[str] = ..., revocation_reason: _Optional[str] = ...) -> None: ...

class GetJwksRequest(_message.Message):
    __slots__ = ("context",)
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    context: _types_pb2.RequestContext
    def __init__(self, context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GetJwksResponse(_message.Message):
    __slots__ = ("jwks_json",)
    JWKS_JSON_FIELD_NUMBER: _ClassVar[int]
    jwks_json: str
    def __init__(self, jwks_json: _Optional[str] = ...) -> None: ...

class SendPhoneVerificationRequest(_message.Message):
    __slots__ = ("user_id", "phone", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    PHONE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    phone: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., phone: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class SendPhoneVerificationResponse(_message.Message):
    __slots__ = ("otp_id", "dev_otp_code")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    DEV_OTP_CODE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    dev_otp_code: str
    def __init__(self, otp_id: _Optional[str] = ..., dev_otp_code: _Optional[str] = ...) -> None: ...

class StartWebAuthnRegistrationRequest(_message.Message):
    __slots__ = ("user_id", "label", "tenant_id", "project_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    label: str
    tenant_id: str
    project_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., label: _Optional[str] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class StartWebAuthnRegistrationResponse(_message.Message):
    __slots__ = ("challenge_id", "public_key_credential_creation_options_json", "expires_at_unix")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_KEY_CREDENTIAL_CREATION_OPTIONS_JSON_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    public_key_credential_creation_options_json: str
    expires_at_unix: int
    def __init__(self, challenge_id: _Optional[str] = ..., public_key_credential_creation_options_json: _Optional[str] = ..., expires_at_unix: _Optional[int] = ...) -> None: ...

class FinishWebAuthnRegistrationRequest(_message.Message):
    __slots__ = ("challenge_id", "public_key_credential_json", "label", "context")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_KEY_CREDENTIAL_JSON_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    public_key_credential_json: str
    label: str
    context: _types_pb2.RequestContext
    def __init__(self, challenge_id: _Optional[str] = ..., public_key_credential_json: _Optional[str] = ..., label: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class FinishWebAuthnRegistrationResponse(_message.Message):
    __slots__ = ("registered", "credential_id", "user_id")
    REGISTERED_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    registered: bool
    credential_id: str
    user_id: str
    def __init__(self, registered: bool = ..., credential_id: _Optional[str] = ..., user_id: _Optional[str] = ...) -> None: ...

class StartWebAuthnAuthenticationRequest(_message.Message):
    __slots__ = ("user_id", "tenant_id", "project_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    tenant_id: str
    project_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class StartWebAuthnAuthenticationResponse(_message.Message):
    __slots__ = ("challenge_id", "public_key_credential_request_options_json", "expires_at_unix")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_KEY_CREDENTIAL_REQUEST_OPTIONS_JSON_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    public_key_credential_request_options_json: str
    expires_at_unix: int
    def __init__(self, challenge_id: _Optional[str] = ..., public_key_credential_request_options_json: _Optional[str] = ..., expires_at_unix: _Optional[int] = ...) -> None: ...

class FinishWebAuthnAuthenticationRequest(_message.Message):
    __slots__ = ("challenge_id", "public_key_credential_json", "context", "device_name", "ip_address", "user_agent", "device_id")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_KEY_CREDENTIAL_JSON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    public_key_credential_json: str
    context: _types_pb2.RequestContext
    device_name: str
    ip_address: str
    user_agent: str
    device_id: str
    def __init__(self, challenge_id: _Optional[str] = ..., public_key_credential_json: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., device_name: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., device_id: _Optional[str] = ...) -> None: ...

class FinishWebAuthnAuthenticationResponse(_message.Message):
    __slots__ = ("principal", "session_id", "access_token", "expires_at_unix", "credential_id", "refresh_token", "access_token_expires_in", "refresh_token_expires_in", "session_token", "csrf_token", "session_public_id", "user_id")
    PRINCIPAL_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    principal: Principal
    session_id: str
    access_token: str
    expires_at_unix: int
    credential_id: str
    refresh_token: str
    access_token_expires_in: int
    refresh_token_expires_in: int
    session_token: str
    csrf_token: str
    session_public_id: str
    user_id: str
    def __init__(self, principal: _Optional[_Union[Principal, _Mapping]] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., credential_id: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., refresh_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., session_public_id: _Optional[str] = ..., user_id: _Optional[str] = ...) -> None: ...

class ListDevicesRequest(_message.Message):
    __slots__ = ("user_id", "page", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    page: _dto_pb2.PageRequest
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., page: _Optional[_Union[_dto_pb2.PageRequest, _Mapping]] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ListDevicesResponse(_message.Message):
    __slots__ = ("devices", "page")
    DEVICES_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    devices: _containers.RepeatedCompositeFieldContainer[_device_pb2.Device]
    page: _dto_pb2.PageResponse
    def __init__(self, devices: _Optional[_Iterable[_Union[_device_pb2.Device, _Mapping]]] = ..., page: _Optional[_Union[_dto_pb2.PageResponse, _Mapping]] = ...) -> None: ...

class RevokeDeviceRequest(_message.Message):
    __slots__ = ("device_id", "reason", "context")
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    device_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, device_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class RevokeDeviceResponse(_message.Message):
    __slots__ = ("revoked", "device_id", "sessions_revoked")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    device_id: str
    sessions_revoked: int
    def __init__(self, revoked: bool = ..., device_id: _Optional[str] = ..., sessions_revoked: _Optional[int] = ...) -> None: ...

class AdminRevokeSessionRequest(_message.Message):
    __slots__ = ("user_id", "session_id", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminRevokeSessionResponse(_message.Message):
    __slots__ = ("revoked", "sessions_revoked")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    sessions_revoked: int
    def __init__(self, revoked: bool = ..., sessions_revoked: _Optional[int] = ...) -> None: ...

class AdminRevokeAllUserSessionsRequest(_message.Message):
    __slots__ = ("user_id", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminRevokeAllUserSessionsResponse(_message.Message):
    __slots__ = ("sessions_revoked",)
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    sessions_revoked: int
    def __init__(self, sessions_revoked: _Optional[int] = ...) -> None: ...

class AdminRevokeAllTenantSessionsRequest(_message.Message):
    __slots__ = ("tenant_id", "reason", "context")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, tenant_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminRevokeAllTenantSessionsResponse(_message.Message):
    __slots__ = ("sessions_revoked",)
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    sessions_revoked: int
    def __init__(self, sessions_revoked: _Optional[int] = ...) -> None: ...

class EmergencyRevokeRequest(_message.Message):
    __slots__ = ("signing_key_id", "token_family_id", "tenant_id", "principal_id", "reason", "context")
    SIGNING_KEY_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FAMILY_ID_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PRINCIPAL_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    signing_key_id: str
    token_family_id: str
    tenant_id: str
    principal_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, signing_key_id: _Optional[str] = ..., token_family_id: _Optional[str] = ..., tenant_id: _Optional[str] = ..., principal_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class EmergencyRevokeResponse(_message.Message):
    __slots__ = ("families_revoked", "sessions_revoked", "keys_compromised", "operation_id")
    FAMILIES_REVOKED_FIELD_NUMBER: _ClassVar[int]
    SESSIONS_REVOKED_FIELD_NUMBER: _ClassVar[int]
    KEYS_COMPROMISED_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    families_revoked: int
    sessions_revoked: int
    keys_compromised: int
    operation_id: str
    def __init__(self, families_revoked: _Optional[int] = ..., sessions_revoked: _Optional[int] = ..., keys_compromised: _Optional[int] = ..., operation_id: _Optional[str] = ...) -> None: ...

class IssueMfaChallengeRequest(_message.Message):
    __slots__ = ("user_id", "factor_kind", "purpose", "device_fingerprint", "ip_address", "context", "action")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    FACTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    PURPOSE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    factor_kind: _enums_pb2.AuthFactorKind
    purpose: _enums_pb2.MfaChallengePurpose
    device_fingerprint: str
    ip_address: str
    context: _types_pb2.RequestContext
    action: str
    def __init__(self, user_id: _Optional[str] = ..., factor_kind: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., purpose: _Optional[_Union[_enums_pb2.MfaChallengePurpose, str]] = ..., device_fingerprint: _Optional[str] = ..., ip_address: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., action: _Optional[str] = ...) -> None: ...

class IssueMfaChallengeResponse(_message.Message):
    __slots__ = ("challenge_id", "expires_at_unix", "factor_kind", "webauthn_options_json", "otp_destination_masked")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    FACTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_OPTIONS_JSON_FIELD_NUMBER: _ClassVar[int]
    OTP_DESTINATION_MASKED_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    expires_at_unix: int
    factor_kind: _enums_pb2.AuthFactorKind
    webauthn_options_json: str
    otp_destination_masked: str
    def __init__(self, challenge_id: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., factor_kind: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., webauthn_options_json: _Optional[str] = ..., otp_destination_masked: _Optional[str] = ...) -> None: ...

class VerifyMfaChallengeRequest(_message.Message):
    __slots__ = ("challenge_id", "code", "device_fingerprint", "context", "webauthn_assertion_json")
    CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_ASSERTION_JSON_FIELD_NUMBER: _ClassVar[int]
    challenge_id: str
    code: str
    device_fingerprint: str
    context: _types_pb2.RequestContext
    webauthn_assertion_json: str
    def __init__(self, challenge_id: _Optional[str] = ..., code: _Optional[str] = ..., device_fingerprint: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., webauthn_assertion_json: _Optional[str] = ...) -> None: ...

class VerifyMfaChallengeResponse(_message.Message):
    __slots__ = ("verified", "user_id", "step_up_token", "step_up_expires_at_unix", "acr", "amr")
    VERIFIED_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_TOKEN_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    ACR_FIELD_NUMBER: _ClassVar[int]
    AMR_FIELD_NUMBER: _ClassVar[int]
    verified: bool
    user_id: str
    step_up_token: str
    step_up_expires_at_unix: int
    acr: str
    amr: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, verified: bool = ..., user_id: _Optional[str] = ..., step_up_token: _Optional[str] = ..., step_up_expires_at_unix: _Optional[int] = ..., acr: _Optional[str] = ..., amr: _Optional[_Iterable[str]] = ...) -> None: ...

class MfaFactorSummary(_message.Message):
    __slots__ = ("factor_kind", "enabled", "label")
    FACTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    ENABLED_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    factor_kind: _enums_pb2.AuthFactorKind
    enabled: bool
    label: str
    def __init__(self, factor_kind: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., enabled: bool = ..., label: _Optional[str] = ...) -> None: ...

class ListMfaFactorsRequest(_message.Message):
    __slots__ = ("user_id", "context", "page_size", "page_token")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    context: _types_pb2.RequestContext
    page_size: int
    page_token: str
    def __init__(self, user_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListMfaFactorsResponse(_message.Message):
    __slots__ = ("factors", "next_page_token")
    FACTORS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    factors: _containers.RepeatedCompositeFieldContainer[MfaFactorSummary]
    next_page_token: str
    def __init__(self, factors: _Optional[_Iterable[_Union[MfaFactorSummary, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class DisableMfaFactorRequest(_message.Message):
    __slots__ = ("user_id", "factor_kind", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    FACTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    factor_kind: _enums_pb2.AuthFactorKind
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., factor_kind: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class DisableMfaFactorResponse(_message.Message):
    __slots__ = ("disabled",)
    DISABLED_FIELD_NUMBER: _ClassVar[int]
    disabled: bool
    def __init__(self, disabled: bool = ...) -> None: ...

class RenamePasskeyRequest(_message.Message):
    __slots__ = ("user_id", "credential_id", "new_label", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_ID_FIELD_NUMBER: _ClassVar[int]
    NEW_LABEL_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    credential_id: str
    new_label: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., credential_id: _Optional[str] = ..., new_label: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class RenamePasskeyResponse(_message.Message):
    __slots__ = ("renamed",)
    RENAMED_FIELD_NUMBER: _ClassVar[int]
    renamed: bool
    def __init__(self, renamed: bool = ...) -> None: ...

class RevokeRecoveryCodesRequest(_message.Message):
    __slots__ = ("user_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class RevokeRecoveryCodesResponse(_message.Message):
    __slots__ = ("revoked_count",)
    REVOKED_COUNT_FIELD_NUMBER: _ClassVar[int]
    revoked_count: int
    def __init__(self, revoked_count: _Optional[int] = ...) -> None: ...

class AdminResetMfaRequest(_message.Message):
    __slots__ = ("user_id", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminResetMfaResponse(_message.Message):
    __slots__ = ("reset",)
    RESET_FIELD_NUMBER: _ClassVar[int]
    reset: bool
    def __init__(self, reset: bool = ...) -> None: ...

class WebAuthnCredentialSummary(_message.Message):
    __slots__ = ("credential_id", "label", "created_at_unix", "last_used_at_unix")
    CREDENTIAL_ID_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    LAST_USED_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    credential_id: str
    label: str
    created_at_unix: int
    last_used_at_unix: int
    def __init__(self, credential_id: _Optional[str] = ..., label: _Optional[str] = ..., created_at_unix: _Optional[int] = ..., last_used_at_unix: _Optional[int] = ...) -> None: ...

class ListWebAuthnCredentialsRequest(_message.Message):
    __slots__ = ("user_id", "context", "page_size", "page_token")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    context: _types_pb2.RequestContext
    page_size: int
    page_token: str
    def __init__(self, user_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListWebAuthnCredentialsResponse(_message.Message):
    __slots__ = ("credentials", "next_page_token")
    CREDENTIALS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    credentials: _containers.RepeatedCompositeFieldContainer[WebAuthnCredentialSummary]
    next_page_token: str
    def __init__(self, credentials: _Optional[_Iterable[_Union[WebAuthnCredentialSummary, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class DeleteWebAuthnCredentialRequest(_message.Message):
    __slots__ = ("user_id", "credential_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    credential_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., credential_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class DeleteWebAuthnCredentialResponse(_message.Message):
    __slots__ = ("deleted",)
    DELETED_FIELD_NUMBER: _ClassVar[int]
    deleted: bool
    def __init__(self, deleted: bool = ...) -> None: ...

class PutTenantAuthPolicyRequest(_message.Message):
    __slots__ = ("tenant_id", "password_required", "passwordless_channels", "magic_link_base_url", "step_up_rules_json", "expected_revision", "context", "device_sign_in_enabled", "pin_min_length", "pin_max_attempts")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    PASSWORDLESS_CHANNELS_FIELD_NUMBER: _ClassVar[int]
    MAGIC_LINK_BASE_URL_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_RULES_JSON_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    DEVICE_SIGN_IN_ENABLED_FIELD_NUMBER: _ClassVar[int]
    PIN_MIN_LENGTH_FIELD_NUMBER: _ClassVar[int]
    PIN_MAX_ATTEMPTS_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    password_required: bool
    passwordless_channels: _containers.RepeatedScalarFieldContainer[str]
    magic_link_base_url: str
    step_up_rules_json: str
    expected_revision: int
    context: _types_pb2.RequestContext
    device_sign_in_enabled: bool
    pin_min_length: int
    pin_max_attempts: int
    def __init__(self, tenant_id: _Optional[str] = ..., password_required: bool = ..., passwordless_channels: _Optional[_Iterable[str]] = ..., magic_link_base_url: _Optional[str] = ..., step_up_rules_json: _Optional[str] = ..., expected_revision: _Optional[int] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ..., device_sign_in_enabled: bool = ..., pin_min_length: _Optional[int] = ..., pin_max_attempts: _Optional[int] = ...) -> None: ...

class PutTenantAuthPolicyResponse(_message.Message):
    __slots__ = ("policy",)
    POLICY_FIELD_NUMBER: _ClassVar[int]
    policy: _tenant_auth_policy_pb2.TenantAuthPolicy
    def __init__(self, policy: _Optional[_Union[_tenant_auth_policy_pb2.TenantAuthPolicy, _Mapping]] = ...) -> None: ...

class GetTenantAuthPolicyRequest(_message.Message):
    __slots__ = ("tenant_id", "context")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    context: _types_pb2.RequestContext
    def __init__(self, tenant_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GetTenantAuthPolicyResponse(_message.Message):
    __slots__ = ("policy", "is_default")
    POLICY_FIELD_NUMBER: _ClassVar[int]
    IS_DEFAULT_FIELD_NUMBER: _ClassVar[int]
    policy: _tenant_auth_policy_pb2.TenantAuthPolicy
    is_default: bool
    def __init__(self, policy: _Optional[_Union[_tenant_auth_policy_pb2.TenantAuthPolicy, _Mapping]] = ..., is_default: bool = ...) -> None: ...

class SendLoginOtpRequest(_message.Message):
    __slots__ = ("tenant_hint", "channel", "address", "project_hint", "magic_link", "context")
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    PROJECT_HINT_FIELD_NUMBER: _ClassVar[int]
    MAGIC_LINK_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    tenant_hint: str
    channel: str
    address: str
    project_hint: str
    magic_link: bool
    context: _types_pb2.RequestContext
    def __init__(self, tenant_hint: _Optional[str] = ..., channel: _Optional[str] = ..., address: _Optional[str] = ..., project_hint: _Optional[str] = ..., magic_link: bool = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class SendLoginOtpResponse(_message.Message):
    __slots__ = ("otp_id", "expires_at_unix", "dev_otp_code")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    DEV_OTP_CODE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    expires_at_unix: int
    dev_otp_code: str
    def __init__(self, otp_id: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., dev_otp_code: _Optional[str] = ...) -> None: ...

class LoginWithOtpRequest(_message.Message):
    __slots__ = ("otp_id", "code", "device_type", "device_name", "device_id", "ip_address", "user_agent", "access_surface")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_TYPE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    ACCESS_SURFACE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    code: str
    device_type: _enums_pb2.DeviceType
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    access_surface: str
    def __init__(self, otp_id: _Optional[str] = ..., code: _Optional[str] = ..., device_type: _Optional[_Union[_enums_pb2.DeviceType, str]] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., access_surface: _Optional[str] = ...) -> None: ...

class LoginWithOtpResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ...) -> None: ...

class StartOidcLoginRequest(_message.Message):
    __slots__ = ("tenant_hint", "provider_id", "redirect_uri", "invitation_id", "login_hint")
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    REDIRECT_URI_FIELD_NUMBER: _ClassVar[int]
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    LOGIN_HINT_FIELD_NUMBER: _ClassVar[int]
    tenant_hint: str
    provider_id: str
    redirect_uri: str
    invitation_id: str
    login_hint: str
    def __init__(self, tenant_hint: _Optional[str] = ..., provider_id: _Optional[str] = ..., redirect_uri: _Optional[str] = ..., invitation_id: _Optional[str] = ..., login_hint: _Optional[str] = ...) -> None: ...

class StartOidcLoginResponse(_message.Message):
    __slots__ = ("authorization_url", "state", "expires_at_unix")
    AUTHORIZATION_URL_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    authorization_url: str
    state: str
    expires_at_unix: int
    def __init__(self, authorization_url: _Optional[str] = ..., state: _Optional[str] = ..., expires_at_unix: _Optional[int] = ...) -> None: ...

class FinishOidcLoginRequest(_message.Message):
    __slots__ = ("state", "code", "device_type", "device_name", "device_id", "ip_address", "user_agent", "access_surface")
    STATE_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_TYPE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    ACCESS_SURFACE_FIELD_NUMBER: _ClassVar[int]
    state: str
    code: str
    device_type: _enums_pb2.DeviceType
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    access_surface: str
    def __init__(self, state: _Optional[str] = ..., code: _Optional[str] = ..., device_type: _Optional[_Union[_enums_pb2.DeviceType, str]] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., access_surface: _Optional[str] = ...) -> None: ...

class FinishOidcLoginResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id", "provisioned")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    PROVISIONED_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    provisioned: bool
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ..., provisioned: bool = ...) -> None: ...

class LoginWithOidcIdTokenRequest(_message.Message):
    __slots__ = ("tenant_hint", "provider_id", "id_token", "nonce", "device_type", "device_name", "device_id", "ip_address", "user_agent", "access_surface")
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    ID_TOKEN_FIELD_NUMBER: _ClassVar[int]
    NONCE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_TYPE_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    ACCESS_SURFACE_FIELD_NUMBER: _ClassVar[int]
    tenant_hint: str
    provider_id: str
    id_token: str
    nonce: str
    device_type: _enums_pb2.DeviceType
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    access_surface: str
    def __init__(self, tenant_hint: _Optional[str] = ..., provider_id: _Optional[str] = ..., id_token: _Optional[str] = ..., nonce: _Optional[str] = ..., device_type: _Optional[_Union[_enums_pb2.DeviceType, str]] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., access_surface: _Optional[str] = ...) -> None: ...

class LoginWithOidcIdTokenResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id", "provisioned")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    PROVISIONED_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    provisioned: bool
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ..., provisioned: bool = ...) -> None: ...

class InvitationInfo(_message.Message):
    __slots__ = ("invitation_id", "tenant_id", "project_id", "channel", "address", "idp_provider_id", "roles", "full_name", "status", "expires_at", "created_by", "accepted_user_id", "accepted_at", "send_count", "last_sent_at", "revision", "created_at", "updated_at", "locale")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    IDP_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    ROLES_FIELD_NUMBER: _ClassVar[int]
    FULL_NAME_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    CREATED_BY_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_USER_ID_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    SEND_COUNT_FIELD_NUMBER: _ClassVar[int]
    LAST_SENT_AT_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    LOCALE_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    tenant_id: str
    project_id: str
    channel: str
    address: str
    idp_provider_id: str
    roles: _containers.RepeatedScalarFieldContainer[str]
    full_name: str
    status: str
    expires_at: _timestamp_pb2.Timestamp
    created_by: str
    accepted_user_id: str
    accepted_at: _timestamp_pb2.Timestamp
    send_count: int
    last_sent_at: _timestamp_pb2.Timestamp
    revision: int
    created_at: _timestamp_pb2.Timestamp
    updated_at: _timestamp_pb2.Timestamp
    locale: str
    def __init__(self, invitation_id: _Optional[str] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., channel: _Optional[str] = ..., address: _Optional[str] = ..., idp_provider_id: _Optional[str] = ..., roles: _Optional[_Iterable[str]] = ..., full_name: _Optional[str] = ..., status: _Optional[str] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., created_by: _Optional[str] = ..., accepted_user_id: _Optional[str] = ..., accepted_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., send_count: _Optional[int] = ..., last_sent_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., revision: _Optional[int] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., locale: _Optional[str] = ...) -> None: ...

class CreateInvitationRequest(_message.Message):
    __slots__ = ("tenant_id", "project_id", "channel", "address", "idp_provider_id", "roles", "full_name", "expires_in_seconds", "locale")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    IDP_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    ROLES_FIELD_NUMBER: _ClassVar[int]
    FULL_NAME_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    LOCALE_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    project_id: str
    channel: str
    address: str
    idp_provider_id: str
    roles: _containers.RepeatedScalarFieldContainer[str]
    full_name: str
    expires_in_seconds: int
    locale: str
    def __init__(self, tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., channel: _Optional[str] = ..., address: _Optional[str] = ..., idp_provider_id: _Optional[str] = ..., roles: _Optional[_Iterable[str]] = ..., full_name: _Optional[str] = ..., expires_in_seconds: _Optional[int] = ..., locale: _Optional[str] = ...) -> None: ...

class CreateInvitationResponse(_message.Message):
    __slots__ = ("invitation", "accept_token", "accept_link", "delivered")
    INVITATION_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_LINK_FIELD_NUMBER: _ClassVar[int]
    DELIVERED_FIELD_NUMBER: _ClassVar[int]
    invitation: InvitationInfo
    accept_token: str
    accept_link: str
    delivered: bool
    def __init__(self, invitation: _Optional[_Union[InvitationInfo, _Mapping]] = ..., accept_token: _Optional[str] = ..., accept_link: _Optional[str] = ..., delivered: bool = ...) -> None: ...

class ListInvitationsRequest(_message.Message):
    __slots__ = ("tenant_id", "status", "page_size", "page_token")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    status: str
    page_size: int
    page_token: str
    def __init__(self, tenant_id: _Optional[str] = ..., status: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListInvitationsResponse(_message.Message):
    __slots__ = ("invitations", "next_page_token")
    INVITATIONS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    invitations: _containers.RepeatedCompositeFieldContainer[InvitationInfo]
    next_page_token: str
    def __init__(self, invitations: _Optional[_Iterable[_Union[InvitationInfo, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class RevokeInvitationRequest(_message.Message):
    __slots__ = ("invitation_id", "reason")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    reason: str
    def __init__(self, invitation_id: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class RevokeInvitationResponse(_message.Message):
    __slots__ = ("revoked", "invitation")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    INVITATION_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    invitation: InvitationInfo
    def __init__(self, revoked: bool = ..., invitation: _Optional[_Union[InvitationInfo, _Mapping]] = ...) -> None: ...

class ResendInvitationRequest(_message.Message):
    __slots__ = ("invitation_id",)
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    def __init__(self, invitation_id: _Optional[str] = ...) -> None: ...

class ResendInvitationResponse(_message.Message):
    __slots__ = ("invitation", "accept_token", "accept_link", "delivered")
    INVITATION_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_LINK_FIELD_NUMBER: _ClassVar[int]
    DELIVERED_FIELD_NUMBER: _ClassVar[int]
    invitation: InvitationInfo
    accept_token: str
    accept_link: str
    delivered: bool
    def __init__(self, invitation: _Optional[_Union[InvitationInfo, _Mapping]] = ..., accept_token: _Optional[str] = ..., accept_link: _Optional[str] = ..., delivered: bool = ...) -> None: ...

class GetInvitationRequest(_message.Message):
    __slots__ = ("invitation_id", "token")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    token: str
    def __init__(self, invitation_id: _Optional[str] = ..., token: _Optional[str] = ...) -> None: ...

class GetInvitationResponse(_message.Message):
    __slots__ = ("invitation_id", "tenant_name", "channel", "roles", "expires_at", "masked_address", "idp_provider_id", "password_required")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    TENANT_NAME_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    ROLES_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    MASKED_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    IDP_PROVIDER_ID_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    tenant_name: str
    channel: str
    roles: _containers.RepeatedScalarFieldContainer[str]
    expires_at: _timestamp_pb2.Timestamp
    masked_address: str
    idp_provider_id: str
    password_required: bool
    def __init__(self, invitation_id: _Optional[str] = ..., tenant_name: _Optional[str] = ..., channel: _Optional[str] = ..., roles: _Optional[_Iterable[str]] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., masked_address: _Optional[str] = ..., idp_provider_id: _Optional[str] = ..., password_required: bool = ...) -> None: ...

class StartInvitationAcceptanceRequest(_message.Message):
    __slots__ = ("invitation_id", "token", "redirect_uri")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    REDIRECT_URI_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    token: str
    redirect_uri: str
    def __init__(self, invitation_id: _Optional[str] = ..., token: _Optional[str] = ..., redirect_uri: _Optional[str] = ...) -> None: ...

class StartInvitationAcceptanceResponse(_message.Message):
    __slots__ = ("otp_id", "otp_expires_at_unix", "dev_otp_code", "webauthn_challenge_id", "webauthn_options_json", "authorization_url", "oidc_state")
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    OTP_EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    DEV_OTP_CODE_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_OPTIONS_JSON_FIELD_NUMBER: _ClassVar[int]
    AUTHORIZATION_URL_FIELD_NUMBER: _ClassVar[int]
    OIDC_STATE_FIELD_NUMBER: _ClassVar[int]
    otp_id: str
    otp_expires_at_unix: int
    dev_otp_code: str
    webauthn_challenge_id: str
    webauthn_options_json: str
    authorization_url: str
    oidc_state: str
    def __init__(self, otp_id: _Optional[str] = ..., otp_expires_at_unix: _Optional[int] = ..., dev_otp_code: _Optional[str] = ..., webauthn_challenge_id: _Optional[str] = ..., webauthn_options_json: _Optional[str] = ..., authorization_url: _Optional[str] = ..., oidc_state: _Optional[str] = ...) -> None: ...

class AcceptInvitationRequest(_message.Message):
    __slots__ = ("invitation_id", "token", "username", "full_name", "password", "otp_id", "code", "oidc_id_token", "oidc_nonce", "webauthn_challenge_id", "webauthn_attestation_json", "device_name", "device_id", "ip_address", "user_agent", "oidc_state", "oidc_code")
    INVITATION_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    USERNAME_FIELD_NUMBER: _ClassVar[int]
    FULL_NAME_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_FIELD_NUMBER: _ClassVar[int]
    OTP_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    OIDC_ID_TOKEN_FIELD_NUMBER: _ClassVar[int]
    OIDC_NONCE_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_CHALLENGE_ID_FIELD_NUMBER: _ClassVar[int]
    WEBAUTHN_ATTESTATION_JSON_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    OIDC_STATE_FIELD_NUMBER: _ClassVar[int]
    OIDC_CODE_FIELD_NUMBER: _ClassVar[int]
    invitation_id: str
    token: str
    username: str
    full_name: str
    password: str
    otp_id: str
    code: str
    oidc_id_token: str
    oidc_nonce: str
    webauthn_challenge_id: str
    webauthn_attestation_json: str
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    oidc_state: str
    oidc_code: str
    def __init__(self, invitation_id: _Optional[str] = ..., token: _Optional[str] = ..., username: _Optional[str] = ..., full_name: _Optional[str] = ..., password: _Optional[str] = ..., otp_id: _Optional[str] = ..., code: _Optional[str] = ..., oidc_id_token: _Optional[str] = ..., oidc_nonce: _Optional[str] = ..., webauthn_challenge_id: _Optional[str] = ..., webauthn_attestation_json: _Optional[str] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., oidc_state: _Optional[str] = ..., oidc_code: _Optional[str] = ...) -> None: ...

class AcceptInvitationResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ...) -> None: ...

class CheckStepUpRequest(_message.Message):
    __slots__ = ("action", "step_up_token", "context")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    action: str
    step_up_token: str
    context: _types_pb2.RequestContext
    def __init__(self, action: _Optional[str] = ..., step_up_token: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class CheckStepUpResponse(_message.Message):
    __slots__ = ("satisfied", "reason", "acr", "amr", "auth_time", "user_id", "factor_kind", "max_age_seconds")
    SATISFIED_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    ACR_FIELD_NUMBER: _ClassVar[int]
    AMR_FIELD_NUMBER: _ClassVar[int]
    AUTH_TIME_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    FACTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    MAX_AGE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    satisfied: bool
    reason: str
    acr: str
    amr: _containers.RepeatedScalarFieldContainer[str]
    auth_time: int
    user_id: str
    factor_kind: _enums_pb2.AuthFactorKind
    max_age_seconds: int
    def __init__(self, satisfied: bool = ..., reason: _Optional[str] = ..., acr: _Optional[str] = ..., amr: _Optional[_Iterable[str]] = ..., auth_time: _Optional[int] = ..., user_id: _Optional[str] = ..., factor_kind: _Optional[_Union[_enums_pb2.AuthFactorKind, str]] = ..., max_age_seconds: _Optional[int] = ...) -> None: ...

class StartDeviceAuthorizationRequest(_message.Message):
    __slots__ = ("tenant_hint", "project_hint", "client_name", "device_name", "device_id", "ip_address", "user_agent", "context")
    TENANT_HINT_FIELD_NUMBER: _ClassVar[int]
    PROJECT_HINT_FIELD_NUMBER: _ClassVar[int]
    CLIENT_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    tenant_hint: str
    project_hint: str
    client_name: str
    device_name: str
    device_id: str
    ip_address: str
    user_agent: str
    context: _types_pb2.RequestContext
    def __init__(self, tenant_hint: _Optional[str] = ..., project_hint: _Optional[str] = ..., client_name: _Optional[str] = ..., device_name: _Optional[str] = ..., device_id: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class StartDeviceAuthorizationResponse(_message.Message):
    __slots__ = ("device_code", "user_code", "verification_uri", "verification_uri_complete", "expires_in", "expires_at_unix", "interval_seconds")
    DEVICE_CODE_FIELD_NUMBER: _ClassVar[int]
    USER_CODE_FIELD_NUMBER: _ClassVar[int]
    VERIFICATION_URI_FIELD_NUMBER: _ClassVar[int]
    VERIFICATION_URI_COMPLETE_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    device_code: str
    user_code: str
    verification_uri: str
    verification_uri_complete: str
    expires_in: int
    expires_at_unix: int
    interval_seconds: int
    def __init__(self, device_code: _Optional[str] = ..., user_code: _Optional[str] = ..., verification_uri: _Optional[str] = ..., verification_uri_complete: _Optional[str] = ..., expires_in: _Optional[int] = ..., expires_at_unix: _Optional[int] = ..., interval_seconds: _Optional[int] = ...) -> None: ...

class GetDeviceAuthorizationRequest(_message.Message):
    __slots__ = ("user_code", "context")
    USER_CODE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_code: str
    context: _types_pb2.RequestContext
    def __init__(self, user_code: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GetDeviceAuthorizationResponse(_message.Message):
    __slots__ = ("device_authorization_id", "status", "client_name", "device_name", "ip_address", "user_agent", "project_id", "created_at", "expires_at", "step_up_required", "step_up_action")
    DEVICE_AUTHORIZATION_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    CLIENT_NAME_FIELD_NUMBER: _ClassVar[int]
    DEVICE_NAME_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_ACTION_FIELD_NUMBER: _ClassVar[int]
    device_authorization_id: str
    status: _device_authorization_pb2.DeviceAuthorizationStatus
    client_name: str
    device_name: str
    ip_address: str
    user_agent: str
    project_id: str
    created_at: _timestamp_pb2.Timestamp
    expires_at: _timestamp_pb2.Timestamp
    step_up_required: bool
    step_up_action: str
    def __init__(self, device_authorization_id: _Optional[str] = ..., status: _Optional[_Union[_device_authorization_pb2.DeviceAuthorizationStatus, str]] = ..., client_name: _Optional[str] = ..., device_name: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., project_id: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., step_up_required: bool = ..., step_up_action: _Optional[str] = ...) -> None: ...

class ApproveDeviceAuthorizationRequest(_message.Message):
    __slots__ = ("user_code", "step_up_token", "context")
    USER_CODE_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_code: str
    step_up_token: str
    context: _types_pb2.RequestContext
    def __init__(self, user_code: _Optional[str] = ..., step_up_token: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class ApproveDeviceAuthorizationResponse(_message.Message):
    __slots__ = ("device_authorization_id", "status", "decided_at")
    DEVICE_AUTHORIZATION_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    DECIDED_AT_FIELD_NUMBER: _ClassVar[int]
    device_authorization_id: str
    status: _device_authorization_pb2.DeviceAuthorizationStatus
    decided_at: _timestamp_pb2.Timestamp
    def __init__(self, device_authorization_id: _Optional[str] = ..., status: _Optional[_Union[_device_authorization_pb2.DeviceAuthorizationStatus, str]] = ..., decided_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class DenyDeviceAuthorizationRequest(_message.Message):
    __slots__ = ("user_code", "context")
    USER_CODE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_code: str
    context: _types_pb2.RequestContext
    def __init__(self, user_code: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class DenyDeviceAuthorizationResponse(_message.Message):
    __slots__ = ("device_authorization_id", "status", "decided_at")
    DEVICE_AUTHORIZATION_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    DECIDED_AT_FIELD_NUMBER: _ClassVar[int]
    device_authorization_id: str
    status: _device_authorization_pb2.DeviceAuthorizationStatus
    decided_at: _timestamp_pb2.Timestamp
    def __init__(self, device_authorization_id: _Optional[str] = ..., status: _Optional[_Union[_device_authorization_pb2.DeviceAuthorizationStatus, str]] = ..., decided_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class PollDeviceAuthorizationRequest(_message.Message):
    __slots__ = ("device_code", "ip_address", "user_agent", "context")
    DEVICE_CODE_FIELD_NUMBER: _ClassVar[int]
    IP_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    USER_AGENT_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    device_code: str
    ip_address: str
    user_agent: str
    context: _types_pb2.RequestContext
    def __init__(self, device_code: _Optional[str] = ..., ip_address: _Optional[str] = ..., user_agent: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class PollDeviceAuthorizationResponse(_message.Message):
    __slots__ = ("user_id", "session_id", "access_token", "refresh_token", "access_token_expires_in", "session_token", "csrf_token", "mfa_required", "mfa_otp_id", "refresh_token_expires_in", "session_public_id", "status", "interval_seconds")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACCESS_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CSRF_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MFA_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    MFA_OTP_ID_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    session_id: str
    access_token: str
    refresh_token: str
    access_token_expires_in: int
    session_token: str
    csrf_token: str
    mfa_required: bool
    mfa_otp_id: str
    refresh_token_expires_in: int
    session_public_id: str
    status: _device_authorization_pb2.DevicePollStatus
    interval_seconds: int
    def __init__(self, user_id: _Optional[str] = ..., session_id: _Optional[str] = ..., access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., access_token_expires_in: _Optional[int] = ..., session_token: _Optional[str] = ..., csrf_token: _Optional[str] = ..., mfa_required: bool = ..., mfa_otp_id: _Optional[str] = ..., refresh_token_expires_in: _Optional[int] = ..., session_public_id: _Optional[str] = ..., status: _Optional[_Union[_device_authorization_pb2.DevicePollStatus, str]] = ..., interval_seconds: _Optional[int] = ...) -> None: ...

class SetQuickUnlockPinRequest(_message.Message):
    __slots__ = ("pin", "current_password", "step_up_token", "context")
    PIN_FIELD_NUMBER: _ClassVar[int]
    CURRENT_PASSWORD_FIELD_NUMBER: _ClassVar[int]
    STEP_UP_TOKEN_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    pin: str
    current_password: str
    step_up_token: str
    context: _types_pb2.RequestContext
    def __init__(self, pin: _Optional[str] = ..., current_password: _Optional[str] = ..., step_up_token: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class SetQuickUnlockPinResponse(_message.Message):
    __slots__ = ("set_at",)
    SET_AT_FIELD_NUMBER: _ClassVar[int]
    set_at: _timestamp_pb2.Timestamp
    def __init__(self, set_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class VerifyQuickUnlockPinRequest(_message.Message):
    __slots__ = ("pin", "context")
    PIN_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    pin: str
    context: _types_pb2.RequestContext
    def __init__(self, pin: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class VerifyQuickUnlockPinResponse(_message.Message):
    __slots__ = ("unlocked", "session_public_id")
    UNLOCKED_FIELD_NUMBER: _ClassVar[int]
    SESSION_PUBLIC_ID_FIELD_NUMBER: _ClassVar[int]
    unlocked: bool
    session_public_id: str
    def __init__(self, unlocked: bool = ..., session_public_id: _Optional[str] = ...) -> None: ...

class RemoveQuickUnlockPinRequest(_message.Message):
    __slots__ = ("context",)
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    context: _types_pb2.RequestContext
    def __init__(self, context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class RemoveQuickUnlockPinResponse(_message.Message):
    __slots__ = ("removed",)
    REMOVED_FIELD_NUMBER: _ClassVar[int]
    removed: bool
    def __init__(self, removed: bool = ...) -> None: ...

class AdminResetQuickUnlockPinRequest(_message.Message):
    __slots__ = ("user_id", "reason", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    reason: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., reason: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class AdminResetQuickUnlockPinResponse(_message.Message):
    __slots__ = ("user_id", "removed")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    REMOVED_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    removed: bool
    def __init__(self, user_id: _Optional[str] = ..., removed: bool = ...) -> None: ...

class GetQuickUnlockPinStatusRequest(_message.Message):
    __slots__ = ("user_id", "context")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    context: _types_pb2.RequestContext
    def __init__(self, user_id: _Optional[str] = ..., context: _Optional[_Union[_types_pb2.RequestContext, _Mapping]] = ...) -> None: ...

class GetQuickUnlockPinStatusResponse(_message.Message):
    __slots__ = ("user_id", "is_set", "locked", "set_at", "min_length", "max_length", "max_attempts")
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    IS_SET_FIELD_NUMBER: _ClassVar[int]
    LOCKED_FIELD_NUMBER: _ClassVar[int]
    SET_AT_FIELD_NUMBER: _ClassVar[int]
    MIN_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MAX_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MAX_ATTEMPTS_FIELD_NUMBER: _ClassVar[int]
    user_id: str
    is_set: bool
    locked: bool
    set_at: _timestamp_pb2.Timestamp
    min_length: int
    max_length: int
    max_attempts: int
    def __init__(self, user_id: _Optional[str] = ..., is_set: bool = ..., locked: bool = ..., set_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., min_length: _Optional[int] = ..., max_length: _Optional[int] = ..., max_attempts: _Optional[int] = ...) -> None: ...
