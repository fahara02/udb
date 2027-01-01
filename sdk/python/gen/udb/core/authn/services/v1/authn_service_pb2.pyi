import datetime

from google.api import annotations_pb2 as _annotations_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from udb.core.authn.entity.v1 import certificate_binding_pb2 as _certificate_binding_pb2
from udb.core.authn.entity.v1 import service_account_grant_pb2 as _service_account_grant_pb2
from udb.core.authn.entity.v1 import service_account_tenant_membership_pb2 as _service_account_tenant_membership_pb2
from udb.core.authn.services.v1 import core_pb2 as _core_pb2
from udb.core.common.v1 import dto_pb2 as _dto_pb2
from udb.core.common.v1 import security_pb2 as _security_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CreateServiceAccountGrantRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "service_identity", "project_id", "approved_scopes", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SERVICE_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVED_SCOPES_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    service_identity: str
    project_id: str
    approved_scopes: _containers.RepeatedScalarFieldContainer[str]
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., service_identity: _Optional[str] = ..., project_id: _Optional[str] = ..., approved_scopes: _Optional[_Iterable[str]] = ..., reason: _Optional[str] = ...) -> None: ...

class CreateServiceAccountGrantResponse(_message.Message):
    __slots__ = ("grant", "message", "error")
    GRANT_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grant: _service_account_grant_pb2.ServiceAccountGrant
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grant: _Optional[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class GetServiceAccountGrantRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ...) -> None: ...

class GetServiceAccountGrantResponse(_message.Message):
    __slots__ = ("grant", "message", "error")
    GRANT_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grant: _service_account_grant_pb2.ServiceAccountGrant
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grant: _Optional[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ListServiceAccountGrantsRequest(_message.Message):
    __slots__ = ("tenant_id", "page_size", "page_token")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    page_size: int
    page_token: str
    def __init__(self, tenant_id: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListServiceAccountGrantsResponse(_message.Message):
    __slots__ = ("grants", "next_page_token", "message", "error")
    GRANTS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grants: _containers.RepeatedCompositeFieldContainer[_service_account_grant_pb2.ServiceAccountGrant]
    next_page_token: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grants: _Optional[_Iterable[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]]] = ..., next_page_token: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ReplaceServiceAccountGrantRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "approved_scopes", "project_id", "reason", "expected_revision")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVED_SCOPES_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    approved_scopes: _containers.RepeatedScalarFieldContainer[str]
    project_id: str
    reason: str
    expected_revision: int
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., approved_scopes: _Optional[_Iterable[str]] = ..., project_id: _Optional[str] = ..., reason: _Optional[str] = ..., expected_revision: _Optional[int] = ...) -> None: ...

class ReplaceServiceAccountGrantResponse(_message.Message):
    __slots__ = ("grant", "message", "error")
    GRANT_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grant: _service_account_grant_pb2.ServiceAccountGrant
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grant: _Optional[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class RotateServiceAccountIdentityRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "new_service_identity", "expected_revision", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    NEW_SERVICE_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    new_service_identity: str
    expected_revision: int
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., new_service_identity: _Optional[str] = ..., expected_revision: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class RotateServiceAccountIdentityResponse(_message.Message):
    __slots__ = ("grant", "previous_service_identity", "message", "error")
    GRANT_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_SERVICE_IDENTITY_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grant: _service_account_grant_pb2.ServiceAccountGrant
    previous_service_identity: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grant: _Optional[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]] = ..., previous_service_identity: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class TransferServiceAccountGrantRequest(_message.Message):
    __slots__ = ("tenant_id", "from_user_id", "to_user_id", "expected_revision", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    FROM_USER_ID_FIELD_NUMBER: _ClassVar[int]
    TO_USER_ID_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    from_user_id: str
    to_user_id: str
    expected_revision: int
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., from_user_id: _Optional[str] = ..., to_user_id: _Optional[str] = ..., expected_revision: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class TransferServiceAccountGrantResponse(_message.Message):
    __slots__ = ("grant", "previous_user_id", "message", "error")
    GRANT_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_USER_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    grant: _service_account_grant_pb2.ServiceAccountGrant
    previous_user_id: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, grant: _Optional[_Union[_service_account_grant_pb2.ServiceAccountGrant, _Mapping]] = ..., previous_user_id: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class RevokeServiceAccountGrantRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class RevokeServiceAccountGrantResponse(_message.Message):
    __slots__ = ("revoked", "message", "error")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, revoked: bool = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class CreateCertificateBindingRequest(_message.Message):
    __slots__ = ("tenant_id", "user_id", "selector_kind", "selector_value", "scope_subset", "reason", "not_before", "not_after")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    SELECTOR_KIND_FIELD_NUMBER: _ClassVar[int]
    SELECTOR_VALUE_FIELD_NUMBER: _ClassVar[int]
    SCOPE_SUBSET_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    NOT_BEFORE_FIELD_NUMBER: _ClassVar[int]
    NOT_AFTER_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    user_id: str
    selector_kind: str
    selector_value: str
    scope_subset: _containers.RepeatedScalarFieldContainer[str]
    reason: str
    not_before: _timestamp_pb2.Timestamp
    not_after: _timestamp_pb2.Timestamp
    def __init__(self, tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., selector_kind: _Optional[str] = ..., selector_value: _Optional[str] = ..., scope_subset: _Optional[_Iterable[str]] = ..., reason: _Optional[str] = ..., not_before: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., not_after: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class CreateCertificateBindingResponse(_message.Message):
    __slots__ = ("binding", "message", "error")
    BINDING_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    binding: _certificate_binding_pb2.CertificateBinding
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, binding: _Optional[_Union[_certificate_binding_pb2.CertificateBinding, _Mapping]] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ListCertificateBindingsRequest(_message.Message):
    __slots__ = ("tenant_id", "page_size", "page_token")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    page_size: int
    page_token: str
    def __init__(self, tenant_id: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListCertificateBindingsResponse(_message.Message):
    __slots__ = ("bindings", "next_page_token", "message", "error")
    BINDINGS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    bindings: _containers.RepeatedCompositeFieldContainer[_certificate_binding_pb2.CertificateBinding]
    next_page_token: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, bindings: _Optional[_Iterable[_Union[_certificate_binding_pb2.CertificateBinding, _Mapping]]] = ..., next_page_token: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class RevokeCertificateBindingRequest(_message.Message):
    __slots__ = ("tenant_id", "binding_id", "reason")
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    BINDING_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    tenant_id: str
    binding_id: str
    reason: str
    def __init__(self, tenant_id: _Optional[str] = ..., binding_id: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class RevokeCertificateBindingResponse(_message.Message):
    __slots__ = ("revoked", "message", "error")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, revoked: bool = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class CreateServiceAccountTenantMembershipRequest(_message.Message):
    __slots__ = ("target_tenant_id", "user_id", "home_tenant_id", "target_project_id", "approved_scopes", "reason", "expires_at", "replace_active", "every_tenant")
    TARGET_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    HOME_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVED_SCOPES_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    REPLACE_ACTIVE_FIELD_NUMBER: _ClassVar[int]
    EVERY_TENANT_FIELD_NUMBER: _ClassVar[int]
    target_tenant_id: str
    user_id: str
    home_tenant_id: str
    target_project_id: str
    approved_scopes: _containers.RepeatedScalarFieldContainer[str]
    reason: str
    expires_at: _timestamp_pb2.Timestamp
    replace_active: bool
    every_tenant: bool
    def __init__(self, target_tenant_id: _Optional[str] = ..., user_id: _Optional[str] = ..., home_tenant_id: _Optional[str] = ..., target_project_id: _Optional[str] = ..., approved_scopes: _Optional[_Iterable[str]] = ..., reason: _Optional[str] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., replace_active: bool = ..., every_tenant: bool = ...) -> None: ...

class CreateServiceAccountTenantMembershipResponse(_message.Message):
    __slots__ = ("membership", "message", "error", "tenants_applied", "tenants_skipped")
    MEMBERSHIP_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    TENANTS_APPLIED_FIELD_NUMBER: _ClassVar[int]
    TENANTS_SKIPPED_FIELD_NUMBER: _ClassVar[int]
    membership: _service_account_tenant_membership_pb2.ServiceAccountTenantMembership
    message: str
    error: _dto_pb2.ApiError
    tenants_applied: int
    tenants_skipped: int
    def __init__(self, membership: _Optional[_Union[_service_account_tenant_membership_pb2.ServiceAccountTenantMembership, _Mapping]] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ..., tenants_applied: _Optional[int] = ..., tenants_skipped: _Optional[int] = ...) -> None: ...

class ListServiceAccountTenantMembershipsRequest(_message.Message):
    __slots__ = ("target_tenant_id", "page_size", "page_token", "every_tenant")
    TARGET_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    EVERY_TENANT_FIELD_NUMBER: _ClassVar[int]
    target_tenant_id: str
    page_size: int
    page_token: str
    every_tenant: bool
    def __init__(self, target_tenant_id: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ..., every_tenant: bool = ...) -> None: ...

class ListServiceAccountTenantMembershipsResponse(_message.Message):
    __slots__ = ("memberships", "next_page_token", "message", "error")
    MEMBERSHIPS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    memberships: _containers.RepeatedCompositeFieldContainer[_service_account_tenant_membership_pb2.ServiceAccountTenantMembership]
    next_page_token: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, memberships: _Optional[_Iterable[_Union[_service_account_tenant_membership_pb2.ServiceAccountTenantMembership, _Mapping]]] = ..., next_page_token: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ListOwnTenantMembershipsRequest(_message.Message):
    __slots__ = ("page_size", "page_token")
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    page_size: int
    page_token: str
    def __init__(self, page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListOwnTenantMembershipsResponse(_message.Message):
    __slots__ = ("memberships", "next_page_token")
    MEMBERSHIPS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    memberships: _containers.RepeatedCompositeFieldContainer[_service_account_tenant_membership_pb2.ServiceAccountTenantMembership]
    next_page_token: str
    def __init__(self, memberships: _Optional[_Iterable[_Union[_service_account_tenant_membership_pb2.ServiceAccountTenantMembership, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class RevokeServiceAccountTenantMembershipRequest(_message.Message):
    __slots__ = ("target_tenant_id", "membership_id", "reason", "every_tenant")
    TARGET_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    MEMBERSHIP_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    EVERY_TENANT_FIELD_NUMBER: _ClassVar[int]
    target_tenant_id: str
    membership_id: str
    reason: str
    every_tenant: bool
    def __init__(self, target_tenant_id: _Optional[str] = ..., membership_id: _Optional[str] = ..., reason: _Optional[str] = ..., every_tenant: bool = ...) -> None: ...

class RevokeServiceAccountTenantMembershipResponse(_message.Message):
    __slots__ = ("revoked", "message", "error")
    REVOKED_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    revoked: bool
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, revoked: bool = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ExchangeServiceTokenForTenantRequest(_message.Message):
    __slots__ = ("target_tenant_id", "target_project_id", "requested_scopes")
    TARGET_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUESTED_SCOPES_FIELD_NUMBER: _ClassVar[int]
    target_tenant_id: str
    target_project_id: str
    requested_scopes: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, target_tenant_id: _Optional[str] = ..., target_project_id: _Optional[str] = ..., requested_scopes: _Optional[_Iterable[str]] = ...) -> None: ...

class ExchangeServiceTokenForTenantResponse(_message.Message):
    __slots__ = ("access_token", "expires_at_unix", "tenant_id", "project_id", "scopes", "membership_id", "message", "error")
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    SCOPES_FIELD_NUMBER: _ClassVar[int]
    MEMBERSHIP_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    access_token: str
    expires_at_unix: int
    tenant_id: str
    project_id: str
    scopes: _containers.RepeatedScalarFieldContainer[str]
    membership_id: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, access_token: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., scopes: _Optional[_Iterable[str]] = ..., membership_id: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...

class ExchangeTokenForJobRequest(_message.Message):
    __slots__ = ("subject_token", "purpose", "job_id", "ttl_seconds")
    SUBJECT_TOKEN_FIELD_NUMBER: _ClassVar[int]
    PURPOSE_FIELD_NUMBER: _ClassVar[int]
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    TTL_SECONDS_FIELD_NUMBER: _ClassVar[int]
    subject_token: str
    purpose: str
    job_id: str
    ttl_seconds: int
    def __init__(self, subject_token: _Optional[str] = ..., purpose: _Optional[str] = ..., job_id: _Optional[str] = ..., ttl_seconds: _Optional[int] = ...) -> None: ...

class ExchangeTokenForJobResponse(_message.Message):
    __slots__ = ("access_token", "jti", "expires_at_unix", "subject", "actor", "purpose", "job_id", "scopes", "tenant_id", "project_id", "message", "error")
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    JTI_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_UNIX_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    ACTOR_FIELD_NUMBER: _ClassVar[int]
    PURPOSE_FIELD_NUMBER: _ClassVar[int]
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    SCOPES_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    PROJECT_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    access_token: str
    jti: str
    expires_at_unix: int
    subject: str
    actor: str
    purpose: str
    job_id: str
    scopes: _containers.RepeatedScalarFieldContainer[str]
    tenant_id: str
    project_id: str
    message: str
    error: _dto_pb2.ApiError
    def __init__(self, access_token: _Optional[str] = ..., jti: _Optional[str] = ..., expires_at_unix: _Optional[int] = ..., subject: _Optional[str] = ..., actor: _Optional[str] = ..., purpose: _Optional[str] = ..., job_id: _Optional[str] = ..., scopes: _Optional[_Iterable[str]] = ..., tenant_id: _Optional[str] = ..., project_id: _Optional[str] = ..., message: _Optional[str] = ..., error: _Optional[_Union[_dto_pb2.ApiError, _Mapping]] = ...) -> None: ...
