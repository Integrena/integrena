"""Pure Python declarative HTTP endpoint contracts (100% FastAPI-free, zero http_api deps)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import (
    CallableRef,
    DomainError,
    ErrorCategory,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
)

_CATEGORY_TO_HTTP_STATUS: Mapping[ErrorCategory, int] = MappingProxyType(
    {
        ErrorCategory.VALIDATION: 422,
        ErrorCategory.NOT_FOUND: 404,
        ErrorCategory.CONFLICT: 409,
        ErrorCategory.AUTHENTICATION: 401,
        ErrorCategory.AUTHORIZATION: 403,
        ErrorCategory.PAYLOAD_TOO_LARGE: 413,
        ErrorCategory.RATE_LIMITED: 429,
        ErrorCategory.TRANSIENT: 503,
        ErrorCategory.UPSTREAM_FAILURE: 502,
        ErrorCategory.INTERNAL: 500,
    }
)


def http_status_for_error_category(
    category: ErrorCategory,
    *,
    validation_status: int = 422,
) -> int:
    """Resolve the canonical HTTP status code for a ``DomainError.category``."""
    if category is ErrorCategory.VALIDATION:
        return validation_status
    return _CATEGORY_TO_HTTP_STATUS[category]


_VALID_HTTP_METHODS: frozenset[str] = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE"})
_EMPTY_HEADERS: Mapping[str, str] = MappingProxyType({})
_EMPTY_STR_MAP: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True)
class ApiEndpointSpec:
    """Declarative HTTP endpoint bound to a pure-Python solution handler (zero FastAPI)."""

    method: str
    path: str
    handler: CallableRef
    capability: str
    resource_type: str
    tag: str = "module"
    resource_id_param: str | None = None
    success_status_code: int = 200
    parse_json_body: bool = False
    raw_body_error_passthrough: bool = False
    max_body_bytes: int | None = None

    def __post_init__(self) -> None:
        clean_method = self.method.strip().upper()
        if clean_method not in _VALID_HTTP_METHODS:
            raise ValueError(
                f"Invalid ApiEndpointSpec.method '{self.method}': expected one of {sorted(_VALID_HTTP_METHODS)}."
            )
        clean_path = self.path.strip()
        if not clean_path.startswith("/"):
            raise ValueError(f"ApiEndpointSpec.path must start with '/', got '{self.path}'.")
        if not isinstance(self.handler, CallableRef):
            raise TypeError(
                f"ApiEndpointSpec.handler must be a CallableRef, got {type(self.handler).__name__}"
            )
        clean_cap = self.capability.strip()
        if not clean_cap or "*" in clean_cap:
            raise ValueError("ApiEndpointSpec.capability must be non-empty without wildcards.")
        clean_res = self.resource_type.strip()
        if not clean_res:
            raise ValueError("ApiEndpointSpec.resource_type must be non-empty.")
        clean_tag = self.tag.strip() or "module"
        clean_param = self.resource_id_param.strip() if self.resource_id_param else None
        if self.max_body_bytes is not None and (
            isinstance(self.max_body_bytes, bool) or self.max_body_bytes <= 0
        ):
            raise ValueError("ApiEndpointSpec.max_body_bytes must be a positive integer.")
        object.__setattr__(self, "method", clean_method)
        object.__setattr__(self, "path", clean_path)
        object.__setattr__(self, "capability", clean_cap)
        object.__setattr__(self, "resource_type", clean_res)
        object.__setattr__(self, "tag", clean_tag)
        object.__setattr__(self, "resource_id_param", clean_param)


@dataclass(frozen=True)
class ApiEndpointRequest:
    """Transport-neutral HTTP request snapshot delivered to a pure-Python endpoint handler."""

    method: str
    path: str
    path_params: Mapping[str, str] = field(default_factory=lambda: _EMPTY_STR_MAP)
    query_params: Mapping[str, str] = field(default_factory=lambda: _EMPTY_STR_MAP)
    headers: Mapping[str, str] = field(default_factory=lambda: _EMPTY_STR_MAP)
    body_json: JsonDict | None = None
    raw_body_error: DomainError | None = None
    operator: object = None
    module_state: object = None
    platform_ops_store: object = None


@dataclass(frozen=True)
class ApiEndpointResponse:
    """Transport-neutral JSON response returned by a pure-Python endpoint handler."""

    body: JsonValue = None
    status_code: int = 200
    headers: Mapping[str, str] = field(default_factory=lambda: _EMPTY_HEADERS)


type ApiEndpointResult = Result[ApiEndpointResponse, DomainError]
type ApiEndpointHandlerFn = Callable[[ApiEndpointRequest], Awaitable[ApiEndpointResult]]


def parse_query_str(
    params: Mapping[str, str],
    name: str,
    *,
    max_length: int | None = None,
    required: bool = False,
) -> Result[str | None, DomainError]:
    """Parse an optional or required bounded string query parameter."""
    raw = params.get(name)
    if raw is None:
        if required:
            return Result.fail(
                ValidationError(
                    code="INVALID_QUERY_PARAMETER",
                    message=f"Query parameter '{name}' is required.",
                    remediation_hint=f"Provide a non-empty '{name}' query parameter.",
                )
            )
        return Result.ok(None)
    if required and not raw.strip():
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' cannot be empty.",
                remediation_hint=f"Provide a non-empty '{name}' query parameter.",
            )
        )
    if max_length is not None and len(raw) > max_length:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' exceeds maximum length of {max_length}.",
                remediation_hint=f"Shorten '{name}' to at most {max_length} characters.",
            )
        )
    return Result.ok(raw)


def parse_query_int(
    params: Mapping[str, str],
    name: str,
    *,
    default: int,
    ge: int | None = None,
    le: int | None = None,
) -> Result[int, DomainError]:
    """Parse a bounded integer query parameter."""
    raw = params.get(name)
    if raw is None or raw == "":
        return Result.ok(default)
    try:
        value = int(raw)
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' must be an integer.",
                remediation_hint=f"Provide a valid integer for '{name}'.",
            )
        )
    if ge is not None and value < ge:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' must be >= {ge}.",
                remediation_hint=f"Provide '{name}' >= {ge}.",
            )
        )
    if le is not None and value > le:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' must be <= {le}.",
                remediation_hint=f"Provide '{name}' <= {le}.",
            )
        )
    return Result.ok(value)


def parse_query_bool(
    params: Mapping[str, str],
    name: str,
    *,
    default: bool | None = None,
) -> Result[bool | None, DomainError]:
    """Parse a boolean query parameter ('true'/'false'/'1'/'0')."""
    raw = params.get(name)
    if raw is None or raw == "":
        return Result.ok(default)
    norm = raw.strip().lower()
    if norm in {"true", "1", "yes"}:
        return Result.ok(True)
    if norm in {"false", "0", "no"}:
        return Result.ok(False)
    return Result.fail(
        ValidationError(
            code="INVALID_QUERY_PARAMETER",
            message=f"Query parameter '{name}' must be a boolean.",
            remediation_hint=f"Provide true or false for '{name}'.",
        )
    )


def parse_query_datetime(
    params: Mapping[str, str],
    name: str,
) -> Result[datetime | None, DomainError]:
    """Parse an optional timezone-aware ISO-8601 datetime query parameter."""
    raw = params.get(name)
    if raw is None or not raw.strip():
        return Result.ok(None)
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' is not a valid ISO-8601 datetime.",
                remediation_hint=f"Provide an ISO-8601 timestamp with timezone for '{name}'.",
            )
        )
    if dt.tzinfo is None or dt.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Query parameter '{name}' must include a timezone offset.",
                remediation_hint=f"Include 'Z' or '+00:00' on '{name}'.",
            )
        )
    return Result.ok(dt)


def parse_query_enum[EnumT: StrEnum](
    params: Mapping[str, str],
    name: str,
    enum_cls: type[EnumT],
) -> Result[EnumT | None, DomainError]:
    """Parse an optional StrEnum query parameter."""
    raw = params.get(name)
    if raw is None or not raw.strip():
        return Result.ok(None)
    try:
        return Result.ok(enum_cls(raw.strip()))
    except ValueError:
        allowed = ", ".join(m.value for m in enum_cls)
        return Result.fail(
            ValidationError(
                code="INVALID_QUERY_PARAMETER",
                message=f"Invalid '{name}' value '{raw}'.",
                remediation_hint=f"Use one of: {allowed}.",
            )
        )


def parse_body_str(
    body: JsonDict | None,
    name: str,
    *,
    min_length: int = 1,
    max_length: int | None = None,
) -> Result[str, DomainError]:
    """Extract and validate a required string field from a JSON object body."""
    if body is None:
        return Result.fail(
            ValidationError(
                code="INVALID_REQUEST_BODY",
                message="Request body must be a JSON object.",
                remediation_hint="Send a valid JSON object payload.",
            )
        )
    raw = body.get(name)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(
                code="INVALID_REQUEST_BODY",
                message=f"Field '{name}' must be a string.",
                remediation_hint=f"Provide a string value for '{name}'.",
            )
        )
    if len(raw) < min_length:
        return Result.fail(
            ValidationError(
                code="INVALID_REQUEST_BODY",
                message=f"Field '{name}' must be at least {min_length} characters.",
                remediation_hint=f"Provide at least {min_length} characters for '{name}'.",
            )
        )
    if max_length is not None and len(raw) > max_length:
        return Result.fail(
            ValidationError(
                code="INVALID_REQUEST_BODY",
                message=f"Field '{name}' exceeds maximum length of {max_length}.",
                remediation_hint=f"Shorten '{name}' to at most {max_length} characters.",
            )
        )
    return Result.ok(raw)


__all__ = [
    "ApiEndpointHandlerFn",
    "ApiEndpointRequest",
    "ApiEndpointResponse",
    "ApiEndpointResult",
    "ApiEndpointSpec",
    "http_status_for_error_category",
    "parse_body_str",
    "parse_query_bool",
    "parse_query_datetime",
    "parse_query_enum",
    "parse_query_int",
    "parse_query_str",
]
