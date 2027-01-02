"""Pure domain-agnostic DDD seedwork package."""

from seedwork.aggregate import AggregateRoot
from seedwork.cache import TtlCache
from seedwork.callables import CallableRef, resolve_callable_ref
from seedwork.concurrency import chunk_sequence, run_bounded_async
from seedwork.csv_import import CsvImportErrorCode, parse_bounded_csv_rows
from seedwork.errors import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    DomainErrorProtocol,
    ErrorCategory,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)
from seedwork.events import DOMAIN_EVENT_ID_PREFIX, DomainEvent
from seedwork.hashing import canonical_json_bytes, canonical_json_sha256
from seedwork.ids import TRACE_ID_PREFIX, generate_id
from seedwork.pagination import OpsPage
from seedwork.protocols import ConnectionProtocol, ReplayKind
from seedwork.result import Result
from seedwork.retry_policy import (
    RetryDecision,
    RetryDecisionKind,
    clamp_attempt_timeout,
    evaluate_retry_decision,
)
from seedwork.types import (
    UNSET,
    JsonDict,
    JsonPrimitive,
    JsonValue,
    ReadOnlyJsonValue,
    UnsetType,
    freeze_json_mapping,
    freeze_json_value,
    resolve_unset,
    unfreeze_json_mapping,
    unfreeze_json_value,
)
from seedwork.validation import (
    is_valid_sha256,
    normalize_optional_utc,
    optional_non_empty_str,
    parse_aware_iso_utc,
    parse_enum,
    parse_optional_decimal,
    parse_optional_enum,
    parse_optional_iso_utc,
    reject_non_standard_json_constant,
    require_aware_now,
    require_aware_utc,
    utc_now,
    validate_http_status_code,
)

__all__ = [
    "DOMAIN_EVENT_ID_PREFIX",
    "TRACE_ID_PREFIX",
    "UNSET",
    "AggregateRoot",
    "AuthenticationError",
    "AuthorizationError",
    "CallableRef",
    "ConflictError",
    "ConnectionProtocol",
    "CsvImportErrorCode",
    "DomainError",
    "DomainErrorProtocol",
    "DomainEvent",
    "ErrorCategory",
    "InternalError",
    "JsonDict",
    "JsonPrimitive",
    "JsonValue",
    "NotFoundError",
    "OpsPage",
    "PayloadTooLargeError",
    "RateLimitedError",
    "ReadOnlyJsonValue",
    "ReplayKind",
    "Result",
    "RetryDecision",
    "RetryDecisionKind",
    "TransientError",
    "TtlCache",
    "UnsetType",
    "UpstreamFailureError",
    "ValidationError",
    "canonical_json_bytes",
    "canonical_json_sha256",
    "chunk_sequence",
    "clamp_attempt_timeout",
    "evaluate_retry_decision",
    "freeze_json_mapping",
    "freeze_json_value",
    "generate_id",
    "is_valid_sha256",
    "normalize_optional_utc",
    "optional_non_empty_str",
    "parse_aware_iso_utc",
    "parse_bounded_csv_rows",
    "parse_enum",
    "parse_optional_decimal",
    "parse_optional_enum",
    "parse_optional_iso_utc",
    "reject_non_standard_json_constant",
    "require_aware_now",
    "require_aware_utc",
    "resolve_callable_ref",
    "resolve_unset",
    "run_bounded_async",
    "unfreeze_json_mapping",
    "unfreeze_json_value",
    "utc_now",
    "validate_http_status_code",
]
