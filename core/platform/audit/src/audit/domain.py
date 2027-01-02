"""Pure domain models for immutable operator audit logs and inbound raw event audit."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    ValidationError,
    generate_id,
    is_valid_sha256,
    require_aware_utc,
    validate_http_status_code,
)

_EMPTY_METADATA: Mapping[str, str] = MappingProxyType({})

# Payloads <= 100 KiB are stored inline in PostgreSQL JSONB for <10ms Support inspection;
# larger payloads spill to Object Storage via bronze_uri / outbound_payload_uri.
INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES = 100 * 1024
MIN_OPERATOR_REASON_LENGTH = 5
MAX_OPERATOR_REASON_LENGTH = 500
MAX_AUDIT_RESOURCE_ID_LENGTH = 128


def validate_operator_reason(raw_reason: str) -> Result[str, DomainError]:
    """Validate and trim a NERC CIP operator audit reason (5..500 non-whitespace chars)."""
    cleaned = raw_reason.strip()
    if len(cleaned) < MIN_OPERATOR_REASON_LENGTH or len(cleaned) > MAX_OPERATOR_REASON_LENGTH:
        return Result.fail(
            ValidationError(
                code="INVALID_OPERATOR_REASON",
                message=(
                    f"Operator audit reason must be between {MIN_OPERATOR_REASON_LENGTH} and "
                    f"{MAX_OPERATOR_REASON_LENGTH} non-whitespace characters."
                ),
            )
        )
    return Result.ok(cleaned)


def validate_audit_resource_id(
    raw_id: str,
    *,
    field_name: str,
    code: str,
) -> Result[str, DomainError]:
    """Validate and trim a resource identifier so it fits ``audit_log.resource_id`` (VARCHAR 128)."""
    cleaned = raw_id.strip()
    if not cleaned:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must be non-empty.",
            )
        )
    if len(cleaned) > MAX_AUDIT_RESOURCE_ID_LENGTH:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must not exceed {MAX_AUDIT_RESOURCE_ID_LENGTH} characters.",
            )
        )
    return Result.ok(cleaned)


class AuditIdPrefix(StrEnum):
    """Canonical entity ID prefixes for audit records."""

    AUDIT_LOG = "ig_aud"
    RAW_EVENT_AUDIT = "ig_raw"


class RawEventStatus(StrEnum):
    """Lifecycle status of an inbound transactional raw_event_audit record."""

    RECEIVED = "RECEIVED"
    NORMALIZED = "NORMALIZED"
    QUARANTINED = "QUARANTINED"
    FAILED = "FAILED"
    REJECTED_UNMAPPED_ROUTE = "REJECTED_UNMAPPED_ROUTE"


class PlatformAuditAction(StrEnum):
    """Industry-agnostic operator mutation actions persisted in the immutable audit log."""

    DELIVERY_REPLAY = "DELIVERY_REPLAY"
    REPLAY_EXECUTE = "REPLAY_EXECUTE"
    CONNECTION_CREATE = "CONNECTION_CREATE"
    CONNECTION_UPDATE = "CONNECTION_UPDATE"
    CONNECTION_DELETE = "CONNECTION_DELETE"
    CONNECTION_ENTITY_UPDATE = "CONNECTION_ENTITY_UPDATE"
    CONNECTION_ENTITY_REMOVE = "CONNECTION_ENTITY_REMOVE"
    CONNECTION_SYNC_TRIGGER = "CONNECTION_SYNC_TRIGGER"
    CONNECTION_SYNC_STOP = "CONNECTION_SYNC_STOP"
    CONNECTION_CHECKPOINT_RESET = "CONNECTION_CHECKPOINT_RESET"
    WORKFLOW_CANCEL = "WORKFLOW_CANCEL"
    WORKFLOW_TERMINATE = "WORKFLOW_TERMINATE"
    SCHEDULE_PAUSE = "SCHEDULE_PAUSE"
    SCHEDULE_UNPAUSE = "SCHEDULE_UNPAUSE"
    SCHEDULE_TRIGGER = "SCHEDULE_TRIGGER"
    NOTIFICATION_DELIVERY_RETRY = "NOTIFICATION_DELIVERY_RETRY"
    NOTIFICATION_ROUTE_UPSERT = "NOTIFICATION_ROUTE_UPSERT"
    NOTIFICATION_ROUTE_DELETE = "NOTIFICATION_ROUTE_DELETE"
    NOTIFICATION_TEST_SEND = "NOTIFICATION_TEST_SEND"
    NOTIFICATION_PREFERENCE_UPDATE = "NOTIFICATION_PREFERENCE_UPDATE"
    PII_RECORD_VIEW = "PII_RECORD_VIEW"
    WEBHOOK_ENDPOINT_CREATE = "WEBHOOK_ENDPOINT_CREATE"
    WEBHOOK_ENDPOINT_UPDATE = "WEBHOOK_ENDPOINT_UPDATE"
    WEBHOOK_ENDPOINT_DELETE = "WEBHOOK_ENDPOINT_DELETE"
    WEBHOOK_ROUTE_CREATE = "WEBHOOK_ROUTE_CREATE"
    WEBHOOK_ROUTE_DELETE = "WEBHOOK_ROUTE_DELETE"
    WEBHOOK_SECRET_ROTATE = "WEBHOOK_SECRET_ROTATE"
    WEBHOOK_SAMPLE_INSPECTED = "WEBHOOK_SAMPLE_INSPECTED"
    TOPIC_SAMPLE_INSPECTED = "TOPIC_SAMPLE_INSPECTED"
    POLICY_CREATE = "POLICY_CREATE"
    POLICY_UPDATE = "POLICY_UPDATE"
    POLICY_DELETE = "POLICY_DELETE"
    CALENDAR_EVENT_CREATE = "CALENDAR_EVENT_CREATE"
    CALENDAR_EVENT_DELETE = "CALENDAR_EVENT_DELETE"


ALLOWED_RAW_EVENT_TRANSITIONS: Mapping[RawEventStatus, frozenset[RawEventStatus]] = {
    RawEventStatus.RECEIVED: frozenset(
        {
            RawEventStatus.NORMALIZED,
            RawEventStatus.QUARANTINED,
            RawEventStatus.FAILED,
            RawEventStatus.REJECTED_UNMAPPED_ROUTE,
        }
    ),
    RawEventStatus.QUARANTINED: frozenset({RawEventStatus.NORMALIZED, RawEventStatus.FAILED}),
    RawEventStatus.FAILED: frozenset({RawEventStatus.NORMALIZED, RawEventStatus.QUARANTINED}),
    RawEventStatus.REJECTED_UNMAPPED_ROUTE: frozenset(),
    RawEventStatus.NORMALIZED: frozenset(),
}


@dataclass(frozen=True)
class OperatorAuditEntry:
    """Immutable audit trail record capturing operator replays, overrides, and admin actions."""

    id: str
    actor_subject: str
    action: str
    resource_type: str
    resource_id: str
    reason: str
    metadata: Mapping[str, str] = field(default_factory=lambda: _EMPTY_METADATA)
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("OperatorAuditEntry.id must be non-empty")
        if not self.actor_subject.strip():
            raise ValueError("OperatorAuditEntry.actor_subject must be non-empty")
        if not self.action.strip():
            raise ValueError("OperatorAuditEntry.action must be non-empty")
        if not self.resource_type.strip():
            raise ValueError("OperatorAuditEntry.resource_type must be non-empty")
        if not self.resource_id.strip():
            raise ValueError("OperatorAuditEntry.resource_id must be non-empty")
        if not self.reason.strip():
            raise ValueError("OperatorAuditEntry.reason must be non-empty")
        if self.created_at_utc.tzinfo is None or self.created_at_utc.utcoffset() is None:
            raise ValueError("OperatorAuditEntry.created_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "created_at_utc", self.created_at_utc.astimezone(UTC))
        frozen_meta: dict[str, str] = {}
        for k, v in self.metadata.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise ValueError("OperatorAuditEntry.metadata keys and values must be strings")
            frozen_meta[k] = v
        object.__setattr__(self, "metadata", MappingProxyType(frozen_meta))

    @classmethod
    def create(
        cls,
        *,
        actor_subject: str,
        action: str,
        resource_type: str,
        resource_id: str,
        reason: str,
        metadata: Mapping[str, str] | None = None,
        created_at_utc: datetime | None = None,
    ) -> OperatorAuditEntry:
        return cls(
            id=generate_id(AuditIdPrefix.AUDIT_LOG),
            actor_subject=actor_subject.strip(),
            action=action.strip(),
            resource_type=resource_type.strip(),
            resource_id=resource_id.strip(),
            reason=reason.strip(),
            metadata=MappingProxyType(dict(metadata)) if metadata else _EMPTY_METADATA,
            created_at_utc=created_at_utc or datetime.now(UTC),
        )


@dataclass(frozen=True)
class RawEventAudit:
    """Inbound transactional raw request/response audit record stored in PostgreSQL."""

    id: str
    source_system: str
    event_type: str
    payload_sha256: str
    payload_bytes: int
    status: RawEventStatus
    received_at_utc: datetime
    external_dedup_key: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    http_status_code: int | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    bronze_uri: str | None = None
    bronze_byte_offset: int | None = None
    bronze_byte_length: int | None = None
    bronze_codec: str | None = None
    bronze_frame_sha256: str | None = None
    payload_hot_ref: str | None = None
    source_stream_ref: str | None = None
    quarantine_reason_code: str | None = None
    remediation_hint: str | None = None
    processed_at_utc: datetime | None = None

    @classmethod
    def received(
        cls,
        *,
        source_system: str,
        event_type: str,
        payload_sha256: str,
        payload_bytes: int,
        received_at_utc: datetime,
        external_dedup_key: str | None = None,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        http_status_code: int | None = None,
        request_payload_json: JsonDict | None = None,
        response_payload_json: JsonDict | None = None,
        bronze_uri: str | None = None,
        bronze_byte_offset: int | None = None,
        bronze_byte_length: int | None = None,
        bronze_codec: str | None = None,
        bronze_frame_sha256: str | None = None,
        payload_hot_ref: str | None = None,
        source_stream_ref: str | None = None,
        remediation_hint: str | None = None,
        status: RawEventStatus = RawEventStatus.RECEIVED,
        quarantine_reason_code: str | None = None,
        processed_at_utc: datetime | None = None,
        event_id: str | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        src = source_system.strip()
        evt = event_type.strip()
        if not src or not evt:
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_METADATA",
                    message="source_system and event_type must be non-empty.",
                    remediation_hint="Provide non-blank source_system and event_type.",
                )
            )
        digest = payload_sha256.strip().lower()
        if not is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_SHA256",
                    message="payload_sha256 must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Compute SHA-256 over the raw inbound payload bytes.",
                )
            )
        if isinstance(payload_bytes, bool) or payload_bytes < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_BYTES",
                    message="payload_bytes cannot be negative.",
                    remediation_hint="Measure raw payload byte length before persistence.",
                )
            )
        ts_err = require_aware_utc(received_at_utc, "received_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        http_err = validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_uri = bronze_uri.strip() if bronze_uri is not None else None
        if cleaned_uri == "":
            cleaned_uri = None
        cleaned_hot_ref = payload_hot_ref.strip() if payload_hot_ref is not None else None
        if cleaned_hot_ref == "":
            cleaned_hot_ref = None
        cleaned_stream_ref = source_stream_ref.strip() if source_stream_ref is not None else None
        if cleaned_stream_ref == "":
            cleaned_stream_ref = None
        cleaned_codec = (
            bronze_codec.strip().upper() if bronze_codec and bronze_codec.strip() else None
        )
        cleaned_frame_sha = (
            bronze_frame_sha256.strip().lower()
            if bronze_frame_sha256 and bronze_frame_sha256.strip()
            else None
        )
        if cleaned_frame_sha is not None and not is_valid_sha256(cleaned_frame_sha):
            return Result.fail(
                ValidationError(
                    code="INVALID_BRONZE_FRAME_SHA256",
                    message="bronze_frame_sha256 must be a valid 64-char hex SHA-256.",
                )
            )
        if (bronze_byte_offset is None) != (bronze_byte_length is None):
            return Result.fail(
                ValidationError(
                    code="INVALID_BRONZE_BYTE_RANGE",
                    message="bronze_byte_offset and bronze_byte_length must both be set or both omitted.",
                )
            )
        if (
            bronze_byte_offset is not None
            and bronze_byte_length is not None
            and (
                cleaned_uri is None
                or isinstance(bronze_byte_offset, bool)
                or bronze_byte_offset < 0
                or isinstance(bronze_byte_length, bool)
                or bronze_byte_length <= 0
            )
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BRONZE_BYTE_RANGE",
                    message="Valid bronze_uri, offset >= 0, and length > 0 are required for byte-range refs.",
                )
            )
        if (
            payload_bytes > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES
            and request_payload_json is not None
        ):
            return Result.fail(
                PayloadTooLargeError(
                    code="INLINE_PAYLOAD_TOO_LARGE",
                    message=(
                        f"payload_bytes ({payload_bytes}) exceeds inline JSONB limit "
                        f"({INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES} bytes)."
                    ),
                    remediation_hint="Spill payloads >100 KiB to Object Storage and pass bronze_uri instead of request_payload_json.",
                )
            )
        if request_payload_json is None and cleaned_uri is None and cleaned_hot_ref is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_RAW_PAYLOAD_REFERENCE",
                    message="RawEventAudit requires request_payload_json, bronze_uri, or payload_hot_ref.",
                    remediation_hint="Store <=100 KiB inline, pass bronze_uri, or set payload_hot_ref.",
                )
            )
        cleaned_dedup = (
            external_dedup_key.strip()
            if external_dedup_key and external_dedup_key.strip()
            else None
        )
        return Result.ok(
            cls(
                id=(
                    event_id.strip()
                    if event_id and event_id.strip()
                    else generate_id(AuditIdPrefix.RAW_EVENT_AUDIT)
                ),
                source_system=src,
                event_type=evt,
                payload_sha256=digest,
                payload_bytes=payload_bytes,
                status=status,
                received_at_utc=received_at_utc.astimezone(UTC),
                quarantine_reason_code=(
                    quarantine_reason_code.strip()
                    if quarantine_reason_code and quarantine_reason_code.strip()
                    else None
                ),
                processed_at_utc=(
                    processed_at_utc.astimezone(UTC) if processed_at_utc is not None else None
                ),
                external_dedup_key=cleaned_dedup,
                trace_id=(trace_id.strip() if trace_id and trace_id.strip() else None),
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                http_status_code=http_status_code,
                request_payload_json=(
                    dict(request_payload_json) if request_payload_json is not None else None
                ),
                response_payload_json=(
                    dict(response_payload_json) if response_payload_json is not None else None
                ),
                bronze_uri=cleaned_uri,
                bronze_byte_offset=bronze_byte_offset,
                bronze_byte_length=bronze_byte_length,
                bronze_codec=cleaned_codec,
                bronze_frame_sha256=cleaned_frame_sha,
                payload_hot_ref=cleaned_hot_ref,
                source_stream_ref=cleaned_stream_ref,
                remediation_hint=(
                    remediation_hint.strip()
                    if remediation_hint and remediation_hint.strip()
                    else None
                ),
            )
        )

    def can_transition_to(self, target: RawEventStatus) -> bool:
        return target in ALLOWED_RAW_EVENT_TRANSITIONS[self.status]

    def _validate_transition(
        self,
        *,
        target: RawEventStatus,
        processed_at_utc: datetime,
        http_status_code: int | None,
    ) -> DomainError | None:
        if not self.can_transition_to(target):
            return ConflictError(
                code="INVALID_RAW_EVENT_TRANSITION",
                message=(
                    f"Cannot transition RawEventAudit '{self.id}' from "
                    f"{self.status.value} to {target.value}."
                ),
                remediation_hint=(
                    "Only RECEIVED/QUARANTINED/FAILED events may advance; "
                    "NORMALIZED and REJECTED_UNMAPPED_ROUTE are terminal."
                ),
            )
        ts_err = require_aware_utc(processed_at_utc, "processed_at_utc")
        if ts_err is not None:
            return ts_err
        if processed_at_utc.astimezone(UTC) < self.received_at_utc:
            return ValidationError(
                code="INVALID_TIMESTAMP_ORDER",
                message="processed_at_utc cannot precede received_at_utc.",
                remediation_hint="Use monotonic UTC clock timestamps when processing inbound events.",
            )
        return validate_http_status_code(http_status_code)

    def mark_normalized(
        self,
        *,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        err = self._validate_transition(
            target=RawEventStatus.NORMALIZED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.NORMALIZED,
                quarantine_reason_code=None,
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_quarantined(
        self,
        *,
        reason_code: str,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        remediation_hint: str | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        cleaned_reason = reason_code.strip()
        if not cleaned_reason:
            return Result.fail(
                ValidationError(
                    code="INVALID_QUARANTINE_REASON",
                    message="reason_code must be non-empty when quarantining a raw event.",
                    remediation_hint="Provide a structured quarantine reason code.",
                )
            )
        err = self._validate_transition(
            target=RawEventStatus.QUARANTINED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.QUARANTINED,
                quarantine_reason_code=cleaned_reason,
                remediation_hint=(
                    remediation_hint.strip()
                    if remediation_hint and remediation_hint.strip()
                    else self.remediation_hint
                ),
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_failed(
        self,
        *,
        error_code: str,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        cleaned_code = error_code.strip()
        if not cleaned_code:
            return Result.fail(
                ValidationError(
                    code="INVALID_FAILURE_REASON",
                    message="error_code must be non-empty when marking a raw event FAILED.",
                    remediation_hint="Provide a structured error code for operational triage.",
                )
            )
        err = self._validate_transition(
            target=RawEventStatus.FAILED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.FAILED,
                quarantine_reason_code=cleaned_code,
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_rejected_unmapped_route(
        self,
        *,
        processed_at_utc: datetime,
        http_status_code: int = 404,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        err = self._validate_transition(
            target=RawEventStatus.REJECTED_UNMAPPED_ROUTE,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.REJECTED_UNMAPPED_ROUTE,
                quarantine_reason_code="WEBHOOK_ROUTE_NOT_CONFIGURED",
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=http_status_code,
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )
