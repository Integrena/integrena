"""Pure domain models for Two-Phase Idempotent Outbound Delivery Ledger."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    Result,
    ValidationError,
    generate_id,
    is_valid_sha256,
    require_aware_utc,
    validate_http_status_code,
)

DEFAULT_DELIVERY_LEASE_SECONDS = 300
INLINE_DELIVERY_PAYLOAD_MAX_BYTES = 100 * 1024


class DeliveryLedgerIdPrefix(StrEnum):
    """Canonical entity ID prefix for delivery_ledger rows."""

    DELIVERY_LEDGER = "ig_dlv"


class DeliveryTransport(StrEnum):
    """Outbound wire protocol recorded in delivery_ledger."""

    KAFKA = "KAFKA"
    OBJECT_CLAIM_CHECK = "OBJECT_CLAIM_CHECK"
    SOAP = "SOAP"
    REST = "REST"
    SFTP = "SFTP"


class DeliveryStatus(StrEnum):
    """Two-phase idempotent outbound delivery state."""

    IN_FLIGHT = "IN_FLIGHT"
    DELIVERED = "DELIVERED"
    RETRYING = "RETRYING"
    FAILED = "FAILED"


class DeliveryClaimOutcome(StrEnum):
    """Explicit outcome of a Phase 1 atomic Two-Phase Delivery Ledger claim."""

    CLAIMED_NEW = "CLAIMED_NEW"
    RECLAIMED_AFTER_FAILURE = "RECLAIMED_AFTER_FAILURE"
    STALE_IN_FLIGHT_REQUIRES_RECONCILIATION = "STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
    ALREADY_IN_FLIGHT = "ALREADY_IN_FLIGHT"
    ALREADY_DELIVERED = "ALREADY_DELIVERED"


@dataclass(frozen=True, kw_only=True)
class IdempotencyPayloadMismatchError(ConflictError):
    """Returned when an idempotency key is reused with a different payload SHA-256."""

    code: str = "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"
    idempotency_key: str = ""


@dataclass(frozen=True)
class DeliveryClaimResult:
    """Explicit outcome of a Phase 1 atomic Two-Phase Delivery Ledger claim."""

    entry: DeliveryLedgerEntry
    outcome: DeliveryClaimOutcome

    @property
    def is_claimed_for_execution(self) -> bool:
        return self.outcome in (
            DeliveryClaimOutcome.CLAIMED_NEW,
            DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
        )


@dataclass(frozen=True)
class DeliveryExecutionRequest:
    """Typed Phase 1 delivery request captured in delivery_ledger before calling an external system."""

    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    record_count: int
    payload_bytes: bytes
    entity_type: str | None = None
    entity_id: str | None = None
    contains_pii: bool = True
    trace_id: str | None = None
    correlation_id: str | None = None
    request_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None
    payload_extension: str = "json"


@dataclass(frozen=True)
class DeliveryTransportOutcome:
    """Typed successful response returned by the transport send callback during Phase 2."""

    http_status_code: int | None = None
    external_ack_id: str | None = None
    response_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None


@dataclass(frozen=True)
class DeliveryTransportFailure:
    """Typed failed transport outcome preserving HTTP status, scrubbed body, and retryability."""

    error: DomainError
    http_status_code: int | None = None
    response_payload_json: JsonDict | None = None
    is_retryable: bool = False
    retry_after_seconds: float | None = None
    outbound_payload_uri: str | None = None


@dataclass(frozen=True)
class DeliveryReceipt:
    """Receipt returned after an idempotent outbound delivery to an external system."""

    delivery_ledger_id: str
    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    external_ack_id: str | None
    http_status_code: int | None
    was_idempotent_replay: bool = False
    outbound_payload_uri: str | None = None
    delivered_at_utc: datetime | None = None
    response_payload_json: JsonDict | None = None


@dataclass(frozen=True)
class DeliveryLedgerEntry:
    """Two-Phase Outbound Delivery Ledger entry ensuring zero duplicate external side effects."""

    id: str
    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    status: DeliveryStatus
    payload_sha256: str
    record_count: int
    created_at_utc: datetime
    updated_at_utc: datetime
    entity_type: str | None = None
    entity_id: str | None = None
    contains_pii: bool = True
    attempt_count: int = 1
    lease_expires_at_utc: datetime | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    http_status_code: int | None = None
    external_ack_id: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None
    outbound_byte_offset: int | None = None
    outbound_byte_length: int | None = None
    outbound_codec: str | None = None
    outbound_frame_sha256: str | None = None
    payload_hot_ref: str | None = None
    error_code: str | None = None
    error_detail: str | None = None
    delivered_at_utc: datetime | None = None

    @classmethod
    def _build_validated_entry(
        cls,
        *,
        status: DeliveryStatus,
        idempotency_key: str,
        target_system: str,
        transport: DeliveryTransport,
        payload_sha256: str,
        record_count: int,
        timestamp_utc: datetime,
        timestamp_field_name: str,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        lease_seconds: int | None = None,
        attempt_count: int = 1,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        http_status_code: int | None = None,
        external_ack_id: str | None = None,
        request_payload_json: JsonDict | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
        payload_hot_ref: str | None = None,
        entry_id: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        idem = idempotency_key.strip()
        tgt = target_system.strip().lower()
        if not idem or not tgt:
            return Result.fail(
                ValidationError(
                    code="INVALID_DELIVERY_LEDGER_ENTRY",
                    message="idempotency_key and target_system must be non-empty.",
                    remediation_hint="Construct a deterministic idempotency_key before Phase 1 claim.",
                )
            )
        norm_entity_type: str | None = None
        norm_entity_id: str | None = None
        if entity_type is not None or entity_id is not None:
            if entity_type is None or entity_id is None:
                return Result.fail(
                    ValidationError(
                        code="INVALID_DELIVERY_LEDGER_ENTRY",
                        message="entity_type and entity_id must either both be provided or both be omitted.",
                        remediation_hint="Provide both Hub entity_type and entity_id, or omit both for unlinked deliveries.",
                    )
                )
            norm_entity_type = str(entity_type).strip().upper()
            norm_entity_id = entity_id.strip()
            if (
                not norm_entity_type
                or not norm_entity_id
                or len(norm_entity_type) > 32
                or len(norm_entity_id) > 128
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_DELIVERY_LEDGER_ENTRY",
                        message=(
                            "When provided, entity_type (<=32 chars) and entity_id (<=128 chars) "
                            "must be non-empty."
                        ),
                        remediation_hint="Pass valid non-empty Hub entity coordinates or omit both.",
                    )
                )
        digest = payload_sha256.strip().lower()
        if not is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_SHA256",
                    message="payload_sha256 must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Hash the serialized outbound wire payload before Phase 1 claim.",
                )
            )
        if isinstance(record_count, bool) or record_count < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_RECORD_COUNT",
                    message="record_count cannot be negative.",
                    remediation_hint="Set record_count to the exact number of records in the payload.",
                )
            )
        if isinstance(attempt_count, bool) or attempt_count < 1:
            return Result.fail(
                ValidationError(
                    code="INVALID_ATTEMPT_COUNT",
                    message="attempt_count must be >= 1.",
                    remediation_hint="Start attempt_count at 1 and increment on each reclaim.",
                )
            )
        if lease_seconds is not None and (isinstance(lease_seconds, bool) or lease_seconds <= 0):
            return Result.fail(
                ValidationError(
                    code="INVALID_LEASE_DURATION",
                    message="lease_seconds must be positive.",
                    remediation_hint="Configure a positive IN_FLIGHT lease window (default 300s).",
                )
            )
        ts_err = require_aware_utc(timestamp_utc, timestamp_field_name)
        if ts_err is not None:
            return Result.fail(ts_err)
        cleaned_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else None
        )
        cleaned_hot = (
            payload_hot_ref.strip() if payload_hot_ref and payload_hot_ref.strip() else None
        )
        if request_payload_json is None and cleaned_uri is None and cleaned_hot is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_DELIVERY_PAYLOAD_REFERENCE",
                    message=(
                        "DeliveryLedgerEntry requires request_payload_json, "
                        "outbound_payload_uri, or payload_hot_ref."
                    ),
                    remediation_hint=(
                        "Store <=100 KiB scrubbed payload inline, pass outbound_payload_uri, "
                        "or set payload_hot_ref."
                    ),
                )
            )
        utc_ts = timestamp_utc.astimezone(UTC)
        is_delivered = status is DeliveryStatus.DELIVERED
        return Result.ok(
            cls(
                id=(
                    entry_id.strip()
                    if entry_id and entry_id.strip()
                    else generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER)
                ),
                idempotency_key=idem,
                target_system=tgt,
                transport=transport,
                entity_type=norm_entity_type,
                entity_id=norm_entity_id,
                contains_pii=contains_pii,
                status=status,
                payload_sha256=digest,
                record_count=record_count,
                created_at_utc=utc_ts,
                updated_at_utc=utc_ts,
                attempt_count=attempt_count,
                lease_expires_at_utc=(
                    utc_ts + timedelta(seconds=lease_seconds)
                    if lease_seconds is not None and not is_delivered
                    else None
                ),
                trace_id=(trace_id.strip() if trace_id and trace_id.strip() else None),
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                http_status_code=http_status_code if is_delivered else None,
                external_ack_id=(
                    external_ack_id.strip()
                    if is_delivered and external_ack_id and external_ack_id.strip()
                    else None
                ),
                delivered_at_utc=utc_ts if is_delivered else None,
                request_payload_json=(
                    dict(request_payload_json) if request_payload_json is not None else None
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if is_delivered and response_payload_json is not None
                    else None
                ),
                outbound_payload_uri=cleaned_uri,
                payload_hot_ref=cleaned_hot,
            )
        )

    @classmethod
    def in_flight(
        cls,
        *,
        idempotency_key: str,
        target_system: str,
        transport: DeliveryTransport,
        payload_sha256: str,
        record_count: int,
        created_at_utc: datetime,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        lease_seconds: int = DEFAULT_DELIVERY_LEASE_SECONDS,
        attempt_count: int = 1,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        request_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
        payload_hot_ref: str | None = None,
        entry_id: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        return cls._build_validated_entry(
            status=DeliveryStatus.IN_FLIGHT,
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=transport,
            payload_sha256=payload_sha256,
            record_count=record_count,
            timestamp_utc=created_at_utc,
            timestamp_field_name="created_at_utc",
            entity_type=entity_type,
            entity_id=entity_id,
            contains_pii=contains_pii,
            lease_seconds=lease_seconds,
            attempt_count=attempt_count,
            trace_id=trace_id,
            correlation_id=correlation_id,
            request_payload_json=request_payload_json,
            outbound_payload_uri=outbound_payload_uri,
            payload_hot_ref=payload_hot_ref,
            entry_id=entry_id,
        )

    @classmethod
    def delivered_direct(
        cls,
        *,
        idempotency_key: str,
        target_system: str,
        transport: DeliveryTransport,
        payload_sha256: str,
        record_count: int,
        delivered_at_utc: datetime,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = False,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        http_status_code: int | None = None,
        external_ack_id: str | None = None,
        request_payload_json: JsonDict | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
        payload_hot_ref: str | None = None,
        entry_id: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        """Build a terminal DELIVERED receipt for high-throughput STREAM_DIRECT batch publishes."""
        return cls._build_validated_entry(
            status=DeliveryStatus.DELIVERED,
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=transport,
            payload_sha256=payload_sha256,
            record_count=record_count,
            timestamp_utc=delivered_at_utc,
            timestamp_field_name="delivered_at_utc",
            entity_type=entity_type,
            entity_id=entity_id,
            contains_pii=contains_pii,
            trace_id=trace_id,
            correlation_id=correlation_id,
            http_status_code=http_status_code,
            external_ack_id=external_ack_id,
            request_payload_json=request_payload_json,
            response_payload_json=response_payload_json,
            outbound_payload_uri=outbound_payload_uri,
            payload_hot_ref=payload_hot_ref,
            entry_id=entry_id,
        )

    @property
    def effective_outbound_correlation_id(self) -> str | None:
        """External correlation_id when present, otherwise our internal trace_id for downstream peers."""
        return self.correlation_id or self.trace_id

    def is_lease_expired(self, *, now_utc: datetime) -> bool:
        if now_utc.tzinfo is None or now_utc.utcoffset() is None:
            raise ValueError("now_utc must be timezone-aware UTC.")
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return False
        if self.lease_expires_at_utc is None:
            return True
        return now_utc.astimezone(UTC) >= self.lease_expires_at_utc

    def reclaim_in_flight(
        self,
        *,
        claimed_at_utc: datetime,
        lease_seconds: int = DEFAULT_DELIVERY_LEASE_SECONDS,
        request_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status not in (DeliveryStatus.FAILED, DeliveryStatus.RETRYING):
            return Result.fail(
                ConflictError(
                    code="INVALID_DELIVERY_RECLAIM",
                    message=(
                        f"Cannot reclaim delivery '{self.id}' from status '{self.status.value}'."
                    ),
                    remediation_hint="Only FAILED or RETRYING ledger rows may be automatically reclaimed.",
                )
            )
        ts_err = require_aware_utc(claimed_at_utc, "claimed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        if isinstance(lease_seconds, bool) or lease_seconds <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_LEASE_DURATION",
                    message="lease_seconds must be positive.",
                    remediation_hint="Pass a positive IN_FLIGHT lease window.",
                )
            )
        utc_now = claimed_at_utc.astimezone(UTC)
        if utc_now < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="claimed_at_utc cannot precede current DeliveryLedgerEntry.updated_at_utc.",
                    remediation_hint="Use monotonic UTC timestamps when reclaiming a delivery.",
                )
            )
        cleaned_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else self.outbound_payload_uri
        )
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.IN_FLIGHT,
                attempt_count=self.attempt_count + 1,
                updated_at_utc=utc_now,
                lease_expires_at_utc=utc_now + timedelta(seconds=lease_seconds),
                http_status_code=None,
                external_ack_id=None,
                request_payload_json=(
                    dict(request_payload_json)
                    if request_payload_json is not None
                    else self.request_payload_json
                ),
                response_payload_json=None,
                outbound_payload_uri=cleaned_uri,
                error_code=None,
                error_detail=None,
                delivered_at_utc=None,
            )
        )

    def mark_delivered(
        self,
        *,
        delivered_at_utc: datetime,
        external_ack_id: str | None = None,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' DELIVERED from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to DELIVERED.",
                )
            )
        ts_err = require_aware_utc(delivered_at_utc, "delivered_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_deliv = delivered_at_utc.astimezone(UTC)
        if utc_deliv < self.created_at_utc or utc_deliv < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="delivered_at_utc cannot precede created_at_utc or updated_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps when finalizing delivery.",
                )
            )
        http_err = validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        resolved_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else self.outbound_payload_uri
        )
        next_req_payload = self._resolve_spilled_request_payload(resolved_uri)
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.DELIVERED,
                updated_at_utc=utc_deliv,
                delivered_at_utc=utc_deliv,
                lease_expires_at_utc=None,
                external_ack_id=(
                    external_ack_id.strip()
                    if external_ack_id and external_ack_id.strip()
                    else self.external_ack_id
                ),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                request_payload_json=next_req_payload,
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=resolved_uri,
                error_code=None,
                error_detail=None,
            )
        )

    def _resolve_spilled_request_payload(self, resolved_uri: str | None) -> JsonDict | None:
        if (
            resolved_uri
            and self.request_payload_json is not None
            and self.request_payload_json.get("_audit_spill_pending") is True
        ):
            updated = dict(self.request_payload_json)
            updated.pop("_audit_spill_pending", None)
            updated["_audit_spilled"] = True
            return updated
        return self.request_payload_json

    def mark_retrying(
        self,
        *,
        error_code: str,
        error_detail: str,
        updated_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' RETRYING from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to RETRYING.",
                )
            )
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.created_at_utc or utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede created_at_utc or current updated_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps when updating delivery status.",
                )
            )
        http_err = validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_code = error_code.strip() or "DELIVERY_RETRYABLE_ERROR"
        resolved_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else self.outbound_payload_uri
        )
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.RETRYING,
                updated_at_utc=utc_upd,
                lease_expires_at_utc=None,
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                request_payload_json=self._resolve_spilled_request_payload(resolved_uri),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=resolved_uri,
                error_code=cleaned_code,
                error_detail=error_detail.strip(),
            )
        )

    def mark_failed(
        self,
        *,
        error_code: str,
        error_detail: str,
        failed_at_utc: datetime | None = None,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' FAILED from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to FAILED.",
                )
            )
        utc_fail = self.updated_at_utc
        if failed_at_utc is not None:
            ts_err = require_aware_utc(failed_at_utc, "failed_at_utc")
            if ts_err is not None:
                return Result.fail(ts_err)
            utc_fail = failed_at_utc.astimezone(UTC)
            if utc_fail < self.created_at_utc or utc_fail < self.updated_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="failed_at_utc cannot precede created_at_utc or updated_at_utc.",
                        remediation_hint="Use monotonic UTC clock timestamps when finalizing delivery.",
                    )
                )
        http_err = validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_code = error_code.strip() or "DELIVERY_FAILED"
        resolved_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else self.outbound_payload_uri
        )
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.FAILED,
                updated_at_utc=utc_fail,
                lease_expires_at_utc=None,
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                request_payload_json=self._resolve_spilled_request_payload(resolved_uri),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=resolved_uri,
                error_code=cleaned_code,
                error_detail=error_detail.strip(),
            )
        )
