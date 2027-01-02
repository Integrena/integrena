"""Per-meter DeviceCommand domain model and co-located status/dispatch enumerations."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from energy.domain.models.device_command_batch import COMMAND_TRANSPORTS
from energy.domain.models.disconnect_policy import DisconnectReasonCode
from energy.domain.models.ids import EnergyIdPrefix
from seedwork import (
    ConflictError,
    ConnectionProtocol,
    DomainError,
    JsonDict,
    Result,
    ValidationError,
    generate_id,
    require_aware_utc,
)


class HesDispatchMode(StrEnum):
    """Whether an HES command invocation returned a synchronous terminal result or async ack."""

    SYNC_TERMINAL = "SYNC_TERMINAL"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"


class DeviceCommandStatus(StrEnum):
    """Lifecycle status of an individual smart-meter remote device command."""

    PENDING = "PENDING"
    WAITING_WINDOW = "WAITING_WINDOW"
    DISPATCHED_ASYNC = "DISPATCHED_ASYNC"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    BLOCKED = "BLOCKED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


TERMINAL_DEVICE_COMMAND_STATUSES: Final[frozenset[DeviceCommandStatus]] = frozenset(
    {
        DeviceCommandStatus.SUCCEEDED,
        DeviceCommandStatus.FAILED,
        DeviceCommandStatus.SKIPPED,
        DeviceCommandStatus.BLOCKED,
        DeviceCommandStatus.EXPIRED,
        DeviceCommandStatus.CANCELLED,
    }
)


def _clean_opt(value: str | None, fallback: str | None = None) -> str | None:
    if value is not None and value.strip():
        return value.strip()
    return fallback


def _clean_lower_opt(value: str | None, fallback: str | None = None) -> str | None:
    if value is not None and value.strip():
        return value.strip().lower()
    return fallback


def _validate_command_transport(protocol: ConnectionProtocol) -> ValidationError | None:
    if protocol in COMMAND_TRANSPORTS:
        return None
    allowed = sorted(t.value for t in COMMAND_TRANSPORTS)
    return ValidationError(
        code="INVALID_COMMAND_TRANSPORT",
        message=f"Unsupported hes_transport '{protocol.value}'; expected one of {allowed}.",
        remediation_hint="Configure hes_transport as WEBHOOK, REST, or KAFKA.",
    )


@dataclass(frozen=True)
class DeviceCommand:
    """Durable per-meter execution record for a remote smart-meter control command."""

    id: str
    batch_id: str
    external_command_id: str
    meter_serial: str
    service_point_code: str | None = None
    account_number: str | None = None
    hes_vendor: str | None = None
    hes_connection_id: str | None = None
    hes_transport: ConnectionProtocol | None = None
    hes_device_id: str | None = None
    hes_command_id: str | None = None
    hes_dispatch_mode: HesDispatchMode | None = None
    status: DeviceCommandStatus = DeviceCommandStatus.PENDING
    outcome_reason_code: DisconnectReasonCode | None = None
    outcome_detail: str | None = None
    rule_evaluation_json: JsonDict = field(default_factory=dict)
    late_callback_json: JsonDict | None = None
    hes_delivery_ledger_id: str | None = None
    mdm_callback_delivery_id: str | None = None
    dispatched_at_utc: datetime | None = None
    expires_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    completed_at_utc: datetime | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_DEVICE_COMMAND_STATUSES

    @classmethod
    def create(
        cls,
        *,
        batch_id: str,
        external_command_id: str,
        meter_serial: str,
        expires_at_utc: datetime,
        service_point_code: str | None = None,
        account_number: str | None = None,
        command_id: str | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        clean_batch = batch_id.strip()
        clean_ext = external_command_id.strip()
        clean_serial = meter_serial.strip()
        if not clean_batch or not clean_ext or not clean_serial:
            return Result.fail(
                ValidationError(
                    code="INVALID_DEVICE_COMMAND",
                    message="batch_id, external_command_id, and meter_serial must be non-empty.",
                    remediation_hint="Provide non-blank batch, external command, and meter serial identifiers.",
                )
            )
        ts_err = require_aware_utc(expires_at_utc, "expires_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        return Result.ok(
            cls(
                id=_clean_opt(command_id) or generate_id(EnergyIdPrefix.DEVICE_COMMAND),
                batch_id=clean_batch,
                external_command_id=clean_ext,
                meter_serial=clean_serial,
                service_point_code=_clean_opt(service_point_code),
                account_number=_clean_opt(account_number),
                expires_at_utc=expires_at_utc.astimezone(UTC),
            )
        )

    def mark_waiting_window(
        self,
        *,
        reason_code: DisconnectReasonCode,
        detail: str,
        rule_evaluation_json: JsonDict | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.status not in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW):
            return Result.fail(
                ConflictError(
                    code="INVALID_COMMAND_TRANSITION",
                    message=(
                        f"DeviceCommand '{self.id}' in status '{self.status.value}' "
                        "cannot transition to WAITING_WINDOW."
                    ),
                    remediation_hint="Only PENDING or WAITING_WINDOW commands may defer for a window.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=DeviceCommandStatus.WAITING_WINDOW,
                outcome_reason_code=reason_code,
                outcome_detail=detail.strip(),
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def mark_dispatched_async(
        self,
        *,
        hes_vendor: str,
        hes_connection_id: str | None,
        hes_transport: ConnectionProtocol,
        hes_device_id: str,
        hes_command_id: str,
        hes_delivery_ledger_id: str | None,
        dispatched_at_utc: datetime,
        rule_evaluation_json: JsonDict | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommand '{self.id}' is already in terminal status '{self.status.value}' "
                        "and cannot be transitioned to DISPATCHED_ASYNC."
                    ),
                    remediation_hint="Record late asynchronous updates via record_late_response().",
                )
            )
        if self.status not in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW):
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_DISPATCHED",
                    message=(
                        f"DeviceCommand '{self.id}' is already in status '{self.status.value}' "
                        "and cannot be dispatched a second time."
                    ),
                    remediation_hint="Await callback or expiry rather than re-dispatching.",
                )
            )
        transport_err = _validate_command_transport(hes_transport)
        if transport_err is not None:
            return Result.fail(transport_err)
        ts_err = require_aware_utc(dispatched_at_utc, "dispatched_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        clean_vendor = hes_vendor.strip().lower()
        clean_device = hes_device_id.strip()
        clean_cmd = hes_command_id.strip()
        if not clean_vendor or not clean_device or not clean_cmd:
            return Result.fail(
                ValidationError(
                    code="INVALID_HES_DISPATCH_METADATA",
                    message="hes_vendor, hes_device_id, and hes_command_id must be non-empty.",
                    remediation_hint="Supply non-blank HES vendor, device ID, and command ID.",
                )
            )
        return Result.ok(
            replace(
                self,
                hes_vendor=clean_vendor,
                hes_connection_id=_clean_opt(hes_connection_id),
                hes_transport=hes_transport,
                hes_device_id=clean_device,
                hes_command_id=clean_cmd,
                hes_dispatch_mode=HesDispatchMode.ASYNC_ACCEPTED,
                hes_delivery_ledger_id=hes_delivery_ledger_id,
                status=DeviceCommandStatus.DISPATCHED_ASYNC,
                dispatched_at_utc=dispatched_at_utc.astimezone(UTC),
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def mark_terminal(
        self,
        *,
        status: DeviceCommandStatus,
        reason_code: DisconnectReasonCode,
        detail: str,
        completed_at_utc: datetime,
        rule_evaluation_json: JsonDict | None = None,
        hes_dispatch_mode: HesDispatchMode | None = None,
        hes_delivery_ledger_id: str | None = None,
        hes_vendor: str | None = None,
        hes_connection_id: str | None = None,
        hes_transport: ConnectionProtocol | None = None,
        hes_device_id: str | None = None,
        hes_command_id: str | None = None,
        dispatched_at_utc: datetime | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommand '{self.id}' is already in terminal status '{self.status.value}' "
                        "and is immutable."
                    ),
                    remediation_hint="Do not overwrite terminal command outcomes; audit late callbacks separately.",
                )
            )
        if status not in TERMINAL_DEVICE_COMMAND_STATUSES:
            return Result.fail(
                ValidationError(
                    code="NON_TERMINAL_STATUS",
                    message=f"Status '{status.value}' is not a terminal DeviceCommandStatus.",
                    remediation_hint="Supply SUCCEEDED, FAILED, SKIPPED, BLOCKED, EXPIRED, or CANCELLED.",
                )
            )
        if hes_transport is not None:
            transport_err = _validate_command_transport(hes_transport)
            if transport_err is not None:
                return Result.fail(transport_err)
        comp_err = require_aware_utc(completed_at_utc, "completed_at_utc")
        if comp_err is not None:
            return Result.fail(comp_err)
        comp_utc = completed_at_utc.astimezone(UTC)
        next_dispatched = self.dispatched_at_utc
        if dispatched_at_utc is not None:
            disp_err = require_aware_utc(dispatched_at_utc, "dispatched_at_utc")
            if disp_err is not None:
                return Result.fail(disp_err)
            next_dispatched = dispatched_at_utc.astimezone(UTC)
        if next_dispatched is not None and comp_utc < next_dispatched:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="completed_at_utc cannot precede dispatched_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=status,
                outcome_reason_code=reason_code,
                outcome_detail=detail.strip(),
                completed_at_utc=comp_utc,
                hes_vendor=_clean_lower_opt(hes_vendor, self.hes_vendor),
                hes_connection_id=_clean_opt(hes_connection_id, self.hes_connection_id),
                hes_transport=hes_transport or self.hes_transport,
                hes_device_id=_clean_opt(hes_device_id, self.hes_device_id),
                hes_command_id=_clean_opt(hes_command_id, self.hes_command_id),
                dispatched_at_utc=next_dispatched,
                hes_dispatch_mode=hes_dispatch_mode or self.hes_dispatch_mode,
                hes_delivery_ledger_id=hes_delivery_ledger_id or self.hes_delivery_ledger_id,
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def record_late_response(self, payload: JsonDict) -> DeviceCommand:
        """Audit an HES callback arriving after TTL expiry without mutating terminal status."""
        return replace(self, late_callback_json=dict(payload))
