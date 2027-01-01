"""Outbound domain ports for Remote Meter Disconnection (HES, MDM callback, live CIS)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from delivery_ledger.domain import DeliveryReceipt
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.domain.rules import MeterBillingStatusSnapshot
from seedwork import ConnectionProtocol, DomainError, Result


def _require_aware(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


@dataclass(frozen=True)
class HesCommandDispatchResult:
    """Typed result returned when dispatching a remote meter command to a vendor HES."""

    hes_vendor: str
    hes_connection_id: str | None
    hes_transport: ConnectionProtocol
    hes_command_id: str
    dispatch_mode: HesDispatchMode
    dispatched_at_utc: datetime
    terminal_status: DeviceCommandStatus | None = None
    outcome_reason_code: DisconnectReasonCode | None = None
    outcome_detail: str | None = None
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False

    def __post_init__(self) -> None:
        if not self.hes_vendor.strip() or not self.hes_command_id.strip():
            raise ValueError("hes_vendor and hes_command_id must be non-empty")
        _require_aware(self.dispatched_at_utc, "dispatched_at_utc")


@dataclass(frozen=True)
class HesCommandCancelResult:
    """Best-effort HES command cancellation receipt on TTL expiry or operator cancel."""

    hes_vendor: str
    hes_command_id: str
    cancelled: bool
    detail: str
    delivery_ledger_id: str | None = None


class HesDeviceCommandPort(Protocol):
    """Transport-agnostic HES remote device command dispatcher (Sync REST, Async REST, Kafka)."""

    async def dispatch_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        hes_connection_id: str | None,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]: ...

    async def cancel_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]: ...


class MdmCommandCallbackPort(Protocol):
    """Idempotent outbound MDM command outcome publisher (REST or Kafka)."""

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]: ...


class CisBillingPort(Protocol):
    """Live CIS / Billing status check port (SAP IS-U / Oracle CC&B) — fail-closed."""

    async def fetch_billing_status(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]: ...


__all__ = [
    "CisBillingPort",
    "HesCommandCancelResult",
    "HesCommandDispatchResult",
    "HesDeviceCommandPort",
    "MdmCommandCallbackPort",
]
