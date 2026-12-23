"""Worker-only outbound wire DTOs, Ports, and Open-Closed adapter registries (zero vertical imports)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from connectors.runtime._registries import KeyedAdapterRegistry
from connectors.runtime.context import to_delivery_failure
from delivery_ledger.domain import DeliveryReceipt
from seedwork import DomainError, Result, is_valid_sha256


class OutboundSourceRefType(StrEnum):
    """Canonical outbound delivery ledger source_ref_type tokens for connector operations."""

    EXTRACTION_SLICE = "EXTRACTION_SLICE"
    DEVICE_COMMAND = "DEVICE_COMMAND"
    BATCH = "BATCH"


def _require_aware(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


@dataclass(frozen=True)
class HesSliceDispatchSpec:
    """Typed specification for dispatching an interval/billing extract slice to a vendor HES."""

    slice_id: str
    job_id: str
    correlation_id: str
    hes_vendor: str
    hes_endpoint_key: str
    meter_serials: tuple[str, ...]
    range_start_utc: datetime
    range_end_utc: datetime
    callback_url: str | None = None
    idempotency_key: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.slice_id.strip()
            or not self.job_id.strip()
            or not self.correlation_id.strip()
            or not self.hes_endpoint_key.strip()
        ):
            raise ValueError(
                "slice_id, job_id, correlation_id, and hes_endpoint_key must be non-empty"
            )
        if not self.meter_serials or any(not m.strip() for m in self.meter_serials):
            raise ValueError("meter_serials must be a non-empty tuple of non-blank serials")
        _require_aware(self.range_start_utc, "range_start_utc")
        _require_aware(self.range_end_utc, "range_end_utc")
        if self.range_end_utc <= self.range_start_utc:
            raise ValueError("range_end_utc must be strictly greater than range_start_utc")


@dataclass(frozen=True)
class HesDispatchAck:
    """Acknowledgment returned by an external HES upon accepting an extract or device command."""

    vendor_key: str
    external_request_id: str
    accepted_at_utc: datetime
    http_status_code: int
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False


@dataclass(frozen=True)
class DeviceControlCommand:
    """Typed remote device control command dispatched to a vendor HES."""

    command_id: str
    correlation_id: str
    hes_vendor: str
    hes_endpoint_key: str
    meter_serial: str
    hes_device_id: str
    command_type: str
    requested_at_utc: datetime
    reason: str = ""
    idempotency_key: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.command_id.strip()
            or not self.correlation_id.strip()
            or not self.hes_endpoint_key.strip()
            or not self.meter_serial.strip()
            or not self.hes_device_id.strip()
            or not str(self.command_type).strip()
        ):
            raise ValueError(
                "command_id, correlation_id, hes_endpoint_key, meter_serial, hes_device_id, "
                "and command_type must be non-empty"
            )
        _require_aware(self.requested_at_utc, "requested_at_utc")


class HesConnectorPort(Protocol):
    """Outbound Head-End System command adapter (REST, MultiSpeak SOAP, EnergyIP, ZONOS)."""

    @property
    def vendor_key(self) -> str: ...

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, DomainError]: ...

    async def send_device_command(
        self,
        command: DeviceControlCommand,
    ) -> Result[HesDispatchAck, DomainError]: ...


@dataclass(frozen=True)
class BatchDeliveryMetadata:
    """Metadata describing a canonical Silver batch being delivered to an MDM."""

    batch_id: str
    hes_vendor: str
    record_count: int
    payload_sha256: str
    correlation_id: str | None = None
    silver_uri: str | None = None
    extra_headers: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if not self.batch_id.strip() or not self.hes_vendor.strip():
            raise ValueError("batch_id and hes_vendor must be non-empty")
        if isinstance(self.record_count, bool) or self.record_count < 0:
            raise ValueError("record_count must be >= 0")
        normalized_sha = self.payload_sha256.strip().lower()
        if not is_valid_sha256(normalized_sha):
            raise ValueError("payload_sha256 must be a 64-character hex SHA-256 digest")
        object.__setattr__(self, "payload_sha256", normalized_sha)


class MdmEgressPort(Protocol):
    """Protocol-aware delivery of canonical batches to an external MDM."""

    @property
    def target_system(self) -> str: ...

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]: ...


@dataclass(frozen=True)
class ErpSyncResult:
    """Outcome of synchronizing a canonical transactional entity to an ERP/CIS."""

    delivery_receipt: DeliveryReceipt | None = None
    external_entity_id: str | None = None
    payload_sha256: str = ""
    skipped_unchanged: bool = False


@dataclass(frozen=True)
class OutageAlertReceipt:
    """Receipt from publishing real-time outage or feeder cluster alerts to OMS."""

    delivery_ledger_id: str
    idempotency_key: str
    target_system: str
    published_count: int
    external_ack_id: str | None = None
    was_idempotent_replay: bool = False


class HesConnectorRegistry:
    """Extensible registry mapping HES vendor keys to concrete HesConnectorPort adapters."""

    def __init__(self, connectors: Sequence[HesConnectorPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[HesConnectorPort](
            adapters=connectors,
            key_fn=lambda c: c.vendor_key,
            entity_label="HES connector",
            key_attr_name="vendor_key",
            registry_name="HesConnectorRegistry",
            invalid_key_code="INVALID_VENDOR_KEY",
            duplicate_key_code="DUPLICATE_VENDOR_KEY",
            unsupported_key_code="UNSUPPORTED_HES_VENDOR",
        )

    def register(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        return self._inner.register(connector)

    def register_or_replace(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(connector)

    def resolve(self, vendor: StrEnum | str) -> Result[HesConnectorPort, DomainError]:
        return self._inner.resolve(vendor)

    @property
    def registered_vendors(self) -> tuple[str, ...]:
        return self._inner.registered_keys


class MdmEgressRegistry:
    """Extensible registry mapping MDM target_system keys to concrete MdmEgressPort adapters."""

    def __init__(self, adapters: Sequence[MdmEgressPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[MdmEgressPort](
            adapters=adapters,
            key_fn=lambda a: a.target_system,
            entity_label="MDM egress adapter",
            key_attr_name="target_system",
            registry_name="MdmEgressRegistry",
            invalid_key_code="INVALID_MDM_SYSTEM_KEY",
            duplicate_key_code="DUPLICATE_MDM_SYSTEM_KEY",
            unsupported_key_code="UNSUPPORTED_MDM_SYSTEM",
        )

    def register(self, adapter: MdmEgressPort) -> Result[None, DomainError]:
        return self._inner.register(adapter)

    def register_or_replace(self, adapter: MdmEgressPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(adapter)

    def resolve(self, target_system: StrEnum | str) -> Result[MdmEgressPort, DomainError]:
        return self._inner.resolve(target_system)

    @property
    def registered_systems(self) -> tuple[str, ...]:
        return self._inner.registered_keys


__all__ = [
    "BatchDeliveryMetadata",
    "DeviceControlCommand",
    "ErpSyncResult",
    "HesConnectorPort",
    "HesConnectorRegistry",
    "HesDispatchAck",
    "HesSliceDispatchSpec",
    "KeyedAdapterRegistry",
    "MdmEgressPort",
    "MdmEgressRegistry",
    "OutageAlertReceipt",
    "OutboundSourceRefType",
    "to_delivery_failure",
]
