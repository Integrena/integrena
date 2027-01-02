"""Siemens EnergyIP HES outbound entity operations."""

from __future__ import annotations

from connectors.runtime.hes_rest import execute_rest_hes_dispatch
from connectors.runtime.outbound import (
    DeviceControlCommand,
    HesDispatchAck,
    HesSliceDispatchSpec,
)
from delivery_ledger import DeliveryExecutorPort
from http_client import HttpClientPort
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, JsonDict, Result


class SiemensEnergyIpHesConnector:
    """Stateless outbound REST connector for Siemens EnergyIP."""

    def __init__(
        self,
        *,
        base_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._base_url = validate_endpoint_url_format(base_url, field_name="base_url")
        self._http = http_client
        self._delivery = delivery_executor

    @property
    def vendor_key(self) -> str:
        return "siemens"

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, DomainError]:
        payload: JsonDict = {
            "correlation_id": slice_spec.correlation_id,
            "slice_id": slice_spec.slice_id,
            "endpoint_key": slice_spec.hes_endpoint_key,
            "meter_identifiers": list(slice_spec.meter_serials),
            "interval_start": slice_spec.range_start_utc.isoformat(),
            "interval_end": slice_spec.range_end_utc.isoformat(),
            "callback_url": slice_spec.callback_url,
        }
        return await execute_rest_hes_dispatch(
            vendor_key=self.vendor_key,
            endpoint_url=f"{self._base_url}/energyip/v1/reads/extract",
            http_client=self._http,
            delivery_executor=self._delivery,
            idempotency_key=(
                (slice_spec.idempotency_key or "").strip()
                or f"hes:{self.vendor_key}:{slice_spec.slice_id}"
            ),
            entity_type=slice_spec.entity_type,
            entity_id=slice_spec.slice_id if slice_spec.entity_type else None,
            contains_pii=slice_spec.contains_pii,
            fallback_ack_id=f"{self.vendor_key}:{slice_spec.slice_id}",
            correlation_id=slice_spec.correlation_id,
            record_count=len(slice_spec.meter_serials),
            payload=payload,
        )

    async def send_device_command(
        self,
        command: DeviceControlCommand,
    ) -> Result[HesDispatchAck, DomainError]:
        payload: JsonDict = {
            "command_id": command.command_id,
            "correlation_id": command.correlation_id,
            "meter_identifier": command.meter_serial,
            "device_id": command.hes_device_id,
            "operation": str(command.command_type),
            "reason": command.reason,
            "requested_at_utc": command.requested_at_utc.isoformat(),
        }
        return await execute_rest_hes_dispatch(
            vendor_key=self.vendor_key,
            endpoint_url=f"{self._base_url}/energyip/v1/commands",
            http_client=self._http,
            delivery_executor=self._delivery,
            idempotency_key=(
                (command.idempotency_key or "").strip()
                or f"cmd:{self.vendor_key}:{command.command_id}"
            ),
            entity_type=command.entity_type,
            entity_id=command.command_id if command.entity_type else None,
            contains_pii=command.contains_pii,
            fallback_ack_id=f"{self.vendor_key}:{command.command_id}",
            correlation_id=command.correlation_id,
            record_count=1,
            payload=payload,
        )


__all__ = ["SiemensEnergyIpHesConnector"]
