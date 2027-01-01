"""Thin zero-HTTP gateways bridging Remote Disconnection ports to Root-2 connectors + mappers."""

from __future__ import annotations

from datetime import datetime

from connectors.apps.sap_isu.entities.billing_status import CisBillingStatusClient
from connectors.runtime.hes_command_router import ConnectionRoutedHesCommandTransport
from connectors.runtime.mdm_delivery import (
    MdmCallbackDeliveryRequest,
    MdmOutboundDeliveryTransport,
)
from delivery_ledger.domain import DeliveryReceipt
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
    EnergyConnectionCategory,
    EnergyEntity,
)
from energy.domain.rules import MeterBillingStatusSnapshot
from energy.mappers.cis import map_cis_wire_to_billing_snapshots
from energy.mappers.hes_commands import (
    build_hes_cancel_wire_request,
    build_hes_dispatch_wire_request,
    classify_hes_wire_dispatch_outcome,
)
from energy.mappers.mdms_profile_kafka.command_payloads import build_mdm_callback_parts
from energy.use_cases.remote_disconnection.ports import (
    CisBillingPort,
    HesCommandCancelResult,
    HesCommandDispatchResult,
    HesDeviceCommandPort,
    MdmCommandCallbackPort,
)
from seedwork import DomainError, Result

ENERGY_HES_COMMANDS_TOPIC_PREFIX = "energy.hes.commands"
ENERGY_MDM_CALLBACK_TOPIC = "energy.mdm.command_callbacks"


class HesDeviceCommandGateway(HesDeviceCommandPort):
    """Maps DeviceCommand -> Root-2 ConnectionRoutedHesCommandTransport (zero raw HTTP)."""

    def __init__(self, *, transport: ConnectionRoutedHesCommandTransport) -> None:
        self._transport = transport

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
    ) -> Result[HesCommandDispatchResult, DomainError]:
        wire_req = build_hes_dispatch_wire_request(
            batch_id=batch_id,
            command=command,
            hes_vendor=hes_vendor,
            hes_device_id=hes_device_id,
            hes_connection_id=hes_connection_id,
            command_type=command_type,
            correlation_id=correlation_id,
            expires_at_utc=expires_at_utc,
        )
        res = await self._transport.dispatch_command(wire_req)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        out = res.unwrap()
        dispatch_mode, terminal_tuple = classify_hes_wire_dispatch_outcome(out)
        return Result.ok(
            HesCommandDispatchResult(
                hes_vendor=out.hes_vendor,
                hes_connection_id=out.hes_connection_id,
                hes_transport=out.hes_transport,
                hes_command_id=out.hes_command_id,
                dispatch_mode=dispatch_mode,
                dispatched_at_utc=out.dispatched_at_utc,
                terminal_status=terminal_tuple[0] if terminal_tuple is not None else None,
                outcome_reason_code=terminal_tuple[1] if terminal_tuple is not None else None,
                outcome_detail=terminal_tuple[2] if terminal_tuple is not None else None,
                delivery_ledger_id=out.delivery_ledger_id,
                was_idempotent_replay=out.was_idempotent_replay,
            )
        )

    async def cancel_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]:
        wire_req = build_hes_cancel_wire_request(
            batch_id=batch_id,
            command=command,
            reason=reason,
            correlation_id=correlation_id,
        )
        res = await self._transport.cancel_command(wire_req)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        out = res.unwrap()
        return Result.ok(
            HesCommandCancelResult(
                hes_vendor=out.hes_vendor,
                hes_command_id=out.hes_command_id,
                cancelled=out.cancelled,
                detail=out.detail,
                delivery_ledger_id=out.delivery_ledger_id,
            )
        )


class MdmCommandCallbackGateway(MdmCommandCallbackPort):
    """Maps DeviceCommandBatch -> Root-2 MdmOutboundDeliveryTransport (zero raw HTTP)."""

    def __init__(self, *, transport: MdmOutboundDeliveryTransport) -> None:
        self._transport = transport

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]:
        parts = build_mdm_callback_parts(
            batch=batch,
            commands=commands,
            event_kind=event_kind,
            correlation_id=correlation_id,
        )
        return await self._transport.deliver(
            MdmCallbackDeliveryRequest(
                batch_id=batch.id,
                external_batch_id=batch.external_batch_id,
                source_system=batch.source_system,
                callback_transport=batch.callback_transport,
                callback_target=batch.callback_target,
                entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
                event_kind=event_kind,
                idempotency_key=idempotency_key,
                correlation_id=correlation_id,
                command_count=len(commands),
                parts=parts,
                mdm_category=EnergyConnectionCategory.MDM.value,
                default_kafka_topic=ENERGY_MDM_CALLBACK_TOPIC,
            )
        )


class CisBillingGateway(CisBillingPort):
    """Maps Root-2 CisBillingStatusClient wire DTOs -> Energy MeterBillingStatusSnapshot."""

    def __init__(self, *, client: CisBillingStatusClient) -> None:
        self._client = client

    async def fetch_billing_status(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]:
        res = await self._client.fetch_billing_status_wire(
            account_numbers, correlation_id=correlation_id
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(map_cis_wire_to_billing_snapshots(res.unwrap()))


__all__ = [
    "ENERGY_HES_COMMANDS_TOPIC_PREFIX",
    "ENERGY_MDM_CALLBACK_TOPIC",
    "CisBillingGateway",
    "HesDeviceCommandGateway",
    "MdmCommandCallbackGateway",
]
