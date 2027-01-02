"""Egress ERP entity delivery replay helper (ServiceOrder, WorkOrder, MeterAsset)."""

from __future__ import annotations

from dataclasses import replace

from temporalio import activity

from connectors.apps.sap_isu.entities.operations import (
    SAP_DEVICES_PATH,
    SAP_SERVICE_ORDERS_PATH,
    SAP_WORK_ORDERS_PATH,
)
from connectors.runtime.erp_registry import ErpConnectorRegistry
from delivery_ledger import DeliveryLedgerEntry, IdempotencyPayloadMismatchError
from energy.domain.models import (
    EnergyEntity,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.mappers.sap_isu import (
    build_meter_asset_payload,
    build_service_order_payload,
    build_work_order_payload,
)
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import REPLAY_ID_PREFIX, merge_json_override
from seedwork import JsonDict, ReplayKind, generate_id
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


async def replay_erp_delivery_entry(
    entry: DeliveryLedgerEntry,
    cmd: ReplayWorkflowInput,
    *,
    erp_registry: ErpConnectorRegistry,
    service_order_repo: ServiceOrderRepositoryPort | None,
    work_order_repo: WorkOrderRepositoryPort | None,
    meter_asset_repo: MeterAssetRepositoryPort | None,
    hes_binding_repo: MeterHesBindingRepositoryPort | None,
) -> ReplayWorkflowOutcomeDto:
    erp_res = erp_registry.resolve(entry.target_system)
    if erp_res.is_err:
        raise_temporal_for_domain_error(erp_res.unwrap_err())
    connector = erp_res.unwrap()

    if activity.in_activity():
        activity.heartbeat(f"delivery_replay:erp:{entry.id}")

    replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
    primary_key = (
        f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
        if cmd.payload_override
        else entry.idempotency_key
    )
    fallback_key = f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]

    entity_type: str
    canonical_id: str
    endpoint_path: str
    payload: JsonDict
    correlation_id: str | None = None

    if entry.entity_type == EnergyEntity.SERVICE_ORDER:
        if service_order_repo is None:
            raise_temporal_non_retryable_error(
                code="SERVICE_ORDER_REPO_UNAVAILABLE",
                message="ServiceOrderRepositoryPort is required to replay SERVICE_ORDER deliveries.",
            )
        order = await service_order_repo.get_by_id(entry.entity_id) if entry.entity_id else None
        if order is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"ServiceOrder '{entry.entity_id}' not found for delivery replay.",
            )
        if cmd.payload_override:
            order = replace(
                order, payload=merge_json_override(dict(order.payload), cmd.payload_override)
            )
        installation_id = await connector.resolve_external_id(
            entity_type=EnergyEntity.SERVICE_POINT.value,
            canonical_id=order.service_point_id,
            override=None,
        )
        entity_type = EnergyEntity.SERVICE_ORDER.value
        canonical_id = order.id
        endpoint_path = SAP_SERVICE_ORDERS_PATH
        payload = build_service_order_payload(order, installation_id=installation_id)
        correlation_id = order.correlation_id
    elif entry.entity_type == EnergyEntity.WORK_ORDER:
        if work_order_repo is None:
            raise_temporal_non_retryable_error(
                code="WORK_ORDER_REPO_UNAVAILABLE",
                message="WorkOrderRepositoryPort is required to replay WORK_ORDER deliveries.",
            )
        work_order = await work_order_repo.get_by_id(entry.entity_id) if entry.entity_id else None
        if work_order is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"WorkOrder '{entry.entity_id}' not found for delivery replay.",
            )
        if cmd.payload_override:
            work_order = replace(
                work_order,
                payload=merge_json_override(dict(work_order.payload), cmd.payload_override),
            )
        installation_id = await connector.resolve_external_id(
            entity_type=EnergyEntity.SERVICE_POINT.value,
            canonical_id=work_order.service_point_id,
            override=None,
        )
        entity_type = EnergyEntity.WORK_ORDER.value
        canonical_id = work_order.id
        endpoint_path = SAP_WORK_ORDERS_PATH
        payload = build_work_order_payload(work_order, installation_id=installation_id)
        correlation_id = work_order.correlation_id
    elif entry.entity_type == EnergyEntity.METER_ASSET:
        if meter_asset_repo is None:
            raise_temporal_non_retryable_error(
                code="METER_ASSET_REPO_UNAVAILABLE",
                message="MeterAssetRepositoryPort is required to replay METER_ASSET deliveries.",
            )
        asset = (
            await meter_asset_repo.get_current_by_serial(entry.entity_id)
            if entry.entity_id
            else None
        )
        if asset is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"MeterAsset '{entry.entity_id}' not found for delivery replay.",
            )
        hes_binding = (
            await hes_binding_repo.get_by_serial(asset.meter_serial)
            if hes_binding_repo is not None
            else None
        )
        installation_id = await connector.resolve_external_id(
            entity_type=EnergyEntity.SERVICE_POINT.value,
            canonical_id=asset.service_point_code,
            override=None,
        )
        entity_type = EnergyEntity.METER_ASSET.value
        canonical_id = asset.meter_serial
        endpoint_path = SAP_DEVICES_PATH
        payload = build_meter_asset_payload(
            asset, installation_id=installation_id, hes_binding=hes_binding
        )
    else:
        raise_temporal_non_retryable_error(
            code="UNSUPPORTED_ERP_REPLAY_ENTITY",
            message=f"ERP delivery replay does not support entity_type '{entry.entity_type}'.",
        )

    sync_res = await connector.upsert_entity(
        entity_type=entity_type,
        canonical_id=canonical_id,
        endpoint_path=endpoint_path,
        payload=payload,
        idempotency_key=primary_key,
        correlation_id=correlation_id,
    )
    if sync_res.is_err and isinstance(sync_res.unwrap_err(), IdempotencyPayloadMismatchError):
        sync_res = await connector.upsert_entity(
            entity_type=entity_type,
            canonical_id=canonical_id,
            endpoint_path=endpoint_path,
            payload=payload,
            idempotency_key=fallback_key,
            correlation_id=correlation_id,
        )
    if sync_res.is_err:
        raise_temporal_for_domain_error(sync_res.unwrap_err())
    erp_outcome = sync_res.unwrap()
    delivery_ledger_id = (
        erp_outcome.delivery_receipt.delivery_ledger_id
        if erp_outcome.delivery_receipt is not None
        else None
    )
    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.DELIVERY_REPLAY.value,
        target_id=cmd.target_id,
        status="COMPLETED",
        detail=(
            f"Re-delivered {entry.entity_type} '{entry.entity_id}' to "
            f"'{entry.target_system}' (ack={erp_outcome.external_entity_id})"
        ),
        delivery_ledger_id=delivery_ledger_id,
        external_ack_id=erp_outcome.external_entity_id,
        promoted_row_count=entry.record_count,
    )
