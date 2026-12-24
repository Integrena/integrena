"""Stage 3 ERP entity delivery replay helper (ServiceOrder, WorkOrder, MeterAsset)."""

from __future__ import annotations

from dataclasses import replace

from temporalio import activity

from delivery_ledger import DeliveryLedgerEntry, IdempotencyPayloadMismatchError
from energy.data.erp import ErpConnectorRegistry
from energy.domain.models import (
    GemEntityType,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.use_cases.replay.contracts import (
    ReplayKind,
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import REPLAY_ID_PREFIX
from seedwork import JsonDict, generate_id
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


def merge_json_override(base: JsonDict | None, override: JsonDict | None) -> JsonDict:
    merged: JsonDict = dict(base) if base is not None else {}
    if override:
        for key, value in override.items():
            merged[key] = value
    return merged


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

    if entry.entity_type == GemEntityType.SERVICE_ORDER:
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
        sync_res = await connector.sync_service_order(order, idempotency_key=primary_key)
        if sync_res.is_err and isinstance(sync_res.unwrap_err(), IdempotencyPayloadMismatchError):
            sync_res = await connector.sync_service_order(order, idempotency_key=fallback_key)
    elif entry.entity_type == GemEntityType.WORK_ORDER:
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
        sync_res = await connector.sync_work_order(work_order, idempotency_key=primary_key)
        if sync_res.is_err and isinstance(sync_res.unwrap_err(), IdempotencyPayloadMismatchError):
            sync_res = await connector.sync_work_order(work_order, idempotency_key=fallback_key)
    elif entry.entity_type == GemEntityType.METER_ASSET:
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
        sync_res = await connector.sync_meter_asset(
            asset, idempotency_key=primary_key, hes_binding=hes_binding
        )
        if sync_res.is_err and isinstance(sync_res.unwrap_err(), IdempotencyPayloadMismatchError):
            sync_res = await connector.sync_meter_asset(
                asset, idempotency_key=fallback_key, hes_binding=hes_binding
            )
    else:
        raise_temporal_non_retryable_error(
            code="UNSUPPORTED_ERP_REPLAY_ENTITY",
            message=(f"ERP delivery replay does not support entity_type '{entry.entity_type}'."),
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
