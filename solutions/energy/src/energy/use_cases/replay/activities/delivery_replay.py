"""Egress delivery replay orchestrating Open-Closed MDM, ERP, OMS, and HES replay handlers."""

from __future__ import annotations

import hashlib
import json

import structlog
from temporalio import activity

from connectors.runtime.erp_registry import ErpConnectorRegistry
from connectors.runtime.outbound import BatchDeliveryMetadata, MdmEgressRegistry
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliveryStatus,
    IdempotencyPayloadMismatchError,
)
from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    EnergyEntity,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.use_cases.replay.activities._erp_delivery_replay import (
    replay_erp_delivery_entry,
)
from energy.use_cases.replay.activities.egress_registry import (
    EgressReplayHandlerPort,
    EgressReplayTargetRegistry,
)
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import REPLAY_ID_PREFIX, merge_json_override
from security import scrub_string_value
from seedwork import ReplayKind, generate_id
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_DEFAULT_SILVER_EGRESS_TARGET_SYSTEM = "oracle_mdm"


class MdmEgressReplayHandler:
    """OCP handler re-driving failed/retrying MDM Silver batch deliveries."""

    def __init__(
        self,
        *,
        mdm_registry: MdmEgressRegistry | None,
        object_storage: ObjectStoragePort,
        batch_manifest_repo: BatchManifestRepositoryPort | None,
        max_decoded_table_bytes: int,
    ) -> None:
        self._mdm_registry = mdm_registry
        self._object_storage = object_storage
        self._batch_manifest_repo = batch_manifest_repo
        self._max_decoded_table_bytes = max_decoded_table_bytes

    @property
    def handler_name(self) -> str:
        return "mdm"

    def can_handle(self, entry: DeliveryLedgerEntry) -> bool:
        return (
            self._mdm_registry is not None and self._mdm_registry.resolve(entry.target_system).is_ok
        )

    async def replay_entry(
        self, entry: DeliveryLedgerEntry, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto:
        if self._mdm_registry is None:
            raise_temporal_non_retryable_error(
                code="MDM_REGISTRY_UNAVAILABLE",
                message="MdmEgressRegistry is not configured on ReplayActivities.",
            )
        mdm_res = self._mdm_registry.resolve(entry.target_system)
        if mdm_res.is_err:
            raise_temporal_for_domain_error(mdm_res.unwrap_err())
        adapter = mdm_res.unwrap()

        if activity.in_activity():
            activity.heartbeat(f"delivery_replay:mdm:{entry.id}")

        artifact_uri = cmd.artifact_uri or entry.outbound_payload_uri
        if artifact_uri and not cmd.payload_override:
            blob_res = await self._object_storage.get_bytes(artifact_uri)
            if blob_res.is_err:
                raise_temporal_for_domain_error(blob_res.unwrap_err())
            payload_bytes = blob_res.unwrap()
            if len(payload_bytes) > self._max_decoded_table_bytes:
                raise_temporal_non_retryable_error(
                    code="SILVER_PAYLOAD_TOO_LARGE",
                    message=(
                        f"Replay artifact '{artifact_uri}' ({len(payload_bytes)} bytes) exceeds "
                        f"configured memory budget ({self._max_decoded_table_bytes} bytes)."
                    ),
                )
        else:
            merged_body = merge_json_override(entry.request_payload_json, cmd.payload_override)
            payload_bytes = json.dumps(merged_body, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )

        payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        reuse_key = payload_sha256 == entry.payload_sha256 and not cmd.payload_override
        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        idempotency_key = (
            entry.idempotency_key
            if reuse_key
            else f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
        )
        batch_ref_id = entry.entity_id or entry.id
        source_batch: BatchManifest | None = (
            await self._batch_manifest_repo.get_by_id(batch_ref_id)
            if self._batch_manifest_repo is not None and entry.entity_id is not None
            else None
        )
        metadata = BatchDeliveryMetadata(
            batch_id=batch_ref_id,
            hes_vendor=source_batch.hes_vendor if source_batch is not None else entry.target_system,
            record_count=entry.record_count,
            payload_sha256=payload_sha256,
            correlation_id=cmd.correlation_id or entry.correlation_id or cmd.trace_id,
            silver_uri=artifact_uri,
            entity_type=entry.entity_type or EnergyEntity.BATCH.value,
            contains_pii=entry.contains_pii,
        )
        deliver_res = await adapter.deliver_silver_batch(
            payload_bytes=payload_bytes,
            idempotency_key=idempotency_key,
            metadata=metadata,
        )
        if deliver_res.is_err and isinstance(
            deliver_res.unwrap_err(), IdempotencyPayloadMismatchError
        ):
            deliver_res = await adapter.deliver_silver_batch(
                payload_bytes=payload_bytes,
                idempotency_key=f"{entry.idempotency_key}:replay:{replay_suffix}"[:256],
                metadata=metadata,
            )
        if deliver_res.is_err:
            raise_temporal_for_domain_error(deliver_res.unwrap_err())
        receipt = deliver_res.unwrap()
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Delivered replay to '{entry.target_system}' "
                f"(ledger={receipt.delivery_ledger_id}, ack={receipt.external_ack_id or 'none'})"
            ),
            output_artifact_uri=artifact_uri,
            delivery_ledger_id=receipt.delivery_ledger_id,
            external_ack_id=receipt.external_ack_id,
            promoted_row_count=entry.record_count,
        )


class ErpEgressReplayHandler:
    """OCP handler re-driving failed/retrying ERP entity deliveries."""

    def __init__(
        self,
        *,
        erp_registry: ErpConnectorRegistry | None,
        service_order_repo: ServiceOrderRepositoryPort | None,
        work_order_repo: WorkOrderRepositoryPort | None,
        meter_asset_repo: MeterAssetRepositoryPort | None,
        hes_binding_repo: MeterHesBindingRepositoryPort | None,
    ) -> None:
        self._erp_registry = erp_registry
        self._service_order_repo = service_order_repo
        self._work_order_repo = work_order_repo
        self._meter_asset_repo = meter_asset_repo
        self._hes_binding_repo = hes_binding_repo

    @property
    def handler_name(self) -> str:
        return "erp"

    def can_handle(self, entry: DeliveryLedgerEntry) -> bool:
        return (
            self._erp_registry is not None and self._erp_registry.resolve(entry.target_system).is_ok
        )

    async def replay_entry(
        self, entry: DeliveryLedgerEntry, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto:
        if self._erp_registry is None:
            raise_temporal_non_retryable_error(
                code="ERP_REGISTRY_UNAVAILABLE",
                message="ErpConnectorRegistry is not configured on ReplayActivities.",
            )
        return await replay_erp_delivery_entry(
            entry,
            cmd,
            erp_registry=self._erp_registry,
            service_order_repo=self._service_order_repo,
            work_order_repo=self._work_order_repo,
            meter_asset_repo=self._meter_asset_repo,
            hes_binding_repo=self._hes_binding_repo,
        )


async def execute_delivery_replay(
    cmd: ReplayWorkflowInput,
    *,
    object_storage: ObjectStoragePort,
    delivery_ledger_repo: DeliveryLedgerRepositoryPort | None,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    egress_registry: EgressReplayTargetRegistry,
    mdm_registry: MdmEgressRegistry | None,
    max_decoded_table_bytes: int,
) -> ReplayWorkflowOutcomeDto:
    """Replay any DeliveryLedgerEntry via OCP EgressReplayTargetRegistry or deliver a Silver batch."""
    if delivery_ledger_repo is not None:
        entry = await delivery_ledger_repo.get_by_id(cmd.target_id)
        if entry is not None:
            if entry.status in (DeliveryStatus.DELIVERED, DeliveryStatus.IN_FLIGHT):
                raise_temporal_non_retryable_error(
                    code="DELIVERY_ALREADY_FINALIZED",
                    message=(
                        f"Delivery '{entry.id}' is currently {entry.status.value} "
                        "and cannot be replayed."
                    ),
                )
            handler_res = egress_registry.resolve(entry)
            if handler_res.is_err:
                raise_temporal_for_domain_error(handler_res.unwrap_err())
            return await handler_res.unwrap().replay_entry(entry, cmd)

    if activity.in_activity():
        activity.heartbeat(f"delivery_replay:silver:{cmd.target_id}")

    batch: BatchManifest | None = (
        await batch_manifest_repo.get_by_id(cmd.target_id)
        if batch_manifest_repo is not None
        else None
    )
    silver_uri = cmd.artifact_uri or (batch.silver_uri if batch is not None else None)
    if not silver_uri or not silver_uri.strip():
        raise_temporal_non_retryable_error(
            code="SILVER_ARTIFACT_MISSING",
            message=f"No Silver artifact URI or DeliveryLedgerEntry found for '{cmd.target_id}'.",
        )
    silver_uri = silver_uri.strip()
    blob_res = await object_storage.get_bytes(silver_uri)
    if blob_res.is_err:
        raise_temporal_for_domain_error(blob_res.unwrap_err())
    payload_bytes = blob_res.unwrap()
    if len(payload_bytes) > max_decoded_table_bytes:
        raise_temporal_non_retryable_error(
            code="SILVER_PAYLOAD_TOO_LARGE",
            message=(
                f"Silver payload '{silver_uri}' ({len(payload_bytes)} bytes) exceeds "
                f"configured memory budget ({max_decoded_table_bytes} bytes)."
            ),
        )

    target_system = _DEFAULT_SILVER_EGRESS_TARGET_SYSTEM
    if cmd.payload_override and isinstance(cmd.payload_override.get("target_system"), str):
        candidate = str(cmd.payload_override["target_system"]).strip().lower()
        if candidate:
            target_system = candidate

    if mdm_registry is None:
        raise_temporal_non_retryable_error(
            code="MDM_REGISTRY_UNAVAILABLE",
            message="MdmEgressRegistry is not configured on ReplayActivities.",
        )
    mdm_res = mdm_registry.resolve(target_system)
    if mdm_res.is_err:
        raise_temporal_for_domain_error(mdm_res.unwrap_err())
    adapter = mdm_res.unwrap()

    replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
    metadata = BatchDeliveryMetadata(
        batch_id=batch.id if batch is not None else cmd.target_id,
        hes_vendor=batch.hes_vendor if batch is not None else target_system,
        record_count=batch.valid_row_count if batch is not None else 0,
        payload_sha256=hashlib.sha256(payload_bytes).hexdigest(),
        correlation_id=cmd.correlation_id or cmd.trace_id,
        silver_uri=silver_uri,
        entity_type=EnergyEntity.BATCH.value,
        contains_pii=False,
    )
    deliver_res = await adapter.deliver_silver_batch(
        payload_bytes=payload_bytes,
        idempotency_key=f"replay:silver:{cmd.target_id}:{replay_suffix}"[:256],
        metadata=metadata,
    )
    if deliver_res.is_err:
        raise_temporal_for_domain_error(deliver_res.unwrap_err())
    receipt = deliver_res.unwrap()

    if (
        batch is not None
        and batch.status is BatchStatus.NORMALIZED
        and batch_manifest_repo is not None
    ):
        delivered_res = batch.mark_delivered()
        if delivered_res.is_ok:
            save_res = await batch_manifest_repo.save(delivered_res.unwrap())
            if save_res.is_err:
                logger.error(
                    "replay_manifest_status_save_failed",
                    batch_id=batch.id,
                    error_code=save_res.unwrap_err().code,
                    error_message=scrub_string_value(save_res.unwrap_err().message),
                )

    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.DELIVERY_REPLAY.value,
        target_id=cmd.target_id,
        status="COMPLETED",
        detail=(
            f"Delivered Silver batch '{cmd.target_id}' to '{target_system}' "
            f"(ledger={receipt.delivery_ledger_id}, ack={receipt.external_ack_id or 'none'})"
        ),
        output_artifact_uri=silver_uri,
        delivery_ledger_id=receipt.delivery_ledger_id,
        external_ack_id=receipt.external_ack_id,
        promoted_row_count=metadata.record_count,
    )


__all__ = [
    "EgressReplayHandlerPort",
    "EgressReplayTargetRegistry",
    "ErpEgressReplayHandler",
    "MdmEgressReplayHandler",
    "execute_delivery_replay",
]
