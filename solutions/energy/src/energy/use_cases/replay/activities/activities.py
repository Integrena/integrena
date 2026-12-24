"""Thin Temporal activity facade dispatching Stage 0-3 replays via MappingProxyType registry."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from types import MappingProxyType

import structlog
from temporalio import activity

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from delivery_ledger import DeliveryLedgerRepositoryPort
from energy.data.erp import ErpConnectorRegistry
from energy.domain.models import (
    BatchManifestRepositoryPort,
    ExtractionJobRepositoryPort,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.domain.vee.engine_rules import PolarsPreVeeEngine
from energy.domain.vee.ports import VendorParserRegistryPort
from energy.domain.vee.schemas import MAX_UNCOMPRESSED_TABLE_BYTES
from energy.domain.vee.sinks import ParquetSilverSink
from energy.mappers.parsers import default_vendor_parser_registry
from energy.use_cases.replay.activities.bronze_replay import execute_bronze_replay
from energy.use_cases.replay.activities.delivery_replay import execute_delivery_replay
from energy.use_cases.replay.activities.hes_replay import execute_slice_replay
from energy.use_cases.replay.activities.quarantine_replay import execute_quarantine_reprocess
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from seedwork import ReplayKind
from storage import ObjectStoragePort
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)

type _ReplayHandlerFn = Callable[[ReplayWorkflowInput], Awaitable[ReplayWorkflowOutcomeDto]]


class ReplayActivities:
    """Executes real Stage 0-3 replays across HES, Bronze Pre-VEE, Quarantine, and MDM/ERP Egress."""

    def __init__(
        self,
        *,
        extraction_job_repo: ExtractionJobRepositoryPort,
        object_storage: ObjectStoragePort,
        batch_manifest_repo: BatchManifestRepositoryPort | None = None,
        meter_asset_repo: MeterAssetRepositoryPort | None = None,
        hes_binding_repo: MeterHesBindingRepositoryPort | None = None,
        delivery_ledger_repo: DeliveryLedgerRepositoryPort | None = None,
        service_order_repo: ServiceOrderRepositoryPort | None = None,
        work_order_repo: WorkOrderRepositoryPort | None = None,
        hes_registry: HesConnectorRegistry | None = None,
        mdm_registry: MdmEgressRegistry | None = None,
        erp_registry: ErpConnectorRegistry | None = None,
        parser_registry: VendorParserRegistryPort | None = None,
        pre_vee_engine: PolarsPreVeeEngine | None = None,
        max_decoded_table_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if max_decoded_table_bytes <= 0:
            raise ValueError("max_decoded_table_bytes must be positive.")
        self._extraction_job_repo = extraction_job_repo
        self._object_storage = object_storage
        self._batch_manifest_repo = batch_manifest_repo
        self._meter_asset_repo = meter_asset_repo
        self._hes_binding_repo = hes_binding_repo
        self._delivery_ledger_repo = delivery_ledger_repo
        self._service_order_repo = service_order_repo
        self._work_order_repo = work_order_repo
        self._hes_registry = hes_registry
        self._mdm_registry = mdm_registry
        self._erp_registry = erp_registry
        self._parser_registry = parser_registry or default_vendor_parser_registry()
        self._pre_vee_engine = pre_vee_engine or PolarsPreVeeEngine()
        self._silver_sink = ParquetSilverSink(object_storage)
        self._max_decoded_table_bytes = max_decoded_table_bytes
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._handlers: MappingProxyType[ReplayKind, _ReplayHandlerFn] = MappingProxyType(
            {
                ReplayKind.SLICE_REPLAY: self._run_slice_replay,
                ReplayKind.BRONZE_REPLAY: self._run_bronze_replay,
                ReplayKind.QUARANTINE_REPROCESS: self._run_quarantine_reprocess,
                ReplayKind.DELIVERY_REPLAY: self._run_delivery_replay,
            }
        )

    async def _run_slice_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        return await execute_slice_replay(
            cmd,
            extraction_job_repo=self._extraction_job_repo,
            object_storage=self._object_storage,
            hes_binding_repo=self._hes_binding_repo,
            hes_registry=self._hes_registry,
            clock=self._clock,
        )

    async def _run_bronze_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        return await execute_bronze_replay(
            cmd,
            object_storage=self._object_storage,
            batch_manifest_repo=self._batch_manifest_repo,
            meter_asset_repo=self._meter_asset_repo,
            parser_registry=self._parser_registry,
            pre_vee_engine=self._pre_vee_engine,
            silver_sink=self._silver_sink,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
            clock=self._clock,
        )

    async def _run_quarantine_reprocess(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        return await execute_quarantine_reprocess(
            cmd,
            object_storage=self._object_storage,
            batch_manifest_repo=self._batch_manifest_repo,
            meter_asset_repo=self._meter_asset_repo,
            pre_vee_engine=self._pre_vee_engine,
            silver_sink=self._silver_sink,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
            clock=self._clock,
        )

    async def _run_delivery_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        return await execute_delivery_replay(
            cmd,
            object_storage=self._object_storage,
            delivery_ledger_repo=self._delivery_ledger_repo,
            batch_manifest_repo=self._batch_manifest_repo,
            service_order_repo=self._service_order_repo,
            work_order_repo=self._work_order_repo,
            meter_asset_repo=self._meter_asset_repo,
            hes_binding_repo=self._hes_binding_repo,
            mdm_registry=self._mdm_registry,
            erp_registry=self._erp_registry,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.execute_replay")
    async def execute_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        """Route to the Stage 0-3 replay handler matching cmd.replay_kind."""
        normalized_kind = cmd.replay_kind.strip().upper()
        try:
            kind = ReplayKind(normalized_kind)
        except ValueError:
            raise_temporal_non_retryable_error(
                code="UNSUPPORTED_REPLAY_KIND",
                message=f"Unsupported replay_kind '{cmd.replay_kind}'.",
            )

        handler = self._handlers[kind]
        outcome = await handler(cmd)

        logger.info(
            "replay_executed",
            replay_kind=outcome.replay_kind,
            target_id=outcome.target_id,
            correlation_id=cmd.correlation_id,
            actor_subject=cmd.actor_subject,
            trace_id=cmd.trace_id,
            status=outcome.status,
            output_artifact_uri=outcome.output_artifact_uri,
            delivery_ledger_id=outcome.delivery_ledger_id,
            external_ack_id=outcome.external_ack_id,
            promoted_row_count=outcome.promoted_row_count,
            detail=outcome.detail,
        )
        return outcome
