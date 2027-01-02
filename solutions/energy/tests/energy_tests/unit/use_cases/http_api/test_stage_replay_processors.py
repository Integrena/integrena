"""Unit tests for Universal 3-Checkpoint Energy ReplayProcessors (INGRESS, QUARANTINE, EGRESS)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditQueryPort, RawEventStatus
from energy.domain.models import BatchManifestRepositoryPort, ExtractionJobRepositoryPort
from energy.use_cases.bulk_ami_extract.temporal_ops import EnergyTemporalOpsAdapter
from energy.use_cases.replay.processors import (
    EgressReplayProcessor,
    IngressReplayProcessor,
    QuarantineReplayProcessor,
    build_energy_stage_processors,
)
from replay import (
    ExecuteReplayCommandDTO,
    RawEventReplayReceipt,
    RawEventReplayRequest,
    ReplayExecutionEngine,
    ReplayPreviewRequestDTO,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
    UniversalReplayCoordinator,
)
from seedwork import DomainError, Result

from ._energy_fakes import (
    FakeEnergyTemporalOps,
    FakeObjectStorage,
    FakeReplayDispatcherPort,
    FakeWorkflowQueryPort,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    InMemoryReplayLedger,
    sample_replay_records,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _FakeRawEventQuery:
    def __init__(self, events: tuple[RawEventAudit, ...]) -> None:
        self._by_id = {e.id: e for e in events}

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self._by_id.get(event_id)


class _FakeRawEventReplayer:
    def __init__(self) -> None:
        self.requests: list[RawEventReplayRequest] = []

    async def replay_raw_event(
        self, request: RawEventReplayRequest
    ) -> Result[RawEventReplayReceipt, DomainError]:
        self.requests.append(request)
        return Result.ok(
            RawEventReplayReceipt(
                raw_event_id=request.raw_event_id,
                new_trace_id=request.new_trace_id,
                execution_engine=ReplayExecutionEngine.KAFKA_STREAM,
                destination="webhooks.ingress.data:0:42",
            )
        )


def _sample_quarantined_raw_event() -> RawEventAudit:
    return RawEventAudit(
        id="ig_evt_quar_1",
        source_system="sap_cis",
        event_type="consumer.updated",
        trace_id="ig_trc_orig_raw",
        correlation_id="sap-corr-1",
        payload_sha256="a" * 64,
        payload_bytes=32,
        request_payload_json={"customer_id": "C-1"},
        status=RawEventStatus.QUARANTINED,
        quarantine_reason_code="SCHEMA_MISMATCH",
        received_at_utc=_NOW,
    )


@pytest.mark.unit
async def test_universal_replay_processors_preview_all_three_checkpoints() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    raw_event = _sample_quarantined_raw_event()
    energy_store = InMemoryEnergyOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    platform_store = InMemoryPlatformOpsStore(deliveries=(failed_delivery, delivered_delivery))
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    dispatcher = FakeReplayDispatcherPort()
    temporal = EnergyTemporalOpsAdapter(
        workflow_query=FakeWorkflowQueryPort(),
        replay_dispatcher=dispatcher,
    )
    coordinator = UniversalReplayCoordinator(InMemoryReplayLedger())
    for processor in build_energy_stage_processors(
        batch_manifest_repo=cast(BatchManifestRepositoryPort, energy_store),
        extraction_job_repo=cast(ExtractionJobRepositoryPort, energy_store),
        platform_ops_store=platform_store,
        object_storage=storage,
        temporal_ops=temporal,
        workflow_dispatcher=dispatcher,
        raw_event_query=cast(RawEventAuditQueryPort, _FakeRawEventQuery((raw_event,))),
        raw_event_replayer=_FakeRawEventReplayer(),
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.INGRESS, failed_slice.id, ReplayTargetType.SLICE, 250),
        (ReplayStage.INGRESS, batch.id, ReplayTargetType.BATCH, 100),
        (ReplayStage.INGRESS, raw_event.id, ReplayTargetType.RAW_EVENT, 1),
        (ReplayStage.QUARANTINE, batch.id, ReplayTargetType.BATCH, 5),
        (ReplayStage.QUARANTINE, raw_event.id, ReplayTargetType.RAW_EVENT, 1),
        (ReplayStage.EGRESS, failed_delivery.id, ReplayTargetType.RECORD, 95),
    )
    for stage, target_id, target_type, expected_count in cases:
        preview = await coordinator.preview(
            ReplayPreviewRequestDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
            )
        )
        assert preview.is_ok
        assert preview.unwrap().total_record_count == expected_count


@pytest.mark.unit
async def test_universal_replay_processors_forward_trace_id_on_every_checkpoint() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    raw_event = _sample_quarantined_raw_event()
    energy_store = InMemoryEnergyOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    platform_store = InMemoryPlatformOpsStore(deliveries=(failed_delivery, delivered_delivery))
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    dispatcher = FakeReplayDispatcherPort()
    raw_replayer = _FakeRawEventReplayer()
    temporal = EnergyTemporalOpsAdapter(
        workflow_query=FakeWorkflowQueryPort(),
        replay_dispatcher=dispatcher,
    )
    coordinator = UniversalReplayCoordinator(InMemoryReplayLedger())
    for processor in build_energy_stage_processors(
        batch_manifest_repo=cast(BatchManifestRepositoryPort, energy_store),
        extraction_job_repo=cast(ExtractionJobRepositoryPort, energy_store),
        platform_ops_store=platform_store,
        object_storage=storage,
        temporal_ops=temporal,
        workflow_dispatcher=dispatcher,
        raw_event_query=cast(RawEventAuditQueryPort, _FakeRawEventQuery((raw_event,))),
        raw_event_replayer=raw_replayer,
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.INGRESS, failed_slice.id, ReplayTargetType.SLICE),
        (ReplayStage.INGRESS, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.QUARANTINE, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.QUARANTINE, raw_event.id, ReplayTargetType.RAW_EVENT),
        (ReplayStage.EGRESS, failed_delivery.id, ReplayTargetType.RECORD),
    )
    minted_traces: list[str] = []
    for idx, (stage, target_id, target_type) in enumerate(cases):
        executed = await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
                actor="usr_admin",
                reason=f"Replay test {stage.value}",
                idempotency_key=f"idem-universal-{idx}",
                original_trace_id="ig_trc_parent_001",
            )
        )
        assert executed.is_ok
        out = executed.unwrap()
        assert out.status is ReplayStatus.IN_FLIGHT
        minted_traces.append(out.trace_id)

    # 4 Temporal dispatches (slice, bronze, quarantine parquet, egress) + 1 Kafka raw event (0 Temporal!)
    assert len(dispatcher.dispatched) == 4
    assert all(
        d.trace_id is not None and d.trace_id.startswith("ig_trc_") for d in dispatcher.dispatched
    )
    assert len(raw_replayer.requests) == 1
    assert raw_replayer.requests[0].new_trace_id == minted_traces[3]
    assert raw_replayer.requests[0].parent_trace_id == "ig_trc_parent_001"


@pytest.mark.unit
async def test_universal_replay_processors_enforce_guardrails() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    energy_store = InMemoryEnergyOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    platform_store = InMemoryPlatformOpsStore(deliveries=(failed_delivery, delivered_delivery))
    storage = FakeObjectStorage({})
    fake_temporal = FakeEnergyTemporalOps()

    ingress = IngressReplayProcessor(
        batch_manifest_repo=cast(BatchManifestRepositoryPort, energy_store),
        extraction_job_repo=cast(ExtractionJobRepositoryPort, energy_store),
        platform_ops_store=platform_store,
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    delivered_slice_res = await ingress.preview_replay(delivered_slice.id)
    assert delivered_slice_res.is_err
    assert delivered_slice_res.unwrap_err().code == "SLICE_ALREADY_DELIVERED"

    missing_bronze = await ingress.preview_replay(batch.id)
    assert missing_bronze.is_err
    assert missing_bronze.unwrap_err().code == "BRONZE_ARTIFACT_MISSING"

    quarantine = QuarantineReplayProcessor(
        batch_manifest_repo=cast(BatchManifestRepositoryPort, energy_store),
        extraction_job_repo=cast(ExtractionJobRepositoryPort, energy_store),
        platform_ops_store=platform_store,
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    missing_q = await quarantine.preview_replay("ig_bat_missing")
    assert missing_q.is_err
    assert missing_q.unwrap_err().code == "REPLAY_TARGET_NOT_FOUND"

    egress = EgressReplayProcessor(
        batch_manifest_repo=cast(BatchManifestRepositoryPort, energy_store),
        extraction_job_repo=cast(ExtractionJobRepositoryPort, energy_store),
        platform_ops_store=platform_store,
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    already_delivered = await egress.preview_replay(delivered_delivery.id)
    assert already_delivered.is_err
    assert already_delivered.unwrap_err().code == "DELIVERY_NOT_REPLAYABLE"
