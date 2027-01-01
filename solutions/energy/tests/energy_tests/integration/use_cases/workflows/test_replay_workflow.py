"""Unit and Temporal integration tests for real 4-stage ReplayWorkflow and ReplayActivities."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from connectors.runtime.erp_registry import ErpConnectorRegistry
from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliveryStatus,
    DeliveryTransport,
)
from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    EnergyEntity,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterHesBinding,
    QuarantineReasonCode,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
)
from energy.domain.vee.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    table_to_parquet_bytes,
)
from energy.manifest import ENERGY_PASSTHROUGH_MODULES
from energy.use_cases.replay.activities import ReplayActivities
from energy.use_cases.replay.contracts import ReplayWorkflowInput
from energy.use_cases.replay.workflow import ReplayWorkflow
from seedwork import DomainError, OpsPage, ReplayKind, Result
from temporal import WorkflowCatalog, WorkflowTaskQueue, build_default_worker

from ._fakes import (
    FakeErpConnector,
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterAssetRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
    InMemoryServiceOrderRepo,
    make_meter_asset,
)


class _StubBatchRepo(BatchManifestRepositoryPort):
    def __init__(self, batches: Sequence[BatchManifest] = ()) -> None:
        self.by_id: dict[str, BatchManifest] = {b.id: b for b in batches}
        self.by_sha: dict[str, BatchManifest] = {b.bronze_sha256: b for b in batches}

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return self.by_id.get(batch_id)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return self.by_sha.get(bronze_sha256)

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        _ = (status, hes_vendor, correlation_id, from_utc, to_utc)
        items = list(self.by_id.values())
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        _ = (hes_vendor, batch_id, source_connection_id)
        items = [b for b in self.by_id.values() if b.silver_uri is not None]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        self.by_id[manifest.id] = manifest
        self.by_sha[manifest.bronze_sha256] = manifest
        return Result.ok(manifest)


class _StubDeliveryRepo(DeliveryLedgerRepositoryPort):
    def __init__(self, entries: Sequence[DeliveryLedgerEntry] = ()) -> None:
        self.by_id: dict[str, DeliveryLedgerEntry] = {e.id: e for e in entries}
        self.by_key: dict[str, DeliveryLedgerEntry] = {e.idempotency_key: e for e in entries}

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.by_id.get(delivery_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return self.by_key.get(idempotency_key)

    async def list_by_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        _ = limit
        clean_type = str(entity_type).strip().upper()
        return tuple(
            e
            for e in self.by_id.values()
            if e.entity_type == clean_type and e.entity_id == entity_id
        )

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        _ = now_utc
        self.by_id[entry.id] = entry
        self.by_key[entry.idempotency_key] = entry
        return Result.ok(DeliveryClaimResult(entry=entry, outcome=DeliveryClaimOutcome.CLAIMED_NEW))

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        self.by_id[entry.id] = entry
        self.by_key[entry.idempotency_key] = entry
        return Result.ok(entry)

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        ids: dict[str, str] = {}
        for entry in entries:
            self.by_id[entry.id] = entry
            self.by_key[entry.idempotency_key] = entry
            ids[entry.idempotency_key] = entry.id
        return Result.ok(ids)

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[object]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


def _sample_quarantine_parquet_bytes(meter_serial: str) -> bytes:
    table = pa.Table.from_pydict(
        {
            "batch_id": ["ig_bat_q1"],
            "original_batch_id": ["ig_bat_q1"],
            "hes_vendor": ["landis_gyr"],
            "hes_endpoint_key": ["lg-west-01"],
            "bronze_uri": ["bronze/landis_gyr/ig_bat_q1.csv"],
            "row_index": [0],
            "meter_serial": [meter_serial],
            "service_point_code": ["SP-10"],
            "profile_type": ["INTERVAL_LOAD"],
            "obis_code": ["1-0:1.8.0"],
            "raw_captured_at": ["2026-06-01T00:15:00Z"],
            "raw_measured_at": ["2026-06-01T00:15:00Z"],
            "interval_minutes": [15],
            "raw_value": ["12.5"],
            "unit": ["kWh"],
            "revision": [1],
            "status_word": [0],
            "reading_reason": [1],
            "data_source": [1],
            "voltage_v": [240.0],
            "vendor_quality_flag": ["VALID"],
            "reason_code": [QuarantineReasonCode.UNKNOWN_METER_ASSET.value],
            "reason_detail": ["Meter serial not registered in meter_assets"],
            "remediation_hint": [QuarantineReasonCode.UNKNOWN_METER_ASSET.remediation_hint],
            "quarantined_at_utc": [datetime(2026, 6, 1, 0, 20, tzinfo=UTC)],
            "raw_byte_offset": [0],
            "raw_byte_length": [42],
        },
        schema=QUARANTINE_READINGS_SCHEMA,
    )
    return table_to_parquet_bytes(table)


@pytest.mark.unit
async def test_replay_stage0_dispatches_hes_connector_updates_slice() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    slc = ExtractionSlice(
        id="ig_slc_fail_1",
        job_id="ig_job_1",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        slice_start_utc=now - timedelta(hours=1),
        slice_end_utc=now,
        meter_count=1,
        status=ExtractionSliceStatus.FAILED,
        completed_at_utc=now,
    )
    extraction_repo = InMemoryExtractionJobRepo()
    await extraction_repo.save_slices((slc,))
    hes_connector = FakeHesConnector("landis_gyr")
    meter = make_meter_asset("LG-100001", "landis_gyr", "lg-west-01")
    binding = MeterHesBinding.create(
        meter_serial="LG-100001",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        hes_device_id="dev-LG-100001",
    ).unwrap()
    activities = ReplayActivities(
        extraction_job_repo=extraction_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo((meter,)),
        hes_binding_repo=InMemoryMeterHesBindingRepo((binding,)),
        hes_registry=HesConnectorRegistry((hes_connector,)),
    )

    outcome = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.SLICE_REPLAY.value,
            target_id="ig_slc_fail_1",
            correlation_id="corr-slice-1",
            actor_subject="operator@utility.local",
            reason="Retry failed HES slice",
        )
    )
    assert outcome.status == "COMPLETED"
    assert outcome.external_ack_id == "ext-landis_gyr-ig_slc_fail_1"
    assert len(hes_connector.dispatched) == 1
    assert extraction_repo.slices["ig_slc_fail_1"].status is ExtractionSliceStatus.DISPATCHED


@pytest.mark.unit
async def test_replay_stage1_bronze_reprocesses_into_silver_parquet() -> None:
    csv_payload = (
        b"meter_serial,obis_code,measured_at,value,unit,interval_minutes,quality\n"
        b"LG-100001,1-0:1.8.0,2026-06-01T00:15:00Z,12.5,kWh,15,OK\n"
    )
    bronze_uri = "bronze/landis_gyr/2026/06/01/ig_bat_bronze_1.csv"
    storage = InMemoryObjectStorage({bronze_uri: csv_payload})
    batch = BatchManifest.received(
        batch_id="ig_bat_bronze_1",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        bronze_uri=bronze_uri,
        bronze_sha256=hashlib.sha256(csv_payload).hexdigest(),
        bronze_bytes=len(csv_payload),
        raw_row_count=1,
        received_at_utc=datetime(2026, 6, 1, 0, 20, tzinfo=UTC),
        correlation_id="corr-bronze-1",
    ).unwrap()
    meter = make_meter_asset("LG-100001", "landis_gyr", "lg-west-01")
    activities = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=storage,
        batch_manifest_repo=_StubBatchRepo((batch,)),
        meter_asset_repo=InMemoryMeterAssetRepo((meter,)),
    )

    outcome = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.BRONZE_REPLAY.value,
            target_id="ig_bat_bronze_1",
            correlation_id="corr-bronze-1",
            actor_subject="operator@utility.local",
            reason="Reprocess Bronze after meter onboarding",
            artifact_uri=bronze_uri,
        )
    )
    assert outcome.status == "COMPLETED"
    assert outcome.promoted_row_count == 1
    assert outcome.output_artifact_uri is not None
    assert outcome.output_artifact_uri in storage.blobs


@pytest.mark.unit
async def test_replay_stage2_quarantine_applies_override_promotes_to_silver() -> None:
    q_uri = "quarantine/landis_gyr/2026/06/01/ig_bat_q1.parquet"
    storage = InMemoryObjectStorage({q_uri: _sample_quarantine_parquet_bytes("UNKNOWN-MTR-999")})
    meter = make_meter_asset("LG-100001", "landis_gyr", "lg-west-01")
    activities = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=storage,
        batch_manifest_repo=_StubBatchRepo(),
        meter_asset_repo=InMemoryMeterAssetRepo((meter,)),
    )

    outcome = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id="ig_bat_q1",
            correlation_id="corr-q-1",
            actor_subject="operator@utility.local",
            reason="Fix mis-keyed meter serial via Modify & Replay",
            artifact_uri=q_uri,
            payload_override={"meter_serial": "LG-100001"},
        )
    )
    assert outcome.status == "COMPLETED"
    assert outcome.promoted_row_count == 1
    assert outcome.output_artifact_uri is not None
    assert "silver/" in outcome.output_artifact_uri


@pytest.mark.unit
async def test_replay_stage2_quarantine_multi_row_requires_selector_targets_single_row() -> None:
    two_row_table = pa.Table.from_pydict(
        {
            "batch_id": ["ig_bat_q2", "ig_bat_q2"],
            "original_batch_id": ["ig_bat_q2", "ig_bat_q2"],
            "hes_vendor": ["landis_gyr", "landis_gyr"],
            "hes_endpoint_key": ["lg-west-01", "lg-west-01"],
            "bronze_uri": ["bronze/landis_gyr/q2.csv", "bronze/landis_gyr/q2.csv"],
            "row_index": [0, 1],
            "meter_serial": ["BAD-MTR-1", "BAD-MTR-2"],
            "service_point_code": ["SP-10", "SP-20"],
            "profile_type": ["INTERVAL_LOAD", "INTERVAL_LOAD"],
            "obis_code": ["1-0:1.8.0", "1-0:1.8.0"],
            "raw_captured_at": ["2026-06-01T00:15:00Z", "2026-06-01T00:15:00Z"],
            "raw_measured_at": ["2026-06-01T00:15:00Z", "2026-06-01T00:15:00Z"],
            "interval_minutes": [15, 15],
            "raw_value": ["12.5", "18.0"],
            "unit": ["kWh", "kWh"],
            "revision": [1, 1],
            "status_word": [0, 0],
            "reading_reason": [1, 1],
            "data_source": [1, 1],
            "voltage_v": [240.0, 240.0],
            "vendor_quality_flag": ["VALID", "VALID"],
            "reason_code": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.value,
                QuarantineReasonCode.UNKNOWN_METER_ASSET.value,
            ],
            "reason_detail": ["missing 1", "missing 2"],
            "remediation_hint": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.remediation_hint,
                QuarantineReasonCode.UNKNOWN_METER_ASSET.remediation_hint,
            ],
            "quarantined_at_utc": [
                datetime(2026, 6, 1, 0, 20, tzinfo=UTC),
                datetime(2026, 6, 1, 0, 20, tzinfo=UTC),
            ],
            "raw_byte_offset": [0, 42],
            "raw_byte_length": [42, 42],
        },
        schema=QUARANTINE_READINGS_SCHEMA,
    )
    q_uri = "quarantine/landis_gyr/2026/06/01/ig_bat_q2.parquet"
    storage = InMemoryObjectStorage({q_uri: table_to_parquet_bytes(two_row_table)})
    meter = make_meter_asset("LG-100001", "landis_gyr", "lg-west-01")
    activities = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=storage,
        batch_manifest_repo=_StubBatchRepo(),
        meter_asset_repo=InMemoryMeterAssetRepo((meter,)),
    )

    # Unscoped override on multi-row quarantine MUST fail closed to prevent corrupting unrelated meters.
    with pytest.raises(ApplicationError, match="AMBIGUOUS_QUARANTINE_OVERRIDE"):
        await activities.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
                target_id="ig_bat_q2",
                correlation_id="corr-q2-ambig",
                actor_subject="operator@utility.local",
                reason="Ambiguous overwrite",
                artifact_uri=q_uri,
                payload_override={"meter_serial": "LG-100001"},
            )
        )

    # Scoped override targets ONLY BAD-MTR-1 -> 1 row promoted, BAD-MTR-2 remains untouched!
    scoped = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id="ig_bat_q2",
            correlation_id="corr-q2-scoped",
            actor_subject="operator@utility.local",
            reason="Fix only BAD-MTR-1",
            artifact_uri=q_uri,
            payload_override={
                "target_meter_serial": "BAD-MTR-1",
                "field_overrides": {"meter_serial": "LG-100001"},
            },
        )
    )
    assert scoped.status == "COMPLETED"
    assert scoped.promoted_row_count == 1


@pytest.mark.unit
async def test_replay_stage3_redelivers_failed_erp_mdm_entries() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    order = ServiceOrder.create(
        external_order_id="CIS-SO-900",
        service_point_id="SP-10",
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=now,
        meter_serial="LG-100001",
    ).unwrap()
    erp_entry = DeliveryLedgerEntry(
        id="ig_dlv_sap_failed",
        idempotency_key="sap:so:CIS-SO-900",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        entity_type=EnergyEntity.SERVICE_ORDER,
        entity_id=order.id,
        status=DeliveryStatus.FAILED,
        attempt_count=1,
        payload_sha256="a" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        correlation_id="corr-sap-1",
        http_status_code=503,
        error_code="HTTP_503",
        error_detail="SAP unavailable",
    )
    mdm_payload = json.dumps({"batch": "b1"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    mdm_entry = DeliveryLedgerEntry(
        id="ig_dlv_mdm_failed",
        idempotency_key="mdm:batch:b1",
        target_system="oracle_mdm",
        transport=DeliveryTransport.REST,
        entity_type=EnergyEntity.BATCH,
        entity_id="ig_bat_1",
        contains_pii=False,
        status=DeliveryStatus.FAILED,
        attempt_count=1,
        payload_sha256=hashlib.sha256(mdm_payload).hexdigest(),
        record_count=10,
        created_at_utc=now,
        updated_at_utc=now,
        correlation_id="corr-mdm-1",
        http_status_code=504,
        request_payload_json={"batch": "b1"},
        error_code="HTTP_504",
        error_detail="MDM timeout",
    )

    sap_conn = FakeErpConnector(target_system="sap_isu")
    mdm_adapter = FakeMdmEgress(target_system="oracle_mdm")
    activities = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=InMemoryObjectStorage(),
        delivery_ledger_repo=_StubDeliveryRepo((erp_entry, mdm_entry)),
        service_order_repo=InMemoryServiceOrderRepo((order,)),
        mdm_registry=MdmEgressRegistry((mdm_adapter,)),
        erp_registry=ErpConnectorRegistry((sap_conn,)),
    )

    erp_outcome = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id="ig_dlv_sap_failed",
            correlation_id="corr-sap-1",
            actor_subject="admin@utility.local",
            reason="Replay after SAP maintenance",
        )
    )
    assert erp_outcome.status == "COMPLETED"
    assert erp_outcome.external_ack_id == f"SAP-SO-{order.id}"
    assert len(sap_conn.synced_calls) == 1

    mdm_outcome = await activities.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id="ig_dlv_mdm_failed",
            correlation_id="corr-mdm-1",
            actor_subject="admin@utility.local",
            reason="Replay after MDM recovery",
        )
    )
    assert mdm_outcome.status == "COMPLETED"
    assert len(mdm_adapter.deliveries) == 1


@pytest.mark.integration
async def test_replay_workflow_executes_durably_in_temporal() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    slc = ExtractionSlice(
        id="ig_slc_temporal_1",
        job_id="ig_job_1",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        slice_start_utc=now - timedelta(hours=1),
        slice_end_utc=now,
        meter_count=1,
        status=ExtractionSliceStatus.FAILED,
        completed_at_utc=now,
    )
    extraction_repo = InMemoryExtractionJobRepo()
    await extraction_repo.save_slices((slc,))
    hes_connector = FakeHesConnector("landis_gyr")
    meter = make_meter_asset("LG-100001", "landis_gyr", "lg-west-01")
    binding = MeterHesBinding.create(
        meter_serial="LG-100001",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        hes_device_id="dev-LG-100001",
    ).unwrap()
    activities = ReplayActivities(
        extraction_job_repo=extraction_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo((meter,)),
        hes_binding_repo=InMemoryMeterHesBindingRepo((binding,)),
        hes_registry=HesConnectorRegistry((hes_connector,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(activities,),
            workflow_catalog=WorkflowCatalog.from_workflows((ReplayWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            outcome = await env.client.execute_workflow(
                ReplayWorkflow.run,
                ReplayWorkflowInput(
                    replay_kind=ReplayKind.SLICE_REPLAY.value,
                    target_id="ig_slc_temporal_1",
                    correlation_id="corr-temporal-1",
                    actor_subject="admin@utility.local",
                    reason="Durable replay smoke test",
                ),
                id="test-replay-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

    assert outcome.status == "COMPLETED"
    assert outcome.replay_kind == ReplayKind.SLICE_REPLAY.value
    assert len(hes_connector.dispatched) == 1
    assert extraction_repo.slices["ig_slc_temporal_1"].status is ExtractionSliceStatus.DISPATCHED
