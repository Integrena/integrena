"""Temporal time-skipping & Replayer determinism tests for Bulk AMI Step 1 + Step 2 workflows."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from correlation import WorkflowLinkStatus
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJobStatus,
    ExtractionSliceStatus,
    MeterHesBinding,
)
from energy.domain.rules import PartialSlaPolicy
from energy.manifest import ENERGY_PASSTHROUGH_MODULES
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.response import handle_expired_extract_links
from energy.use_cases.bulk_ami_extract.response_workflow import MdmHesExtractResponseWorkflow
from energy.use_cases.bulk_ami_extract.workflow import (
    MdmExtractResponseWorkflowInput,
    MdmExtractWorkflowInput,
    MdmHesExtractWorkflow,
)
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_batch_worker,
    build_default_worker,
    build_egress_worker,
    replay_workflow_history_json,
)

from ....unit.use_cases.profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryBatchManifestRepo,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)

_T0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)


def _binding(serial: str, vendor: str, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


_MDM_WORKFLOW_CATALOG = WorkflowCatalog.from_workflows(
    (MdmHesExtractWorkflow, MdmHesExtractResponseWorkflow)
)


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_step1_step2_streaming_replayer_determinism() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", "landis_gyr", "lg-east"),
            _binding("M-IT-1", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    registry = HesConnectorRegistry((hes_lg, hes_it))
    silver_bytes = b"PAR1-silver-batch-bytes"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage({"silver/ami/b1.parquet": silver_bytes})
    mdm_egress = FakeMdmEgress()

    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=registry,
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        workflow_link_repo=link_repo,
        clock=lambda: _T0,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug="landis_gyr",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        it_worker = build_egress_worker(
            client=client,
            connection_slug="itron",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )

        async with cmd_worker, bulk_worker, lg_worker, it_worker:
            step1_handle = await client.start_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-stream-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-IT-1", "M-UNKNOWN"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-stream-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            step1_summary = await step1_handle.result()
            assert step1_summary.status == ExtractionJobStatus.RUNNING.value
            assert step1_summary.total_slices == 2
            assert step1_summary.dispatched_slices == 2
            assert step1_summary.failed_slices == 0
            assert step1_summary.unmapped_meter_count == 1
            assert step1_summary.trace_id is not None and step1_summary.trace_id.startswith(
                "ig_trc_"
            )
            assert len(hes_lg.dispatched) == 1
            assert len(hes_it.dispatched) == 1
            assert len(link_repo.links) == 2

            # Step 2 #1: Landis+Gyr delivers Silver batch -> streamed immediately to MDM
            step2_lg_handle = await client.start_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    hes_vendor="landis_gyr",
                    batch_id="ig_bat_lg1",
                    silver_uri="silver/ami/b1.parquet",
                    record_count=96,
                    payload_sha256=silver_sha,
                    correlation_id="corr-stream-1",
                    trace_id=step1_summary.trace_id,
                ),
                id=f"mdm-extract-resp:{hes_lg.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            lg_outcome = await step2_lg_handle.result()
            assert lg_outcome.slice_status == ExtractionSliceStatus.DELIVERED.value
            assert lg_outcome.job_status == ExtractionJobStatus.RUNNING.value
            assert lg_outcome.delivered_slice_ids == [hes_lg.dispatched[0].slice_id]
            assert len(mdm_egress.deliveries) == 1

            # Step 2 #2: Itron reports HES extraction failure -> job reconciles to PARTIAL_SLA
            it_outcome = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_it.dispatched[0].slice_id,
                    hes_vendor="itron",
                    correlation_id="corr-stream-1",
                    trace_id=step1_summary.trace_id,
                    failed=True,
                    error_code="HES_EMPTY_FILE",
                    error_detail="Zero records returned",
                ),
                id=f"mdm-extract-resp:{hes_it.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert it_outcome.slice_status == ExtractionSliceStatus.FAILED.value
            assert it_outcome.job_status == ExtractionJobStatus.PARTIAL_SLA.value
            assert (
                job_repo.slices[hes_it.dispatched[0].slice_id].status
                is ExtractionSliceStatus.FAILED
            )
            assert job_repo.jobs[step1_summary.job_id].status is ExtractionJobStatus.PARTIAL_SLA
            link_statuses = {lnk.correlation_key: lnk.status for lnk in link_repo.links}
            assert link_statuses[hes_lg.dispatched[0].slice_id] is WorkflowLinkStatus.COMPLETED
            assert link_statuses[hes_it.dispatched[0].slice_id] is WorkflowLinkStatus.FAILED

            # Verify deterministic Temporal Replayer pass on Step 1 and Step 2 histories
            step1_history = await step1_handle.fetch_history()
            replay_step1 = await replay_workflow_history_json(
                workflows=(MdmHesExtractWorkflow,),
                workflow_id="mdm-extract:corr-stream-1",
                history_json=step1_history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_step1.is_ok

            step2_history = await step2_lg_handle.fetch_history()
            replay_step2 = await replay_workflow_history_json(
                workflows=(MdmHesExtractResponseWorkflow,),
                workflow_id=f"mdm-extract-resp:{hes_lg.dispatched[0].slice_id}",
                history_json=step2_history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_step2.is_ok


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_step2_survives_single_slice_mdm_delivery_failure() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", "landis_gyr", "lg-east"),
            _binding("M-LG-2", "landis_gyr", "lg-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    silver_bytes = b"PAR1-silver-batch-bytes"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage(
        {
            "silver/ami/good.parquet": silver_bytes,
            "silver/ami/bad.parquet": silver_bytes,
        }
    )
    mdm_egress = FakeMdmEgress(fail_batch_ids={"ig_bat_bad"})
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        workflow_link_repo=link_repo,
        clock=lambda: _T0,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug="landis_gyr",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker:
            summary = await client.execute_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-slice-resilience",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-LG-2"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-slice-resilience",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert summary.dispatched_slices == 2

            bad_out = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    hes_vendor="landis_gyr",
                    batch_id="ig_bat_bad",
                    silver_uri="silver/ami/bad.parquet",
                    record_count=50,
                    payload_sha256=silver_sha,
                    correlation_id="corr-slice-resilience",
                ),
                id=f"mdm-extract-resp:{hes_lg.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert bad_out.slice_status == ExtractionSliceStatus.FAILED.value
            assert bad_out.job_status == ExtractionJobStatus.RUNNING.value

            good_out = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_lg.dispatched[1].slice_id,
                    hes_vendor="landis_gyr",
                    batch_id="ig_bat_good",
                    silver_uri="silver/ami/good.parquet",
                    record_count=50,
                    payload_sha256=silver_sha,
                    correlation_id="corr-slice-resilience",
                ),
                id=f"mdm-extract-resp:{hes_lg.dispatched[1].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert good_out.slice_status == ExtractionSliceStatus.DELIVERED.value
            assert good_out.job_status == ExtractionJobStatus.PARTIAL_SLA.value
            assert len(mdm_egress.deliveries) == 1


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_step2_consolidated_delivers_atomically_on_final_slice() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", "landis_gyr", "lg-east"),
            _binding("M-IT-1", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    silver_lg = b"PAR1-lg-bytes"
    silver_it = b"PAR1-it-bytes"
    sha_lg = hashlib.sha256(silver_lg).hexdigest()
    sha_it = hashlib.sha256(silver_it).hexdigest()
    storage = InMemoryObjectStorage(
        {
            "silver/ami/lg.parquet": silver_lg,
            "silver/ami/it.parquet": silver_it,
        }
    )
    batch_repo = InMemoryBatchManifestRepo(
        (
            BatchManifest(
                id="ig_bat_c_lg",
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                correlation_id="corr-consol-1",
                bronze_uri="bronze/ami/lg.xml",
                bronze_sha256=sha_lg,
                bronze_bytes=len(silver_lg),
                silver_uri="silver/ami/lg.parquet",
                raw_row_count=100,
                valid_row_count=100,
                quarantined_row_count=0,
                duplicate_row_count=0,
                status=BatchStatus.NORMALIZED,
                received_at_utc=_T0,
            ),
        )
    )
    mdm_egress = FakeMdmEgress()
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg, hes_it)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        workflow_link_repo=link_repo,
        batch_manifest_repo=batch_repo,
        clock=lambda: _T0,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug="landis_gyr",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        it_worker = build_egress_worker(
            client=client,
            connection_slug="itron",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker, it_worker:
            step1 = await client.execute_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-consol-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-IT-1"],
                    delivery_mode=DeliveryMode.CONSOLIDATED.value,
                    partial_sla_policy=PartialSlaPolicy.FAIL_ON_PARTIAL.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-consol-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert step1.dispatched_slices == 2

            first_out = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    hes_vendor="landis_gyr",
                    batch_id="ig_bat_c_lg",
                    silver_uri="silver/ami/lg.parquet",
                    record_count=100,
                    payload_sha256=sha_lg,
                    correlation_id="corr-consol-1",
                ),
                id=f"mdm-extract-resp:{hes_lg.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert first_out.slice_status == ExtractionSliceStatus.RECEIVED.value
            assert first_out.delivered_slice_ids == []
            assert mdm_egress.deliveries == []

            second_out = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_it.dispatched[0].slice_id,
                    hes_vendor="itron",
                    batch_id="ig_bat_c_it",
                    silver_uri="silver/ami/it.parquet",
                    record_count=200,
                    payload_sha256=sha_it,
                    correlation_id="corr-consol-1",
                ),
                id=f"mdm-extract-resp:{hes_it.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert second_out.job_status == ExtractionJobStatus.COMPLETED.value
            assert len(second_out.delivered_slice_ids) == 2
            assert len(mdm_egress.deliveries) == 2


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_expiry_sweep_settles_overdue_consolidated_job() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_binding("M-LG-2", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    storage = InMemoryObjectStorage()
    mdm_registry = MdmEgressRegistry((FakeMdmEgress(),))
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=mdm_registry,
        workflow_link_repo=link_repo,
        clock=lambda: _T0,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug="landis_gyr",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, lg_worker:
            step1 = await client.execute_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-timeout-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-2"],
                    delivery_mode=DeliveryMode.CONSOLIDATED.value,
                    sla_timeout_seconds=60,
                ),
                id="mdm-extract:corr-timeout-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert step1.status == ExtractionJobStatus.RUNNING.value

    expired_now = _T0 + timedelta(seconds=120)
    claimed = (
        await link_repo.claim_expired_waiting_links(
            module_name=ENERGY_MODULE_NAME,
            now_utc=expired_now,
        )
    ).unwrap()
    assert len(claimed) == 1
    handled = await handle_expired_extract_links(
        extraction_job_repo=job_repo,
        batch_manifest_repo=InMemoryBatchManifestRepo(),
        mdm_registry=mdm_registry,
        object_storage=storage,
        max_decoded_table_bytes=10_000_000,
        expired_links=claimed,
        now_utc=expired_now,
        clock=lambda: expired_now,
    )
    assert handled == 1
    assert job_repo.jobs[step1.job_id].status is ExtractionJobStatus.FAILED
    assert job_repo.slices[hes_lg.dispatched[0].slice_id].status is ExtractionSliceStatus.FAILED
    assert job_repo.slices[hes_lg.dispatched[0].slice_id].last_error_code == "SLA_TIMEOUT"


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_step1_step2_routes_multi_mdm_cell_by_requested_system() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_binding("M-LG-IEE-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    silver_bytes = b"PAR1-itron-ee-streaming"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage({"silver/ami/iee.parquet": silver_bytes})
    oracle_mdm = FakeMdmEgress("oracle_mdm")
    itron_ee = FakeMdmEgress("itron_ee")
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((oracle_mdm, itron_ee)),
        workflow_link_repo=link_repo,
        clock=lambda: _T0,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug="landis_gyr",
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker:
            step1 = await client.execute_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-multi-mdm-1",
                    requested_by_system="itron_ee",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-IEE-1"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-multi-mdm-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert step1.dispatched_slices == 1

            outcome = await client.execute_workflow(
                MdmHesExtractResponseWorkflow.run,
                MdmExtractResponseWorkflowInput(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    hes_vendor="landis_gyr",
                    batch_id="ig_bat_iee_stream",
                    silver_uri="silver/ami/iee.parquet",
                    record_count=48,
                    payload_sha256=silver_sha,
                    correlation_id="corr-multi-mdm-1",
                ),
                id=f"mdm-extract-resp:{hes_lg.dispatched[0].slice_id}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert outcome.job_status == ExtractionJobStatus.COMPLETED.value
            assert outcome.slice_status == ExtractionSliceStatus.DELIVERED.value
            assert len(itron_ee.deliveries) == 1
            assert oracle_mdm.deliveries == []
