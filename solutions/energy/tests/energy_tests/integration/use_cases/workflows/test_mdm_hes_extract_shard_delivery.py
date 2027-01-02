"""Temporal time-skipping tests for HesVendorExtractChildWorkflow S3 shard load and parallel delivery."""

from __future__ import annotations

import asyncio
import hashlib

import pytest
from temporalio.testing import WorkflowEnvironment

from connectors.runtime.outbound import (
    BatchDeliveryMetadata,
    HesConnectorRegistry,
    MdmEgressRegistry,
)
from delivery_ledger import DeliveryReceipt
from energy.domain.models import DeliveryMode, MeterHesBinding
from energy.manifest import ENERGY_PASSTHROUGH_MODULES
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.child_workflow import HesVendorExtractChildWorkflow
from energy.use_cases.bulk_ami_extract.contracts import (
    HesVendorExtractInput,
    MdmExtractWorkflowInput,
    SliceBatchReadySignal,
)
from seedwork import DomainError, Result
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_batch_worker,
    build_default_worker,
    build_egress_worker,
)

from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)


class _ConcurrentTrackingMdmEgress(FakeMdmEgress):
    """FakeMdmEgress subclass measuring max simultaneous in-flight deliveries."""

    def __init__(self) -> None:
        super().__init__("oracle_mdm")
        self.in_flight = 0
        self.max_in_flight = 0

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            await asyncio.sleep(0.05)
            return await super().deliver_silver_batch(
                payload_bytes=payload_bytes,
                idempotency_key=idempotency_key,
                metadata=metadata,
            )
        finally:
            self.in_flight -= 1


@pytest.mark.narrow_integration
async def test_hes_child_workflow_parallel_delivery_skips_prior_dispatched_slices() -> None:
    bindings = [
        MeterHesBinding.create(
            meter_serial=f"M-LG-{i}",
            hes_vendor="landis_gyr",
            hes_endpoint_key=f"ep-{i}",
            hes_device_id=f"dev-{i}",
        ).unwrap()
        for i in range(4)
    ]
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    silver = b"PAR1-parallel-silver"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({f"silver/s{i}.parquet": silver for i in range(4)})
    mdm_egress = _ConcurrentTrackingMdmEgress()
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(bindings),
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-par-1",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=[b.meter_serial for b in bindings],
        )
    )
    assert plan.slice_manifest_uri is not None
    all_slice_ids = sorted(job_repo.slices.keys())
    catalog = WorkflowCatalog.from_workflows((HesVendorExtractChildWorkflow,))

    async with await WorkflowEnvironment.start_time_skipping() as env:
        default_w = build_default_worker(
            client=env.client,
            activity_handlers=(acts,),
            workflow_catalog=catalog,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        batch_w = build_batch_worker(
            client=env.client,
            activity_handlers=(acts,),
            workflow_catalog=catalog,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_w = build_egress_worker(
            client=env.client,
            connection_slug="landis_gyr",
            activity_handlers=(acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with default_w, batch_w, lg_w:
            handle = await env.client.start_workflow(
                HesVendorExtractChildWorkflow.run,
                HesVendorExtractInput(
                    parent_workflow_id="",
                    job_id=plan.job_id,
                    correlation_id="corr-par-1",
                    requested_by_system="oracle_mdm",
                    hes_vendor="landis_gyr",
                    slice_manifest_uri=plan.slice_manifest_uri,
                    shard_start_index=0,
                    shard_slice_count=4,
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                    dispatched_slice_ids=[all_slice_ids[0]],
                ),
                id="corr-par-1:hes:landis_gyr",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for _ in range(50):
                if len(hes_lg.dispatched) == 3:
                    break
                await asyncio.sleep(0.05)

            assert len(hes_lg.dispatched) == 3
            await asyncio.gather(
                *(
                    handle.signal(
                        HesVendorExtractChildWorkflow.slice_batch_ready,
                        SliceBatchReadySignal(
                            slice_id=sid,
                            batch_id=f"ig_bat_{idx}",
                            silver_uri=f"silver/s{idx}.parquet",
                            record_count=96,
                            payload_sha256=sha,
                            hes_vendor="landis_gyr",
                        ),
                    )
                    for idx, sid in enumerate(all_slice_ids)
                )
            )
            res = await handle.result()
            assert res.completed_slices == 4
            assert mdm_egress.max_in_flight >= 2
