"""Step 2 (HES -> MDM) Temporal workflow for Bulk AMI Extraction."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

from energy.domain.models import ExtractionSliceStatus
from energy.domain.rules import ExtractErrorCode, ExtractResponseAction
from energy.use_cases.bulk_ami_extract.workflow import (
    ACTIVITY_COMPLETE_LINK,
    ACTIVITY_DELIVER_CONSOLIDATED,
    ACTIVITY_DELIVER_SLICE,
    ACTIVITY_RECONCILE_JOB,
    ACTIVITY_RECORD_RESPONSE,
    WORKFLOW_MDM_HES_EXTRACT_RESPONSE,
    CompleteExtractLinkRequestDto,
    ConsolidatedDeliverRequestDto,
    MdmExtractResponseOutcomeDto,
    MdmExtractResponseWorkflowInput,
    ReadySliceBatchDto,
    ReconcileExtractJobRequestDto,
    RecordExtractResponseRequestDto,
    RecordExtractResponseResultDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
)
from temporal.contracts import WorkflowTaskQueue, validate_temporal_payload_size
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier


async def _deliver_consolidated_ready_batches(
    *,
    correlation_id: str,
    requested_by_system: str,
    job_id: str,
    all_ready: list[ReadySliceBatchDto],
    trace_id: str | None = None,
) -> set[str]:
    delivered_ids: set[str] = set()
    chunk_size = 500
    for start in range(0, len(all_ready), chunk_size):
        batch_chunk = all_ready[start : start + chunk_size]
        req_dto = ConsolidatedDeliverRequestDto(
            correlation_id=correlation_id,
            requested_by_system=requested_by_system,
            job_id=job_id,
            batches=batch_chunk,
            trace_id=trace_id,
        )
        size_check = validate_temporal_payload_size(req_dto)
        if size_check.is_err:
            for single in batch_chunk:
                try:
                    s_res: SliceDeliverResultDto = await workflow.execute_activity(
                        ACTIVITY_DELIVER_SLICE,
                        SliceDeliverRequestDto(
                            correlation_id=correlation_id,
                            requested_by_system=requested_by_system,
                            slice_id=single.slice_id,
                            batch_id=single.batch_id,
                            silver_uri=single.silver_uri,
                            record_count=single.record_count,
                            payload_sha256=single.payload_sha256,
                            hes_vendor=single.hes_vendor,
                            trace_id=trace_id,
                        ),
                        task_queue=WorkflowTaskQueue.BATCH.value,
                        start_to_close_timeout=timedelta(minutes=5),
                        heartbeat_timeout=timedelta(seconds=30),
                        retry_policy=build_activity_retry_policy(maximum_attempts=5),
                        result_type=SliceDeliverResultDto,
                    )
                    if s_res.delivered:
                        delivered_ids.add(s_res.slice_id)
                except ActivityError:
                    continue
            continue

        try:
            delivered_results: list[SliceDeliverResultDto] = await workflow.execute_activity(
                ACTIVITY_DELIVER_CONSOLIDATED,
                req_dto,
                task_queue=WorkflowTaskQueue.BATCH.value,
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=timedelta(seconds=60),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=list[SliceDeliverResultDto],
            )
            for res in delivered_results:
                if res.delivered:
                    delivered_ids.add(res.slice_id)
        except ActivityError:
            continue
    return delivered_ids


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        ACTIVITY_RECORD_RESPONSE,
        ACTIVITY_RECONCILE_JOB,
        ACTIVITY_COMPLETE_LINK,
    ),
)
@workflow.defn(name=WORKFLOW_MDM_HES_EXTRACT_RESPONSE)
class MdmHesExtractResponseWorkflow:
    """Step 2 (HES -> MDM): Bind WorkflowLink, deliver Silver slice(s) to MDM, reconcile job."""

    @workflow.run
    async def run(self, cmd: MdmExtractResponseWorkflowInput) -> MdmExtractResponseOutcomeDto:
        child_wf_id = workflow.info().workflow_id
        rec: RecordExtractResponseResultDto = await workflow.execute_activity(
            ACTIVITY_RECORD_RESPONSE,
            RecordExtractResponseRequestDto(response=cmd, child_workflow_id=child_wf_id),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(maximum_attempts=5),
            result_type=RecordExtractResponseResultDto,
        )

        delivered_slice_ids: list[str] = []
        failed_delivery_ids: list[str] = []
        final_slice_status = rec.slice_status
        final_job_status = rec.job_status
        link_succeeded = not cmd.failed

        if rec.action == ExtractResponseAction.DELIVER_SINGLE.value:
            try:
                deliver_res: SliceDeliverResultDto = await workflow.execute_activity(
                    ACTIVITY_DELIVER_SLICE,
                    SliceDeliverRequestDto(
                        correlation_id=rec.correlation_id,
                        requested_by_system=rec.requested_by_system,
                        slice_id=rec.slice_id,
                        batch_id=cmd.batch_id,
                        silver_uri=cmd.silver_uri,
                        record_count=cmd.record_count,
                        payload_sha256=cmd.payload_sha256,
                        hes_vendor=cmd.hes_vendor,
                        trace_id=rec.trace_id,
                    ),
                    task_queue=WorkflowTaskQueue.BATCH.value,
                    start_to_close_timeout=timedelta(minutes=5),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=SliceDeliverResultDto,
                )
                if deliver_res.delivered:
                    delivered_slice_ids.append(rec.slice_id)
                    final_slice_status = ExtractionSliceStatus.DELIVERED.value
                else:
                    failed_delivery_ids.append(rec.slice_id)
                    final_slice_status = ExtractionSliceStatus.FAILED.value
                    link_succeeded = False
            except ActivityError:
                failed_delivery_ids.append(rec.slice_id)
                final_slice_status = ExtractionSliceStatus.FAILED.value
                link_succeeded = False

            final_job_status = await workflow.execute_activity(
                ACTIVITY_RECONCILE_JOB,
                ReconcileExtractJobRequestDto(
                    job_id=rec.job_id,
                    correlation_id=rec.correlation_id,
                    failed_slice_ids=failed_delivery_ids,
                    failure_error_code=ExtractErrorCode.MDM_DELIVERY_FAILED.value,
                    failure_error_detail="Failed to deliver Silver slice to MDM.",
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(minutes=2),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=str,
            )

        elif rec.action == ExtractResponseAction.DELIVER_CONSOLIDATED.value:
            delivered_set = await _deliver_consolidated_ready_batches(
                correlation_id=rec.correlation_id,
                requested_by_system=rec.requested_by_system,
                job_id=rec.job_id,
                all_ready=rec.consolidated_batches,
                trace_id=rec.trace_id,
            )
            delivered_slice_ids = sorted(delivered_set)
            failed_delivery_ids = sorted(
                b.slice_id for b in rec.consolidated_batches if b.slice_id not in delivered_set
            )
            if rec.slice_id in delivered_set:
                final_slice_status = ExtractionSliceStatus.DELIVERED.value
            elif rec.slice_id in failed_delivery_ids:
                final_slice_status = ExtractionSliceStatus.FAILED.value
                link_succeeded = False
            final_job_status = await workflow.execute_activity(
                ACTIVITY_RECONCILE_JOB,
                ReconcileExtractJobRequestDto(
                    job_id=rec.job_id,
                    correlation_id=rec.correlation_id,
                    failed_slice_ids=failed_delivery_ids,
                    failure_error_code=ExtractErrorCode.MDM_DELIVERY_FAILED.value,
                    failure_error_detail="Failed to deliver consolidated Silver slice to MDM.",
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(minutes=2),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=str,
            )

        if rec.workflow_link_id:
            await workflow.execute_activity(
                ACTIVITY_COMPLETE_LINK,
                CompleteExtractLinkRequestDto(
                    child_workflow_id=child_wf_id,
                    succeeded=link_succeeded,
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(minutes=1),
                retry_policy=build_activity_retry_policy(maximum_attempts=3),
            )

        return MdmExtractResponseOutcomeDto(
            job_id=rec.job_id,
            slice_id=rec.slice_id,
            batch_id=cmd.batch_id,
            slice_status=final_slice_status,
            job_status=final_job_status,
            delivered_slice_ids=delivered_slice_ids,
            trace_id=rec.trace_id,
        )


__all__ = ["MdmHesExtractResponseWorkflow"]
