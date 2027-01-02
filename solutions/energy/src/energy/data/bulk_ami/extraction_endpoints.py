"""FastAPI-free declarative HTTP endpoint handlers for Extraction Jobs & Slice Replay."""

from __future__ import annotations

from audit import OperatorAuditActorPort, OperatorAuditLogAppenderPort
from energy.data.api_state import EnergyApiState
from energy.data.bulk_ami.extraction_queries import (
    GetExtractionDetailQuery,
    GetExtractionDetailUseCase,
    ListExtractionJobsQuery,
    ListExtractionJobsUseCase,
    ReplayExtractionSliceUseCase,
    ReplaySliceCommand,
)
from energy.domain.models import ExtractionJob, ExtractionJobStatus, ExtractionSlice
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    parse_body_str,
    parse_query_datetime,
    parse_query_enum,
    parse_query_int,
    parse_query_str,
)
from seedwork import AuthenticationError, JsonDict, Result, TransientError


def _job_to_dict(job: ExtractionJob) -> JsonDict:
    return {
        "id": job.id,
        "trace_id": job.trace_id,
        "correlation_id": job.correlation_id,
        "temporal_workflow_id": job.temporal_workflow_id,
        "requested_by_system": job.requested_by_system,
        "range_start_utc": job.range_start_utc.isoformat(),
        "range_end_utc": job.range_end_utc.isoformat(),
        "delivery_mode": job.delivery_mode.value,
        "total_slices": job.total_slices,
        "completed_slices": job.completed_slices,
        "failed_slices": job.failed_slices,
        "status": job.status.value,
        "created_at_utc": job.created_at_utc.isoformat(),
        "completed_at_utc": job.completed_at_utc.isoformat() if job.completed_at_utc else None,
    }


def _slice_to_dict(slc: ExtractionSlice) -> JsonDict:
    return {
        "id": slc.id,
        "job_id": slc.job_id,
        "hes_vendor": slc.hes_vendor,
        "hes_endpoint_key": slc.hes_endpoint_key,
        "slice_start_utc": slc.slice_start_utc.isoformat(),
        "slice_end_utc": slc.slice_end_utc.isoformat(),
        "meter_count": slc.meter_count,
        "status": slc.status.value,
        "batch_manifest_id": slc.batch_manifest_id,
        "last_error_code": slc.last_error_code,
        "last_error_detail": slc.last_error_detail,
        "dispatched_at_utc": slc.dispatched_at_utc.isoformat() if slc.dispatched_at_utc else None,
        "completed_at_utc": slc.completed_at_utc.isoformat() if slc.completed_at_utc else None,
    }


async def list_extractions(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.extraction_job_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Extraction job repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    qp = req.query_params
    status_res = parse_query_enum(qp, "status", ExtractionJobStatus)
    sys_res = parse_query_str(qp, "requested_by_system")
    vendor_res = parse_query_str(qp, "hes_vendor")
    from_res = parse_query_datetime(qp, "from_utc")
    to_res = parse_query_datetime(qp, "to_utc")
    limit_res = parse_query_int(qp, "limit", default=50, ge=1, le=500)
    offset_res = parse_query_int(qp, "offset", default=0, ge=0)
    for chk in (status_res, sys_res, vendor_res, from_res, to_res, limit_res, offset_res):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())
    page = await ListExtractionJobsUseCase(
        extraction_job_repo=req.module_state.extraction_job_repo
    ).execute(
        ListExtractionJobsQuery(
            status=status_res.unwrap(),
            requested_by_system=sys_res.unwrap(),
            hes_vendor=vendor_res.unwrap(),
            from_utc=from_res.unwrap(),
            to_utc=to_res.unwrap(),
            limit=limit_res.unwrap(),
            offset=offset_res.unwrap(),
        )
    )
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={"items": [_job_to_dict(j) for j in page.items], "total_count": page.total_count},
        )
    )


async def get_extraction_detail(req: ApiEndpointRequest) -> ApiEndpointResult:
    state = req.module_state
    if not isinstance(state, EnergyApiState) or state.extraction_job_repo is None:
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Extraction job repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    job_id = req.path_params.get("job_id", "")
    res = await GetExtractionDetailUseCase(
        extraction_job_repo=state.extraction_job_repo,
    ).execute(GetExtractionDetailQuery(job_id=job_id))
    if res.is_err:
        return Result.fail(res.unwrap_err())
    detail = res.unwrap()
    lp = detail.live_progress
    live_progress: JsonDict | None = (
        {
            "correlation_id": lp.correlation_id,
            "total_slices": lp.total_slices,
            "dispatched_slices": lp.dispatched_slices,
            "completed_slices": lp.completed_slices,
            "failed_slices": lp.failed_slices,
            "timed_out_slices": lp.timed_out_slices,
        }
        if lp is not None
        else None
    )
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "job": _job_to_dict(detail.job),
                "slices": [_slice_to_dict(s) for s in detail.slices],
                "live_progress": live_progress,
            },
        )
    )


async def replay_extraction_slice(req: ApiEndpointRequest) -> ApiEndpointResult:
    state = req.module_state
    if not isinstance(state, EnergyApiState) or state.extraction_job_repo is None:
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Extraction job repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if not isinstance(req.platform_ops_store, OperatorAuditLogAppenderPort):
        return Result.fail(
            TransientError(
                code="PLATFORM_OPS_STORE_UNAVAILABLE",
                message="Platform operational store is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if not isinstance(req.operator, OperatorAuditActorPort):
        return Result.fail(
            AuthenticationError(
                code="AUTHENTICATION_REQUIRED",
                message="Authenticated operator identity is required to replay an extraction slice.",
                remediation_hint="Authenticate with a valid operator token before retrying.",
            )
        )
    reason_res = parse_body_str(req.body_json, "reason", min_length=1, max_length=500)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    res = await ReplayExtractionSliceUseCase(
        extraction_job_repo=state.extraction_job_repo,
        platform_ops_store=req.platform_ops_store,
        temporal_ops=state.temporal_ops,
    ).execute(
        ReplaySliceCommand(
            job_id=req.path_params.get("job_id", ""),
            slice_id=req.path_params.get("slice_id", ""),
            actor_subject=req.operator.subject,
            reason=reason_res.unwrap(),
            audit_metadata=req.operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    out = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=202,
            body={
                "job_id": out.job_id,
                "slice_id": out.slice_id,
                "replay_workflow_id": out.replay_workflow_id,
                "audit_log_id": out.audit_log_id,
            },
        )
    )


__all__ = [
    "get_extraction_detail",
    "list_extractions",
    "replay_extraction_slice",
]
