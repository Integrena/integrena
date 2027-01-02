"""FastAPI-free declarative HTTP endpoint handlers for AMI Batches, Bronze Snippet & Quarantine."""

from __future__ import annotations

from audit import OperatorAuditActorPort, OperatorAuditLogAppenderPort
from energy.data.api_state import EnergyApiState
from energy.data.bulk_ami.batch_queries import (
    MAX_RAW_SNIPPET_BYTES,
    GetRawSnippetQuery,
    GetRawSnippetUseCase,
    ListBatchesQuery,
    ListBatchesUseCase,
)
from energy.data.bulk_ami.quarantine_queries import (
    QueryBatchQuarantineQuery,
    QueryBatchQuarantineUseCase,
    ReprocessQuarantineCommand,
    TriggerQuarantineReprocessUseCase,
)
from energy.domain.models import BatchManifest, BatchStatus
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


def _batch_to_dict(b: BatchManifest) -> JsonDict:
    return {
        "id": b.id,
        "hes_vendor": b.hes_vendor,
        "hes_endpoint_key": b.hes_endpoint_key,
        "correlation_id": b.correlation_id,
        "bronze_uri": b.bronze_uri,
        "bronze_sha256": b.bronze_sha256,
        "bronze_bytes": b.bronze_bytes,
        "silver_uri": b.silver_uri,
        "quarantine_uri": b.quarantine_uri,
        "raw_row_count": b.raw_row_count,
        "valid_row_count": b.valid_row_count,
        "quarantined_row_count": b.quarantined_row_count,
        "duplicate_row_count": b.duplicate_row_count,
        "is_zero_loss_balanced": b.is_zero_loss_balanced,
        "status": b.status.value,
        "received_at_utc": b.received_at_utc.isoformat(),
        "normalized_at_utc": b.normalized_at_utc.isoformat() if b.normalized_at_utc else None,
    }


async def list_batches(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.batch_manifest_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Batch manifest repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    qp = req.query_params
    status_res = parse_query_enum(qp, "status", BatchStatus)
    vendor_res = parse_query_str(qp, "hes_vendor")
    corr_res = parse_query_str(qp, "correlation_id")
    from_res = parse_query_datetime(qp, "from_utc")
    to_res = parse_query_datetime(qp, "to_utc")
    limit_res = parse_query_int(qp, "limit", default=50, ge=1, le=500)
    offset_res = parse_query_int(qp, "offset", default=0, ge=0)
    for chk in (status_res, vendor_res, corr_res, from_res, to_res, limit_res, offset_res):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())
    page = await ListBatchesUseCase(
        batch_manifest_repo=req.module_state.batch_manifest_repo
    ).execute(
        ListBatchesQuery(
            status=status_res.unwrap(),
            hes_vendor=vendor_res.unwrap(),
            correlation_id=corr_res.unwrap(),
            from_utc=from_res.unwrap(),
            to_utc=to_res.unwrap(),
            limit=limit_res.unwrap(),
            offset=offset_res.unwrap(),
        )
    )
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "items": [_batch_to_dict(b) for b in page.items],
                "total_count": page.total_count,
            },
        )
    )


async def get_batch_raw_snippet(req: ApiEndpointRequest) -> ApiEndpointResult:
    state = req.module_state
    if not isinstance(state, EnergyApiState) or state.batch_manifest_repo is None:
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Batch manifest repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    offset_res = parse_query_int(req.query_params, "offset", default=0, ge=0)
    length_res = parse_query_int(
        req.query_params, "length", default=4096, ge=1, le=MAX_RAW_SNIPPET_BYTES
    )
    if offset_res.is_err:
        return Result.fail(offset_res.unwrap_err())
    if length_res.is_err:
        return Result.fail(length_res.unwrap_err())
    res = await GetRawSnippetUseCase(
        batch_manifest_repo=state.batch_manifest_repo,
        object_storage=state.object_storage,
    ).execute(
        GetRawSnippetQuery(
            batch_id=req.path_params.get("batch_id", ""),
            offset=offset_res.unwrap(),
            length=length_res.unwrap(),
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    dto = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "batch_id": dto.batch_id,
                "bronze_uri": dto.bronze_uri,
                "bronze_sha256": dto.bronze_sha256,
                "offset": dto.offset,
                "bytes_returned": dto.bytes_returned,
                "content_utf8": dto.content_utf8,
            },
        )
    )


async def get_batch_quarantine(req: ApiEndpointRequest) -> ApiEndpointResult:
    state = req.module_state
    if not isinstance(state, EnergyApiState) or state.batch_manifest_repo is None:
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Batch manifest repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    reason_res = parse_query_str(req.query_params, "reason_code")
    limit_res = parse_query_int(req.query_params, "limit", default=50, ge=1, le=500)
    offset_res = parse_query_int(req.query_params, "offset", default=0, ge=0)
    for chk in (reason_res, limit_res, offset_res):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())
    res = await QueryBatchQuarantineUseCase(
        batch_manifest_repo=state.batch_manifest_repo,
        quarantine_query=state.quarantine_query,
    ).execute(
        QueryBatchQuarantineQuery(
            batch_id=req.path_params.get("batch_id", ""),
            reason_code=reason_res.unwrap(),
            limit=limit_res.unwrap(),
            offset=offset_res.unwrap(),
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    page = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "batch_id": page.batch_id,
                "total_count": page.total_count,
                "rows": [
                    {
                        "meter_serial": r.meter_serial,
                        "reason_code": r.reason_code,
                        "remediation_hint": r.remediation_hint,
                        "interval_start_utc": r.interval_start_utc,
                        "obis_code": r.obis_code,
                        "raw_value": r.raw_value,
                        "detail": r.detail,
                        "raw_byte_offset": r.raw_byte_offset,
                        "raw_byte_length": r.raw_byte_length,
                    }
                    for r in page.rows
                ],
            },
        )
    )


async def reprocess_batch_quarantine(req: ApiEndpointRequest) -> ApiEndpointResult:
    state = req.module_state
    if not isinstance(state, EnergyApiState) or state.batch_manifest_repo is None:
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Batch manifest repository is not configured.",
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
                message="Authenticated operator identity is required to reprocess quarantine rows.",
                remediation_hint="Authenticate with a valid operator token before retrying.",
            )
        )
    reason_res = parse_body_str(req.body_json, "reason", min_length=1, max_length=500)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    res = await TriggerQuarantineReprocessUseCase(
        batch_manifest_repo=state.batch_manifest_repo,
        platform_ops_store=req.platform_ops_store,
        temporal_ops=state.temporal_ops,
    ).execute(
        ReprocessQuarantineCommand(
            batch_id=req.path_params.get("batch_id", ""),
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
                "batch_id": out.batch_id,
                "quarantine_uri": out.quarantine_uri,
                "reprocess_workflow_id": out.reprocess_workflow_id,
                "audit_log_id": out.audit_log_id,
            },
        )
    )


__all__ = [
    "get_batch_quarantine",
    "get_batch_raw_snippet",
    "list_batches",
    "reprocess_batch_quarantine",
]
