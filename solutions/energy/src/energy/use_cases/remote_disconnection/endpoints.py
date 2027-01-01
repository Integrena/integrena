"""FastAPI-free declarative HTTP endpoint handlers for Remote Device Command Batches."""

from __future__ import annotations

from typing import cast

from energy.data.api_state import EnergyApiState
from energy.domain.models import DeviceCommandBatch
from energy.use_cases.remote_disconnection.commands import (
    CancelDisconnectBatchCommand,
    CancelDisconnectBatchUseCase,
    ListDeviceCommandBatchesQuery,
    ListDeviceCommandBatchesUseCase,
)
from http_api import AuthenticatedOperator, PlatformOpsStorePort
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    parse_body_str,
    parse_query_int,
    parse_query_str,
)
from seedwork import JsonDict, Result, TransientError


def _batch_to_dict(batch: DeviceCommandBatch) -> JsonDict:
    return {
        "id": batch.id,
        "external_batch_id": batch.external_batch_id,
        "source_system": batch.source_system,
        "source_transport": batch.source_transport.value,
        "command_type": batch.command_type.value,
        "response_mode": batch.response_mode.value,
        "callback_transport": batch.callback_transport.value,
        "callback_target": batch.callback_target,
        "policy_key": batch.policy_key,
        "status": batch.status.value,
        "temporal_workflow_id": batch.temporal_workflow_id,
        "raw_event_id": batch.raw_event_id,
        "expires_at_utc": batch.expires_at_utc.isoformat(),
        "total_count": batch.total_count,
        "succeeded_count": batch.succeeded_count,
        "failed_count": batch.failed_count,
        "skipped_count": batch.skipped_count,
        "blocked_count": batch.blocked_count,
        "expired_count": batch.expired_count,
        "cancelled_count": batch.cancelled_count,
        "created_at_utc": batch.created_at_utc.isoformat(),
        "completed_at_utc": batch.completed_at_utc.isoformat() if batch.completed_at_utc else None,
    }


async def list_device_command_batches(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.device_command_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Device command repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    status_res = parse_query_str(req.query_params, "status", max_length=64)
    if status_res.is_err:
        return Result.fail(status_res.unwrap_err())
    limit_res = parse_query_int(req.query_params, "limit", default=50, ge=1, le=200)
    if limit_res.is_err:
        return Result.fail(limit_res.unwrap_err())
    offset_res = parse_query_int(req.query_params, "offset", default=0, ge=0)
    if offset_res.is_err:
        return Result.fail(offset_res.unwrap_err())
    res = await ListDeviceCommandBatchesUseCase(
        command_repo=req.module_state.device_command_repo
    ).execute(
        ListDeviceCommandBatchesQuery(
            status=status_res.unwrap(), limit=limit_res.unwrap(), offset=offset_res.unwrap()
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    page = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "items": [_batch_to_dict(b) for b in page.items],
                "total_count": page.total_count,
            },
        )
    )


async def cancel_device_command_batch(req: ApiEndpointRequest) -> ApiEndpointResult:
    if not isinstance(req.module_state, EnergyApiState):
        return Result.fail(
            TransientError(
                code="ENERGY_STATE_UNAVAILABLE",
                message="Energy module state is not configured on this API instance.",
                remediation_hint="Verify Energy module initialization on API startup.",
            )
        )
    state = req.module_state
    if state.device_command_repo is None:
        return Result.fail(
            TransientError(
                code="DEVICE_COMMAND_REPO_UNAVAILABLE",
                message="Device command repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if req.platform_ops_store is None or not isinstance(req.operator, AuthenticatedOperator):
        return Result.fail(
            TransientError(
                code="PLATFORM_OPS_STORE_UNAVAILABLE",
                message="Platform operational store is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    reason_res = parse_body_str(req.body_json, "reason", min_length=5, max_length=500)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    batch_id = req.path_params.get("batch_id", "")
    res = await CancelDisconnectBatchUseCase(
        command_repo=state.device_command_repo,
        ingress_dispatcher=state.ingress_dispatcher,
        platform_ops_store=cast(PlatformOpsStorePort, req.platform_ops_store),
    ).execute(
        CancelDisconnectBatchCommand(batch_id=batch_id, reason=reason_res.unwrap()),
        operator=req.operator,
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    dto = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "batch_id": dto.batch_id,
                "workflow_id": dto.workflow_id,
                "signal_delivered": dto.signal_delivered,
            },
        )
    )


__all__ = [
    "cancel_device_command_batch",
    "list_device_command_batches",
]
