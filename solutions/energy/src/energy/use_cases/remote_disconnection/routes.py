"""FastAPI Router for Energy Remote Device Command Batches."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from authz import PlatformCapability
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.domain.models import DeviceCommandBatch
from energy.use_cases.remote_disconnection.commands import (
    CancelDisconnectBatchCommand,
    CancelDisconnectBatchUseCase,
    ListDeviceCommandBatchesQuery,
    ListDeviceCommandBatchesUseCase,
)
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    raise_http_for_domain_error,
    require_host_platform_ops_store,
    require_module_state,
    require_state_dependency,
)
from seedwork import TransientError

router = APIRouter(prefix="/api/v1/energy", tags=["energy-operations"])


class DeviceCommandBatchResponse(BaseModel):
    id: str
    external_batch_id: str
    source_system: str
    source_transport: str
    command_type: str
    response_mode: str
    callback_transport: str
    callback_target: str | None = None
    policy_key: str
    status: str
    temporal_workflow_id: str | None = None
    raw_event_id: str | None = None
    expires_at_utc: datetime
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int = 0
    created_at_utc: datetime
    completed_at_utc: datetime | None = None


class DeviceCommandBatchListResponse(BaseModel):
    items: list[DeviceCommandBatchResponse]
    total_count: int


class CancelCommandBatchRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)


class CancelCommandBatchResponse(BaseModel):
    batch_id: str
    workflow_id: str
    signal_delivered: bool


def _to_batch_response(batch: DeviceCommandBatch) -> DeviceCommandBatchResponse:
    return DeviceCommandBatchResponse(
        id=batch.id,
        external_batch_id=batch.external_batch_id,
        source_system=batch.source_system,
        source_transport=batch.source_transport.value,
        command_type=batch.command_type.value,
        response_mode=batch.response_mode.value,
        callback_transport=batch.callback_transport.value,
        callback_target=batch.callback_target,
        policy_key=batch.policy_key,
        status=batch.status.value,
        temporal_workflow_id=batch.temporal_workflow_id,
        raw_event_id=batch.raw_event_id,
        expires_at_utc=batch.expires_at_utc,
        total_count=batch.total_count,
        succeeded_count=batch.succeeded_count,
        failed_count=batch.failed_count,
        skipped_count=batch.skipped_count,
        blocked_count=batch.blocked_count,
        expired_count=batch.expired_count,
        cancelled_count=batch.cancelled_count,
        created_at_utc=batch.created_at_utc,
        completed_at_utc=batch.completed_at_utc,
    )


@router.get("/command-batches", response_model=DeviceCommandBatchListResponse)
async def list_device_command_batches(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="device_command_batch")
        ),
    ],
    status: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> DeviceCommandBatchListResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    ops_store = require_state_dependency(
        state.ops_store, message="Energy operational PostgreSQL store is not configured."
    )
    res = await ListDeviceCommandBatchesUseCase(ops_store=ops_store).execute(
        ListDeviceCommandBatchesQuery(status=status, limit=limit, offset=offset)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return DeviceCommandBatchListResponse(
        items=[_to_batch_response(b) for b in page.items],
        total_count=page.total_count,
    )


@router.post("/command-batches/{batch_id}/cancel", response_model=CancelCommandBatchResponse)
async def cancel_device_command_batch(
    request: Request,
    batch_id: str,
    body: CancelCommandBatchRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="device_command_batch",
                resource_id_param="batch_id",
            )
        ),
    ],
) -> CancelCommandBatchResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    platform_ops_store = require_host_platform_ops_store(request)
    if state.device_command_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="DEVICE_COMMAND_REPO_UNAVAILABLE",
                message="Device command repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await CancelDisconnectBatchUseCase(
        command_repo=state.device_command_repo,
        ingress_dispatcher=state.ingress_dispatcher,
        platform_ops_store=platform_ops_store,
    ).execute(
        CancelDisconnectBatchCommand(batch_id=batch_id, reason=body.reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return CancelCommandBatchResponse(
        batch_id=dto.batch_id,
        workflow_id=dto.workflow_id,
        signal_delivered=dto.signal_delivered,
    )
