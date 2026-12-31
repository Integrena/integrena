"""Pure HTTP FastAPI router for MDMS bulk profile read ingress (400/202 envelope) & batch reads."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from authz import PlatformCapability
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
    DEFAULT_PROFILE_READ_TIMEZONE,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadValidationErrorCode,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.domain.rules import format_local_wire_timestamp
from energy.use_cases.profile_read.commands import (
    GetProfileReadBatchUseCase,
    ListProfileReadBatchesUseCase,
    SubmitBulkProfileReadUseCase,
)
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    http_status_for_error_category,
    raise_http_for_domain_error,
    read_json_object_body,
    require_module_state,
    require_state_dependency,
    utc_now,
)
from security import scrub_string_value
from seedwork import DomainError, JsonDict

router = APIRouter(tags=["profile-reads"])

_PROFILE_READ_RESOURCE = "profile_read_batch"
_ACCEPTED_MESSAGE = "Your command has been successfully submitted and is being processed."

_OPERATOR_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type=_PROFILE_READ_RESOURCE)
)
_VIEWER_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_VIEWER, resource_type=_PROFILE_READ_RESOURCE)
)
_VIEWER_ITEM_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_VIEWER,
        resource_type=_PROFILE_READ_RESOURCE,
        resource_id_param="batch_id",
    )
)


class ProfileReadBatchResponse(BaseModel):
    id: str
    source_system: str
    request_id: str
    profile_name: str
    profile_obis: str
    command_to: str
    priority: str
    status: str
    total_devices: int
    succeeded_count: int
    partial_count: int
    no_data_count: int
    failed_count: int
    expired_count: int
    temporal_workflow_id: str
    start_date_utc: datetime | None = None
    end_date_utc: datetime | None = None
    expiry_at_utc: datetime | None = None
    created_at_utc: datetime
    completed_at_utc: datetime | None = None


class ProfileReadBatchListResponse(BaseModel):
    items: list[ProfileReadBatchResponse]
    total_count: int


def _to_batch_response(batch: ProfileReadBatch) -> ProfileReadBatchResponse:
    return ProfileReadBatchResponse(
        id=batch.id,
        source_system=batch.source_system,
        request_id=batch.request_id,
        profile_name=batch.profile_name.value,
        profile_obis=batch.profile_obis,
        command_to=batch.command_to.value,
        priority=batch.priority.value,
        status=batch.status.value,
        total_devices=batch.total_devices,
        succeeded_count=batch.succeeded_count,
        partial_count=batch.partial_count,
        no_data_count=batch.no_data_count,
        failed_count=batch.failed_count,
        expired_count=batch.expired_count,
        temporal_workflow_id=batch.temporal_workflow_id,
        start_date_utc=batch.start_date_utc,
        end_date_utc=batch.end_date_utc,
        expiry_at_utc=batch.expiry_at_utc,
        created_at_utc=batch.created_at_utc,
        completed_at_utc=batch.completed_at_utc,
    )


def _mdms_error_response(
    err: DomainError,
    *,
    request_id: str,
    iana_timezone: str = DEFAULT_PROFILE_READ_TIMEZONE,
    clock: Callable[[], datetime] = utc_now,
) -> JSONResponse:
    status_code = http_status_for_error_category(err.category, validation_status=400)
    message = (
        "Request validation failed." if status_code == 400 else "Request could not be accepted."
    )
    payload: JsonDict = {
        "requestId": request_id,
        "result": False,
        "data": [],
        "message": message,
        "error": {
            "code": err.code,
            "description": scrub_string_value(err.message),
        },
        "timestamp": format_local_wire_timestamp(clock(), iana_timezone=iana_timezone),
    }
    return JSONResponse(status_code=status_code, content=payload)


@router.post("/api/v1/cmd/bulk/profile/async", status_code=202)
async def submit_bulk_profile_read(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _OPERATOR_DEP],
) -> JSONResponse:
    """MDMS bulk profile read async ingress returning MDMS 202/400/409/413/503 envelope."""
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    repo = require_state_dependency(
        state.profile_read_repo,
        code=ProfileReadValidationErrorCode.PROFILE_READ_REPO_UNAVAILABLE.value,
        message="Profile read repository is not configured on this API instance.",
    )
    policy = await resolve_profile_read_policy(
        state.policy_repo, policy_key=DEFAULT_PROFILE_READ_POLICY_KEY
    )
    body_res = await read_json_object_body(request)
    if body_res.is_err:
        return _mdms_error_response(
            body_res.unwrap_err(), request_id="", iana_timezone=policy.iana_timezone
        )
    raw_body = body_res.unwrap()
    raw_req_id = raw_body.get("requestId")
    echo_req_id = raw_req_id.strip() if isinstance(raw_req_id, str) else ""

    uc_res = await SubmitBulkProfileReadUseCase(
        repo=repo,
        ingress_dispatcher=state.ingress_dispatcher,
        raw_event_repo=state.raw_event_repo,
        object_storage=state.object_storage,
        policy=policy,
    ).execute(raw_body)
    if uc_res.is_err:
        return _mdms_error_response(
            uc_res.unwrap_err(), request_id=echo_req_id, iana_timezone=policy.iana_timezone
        )

    ack = uc_res.unwrap()
    response_body: JsonDict = {
        "requestId": ack.batch.request_id,
        "result": True,
        "data": [
            {
                "profileName": [ack.batch.profile_name.value],
                "commandTriggered": "Bulk",
            }
        ],
        "message": _ACCEPTED_MESSAGE,
        "timestamp": ack.ack_timestamp_local,
    }
    return JSONResponse(status_code=202, content=response_body)


@router.get("/api/v1/profile-reads", response_model=ProfileReadBatchListResponse)
async def list_profile_read_batches(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_DEP],
    status: Annotated[ProfileReadBatchStatus | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ProfileReadBatchListResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    repo = require_state_dependency(
        state.profile_read_repo,
        code=ProfileReadValidationErrorCode.PROFILE_READ_REPO_UNAVAILABLE.value,
        message="Profile read repository is not configured on this API instance.",
    )
    res = await ListProfileReadBatchesUseCase(repo=repo).execute(
        status=status, limit=limit, offset=offset
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return ProfileReadBatchListResponse(
        items=[_to_batch_response(b) for b in page.items],
        total_count=page.total_count,
    )


@router.get("/api/v1/profile-reads/{batch_id}", response_model=ProfileReadBatchResponse)
async def get_profile_read_batch(
    request: Request,
    batch_id: str,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_ITEM_DEP],
) -> ProfileReadBatchResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    repo = require_state_dependency(
        state.profile_read_repo,
        code=ProfileReadValidationErrorCode.PROFILE_READ_REPO_UNAVAILABLE.value,
        message="Profile read repository is not configured on this API instance.",
    )
    res = await GetProfileReadBatchUseCase(repo=repo).execute(batch_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_batch_response(res.unwrap())


__all__ = ["router"]
