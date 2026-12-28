"""Dry-Run Replay Preview Diff and Audited Universal 3-Checkpoint Pipeline Replay HTTP endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request
from pydantic import BaseModel, Field, model_validator

from api.application import (
    ExecuteBulkReplayCommand,
    ExecuteBulkReplayUseCase,
    ExecuteReplayCommand,
    ExecuteReplayUseCase,
    PreviewBulkReplayUseCase,
    PreviewReplayUseCase,
)
from api.ports import AuthenticatedOperator
from api.runtime import get_api_runtime, require_ops_store
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error
from replay import (
    BulkReplayFilterDTO,
    ReplayPreviewRequestDTO,
    ReplayStage,
    ReplayTargetType,
)
from seedwork import JsonDict, normalize_optional_utc

router = APIRouter(prefix="/api/v1/replay", tags=["replay"])


class ReplayPreviewRequest(BaseModel):
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    target_id: str = Field(..., min_length=1, max_length=128)
    modified_payload: JsonDict | None = None


class ReplayPreviewResponse(BaseModel):
    target_id: str
    target_type: str
    target_stage: str
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    estimated_duration_seconds: float
    will_deliver_to_egress: bool
    requires_idempotency_key: bool


class ReplayExecuteRequest(BaseModel):
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    target_id: str = Field(..., min_length=1, max_length=128)
    reason: str = Field(..., min_length=1, max_length=500)
    idempotency_key: str | None = Field(default=None, max_length=256)
    original_trace_id: str | None = Field(default=None, max_length=128)
    correlation_id: str | None = Field(default=None, max_length=128)
    payload_override: JsonDict | None = None


class ReplayExecuteResponse(BaseModel):
    replay_id: str
    trace_id: str
    target_stage: str
    target_type: str
    target_id: str
    status: str
    initiated_at_utc: datetime
    audit_log_id: str
    was_idempotency_hit: bool = False


@router.post("/preview", response_model=ReplayPreviewResponse)
async def preview_replay(
    body: ReplayPreviewRequest,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type="replay")),
    ],
) -> ReplayPreviewResponse:
    runtime = get_api_runtime(request)
    res = await PreviewReplayUseCase(replay_coordinator=runtime.replay_coordinator).execute(
        ReplayPreviewRequestDTO(
            target_id=body.target_id,
            target_stage=body.target_stage,
            target_type=body.target_type,
            modified_payload=body.modified_payload,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ReplayPreviewResponse(
        target_id=dto.target_id,
        target_type=dto.target_type.value,
        target_stage=dto.target_stage.value,
        affected_entity_count=dto.affected_entity_count,
        total_record_count=dto.total_record_count,
        window_start_utc=dto.window_start_utc,
        window_end_utc=dto.window_end_utc,
        estimated_duration_seconds=dto.estimated_duration_seconds,
        will_deliver_to_egress=dto.will_deliver_to_egress,
        requires_idempotency_key=dto.requires_idempotency_key,
    )


class BulkReplayPreviewRequest(BaseModel):
    target_stage: ReplayStage = ReplayStage.QUARANTINE
    source_system: str | None = Field(default=None, max_length=64)
    event_type: str | None = Field(default=None, max_length=128)
    quarantine_reason_code: str | None = Field(default=None, max_length=64)
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    max_records: int = Field(default=500, ge=1, le=1_000)
    rate_limit_per_sec: float = Field(default=100.0, gt=0.0, le=5_000.0)

    @model_validator(mode="after")
    def _validate_window(self) -> BulkReplayPreviewRequest:
        norm_from: datetime | None = None
        if self.from_utc is not None:
            res = normalize_optional_utc(self.from_utc, field_name="from_utc")
            if res.is_err:
                raise ValueError(res.unwrap_err().message)
            norm_from = res.unwrap()
        norm_to: datetime | None = None
        if self.to_utc is not None:
            res = normalize_optional_utc(self.to_utc, field_name="to_utc")
            if res.is_err:
                raise ValueError(res.unwrap_err().message)
            norm_to = res.unwrap()
        if norm_from is not None and norm_to is not None and norm_from > norm_to:
            raise ValueError("from_utc must be <= to_utc.")
        self.from_utc = norm_from
        self.to_utc = norm_to
        return self


class BulkReplayPreviewResponse(BaseModel):
    target_stage: str
    matched_count: int
    replay_count: int
    sample_event_ids: list[str]
    window_start_utc: datetime | None
    window_end_utc: datetime | None
    estimated_duration_seconds: float
    execution_engine: str


class BulkReplayExecuteRequest(BulkReplayPreviewRequest):
    reason: str = Field(..., min_length=1, max_length=500)
    idempotency_key: str | None = Field(default=None, max_length=256)


class BulkReplayExecuteResponse(BaseModel):
    replay_id: str
    parent_trace_id: str
    target_stage: str
    matched_count: int
    dispatched_count: int
    failed_count: int
    execution_engine: str
    status: str
    initiated_at_utc: datetime
    audit_log_id: str
    was_idempotency_hit: bool = False


@router.post("/bulk/preview", response_model=BulkReplayPreviewResponse)
async def preview_bulk_replay(
    body: BulkReplayPreviewRequest,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type="replay")),
    ],
) -> BulkReplayPreviewResponse:
    runtime = get_api_runtime(request)
    res = await PreviewBulkReplayUseCase(raw_event_query=runtime.raw_event_query).execute(
        BulkReplayFilterDTO(
            target_stage=body.target_stage,
            source_system=body.source_system,
            event_type=body.event_type,
            quarantine_reason_code=body.quarantine_reason_code,
            from_utc=body.from_utc,
            to_utc=body.to_utc,
            max_records=body.max_records,
            rate_limit_per_sec=body.rate_limit_per_sec,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return BulkReplayPreviewResponse(
        target_stage=dto.target_stage.value,
        matched_count=dto.matched_count,
        replay_count=dto.replay_count,
        sample_event_ids=list(dto.sample_event_ids),
        window_start_utc=dto.window_start_utc,
        window_end_utc=dto.window_end_utc,
        estimated_duration_seconds=dto.estimated_duration_seconds,
        execution_engine=dto.execution_engine.value,
    )


@router.post("/bulk/execute", response_model=BulkReplayExecuteResponse, status_code=202)
async def execute_bulk_replay(
    body: BulkReplayExecuteRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_REPLAY_ADMIN, resource_type="replay")),
    ],
    idempotency_key_header: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> BulkReplayExecuteResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    body_idem = body.idempotency_key.strip() if body.idempotency_key else ""
    header_idem = idempotency_key_header.strip() if idempotency_key_header else ""
    res = await ExecuteBulkReplayUseCase(
        ops_store=ops_store,
        raw_event_query=runtime.raw_event_query,
        raw_event_replayer=runtime.raw_event_replayer,
        replay_ledger=runtime.replay_ledger_repo,
    ).execute(
        ExecuteBulkReplayCommand(
            filter=BulkReplayFilterDTO(
                target_stage=body.target_stage,
                source_system=body.source_system,
                event_type=body.event_type,
                quarantine_reason_code=body.quarantine_reason_code,
                from_utc=body.from_utc,
                to_utc=body.to_utc,
                max_records=body.max_records,
                rate_limit_per_sec=body.rate_limit_per_sec,
            ),
            actor=operator.subject,
            reason=body.reason,
            idempotency_key=body_idem or header_idem or None,
            tenant_id=operator.tenant_id,
            app_slug=operator.app_slug,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    outcome = res.unwrap()
    r = outcome.result
    return BulkReplayExecuteResponse(
        replay_id=r.replay_id,
        parent_trace_id=r.parent_trace_id,
        target_stage=r.target_stage.value,
        matched_count=r.matched_count,
        dispatched_count=r.dispatched_count,
        failed_count=r.failed_count,
        execution_engine=r.execution_engine.value,
        status=r.status.value,
        initiated_at_utc=r.initiated_at_utc,
        audit_log_id=outcome.audit_log_id,
        was_idempotency_hit=r.was_idempotency_hit,
    )


@router.post("/execute", response_model=ReplayExecuteResponse, status_code=202)
async def execute_replay(
    body: ReplayExecuteRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_REPLAY_ADMIN, resource_type="replay")),
    ],
    idempotency_key_header: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> ReplayExecuteResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    body_idem = body.idempotency_key.strip() if body.idempotency_key else ""
    header_idem = idempotency_key_header.strip() if idempotency_key_header else ""
    resolved_idem_key = body_idem or header_idem or None
    res = await ExecuteReplayUseCase(
        ops_store=ops_store,
        replay_coordinator=runtime.replay_coordinator,
    ).execute(
        ExecuteReplayCommand(
            target_id=body.target_id,
            target_stage=body.target_stage,
            target_type=body.target_type,
            actor=operator.subject,
            reason=body.reason,
            idempotency_key=resolved_idem_key,
            payload_override=body.payload_override,
            original_trace_id=body.original_trace_id,
            correlation_id=body.correlation_id,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    outcome = res.unwrap()
    return ReplayExecuteResponse(
        replay_id=outcome.replay.replay_id,
        trace_id=outcome.replay.trace_id,
        target_stage=outcome.replay.target_stage.value,
        target_type=outcome.replay.target_type.value,
        target_id=outcome.replay.target_id,
        status=outcome.replay.status.value,
        initiated_at_utc=outcome.replay.initiated_at_utc,
        audit_log_id=outcome.audit_log_id,
        was_idempotency_hit=outcome.replay.was_idempotency_hit,
    )
