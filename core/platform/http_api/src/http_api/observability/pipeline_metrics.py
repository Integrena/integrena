"""Industry-agnostic Layer-1 24-hour declarative Pipeline Stage Metrics service."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from sqlalchemy import ColumnElement, MetaData, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAuditRecord, RawEventStatus
from connections import (
    PipelineGraphSpec,
    PipelineStageMetricKind,
    PipelineStageMetricSpec,
    PipelineStageNode,
)
from database import Base, SessionProviderPort
from delivery_ledger import DeliveryLedgerRecord, DeliveryStatus
from http_api.observability._serializers import build_default_filter_predicates
from runtime.entity_specs import EntityTableSpec
from runtime.read_model_contracts import PipelineStageStatusDto
from strace import TraceEventRecord
from temporal import WorkflowExecutionStatus
from temporal.index.models import WorkflowExecutionIndexRecord


@dataclass(frozen=True, slots=True)
class _StageEvalContext:
    """Typed context passed to each Open-Closed PipelineStageMetricKind strategy."""

    session: AsyncSession
    metadata: MetaData
    specs_by_key: Mapping[str, EntityTableSpec]
    stage: PipelineStageNode
    metric: PipelineStageMetricSpec
    since_utc: datetime


type _StageMetricHandler = Callable[[_StageEvalContext], Awaitable[tuple[int, int, int]]]


async def _compute_raw_event_stage(ctx: _StageEvalContext) -> tuple[int, int, int]:
    base_preds: list[ColumnElement[bool]] = [RawEventAuditRecord.received_at_utc >= ctx.since_utc]
    if ctx.metric.event_types:
        base_preds.append(RawEventAuditRecord.event_type.in_(ctx.metric.event_types))
    stmt = (
        select(RawEventAuditRecord.status, func.count(RawEventAuditRecord.id))
        .where(*base_preds)
        .group_by(RawEventAuditRecord.status)
    )
    rows = (await ctx.session.execute(stmt)).all()
    counts = {str(status): int(cnt) for status, cnt in rows}
    processed = sum(counts.values())
    failed = counts.get(RawEventStatus.QUARANTINED.value, 0) + counts.get(
        RawEventStatus.FAILED.value, 0
    )
    lag = counts.get(RawEventStatus.RECEIVED.value, 0)
    return processed, failed, lag


async def _compute_strace_stage(ctx: _StageEvalContext) -> tuple[int, int, int]:
    ok_types = ctx.metric.event_types or (ctx.stage.stage_id,)
    all_types = tuple(dict.fromkeys((*ok_types, *ctx.metric.failed_event_types)))
    stmt = (
        select(TraceEventRecord.event_type, func.count(TraceEventRecord.id))
        .where(
            TraceEventRecord.event_type.in_(all_types),
            TraceEventRecord.created_at_utc >= ctx.since_utc,
        )
        .group_by(TraceEventRecord.event_type)
    )
    rows = (await ctx.session.execute(stmt)).all()
    counts = {str(ev_type): int(cnt) for ev_type, cnt in rows}
    processed = sum(counts.get(t, 0) for t in ok_types)
    failed = sum(counts.get(t, 0) for t in ctx.metric.failed_event_types)
    return processed, failed, 0


async def _compute_delivery_stage(ctx: _StageEvalContext) -> tuple[int, int, int]:
    preds: list[ColumnElement[bool]] = [DeliveryLedgerRecord.created_at_utc >= ctx.since_utc]
    if ctx.metric.entity_types:
        preds.append(DeliveryLedgerRecord.entity_type.in_(ctx.metric.entity_types))
    stmt = (
        select(DeliveryLedgerRecord.status, func.count(DeliveryLedgerRecord.id))
        .where(*preds)
        .group_by(DeliveryLedgerRecord.status)
    )
    rows = (await ctx.session.execute(stmt)).all()
    counts = {str(status): int(cnt) for status, cnt in rows}
    processed = counts.get(DeliveryStatus.DELIVERED.value, 0)
    failed = counts.get(DeliveryStatus.FAILED.value, 0)
    lag = counts.get(DeliveryStatus.IN_FLIGHT.value, 0) + counts.get(
        DeliveryStatus.RETRYING.value, 0
    )
    return processed, failed, lag


async def _compute_workflow_stage(ctx: _StageEvalContext) -> tuple[int, int, int]:
    base_preds: list[ColumnElement[bool]] = []
    if ctx.metric.workflow_types:
        base_preds.append(WorkflowExecutionIndexRecord.workflow_type.in_(ctx.metric.workflow_types))
    running_stmt = select(func.count(WorkflowExecutionIndexRecord.workflow_id)).where(
        *base_preds,
        WorkflowExecutionIndexRecord.status == WorkflowExecutionStatus.RUNNING.value,
    )
    running_count = int((await ctx.session.execute(running_stmt)).scalar_one() or 0)

    recent_stmt = (
        select(
            WorkflowExecutionIndexRecord.status,
            func.count(WorkflowExecutionIndexRecord.workflow_id),
        )
        .where(
            *base_preds,
            WorkflowExecutionIndexRecord.start_time_utc >= ctx.since_utc,
        )
        .group_by(WorkflowExecutionIndexRecord.status)
    )
    recent_counts = {
        str(st): int(cnt) for st, cnt in (await ctx.session.execute(recent_stmt)).all()
    }
    processed = recent_counts.get(WorkflowExecutionStatus.COMPLETED.value, 0)
    failed = recent_counts.get(WorkflowExecutionStatus.FAILED.value, 0) + recent_counts.get(
        WorkflowExecutionStatus.TIMED_OUT.value, 0
    )
    if ctx.metric.count_as_lag:
        return processed, failed, running_count
    return processed + running_count, failed, 0


async def _compute_entity_count_stage(ctx: _StageEvalContext) -> tuple[int, int, int]:
    if not ctx.metric.entity_key:
        return 0, 0, 0
    entity_spec = ctx.specs_by_key.get(ctx.metric.entity_key.strip().lower())
    if (
        entity_spec is None
        or entity_spec.table_name is None
        or entity_spec.table_name not in ctx.metadata.tables
    ):
        return 0, 0, 0
    table = ctx.metadata.tables[entity_spec.table_name]
    preds = build_default_filter_predicates(ctx.metadata, entity_spec)
    if (
        ctx.metric.filter_column
        and ctx.metric.filter_column in table.c
        and ctx.metric.filter_values
    ):
        preds.append(table.c[ctx.metric.filter_column].in_(ctx.metric.filter_values))
    if ctx.metric.timestamp_column and ctx.metric.timestamp_column in table.c:
        preds.append(table.c[ctx.metric.timestamp_column] >= ctx.since_utc)
    stmt = select(func.count(table.c[entity_spec.id_column])).where(*preds)
    count = int((await ctx.session.execute(stmt)).scalar_one() or 0)
    if ctx.metric.count_as_lag:
        return 0, 0, count
    return count, 0, 0


_STAGE_METRIC_HANDLERS: MappingProxyType[PipelineStageMetricKind, _StageMetricHandler] = (
    MappingProxyType(
        {
            PipelineStageMetricKind.RAW_EVENT_AUDIT: _compute_raw_event_stage,
            PipelineStageMetricKind.STRACE_EVENT: _compute_strace_stage,
            PipelineStageMetricKind.DELIVERY_LEDGER: _compute_delivery_stage,
            PipelineStageMetricKind.WORKFLOW_ACTIVE: _compute_workflow_stage,
            PipelineStageMetricKind.ENTITY_COUNT: _compute_entity_count_stage,
        }
    )
)


async def _compute_stage_node(
    *,
    session: AsyncSession,
    metadata: MetaData,
    specs_by_key: Mapping[str, EntityTableSpec],
    stage: PipelineStageNode,
    since_utc: datetime,
) -> PipelineStageStatusDto:
    metric = stage.metric_spec or PipelineStageMetricSpec(kind=PipelineStageMetricKind.STRACE_EVENT)
    handler = _STAGE_METRIC_HANDLERS[metric.kind]
    processed, failed, lag = await handler(
        _StageEvalContext(
            session=session,
            metadata=metadata,
            specs_by_key=specs_by_key,
            stage=stage,
            metric=metric,
            since_utc=since_utc,
        )
    )
    return PipelineStageStatusDto(
        stage_id=stage.stage_id,
        processed_24h=processed,
        failed_24h=failed,
        lag_count=lag,
    )


class PlatformPipelineMetricsService:
    """Generic Root-1 pipeline stage metrics engine executing declarative PipelineStageMetricSpecs."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort,
        entity_specs: Sequence[EntityTableSpec] = (),
        metadata: MetaData | None = None,
    ) -> None:
        self._db_provider = db_provider
        self._specs_by_key: dict[str, EntityTableSpec] = {
            spec.entity_key.strip().lower(): spec for spec in entity_specs
        }
        self._metadata = metadata if metadata is not None else Base.metadata

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
        if not specs:
            return MappingProxyType({})
        result: dict[str, tuple[PipelineStageStatusDto, ...]] = {}
        async with self._db_provider.read_only_snapshot_session() as session:
            for graph in specs:
                stage_dtos = [
                    await _compute_stage_node(
                        session=session,
                        metadata=self._metadata,
                        specs_by_key=self._specs_by_key,
                        stage=stage,
                        since_utc=since_utc,
                    )
                    for stage in graph.stages
                ]
                result[graph.pipeline_id] = tuple(stage_dtos)
        return MappingProxyType(result)


__all__ = ["PlatformPipelineMetricsService"]
