"""Industry-agnostic Layer-1 24-hour Platform Health Overview service with optional HealthKpiSpecs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import MetaData, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAuditRecord, RawEventStatus
from connections import (
    ConnectionRecord,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncRunRecord,
    SyncRunStatus,
)
from correlation import WorkflowLinkRecord, WorkflowLinkStatus
from database import Base, SessionProviderPort
from delivery_ledger import DeliveryLedgerRecord, DeliveryStatus
from http_api.observability._serializers import build_default_filter_predicates
from runtime.entity_specs import EntityTableSpec, HealthKpiSpec, KpiAggregation
from seedwork import DomainError, JsonDict, Result, require_aware_now, utc_now
from temporal import WorkflowExecutionStatus
from temporal.index.models import WorkflowExecutionIndexRecord


@dataclass(frozen=True, slots=True)
class HealthKpiCardDto:
    """One optional industry-declared KPI card executed declaratively by Root 1."""

    key: str
    label: str
    entity_key: str
    value: int | float
    severity_exceeded: bool = False


async def _evaluate_extra_kpi(
    *,
    session: AsyncSession,
    metadata: MetaData,
    specs_by_key: Mapping[str, EntityTableSpec],
    kpi: HealthKpiSpec,
    now_utc: datetime,
) -> HealthKpiCardDto | None:
    entity_spec = specs_by_key.get(kpi.entity_key.strip().lower())
    if (
        entity_spec is None
        or entity_spec.table_name is None
        or entity_spec.table_name not in metadata.tables
    ):
        return None
    table = metadata.tables[entity_spec.table_name]
    base_preds = build_default_filter_predicates(metadata, entity_spec)
    if kpi.window_hours is not None and kpi.timestamp_column and kpi.timestamp_column in table.c:
        since_utc = now_utc - timedelta(hours=max(1, kpi.window_hours))
        base_preds.append(table.c[kpi.timestamp_column] >= since_utc)

    filtered_preds = list(base_preds)
    if kpi.filter_column and kpi.filter_column in table.c and kpi.filter_values:
        filtered_preds.append(table.c[kpi.filter_column].in_(kpi.filter_values))

    filtered_count = int(
        (
            await session.execute(
                select(func.count(table.c[entity_spec.id_column])).where(*filtered_preds)
            )
        ).scalar_one()
        or 0
    )
    value: int | float
    if kpi.aggregation is KpiAggregation.RATIO_PCT:
        total_count = int(
            (
                await session.execute(
                    select(func.count(table.c[entity_spec.id_column])).where(*base_preds)
                )
            ).scalar_one()
            or 0
        )
        value = round((filtered_count / total_count) * 100.0, 2) if total_count > 0 else 100.0
    else:
        value = filtered_count

    exceeded = kpi.severity_threshold is not None and value >= kpi.severity_threshold
    return HealthKpiCardDto(
        key=kpi.key,
        label=kpi.label,
        entity_key=entity_spec.entity_key,
        value=value,
        severity_exceeded=exceeded,
    )


class PlatformHealthOverviewService:
    """Computes universal 24h platform health KPIs + declarative industry HealthKpiSpecs."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort,
        entity_specs: Sequence[EntityTableSpec] = (),
        health_kpi_specs: Sequence[HealthKpiSpec] = (),
        metadata: MetaData | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._db_provider = db_provider
        self._specs_by_key: dict[str, EntityTableSpec] = {
            spec.entity_key.strip().lower(): spec for spec in entity_specs
        }
        self._health_kpi_specs = tuple(health_kpi_specs)
        self._metadata = metadata if metadata is not None else Base.metadata
        self._clock = clock

    async def get_health_overview(
        self,
        *,
        instance_id: str,
        env: str,
    ) -> Result[JsonDict, DomainError]:
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()
        since_utc = now_utc - timedelta(hours=24)

        async with self._db_provider.read_only_snapshot_session() as session:
            # 1. Inbound RawEventAudit (24h)
            raw_rows = (
                await session.execute(
                    select(RawEventAuditRecord.status, func.count(RawEventAuditRecord.id))
                    .where(RawEventAuditRecord.received_at_utc >= since_utc)
                    .group_by(RawEventAuditRecord.status)
                )
            ).all()
            raw_counts = {str(st): int(cnt) for st, cnt in raw_rows}
            inbound_events_24h = sum(raw_counts.values())
            quarantined_events_24h = raw_counts.get(
                RawEventStatus.QUARANTINED.value, 0
            ) + raw_counts.get(RawEventStatus.FAILED.value, 0)

            # 2. Outbound DeliveryLedger (24h)
            dlv_rows = (
                await session.execute(
                    select(DeliveryLedgerRecord.status, func.count(DeliveryLedgerRecord.id))
                    .where(DeliveryLedgerRecord.created_at_utc >= since_utc)
                    .group_by(DeliveryLedgerRecord.status)
                )
            ).all()
            dlv_counts = {str(st): int(cnt) for st, cnt in dlv_rows}
            deliveries_succeeded_24h = dlv_counts.get(DeliveryStatus.DELIVERED.value, 0)
            deliveries_failed_24h = dlv_counts.get(DeliveryStatus.FAILED.value, 0)
            terminal_deliveries = deliveries_succeeded_24h + deliveries_failed_24h
            delivery_success_rate_pct: float | None = (
                round((deliveries_succeeded_24h / terminal_deliveries) * 100.0, 2)
                if terminal_deliveries > 0
                else None
            )

            # 3. Workflows (Temporal CQRS index + SyncRuns)
            active_wf_index = int(
                (
                    await session.execute(
                        select(func.count(WorkflowExecutionIndexRecord.workflow_id)).where(
                            WorkflowExecutionIndexRecord.status
                            == WorkflowExecutionStatus.RUNNING.value
                        )
                    )
                ).scalar_one()
                or 0
            )
            active_sync_runs = int(
                (
                    await session.execute(
                        select(func.count(SyncRunRecord.id)).where(
                            SyncRunRecord.status.in_(
                                (SyncRunStatus.QUEUED.value, SyncRunStatus.RUNNING.value)
                            )
                        )
                    )
                ).scalar_one()
                or 0
            )
            active_workflows = active_wf_index + active_sync_runs

            failed_wf_index = int(
                (
                    await session.execute(
                        select(func.count(WorkflowExecutionIndexRecord.workflow_id)).where(
                            WorkflowExecutionIndexRecord.status.in_(
                                (
                                    WorkflowExecutionStatus.FAILED.value,
                                    WorkflowExecutionStatus.TIMED_OUT.value,
                                )
                            ),
                            WorkflowExecutionIndexRecord.start_time_utc >= since_utc,
                        )
                    )
                ).scalar_one()
                or 0
            )
            failed_sync_runs = int(
                (
                    await session.execute(
                        select(func.count(SyncRunRecord.id)).where(
                            SyncRunRecord.status == SyncRunStatus.FAILED.value,
                            SyncRunRecord.started_at_utc >= since_utc,
                        )
                    )
                ).scalar_one()
                or 0
            )
            failed_workflows_24h = failed_wf_index + failed_sync_runs

            # 4. Connections
            active_connections = int(
                (
                    await session.execute(
                        select(func.count(ConnectionRecord.id)).where(
                            ConnectionRecord.status == ConnectionStatus.ACTIVE.value
                        )
                    )
                ).scalar_one()
                or 0
            )
            unhealthy_connections = int(
                (
                    await session.execute(
                        select(func.count(ConnectionRecord.id)).where(
                            or_(
                                ConnectionRecord.status == ConnectionStatus.ERROR.value,
                                ConnectionRecord.last_test_status.in_(
                                    (
                                        ConnectionTestStatus.UNREACHABLE.value,
                                        ConnectionTestStatus.CERT_ERROR.value,
                                    )
                                ),
                            )
                        )
                    )
                ).scalar_one()
                or 0
            )

            # 5. Async Workflow Correlations
            waiting_correlations = int(
                (
                    await session.execute(
                        select(func.count(WorkflowLinkRecord.id)).where(
                            WorkflowLinkRecord.status == WorkflowLinkStatus.WAITING.value
                        )
                    )
                ).scalar_one()
                or 0
            )
            expired_correlations_24h = int(
                (
                    await session.execute(
                        select(func.count(WorkflowLinkRecord.id)).where(
                            WorkflowLinkRecord.status == WorkflowLinkStatus.EXPIRED.value,
                            WorkflowLinkRecord.created_at_utc >= since_utc,
                        )
                    )
                ).scalar_one()
                or 0
            )

            # 6. Optional Industry HealthKpiSpecs
            extra_cards: list[HealthKpiCardDto] = []
            for kpi_spec in self._health_kpi_specs:
                card = await _evaluate_extra_kpi(
                    session=session,
                    metadata=self._metadata,
                    specs_by_key=self._specs_by_key,
                    kpi=kpi_spec,
                    now_utc=now_utc,
                )
                if card is not None:
                    extra_cards.append(card)

        return Result.ok(
            {
                "instance_id": instance_id,
                "env": env,
                "computed_at_utc": now_utc.isoformat(),
                "inbound_events_24h": inbound_events_24h,
                "quarantined_events_24h": quarantined_events_24h,
                "deliveries_succeeded_24h": deliveries_succeeded_24h,
                "deliveries_failed_24h": deliveries_failed_24h,
                "delivery_success_rate_pct": delivery_success_rate_pct,
                "active_workflows": active_workflows,
                "failed_workflows_24h": failed_workflows_24h,
                "active_connections": active_connections,
                "unhealthy_connections": unhealthy_connections,
                "waiting_correlations": waiting_correlations,
                "expired_correlations_24h": expired_correlations_24h,
                "extra_kpis": [
                    {
                        "key": c.key,
                        "label": c.label,
                        "entity_key": c.entity_key,
                        "value": c.value,
                        "severity_exceeded": c.severity_exceeded,
                    }
                    for c in extra_cards
                ],
            }
        )


__all__ = [
    "HealthKpiCardDto",
    "PlatformHealthOverviewService",
]
