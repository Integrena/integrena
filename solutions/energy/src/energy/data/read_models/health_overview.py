"""24-hour Grid Integration Health KPI overview read model and provider (FastAPI-free)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from energy.data.read_models.ports import EnergyOpsStorePort
from runtime.read_model_contracts import HealthOverviewProviderPort
from seedwork import DomainError, JsonDict, Result, require_aware_now, utc_now


@dataclass(frozen=True)
class HealthOverviewDto:
    """24-hour KPI strip rendered on the Operations Cockpit home screen."""

    utility_id: str
    env: str
    interval_completeness_pct: float | None
    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    duplicate_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    failed_deliveries_24h: int
    computed_at_utc: datetime


class GetHealthOverviewUseCase:
    """Computes aggregated 24-hour AMI completeness and operational backlog counters."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        utility_id: str,
        env: str,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._utility_id = utility_id
        self._env = env
        self._clock = clock

    async def execute(self) -> Result[HealthOverviewDto, DomainError]:
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        metrics = await self._ops_store.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
        completeness: float | None
        if metrics.raw_rows_24h == 0:
            completeness = None
        else:
            unique_rows = metrics.valid_rows_24h + metrics.quarantined_rows_24h
            if unique_rows > 0:
                completeness = round((metrics.valid_rows_24h / unique_rows) * 100.0, 2)
            elif metrics.duplicate_rows_24h > 0:
                completeness = 100.0
            else:
                completeness = None
        return Result.ok(
            HealthOverviewDto(
                utility_id=self._utility_id,
                env=self._env,
                interval_completeness_pct=completeness,
                raw_rows_24h=metrics.raw_rows_24h,
                valid_rows_24h=metrics.valid_rows_24h,
                quarantined_rows_24h=metrics.quarantined_rows_24h,
                duplicate_rows_24h=metrics.duplicate_rows_24h,
                active_extraction_jobs=metrics.active_extraction_jobs,
                open_meter_events=metrics.open_meter_events,
                escalated_meter_events=metrics.escalated_meter_events,
                failed_deliveries_24h=metrics.failed_deliveries_24h,
                computed_at_utc=now,
            )
        )


class EnergyHealthOverviewProvider(HealthOverviewProviderPort):
    """Computes 24-hour Energy operational integration KPIs for Layer-1 /api/v1/health/overview."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._clock = clock

    async def get_health_overview(
        self,
        *,
        instance_id: str,
        env: str,
    ) -> Result[JsonDict, DomainError]:
        res = await GetHealthOverviewUseCase(
            ops_store=self._ops_store,
            utility_id=instance_id,
            env=env,
            clock=self._clock,
        ).execute()
        if res.is_err:
            return Result.fail(res.unwrap_err())
        dto = res.unwrap()
        return Result.ok(
            {
                "utility_id": dto.utility_id,
                "env": dto.env,
                "interval_completeness_pct": dto.interval_completeness_pct,
                "raw_rows_24h": dto.raw_rows_24h,
                "valid_rows_24h": dto.valid_rows_24h,
                "quarantined_rows_24h": dto.quarantined_rows_24h,
                "duplicate_rows_24h": dto.duplicate_rows_24h,
                "active_extraction_jobs": dto.active_extraction_jobs,
                "open_meter_events": dto.open_meter_events,
                "escalated_meter_events": dto.escalated_meter_events,
                "failed_deliveries_24h": dto.failed_deliveries_24h,
                "computed_at_utc": dto.computed_at_utc.isoformat(),
            }
        )


__all__ = [
    "EnergyHealthOverviewProvider",
    "GetHealthOverviewUseCase",
    "HealthOverviewDto",
]
