"""Declarative PipelineGraphSpec catalog adapter enriched via Root-1 PlatformPipelineMetricsService."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

from connections import PipelineGraphSpec
from http_api import (
    PipelineCatalogPort,
    PipelineMetricsServicePort,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
)


class DeclarativePipelineCatalogAdapter(PipelineCatalogPort):
    """Serves declarative PipelineGraphSpec definitions enriched with Root-1 stage metrics."""

    def __init__(
        self,
        *,
        specs: Sequence[PipelineGraphSpec] = (),
        metrics_service: PipelineMetricsServicePort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._specs = tuple(specs)
        self._metrics_service = metrics_service
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        if not self._specs:
            return ()
        stage_map: Mapping[str, tuple[PipelineStageStatusDto, ...]] = {}
        if self._metrics_service is not None:
            since_utc = self._clock() - timedelta(hours=24)
            stage_map = await self._metrics_service.compute_stage_metrics(
                self._specs,
                since_utc=since_utc,
            )
        return tuple(
            PipelineWithLiveMetricsDto(
                spec=spec,
                stage_metrics=tuple(stage_map.get(spec.pipeline_id, ())),
            )
            for spec in self._specs
        )
