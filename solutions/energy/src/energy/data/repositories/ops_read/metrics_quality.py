"""24-hour Energy operational health aggregate metrics query."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import func, or_, select

from energy.data.repositories.ops_read._common import _OpsReadBase, require_aware_utc
from energy.data.tables import (
    BatchManifestRecord,
    ExtractionJobRecord,
    MeterEventRecord,
)
from energy.domain.models import (
    EnergyHealthMetricsSnapshot,
    ExtractionJobStatus,
    MeterEventCategory,
    MeterEventStatus,
)


class _OpsMetricsQualityMixin(_OpsReadBase):
    """Aggregate 24-hour Energy operational health metrics."""

    async def get_24h_energy_health_metrics(
        self, *, since_utc: datetime
    ) -> EnergyHealthMetricsSnapshot:
        safe_since = require_aware_utc(since_utc, field_name="since_utc")
        if safe_since is None:
            raise ValueError("since_utc is required")

        batch_stmt = select(
            func.coalesce(func.sum(BatchManifestRecord.raw_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.quarantined_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.duplicate_row_count), 0),
        ).where(BatchManifestRecord.received_at_utc >= safe_since)
        raw_rows, valid_rows, quarantined_rows, duplicate_rows = (
            await self._session.execute(batch_stmt)
        ).one()

        active_jobs_stmt = select(func.count(ExtractionJobRecord.id)).where(
            ExtractionJobRecord.status == ExtractionJobStatus.RUNNING.value
        )
        active_jobs = int((await self._session.execute(active_jobs_stmt)).scalar_one())

        active_statuses = (
            MeterEventStatus.OPEN.value,
            MeterEventStatus.ESCALATING.value,
            MeterEventStatus.ESCALATED.value,
        )
        open_statuses = (MeterEventStatus.OPEN.value, MeterEventStatus.ESCALATING.value)
        events_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.status.in_(open_statuses)),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status == MeterEventStatus.ESCALATED.value
            ),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status.in_(open_statuses),
                MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            ),
        ).where(MeterEventRecord.status.in_(active_statuses))
        open_events_raw, escalated_events_raw, open_outages_raw = (
            await self._session.execute(events_stmt)
        ).one()

        outage_24h_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.detected_at_utc >= safe_since),
            func.count(MeterEventRecord.id).filter(MeterEventRecord.escalated_at_utc >= safe_since),
        ).where(
            MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            or_(
                MeterEventRecord.detected_at_utc >= safe_since,
                MeterEventRecord.escalated_at_utc >= safe_since,
            ),
        )
        outages_24h_raw, escalated_outages_24h_raw = (
            await self._session.execute(outage_24h_stmt)
        ).one()

        return EnergyHealthMetricsSnapshot(
            raw_rows_24h=int(raw_rows),
            valid_rows_24h=int(valid_rows),
            quarantined_rows_24h=int(quarantined_rows),
            duplicate_rows_24h=int(duplicate_rows),
            active_extraction_jobs=active_jobs,
            open_meter_events=int(open_events_raw),
            escalated_meter_events=int(escalated_events_raw),
            open_outage_events=int(open_outages_raw),
            escalated_outage_events_24h=int(escalated_outages_24h_raw),
            outage_events_24h=int(outages_24h_raw),
        )
