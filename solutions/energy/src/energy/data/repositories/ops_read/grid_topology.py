"""GridTopology point-lookup and batch-enrichment read queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import case, or_, select

from energy.data.repositories.grid_topology_repository import grid_topology_to_domain
from energy.data.repositories.ops_read._common import SERIAL_CHUNK_SIZE, _OpsReadBase
from energy.data.tables import GridTopologyRecord
from energy.domain.models import EntityRecordLifecycleState, GridTopology


class _OpsGridTopologyMixin(_OpsReadBase):
    """Read-only lookup queries for GridTopology records."""

    async def get_grid_topology_by_id_or_sp_code(self, identifier: str) -> GridTopology | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(GridTopologyRecord)
            .where(
                or_(
                    GridTopologyRecord.id == clean,
                    GridTopologyRecord.service_point_code == clean,
                )
            )
            .order_by(
                case((GridTopologyRecord.id == clean, 1), else_=0).desc(),
                case(
                    (
                        GridTopologyRecord.record_lifecycle_state
                        == EntityRecordLifecycleState.ACTIVE.value,
                        1,
                    ),
                    else_=0,
                ).desc(),
                GridTopologyRecord.is_primary.desc(),
                GridTopologyRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else grid_topology_to_domain(row)

    async def get_grid_topology_by_sp_codes(
        self, sp_codes: Sequence[str]
    ) -> Mapping[str, GridTopology]:
        clean = sorted({s.strip() for s in sp_codes if s.strip()})
        found: dict[str, GridTopology] = {}
        for idx in range(0, len(clean), SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = (
                select(GridTopologyRecord)
                .where(
                    GridTopologyRecord.service_point_code.in_(chunk),
                    GridTopologyRecord.record_lifecycle_state
                    == EntityRecordLifecycleState.ACTIVE.value,
                )
                .order_by(
                    GridTopologyRecord.is_primary.desc(),
                    GridTopologyRecord.updated_at_utc.desc(),
                )
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                if row.service_point_code not in found:
                    found[row.service_point_code] = grid_topology_to_domain(row)
        return found
