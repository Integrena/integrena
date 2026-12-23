"""GridTopology point-lookup and batch-enrichment read queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import or_, select

from energy.data.repositories.grid_topology_repository import grid_topology_to_domain
from energy.data.repositories.ops_read._common import SERIAL_CHUNK_SIZE, _OpsReadBase
from energy.data.tables import GridTopologyRecord
from energy.domain.models import GridTopology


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
            stmt = select(GridTopologyRecord).where(
                GridTopologyRecord.service_point_code.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.service_point_code] = grid_topology_to_domain(row)
        return found
