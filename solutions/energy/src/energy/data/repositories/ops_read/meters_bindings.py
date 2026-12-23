"""MeterAsset and MeterHesBinding point-lookup and lineage read queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import desc, or_, select

from energy.data.repositories.meter_asset_repository import meter_asset_to_domain
from energy.data.repositories.meter_hes_binding_repository import meter_hes_binding_to_domain
from energy.data.repositories.ops_read._common import (
    SERIAL_CHUNK_SIZE,
    _OpsReadBase,
    validate_pagination,
)
from energy.data.tables import MeterAssetRecord, MeterHesBindingRecord
from energy.domain.models import (
    MeterAsset,
    MeterHesBinding,
)


class _OpsMetersBindingsMixin(_OpsReadBase):
    """Read-only lookup queries for MeterAsset and MeterHesBinding records."""

    async def find_meter_assets_by_service_point(
        self, service_point_code: str, *, limit: int = 10
    ) -> tuple[MeterAsset, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
        clean = service_point_code.strip()
        if not clean:
            return ()
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.service_point_code == clean,
                MeterAssetRecord.is_current.is_(True),
            )
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_asset_to_domain(r) for r in rows)

    async def get_meter_asset_by_id_or_serial(self, identifier: str) -> MeterAsset | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(MeterAssetRecord)
            .where(
                or_(
                    MeterAssetRecord.id == clean,
                    MeterAssetRecord.meter_serial == clean,
                )
            )
            .order_by(desc(MeterAssetRecord.is_current), desc(MeterAssetRecord.effective_from_utc))
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_asset_to_domain(row)

    async def get_meter_hes_binding_by_id_or_serial(
        self, identifier: str
    ) -> MeterHesBinding | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(MeterHesBindingRecord)
            .where(
                or_(
                    MeterHesBindingRecord.id == clean,
                    MeterHesBindingRecord.meter_serial == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_hes_binding_to_domain(row)

    async def get_hes_bindings_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]:
        clean = sorted({s.strip() for s in meter_serials if s.strip()})
        found: dict[str, MeterHesBinding] = {}
        for idx in range(0, len(clean), SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = select(MeterHesBindingRecord).where(
                MeterHesBindingRecord.meter_serial.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_hes_binding_to_domain(row)
        return found
