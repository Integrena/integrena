"""Shared MeterAsset snapshot filtering and UTC timestamp helpers for VEE pipelines."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.compute as pc

from energy.entities.models import MeterAssetVeeSnapshot
from energy.logic.vee.ports.sinks import MeterAssetSnapshotPort
from energy.logic.vee.schemas.arrow_schemas import empty_table, meter_assets_to_arrow_table
from seedwork import DomainError, Result


def default_utc_clock() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def extract_unique_meter_serials(table: pa.Table) -> frozenset[str]:
    """Return the deduplicated set of non-empty meter_serial strings in an Arrow table."""
    if table.num_rows == 0 or "meter_serial" not in table.column_names:
        return frozenset()
    unique_arr = pc.unique(table["meter_serial"].drop_null())
    return frozenset(
        str(val).strip() for val in unique_arr.to_pylist() if val is not None and str(val).strip()
    )


def filter_assets_table(
    table: pa.Table,
    meter_serials: frozenset[str] | None,
) -> pa.Table:
    """Filter an SCD-2 meter asset Arrow table down to the requested meter serials."""
    if meter_serials is None or table.num_rows == 0:
        return table
    if not meter_serials:
        return empty_table(table.schema)
    serial_arr = pa.array(sorted(meter_serials), type=pa.string())
    mask = pc.is_in(table["meter_serial"], value_set=serial_arr)
    return table.filter(mask)


async def resolve_assets_table(
    source: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table,
    *,
    meter_serials: frozenset[str] | None,
) -> Result[pa.Table, DomainError]:
    """Materialize and scope a MeterAsset snapshot source into an Arrow table."""
    if isinstance(source, pa.Table):
        return Result.ok(await asyncio.to_thread(filter_assets_table, source, meter_serials))
    if isinstance(source, Sequence):
        full_table = await asyncio.to_thread(meter_assets_to_arrow_table, source)
        return Result.ok(await asyncio.to_thread(filter_assets_table, full_table, meter_serials))
    return await source.load_assets_table(meter_serials=meter_serials)


class InMemoryMeterAssetSnapshot:
    """Compact in-memory MeterAssetSnapshotPort backed by a pre-built SCD-2 Arrow Table."""

    def __init__(self, assets: Sequence[MeterAssetVeeSnapshot] | pa.Table) -> None:
        self._table = (
            assets if isinstance(assets, pa.Table) else meter_assets_to_arrow_table(assets)
        )

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]:
        if meter_serials is None:
            return Result.ok(self._table)
        filtered = await asyncio.to_thread(filter_assets_table, self._table, meter_serials)
        return Result.ok(filtered)
