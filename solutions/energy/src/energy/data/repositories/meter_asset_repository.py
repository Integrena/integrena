"""Explicit SQLAlchemy Data Mapper repository for pure SCD Type-2 MeterAsset persistence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.data.repositories._meter_asset_mappers import (
    build_current_meter_stmt,
    build_effective_at_meter_stmt,
    build_lock_current_meter_stmt,
    meter_asset_to_domain,
    meter_asset_to_record,
    validate_scd2_transition,
)
from energy.data.tables import (
    GridTopologyRecord,
    MeterAssetRecord,
    ServicePointRecord,
)
from energy.domain.models import (
    EntityRecordLifecycleState,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterAssetVeeSnapshot,
    MeterLifecycleStatus,
    MeterTopologySnapshot,
)
from seedwork import ConflictError, DomainError, Result, ValidationError, require_aware_utc

_SERIAL_CHUNK_SIZE = 5000


def _clean_serials(meter_serials: Sequence[str]) -> list[str]:
    return sorted({s.strip() for s in meter_serials if s and s.strip()})


class SqlAlchemyMeterAssetRepository(MeterAssetRepositoryPort):
    """PostgreSQL SCD Type-2 repository for per-app MeterAsset master data and projections."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        record = (
            await self._session.execute(build_current_meter_stmt(meter_serial))
        ).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        unique_serials = _clean_serials(meter_serials)
        found: dict[str, MeterAsset] = {}
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = (
                select(MeterAssetRecord)
                .where(
                    MeterAssetRecord.meter_serial.in_(chunk),
                    MeterAssetRecord.is_current.is_(True),
                )
                .order_by(
                    MeterAssetRecord.is_primary.desc(),
                    MeterAssetRecord.effective_from_utc.desc(),
                )
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                if row.meter_serial not in found:
                    found[row.meter_serial] = meter_asset_to_domain(row)
        return found

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        record = (
            await self._session.execute(build_effective_at_meter_stmt(meter_serial, at_utc))
        ).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> MeterAsset | None:
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.source_connection_id == connection_id.strip(),
                MeterAssetRecord.external_entity_id == external_entity_id.strip(),
                MeterAssetRecord.is_current.is_(True),
            )
            .order_by(MeterAssetRecord.effective_from_utc.desc())
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def list_by_group(self, group_id: str) -> Sequence[MeterAsset]:
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.group_id == group_id.strip(),
                MeterAssetRecord.is_current.is_(True),
            )
            .order_by(
                MeterAssetRecord.is_primary.desc(),
                MeterAssetRecord.source_connection_id.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [meter_asset_to_domain(row) for row in rows]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[MeterAsset]:
        clamped = max(1, min(limit, 1000))
        stmt = select(MeterAssetRecord).where(
            MeterAssetRecord.is_current.is_(True),
            MeterAssetRecord.is_primary.is_(True),
            MeterAssetRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        if after_id and after_id.strip():
            stmt = stmt.where(MeterAssetRecord.id > after_id.strip())
        stmt = stmt.order_by(MeterAssetRecord.id.asc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [meter_asset_to_domain(row) for row in rows]

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        if not asset.is_current or asset.effective_to_utc is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SCD2_INCOMING_STATE",
                    message=(
                        f"Incoming MeterAsset '{asset.meter_serial}' must be an active current "
                        "version (is_current=True, effective_to_utc=None)."
                    ),
                    remediation_hint="Create new MeterAsset versions via MeterAsset.create().",
                )
            )
        existing = (
            await self._session.execute(build_lock_current_meter_stmt(asset))
        ).scalar_one_or_none()
        if existing is not None:
            current = meter_asset_to_domain(existing)
            if current.has_same_business_state(asset):
                if asset.effective_from_utc < existing.effective_from_utc:
                    err = validate_scd2_transition(existing, asset)
                    if err is not None:
                        return Result.fail(err)
                try:
                    async with self._session.begin_nested(), intercept_db_errors():
                        if asset.group_id is not None:
                            existing.group_id = asset.group_id
                        if asset.external_entity_id is not None:
                            existing.external_entity_id = asset.external_entity_id
                        if asset.source_connection_id is not None:
                            existing.source_connection_id = asset.source_connection_id
                        if asset.source_event_id is not None:
                            existing.source_event_id = asset.source_event_id
                        existing.updated_at_utc = asset.updated_at_utc or datetime.now(UTC)
                        await self._session.flush()
                except ForeignKeyViolationError:
                    return Result.fail(
                        ValidationError(
                            code="INVALID_LINEAGE_REFERENCE",
                            message=(
                                f"MeterAsset '{asset.meter_serial}' references a non-existent "
                                "source_connection_id or source_event_id."
                            ),
                            remediation_hint="Verify parent connection and raw event records exist.",
                        )
                    )
                return Result.ok(meter_asset_to_domain(existing))
            err = validate_scd2_transition(existing, asset)
            if err is not None:
                return Result.fail(err)

        new_record = meter_asset_to_record(asset)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is not None:
                    existing.effective_to_utc = asset.effective_from_utc
                    existing.is_current = False
                    existing.updated_at_utc = datetime.now(UTC)
                    await self._session.flush()
                self._session.add(new_record)
                await self._session.flush()
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="CONCURRENT_METER_ASSET_CONFLICT",
                    message=f"Concurrent active MeterAsset conflict for serial '{asset.meter_serial}'.",
                    remediation_hint="Retry the meter sync so the newer SCD-2 version serializes cleanly.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                ValidationError(
                    code="INVALID_LINEAGE_REFERENCE",
                    message=(
                        f"MeterAsset '{asset.meter_serial}' references a non-existent "
                        "source_connection_id or source_event_id."
                    ),
                    remediation_hint="Verify parent connection and raw event records exist.",
                )
            )
        return Result.ok(meter_asset_to_domain(new_record))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.group_id == group_id.strip(),
                MeterAssetRecord.is_current.is_(True),
            )
            .with_for_update()
        )
        async with self._session.begin_nested(), intercept_db_errors():
            rows = list((await self._session.execute(stmt)).scalars().all())
            for row in rows:
                close_ts = max(utc_ts, row.effective_from_utc + timedelta(microseconds=1))
                row.effective_to_utc = close_ts
                row.is_current = False
                row.lifecycle_status = MeterLifecycleStatus.RETIRED.value
                row.record_lifecycle_state = EntityRecordLifecycleState.DELETED.value
                row.updated_at_utc = utc_ts
            if rows:
                await self._session.flush()
        return Result.ok(len(rows))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            update(MeterAssetRecord)
            .where(MeterAssetRecord.group_id == from_group_id.strip())
            .values(
                group_id=to_group_id.strip(),
                is_primary=False,
                updated_at_utc=utc_ts,
            )
            .returning(MeterAssetRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated_ids = (await self._session.scalars(stmt)).all()
        return Result.ok(len(updated_ids))

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        """Return ALL SCD-2 versions joined with business codes and GIS topology (one query/chunk)."""
        unique_serials = _clean_serials(meter_serials)
        snapshots: list[MeterAssetVeeSnapshot] = []
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = (
                select(
                    MeterAssetRecord,
                    ServicePointRecord.premise_code,
                    GridTopologyRecord.feeder_id,
                    GridTopologyRecord.transformer_id,
                )
                .outerjoin(
                    ServicePointRecord,
                    ServicePointRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .outerjoin(
                    GridTopologyRecord,
                    GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .where(MeterAssetRecord.meter_serial.in_(chunk))
                .order_by(MeterAssetRecord.meter_serial, MeterAssetRecord.effective_from_utc)
            )
            for meter, premise_code, feeder_id, transformer_id in (
                await self._session.execute(stmt)
            ).all():
                snapshots.append(
                    MeterAssetVeeSnapshot(
                        meter_serial=meter.meter_serial,
                        iana_timezone=meter.iana_timezone,
                        effective_from_utc=meter.effective_from_utc,
                        effective_to_utc=meter.effective_to_utc,
                        service_point_code=meter.service_point_code,
                        premise_code=premise_code,
                        feeder_id=feeder_id,
                        transformer_id=transformer_id,
                        multiplier=meter.multiplier,
                        register_digits=meter.register_digits,
                        is_solar_bidirectional=meter.is_solar_bidirectional,
                    )
                )
        return tuple(snapshots)

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        """Single-round-trip (per chunk) current topology lookup for outage telemetry enrichment."""
        unique_serials = _clean_serials(meter_serials)
        found: dict[str, MeterTopologySnapshot] = {}
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = (
                select(
                    MeterAssetRecord.meter_serial,
                    MeterAssetRecord.service_point_code,
                    GridTopologyRecord.feeder_id,
                    GridTopologyRecord.transformer_id,
                )
                .outerjoin(
                    GridTopologyRecord,
                    GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .where(
                    MeterAssetRecord.meter_serial.in_(chunk),
                    MeterAssetRecord.is_current.is_(True),
                )
                .order_by(
                    MeterAssetRecord.is_primary.desc(),
                    MeterAssetRecord.effective_from_utc.desc(),
                )
            )
            for serial, sp_code, feeder_id, transformer_id in (
                await self._session.execute(stmt)
            ).all():
                if serial not in found:
                    found[serial] = MeterTopologySnapshot(
                        meter_serial=serial,
                        service_point_code=sp_code,
                        feeder_id=feeder_id,
                        transformer_id=transformer_id,
                    )
        return found


__all__ = ["SqlAlchemyMeterAssetRepository", "meter_asset_to_domain", "meter_asset_to_record"]
