"""DatabaseProvider repository adapters for MeterAsset, MeterHesBinding, and GridTopology."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.grid_topology_repository import SqlAlchemyGridTopologyRepository
from energy.data.repositories.meter_asset_repository import SqlAlchemyMeterAssetRepository
from energy.data.repositories.meter_hes_binding_repository import (
    SqlAlchemyMeterHesBindingRepository,
)
from energy.domain.models import (
    GridTopology,
    GridTopologyRepositoryPort,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterAssetVeeSnapshot,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    MeterTopologySnapshot,
)
from seedwork import DomainError, Result


class DatabaseProviderMeterAssetRepository(MeterAssetRepositoryPort):
    """Session-per-operation MeterAssetRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], MeterAssetRepositoryPort] = (
            SqlAlchemyMeterAssetRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_current_by_serial(meter_serial)
        )

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_current_by_serials(meter_serials)
        )

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_effective_at(meter_serial, at_utc)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> MeterAsset | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[MeterAsset]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[MeterAsset]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert_scd2(asset))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).tombstone_by_group(
                group_id=group_id, updated_at_utc=updated_at_utc
            ),
        )

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).reassign_group(
                from_group_id=from_group_id,
                to_group_id=to_group_id,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_vee_snapshots_by_serials(meter_serials)
        )

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_current_topology_by_serials(meter_serials)
        )


class DatabaseProviderMeterHesBindingRepository(MeterHesBindingRepositoryPort):
    """Session-per-operation MeterHesBindingRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], MeterHesBindingRepositoryPort] = (
            SqlAlchemyMeterHesBindingRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_serial(meter_serial))

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_serials(meter_serials))

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).list_by_hes(
                hes_vendor, hes_endpoint_key, limit=limit, after_id=after_id
            ),
        )

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(binding))


class DatabaseProviderGridTopologyRepository(GridTopologyRepositoryPort):
    """Session-per-operation GridTopologyRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], GridTopologyRepositoryPort] = (
            SqlAlchemyGridTopologyRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_service_point_code(service_point_code)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> GridTopology | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[GridTopology]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[GridTopology]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(topology))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).tombstone_by_group(
                group_id=group_id, updated_at_utc=updated_at_utc
            ),
        )

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).reassign_group(
                from_group_id=from_group_id,
                to_group_id=to_group_id,
                updated_at_utc=updated_at_utc,
            ),
        )


__all__ = [
    "DatabaseProviderGridTopologyRepository",
    "DatabaseProviderMeterAssetRepository",
    "DatabaseProviderMeterHesBindingRepository",
]
