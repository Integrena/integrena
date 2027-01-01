"""DatabaseProvider repository adapters for ServiceOrder, WorkOrder, and BatchManifest."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.batch_manifest_repository import (
    SqlAlchemyBatchManifestRepository,
)
from energy.data.repositories.service_order_repository import SqlAlchemyServiceOrderRepository
from energy.data.repositories.work_order_repository import SqlAlchemyWorkOrderRepository
from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    WorkOrder,
    WorkOrderRepositoryPort,
)
from seedwork import DomainError, OpsPage, Result


class DatabaseProviderServiceOrderRepository(ServiceOrderRepositoryPort):
    """Session-per-operation ServiceOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], ServiceOrderRepositoryPort] = (
            SqlAlchemyServiceOrderRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(order_id))

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_external_id(external_order_id)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServiceOrder | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[ServiceOrder]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServiceOrder]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(order))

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


class DatabaseProviderWorkOrderRepository(WorkOrderRepositoryPort):
    """Session-per-operation WorkOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], WorkOrderRepositoryPort] = (
            SqlAlchemyWorkOrderRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(work_order_id))

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_external_id(external_work_order_id)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> WorkOrder | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[WorkOrder]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[WorkOrder]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(order))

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


class DatabaseProviderBatchManifestRepository(BatchManifestRepositoryPort):
    """Session-per-operation BatchManifestRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], BatchManifestRepositoryPort] = (
            SqlAlchemyBatchManifestRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(batch_id))

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_bronze_sha256(bronze_sha256)
        )

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        async with self._db.read_only_snapshot_session() as session:
            return await self._repo(session).list_batches(
                status=status,
                hes_vendor=hes_vendor,
                correlation_id=correlation_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        async with self._db.read_only_snapshot_session() as session:
            return await self._repo(session).list_silver_batches(
                hes_vendor=hes_vendor,
                batch_id=batch_id,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).save(manifest))


__all__ = [
    "DatabaseProviderBatchManifestRepository",
    "DatabaseProviderServiceOrderRepository",
    "DatabaseProviderWorkOrderRepository",
]
