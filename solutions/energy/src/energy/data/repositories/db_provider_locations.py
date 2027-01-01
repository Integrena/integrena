"""DatabaseProvider repository adapters for Consumer, Premise, and ServicePoint entities."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.consumer_repository import SqlAlchemyConsumerRepository
from energy.data.repositories.premise_repository import SqlAlchemyPremiseRepository
from energy.data.repositories.service_point_repository import SqlAlchemyServicePointRepository
from energy.domain.models import (
    Consumer,
    ConsumerRepositoryPort,
    Premise,
    PremiseRepositoryPort,
    ServicePoint,
    ServicePointRepositoryPort,
)
from seedwork import DomainError, Result


class DatabaseProviderConsumerRepository(ConsumerRepositoryPort):
    """Session-per-operation ConsumerRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], ConsumerRepositoryPort] = (
            SqlAlchemyConsumerRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(consumer_id))

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_account_number(account_number)
        )

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_account_numbers(account_numbers)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Consumer | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[Consumer]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Consumer]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(consumer))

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


class DatabaseProviderPremiseRepository(PremiseRepositoryPort):
    """Session-per-operation PremiseRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], PremiseRepositoryPort] = SqlAlchemyPremiseRepository,
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(premise_id))

    async def get_by_code(self, premise_code: str) -> Premise | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_code(premise_code))

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Premise | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[Premise]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Premise]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(premise))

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


class DatabaseProviderServicePointRepository(ServicePointRepositoryPort):
    """Session-per-operation ServicePointRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], ServicePointRepositoryPort] = (
            SqlAlchemyServicePointRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_id(service_point_id))

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_by_code(service_point_code))

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_codes(service_point_codes)
        )

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServicePoint | None:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_entity_id
            ),
        )

    async def list_by_group(self, group_id: str) -> Sequence[ServicePoint]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_by_group(group_id))

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServicePoint]:
        return await run_db_read(
            self._db, lambda s: self._repo(s).list_primary_page(after_id=after_id, limit=limit)
        )

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).upsert(service_point))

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
    "DatabaseProviderConsumerRepository",
    "DatabaseProviderPremiseRepository",
    "DatabaseProviderServicePointRepository",
]
