"""Session-per-operation DatabaseProvider wrapper for DeliveryLedgerRepositoryPort."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from delivery_ledger import adapters as _adapters
from delivery_ledger.domain import DeliveryClaimResult, DeliveryLedgerEntry, DeliveryStatus
from delivery_ledger.ports import (
    ColdBundleAttachmentLike,
    DeliveryLedgerQueryPort,
    DeliveryLedgerRepositoryPort,
)
from seedwork import DomainError, JsonDict, Result


class DatabaseProviderDeliveryLedgerRepository(
    DeliveryLedgerRepositoryPort, DeliveryLedgerQueryPort
):
    """Session-per-operation DeliveryLedgerRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).get_by_id(delivery_id),
        )

    async def get_by_ids(self, delivery_ids: Sequence[str]) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).get_by_ids(delivery_ids),
        )

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).list_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            ),
        )

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).count_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
            ),
        )

    async def find_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).find_matching_queries(
                queries, limit=limit
            ),
        )

    async def find_by_entity_type_and_payload_contains(
        self,
        *,
        entity_type: str,
        payload_patterns: Sequence[JsonDict],
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(
                s
            ).find_by_entity_type_and_payload_contains(
                entity_type=entity_type,
                payload_patterns=payload_patterns,
                limit=limit,
            ),
        )

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).get_by_idempotency_key(
                idempotency_key
            ),
        )

    async def list_by_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        return await run_db_read(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).list_by_entity(
                entity_type=entity_type,
                entity_id=entity_id,
                limit=limit,
            ),
        )

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).claim_in_flight(
                entry, now_utc=now_utc
            ),
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).update_final(entry)
        )

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).record_delivered_batch(
                entries
            ),
        )

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachmentLike]
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: _adapters.SqlAlchemyDeliveryLedgerRepository(s).attach_cold_bundle_refs_batch(
                attachments
            ),
        )


__all__ = ["DatabaseProviderDeliveryLedgerRepository"]
