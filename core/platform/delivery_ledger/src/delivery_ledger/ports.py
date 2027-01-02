"""Repository and executor Protocols for the Two-Phase Outbound Delivery Ledger."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import Protocol

from delivery_ledger.domain import (
    DeliveryClaimResult,
    DeliveryExecutionRequest,
    DeliveryLedgerEntry,
    DeliveryReceipt,
    DeliveryStatus,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from seedwork import DomainError, JsonDict, Result


class ColdRefCodecProtocol(Protocol):
    @property
    def value(self) -> str: ...


class ColdBundleRefLike(Protocol):
    @property
    def bundle_uri(self) -> str: ...
    @property
    def byte_offset(self) -> int: ...
    @property
    def byte_length(self) -> int: ...
    @property
    def codec(self) -> ColdRefCodecProtocol: ...
    @property
    def frame_sha256(self) -> str: ...


class ColdBundleAttachmentLike(Protocol):
    @property
    def payload_hot_ref(self) -> str: ...
    @property
    def cold_ref(self) -> ColdBundleRefLike: ...


class DeliveryLedgerRepositoryPort(Protocol):
    """Port for Two-Phase idempotent Outbound Delivery Ledger persistence."""

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None: ...

    async def list_by_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]: ...

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]: ...

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]: ...

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]: ...

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachmentLike]
    ) -> Result[int, DomainError]: ...


class DeliveryLedgerQueryPort(Protocol):
    """CQRS read-side query port for outbound delivery ledger search and pagination."""

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def get_by_ids(self, delivery_ids: Sequence[str]) -> tuple[DeliveryLedgerEntry, ...]: ...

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
    ) -> tuple[DeliveryLedgerEntry, ...]: ...

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int: ...

    async def find_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]: ...

    async def find_by_entity_type_and_payload_contains(
        self,
        *,
        entity_type: str,
        payload_patterns: Sequence[JsonDict],
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]: ...


class DeliveryExecutorPort(Protocol):
    """Hexagonal Two-Phase Delivery Ledger executor port injected into connectors."""

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]: ...
