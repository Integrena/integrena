"""Repository Protocols for immutable operator audit logs and inbound raw event audit."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable

from audit.domain import OperatorAuditEntry, RawEventAudit, RawEventStatus
from audit.stream_archive.ports import ColdBundleAttachment
from seedwork import DomainError, Result


@runtime_checkable
class OperatorAuditActorPort(Protocol):
    """Minimal verified operator identity contract required for immutable NERC CIP auditing."""

    @property
    def subject(self) -> str: ...

    def audit_context_metadata(self) -> dict[str, str]: ...


@runtime_checkable
class OperatorAuditLogAppenderPort(Protocol):
    """Minimal fail-closed audit log store port for appending immutable operator audit entries."""

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...


class AuditLogRepositoryPort(Protocol):
    """Append-only immutable operator audit trail repository port."""

    async def append(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...

    async def list_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OperatorAuditEntry, ...]: ...

    async def count_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int: ...


class RawEventAuditRepositoryPort(Protocol):
    """Port for inbound transactional raw request/response audit persistence."""

    async def get_by_id(self, event_id: str) -> RawEventAudit | None: ...

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None: ...

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]: ...

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]: ...

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]: ...


@dataclass(frozen=True, slots=True)
class RawEventSourceScope:
    """Scoped filter pairing a webhook source_system slug with an optional exact event_type."""

    source_system: str
    event_type: str | None = None


class RawEventAuditQueryPort(Protocol):
    """CQRS read-side query port for inbound raw event audit correlation lookups."""

    async def get_by_id(self, event_id: str) -> RawEventAudit | None: ...

    async def list_by_ids(self, event_ids: Sequence[str]) -> tuple[RawEventAudit, ...]: ...

    async def get_by_trace_id(self, trace_id: str) -> RawEventAudit | None: ...

    async def get_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None: ...

    async def list_by_source_scopes(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
        trace_id_query: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[RawEventAudit, ...], int]: ...

    async def count_by_source_scopes(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
    ) -> int: ...

    async def list_for_replay_filter(
        self,
        *,
        source_system: str | None = None,
        event_type: str | None = None,
        statuses: Sequence[RawEventStatus] = (
            RawEventStatus.QUARANTINED,
            RawEventStatus.FAILED,
        ),
        quarantine_reason_code: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 500,
    ) -> tuple[tuple[RawEventAudit, ...], int]: ...
