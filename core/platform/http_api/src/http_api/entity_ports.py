"""Industry-agnostic Layer-1 entity catalog, lineage search, and health overview extension ports."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

from http_api.ports import AuthenticatedOperator, PiiVisibilityMode
from runtime.read_model_contracts import (
    HealthOverviewProviderPort as HealthOverviewProviderPort,
)
from runtime.read_model_contracts import (
    LineageSearchProviderPort as LineageSearchProviderPort,
)
from seedwork import DomainError, JsonDict, Result

_EMPTY_FILTERS: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True)
class EntityColumnDescriptorDto:
    """Generic schema descriptor for one column in a canonical entity table."""

    key: str
    label: str
    data_type: str
    primary: bool = False
    pii: bool = False
    filterable: bool = True
    sortable: bool = True
    hidden_by_default: bool = False


@dataclass(frozen=True)
class EntityDescriptorDto:
    """Generic schema descriptor for one registered canonical entity."""

    entity_key: str
    label: str
    canonical_entity_type: str
    primary_key: str
    storage_tier: str
    pii_protected: bool
    columns: tuple[EntityColumnDescriptorDto, ...]


@dataclass(frozen=True)
class EntityCatalogEntrySummaryDto:
    """Entity catalog descriptor combined with live total row count."""

    spec: EntityDescriptorDto
    total_count: int


@dataclass(frozen=True)
class EntityRecordsFilterDto:
    """Generic query parameters for paginated canonical entity record inspection."""

    entity_key: str
    query: str | None = None
    connection_id: str | None = None
    status: str | None = None
    extra_filters: Mapping[str, str] = field(default_factory=lambda: _EMPTY_FILTERS)
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class ConnectionEntityRecordsFilterDto:
    """Generic query parameters for connection-scoped canonical entity record inspection."""

    connection_id: str
    entity_id: str
    query: str | None = None
    status: str | None = None
    extra_filters: Mapping[str, str] = field(default_factory=lambda: _EMPTY_FILTERS)
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class EntityRecordsPageResultDto:
    """Paginated generic canonical entity record response."""

    spec: EntityDescriptorDto
    total_count: int
    limit: int
    offset: int
    pii_masked: bool
    rows: tuple[JsonDict, ...]


@dataclass(frozen=True)
class EntityRecordDetailResultDto:
    """Single canonical entity record detail response with vertical lineage projection."""

    entity_key: str
    record_id: str
    pii_masked: bool
    columns: tuple[EntityColumnDescriptorDto, ...]
    data: JsonDict
    lineage: JsonDict


@dataclass(frozen=True)
class OrphanCheckItemDto:
    """One cross-entity referential integrity orphan check result."""

    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    orphan_count: int
    sample_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class OrphanQualityReportResultDto:
    """Aggregated referential integrity orphan quality report."""

    total_orphan_count: int
    checks: tuple[OrphanCheckItemDto, ...]


class EntityCatalogProviderPort(Protocol):
    """Vertical IoC seam serving canonical entity catalog, records, detail, and orphan checks."""

    def resolve_entity_descriptor(self, entity_key: str) -> EntityDescriptorDto | None: ...

    async def resolve_connection_entity_descriptor(
        self,
        *,
        connection_id: str,
        entity_id: str,
    ) -> Result[EntityDescriptorDto, DomainError]: ...

    async def list_entities(
        self,
    ) -> Result[tuple[EntityCatalogEntrySummaryDto, ...], DomainError]: ...

    async def list_entity_records(
        self,
        query: EntityRecordsFilterDto,
        *,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordsPageResultDto, DomainError]: ...

    async def list_connection_entity_records(
        self,
        query: ConnectionEntityRecordsFilterDto,
        *,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordsPageResultDto, DomainError]: ...

    async def get_entity_record_detail(
        self,
        *,
        entity_key: str,
        record_id: str,
        visibility_mode: PiiVisibilityMode,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordDetailResultDto, DomainError]: ...

    async def get_connection_entity_record_detail(
        self,
        *,
        connection_id: str,
        entity_id: str,
        record_id: str,
        visibility_mode: PiiVisibilityMode,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordDetailResultDto, DomainError]: ...

    async def get_orphan_quality_report(
        self,
    ) -> Result[OrphanQualityReportResultDto, DomainError]: ...


__all__ = [
    "ConnectionEntityRecordsFilterDto",
    "EntityCatalogEntrySummaryDto",
    "EntityCatalogProviderPort",
    "EntityColumnDescriptorDto",
    "EntityDescriptorDto",
    "EntityRecordDetailResultDto",
    "EntityRecordsFilterDto",
    "EntityRecordsPageResultDto",
    "HealthOverviewProviderPort",
    "LineageSearchProviderPort",
    "OrphanCheckItemDto",
    "OrphanQualityReportResultDto",
]
