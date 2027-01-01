"""Pure domain repository Protocols for Energy CIM master-data & topology entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol

from energy.domain.models.consumer import Consumer
from energy.domain.models.grid_topology import GridTopology
from energy.domain.models.meter_asset import (
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterTopologySnapshot,
)
from energy.domain.models.meter_hes_binding import MeterHesBinding
from energy.domain.models.premise import Premise
from energy.domain.models.service_point import ServicePoint
from seedwork import DomainError, Result


class MeterAssetRepositoryPort(Protocol):
    """Port for pure SCD Type-2 MeterAsset persistence and AMI/Outage read projections."""

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None: ...

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]: ...

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> MeterAsset | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[MeterAsset]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[MeterAsset]: ...

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]: ...

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]: ...


class ConsumerRepositoryPort(Protocol):
    """Port for per-app standardized Consumer persistence and cross-app group lookup."""

    async def get_by_id(self, consumer_id: str) -> Consumer | None: ...

    async def get_by_account_number(self, account_number: str) -> Consumer | None: ...

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Consumer | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[Consumer]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Consumer]: ...

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...


class PremiseRepositoryPort(Protocol):
    """Port for per-app canonical Premise persistence keyed by ``premise_code`` / ``group_id``."""

    async def get_by_id(self, premise_id: str) -> Premise | None: ...

    async def get_by_code(self, premise_code: str) -> Premise | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Premise | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[Premise]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Premise]: ...

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...


class ServicePointRepositoryPort(Protocol):
    """Port for per-app canonical ServicePoint persistence keyed by ``service_point_code``."""

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None: ...

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None: ...

    async def get_by_codes(
        self, service_point_codes: Sequence[str]
    ) -> Mapping[str, ServicePoint]: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServicePoint | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[ServicePoint]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServicePoint]: ...

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...


class MeterHesBindingRepositoryPort(Protocol):
    """Port for operational Meter-to-HES routing bindings (AMI extraction, replay, commands)."""

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None: ...

    async def get_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]: ...

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]: ...

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]: ...


class GridTopologyRepositoryPort(Protocol):
    """Port for per-app canonical GIS electrical network topology (Substation -> Feeder -> Tx)."""

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> GridTopology | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[GridTopology]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[GridTopology]: ...

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...
