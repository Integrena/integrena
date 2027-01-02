"""Explicit SQLAlchemy Data Mapper repository for per-app canonical GIS GridTopology entities."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._master_upsert import (
    get_by_connection_external_row,
    list_group_rows,
    list_primary_active_page,
    reassign_group_rows,
    tombstone_group_rows,
    upsert_by_business_key,
)
from energy.data.tables import GridTopologyRecord
from energy.domain.models import (
    EntityRecordLifecycleState,
    GridTopology,
    GridTopologyRepositoryPort,
    PhaseConfiguration,
)
from seedwork import DomainError, Result


def grid_topology_to_domain(record: GridTopologyRecord) -> GridTopology:
    """Explicit dot-notation mapper from ORM GridTopologyRecord to pure GridTopology."""
    return GridTopology(
        id=record.id,
        service_point_code=record.service_point_code,
        substation_id=record.substation_id,
        feeder_id=record.feeder_id,
        transformer_id=record.transformer_id,
        phase_configuration=(
            PhaseConfiguration(record.phase_configuration) if record.phase_configuration else None
        ),
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_topology(record: GridTopologyRecord, topology: GridTopology) -> None:
    record.service_point_code = topology.service_point_code
    record.substation_id = topology.substation_id
    record.feeder_id = topology.feeder_id
    record.transformer_id = topology.transformer_id
    record.phase_configuration = (
        topology.phase_configuration.value if topology.phase_configuration else None
    )
    record.is_primary = topology.is_primary
    record.record_lifecycle_state = topology.record_lifecycle_state.value
    if topology.group_id is not None:
        record.group_id = topology.group_id
    if topology.external_entity_id is not None:
        record.external_entity_id = topology.external_entity_id
    if topology.source_connection_id is not None:
        record.source_connection_id = topology.source_connection_id
    if topology.source_event_id is not None:
        record.source_event_id = topology.source_event_id
    if topology.updated_at_utc is not None:
        record.updated_at_utc = topology.updated_at_utc


class SqlAlchemyGridTopologyRepository(GridTopologyRepositoryPort):
    """Session-bound SQLAlchemy repository for per-app canonical GIS GridTopology records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        stmt = (
            select(GridTopologyRecord)
            .where(
                GridTopologyRecord.service_point_code == service_point_code.strip(),
                GridTopologyRecord.record_lifecycle_state
                == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(
                GridTopologyRecord.is_primary.desc(), GridTopologyRecord.updated_at_utc.desc()
            )
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else grid_topology_to_domain(record)

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> GridTopology | None:
        return await get_by_connection_external_row(
            self._session,
            GridTopologyRecord,
            connection_id=connection_id,
            external_entity_id=external_entity_id,
            to_domain=grid_topology_to_domain,
        )

    async def list_by_group(self, group_id: str) -> Sequence[GridTopology]:
        return await list_group_rows(
            self._session,
            GridTopologyRecord,
            group_id=group_id,
            to_domain=grid_topology_to_domain,
        )

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[GridTopology]:
        return await list_primary_active_page(
            self._session,
            GridTopologyRecord,
            after_id=after_id,
            limit=limit,
            to_domain=grid_topology_to_domain,
        )

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        if topology.source_connection_id and topology.external_entity_id:
            lock_stmt = (
                select(GridTopologyRecord)
                .where(
                    GridTopologyRecord.source_connection_id == topology.source_connection_id,
                    GridTopologyRecord.external_entity_id == topology.external_entity_id,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = f"{topology.source_connection_id}:{topology.external_entity_id}"
        else:
            lock_stmt = (
                select(GridTopologyRecord)
                .where(
                    GridTopologyRecord.service_point_code == topology.service_point_code,
                    GridTopologyRecord.is_primary.is_(True),
                    GridTopologyRecord.record_lifecycle_state
                    == EntityRecordLifecycleState.ACTIVE.value,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = topology.service_point_code
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="GridTopology",
            business_key=key_label,
            new_record=lambda: GridTopologyRecord(
                id=topology.id, service_point_code=topology.service_point_code
            ),
            apply_fields=lambda rec: _apply_topology(rec, topology),
            to_domain=grid_topology_to_domain,
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await tombstone_group_rows(
            self._session, GridTopologyRecord, group_id=group_id, updated_at_utc=updated_at_utc
        )

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await reassign_group_rows(
            self._session,
            GridTopologyRecord,
            from_group_id=from_group_id,
            to_group_id=to_group_id,
            updated_at_utc=updated_at_utc,
        )
