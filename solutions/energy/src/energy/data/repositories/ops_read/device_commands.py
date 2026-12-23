"""DeviceCommand point-lookup and DeviceCommandBatch read-only queries."""

from __future__ import annotations

from sqlalchemy import desc, func, select

from energy.data.repositories.device_command_repository import (
    device_command_batch_to_domain,
    device_command_to_domain,
)
from energy.data.repositories.ops_read._common import (
    _OpsReadBase,
    validate_pagination,
)
from energy.data.tables import DeviceCommandBatchRecord, DeviceCommandRecord
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandBatch,
)


class _OpsDeviceCommandsMixin(_OpsReadBase):
    """Read-only queries for DeviceCommand lookups and DeviceCommandBatch listing."""

    async def list_device_commands_by_batch(
        self, batch_id: str, *, limit: int = 50
    ) -> tuple[DeviceCommand, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
        clean = batch_id.strip()
        if not clean:
            return ()
        stmt = (
            select(DeviceCommandRecord)
            .where(DeviceCommandRecord.batch_id == clean)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_to_domain(r) for r in rows)

    async def get_device_command_by_id_or_external(self, identifier: str) -> DeviceCommand | None:
        clean = identifier.strip()
        if not clean:
            return None
        by_pk = await self._session.get(DeviceCommandRecord, clean)
        if by_pk is not None:
            return device_command_to_domain(by_pk)
        stmt = (
            select(DeviceCommandRecord)
            .where(DeviceCommandRecord.external_command_id == clean)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_to_domain(row)

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeviceCommandBatch, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        stmt = select(DeviceCommandBatchRecord)
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        stmt = (
            stmt.order_by(
                desc(DeviceCommandBatchRecord.created_at_utc),
                desc(DeviceCommandBatchRecord.id),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_batch_to_domain(r) for r in rows)

    async def count_device_command_batches(self, *, status: str | None = None) -> int:
        stmt = select(func.count(DeviceCommandBatchRecord.id))
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_device_command_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        clean = batch_id.strip()
        if not clean:
            return None
        row = await self._session.get(DeviceCommandBatchRecord, clean)
        return None if row is None else device_command_batch_to_domain(row)

    async def get_device_command_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        clean = temporal_workflow_id.strip()
        if not clean:
            return None
        stmt = (
            select(DeviceCommandBatchRecord)
            .where(DeviceCommandBatchRecord.temporal_workflow_id == clean)
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_batch_to_domain(row)
