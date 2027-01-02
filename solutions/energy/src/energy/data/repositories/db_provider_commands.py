"""DatabaseProvider repository adapters for DisconnectPolicy and DeviceCommand entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.device_command_repository import (
    SqlAlchemyDeviceCommandRepository,
)
from energy.data.repositories.disconnect_policy_repository import (
    SqlAlchemyDisconnectPolicyRepository,
)
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
)
from seedwork import DomainError, OpsPage, Result


class DatabaseProviderDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """Session-per-operation DisconnectPolicyRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).get_policy(policy_key)
        )

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).save_policy(policy)
        )


class DatabaseProviderDeviceCommandRepository(DeviceCommandRepositoryPort):
    """Session-per-operation DeviceCommandRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_id(batch_id)
        )

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batches_by_ids(batch_ids)
        )

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_external_id(
                source_system=source_system, external_batch_id=external_batch_id
            ),
        )

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_workflow_id(
                temporal_workflow_id
            ),
        )

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_batch(batch)
        )

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).create_batch_with_commands(
                batch, commands
            ),
        )

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_commands(commands)
        )

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_id(command_id)
        )

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_commands_by_ids(command_ids),
        )

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_hes_command_id(
                hes_vendor=hes_vendor, hes_command_id=hes_command_id
            ),
        )

    async def get_commands_and_batches_by_lookup_keys(
        self,
        *,
        command_ids: Sequence[str] = (),
        hes_keys: Sequence[tuple[str, str]] = (),
    ) -> tuple[
        dict[str, DeviceCommand],
        dict[tuple[str, str], DeviceCommand],
        dict[str, DeviceCommandBatch],
    ]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_commands_and_batches_by_lookup_keys(
                command_ids=command_ids, hes_keys=hes_keys
            ),
        )

    async def try_finalize_batch_if_all_terminal(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        cancelled: bool = False,
    ) -> Result[DeviceCommandBatch | None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).try_finalize_batch_if_all_terminal(
                batch_id=batch_id, now_utc=now_utc, cancelled=cancelled
            ),
        )

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch(
                batch_id, limit=limit, offset=offset
            ),
        )

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch_and_status(
                batch_id, statuses, limit=limit, offset=offset
            ),
        )

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_pending_commands_for_hes(
                batch_id,
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                limit=limit,
            ),
        )

    async def list_commands_by_batch_and_accounts(
        self,
        batch_id: str,
        account_numbers: Sequence[str],
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch_and_accounts(
                batch_id, account_numbers
            ),
        )

    async def count_commands_by_status(self, batch_id: str) -> Mapping[DeviceCommandStatus, int]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).count_commands_by_status(batch_id),
        )

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_active_commands_by_account(
                account_number
            ),
        )

    async def list_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        async with self._db.read_only_snapshot_session() as session:
            return await SqlAlchemyDeviceCommandRepository(session).list_command_batches(
                status=status,
                limit=limit,
                offset=offset,
            )


__all__ = [
    "DatabaseProviderDeviceCommandRepository",
    "DatabaseProviderDisconnectPolicyRepository",
]
