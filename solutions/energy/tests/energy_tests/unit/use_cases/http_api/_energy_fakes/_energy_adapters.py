"""Typed in-memory Energy repository and ingress dispatcher fakes."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from energy.domain.models import (
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
)
from http_api import IngressTemporalDispatcherPort, OpsPage
from seedwork import DomainError, JsonDict, Result


class InMemoryDisconnectPolicyRepo(DisconnectPolicyRepositoryPort):
    """Typed in-memory DisconnectPolicyRepositoryPort fake."""

    def __init__(self) -> None:
        self.policies: dict[str, DisconnectPolicy] = {}

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return self.policies.get(policy_key.strip().lower())

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        self.policies[policy.policy_key] = policy
        return Result.ok(policy)


class InMemoryDeviceCommandRepo(DeviceCommandRepositoryPort):
    """Typed in-memory DeviceCommandRepositoryPort fake."""

    def __init__(self) -> None:
        self.batches: dict[str, DeviceCommandBatch] = {}
        self.commands: dict[str, DeviceCommand] = {}

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return self.batches.get(batch_id)

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return tuple(self.batches[b] for b in batch_ids if b in self.batches)

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        _ = (source_system, external_batch_id)
        return None

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        _ = temporal_workflow_id
        return None

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        self.batches[batch.id] = batch
        return Result.ok(batch)

    async def create_batch_with_commands(
        self, batch: DeviceCommandBatch, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        self.batches[batch.id] = batch
        for c in commands:
            self.commands[c.id] = c
        return Result.ok((batch, tuple(commands)))

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for c in commands:
            self.commands[c.id] = c
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        _ = (hes_vendor, hes_command_id)
        return None

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        rows = [c for c in self.commands.values() if c.batch_id == batch_id]
        return tuple(rows[offset : offset + limit])

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        allowed = set(statuses)
        rows = [c for c in self.commands.values() if c.batch_id == batch_id and c.status in allowed]
        return tuple(rows[offset : offset + limit])

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        rows = [
            c
            for c in self.commands.values()
            if c.batch_id == batch_id
            and c.hes_vendor == hes_vendor
            and c.hes_connection_id == hes_connection_id
            and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
        ]
        return tuple(rows[:limit])

    async def list_commands_by_batch_and_accounts(
        self, batch_id: str, account_numbers: Sequence[str]
    ) -> tuple[DeviceCommand, ...]:
        accts = set(account_numbers)
        return tuple(
            c
            for c in self.commands.values()
            if c.batch_id == batch_id and c.account_number in accts and not c.is_terminal
        )

    async def count_commands_by_status(self, batch_id: str) -> Mapping[DeviceCommandStatus, int]:
        counts: dict[DeviceCommandStatus, int] = {}
        for c in self.commands.values():
            if c.batch_id == batch_id:
                counts[c.status] = counts.get(c.status, 0) + 1
        return counts

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return tuple(
            c
            for c in self.commands.values()
            if c.account_number == account_number and not c.is_terminal
        )

    async def list_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        items = list(self.batches.values())
        if status and status.strip():
            items = [b for b in items if b.status.value == status.strip().upper()]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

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
        _ = (command_ids, hes_keys)
        return {}, {}, {}

    async def try_finalize_batch_if_all_terminal(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        cancelled: bool = False,
    ) -> Result[DeviceCommandBatch | None, DomainError]:
        _ = (batch_id, now_utc, cancelled)
        return Result.ok(None)


class StubIngressDispatcher(IngressTemporalDispatcherPort):
    """Typed in-memory IngressTemporalDispatcherPort fake."""

    def __init__(self, *, signal_delivered: bool = True) -> None:
        self.started: list[tuple[str, str, JsonDict, str | None]] = []
        self.signals: list[tuple[str, str, JsonDict]] = []
        self.signal_delivered = signal_delivered

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        self.started.append((workflow_type, workflow_id, payload, task_queue))
        return Result.ok(workflow_id)

    async def signal_command_workflow(
        self, *, workflow_id: str, signal_name: str, payload: JsonDict
    ) -> Result[bool, DomainError]:
        self.signals.append((workflow_id, signal_name, payload))
        return Result.ok(self.signal_delivered)
