"""Typed in-memory repository fakes for RemoteDisconnectWorkflow tests."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import date, datetime

from audit import RawEventAudit
from calendars.domain import OperationalCalendarEvent
from energy.domain.models import (
    TERMINAL_DEVICE_COMMAND_STATUSES,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DisconnectPolicy,
    MeterHesBinding,
)
from seedwork import DomainError, JsonDict, OpsPage, Result

from ....in_memory_cim_repos import InMemoryServicePointRepo as InMemoryServicePointRepo
from ....in_memory_consumer_repo import InMemoryConsumerRepo as InMemoryConsumerRepo


class InMemoryPolicyRepo:
    def __init__(self, policy: DisconnectPolicy | None = None) -> None:
        self._policies: dict[str, DisconnectPolicy] = {}
        if policy is not None:
            self._policies[policy.policy_key] = policy

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return self._policies.get(policy_key.strip().lower())

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        self._policies[policy.policy_key] = policy
        return Result.ok(policy)


class InMemoryCalendarRepo:
    def __init__(self, events: Sequence[OperationalCalendarEvent] = ()) -> None:
        self._events: dict[str, OperationalCalendarEvent] = {e.id: e for e in events}

    async def list_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
        scope_key: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[OperationalCalendarEvent, ...]:
        out: list[OperationalCalendarEvent] = []
        for ev in self._events.values():
            if active_only and not ev.is_active:
                continue
            if start_date is not None and ev.event_date < start_date:
                continue
            if end_date is not None and ev.event_date > end_date:
                continue
            if scope_key is not None and not ev.matches_scope(scope_key):
                continue
            out.append(ev)
        ordered = sorted(out, key=lambda e: (e.event_date, e.id))
        return tuple(ordered[max(0, offset) : max(0, offset) + max(1, limit)])

    async def get_by_id(self, event_id: str) -> OperationalCalendarEvent | None:
        return self._events.get(event_id.strip())

    async def save(
        self, event: OperationalCalendarEvent
    ) -> Result[OperationalCalendarEvent, DomainError]:
        self._events[event.id] = event
        return Result.ok(event)

    async def delete(self, event_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._events.pop(event_id, None) is not None)


class InMemoryDeviceCommandRepo:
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
        for b in self.batches.values():
            if b.source_system == source_system and b.external_batch_id == external_batch_id:
                return b
        return None

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        for b in self.batches.values():
            if b.temporal_workflow_id == temporal_workflow_id:
                return b
        return None

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        self.batches[batch.id] = batch
        return Result.ok(batch)

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        self.batches[batch.id] = batch
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok((batch, tuple(commands)))

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        for c in self.commands.values():
            if c.hes_vendor == hes_vendor and c.hes_command_id == hes_command_id:
                return c
        return None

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
        id_set = {cid.strip() for cid in command_ids if cid and cid.strip()}
        hes_set = {
            (v.strip().lower(), h.strip())
            for v, h in hes_keys
            if v and v.strip() and h and h.strip()
        }
        by_id: dict[str, DeviceCommand] = {}
        by_hes: dict[tuple[str, str], DeviceCommand] = {}
        batch_ids: set[str] = set()
        for cmd in self.commands.values():
            matched = cmd.id in id_set
            if not matched and cmd.hes_vendor and cmd.hes_command_id:
                matched = (cmd.hes_vendor.strip().lower(), cmd.hes_command_id.strip()) in hes_set
            if not matched:
                continue
            by_id[cmd.id] = cmd
            if cmd.hes_vendor and cmd.hes_command_id:
                by_hes[(cmd.hes_vendor.strip().lower(), cmd.hes_command_id.strip())] = cmd
            batch_ids.add(cmd.batch_id)
        batches = {bid: self.batches[bid] for bid in batch_ids if bid in self.batches}
        return by_id, by_hes, batches

    async def try_finalize_batch_if_all_terminal(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        cancelled: bool = False,
    ) -> Result[DeviceCommandBatch | None, DomainError]:
        batch = self.batches.get(batch_id.strip())
        if batch is None or batch.is_terminal:
            return Result.ok(None)
        counts = await self.count_commands_by_status(batch.id)
        non_terminal = sum(
            cnt for st, cnt in counts.items() if st not in TERMINAL_DEVICE_COMMAND_STATUSES
        )
        if non_terminal > 0:
            return Result.ok(None)
        succeeded = counts.get(DeviceCommandStatus.SUCCEEDED, 0)
        failed = counts.get(DeviceCommandStatus.FAILED, 0)
        skipped = counts.get(DeviceCommandStatus.SKIPPED, 0)
        blocked = counts.get(DeviceCommandStatus.BLOCKED, 0)
        expired = counts.get(DeviceCommandStatus.EXPIRED, 0)
        cancelled_cnt = counts.get(DeviceCommandStatus.CANCELLED, 0)
        if cancelled and cancelled_cnt > 0 and succeeded == 0:
            target_status = DeviceCommandBatchStatus.CANCELLED
        elif expired == batch.total_count and batch.total_count > 0:
            target_status = DeviceCommandBatchStatus.EXPIRED
        elif failed == 0 and expired == 0 and cancelled_cnt == 0:
            target_status = DeviceCommandBatchStatus.COMPLETED
        else:
            target_status = DeviceCommandBatchStatus.PARTIAL
        completed_at = max(now_utc, batch.created_at_utc)
        tr_res = batch.transition(
            status=target_status,
            succeeded_count=succeeded,
            failed_count=failed,
            skipped_count=skipped,
            blocked_count=blocked,
            expired_count=expired,
            cancelled_count=cancelled_cnt,
            completed_at_utc=completed_at,
        )
        if tr_res.is_err:
            return Result.fail(tr_res.unwrap_err())
        updated = tr_res.unwrap()
        self.batches[updated.id] = updated
        return Result.ok(updated)

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        rows = sorted(
            (c for c in self.commands.values() if c.batch_id == batch_id),
            key=lambda c: c.id,
        )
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
        rows = sorted(
            (c for c in self.commands.values() if c.batch_id == batch_id and c.status in allowed),
            key=lambda c: c.id,
        )
        return tuple(rows[offset : offset + limit])

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        rows = sorted(
            (
                c
                for c in self.commands.values()
                if c.batch_id == batch_id
                and c.hes_vendor == hes_vendor
                and c.hes_connection_id == hes_connection_id
                and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
            ),
            key=lambda c: c.id,
        )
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


class InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: dict[str, RawEventAudit] = {}

    def seed_json(
        self, event_id: str, payload: JsonDict, *, received_at: datetime
    ) -> RawEventAudit:
        raw_bytes = json.dumps(payload).encode("utf-8")
        ev = RawEventAudit.received(
            event_id=event_id,
            source_system=str(payload.get("source_system") or "oracle_mdm"),
            event_type="meter.remote_disconnect",
            payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
            payload_bytes=len(raw_bytes),
            received_at_utc=received_at,
            request_payload_json=payload,
        ).unwrap()
        self.events[ev.id] = ev
        return ev

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        _ = payload_sha256
        return None

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        for ev in events:
            self.events[ev.id] = ev
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[object]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


class InMemoryHesBindingRepo:
    def __init__(self, bindings: Sequence[MeterHesBinding] = ()) -> None:
        self._by_serial: dict[str, MeterHesBinding] = {b.meter_serial: b for b in bindings}

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return self._by_serial.get(meter_serial)

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        return {s: self._by_serial[s] for s in meter_serials if s in self._by_serial}

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        _ = (hes_vendor, hes_endpoint_key, limit, after_id)
        return tuple(self._by_serial.values())

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        self._by_serial[binding.meter_serial] = binding
        return Result.ok(binding)
