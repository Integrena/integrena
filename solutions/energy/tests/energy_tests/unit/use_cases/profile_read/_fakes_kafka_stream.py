"""Unit tests for Profile Read Kafka DIRECT_INGEST Step-2 callbacks and 1-click surgical replay."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from audit import RawEventAudit
from audit.stream_archive.ports import ColdBundleAttachment
from connections import ConnectionSpec, JsonBatchMessage
from correlation import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from delivery_ledger import DeliveryLedgerEntry
from energy.domain.models import (
    MeterAsset,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadName,
    ProfileReadPriority,
)
from energy.use_cases.profile_read.workflow import (
    WORKFLOW_INSTANTANEOUS_METER,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
)
from seedwork import DomainError, Result, TransientError
from temporal import WorkflowExecutionSummary

_NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)


class _FakePublisher:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.published: list[JsonBatchMessage] = []

    async def publish_json_batch(
        self, *, messages: Sequence[JsonBatchMessage], connection: ConnectionSpec | None = None
    ) -> Result[tuple[str, ...], DomainError]:
        _ = connection
        if self.fail:
            return Result.fail(TransientError(code="MDM_KAFKA_DOWN", message="Broker unreachable"))
        self.published.extend(messages)
        return Result.ok(tuple(f"msg-{i}" for i in range(len(messages))))


class _FakeRawEventRepo:
    def __init__(self) -> None:
        self.saved: list[RawEventAudit] = []
        self.cold_attachments: list[ColdBundleAttachment] = []

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        self.saved.extend(events)
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        self.cold_attachments.extend(attachments)
        return Result.ok(len(attachments))


class _FakeDeliveryRepo:
    def __init__(self) -> None:
        self.recorded: list[DeliveryLedgerEntry] = []
        self.cold_attachments: list[ColdBundleAttachment] = []

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        self.recorded.extend(entries)
        return Result.ok({e.idempotency_key: e.id for e in entries})

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        self.cold_attachments.extend(attachments)
        return Result.ok(len(attachments))


class _FakeWorkflowLinkRepo:
    def __init__(self, outcomes_by_key: Mapping[str, WorkflowLinkBindOutcome]) -> None:
        self.outcomes = dict(outcomes_by_key)
        self.late: list[tuple[WorkflowLink, str, str, str | None]] = []
        self.reconciled: dict[str, tuple[WorkflowLinkStatus, datetime | None]] = {}
        self.replays: list[WorkflowLink] = []

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        _ = (module_name, now_utc)
        return Result.ok(
            tuple(
                self.outcomes.get(
                    r.correlation_key,
                    WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND),
                )
                for r in requests
            )
        )

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.late.extend(entries)
        return Result.ok(len(entries))

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (child_workflow_types, now_utc)
        self.reconciled.update(child_statuses)
        return Result.ok(len(child_statuses))

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        for parent_link, child_wf_id, child_wf_type, child_trace_id, status in entries:
            self.replays.append(
                WorkflowLink.create(
                    module_name=parent_link.module_name,
                    root_workflow_id=parent_link.root_workflow_id,
                    parent_workflow_id=parent_link.parent_workflow_id,
                    parent_workflow_type=parent_link.parent_workflow_type,
                    child_workflow_id=child_wf_id,
                    child_workflow_type=child_wf_type,
                    link_kind=WorkflowLinkKind.REPLAY,
                    status=status,
                    correlation_key=parent_link.correlation_key,
                    child_trace_id=child_trace_id,
                    clock=lambda: now_utc or _NOW,
                )
            )
        return Result.ok(len(entries))


class _FakeWorkflowIndexRepo:
    def __init__(self) -> None:
        self.upserted: list[WorkflowExecutionSummary] = []

    async def upsert_executions(
        self, executions: Sequence[WorkflowExecutionSummary], *, synced_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = synced_at_utc
        self.upserted.extend(executions)
        return Result.ok(len(executions))


class _FakeProfileRepo:
    def __init__(self, batch: ProfileReadBatch, cmd: ProfileReadCommand) -> None:
        self._batch = batch
        self._cmd = cmd
        self.terminal_updates: list[ProfileReadCommandTerminalUpdate] = []
        self.finalized_batches: list[str] = []

    async def get_command_by_hes_job_id(
        self, *, hes_vendor: str, hes_job_id: str
    ) -> ProfileReadCommand | None:
        if hes_vendor == "zonos" and hes_job_id == self._cmd.hes_job_id:
            return self._cmd
        return None

    async def get_batch_by_id(self, batch_id: str) -> ProfileReadBatch | None:
        return self._batch if batch_id == self._batch.id else None

    async def get_commands_and_batches_by_hes_job_ids(
        self, keys: Sequence[tuple[str, str]]
    ) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]:
        cmds = {}
        batches = {}
        if ("zonos", self._cmd.hes_job_id or "") in keys:
            cmds[("zonos", self._cmd.hes_job_id or "")] = self._cmd
            batches[self._batch.id] = self._batch
        return (cmds, batches)

    async def mark_commands_terminal_batch(
        self, *, updates: Sequence[ProfileReadCommandTerminalUpdate], now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.terminal_updates.extend(updates)
        return Result.ok(len(updates))

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.finalized_batches.extend(batch_ids)
        return Result.ok(len(batch_ids))


class _FakeAssetRepo:
    async def get_current_by_serials(self, serials: Sequence[str]) -> Mapping[str, MeterAsset]:
        _ = serials
        return {}


def _make_batch_and_cmd() -> tuple[ProfileReadBatch, ProfileReadCommand, WorkflowLink]:
    batch = ProfileReadBatch(
        id="ig_prb_kafka_1",
        source_system="oracle_mdm",
        request_id="REQ-KAFKA-1",
        request_fingerprint_sha256="a" * 64,
        key_reference=None,
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        profile_obis="1.0.94.91.0.255",
        command_to=ProfileCommandDestination.METER,
        priority=ProfileReadPriority.HIGH,
        start_date_utc=None,
        end_date_utc=None,
        expiry_at_utc=_NOW + timedelta(minutes=30),
        retry_count_limit=1,
        retry_interval_seconds=300,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.RECEIVED,
        temporal_workflow_id="pr:REQ-KAFKA-1",
        raw_event_id=None,
        ack_timestamp_utc=_NOW,
        created_at_utc=_NOW,
        trace_id="ig_trc_step1",
    )
    cmd = ProfileReadCommand(
        id="ig_prc_kafka_1",
        batch_id=batch.id,
        device_id="MTR-1001",
        tracking_id="TRK-1",
        status=ProfileReadCommandStatus.AWAITING_HES_DATA,
        attempts_used=1,
        next_attempt_at_utc=_NOW,
        dispatch_lease_expires_at_utc=None,
        hes_vendor="zonos",
        hes_connection_id="ig_con_zonos",
        hes_job_id="JOB-OK-1",
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=_NOW,
        completed_at_utc=None,
        updated_at_utc=_NOW,
    )
    link = WorkflowLink.create(
        module_name="energy",
        root_workflow_id=batch.temporal_workflow_id,
        parent_workflow_id=batch.temporal_workflow_id,
        parent_workflow_type=WORKFLOW_INSTANTANEOUS_METER,
        child_workflow_id="ig_trc_child_init",
        child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=WorkflowLinkStatus.RUNNING,
        correlation_key="zonos:JOB-OK-1",
        item_label="MTR-1001",
        vendor="zonos",
        clock=lambda: _NOW,
    )
    return (batch, cmd, link)
