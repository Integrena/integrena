"""10K-callback burst scale SLA, Dual-Topology & Break-Every-Tool chaos certification."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from types import MappingProxyType, SimpleNamespace

from audit import RawEventAudit
from audit.stream_archive.ports import ColdBundleAttachment
from audit.stream_archive.tap import KafkaStreamAuditTap
from connections import (
    ConnectionSpec,
    JsonBatchMessage,
    JsonMessagePublisherPort,
)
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
from pubsub import (
    ReceivedMessage,
)
from seedwork import DomainError, NotFoundError, Result, TransientError
from storage.adapters.filesystem import FileSystemObjectStorage
from storage.ports import StorageLayer
from temporal import WorkflowExecutionSummary

_T0 = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)


class _FaultyStorageWrapper:
    def __init__(self, inner: FileSystemObjectStorage) -> None:
        self.inner = inner
        self.is_down = False
        self.put_count = 0

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str,
        content_type: str,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        if self.is_down:
            return Result.fail(TransientError(code="RUSTFS_DOWN", message="RustFS down."))
        self.put_count += 1
        return await self.inner.put_partitioned(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            data=data,
            extension=extension,
            content_type=content_type,
            partition_date_utc=partition_date_utc,
        )

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        if self.is_down:
            return Result.fail(TransientError(code="RUSTFS_DOWN", message="RustFS down."))
        return await self.inner.get_bytes(uri)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        if self.is_down:
            return Result.fail(TransientError(code="RUSTFS_DOWN", message="RustFS down."))
        return await self.inner.get_byte_range(uri, offset=offset, length=length)


class _ChaosMdmPublisher(JsonMessagePublisherPort):
    def __init__(self) -> None:
        self.is_down = False
        self.published: list[tuple[str, str, str]] = []

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "platform.command",
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        _ = (topic, key, payload_bytes, correlation_id, headers, event_type, connection)
        if self.is_down:
            return Result.fail(TransientError(code="MDM_KAFKA_DOWN", message="MDM broker down."))
        return Result.ok("ok")

    async def publish_json_batch(
        self, *, messages: Sequence[JsonBatchMessage], connection: ConnectionSpec | None = None
    ) -> Result[tuple[str, ...], DomainError]:
        if self.is_down:
            return Result.fail(TransientError(code="MDM_KAFKA_DOWN", message="MDM broker down."))
        slug = connection.slug if connection is not None else "integrena-internal"
        for m in messages:
            self.published.append((m.topic, m.key, slug))
        return Result.ok(tuple(f"msg-{i}" for i in range(len(messages))))


class _FastBulkStore:
    def __init__(self, count: int) -> None:
        self.batch = ProfileReadBatch(
            id="ig_prb_burst",
            source_system="oracle_mdm",
            request_id="REQ-BURST",
            request_fingerprint_sha256="b" * 64,
            key_reference=None,
            profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
            profile_obis="1.0.94.91.0.255",
            command_to=ProfileCommandDestination.METER,
            priority=ProfileReadPriority.HIGH,
            start_date_utc=None,
            end_date_utc=None,
            expiry_at_utc=_T0 + timedelta(minutes=30),
            retry_count_limit=1,
            retry_interval_seconds=300,
            total_devices=count,
            succeeded_count=0,
            partial_count=0,
            no_data_count=0,
            failed_count=0,
            expired_count=0,
            status=ProfileReadBatchStatus.RECEIVED,
            temporal_workflow_id="pr:REQ-BURST",
            raw_event_id=None,
            ack_timestamp_utc=_T0,
            created_at_utc=_T0,
            trace_id="ig_trc_step1",
        )
        self.commands: dict[tuple[str, str], ProfileReadCommand] = {}
        self.links: dict[str, WorkflowLink] = {}
        self.raw_events: dict[str, RawEventAudit] = {}
        self.cold_backfills: dict[str, tuple[str, int, int, str, str]] = {}
        self.terminal_updates = 0
        self.index_upserts = 0
        for idx in range(count):
            job_id, dev = f"job-{idx}", f"MTR-{idx:05d}"
            self.commands[("zonos", job_id)] = ProfileReadCommand(
                id=f"ig_prc_{idx}",
                batch_id=self.batch.id,
                device_id=dev,
                tracking_id=f"TRK-{idx}",
                status=ProfileReadCommandStatus.AWAITING_HES_DATA,
                attempts_used=1,
                next_attempt_at_utc=_T0,
                dispatch_lease_expires_at_utc=None,
                hes_vendor="zonos",
                hes_connection_id="ig_con_zonos",
                hes_job_id=job_id,
                bronze_uri=None,
                delivery_ledger_id=None,
                status_delivery_ledger_id=None,
                records_published=0,
                error_code=None,
                error_message=None,
                execution_started_at_utc=_T0,
                completed_at_utc=None,
                updated_at_utc=_T0,
            )
            self.links[f"zonos:{job_id}"] = WorkflowLink.create(
                module_name="energy",
                root_workflow_id=self.batch.temporal_workflow_id,
                parent_workflow_id=self.batch.temporal_workflow_id,
                parent_workflow_type=WORKFLOW_INSTANTANEOUS_METER,
                child_workflow_id=None,
                child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
                link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
                status=WorkflowLinkStatus.WAITING,
                correlation_key=f"zonos:{job_id}",
                item_label=dev,
                vendor="zonos",
                clock=lambda: _T0,
            )

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        _ = (module_name, now_utc)
        out = [
            WorkflowLinkBindOutcome(
                status=(
                    WorkflowLinkBindStatus.BOUND
                    if req.correlation_key in self.links
                    else WorkflowLinkBindStatus.NOT_FOUND
                ),
                link=self.links.get(req.correlation_key),
            )
            for req in requests
        ]
        return Result.ok(tuple(out))

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = (child_workflow_types, now_utc)
        return Result.ok(len(child_statuses))

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (entries, now_utc)
        return Result.ok(0)

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = now_utc
        return Result.ok(len(entries))

    async def get_commands_and_batches_by_hes_job_ids(
        self, job_keys: Sequence[tuple[str, str]]
    ) -> tuple[dict[tuple[str, str], ProfileReadCommand], dict[str, ProfileReadBatch]]:
        return (
            {k: self.commands[k] for k in job_keys if k in self.commands},
            {self.batch.id: self.batch},
        )

    async def mark_commands_terminal_batch(
        self, *, updates: Sequence[ProfileReadCommandTerminalUpdate], now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.terminal_updates += len(updates)
        return Result.ok(len(updates))

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = (batch_ids, now_utc)
        return Result.ok(1)

    async def get_current_by_serials(self, serials: Sequence[str]) -> dict[str, MeterAsset]:
        _ = serials
        return {}

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        for ev in events:
            if ev.trace_id:
                self.raw_events[ev.trace_id] = ev
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, refs: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        for att in refs:
            r = att.cold_ref
            self.cold_backfills[att.payload_hot_ref] = (
                r.bundle_uri,
                r.byte_offset,
                r.byte_length,
                r.codec.value,
                r.frame_sha256,
            )
        return Result.ok(len(refs))

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[dict[str, str], DomainError]:
        return Result.ok({e.idempotency_key: e.id for e in entries})

    async def upsert_executions(
        self, summaries: Sequence[WorkflowExecutionSummary], *, synced_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = synced_at_utc
        self.index_upserts += len(summaries)
        return Result.ok(len(summaries))


def _build_ctx(
    *,
    conn: ConnectionSpec | None,
    store: _FastBulkStore,
    mdm_pub: _ChaosMdmPublisher,
    tap: KafkaStreamAuditTap,
) -> SimpleNamespace:
    async def _find_connection(**kwargs: object) -> Result[ConnectionSpec, DomainError]:
        _ = kwargs
        if conn is not None:
            return Result.ok(conn)
        return Result.fail(NotFoundError(code="CONN_NOT_FOUND", message="No external Kafka."))

    return SimpleNamespace(
        find_connection=_find_connection,
        policy_repo=None,
        raw_event_repo=store,
        delivery_ledger_repo=store,
        workflow_link_repo=store,
        workflow_index_repo=store,
        message_publisher=mdm_pub,
        stream_audit_tap=tap,
        clock=lambda: _T0,
    )


def _make_kafka_msg(idx: int, *, topic: str = "hes.profile.callbacks") -> ReceivedMessage:
    body = json.dumps(
        {
            "hesJobId": f"job-{idx}",
            "vendor": "zonos",
            "envelopes": [
                {
                    "success": True,
                    "value": [
                        {
                            "capturedAt": "2026-06-15T12:00:00Z",
                            "meteredValues": [
                                {"registerId": "1-0:1.8.0*255", "value": 42.5 + idx, "unit": "kWh"}
                            ],
                        }
                    ],
                }
            ],
        },
        separators=(",", ":"),
    ).encode("utf-8")
    return ReceivedMessage(
        topic=topic,
        ack_token=f"0:{idx}",
        key=f"job-{idx}",
        payload_bytes=body,
        headers=MappingProxyType({}),
        timestamp_utc=_T0,
        message_id=f"{topic}:0:{idx}",
        partition=0,
        offset=idx,
    )
