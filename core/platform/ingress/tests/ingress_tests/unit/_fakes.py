"""Typed in-memory fakes for core/platform/ingress unit tests (zero mocks)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from audit import RawEventAudit
from audit.stream_archive.ports import HotAuditRef, StreamAuditTapFrame
from connections import ConnectionSpec
from correlation import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
)
from delivery_ledger import DeliveryLedgerEntry
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError
from temporal import WorkflowExecutionSummary

T0_UTC = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


@dataclass(frozen=True)
class StubRawEvent:
    id: str
    source_system: str
    bronze_uri: str | None
    request_payload_json: JsonDict | None
    payload_sha256: str = "a" * 64
    payload_bytes: int = 64
    received_at_utc: datetime = T0_UTC


class InMemoryRawEventRepo:
    def __init__(
        self,
        events: Mapping[str, StubRawEvent] | None = None,
        *,
        fail_save: bool = False,
    ) -> None:
        self._events: dict[str, StubRawEvent] = dict(events or {})
        self.saved: list[RawEventAudit] = []
        self.fail_save = fail_save

    async def get_by_id(self, event_id: str) -> StubRawEvent | None:
        return self._events.get(event_id)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        if self.fail_save:
            return Result.fail(TransientError(code="DB_DOWN", message="PG unavailable"))
        self.saved.extend(events)
        return Result.ok(len(events))


class InMemoryObjectStorage:
    def __init__(self, blobs: Mapping[str, bytes] | None = None) -> None:
        self._blobs = dict(blobs or {})

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        if uri not in self._blobs:
            return Result.fail(NotFoundError(code="OBJECT_NOT_FOUND", message=f"Missing {uri}"))
        return Result.ok(self._blobs[uri])


class InMemoryConnectionRepo:
    def __init__(self, connections: Sequence[ConnectionSpec] = ()) -> None:
        self._by_id = {c.id: c for c in connections}

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._by_id.get(connection_id)


class InMemoryDeliveryRepo:
    def __init__(self, *, fail_record: bool = False) -> None:
        self.recorded: list[DeliveryLedgerEntry] = []
        self.fail_record = fail_record

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        if self.fail_record:
            return Result.fail(TransientError(code="LEDGER_DOWN", message="Ledger unavailable"))
        self.recorded.extend(entries)
        return Result.ok({e.idempotency_key: e.id for e in entries})


class InMemoryWorkflowIndexRepo:
    def __init__(self) -> None:
        self.upserted: list[WorkflowExecutionSummary] = []

    async def upsert_executions(
        self, summaries: Sequence[WorkflowExecutionSummary], *, synced_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = synced_at_utc
        self.upserted.extend(summaries)
        return Result.ok(len(summaries))


class InMemoryAuditTap:
    def __init__(self, *, fail: bool = False) -> None:
        self.frames: list[StreamAuditTapFrame] = []
        self.fail = fail

    async def publish_tap_batch(
        self, frames: Sequence[StreamAuditTapFrame]
    ) -> Result[tuple[HotAuditRef, ...], DomainError]:
        if self.fail:
            return Result.fail(TransientError(code="TAP_DOWN", message="Tap down"))
        refs: list[HotAuditRef] = []
        for frame in frames:
            offset = len(self.frames)
            self.frames.append(frame)
            refs.append(
                HotAuditRef(
                    topic="integrena.audit.payloads",
                    partition=0,
                    offset=offset,
                )
            )
        return Result.ok(tuple(refs))


class InMemoryWorkflowLinkRepo:
    def __init__(self, links: Sequence[WorkflowLink] = ()) -> None:
        self.links: list[WorkflowLink] = list(links)
        self.late_recorded: list[tuple[WorkflowLink, str, str, str | None]] = []
        self.replays_recorded: list[
            tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]
        ] = []
        self.fail_bind = False

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        self.links.extend(links)
        return Result.ok(len(links))

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        if self.fail_bind:
            return Result.fail(TransientError(code="LINK_DB_DOWN", message="DB down"))
        now = now_utc or T0_UTC
        outcomes: list[WorkflowLinkBindOutcome] = []
        for req in requests:
            found_idx: int | None = None
            for idx, lnk in enumerate(self.links):
                if (
                    lnk.module_name == module_name
                    and (
                        lnk.correlation_key == req.correlation_key
                        or lnk.secondary_key == req.correlation_key
                    )
                    and lnk.link_kind is not WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED
                ):
                    found_idx = idx
                    break
            if found_idx is None:
                outcomes.append(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))
                continue
            lnk = self.links[found_idx]
            if not lnk.matches_scope(connection_id=req.connection_id, vendor=req.vendor):
                outcomes.append(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))
                continue
            if lnk.status is WorkflowLinkStatus.WAITING:
                if lnk.expires_at_utc is not None and lnk.expires_at_utc <= now:
                    outcomes.append(
                        WorkflowLinkBindOutcome(
                            status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=lnk
                        )
                    )
                    continue
                bound = replace(
                    lnk,
                    status=WorkflowLinkStatus.RUNNING,
                    child_workflow_id=req.child_workflow_id,
                    child_workflow_type=req.child_workflow_type or lnk.child_workflow_type,
                    child_trace_id=req.child_trace_id,
                    linked_at_utc=now,
                    updated_at_utc=now,
                )
                self.links[found_idx] = bound
                outcomes.append(
                    WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.BOUND, link=bound)
                )
            elif (
                lnk.status is WorkflowLinkStatus.RUNNING
                and lnk.child_workflow_id == req.child_workflow_id
            ):
                outcomes.append(
                    WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.RESUMED_SELF, link=lnk)
                )
            elif lnk.status in (WorkflowLinkStatus.EXPIRED, WorkflowLinkStatus.CANCELLED):
                outcomes.append(
                    WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=lnk)
                )
            else:
                outcomes.append(
                    WorkflowLinkBindOutcome(
                        status=WorkflowLinkBindStatus.DUPLICATE_RESPONSE, link=lnk
                    )
                )
        return Result.ok(tuple(outcomes))

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.late_recorded.extend(entries)
        return Result.ok(len(entries))

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = now_utc
        self.replays_recorded.extend(entries)
        return Result.ok(len(entries))

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = child_workflow_types
        updated = 0
        for idx, lnk in enumerate(self.links):
            if lnk.child_workflow_id and lnk.child_workflow_id in child_statuses:
                status, completed_at = child_statuses[lnk.child_workflow_id]
                self.links[idx] = replace(
                    lnk,
                    status=status,
                    completed_at_utc=completed_at or now_utc or T0_UTC,
                    updated_at_utc=now_utc or T0_UTC,
                )
                updated += 1
        return Result.ok(updated)

    async def cancel_waiting_links_by_parent(
        self, *, parent_workflow_id: str, now_utc: datetime | None = None
    ) -> Result[int, DomainError]:
        now = now_utc or T0_UTC
        updated = 0
        for idx, lnk in enumerate(self.links):
            if (
                lnk.parent_workflow_id == parent_workflow_id
                and lnk.status is WorkflowLinkStatus.WAITING
            ):
                self.links[idx] = replace(
                    lnk,
                    status=WorkflowLinkStatus.CANCELLED,
                    completed_at_utc=now,
                    updated_at_utc=now,
                )
                updated += 1
        return Result.ok(updated)

    async def claim_expired_waiting_links(
        self, *, module_name: str, now_utc: datetime | None = None, limit: int = 250
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        _ = (module_name, now_utc, limit)
        return Result.ok(())

    async def get_run_tree(
        self,
        *,
        workflow_id: str,
        status_filter: WorkflowLinkStatus | None = None,
        limit: int = 20,
        cursor: str | None = None,
    ) -> Result[WorkflowRunLinkTree, DomainError]:
        _ = (status_filter, limit, cursor)
        return Result.ok(WorkflowRunLinkTree(workflow_id, None, WorkflowLinkStatusCounts(), ()))

    async def count_waiting_by_parent_workflow_type(self) -> Result[Mapping[str, int], DomainError]:
        return Result.ok({})

    async def search_by_correlation(
        self, *, query: str, limit: int = 25
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        _ = (query, limit)
        return Result.ok(())
