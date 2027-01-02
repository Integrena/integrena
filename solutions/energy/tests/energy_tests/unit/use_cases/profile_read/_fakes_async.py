"""Typed in-memory async link, raw event, and object storage fakes for Profile Read tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime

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
from seedwork import DomainError, JsonDict, NotFoundError, Result

from ._fakes import T0_UTC


class InMemoryWorkflowLinkRepo:
    """Typed in-memory fake implementing ``WorkflowLinkRepositoryPort``."""

    def __init__(self) -> None:
        self.links: list[WorkflowLink] = []

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        existing_keys = {
            (lnk.module_name, lnk.correlation_key)
            for lnk in self.links
            if lnk.link_kind is not WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED
        }
        inserted = 0
        for lnk in links:
            key = (lnk.module_name, lnk.correlation_key)
            if key in existing_keys:
                continue
            self.links.append(lnk)
            existing_keys.add(key)
            inserted += 1
        return Result.ok(inserted)

    async def bind_child_by_correlation_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        child_workflow_id: str,
        child_workflow_type: str | None = None,
        child_trace_id: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLinkBindOutcome, DomainError]:
        now = now_utc or T0_UTC
        for idx, lnk in enumerate(self.links):
            if (
                lnk.module_name == module_name
                and (lnk.correlation_key == correlation_key or lnk.secondary_key == correlation_key)
                and lnk.link_kind is not WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED
            ):
                if not lnk.matches_scope(connection_id=connection_id, vendor=vendor):
                    return Result.ok(
                        WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND)
                    )
                if lnk.status is WorkflowLinkStatus.WAITING:
                    if lnk.expires_at_utc is not None and lnk.expires_at_utc <= now:
                        return Result.ok(
                            WorkflowLinkBindOutcome(
                                status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=lnk
                            )
                        )
                    bound = replace(
                        lnk,
                        status=WorkflowLinkStatus.RUNNING,
                        child_workflow_id=child_workflow_id,
                        child_workflow_type=child_workflow_type or lnk.child_workflow_type,
                        child_trace_id=child_trace_id,
                        linked_at_utc=now,
                        updated_at_utc=now,
                    )
                    self.links[idx] = bound
                    return Result.ok(
                        WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.BOUND, link=bound)
                    )
                if (
                    lnk.status is WorkflowLinkStatus.RUNNING
                    and lnk.child_workflow_id == child_workflow_id
                ):
                    return Result.ok(
                        WorkflowLinkBindOutcome(
                            status=WorkflowLinkBindStatus.RESUMED_SELF, link=lnk
                        )
                    )
                if lnk.status in (WorkflowLinkStatus.EXPIRED, WorkflowLinkStatus.CANCELLED):
                    return Result.ok(
                        WorkflowLinkBindOutcome(
                            status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=lnk
                        )
                    )
                return Result.ok(
                    WorkflowLinkBindOutcome(
                        status=WorkflowLinkBindStatus.DUPLICATE_RESPONSE, link=lnk
                    )
                )
        return Result.ok(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        outcomes: list[WorkflowLinkBindOutcome] = []
        for req in requests:
            res = await self.bind_child_by_correlation_key(
                module_name=module_name,
                correlation_key=req.correlation_key,
                child_workflow_id=req.child_workflow_id,
                child_workflow_type=req.child_workflow_type,
                child_trace_id=req.child_trace_id,
                connection_id=req.connection_id,
                vendor=req.vendor,
                now_utc=now_utc,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
            outcomes.append(res.unwrap())
        return Result.ok(tuple(outcomes))

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        for parent_link, child_wf_id, child_wf_type, child_trace_id in entries:
            await self.record_late_response_link(
                parent_link=parent_link,
                child_workflow_id=child_wf_id,
                child_workflow_type=child_wf_type,
                child_trace_id=child_trace_id,
                now_utc=now_utc,
            )
        return Result.ok(len(entries))

    async def record_late_response_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        now = now_utc or T0_UTC
        late = WorkflowLink.create(
            module_name=parent_link.module_name,
            root_workflow_id=parent_link.root_workflow_id,
            parent_workflow_id=parent_link.parent_workflow_id,
            parent_workflow_type=parent_link.parent_workflow_type,
            child_workflow_id=child_workflow_id,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED,
            status=WorkflowLinkStatus.LATE_SUPPRESSED,
            correlation_key=parent_link.correlation_key,
            connection_id=parent_link.connection_id,
            vendor=parent_link.vendor,
            child_trace_id=child_trace_id,
            clock=lambda: now,
        )
        self.links.append(late)
        return Result.ok(late)

    async def record_replay_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        status: WorkflowLinkStatus = WorkflowLinkStatus.COMPLETED,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        now = now_utc or T0_UTC
        replay = WorkflowLink.create(
            module_name=parent_link.module_name,
            root_workflow_id=parent_link.root_workflow_id,
            parent_workflow_id=parent_link.parent_workflow_id,
            parent_workflow_type=parent_link.parent_workflow_type,
            child_workflow_id=child_workflow_id,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.REPLAY,
            status=status,
            correlation_key=parent_link.correlation_key,
            connection_id=parent_link.connection_id,
            vendor=parent_link.vendor,
            child_trace_id=child_trace_id,
            clock=lambda: now,
        )
        self.links.append(replay)
        return Result.ok(replay)

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        now = now_utc or T0_UTC
        for parent_link, child_wf_id, child_wf_type, child_trace_id, status in entries:
            self.links.append(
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
                    connection_id=parent_link.connection_id,
                    vendor=parent_link.vendor,
                    child_trace_id=child_trace_id,
                    clock=lambda: now,
                )
            )
        return Result.ok(len(entries))

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        now = completed_at_utc or T0_UTC
        updated = 0
        for idx, lnk in enumerate(self.links):
            if lnk.child_workflow_id == child_workflow_id and not lnk.is_terminal:
                self.links[idx] = replace(
                    lnk, status=status, completed_at_utc=now, updated_at_utc=now
                )
                updated += 1
        return Result.ok(updated)

    async def cancel_waiting_links_by_parent(
        self,
        *,
        parent_workflow_id: str,
        now_utc: datetime | None = None,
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
        self,
        *,
        module_name: str,
        now_utc: datetime | None = None,
        limit: int = 250,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        now = now_utc or T0_UTC
        claimed: list[WorkflowLink] = []
        for idx, lnk in enumerate(self.links):
            if (
                len(claimed) < limit
                and lnk.module_name == module_name
                and lnk.status is WorkflowLinkStatus.WAITING
                and lnk.expires_at_utc is not None
                and lnk.expires_at_utc <= now
            ):
                exp = replace(
                    lnk,
                    status=WorkflowLinkStatus.EXPIRED,
                    completed_at_utc=now,
                    updated_at_utc=now,
                )
                self.links[idx] = exp
                claimed.append(exp)
        return Result.ok(tuple(claimed))

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = child_workflow_types
        updated = 0
        for child_wf_id, (status, completed_at) in child_statuses.items():
            res = await self.mark_link_terminal(
                child_workflow_id=child_wf_id,
                status=status,
                completed_at_utc=completed_at or now_utc,
            )
            if res.is_ok:
                updated += res.unwrap()
        return Result.ok(updated)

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


@dataclass(frozen=True)
class FakeRawEvent:
    id: str
    source_system: str
    bronze_uri: str | None
    request_payload_json: JsonDict | None
    payload_sha256: str = "a" * 64
    payload_bytes: int = 128
    received_at_utc: datetime = T0_UTC


class FakeRawEventRepo:
    def __init__(self, events: Mapping[str, FakeRawEvent]) -> None:
        self._events = dict(events)

    async def get_by_id(self, event_id: str) -> FakeRawEvent | None:
        return self._events.get(event_id)


class FakeObjectStorage:
    def __init__(self, blobs: Mapping[str, bytes]) -> None:
        self._blobs = dict(blobs)

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        blob = self._blobs.get(uri)
        if blob is None:
            return Result.fail(NotFoundError(code="BLOB_MISSING", message="missing"))
        return Result.ok(blob)


__all__ = [
    "FakeObjectStorage",
    "FakeRawEvent",
    "FakeRawEventRepo",
    "InMemoryWorkflowLinkRepo",
]
