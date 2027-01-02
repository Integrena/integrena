"""Unit tests for industry-agnostic Root-1 Step 1 -> Step 2 WorkflowLink lifecycle helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from correlation import (
    AsyncLinkSpec,
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
    bind_step2_link,
    complete_step2_link,
    dispatch_expired_links_by_workflow_type,
    format_scoped_correlation_key,
    parse_scoped_correlation_key,
    register_waiting_links,
)
from seedwork import DomainError, Result

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _InMemoryLinkRepo:
    def __init__(self) -> None:
        self.links: list[WorkflowLink] = []

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        self.links.extend(links)
        return Result.ok(len(links))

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
        _ = (connection_id, vendor)
        now = now_utc or _T0
        for idx, lnk in enumerate(self.links):
            if (
                lnk.module_name == module_name
                and lnk.correlation_key == correlation_key
                and lnk.link_kind is not WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED
            ):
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
        _ = (module_name, requests, now_utc)
        return Result.ok(())

    async def record_late_response_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        now = now_utc or _T0
        late = WorkflowLink.create(
            module_name=parent_link.module_name,
            root_workflow_id=parent_link.root_workflow_id,
            parent_workflow_id=parent_link.parent_workflow_id,
            parent_workflow_type=parent_link.parent_workflow_type,
            child_workflow_id=child_workflow_id,
            child_workflow_type=child_workflow_type,
            correlation_key=parent_link.correlation_key,
            link_kind=WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED,
            status=WorkflowLinkStatus.LATE_SUPPRESSED,
            root_trace_id=parent_link.root_trace_id,
            child_trace_id=child_trace_id,
            clock=lambda: now,
        )
        self.links.append(late)
        return Result.ok(late)

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (entries, now_utc)
        return Result.ok(0)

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
        _ = (child_workflow_id, child_workflow_type, child_trace_id, status, now_utc)
        return Result.ok(parent_link)

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (entries, now_utc)
        return Result.ok(0)

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        updated = 0
        for idx, lnk in enumerate(self.links):
            if lnk.child_workflow_id == child_workflow_id:
                self.links[idx] = replace(
                    lnk, status=status, completed_at_utc=completed_at_utc or _T0
                )
                updated += 1
        return Result.ok(updated)

    async def cancel_waiting_links_by_parent(
        self, *, parent_workflow_id: str, now_utc: datetime | None = None
    ) -> Result[int, DomainError]:
        _ = (parent_workflow_id, now_utc)
        return Result.ok(0)

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (child_statuses, child_workflow_types, now_utc)
        return Result.ok(0)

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


@pytest.mark.unit
async def test_lifecycle_registers_binds_completes_suppresses_late_links() -> None:
    repo = _InMemoryLinkRepo()
    reg_res = await register_waiting_links(
        repo,
        module_name="acme",
        parent_workflow_id="step1:req-1",
        parent_workflow_type="acme.Step1Workflow",
        child_workflow_type="acme.Step2Workflow",
        specs=(
            AsyncLinkSpec(correlation_key="item-1", secondary_key="job-1|POL", vendor="vendor_a"),
            AsyncLinkSpec(correlation_key="item-2", secondary_key="job-1|POL", vendor="vendor_b"),
        ),
        now_utc=_T0,
        root_trace_id="ig_trc_1",
        sla_timeout_seconds=60,
    )
    assert reg_res.is_ok and reg_res.unwrap() == 2

    bound = (
        await bind_step2_link(
            repo,
            module_name="acme",
            correlation_key="item-1",
            child_workflow_id="step2:item-1",
            child_workflow_type="acme.Step2Workflow",
            child_trace_id="ig_trc_1",
            now_utc=_T0 + timedelta(seconds=10),
        )
    ).unwrap()
    assert bound.suppressed is False
    assert bound.status is WorkflowLinkBindStatus.BOUND
    assert bound.link is not None and bound.link.secondary_key == "job-1|POL"

    done_res = await complete_step2_link(
        repo,
        child_workflow_id="step2:item-1",
        succeeded=True,
        completed_at_utc=_T0 + timedelta(seconds=12),
    )
    assert done_res.is_ok and done_res.unwrap() == 1
    assert repo.links[0].status is WorkflowLinkStatus.COMPLETED

    # Duplicate response is suppressed
    dup = (
        await bind_step2_link(
            repo,
            module_name="acme",
            correlation_key="item-1",
            child_workflow_id="step2:item-1-dup",
            child_workflow_type="acme.Step2Workflow",
            now_utc=_T0 + timedelta(seconds=15),
        )
    ).unwrap()
    assert dup.suppressed is True
    assert dup.status is WorkflowLinkBindStatus.DUPLICATE_RESPONSE

    # Late response past deadline records LATE_RESPONSE_SUPPRESSED audit row
    late = (
        await bind_step2_link(
            repo,
            module_name="acme",
            correlation_key="item-2",
            child_workflow_id="step2:item-2-late",
            child_workflow_type="acme.Step2Workflow",
            now_utc=_T0 + timedelta(seconds=120),
        )
    ).unwrap()
    assert late.suppressed is True
    assert late.status is WorkflowLinkBindStatus.ALREADY_EXPIRED
    assert any(lnk.link_kind is WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED for lnk in repo.links)


@pytest.mark.unit
async def test_dispatch_expired_links_groups_shared_handlers_by_workflow_type() -> None:
    calls: list[tuple[str, tuple[str, ...]]] = []

    async def _handler_a(expired: Sequence[WorkflowLink], now_utc: datetime) -> int:
        _ = now_utc
        calls.append(("a", tuple(lnk.correlation_key for lnk in expired)))
        return len(expired)

    async def _handler_b(expired: Sequence[WorkflowLink], now_utc: datetime) -> int:
        _ = now_utc
        calls.append(("b", tuple(lnk.correlation_key for lnk in expired)))
        return len(expired)

    l1 = WorkflowLink.create(
        module_name="acme",
        parent_workflow_id="p1",
        parent_workflow_type="acme.P1",
        child_workflow_type="acme.C1",
        correlation_key="k1",
        status=WorkflowLinkStatus.EXPIRED,
        clock=lambda: _T0,
    )
    l2 = WorkflowLink.create(
        module_name="acme",
        parent_workflow_id="p2",
        parent_workflow_type="acme.P2",
        child_workflow_type="acme.C2",
        correlation_key="k2",
        status=WorkflowLinkStatus.EXPIRED,
        clock=lambda: _T0,
    )
    l3 = WorkflowLink.create(
        module_name="acme",
        parent_workflow_id="p3",
        parent_workflow_type="acme.P3",
        child_workflow_type="acme.C3",
        correlation_key="k3",
        status=WorkflowLinkStatus.EXPIRED,
        clock=lambda: _T0,
    )
    l4 = WorkflowLink.create(
        module_name="acme",
        parent_workflow_id="p4",
        parent_workflow_type="acme.P4",
        child_workflow_type="acme.Unknown",
        correlation_key="k4",
        status=WorkflowLinkStatus.EXPIRED,
        clock=lambda: _T0,
    )

    handled = await dispatch_expired_links_by_workflow_type(
        links=(l1, l2, l3, l4),
        now_utc=_T0,
        handlers_by_child_workflow_type={
            "acme.C1": _handler_a,
            "acme.C2": _handler_a,
            "acme.C3": _handler_b,
        },
    )
    assert handled == 3
    assert calls == [("a", ("k1", "k2")), ("b", ("k3",))]


@pytest.mark.unit
def test_scoped_correlation_key_format_parse_roundtrip() -> None:
    formatted = format_scoped_correlation_key(" Vendor_A ", " job-42 ")
    assert formatted == "vendor_a:job-42"
    assert parse_scoped_correlation_key(formatted) == ("vendor_a", "job-42")
    assert format_scoped_correlation_key("", "job-42") is None
    assert parse_scoped_correlation_key("no-colon") is None
    assert parse_scoped_correlation_key(":missing-scope") is None
