"""Unit tests for Temporal-free CorrelationExpirySweeper (zero mocks)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from correlation import (
    CorrelationExpirySweeper,
    WorkflowLink,
    WorkflowLinkErrorCode,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
)
from seedwork import DomainError, Result, TransientError

_T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


class _InMemoryExpiryLinkRepo:
    def __init__(self, links: Sequence[WorkflowLink] = (), *, fail: bool = False) -> None:
        self.links: list[WorkflowLink] = list(links)
        self.fail = fail

    async def cancel_waiting_links_by_parent(
        self, *, parent_workflow_id: str, now_utc: datetime | None = None
    ) -> Result[int, DomainError]:
        _ = (parent_workflow_id, now_utc)
        return Result.ok(0)

    async def claim_expired_waiting_links(
        self, *, module_name: str, now_utc: datetime | None = None, limit: int = 250
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        if self.fail:
            return Result.fail(TransientError(code="DB_UNAVAILABLE", message="DB down"))
        now = now_utc or _T0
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
                    lnk, status=WorkflowLinkStatus.EXPIRED, completed_at_utc=now, updated_at_utc=now
                )
                self.links[idx] = exp
                claimed.append(exp)
        return Result.ok(tuple(claimed))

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


def _waiting_link(module_name: str, key: str, *, offset_seconds: int) -> WorkflowLink:
    return WorkflowLink.create(
        module_name=module_name,
        root_workflow_id=f"{module_name}:root",
        parent_workflow_id=f"{module_name}:root",
        parent_workflow_type=f"{module_name}.DispatchWorkflow",
        child_workflow_type=f"{module_name}.ResponseWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=WorkflowLinkStatus.WAITING,
        correlation_key=key,
        expires_at_utc=_T0 + timedelta(seconds=offset_seconds),
        clock=lambda: _T0 - timedelta(minutes=5),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expiry_sweeper_claims_per_module_invoking_handlers() -> None:
    repo = _InMemoryExpiryLinkRepo(
        (
            _waiting_link("alpha", "k1", offset_seconds=-10),
            _waiting_link("alpha", "k2", offset_seconds=300),
            _waiting_link("beta", "k3", offset_seconds=-1),
        )
    )
    seen: dict[str, list[str]] = {"alpha": [], "beta": []}

    async def _handle_alpha(links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        assert now_utc == _T0
        seen["alpha"].extend(lnk.correlation_key for lnk in links if lnk.correlation_key)
        return len(links)

    async def _handle_beta(links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        _ = now_utc
        seen["beta"].extend(lnk.correlation_key for lnk in links if lnk.correlation_key)
        return len(links)

    sweeper = CorrelationExpirySweeper(
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, repo),
        handlers={"alpha": _handle_alpha, "beta": _handle_beta},
        clock=lambda: _T0,
    )

    res = await sweeper.sweep_once(limit=100)
    assert res.is_ok
    out = res.unwrap()
    assert out.claimed_count == 2
    assert out.handled_count == 2
    assert seen == {"alpha": ["k1"], "beta": ["k3"]}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expiry_sweeper_fails_closed_when_repo_missing_or_errors() -> None:
    missing = CorrelationExpirySweeper(workflow_link_repo=None, handlers={}, clock=lambda: _T0)
    miss_res = await missing.sweep_once(module_name="alpha")
    assert miss_res.is_err
    assert miss_res.unwrap_err().code == WorkflowLinkErrorCode.UNAVAILABLE.value

    broken = CorrelationExpirySweeper(
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, _InMemoryExpiryLinkRepo(fail=True)),
        handlers={},
        clock=lambda: _T0,
    )
    err_res = await broken.sweep_once(module_name="alpha")
    assert err_res.is_err
    assert err_res.unwrap_err().code == "DB_UNAVAILABLE"
