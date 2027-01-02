"""Pure, Temporal-free Platform Correlation Expiry Sweeper service."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from correlation.expiry_contracts import (
    CorrelationExpirySweepOutcome,
    ExpiredCorrelationHandlerRegistry,
)
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from seedwork import DomainError, Result, TransientError, utc_now


class CorrelationExpirySweeper:
    """Claims overdue WAITING WorkflowLinks per module and delegates cleanup to registered hooks."""

    def __init__(
        self,
        *,
        workflow_link_repo: WorkflowLinkRepositoryPort | None,
        handlers: ExpiredCorrelationHandlerRegistry,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._workflow_link_repo = workflow_link_repo
        self._handlers = handlers
        self._clock = clock

    async def sweep_once(
        self,
        *,
        module_name: str | None = None,
        limit: int = 500,
    ) -> Result[CorrelationExpirySweepOutcome, DomainError]:
        if self._workflow_link_repo is None:
            return Result.fail(
                TransientError(
                    code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                    message="workflow_link_repo is required to run CorrelationExpirySweeper.",
                    remediation_hint="Verify workflow_link_repo is wired on worker RuntimeContext.",
                )
            )
        now_utc = self._clock()
        bounded_limit = max(1, limit)
        target_modules = (
            (module_name.strip().lower(),)
            if module_name and module_name.strip()
            else tuple(sorted(self._handlers))
        )
        total_claimed = 0
        total_handled = 0
        for mod in target_modules:
            claim_res = await self._workflow_link_repo.claim_expired_waiting_links(
                module_name=mod,
                now_utc=now_utc,
                limit=bounded_limit,
            )
            if claim_res.is_err:
                return Result.fail(claim_res.unwrap_err())
            expired_links = claim_res.unwrap()
            total_claimed += len(expired_links)
            handler = self._handlers.get(mod)
            if handler is not None:
                total_handled += await handler(expired_links, now_utc)
        return Result.ok(
            CorrelationExpirySweepOutcome(
                claimed_count=total_claimed,
                handled_count=total_handled,
            )
        )


__all__ = ["CorrelationExpirySweeper"]
