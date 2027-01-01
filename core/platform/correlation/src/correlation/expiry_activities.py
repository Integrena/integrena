"""Platform-owned Temporal activity invoking CorrelationExpirySweeper for registered modules."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from temporalio import activity

from correlation.expiry_contracts import (
    ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,
    CorrelationExpirySweepInput,
    CorrelationExpirySweepOutcome,
    ExpiredCorrelationHandlerRegistry,
)
from correlation.expiry_sweeper import CorrelationExpirySweeper
from correlation.links_ports import WorkflowLinkRepositoryPort
from seedwork import utc_now
from temporal.errors import raise_temporal_for_domain_error
from temporal.registry import ActivityQueueTarget, activity_tier


class CorrelationExpiryActivities:
    """Temporal @activity.defn wrapper over the Temporal-free CorrelationExpirySweeper."""

    def __init__(
        self,
        *,
        workflow_link_repo: WorkflowLinkRepositoryPort | None,
        handlers: ExpiredCorrelationHandlerRegistry,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._sweeper = CorrelationExpirySweeper(
            workflow_link_repo=workflow_link_repo,
            handlers=handlers,
            clock=clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_SWEEP_EXPIRED_CORRELATIONS)
    async def sweep_expired_links(
        self, payload: CorrelationExpirySweepInput
    ) -> CorrelationExpirySweepOutcome:
        res = await self._sweeper.sweep_once(
            module_name=payload.module_name,
            limit=payload.limit,
        )
        if res.is_err:
            raise_temporal_for_domain_error(res.unwrap_err())
        return res.unwrap()


__all__ = ["CorrelationExpiryActivities"]
