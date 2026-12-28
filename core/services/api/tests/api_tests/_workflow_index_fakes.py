"""Typed in-memory fakes for ``temporal.index`` API catalog tests."""

from __future__ import annotations

from collections.abc import Sequence

from connections import ConnectionEntityConfig, ConnectionSpec
from seedwork import DomainError, Result, TransientError
from temporal import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)
from temporal.index.testing import InMemoryWorkflowIndex

from ._workflow_test_fakes import StubWorkflowOps


class OfflineTemporalOps(StubWorkflowOps):
    """Simulates a completely unreachable Temporal Frontend (0 RPCs expected when index is wired)."""

    def __init__(self) -> None:
        super().__init__()
        self.rpc_count = 0

    async def list_workflows(
        self,
        *,
        status: WorkflowExecutionStatus | None = None,
        workflow_type: str | None = None,
        workflow_types: Sequence[str] | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        _ = (
            status,
            workflow_type,
            workflow_types,
            task_queue,
            workflow_id_prefix,
            page_size,
            next_page_token,
        )
        self.rpc_count += 1
        return Result.fail(
            TransientError(code="TEMPORAL_UNAVAILABLE", message="Temporal cluster offline")
        )

    async def list_schedules(
        self, *, page_size: int = 25, next_page_token: str | None = None
    ) -> Result[WorkflowSchedulePage, DomainError]:
        _ = (page_size, next_page_token)
        self.rpc_count += 1
        return Result.fail(
            TransientError(code="TEMPORAL_UNAVAILABLE", message="Temporal cluster offline")
        )


class StubSingleConnectionRepo:
    def __init__(self, conn: ConnectionSpec, ent: ConnectionEntityConfig) -> None:
        self._conn = conn
        self._ent = ent

    async def list_connections(self) -> list[ConnectionSpec]:
        return [self._conn]

    async def list_all_entities(self) -> list[ConnectionEntityConfig]:
        return [self._ent]


__all__ = [
    "InMemoryWorkflowIndex",
    "OfflineTemporalOps",
    "StubSingleConnectionRepo",
]
