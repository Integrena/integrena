"""Read-only Temporal Visibility & Schedule source port and client adapter for index sync."""

from __future__ import annotations

from typing import Protocol

from temporalio.client import Client

from seedwork import DomainError, Result
from temporal.inspector import (
    TemporalWorkflowInspector,
    WorkflowExecutionPage,
    WorkflowSchedulePage,
)


class WorkflowIndexSourcePort(Protocol):
    """Minimal read-only Temporal Visibility & Schedule source port for ``WorkflowIndexSyncer``."""

    async def list_executions_page(
        self,
        *,
        extra_query: str | None,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowExecutionPage, DomainError]: ...

    async def list_schedules_page(
        self,
        *,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowSchedulePage, DomainError]: ...


class TemporalClientWorkflowIndexSource(WorkflowIndexSourcePort):
    """Production ``WorkflowIndexSourcePort`` backed by ``TemporalWorkflowInspector`` + ``Client``."""

    def __init__(
        self,
        client: Client,
        *,
        inspector: TemporalWorkflowInspector | None = None,
    ) -> None:
        self._client = client
        self._inspector = inspector or TemporalWorkflowInspector()

    async def list_executions_page(
        self,
        *,
        extra_query: str | None,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._inspector.list_workflows(
            self._client,
            extra_query=extra_query,
            page_size=page_size,
            next_page_token=next_page_token,
        )

    async def list_schedules_page(
        self,
        *,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowSchedulePage, DomainError]:
        return await self._inspector.list_schedules(
            self._client,
            page_size=page_size,
            next_page_token=next_page_token,
        )


__all__ = [
    "TemporalClientWorkflowIndexSource",
    "WorkflowIndexSourcePort",
]
