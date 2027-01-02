"""Abstract hexagonal repository port for industry-agnostic Connected Workflow Links."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from enum import StrEnum
from typing import Protocol, runtime_checkable

from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkStatus,
    WorkflowRunLinkTree,
)
from seedwork import DomainError, Result


class WorkflowLinkErrorCode(StrEnum):
    """Typed error codes for workflow-link persistence, cursor decoding, and API availability."""

    INVALID_BIND_ARGS = "INVALID_WORKFLOW_LINK_BIND_ARGS"
    INVALID_CURSOR = "INVALID_WORKFLOW_LINK_CURSOR"
    NON_TERMINAL_STATUS = "NON_TERMINAL_LINK_STATUS"
    WRITE_FAILED = "WORKFLOW_LINK_WRITE_FAILED"
    BIND_FAILED = "WORKFLOW_LINK_BIND_FAILED"
    LATE_RECORD_FAILED = "WORKFLOW_LINK_LATE_RECORD_FAILED"
    TERMINAL_UPDATE_FAILED = "WORKFLOW_LINK_TERMINAL_UPDATE_FAILED"
    RECONCILE_FAILED = "WORKFLOW_LINK_RECONCILE_FAILED"
    EXPIRY_CLAIM_FAILED = "WORKFLOW_LINK_EXPIRY_CLAIM_FAILED"
    TREE_READ_FAILED = "WORKFLOW_LINK_TREE_READ_FAILED"
    COUNTS_READ_FAILED = "WORKFLOW_LINK_COUNTS_READ_FAILED"
    SEARCH_FAILED = "WORKFLOW_LINK_SEARCH_FAILED"
    UNAVAILABLE = "WORKFLOW_LINKS_UNAVAILABLE"


@runtime_checkable
class WorkflowLinkRepositoryPort(Protocol):
    """Durable store for run-to-run workflow trees and atomic external callback correlation."""

    async def register_links(
        self,
        links: Sequence[WorkflowLink],
    ) -> Result[int, DomainError]: ...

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
    ) -> Result[WorkflowLinkBindOutcome, DomainError]: ...

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]: ...

    async def record_late_response_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]: ...

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]: ...

    async def record_replay_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        status: WorkflowLinkStatus = WorkflowLinkStatus.COMPLETED,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]: ...

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]: ...

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]: ...

    async def cancel_waiting_links_by_parent(
        self,
        *,
        parent_workflow_id: str,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]: ...

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]: ...

    async def claim_expired_waiting_links(
        self,
        *,
        module_name: str,
        now_utc: datetime | None = None,
        limit: int = 250,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]: ...

    async def get_run_tree(
        self,
        *,
        workflow_id: str,
        status_filter: WorkflowLinkStatus | None = None,
        limit: int = 20,
        cursor: str | None = None,
    ) -> Result[WorkflowRunLinkTree, DomainError]: ...

    async def count_waiting_by_parent_workflow_type(
        self,
    ) -> Result[Mapping[str, int], DomainError]: ...

    async def search_by_correlation(
        self,
        *,
        query: str,
        limit: int = 25,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]: ...


__all__ = ["WorkflowLinkErrorCode", "WorkflowLinkRepositoryPort"]
