"""DatabaseProvider-backed WorkflowLinkRepositoryPort for worker and API composition roots."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import TypeVar

from sqlalchemy.exc import SQLAlchemyError

from correlation.links_adapters import SqlAlchemyWorkflowLinkRepository
from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkStatus,
    WorkflowRunLinkTree,
)
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from database import SessionProviderPort
from database.base import utc_now
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError

_T = TypeVar("_T")


class DatabaseProviderWorkflowLinkRepository(WorkflowLinkRepositoryPort):
    """Per-operation session/transaction wrapper around ``SqlAlchemyWorkflowLinkRepository``."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._db_provider = db_provider
        self._clock = clock

    async def _run_tx(
        self,
        op_code: WorkflowLinkErrorCode,
        fn: Callable[[SqlAlchemyWorkflowLinkRepository], Awaitable[Result[_T, DomainError]]],
    ) -> Result[_T, DomainError]:
        try:
            async with self._db_provider.transaction() as session:
                return await fn(SqlAlchemyWorkflowLinkRepository(session, clock=self._clock))
        except SQLAlchemyError as exc:
            return Result.fail(
                TransientError(
                    code=op_code.value,
                    message=f"Workflow link DB transaction failed: {scrub_string_value(str(exc))}",
                    remediation_hint="Retry after verifying PostgreSQL connectivity.",
                )
            )

    async def _run_read(
        self,
        op_code: WorkflowLinkErrorCode,
        fn: Callable[[SqlAlchemyWorkflowLinkRepository], Awaitable[Result[_T, DomainError]]],
    ) -> Result[_T, DomainError]:
        try:
            async with self._db_provider.session() as session:
                return await fn(SqlAlchemyWorkflowLinkRepository(session, clock=self._clock))
        except SQLAlchemyError as exc:
            return Result.fail(
                TransientError(
                    code=op_code.value,
                    message=f"Workflow link DB query failed: {scrub_string_value(str(exc))}",
                    remediation_hint="Retry after verifying PostgreSQL connectivity.",
                )
            )

    async def register_links(
        self,
        links: Sequence[WorkflowLink],
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.WRITE_FAILED, lambda r: r.register_links(links)
        )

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
        return await self._run_tx(
            WorkflowLinkErrorCode.BIND_FAILED,
            lambda r: r.bind_child_by_correlation_key(
                module_name=module_name,
                correlation_key=correlation_key,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                connection_id=connection_id,
                vendor=vendor,
                now_utc=now_utc,
            ),
        )

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.BIND_FAILED,
            lambda r: r.bind_children_by_correlation_keys(
                module_name=module_name,
                requests=requests,
                now_utc=now_utc,
            ),
        )

    async def record_late_response_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.LATE_RECORD_FAILED,
            lambda r: r.record_late_response_link(
                parent_link=parent_link,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                now_utc=now_utc,
            ),
        )

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.LATE_RECORD_FAILED,
            lambda r: r.record_late_response_links_batch(entries=entries, now_utc=now_utc),
        )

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
        return await self._run_tx(
            WorkflowLinkErrorCode.WRITE_FAILED,
            lambda r: r.record_replay_link(
                parent_link=parent_link,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                status=status,
                now_utc=now_utc,
            ),
        )

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.WRITE_FAILED,
            lambda r: r.record_replay_links_batch(entries=entries, now_utc=now_utc),
        )

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.TERMINAL_UPDATE_FAILED,
            lambda r: r.mark_link_terminal(
                child_workflow_id=child_workflow_id,
                status=status,
                completed_at_utc=completed_at_utc,
            ),
        )

    async def cancel_waiting_links_by_parent(
        self,
        *,
        parent_workflow_id: str,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.TERMINAL_UPDATE_FAILED,
            lambda r: r.cancel_waiting_links_by_parent(
                parent_workflow_id=parent_workflow_id,
                now_utc=now_utc,
            ),
        )

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.RECONCILE_FAILED,
            lambda r: r.reconcile_terminal_children(
                child_statuses=child_statuses,
                child_workflow_types=child_workflow_types,
                now_utc=now_utc,
            ),
        )

    async def claim_expired_waiting_links(
        self,
        *,
        module_name: str,
        now_utc: datetime | None = None,
        limit: int = 250,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        return await self._run_tx(
            WorkflowLinkErrorCode.EXPIRY_CLAIM_FAILED,
            lambda r: r.claim_expired_waiting_links(
                module_name=module_name,
                now_utc=now_utc,
                limit=limit,
            ),
        )

    async def get_run_tree(
        self,
        *,
        workflow_id: str,
        status_filter: WorkflowLinkStatus | None = None,
        limit: int = 20,
        cursor: str | None = None,
    ) -> Result[WorkflowRunLinkTree, DomainError]:
        return await self._run_read(
            WorkflowLinkErrorCode.TREE_READ_FAILED,
            lambda r: r.get_run_tree(
                workflow_id=workflow_id,
                status_filter=status_filter,
                limit=limit,
                cursor=cursor,
            ),
        )

    async def count_waiting_by_parent_workflow_type(
        self,
    ) -> Result[Mapping[str, int], DomainError]:
        return await self._run_read(
            WorkflowLinkErrorCode.COUNTS_READ_FAILED,
            lambda r: r.count_waiting_by_parent_workflow_type(),
        )

    async def search_by_correlation(
        self,
        *,
        query: str,
        limit: int = 25,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        return await self._run_read(
            WorkflowLinkErrorCode.SEARCH_FAILED,
            lambda r: r.search_by_correlation(query=query, limit=limit),
        )


__all__ = ["DatabaseProviderWorkflowLinkRepository"]
