"""In-memory fakes for workflow links API and lineage tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from api.ports import AuthenticatedOperator
from authz import PlatformCapability
from correlation import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
)
from runtime.entity_specs import PiiVisibilityMode
from seedwork import AuthenticationError, DomainError, JsonDict, Result

from ._workflow_test_fakes import StubAuthzRuntime


class StubWorkflowLinkRepo(WorkflowLinkRepositoryPort):
    """In-memory WorkflowLinkRepositoryPort double for Layer-2 API tests."""

    def __init__(self, links: Sequence[WorkflowLink] = ()) -> None:
        self._links = list(links)

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        self._links.extend(links)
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
        _ = (
            module_name,
            correlation_key,
            child_workflow_id,
            child_workflow_type,
            child_trace_id,
            connection_id,
            vendor,
            now_utc,
        )
        return Result.ok(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        _ = (module_name, now_utc)
        return Result.ok(
            tuple(
                WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND) for _ in requests
            )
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
        _ = (child_workflow_id, child_workflow_type, child_trace_id, now_utc)
        return Result.ok(parent_link)

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = now_utc
        return Result.ok(len(entries))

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
        _ = now_utc
        return Result.ok(len(entries))

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        _ = (child_workflow_id, status, completed_at_utc)
        return Result.ok(0)

    async def cancel_waiting_links_by_parent(
        self,
        *,
        parent_workflow_id: str,
        now_utc: datetime | None = None,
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
        self,
        *,
        module_name: str,
        now_utc: datetime | None = None,
        limit: int = 250,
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
        _ = cursor
        parent_link = next((x for x in self._links if x.child_workflow_id == workflow_id), None)
        children = [x for x in self._links if x.parent_workflow_id == workflow_id]
        counts = WorkflowLinkStatusCounts(
            waiting=sum(1 for x in children if x.status is WorkflowLinkStatus.WAITING),
            running=sum(1 for x in children if x.status is WorkflowLinkStatus.RUNNING),
            completed=sum(1 for x in children if x.status is WorkflowLinkStatus.COMPLETED),
            failed=sum(1 for x in children if x.status is WorkflowLinkStatus.FAILED),
            expired=sum(1 for x in children if x.status is WorkflowLinkStatus.EXPIRED),
            cancelled=sum(1 for x in children if x.status is WorkflowLinkStatus.CANCELLED),
            late_suppressed=sum(
                1 for x in children if x.status is WorkflowLinkStatus.LATE_SUPPRESSED
            ),
        )
        filtered = (
            [x for x in children if x.status is status_filter]
            if status_filter is not None
            else children
        )
        return Result.ok(
            WorkflowRunLinkTree(
                workflow_id=workflow_id,
                parent_link=parent_link,
                counts=counts,
                items=tuple(filtered[:limit]),
                next_cursor="next-page-token" if len(filtered) > limit else None,
            )
        )

    async def count_waiting_by_parent_workflow_type(
        self,
    ) -> Result[Mapping[str, int], DomainError]:
        counts: dict[str, int] = {}
        for item in self._links:
            if item.status is WorkflowLinkStatus.WAITING:
                counts[item.parent_workflow_type] = counts.get(item.parent_workflow_type, 0) + 1
        return Result.ok(counts)

    async def search_by_correlation(
        self,
        *,
        query: str,
        limit: int = 25,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        hits = [
            x
            for x in self._links
            if query in (x.correlation_key, x.secondary_key, x.item_label, x.root_trace_id)
        ]
        return Result.ok(tuple(hits[:limit]))


class StubLineageProvider:
    async def search_lineage(
        self,
        *,
        query: str,
        visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
    ) -> Result[JsonDict, DomainError]:
        return Result.ok(
            {
                "query": query,
                "pii_masked": visibility_mode is not PiiVisibilityMode.UNMASKED,
                "matched_records": [],
                "related_records": [],
                "raw_events": [],
                "traces": [],
                "deliveries": [],
                "gem_entries": [],
                "workflow_links": [],
                "diagnosis": {
                    "severity": "INFO",
                    "has_failures": False,
                    "headline": "Stub",
                    "remediation_hint": "",
                },
            }
        )


class BearerAuthzRuntime(StubAuthzRuntime):
    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        if not bearer_token:
            return Result.fail(
                AuthenticationError(
                    code="MISSING_BEARER_TOKEN",
                    message="Authorization bearer token is required.",
                )
            )
        return await super().authorize_request(
            bearer_token=bearer_token,
            required_capability=required_capability,
            resource_type=resource_type,
            resource_id=resource_id,
            org_unit_id=org_unit_id,
            client_ip=client_ip,
            isolation_scope=isolation_scope,
            required_root_org_unit_id=required_root_org_unit_id,
            requested_tenant_id=requested_tenant_id,
        )
