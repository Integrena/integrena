"""Co-located CQRS query for listing inbound & quarantined webhook events on a Connection entity."""

from __future__ import annotations

from dataclasses import dataclass

from audit import RawEventAudit, RawEventAuditQueryPort, RawEventSourceScope, RawEventStatus
from connections import ConnectionRepositoryPort
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError
from webhooks import PayloadSemantic, WebhookDispatchMode, WebhookEndpointRepositoryPort


@dataclass(frozen=True)
class ListEntityInboundEventsQuery:
    """Paginated filter parameters for inspecting real-time inbound events on one entity."""

    connection_id: str
    entity_id: str
    status: str | None = None
    trace_id_query: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class EntityInboundEventsPageDto:
    """Paginated inbound raw event page plus total and quarantined counts for UI badges."""

    items: tuple[RawEventAudit, ...]
    total_count: int
    quarantined_count: int


class ListEntityInboundEventsUseCase:
    """List untouched inbound webhook events (and quarantined failures) routed to an entity."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        raw_event_query: RawEventAuditQueryPort | None,
    ) -> None:
        self._connections = connection_repo
        self._webhooks = webhook_endpoint_repo
        self._raw_events = raw_event_query

    async def execute(
        self, query: ListEntityInboundEventsQuery
    ) -> Result[EntityInboundEventsPageDto, DomainError]:
        if self._connections is None or self._raw_events is None:
            return Result.fail(
                TransientError(
                    code="ENTITY_EVENTS_UNAVAILABLE",
                    message="Entity inbound event inspection is not configured on this runtime.",
                    remediation_hint="Ensure connection_repo and raw_event_query are wired.",
                )
            )
        conn = await self._connections.get_by_id(query.connection_id)
        entity = await self._connections.get_entity_by_id(query.entity_id)
        if conn is None or entity is None or entity.connection_id != conn.id:
            return Result.fail(
                NotFoundError(
                    code="ENTITY_NOT_FOUND",
                    message=f"Entity '{query.entity_id}' was not found on connection '{query.connection_id}'.",
                    remediation_hint="Verify the connection_id and entity_id identifiers.",
                )
            )

        parsed_status: RawEventStatus | None = None
        if query.status is not None and query.status.strip():
            try:
                parsed_status = RawEventStatus(query.status.strip().upper())
            except ValueError:
                return Result.fail(
                    ValidationError(
                        code="INVALID_RAW_EVENT_STATUS",
                        message=f"Unsupported inbound event status filter '{query.status}'.",
                        remediation_hint="Use RECEIVED, NORMALIZED, QUARANTINED, FAILED, or omit status.",
                    )
                )

        if self._webhooks is None:
            return Result.ok(
                EntityInboundEventsPageDto(items=(), total_count=0, quarantined_count=0)
            )

        endpoints = await self._webhooks.list_endpoints(bound_connection_id=conn.id)
        scopes: list[RawEventSourceScope] = []
        for ep in endpoints:
            for route in ep.event_routes:
                if (
                    route.payload_semantic is PayloadSemantic.DATA
                    and route.dispatch_mode is WebhookDispatchMode.SYNC_ENTITY
                    and route.target_ref == entity.id
                ):
                    scopes.append(
                        RawEventSourceScope(
                            source_system=ep.endpoint_slug,
                            event_type=None if route.event_pattern == "*" else route.event_pattern,
                        )
                    )
        if not scopes:
            return Result.ok(
                EntityInboundEventsPageDto(items=(), total_count=0, quarantined_count=0)
            )

        items, total = await self._raw_events.list_by_source_scopes(
            scopes,
            status=parsed_status,
            trace_id_query=query.trace_id_query,
            limit=query.limit,
            offset=query.offset,
        )
        quarantined_count = (
            total
            if parsed_status is RawEventStatus.QUARANTINED
            and not (query.trace_id_query or "").strip()
            else await self._raw_events.count_by_source_scopes(
                scopes,
                status=RawEventStatus.QUARANTINED,
            )
        )
        return Result.ok(
            EntityInboundEventsPageDto(
                items=items,
                total_count=total,
                quarantined_count=quarantined_count,
            )
        )


__all__ = [
    "EntityInboundEventsPageDto",
    "ListEntityInboundEventsQuery",
    "ListEntityInboundEventsUseCase",
]
