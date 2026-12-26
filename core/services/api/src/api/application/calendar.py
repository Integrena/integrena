"""Co-located CQRS use cases for the generic Platform Operational Calendar API."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Final

from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import OperatorAuditEntry, PlatformAuditAction
from calendars import (
    CalendarEventKind,
    CalendarRepositoryPort,
    OperationalCalendarEvent,
)
from http_api import validate_operator_reason
from seedwork import DomainError, NotFoundError, Result, ValidationError

CALENDAR_EVENT_RESOURCE_TYPE: Final[str] = "calendar_event"
CALENDAR_ORG_WIDE_SCOPE: Final[str] = "ORG_WIDE"


@dataclass(frozen=True)
class ListCalendarEventsQuery:
    start_date: date | None = None
    end_date: date | None = None
    active_only: bool = True
    scope_key: str | None = None
    limit: int = 200
    offset: int = 0


@dataclass(frozen=True)
class CreateCalendarEventCommand:
    event_date: date
    kind: CalendarEventKind
    name: str
    reason: str
    scope_key: str | None = None
    is_active: bool = True


@dataclass(frozen=True)
class DeleteCalendarEventCommand:
    event_id: str
    reason: str


@dataclass(frozen=True)
class DeleteCalendarEventResultDTO:
    deleted: bool
    event_id: str


class ListCalendarEventsUseCase:
    """List operational calendar events stored in the generic Platform Operational Calendar."""

    def __init__(self, *, calendar_repo: CalendarRepositoryPort) -> None:
        self._repo = calendar_repo

    async def execute(
        self, query: ListCalendarEventsQuery
    ) -> Result[tuple[OperationalCalendarEvent, ...], DomainError]:
        if (
            query.start_date is not None
            and query.end_date is not None
            and query.end_date < query.start_date
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_DATE_RANGE",
                    message="end_date cannot precede start_date.",
                    remediation_hint="Provide an end_date on or after start_date.",
                )
            )
        events = await self._repo.list_events(
            start_date=query.start_date,
            end_date=query.end_date,
            active_only=query.active_only,
            scope_key=query.scope_key,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(events)


class CreateCalendarEventUseCase:
    """Validate, audit, and persist a new operational calendar event."""

    def __init__(
        self,
        *,
        calendar_repo: CalendarRepositoryPort,
        ops_store: PlatformOpsStorePort,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._repo = calendar_repo
        self._ops = ops_store
        self._clock = clock or (lambda: datetime.now(UTC))

    async def execute(
        self,
        command: CreateCalendarEventCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[OperationalCalendarEvent, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        now = self._clock()
        created_res = OperationalCalendarEvent.create(
            event_date=command.event_date,
            kind=command.kind,
            name=command.name,
            scope_key=command.scope_key,
            is_active=command.is_active,
            now_utc=now,
        )
        if created_res.is_err:
            return Result.fail(created_res.unwrap_err())
        candidate = created_res.unwrap()

        audit_res = await self._ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.CALENDAR_EVENT_CREATE.value,
                resource_type=CALENDAR_EVENT_RESOURCE_TYPE,
                resource_id=candidate.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "event_date": candidate.event_date.isoformat(),
                    "kind": candidate.kind.value,
                    "scope_key": candidate.scope_key or CALENDAR_ORG_WIDE_SCOPE,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        return await self._repo.save(candidate)


class DeleteCalendarEventUseCase:
    """Audit and remove an operational calendar event by ID."""

    def __init__(
        self,
        *,
        calendar_repo: CalendarRepositoryPort,
        ops_store: PlatformOpsStorePort,
    ) -> None:
        self._repo = calendar_repo
        self._ops = ops_store

    async def execute(
        self,
        command: DeleteCalendarEventCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[DeleteCalendarEventResultDTO, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        clean_id = command.event_id.strip()
        existing = await self._repo.get_by_id(clean_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CALENDAR_EVENT_NOT_FOUND",
                    message=f"Calendar event '{clean_id}' was not found.",
                    remediation_hint="Verify the event ID from GET /api/v1/calendar/events.",
                )
            )

        audit_res = await self._ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.CALENDAR_EVENT_DELETE.value,
                resource_type=CALENDAR_EVENT_RESOURCE_TYPE,
                resource_id=existing.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "event_date": existing.event_date.isoformat(),
                    "kind": existing.kind.value,
                    "scope_key": existing.scope_key or CALENDAR_ORG_WIDE_SCOPE,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._repo.delete(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="CALENDAR_EVENT_NOT_FOUND",
                    message=f"Calendar event '{existing.id}' was already deleted.",
                    remediation_hint="Refresh the calendar list before retrying.",
                )
            )
        return Result.ok(DeleteCalendarEventResultDTO(deleted=True, event_id=existing.id))
