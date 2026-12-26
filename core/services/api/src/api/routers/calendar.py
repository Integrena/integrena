"""FastAPI Router for the generic Platform Operational Calendar."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field, field_validator

from api.application.calendar import (
    CALENDAR_EVENT_RESOURCE_TYPE,
    CreateCalendarEventCommand,
    CreateCalendarEventUseCase,
    DeleteCalendarEventCommand,
    DeleteCalendarEventUseCase,
    ListCalendarEventsQuery,
    ListCalendarEventsUseCase,
)
from api.ports import ApiRuntime, AuthenticatedOperator
from api.runtime import get_api_runtime, require_ops_store
from authz import PlatformCapability
from calendars import CalendarEventKind, CalendarRepositoryPort, OperationalCalendarEvent
from http_api import RequireCapability, raise_http_for_domain_error
from seedwork import TransientError

router = APIRouter(prefix="/api/v1/calendar", tags=["calendar"])


def _require_calendar_repo(runtime: ApiRuntime) -> CalendarRepositoryPort:
    if runtime.calendar_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="CALENDAR_REPO_UNAVAILABLE",
                message="Operational calendar repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    return runtime.calendar_repo


class CalendarEventResponse(BaseModel):
    id: str
    event_date: date
    kind: str
    name: str
    scope_key: str | None = None
    is_active: bool
    created_at_utc: datetime


class CalendarEventListResponse(BaseModel):
    items: list[CalendarEventResponse]


class CreateCalendarEventRequest(BaseModel):
    event_date: date
    kind: CalendarEventKind
    name: str = Field(..., min_length=1, max_length=160)
    scope_key: str | None = Field(default=None, max_length=128)
    is_active: bool = True
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class DeleteCalendarEventResponse(BaseModel):
    deleted: bool
    event_id: str


def _event_to_response(event: OperationalCalendarEvent) -> CalendarEventResponse:
    return CalendarEventResponse(
        id=event.id,
        event_date=event.event_date,
        kind=event.kind.value,
        name=event.name,
        scope_key=event.scope_key,
        is_active=event.is_active,
        created_at_utc=event.created_at_utc,
    )


@router.get("/events", response_model=CalendarEventListResponse)
async def list_calendar_events(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER, resource_type=CALENDAR_EVENT_RESOURCE_TYPE
            )
        ),
    ],
    start_date: Annotated[date | None, Query()] = None,
    end_date: Annotated[date | None, Query()] = None,
    active_only: Annotated[bool, Query()] = True,
    scope_key: Annotated[str | None, Query(max_length=128)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> CalendarEventListResponse:
    calendar_repo = _require_calendar_repo(get_api_runtime(request))
    res = await ListCalendarEventsUseCase(calendar_repo=calendar_repo).execute(
        ListCalendarEventsQuery(
            start_date=start_date,
            end_date=end_date,
            active_only=active_only,
            scope_key=scope_key,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return CalendarEventListResponse(items=[_event_to_response(ev) for ev in res.unwrap()])


@router.post("/events", response_model=CalendarEventResponse, status_code=201)
async def create_calendar_event(
    request: Request,
    body: CreateCalendarEventRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR, resource_type=CALENDAR_EVENT_RESOURCE_TYPE
            )
        ),
    ],
) -> CalendarEventResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    calendar_repo = _require_calendar_repo(runtime)
    res = await CreateCalendarEventUseCase(
        calendar_repo=calendar_repo,
        ops_store=ops_store,
    ).execute(
        CreateCalendarEventCommand(
            event_date=body.event_date,
            kind=body.kind,
            name=body.name,
            scope_key=body.scope_key,
            is_active=body.is_active,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _event_to_response(res.unwrap())


@router.delete("/events/{event_id}", response_model=DeleteCalendarEventResponse)
async def delete_calendar_event(
    request: Request,
    event_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type=CALENDAR_EVENT_RESOURCE_TYPE,
                resource_id_param="event_id",
            )
        ),
    ],
    reason: Annotated[str, Query(min_length=5, max_length=500)],
) -> DeleteCalendarEventResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    calendar_repo = _require_calendar_repo(runtime)
    res = await DeleteCalendarEventUseCase(
        calendar_repo=calendar_repo,
        ops_store=ops_store,
    ).execute(
        DeleteCalendarEventCommand(event_id=event_id, reason=reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return DeleteCalendarEventResponse(deleted=dto.deleted, event_id=dto.event_id)
