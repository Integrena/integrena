"""API-safe IEC 61968-9 Meter Events read query & HTTP endpoint handler (zero FastAPI)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.data.api_state import EnergyApiState
from energy.domain.models import (
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
)
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    parse_query_datetime,
    parse_query_enum,
    parse_query_int,
    parse_query_str,
)
from seedwork import (
    DomainError,
    JsonDict,
    OpsPage,
    Result,
    TransientError,
    ValidationError,
    require_aware_utc,
    unfreeze_json_mapping,
)


@dataclass(frozen=True)
class ListMeterEventsQuery:
    """Co-located CQRS query DTO for paginated canonical Meter Events listing."""

    query: str | None = None
    event_category: MeterEventCategory | None = None
    severity: MeterEventSeverity | None = None
    status: MeterEventStatus | None = None
    hes_vendor: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    meter_serial: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 100
    offset: int = 0


class ListMeterEventsUseCase:
    """Lists paginated canonical Meter Events through MeterEventRepositoryPort."""

    def __init__(self, *, meter_event_repo: MeterEventRepositoryPort) -> None:
        self._meter_event_repo = meter_event_repo

    async def execute(
        self, query: ListMeterEventsQuery
    ) -> Result[OpsPage[MeterEvent], DomainError]:
        if query.from_utc is not None:
            from_err = require_aware_utc(query.from_utc, field_name="from_utc")
            if from_err is not None:
                return Result.fail(from_err)
        if query.to_utc is not None:
            to_err = require_aware_utc(query.to_utc, field_name="to_utc")
            if to_err is not None:
                return Result.fail(to_err)
        if (
            query.from_utc is not None
            and query.to_utc is not None
            and query.from_utc > query.to_utc
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIME_RANGE",
                    message="from_utc must be less than or equal to to_utc.",
                    remediation_hint="Provide a valid UTC date range where from_utc <= to_utc.",
                )
            )
        page = await self._meter_event_repo.list_meter_events(
            query=query.query,
            event_category=query.event_category,
            severity=query.severity,
            status=query.status,
            hes_vendor=query.hes_vendor,
            feeder_id=query.feeder_id,
            transformer_id=query.transformer_id,
            meter_serial=query.meter_serial,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


def _event_to_dict(ev: MeterEvent) -> JsonDict:
    return {
        "id": ev.id,
        "external_event_id": ev.external_event_id,
        "meter_serial": ev.meter_serial,
        "hes_vendor": ev.hes_vendor,
        "event_category": ev.event_category.value,
        "event_type_code": ev.event_type_code,
        "severity": ev.severity.value,
        "status": ev.status.value,
        "service_point_id": ev.service_point_id,
        "transformer_id": ev.transformer_id,
        "feeder_id": ev.feeder_id,
        "details_json": unfreeze_json_mapping(ev.details_json) if ev.details_json else None,
        "escalation_group_workflow_id": ev.escalation_group_workflow_id,
        "detected_at_utc": ev.detected_at_utc.isoformat(),
        "escalated_at_utc": ev.escalated_at_utc.isoformat() if ev.escalated_at_utc else None,
        "resolved_at_utc": ev.resolved_at_utc.isoformat() if ev.resolved_at_utc else None,
    }


async def list_meter_events(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.meter_event_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Meter event repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    qp = req.query_params
    q_res = parse_query_str(qp, "q", max_length=256)
    cat_res = parse_query_enum(qp, "event_category", MeterEventCategory)
    sev_res = parse_query_enum(qp, "severity", MeterEventSeverity)
    stat_res = parse_query_enum(qp, "status", MeterEventStatus)
    vendor_res = parse_query_str(qp, "hes_vendor", max_length=64)
    feeder_res = parse_query_str(qp, "feeder_id", max_length=128)
    xfmr_res = parse_query_str(qp, "transformer_id", max_length=128)
    serial_res = parse_query_str(qp, "meter_serial", max_length=128)
    from_res = parse_query_datetime(qp, "from_utc")
    to_res = parse_query_datetime(qp, "to_utc")
    limit_res = parse_query_int(qp, "limit", default=100, ge=1, le=500)
    offset_res = parse_query_int(qp, "offset", default=0, ge=0)
    for chk in (
        q_res,
        cat_res,
        sev_res,
        stat_res,
        vendor_res,
        feeder_res,
        xfmr_res,
        serial_res,
        from_res,
        to_res,
        limit_res,
        offset_res,
    ):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())

    res = await ListMeterEventsUseCase(meter_event_repo=req.module_state.meter_event_repo).execute(
        ListMeterEventsQuery(
            query=q_res.unwrap(),
            event_category=cat_res.unwrap(),
            severity=sev_res.unwrap(),
            status=stat_res.unwrap(),
            hes_vendor=vendor_res.unwrap(),
            feeder_id=feeder_res.unwrap(),
            transformer_id=xfmr_res.unwrap(),
            meter_serial=serial_res.unwrap(),
            from_utc=from_res.unwrap(),
            to_utc=to_res.unwrap(),
            limit=limit_res.unwrap(),
            offset=offset_res.unwrap(),
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    page = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "items": [_event_to_dict(ev) for ev in page.items],
                "total_count": page.total_count,
            },
        )
    )


__all__ = [
    "ListMeterEventsQuery",
    "ListMeterEventsUseCase",
    "list_meter_events",
]
