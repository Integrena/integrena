"""Pure validation & transition helpers for meter breaker, comms, theft & billing mutations."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime

from gridtwin.domain.assets import (
    BillingAccountState,
    CommsState,
    MeterBreakerState,
    MeterDynamicState,
)
from gridtwin.world.asset_registry import UtilityAssetRegistry
from seedwork import DomainError, NotFoundError, Result, ValidationError

_BREAKER_LIFECYCLE: dict[MeterBreakerState, str] = {
    MeterBreakerState.CLOSED: "ENERGIZED",
    MeterBreakerState.OPEN_REMOTE: "DISCONNECTED",
    MeterBreakerState.DE_ENERGIZED_FAULT: "DE_ENERGIZED_FAULT",
}


def meter_not_found(meter_serial: str) -> NotFoundError:
    return NotFoundError(
        code="METER_NOT_FOUND",
        message=f"Unknown meter_serial '{meter_serial}'.",
        remediation_hint="Query GET /twin/topology to inspect valid meter serials.",
    )


def apply_meter_breaker(
    meters: dict[str, MeterDynamicState],
    registry: UtilityAssetRegistry,
    meter_serial: str,
    breaker_state: MeterBreakerState,
    ts: datetime,
) -> Result[MeterDynamicState, DomainError]:
    meter = meters.get(meter_serial.strip())
    if meter is None:
        return Result.fail(meter_not_found(meter_serial))
    updated = replace(meter, breaker_state=breaker_state)
    meters[updated.meter_serial] = updated
    registry.update_meter_lifecycle(
        updated.meter_serial,
        lifecycle_status=_BREAKER_LIFECYCLE[breaker_state],
        recorded_at_utc=ts,
    )
    return Result.ok(updated)


def apply_meter_comms(
    meters: dict[str, MeterDynamicState],
    meter_serials: Sequence[str],
    comms_state: CommsState,
) -> Result[tuple[MeterDynamicState, ...], DomainError]:
    updated_list: list[MeterDynamicState] = []
    for raw_serial in meter_serials:
        meter = meters.get(raw_serial.strip())
        if meter is None:
            return Result.fail(meter_not_found(raw_serial))
        updated_list.append(replace(meter, comms_state=comms_state))
    for updated in updated_list:
        meters[updated.meter_serial] = updated
    return Result.ok(tuple(updated_list))


def apply_meter_theft(
    meters: dict[str, MeterDynamicState],
    meter_serial: str,
    theft_bypass_ratio: float,
) -> Result[MeterDynamicState, DomainError]:
    if (
        isinstance(theft_bypass_ratio, bool)
        or not math.isfinite(theft_bypass_ratio)
        or not (0.0 <= theft_bypass_ratio <= 0.95)
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_THEFT_RATIO",
                message=f"theft_bypass_ratio must be finite in [0.0, 0.95], got {theft_bypass_ratio!r}.",
                remediation_hint="Provide a float between 0.0 and 0.95.",
            )
        )
    meter = meters.get(meter_serial.strip())
    if meter is None:
        return Result.fail(meter_not_found(meter_serial))
    updated = replace(meter, theft_bypass_ratio=float(theft_bypass_ratio))
    meters[updated.meter_serial] = updated
    return Result.ok(updated)


def apply_clear_payment(
    billing: dict[str, BillingAccountState],
    account_number: str,
    ts: datetime,
) -> BillingAccountState:
    cleaned = account_number.strip()
    existing = billing.get(cleaned) or BillingAccountState(account_number=cleaned)
    updated = replace(existing, arrears_usd=0.0, is_paid_in_full=True, last_payment_utc=ts)
    billing[cleaned] = updated
    return updated


__all__ = [
    "apply_clear_payment",
    "apply_meter_breaker",
    "apply_meter_comms",
    "apply_meter_theft",
    "meter_not_found",
]
