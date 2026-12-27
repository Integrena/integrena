"""Exact IEEE 1366 SAIDI, SAIFI, and CAIDI reliability calculator for GridTwin."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from gridtwin.domain.assets import OutageIncidentRecord
from gridtwin.domain.telemetry import ReliabilityMetrics


def compute_ieee_1366_metrics(
    outages: Sequence[OutageIncidentRecord],
    *,
    total_customers: int,
    as_of_utc: datetime | None = None,
    include_major_events: bool = True,
) -> ReliabilityMetrics:
    """Compute exact IEEE 1366 SAIDI, SAIFI, and CAIDI over recorded outage incidents."""
    if isinstance(total_customers, bool) or total_customers < 1:
        raise ValueError(f"total_customers must be an int >= 1, got {total_customers!r}")

    total_cmi = 0.0
    total_ci = 0
    major_event_outages = 0

    for outage in outages:
        if outage.is_major_event:
            major_event_outages += 1
            if not include_major_events:
                continue
        affected = len(outage.affected_meter_serials)
        if affected == 0:
            continue
        duration_min = outage.duration_minutes(as_of_utc=as_of_utc)
        total_ci += affected
        total_cmi += affected * duration_min

    saidi = total_cmi / float(total_customers)
    saifi = total_ci / float(total_customers)
    caidi = (saidi / saifi) if saifi > 0.0 else 0.0

    return ReliabilityMetrics(
        total_customers=total_customers,
        total_customer_minutes_interrupted=total_cmi,
        total_customer_interruptions=total_ci,
        saidi_minutes=saidi,
        saifi_count=saifi,
        caidi_minutes=caidi,
        major_event_outages=major_event_outages,
    )


__all__ = ["compute_ieee_1366_metrics"]
