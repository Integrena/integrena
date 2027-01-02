"""Streaming physics-consistent historical AMI backfill generator emitting authentic vendor Bronze CSV."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from energy.domain.models import ProfileType
from gridtwin.domain.assets import MeterDynamicState
from gridtwin.domain.scenario_contracts import BackfillRequest
from gridtwin.domain.telemetry import WeatherPoint
from gridtwin.physics import compute_meter_interval
from gridtwin.world import WorldRuntime

_CMEP_HEADER = (
    "meter_serial,service_point_id,reading_timestamp,interval_minutes,"
    "kwh_delivered,kwh_received,voltage_avg,quality_flag,unit,profile_type\n"
)


@dataclass(frozen=True)
class BackfillChunkPayload:
    """One bounded memory chunk of authentic CMEP CSV bytes with exact Kirchhoff totals."""

    chunk_index: int
    csv_bytes: bytes
    row_count: int
    true_kwh_sum: float
    reported_kwh_sum: float
    planted_theft_kwh_sum: float


def select_backfill_meters(
    world: WorldRuntime,
    *,
    max_meters: int | None,
) -> tuple[MeterDynamicState, ...]:
    """Select deterministic meter slice for a backfill run."""
    meters = world.causality.list_meters()
    if max_meters is None:
        return meters
    return meters[:max_meters]


def iter_backfill_csv_chunks(
    *,
    world: WorldRuntime,
    request: BackfillRequest,
    meters: Sequence[MeterDynamicState],
    start_utc: datetime,
) -> Generator[BackfillChunkPayload]:
    """Stream physics-consistent Landis+Gyr CMEP CSV chunks with O(chunk_rows) bounded memory."""
    if not meters:
        return

    step = timedelta(minutes=request.interval_minutes)
    intervals_per_day = (24 * 60) // request.interval_minutes
    total_intervals = request.days * intervals_per_day
    current_utc = start_utc.astimezone(UTC)

    lines: list[str] = [_CMEP_HEADER]
    row_count = 0
    chunk_idx = 0
    true_sum = 0.0
    reported_sum = 0.0
    theft_sum = 0.0
    poison_remaining = request.inject_poison_rows

    def _flush() -> BackfillChunkPayload:
        nonlocal lines, row_count, chunk_idx, true_sum, reported_sum, theft_sum
        chunk_idx += 1
        payload = BackfillChunkPayload(
            chunk_index=chunk_idx,
            csv_bytes="".join(lines).encode("utf-8"),
            row_count=row_count,
            true_kwh_sum=true_sum,
            reported_kwh_sum=reported_sum,
            planted_theft_kwh_sum=theft_sum,
        )
        lines = [_CMEP_HEADER]
        row_count = 0
        true_sum = 0.0
        reported_sum = 0.0
        theft_sum = 0.0
        return payload

    for _ in range(total_intervals):
        weather_cache: dict[str, WeatherPoint] = {}
        for meter in meters:
            edge = world.topology.edge_at(meter.service_point_code, current_utc) or (
                world.topology.current_edge(meter.service_point_code)
            )
            sub_id = edge.substation_id if edge is not None else "SUB-NORTH-01"
            weather = weather_cache.get(sub_id)
            if weather is None:
                weather = world.weather.observe(current_utc, weather_zone=f"ZONE-{sub_id}")
                weather_cache[sub_id] = weather
            if edge is not None:
                feeder = world.topology.get_feeder(edge.feeder_id)
                tx = world.topology.get_transformer(edge.transformer_id)
                fdr_ok = feeder.is_energized if feeder is not None else True
                tx_ok = tx.is_energized if tx is not None else True
            else:
                fdr_ok, tx_ok = True, True

            pt = compute_meter_interval(
                meter,
                current_utc,
                weather,
                feeder_energized=fdr_ok,
                transformer_energized=tx_ok,
                interval_minutes=request.interval_minutes,
            )
            true_sum += pt.kwh_true
            reported_sum += pt.kwh_primary_reported
            theft_sum += pt.kwh_true - pt.kwh_primary_reported

            if pt.is_missing and not request.include_late_arrivals:
                continue

            if pt.kwh_secondary_raw < 0.0:
                delivered_str = "0.000000"
                received_str = f"{abs(pt.kwh_secondary_raw):.6f}"
            else:
                delivered_str = f"{pt.kwh_secondary_raw:.6f}"
                received_str = ""

            quality = "ESTIMATED" if pt.is_missing else "VALIDATED"
            lines.append(
                f"{meter.meter_serial},{meter.service_point_code},{pt.local_timestamp_iso},"
                f"{request.interval_minutes},{delivered_str},{received_str},"
                f"{pt.voltage_v:.2f},{quality},kWh,{ProfileType.INTERVAL_LOAD.value}\n"
            )
            row_count += 1
            if row_count >= request.chunk_rows:
                yield _flush()

            if poison_remaining > 0 and not meter.is_solar_bidirectional:
                lines.append(
                    f"{meter.meter_serial},{meter.service_point_code},{pt.local_timestamp_iso},"
                    f"{request.interval_minutes},-4.250000,,"
                    f"{pt.voltage_v:.2f},VALIDATED,kWh,{ProfileType.INTERVAL_LOAD.value}\n"
                )
                row_count += 1
                poison_remaining -= 1
                if row_count >= request.chunk_rows:
                    yield _flush()

        current_utc = current_utc + step

    if row_count > 0:
        yield _flush()


__all__ = [
    "BackfillChunkPayload",
    "iter_backfill_csv_chunks",
    "select_backfill_meters",
]
