"""Kirchhoff-consistent grid power-flow evaluator over Scd2TopologyStore & MeterDynamicState."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from gridtwin.domain.assets import MeterDynamicState
from gridtwin.domain.telemetry import (
    IntervalReadingPoint,
    SubstationPowerFlowPoint,
    TransformerPowerFlowPoint,
)
from gridtwin.physics import (
    DeterministicWeatherModel,
    compute_meter_interval,
    reconcile_substation_power_flow,
    reconcile_transformer_power_flow,
)
from gridtwin.world.topology_store import Scd2TopologyStore


@dataclass(frozen=True)
class GridPowerFlowSnapshot:
    """Full Kirchhoff-reconciled grid power-flow snapshot across meters, transformers & substations."""

    timestamp_utc: datetime
    interval_minutes: int
    meter_readings: tuple[IntervalReadingPoint, ...]
    transformer_flows: tuple[TransformerPowerFlowPoint, ...]
    substation_flows: tuple[SubstationPowerFlowPoint, ...]

    @property
    def total_mw(self) -> float:
        return sum(sub.total_mw for sub in self.substation_flows)

    @property
    def total_planted_theft_kwh(self) -> float:
        return sum(sub.planted_theft_kwh for sub in self.substation_flows)


def evaluate_single_meter_reading(
    *,
    meter: MeterDynamicState,
    topology: Scd2TopologyStore,
    weather_model: DeterministicWeatherModel,
    timestamp_utc: datetime,
    interval_minutes: int = 15,
) -> IntervalReadingPoint:
    """Evaluate a single meter's physics-consistent reading given current upstream topology."""
    ts = timestamp_utc.astimezone(UTC)
    fdr_ok, tx_ok = topology.is_service_point_energized(meter.service_point_code)
    edge = topology.current_edge(meter.service_point_code)
    zone = f"ZONE-{edge.substation_id}" if edge is not None else "ZONE-NORTH"
    weather = weather_model.observe(ts, weather_zone=zone)
    return compute_meter_interval(
        meter,
        ts,
        weather,
        feeder_energized=fdr_ok,
        transformer_energized=tx_ok,
        interval_minutes=interval_minutes,
    )


def evaluate_grid_power_flow(
    *,
    meters: Sequence[MeterDynamicState],
    topology: Scd2TopologyStore,
    weather_model: DeterministicWeatherModel,
    timestamp_utc: datetime,
    interval_minutes: int = 15,
) -> GridPowerFlowSnapshot:
    """Evaluate Kirchhoff-reconciled power flow across every meter, transformer, and substation."""
    ts = timestamp_utc.astimezone(UTC)
    transformers = topology.list_transformers()
    substations = topology.list_substations()

    weather_ambient_by_sub: dict[str, float] = {}
    readings_by_tx: dict[str, list[IntervalReadingPoint]] = {
        tx.transformer_id: [] for tx in transformers
    }
    all_readings: list[IntervalReadingPoint] = []

    for meter in meters:
        edge = topology.current_edge(meter.service_point_code)
        sub_id = edge.substation_id if edge is not None else "SUB-NORTH-01"
        weather = weather_model.observe(ts, weather_zone=f"ZONE-{sub_id}")
        weather_ambient_by_sub[sub_id] = weather.ambient_temp_c
        fdr_ok, tx_ok = topology.is_service_point_energized(meter.service_point_code)
        pt = compute_meter_interval(
            meter,
            ts,
            weather,
            feeder_energized=fdr_ok,
            transformer_energized=tx_ok,
            interval_minutes=interval_minutes,
        )
        all_readings.append(pt)
        if edge is not None and edge.transformer_id in readings_by_tx:
            readings_by_tx[edge.transformer_id].append(pt)

    tx_flows_by_sub: dict[str, list[TransformerPowerFlowPoint]] = {
        sub.substation_id: [] for sub in substations
    }
    tx_flows: list[TransformerPowerFlowPoint] = []
    for tx in transformers:
        ambient_c = weather_ambient_by_sub.get(tx.substation_id, 22.0)
        tx_flow = reconcile_transformer_power_flow(
            tx,
            readings_by_tx.get(tx.transformer_id, ()),
            timestamp_utc=ts,
            ambient_temp_c=ambient_c,
            interval_minutes=interval_minutes,
        )
        tx_flows.append(tx_flow)
        if tx.substation_id in tx_flows_by_sub:
            tx_flows_by_sub[tx.substation_id].append(tx_flow)

    sub_flows = [
        reconcile_substation_power_flow(
            sub,
            tx_flows_by_sub.get(sub.substation_id, ()),
            timestamp_utc=ts,
            interval_minutes=interval_minutes,
        )
        for sub in substations
    ]

    return GridPowerFlowSnapshot(
        timestamp_utc=ts,
        interval_minutes=interval_minutes,
        meter_readings=tuple(all_readings),
        transformer_flows=tuple(tx_flows),
        substation_flows=tuple(sub_flows),
    )


__all__ = [
    "GridPowerFlowSnapshot",
    "evaluate_grid_power_flow",
    "evaluate_single_meter_reading",
]
