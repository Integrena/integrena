"""Closed-loop causality engine synchronizing topology, meters, billing, physics, and outages."""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from gridtwin.domain.assets import (
    BillingAccountState,
    CommsState,
    MeterBreakerState,
    MeterDynamicState,
    OutageAssetType,
    OutageIncidentRecord,
)
from gridtwin.domain.telemetry import IntervalReadingPoint, ReliabilityMetrics
from gridtwin.domain.topology import Scd2TopologyEdge
from gridtwin.physics import DeterministicWeatherModel, compute_ieee_1366_metrics
from gridtwin.world.asset_mutators import (
    apply_clear_payment,
    apply_meter_breaker,
    apply_meter_comms,
    apply_meter_theft,
    meter_not_found,
)
from gridtwin.world.asset_registry import UtilityAssetRegistry
from gridtwin.world.dynamic_state_helpers import (
    build_initial_dynamic_state,
    restore_topology_asset,
    trip_topology_asset,
)
from gridtwin.world.power_flow_evaluator import (
    GridPowerFlowSnapshot,
    evaluate_grid_power_flow,
    evaluate_single_meter_reading,
)
from gridtwin.world.state_codec import deserialize_causality_state, serialize_causality_state
from gridtwin.world.topology_store import Scd2TopologyStore
from seedwork import DomainError, JsonDict, Result, ValidationError


class CausalityEngine:
    """Stateful closed-loop utility engine synchronizing electrical, comms, billing & GIS mutations."""

    def __init__(
        self,
        *,
        registry: UtilityAssetRegistry,
        topology: Scd2TopologyStore,
        weather: DeterministicWeatherModel,
        clock: Callable[[], datetime],
        on_mutate: Callable[[], None] | None = None,
    ) -> None:
        self._registry = registry
        self._topology = topology
        self._weather = weather
        self._clock = clock
        self._on_mutate = on_mutate
        self._lock = threading.RLock()
        self._meters: dict[str, MeterDynamicState] = {}
        self._billing: dict[str, BillingAccountState] = {}
        self._outages: list[OutageIncidentRecord] = []
        self._outage_seq = 0
        self.rebuild_from_registry()

    def _notify_mutated(self) -> None:
        if self._on_mutate is not None:
            self._on_mutate()

    def rebuild_from_registry(self) -> None:
        with self._lock:
            self._meters, self._billing = build_initial_dynamic_state(
                self._registry, self._topology
            )
            self._outages.clear()
            self._outage_seq = 0

    def get_meter(self, meter_serial: str) -> MeterDynamicState | None:
        with self._lock:
            return self._meters.get(meter_serial.strip())

    def list_meters(self) -> tuple[MeterDynamicState, ...]:
        with self._lock:
            return tuple(self._meters.values())

    def get_billing_account(self, account_number: str) -> BillingAccountState | None:
        with self._lock:
            return self._billing.get(account_number.strip())

    def list_outages(self) -> tuple[OutageIncidentRecord, ...]:
        with self._lock:
            return tuple(self._outages)

    def set_meter_breaker(
        self,
        meter_serial: str,
        breaker_state: MeterBreakerState,
        *,
        now_utc: datetime | None = None,
    ) -> Result[MeterDynamicState, DomainError]:
        ts = (now_utc or self._clock()).astimezone(UTC)
        with self._lock:
            res = apply_meter_breaker(self._meters, self._registry, meter_serial, breaker_state, ts)
        if res.is_ok:
            self._notify_mutated()
        return res

    def set_meter_comms(
        self,
        meter_serials: Sequence[str],
        comms_state: CommsState,
    ) -> Result[tuple[MeterDynamicState, ...], DomainError]:
        with self._lock:
            res = apply_meter_comms(self._meters, meter_serials, comms_state)
        if res.is_ok:
            self._notify_mutated()
        return res

    def set_meter_theft(
        self,
        meter_serial: str,
        theft_bypass_ratio: float,
    ) -> Result[MeterDynamicState, DomainError]:
        with self._lock:
            res = apply_meter_theft(self._meters, meter_serial, theft_bypass_ratio)
        if res.is_ok:
            self._notify_mutated()
        return res

    def _trip(
        self,
        asset_type: OutageAssetType,
        asset_id: str,
        root_cause_code: str,
        is_major_event: bool,
        now_utc: datetime | None,
    ) -> Result[OutageIncidentRecord, DomainError]:
        ts = (now_utc or self._clock()).astimezone(UTC)
        with self._lock:
            res = trip_topology_asset(
                meters=self._meters,
                topology=self._topology,
                outages=self._outages,
                outage_seq=self._outage_seq + 1,
                asset_type=asset_type,
                asset_id=asset_id,
                root_cause_code=root_cause_code,
                is_major_event=is_major_event,
                ts=ts,
            )
            if res.is_ok:
                self._outage_seq += 1
        if res.is_ok:
            self._notify_mutated()
        return res

    def _restore(
        self,
        asset_type: OutageAssetType,
        asset_id: str,
        now_utc: datetime | None,
    ) -> Result[OutageIncidentRecord | None, DomainError]:
        ts = (now_utc or self._clock()).astimezone(UTC)
        with self._lock:
            res = restore_topology_asset(
                meters=self._meters,
                topology=self._topology,
                outages=self._outages,
                asset_type=asset_type,
                asset_id=asset_id,
                ts=ts,
            )
        if res.is_ok:
            self._notify_mutated()
        return res

    def trip_transformer(
        self,
        transformer_id: str,
        *,
        root_cause_code: str = "TRANSFORMER_THERMAL_TRIP",
        is_major_event: bool = False,
        now_utc: datetime | None = None,
    ) -> Result[OutageIncidentRecord, DomainError]:
        return self._trip(
            OutageAssetType.TRANSFORMER, transformer_id, root_cause_code, is_major_event, now_utc
        )

    def restore_transformer(
        self, transformer_id: str, *, now_utc: datetime | None = None
    ) -> Result[OutageIncidentRecord | None, DomainError]:
        return self._restore(OutageAssetType.TRANSFORMER, transformer_id, now_utc)

    def trip_feeder(
        self,
        feeder_id: str,
        *,
        root_cause_code: str = "FEEDER_BREAKER_TRIP",
        is_major_event: bool = False,
        now_utc: datetime | None = None,
    ) -> Result[OutageIncidentRecord, DomainError]:
        return self._trip(
            OutageAssetType.FEEDER, feeder_id, root_cause_code, is_major_event, now_utc
        )

    def restore_feeder(
        self, feeder_id: str, *, now_utc: datetime | None = None
    ) -> Result[OutageIncidentRecord | None, DomainError]:
        return self._restore(OutageAssetType.FEEDER, feeder_id, now_utc)

    def clear_account_payment(
        self, account_number: str, *, now_utc: datetime | None = None
    ) -> BillingAccountState:
        ts = (now_utc or self._clock()).astimezone(UTC)
        with self._lock:
            updated = apply_clear_payment(self._billing, account_number, ts)
        self._notify_mutated()
        return updated

    def set_billing_account(self, account: BillingAccountState) -> BillingAccountState:
        with self._lock:
            self._billing[account.account_number] = account
        self._notify_mutated()
        return account

    def retie_service_point(
        self,
        service_point_code: str,
        *,
        substation_id: str,
        feeder_id: str,
        transformer_id: str,
        phase_configuration: str = "A",
        effective_at_utc: datetime | None = None,
    ) -> Result[Scd2TopologyEdge, DomainError]:
        if effective_at_utc is not None and (
            effective_at_utc.tzinfo is None or effective_at_utc.utcoffset() is None
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_EFFECTIVE_TIMESTAMP",
                    message="effective_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC datetime.",
                )
            )
        ts = (effective_at_utc or self._clock()).astimezone(UTC)
        edge_res = self._topology.retie_service_point(
            service_point_code,
            substation_id=substation_id,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            phase_configuration=phase_configuration,
            effective_at_utc=ts,
        )
        if edge_res.is_err:
            return edge_res
        rec: JsonDict = {
            "service_point_code": service_point_code,
            "substation_id": substation_id,
            "feeder_id": feeder_id,
            "transformer_id": transformer_id,
            "phase_configuration": phase_configuration,
        }
        mut_res = self._registry.record_mutation("GridTopology", rec, recorded_at_utc=ts)
        if mut_res.is_err:
            return Result.fail(mut_res.unwrap_err())
        self._notify_mutated()
        return edge_res

    def sample_meter_reading(
        self,
        meter_serial: str,
        *,
        timestamp_utc: datetime | None = None,
        interval_minutes: int = 15,
    ) -> Result[IntervalReadingPoint, DomainError]:
        ts = (timestamp_utc or self._clock()).astimezone(UTC)
        with self._lock:
            meter = self._meters.get(meter_serial.strip())
            if meter is None:
                return Result.fail(meter_not_found(meter_serial))
        return Result.ok(
            evaluate_single_meter_reading(
                meter=meter,
                topology=self._topology,
                weather_model=self._weather,
                timestamp_utc=ts,
                interval_minutes=interval_minutes,
            )
        )

    def evaluate_grid_power_flow(
        self, *, timestamp_utc: datetime | None = None, interval_minutes: int = 15
    ) -> GridPowerFlowSnapshot:
        ts = (timestamp_utc or self._clock()).astimezone(UTC)
        with self._lock:
            meters = tuple(self._meters.values())
        return evaluate_grid_power_flow(
            meters=meters,
            topology=self._topology,
            weather_model=self._weather,
            timestamp_utc=ts,
            interval_minutes=interval_minutes,
        )

    def reliability_metrics(
        self, *, as_of_utc: datetime | None = None, include_major_events: bool = True
    ) -> ReliabilityMetrics:
        ts = (as_of_utc or self._clock()).astimezone(UTC)
        with self._lock:
            total_customers, outages = max(1, len(self._meters)), tuple(self._outages)
        return compute_ieee_1366_metrics(
            outages,
            total_customers=total_customers,
            as_of_utc=ts,
            include_major_events=include_major_events,
        )

    def export_state(self) -> JsonDict:
        with self._lock:
            return serialize_causality_state(
                meters=self._meters,
                billing=self._billing,
                outages=self._outages,
                outage_seq=self._outage_seq,
            )

    def restore_state(self, payload: JsonDict) -> None:
        meters, billing, outages, outage_seq = deserialize_causality_state(payload)
        with self._lock:
            self._meters.update(meters)
            self._billing.update(billing)
            self._outages = outages
            if outage_seq is not None:
                self._outage_seq = outage_seq


__all__ = ["CausalityEngine", "GridPowerFlowSnapshot"]
