"""Multi-utility WorldRuntime composing asset registry, SCD2 topology, physics, causality & checkpoints."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from pathlib import Path

import structlog

from gridtwin.domain.assets import CommsState, MeterBreakerState
from gridtwin.domain.clock import ClockMode, SimulationClock
from gridtwin.domain.entities import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
)
from gridtwin.physics import DeterministicWeatherModel
from gridtwin.world.asset_registry import UtilityAssetRegistry
from gridtwin.world.causality_engine import CausalityEngine
from gridtwin.world.checkpoint import WorldCheckpointStore
from gridtwin.world.topology_store import Scd2TopologyStore
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError

DEFAULT_UTILITY_ID = "default"
logger = structlog.get_logger(__name__)


class WorldRuntime:
    """Single stateful, physics-consistent virtual utility namespace."""

    def __init__(
        self,
        *,
        utility_id: str = DEFAULT_UTILITY_ID,
        scale: FleetScale = DEFAULT_LOCAL_SIMULATOR_SCALE,
        seed: int = DEFAULT_LOCAL_SIMULATOR_SEED,
        clock: SimulationClock | None = None,
        checkpoint_path: Path | None = None,
        asset_registry: UtilityAssetRegistry | None = None,
    ) -> None:
        cleaned_id = utility_id.strip()
        if not cleaned_id:
            raise ValueError("utility_id must be non-empty")
        self._utility_id = cleaned_id
        self._clock = clock or SimulationClock(mode=ClockMode.LIVE_REALTIME)
        self._registry = asset_registry or UtilityAssetRegistry(
            scale=scale,
            seed=seed,
            clock=self._clock,
        )
        self._topology = Scd2TopologyStore()
        self._weather = DeterministicWeatherModel(seed=self._registry.seed)
        self._checkpoint = (
            WorldCheckpointStore(checkpoint_path) if checkpoint_path is not None else None
        )
        self._restoring = False
        self._causality = CausalityEngine(
            registry=self._registry,
            topology=self._topology,
            weather=self._weather,
            clock=self._clock,
            on_mutate=self._persist_checkpoint_if_enabled,
        )
        self._load_checkpoint_if_present()

    @property
    def utility_id(self) -> str:
        return self._utility_id

    @property
    def clock(self) -> SimulationClock:
        return self._clock

    @property
    def registry(self) -> UtilityAssetRegistry:
        return self._registry

    @property
    def topology(self) -> Scd2TopologyStore:
        return self._topology

    @property
    def weather(self) -> DeterministicWeatherModel:
        return self._weather

    @property
    def causality(self) -> CausalityEngine:
        return self._causality

    @property
    def checkpoint_store(self) -> WorldCheckpointStore | None:
        return self._checkpoint

    def _log_checkpoint_err(self, action: str, err: DomainError) -> None:
        logger.warning(
            "gridtwin_checkpoint_io_failed",
            action=action,
            utility_id=self._utility_id,
            error_code=err.code,
            reason=err.message,
        )

    def _persist_checkpoint_if_enabled(self) -> None:
        if self._checkpoint is None or self._restoring:
            return
        save_res = self._checkpoint.save(self.export_checkpoint())
        if save_res.is_err:
            self._log_checkpoint_err("save", save_res.unwrap_err())

    def _load_checkpoint_if_present(self) -> None:
        if self._checkpoint is None:
            return
        load_res = self._checkpoint.load()
        if load_res.is_err:
            self._log_checkpoint_err("load", load_res.unwrap_err())
            return
        state = load_res.unwrap()
        if state is None:
            return
        if (
            state.get("utility_id") == self._utility_id
            and state.get("scale") == self._registry.scale.value
            and state.get("seed") == self._registry.seed
        ):
            try:
                self.restore_checkpoint(state)
            except (KeyError, TypeError, ValueError) as exc:
                logger.warning(
                    "gridtwin_checkpoint_restore_failed",
                    utility_id=self._utility_id,
                    reason=str(exc),
                )
                self._causality.rebuild_from_registry()

    def _clock_dict(self) -> JsonDict:
        snap = self._clock.snapshot()
        return {
            "mode": snap.mode.value,
            "current_utc": snap.current_utc.astimezone(UTC).isoformat(),
            "speed_multiplier": snap.speed_multiplier,
        }

    def export_checkpoint(self) -> JsonDict:
        """Build a complete JSON checkpoint snapshot of this virtual utility."""
        return {
            "utility_id": self._utility_id,
            "scale": self._registry.scale.value,
            "seed": self._registry.seed,
            "clock": self._clock_dict(),
            "topology": self._topology.export_state(),
            "causality": self._causality.export_state(),
        }

    def restore_checkpoint(self, state: JsonDict) -> None:
        """Restore clock, SCD2 topology, and dynamic causality state from a checkpoint snapshot."""
        self._restoring = True
        try:
            raw_clock = state.get("clock")
            if isinstance(raw_clock, dict):
                raw_speed = raw_clock.get("speed_multiplier")
                speed = (
                    float(raw_speed)
                    if isinstance(raw_speed, (int, float)) and not isinstance(raw_speed, bool)
                    else 1.0
                )
                self._clock.configure(
                    mode=ClockMode(str(raw_clock["mode"])),
                    speed_multiplier=speed,
                    set_time_utc=datetime.fromisoformat(str(raw_clock["current_utc"])),
                )
            raw_topo = state.get("topology")
            if isinstance(raw_topo, dict):
                self._topology.restore_state(raw_topo)
            raw_causality = state.get("causality")
            if isinstance(raw_causality, dict):
                self._causality.restore_state(raw_causality)
        finally:
            self._restoring = False

    def reset(self) -> None:
        """Reset asset registry, topology, dynamic causality state, and wipe checkpoint file."""
        self._restoring = True
        try:
            self._registry.reset()
            self._causality.rebuild_from_registry()
            if self._checkpoint is not None:
                clear_res = self._checkpoint.clear()
                if clear_res.is_err:
                    self._log_checkpoint_err("clear", clear_res.unwrap_err())
        finally:
            self._restoring = False

    def overview_snapshot(self, *, timestamp_utc: datetime | None = None) -> JsonDict:
        """Return high-level utility KPIs, clock state, reliability metrics & energy balance."""
        ts = (timestamp_utc or self._clock.now()).astimezone(UTC)
        flow = self._causality.evaluate_grid_power_flow(timestamp_utc=ts)
        meters = self._causality.list_meters()
        return {
            "utility_id": self._utility_id,
            "scale": self._registry.scale.value,
            "seed": self._registry.seed,
            "clock": self._clock_dict(),
            "assets": {
                "substations": len(self._topology.list_substations()),
                "feeders": len(self._topology.list_feeders()),
                "transformers": len(self._topology.list_transformers()),
                "meters_total": len(meters),
                "meters_energized": sum(
                    1 for m in meters if m.breaker_state is MeterBreakerState.CLOSED
                ),
                "meters_open_remote": sum(
                    1 for m in meters if m.breaker_state is MeterBreakerState.OPEN_REMOTE
                ),
                "meters_faulted": sum(
                    1 for m in meters if m.breaker_state is MeterBreakerState.DE_ENERGIZED_FAULT
                ),
                "meters_silent_comms": sum(
                    1 for m in meters if m.comms_state is CommsState.SILENT_DROP
                ),
                "meters_with_theft": sum(1 for m in meters if m.theft_bypass_ratio > 0.0),
            },
            "power_flow": {
                "evaluated_at_utc": flow.timestamp_utc.isoformat(),
                "total_mw": round(flow.total_mw, 4),
                "planted_theft_kwh": round(flow.total_planted_theft_kwh, 6),
                "substations": [s.to_json_dict() for s in flow.substation_flows],
            },
            "reliability": self._causality.reliability_metrics(as_of_utc=ts).to_json_dict(),
        }

    def topology_snapshot(
        self,
        *,
        timestamp_utc: datetime | None = None,
        limit_meters: int = 100,
    ) -> JsonDict:
        """Return live Substation -> Feeder -> Transformer -> Meter hierarchy with live physics."""
        ts = (timestamp_utc or self._clock.now()).astimezone(UTC)
        flow = self._causality.evaluate_grid_power_flow(timestamp_utc=ts)
        tx_flow_by_id = {f.transformer_id: f for f in flow.transformer_flows}
        sub_flow_by_id = {f.substation_id: f for f in flow.substation_flows}
        meter_reading_by_serial = {r.meter_serial: r for r in flow.meter_readings}
        meters = self._causality.list_meters()[: max(1, limit_meters)]

        return {
            "utility_id": self._utility_id,
            "evaluated_at_utc": ts.isoformat(),
            "substations": [
                {
                    **sub.to_json_dict(),
                    "power_flow": sub_flow_by_id[sub.substation_id].to_json_dict(),
                }
                for sub in self._topology.list_substations()
            ],
            "feeders": [f.to_json_dict() for f in self._topology.list_feeders()],
            "transformers": [
                {
                    **tx.to_json_dict(),
                    "power_flow": tx_flow_by_id[tx.transformer_id].to_json_dict(),
                }
                for tx in self._topology.list_transformers()
            ],
            "meters": [
                {
                    **m.to_json_dict(),
                    "reading": meter_reading_by_serial[m.meter_serial].to_json_dict(),
                }
                for m in meters
            ],
        }


class WorldRuntimeManager:
    """Thread-safe manager isolating multiple synthetic utility namespaces by ``utility_id``."""

    def __init__(self, *, default_world: WorldRuntime) -> None:
        self._lock = threading.RLock()
        self._worlds: dict[str, WorldRuntime] = {default_world.utility_id: default_world}
        self._default_id = default_world.utility_id

    @property
    def default_world(self) -> WorldRuntime:
        return self._worlds[self._default_id]

    def list_utility_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._worlds.keys()))

    def get(self, utility_id: str) -> Result[WorldRuntime, DomainError]:
        cleaned = utility_id.strip()
        with self._lock:
            world = self._worlds.get(cleaned)
            if world is None:
                return Result.fail(
                    NotFoundError(
                        code="UTILITY_NAMESPACE_NOT_FOUND",
                        message=f"Unknown utility namespace '{utility_id}'.",
                        remediation_hint=f"Use one of: {', '.join(sorted(self._worlds))}.",
                    )
                )
            return Result.ok(world)

    def create_namespace(
        self,
        utility_id: str,
        *,
        scale: FleetScale = DEFAULT_LOCAL_SIMULATOR_SCALE,
        seed: int = DEFAULT_LOCAL_SIMULATOR_SEED,
        checkpoint_path: Path | None = None,
    ) -> Result[WorldRuntime, DomainError]:
        cleaned = utility_id.strip()
        if not cleaned:
            return Result.fail(
                ValidationError(
                    code="INVALID_UTILITY_ID",
                    message="utility_id must be a non-empty string.",
                    remediation_hint="Provide a non-empty utility namespace identifier.",
                )
            )
        with self._lock:
            if cleaned in self._worlds:
                return Result.fail(
                    ValidationError(
                        code="DUPLICATE_UTILITY_NAMESPACE",
                        message=f"Utility namespace '{cleaned}' already exists.",
                        remediation_hint="Use get() or choose a distinct utility_id.",
                    )
                )
            world = WorldRuntime(
                utility_id=cleaned,
                scale=scale,
                seed=seed,
                clock=self.default_world.clock,
                checkpoint_path=checkpoint_path,
            )
            self._worlds[cleaned] = world
            return Result.ok(world)

    def reset_all(self) -> None:
        with self._lock:
            for world in self._worlds.values():
                world.reset()


__all__ = [
    "DEFAULT_UTILITY_ID",
    "WorldRuntime",
    "WorldRuntimeManager",
]
