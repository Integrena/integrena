"""Open/Closed ComponentSimulatorRegistry orchestrating all independent utility app simulators."""

from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import FastAPI

from gridtwin.backfill import BackfillService
from gridtwin.chaos import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
)
from gridtwin.domain.clock import ClockMode, SimulationClock
from gridtwin.domain.ports import FileDropPort, TraceCorrelationSummary
from gridtwin.scenarios import ScenarioEngine
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.file_drop import InMemoryFileDrop
from gridtwin.systems.common.ports import UtilitySimulatorComponentPort
from gridtwin.world import (
    UtilityAssetRegistry,
    WorldRuntime,
    WorldRuntimeManager,
)
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError


@dataclass(frozen=True)
class RegisteredComponent:
    """Binding of one UtilitySimulatorComponentPort and its isolated FastAPI ASGI app."""

    component: UtilitySimulatorComponentPort
    app: FastAPI


@dataclass(frozen=True)
class ReconciliationReport:
    """Lane-specific zero-loss and idempotency scorecard across every registered utility simulator."""

    components: tuple[ComponentStatusSnapshot, ...]
    outages_emitted: int
    oms_outages_received: int
    bronze_drops_total: int
    mdm_batches_received: int
    webhooks_delivered: int
    discovery_records_served: int
    total_duplicate_attempts: int
    total_emit_errors: int
    max_detection_latency_ms: float
    zero_duplicates_verified: bool
    healthy_reconciliation: bool
    correlation: TraceCorrelationSummary | None = None

    def to_json_dict(self) -> JsonDict:
        payload: JsonDict = {
            "lanes": {
                "outages_emitted": self.outages_emitted,
                "oms_outages_received": self.oms_outages_received,
                "bronze_drops_total": self.bronze_drops_total,
                "mdm_batches_received": self.mdm_batches_received,
                "webhooks_delivered": self.webhooks_delivered,
                "discovery_records_served": self.discovery_records_served,
            },
            "total_duplicate_attempts": self.total_duplicate_attempts,
            "total_emit_errors": self.total_emit_errors,
            "max_detection_latency_ms": round(self.max_detection_latency_ms, 3),
            "zero_duplicates_verified": self.zero_duplicates_verified,
            "healthy_reconciliation": self.healthy_reconciliation,
            "components": [snap.to_json_dict() for snap in self.components],
        }
        if self.correlation is not None:
            payload["correlation"] = self.correlation.to_json_dict()
        return payload


class ComponentSimulatorRegistry:
    """Open/Closed registry managing isolated utility app simulators and reconciliation telemetry."""

    def __init__(
        self,
        *,
        asset_registry: UtilityAssetRegistry,
        clock: SimulationClock | None = None,
        world: WorldRuntime | None = None,
        correlation_tracker: CorrelationTracker | None = None,
        file_drop: FileDropPort | None = None,
    ) -> None:
        self._clock = clock or (
            world.clock if world is not None else SimulationClock(mode=ClockMode.LIVE_REALTIME)
        )
        self._world = world or WorldRuntime(
            asset_registry=asset_registry,
            clock=self._clock,
        )
        self._world_manager = WorldRuntimeManager(default_world=self._world)
        self._asset_registry = self._world.registry
        self._correlation_tracker = correlation_tracker or CorrelationTracker()
        self._scenario_engine = ScenarioEngine(
            world_manager=self._world_manager,
            configurator=self,
        )
        self._backfill_service = BackfillService(
            world_manager=self._world_manager,
            file_drop=file_drop or InMemoryFileDrop(),
        )
        self._lock = threading.RLock()
        self._entries: dict[str, RegisteredComponent] = {}

    @property
    def asset_registry(self) -> UtilityAssetRegistry:
        return self._asset_registry

    @property
    def world(self) -> WorldRuntime:
        return self._world

    @property
    def world_manager(self) -> WorldRuntimeManager:
        return self._world_manager

    @property
    def correlation_tracker(self) -> CorrelationTracker:
        return self._correlation_tracker

    @property
    def scenario_engine(self) -> ScenarioEngine:
        return self._scenario_engine

    @property
    def backfill_service(self) -> BackfillService:
        return self._backfill_service

    @property
    def clock(self) -> SimulationClock:
        return self._clock

    def register(
        self,
        component: UtilitySimulatorComponentPort,
        app: FastAPI,
    ) -> Result[None, DomainError]:
        with self._lock:
            if component.component_id in self._entries:
                return Result.fail(
                    ValidationError(
                        code="DUPLICATE_SIMULATOR_COMPONENT",
                        message=f"Simulator component '{component.component_id}' is already registered.",
                        remediation_hint="Use unique component_id values per utility app simulator.",
                    )
                )
            self._entries[component.component_id] = RegisteredComponent(
                component=component,
                app=app,
            )
            return Result.ok(None)

    def entries(self) -> tuple[RegisteredComponent, ...]:
        with self._lock:
            return tuple(self._entries.values())

    def component_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._entries.keys())

    def get(self, component_id: str) -> Result[RegisteredComponent, DomainError]:
        with self._lock:
            entry = self._entries.get(component_id)
            if entry is None:
                return Result.fail(
                    NotFoundError(
                        code="SIMULATOR_COMPONENT_NOT_FOUND",
                        message=f"Unknown simulator component '{component_id}'.",
                        remediation_hint=(
                            f"Use one of: {', '.join(sorted(self._entries.keys()))}."
                        ),
                    )
                )
            return Result.ok(entry)

    def list_snapshots(self) -> tuple[ComponentStatusSnapshot, ...]:
        with self._lock:
            return tuple(entry.component.get_status() for entry in self._entries.values())

    def configure_component(
        self,
        component_id: str,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        entry_res = self.get(component_id)
        if entry_res.is_err:
            return Result.fail(entry_res.unwrap_err())
        return entry_res.unwrap().component.configure(update)

    def bulk_configure(
        self,
        updates: Mapping[str, ComponentModeUpdate],
    ) -> Result[tuple[ComponentStatusSnapshot, ...], DomainError]:
        """Atomically validate all target component IDs & updates before applying any mutation."""
        if not updates:
            return Result.fail(
                ValidationError(
                    code="EMPTY_BULK_UPDATE",
                    message="bulk_configure requires at least one component update.",
                    remediation_hint="Provide a non-empty mapping of component_id -> ComponentModeUpdate.",
                )
            )
        with self._lock:
            validated: list[tuple[UtilitySimulatorComponentPort, ComponentModeUpdate]] = []
            for comp_id, upd in updates.items():
                entry_res = self.get(comp_id)
                if entry_res.is_err:
                    return Result.fail(entry_res.unwrap_err())
                comp = entry_res.unwrap().component
                cur = comp.get_status()
                check = upd.resolve_modes(
                    current_load=cur.load_profile,
                    current_health=cur.health_profile,
                )
                if check.is_err:
                    return Result.fail(check.unwrap_err())
                validated.append((comp, upd))

            snapshots: list[ComponentStatusSnapshot] = []
            for comp, upd in validated:
                res = comp.configure(upd)
                if res.is_err:
                    return Result.fail(res.unwrap_err())
                snapshots.append(res.unwrap())
            return Result.ok(tuple(snapshots))

    async def tick_component(
        self,
        component_id: str,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ComponentTickResult, DomainError]:
        entry_res = self.get(component_id)
        if entry_res.is_err:
            return Result.fail(entry_res.unwrap_err())
        ts = (now_utc or self._clock.now()).astimezone(UTC)
        return await entry_res.unwrap().component.emit_tick(now_utc=ts)

    def reconcile(self) -> ReconciliationReport:
        snapshots = self.list_snapshots()
        outages_emitted = sum(s.outages_emitted for s in snapshots)
        oms_outages_received = sum(s.oms_outages_received for s in snapshots)
        bronze_drops = sum(s.bronze_drops_total for s in snapshots)
        mdm_batches = sum(s.mdm_batches_received for s in snapshots)
        webhooks = sum(s.webhooks_delivered for s in snapshots)
        discovery = sum(s.discovery_records_served for s in snapshots)
        total_dups = sum(s.duplicate_attempts for s in snapshots)
        total_errors = sum(s.emit_errors for s in snapshots)
        max_latency = max((s.max_detection_latency_ms for s in snapshots), default=0.0)
        outage_lane_balanced = outages_emitted == oms_outages_received
        return ReconciliationReport(
            components=snapshots,
            outages_emitted=outages_emitted,
            oms_outages_received=oms_outages_received,
            bronze_drops_total=bronze_drops,
            mdm_batches_received=mdm_batches,
            webhooks_delivered=webhooks,
            discovery_records_served=discovery,
            total_duplicate_attempts=total_dups,
            total_emit_errors=total_errors,
            max_detection_latency_ms=max_latency,
            zero_duplicates_verified=total_dups == 0,
            healthy_reconciliation=(total_dups == 0 and total_errors == 0 and outage_lane_balanced),
            correlation=self._correlation_tracker.summarize(),
        )

    def reset_all(self) -> None:
        with self._lock:
            self._world_manager.reset_all()
            self._correlation_tracker.reset()
            self._scenario_engine.reset()
            self._backfill_service.reset()
            for entry in self._entries.values():
                entry.component.reset()


__all__ = [
    "ComponentSimulatorRegistry",
    "ReconciliationReport",
    "RegisteredComponent",
]
