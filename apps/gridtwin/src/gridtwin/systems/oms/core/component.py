"""Independent OMS Core utility simulator component lifecycle adapter."""

from __future__ import annotations

import threading
from collections.abc import Callable
from datetime import UTC, datetime

from fastapi import FastAPI

from gridtwin.chaos import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
    UtilityComponentKind,
    resolve_default_profile,
    resolve_updated_profile,
)
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.oms.core.app import (
    OmsCoreSimulatorState,
    create_oms_core_simulator_app,
)
from seedwork import DomainError, Result


class CoreOmsComponent:
    """Independent OMS Core utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        correlation_tracker: CorrelationTracker | None = None,
        clock: Callable[[], datetime] | None = None,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 501,
    ) -> None:
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.OMS,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._last_tick_at_utc: datetime | None = None
        app, state = create_oms_core_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            correlation_tracker=correlation_tracker,
            clock=clock,
        )
        self._app = app
        self._state = state

    @property
    def component_id(self) -> str:
        return "oms_core"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.OMS

    @property
    def mount_path(self) -> str:
        return "/oms/core"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> OmsCoreSimulatorState:
        return self._state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            last_tick = self._last_tick_at_utc
        return ComponentStatusSnapshot(
            component_id=self.component_id,
            kind=self.kind,
            mount_path=self.mount_path,
            load_profile=profile.load_profile,
            health_profile=profile.health_profile,
            events_per_minute=profile.events_per_minute,
            batch_size=profile.batch_size,
            page_size=profile.page_size,
            emitted_total=0,
            received_total=self._state.total_oms_outages_received,
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=0,
            max_detection_latency_ms=self._state.max_detection_latency_ms,
            last_tick_at_utc=last_tick,
            oms_outages_received=self._state.total_oms_outages_received,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.OMS,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if chaos_changed:
                self._state.chaos.reset(new_profile.chaos_policy)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            self._last_tick_at_utc = ts
        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=0,
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.OMS,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.reset_counters()
            self._last_tick_at_utc = None
