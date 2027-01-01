"""Independent Oracle MDM utility app simulator component lifecycle adapter."""

from __future__ import annotations

import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import structlog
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
from gridtwin.systems.common.ports import ExtractionTriggerPort
from gridtwin.systems.mdm.oracle.app import create_oracle_mdm_simulator_app
from gridtwin.systems.mdm.oracle.state import OracleMdmSimulatorState
from gridtwin.world import UtilityAssetRegistry
from seedwork import DomainError, Result
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


class OracleMdmComponent:
    """Independent Oracle MDM utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        registry: UtilityAssetRegistry,
        claim_storage: ObjectStoragePort | None = None,
        extraction_trigger: ExtractionTriggerPort | None = None,
        correlation_tracker: CorrelationTracker | None = None,
        clock: Callable[[], datetime] | None = None,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 401,
    ) -> None:
        self._registry = registry
        self._extraction_trigger = extraction_trigger
        self._correlation_tracker = correlation_tracker
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.MDM,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._emitted_total = 0
        self._emit_errors = 0
        self._tick_seq = 0
        self._last_tick_at_utc: datetime | None = None

        app, state = create_oracle_mdm_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            claim_storage=claim_storage,
            correlation_tracker=correlation_tracker,
            clock=clock,
        )
        self._app = app
        self._state = state

    @property
    def component_id(self) -> str:
        return "mdm_oracle"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.MDM

    @property
    def mount_path(self) -> str:
        return "/mdm/oracle"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> OracleMdmSimulatorState:
        return self._state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            emitted = self._emitted_total
            emit_errors = self._emit_errors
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
            emitted_total=emitted,
            received_total=(
                self._state.mdm_batches.total_count
                + self._state.recorded_command_callbacks.total_count
            ),
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=emit_errors,
            last_tick_at_utc=last_tick,
            mdm_batches_received=self._state.mdm_batches.total_count,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.MDM,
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
            if profile.load_profile is LoadProfile.PAUSED:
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
            self._tick_seq += 1
            tick_seq = self._tick_seq

        errors: list[str] = []
        emitted_count = 0
        if self._extraction_trigger is not None:
            serials = self._registry.all_meter_serials()[: profile.batch_size]
            if serials:
                trig_res = await self._extraction_trigger.trigger_extraction(
                    meter_serials=serials,
                    start_utc=ts - timedelta(hours=1),
                    end_utc=ts,
                    correlation_id=f"mdm-oracle-extract-{tick_seq:06d}",
                )
                if trig_res.is_err:
                    err = trig_res.unwrap_err()
                    errors.append(f"extract_trigger:{err.code}:{err.message}")
                    logger.error(
                        "mdm_oracle_sim_trigger_failed",
                        component_id=self.component_id,
                        error_code=err.code,
                    )
                else:
                    emitted_count = 1

        with self._lock:
            self._emitted_total += emitted_count
            self._emit_errors += len(errors)
            self._last_tick_at_utc = ts

        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=emitted_count,
                errors=tuple(errors),
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.MDM,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.mdm_batches.clear()
            self._state.recorded_command_callbacks.clear()
            self._emitted_total = 0
            self._emit_errors = 0
            self._tick_seq = 0
            self._last_tick_at_utc = None
