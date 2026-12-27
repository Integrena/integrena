"""Open-Closed Scenario Registry and ScenarioEngine orchestrating all 12 flagship scenarios."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from gridtwin.domain.scenario_contracts import (
    ScenarioDescriptor,
    ScenarioId,
    ScenarioRunStatus,
    VerificationRecord,
)
from gridtwin.scenarios.agent_scenarios import AGENT_SCENARIO_HANDLERS
from gridtwin.scenarios.analytics_scenarios import ANALYTICS_SCENARIO_HANDLERS
from gridtwin.scenarios.context import (
    ComponentChaosConfigurator,
    ScenarioExecutionContext,
    ScenarioHandler,
)
from gridtwin.scenarios.integration_scenarios import INTEGRATION_SCENARIO_HANDLERS
from gridtwin.scenarios.verification_ledger import VerificationLedger
from gridtwin.world import DEFAULT_UTILITY_ID, WorldRuntimeManager
from seedwork import DomainError, JsonValue, NotFoundError, Result


def build_default_scenario_registry() -> Mapping[ScenarioId, ScenarioHandler]:
    """Build the immutable Open-Closed registry mapping all 12 ScenarioIds to handlers."""
    handlers = (
        *INTEGRATION_SCENARIO_HANDLERS,
        *ANALYTICS_SCENARIO_HANDLERS,
        *AGENT_SCENARIO_HANDLERS,
    )
    return MappingProxyType({handler.descriptor.scenario_id: handler for handler in handlers})


class ScenarioEngine:
    """Executes registered scenarios against WorldRuntimeManager & logs to VerificationLedger."""

    def __init__(
        self,
        *,
        world_manager: WorldRuntimeManager,
        configurator: ComponentChaosConfigurator | None = None,
        handlers: Mapping[ScenarioId, ScenarioHandler] | None = None,
        ledger: VerificationLedger | None = None,
    ) -> None:
        self._world_manager = world_manager
        self._configurator = configurator
        self._handlers: Mapping[ScenarioId, ScenarioHandler] = (
            handlers if handlers is not None else build_default_scenario_registry()
        )
        self._ledger = ledger or VerificationLedger()

    @property
    def ledger(self) -> VerificationLedger:
        return self._ledger

    def list_descriptors(self) -> tuple[ScenarioDescriptor, ...]:
        return tuple(handler.descriptor for handler in self._handlers.values())

    def trigger(
        self,
        scenario_id: ScenarioId,
        *,
        utility_id: str = DEFAULT_UTILITY_ID,
        params: Mapping[str, JsonValue] | None = None,
    ) -> Result[VerificationRecord, DomainError]:
        handler = self._handlers.get(scenario_id)
        if handler is None:
            return Result.fail(
                NotFoundError(
                    code="SCENARIO_NOT_FOUND",
                    message=f"No handler registered for scenario '{scenario_id.value}'.",
                    remediation_hint="Query GET /twin/scenarios to inspect registered scenarios.",
                )
            )
        world_res = self._world_manager.get(utility_id)
        if world_res.is_err:
            return Result.fail(world_res.unwrap_err())
        world = world_res.unwrap()
        run_id = self._ledger.next_run_id()
        ctx = ScenarioExecutionContext(
            run_id=run_id,
            world=world,
            configurator=self._configurator,
            now_utc=world.clock.now(),
            params=params or MappingProxyType({}),
        )
        trig_res = handler.trigger(ctx)
        if trig_res.is_err:
            return trig_res
        return Result.ok(self._ledger.append(trig_res.unwrap()))

    def clear(self, scenario_run_id: str) -> Result[VerificationRecord, DomainError]:
        rec_res = self._ledger.get(scenario_run_id)
        if rec_res.is_err:
            return rec_res
        record = rec_res.unwrap()
        if record.status is ScenarioRunStatus.CLEARED:
            return Result.ok(record)
        handler = self._handlers.get(record.scenario_id)
        if handler is None:
            return Result.fail(
                NotFoundError(
                    code="SCENARIO_NOT_FOUND",
                    message=f"No handler registered for scenario '{record.scenario_id.value}'.",
                    remediation_hint="Reset GridTwin via POST /twin/reset.",
                )
            )
        world_res = self._world_manager.get(record.utility_id)
        if world_res.is_err:
            return Result.fail(world_res.unwrap_err())
        world = world_res.unwrap()
        ctx = ScenarioExecutionContext(
            run_id=record.scenario_run_id,
            world=world,
            configurator=self._configurator,
            now_utc=world.clock.now(),
            params=MappingProxyType({}),
        )
        clear_res = handler.clear(ctx, record)
        if clear_res.is_err:
            return Result.fail(clear_res.unwrap_err())
        return self._ledger.mark_cleared(record.scenario_run_id, cleared_at_utc=world.clock.now())

    def reset(self) -> None:
        self._ledger.reset()


__all__ = ["ScenarioEngine", "build_default_scenario_registry"]
