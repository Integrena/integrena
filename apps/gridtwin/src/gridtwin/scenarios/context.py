"""Hexagonal ScenarioHandler Protocol and ScenarioExecutionContext decoupling scenarios from control."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from gridtwin.chaos import ComponentModeUpdate, ComponentStatusSnapshot
from gridtwin.domain.scenario_contracts import ScenarioDescriptor, VerificationRecord
from gridtwin.world import WorldRuntime
from seedwork import DomainError, JsonValue, Result, ValidationError


class ComponentChaosConfigurator(Protocol):
    """Minimal outbound port allowing scenarios to adjust individual system facade chaos profiles."""

    def configure_component(
        self,
        component_id: str,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]: ...


@dataclass(frozen=True)
class ScenarioExecutionContext:
    """Execution context injected into every ScenarioHandler on trigger or clear."""

    run_id: str
    world: WorldRuntime
    configurator: ComponentChaosConfigurator | None
    now_utc: datetime
    params: Mapping[str, JsonValue]


class ScenarioHandler(Protocol):
    """Open-Closed contract implemented by every built-in GridTwin scenario."""

    @property
    def descriptor(self) -> ScenarioDescriptor: ...

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]: ...

    def clear(
        self,
        ctx: ScenarioExecutionContext,
        record: VerificationRecord,
    ) -> Result[None, DomainError]: ...


def parse_int_param(
    params: Mapping[str, JsonValue],
    key: str,
    *,
    default: int,
    min_value: int = 1,
    max_value: int | None = None,
    error_code: str,
) -> Result[int, DomainError]:
    """Validate an optional bounded integer scenario parameter without silent fallbacks."""
    raw = params.get(key, default)
    if (
        isinstance(raw, bool)
        or not isinstance(raw, int)
        or raw < min_value
        or (max_value is not None and raw > max_value)
    ):
        bounds = f"[{min_value}, {max_value}]" if max_value is not None else f">= {min_value}"
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"Parameter '{key}' must be an integer {bounds}.",
                remediation_hint=f"Pass a valid integer for '{key}' (default {default}).",
            )
        )
    return Result.ok(raw)


def parse_float_param(
    params: Mapping[str, JsonValue],
    key: str,
    *,
    default: float,
    min_value: float,
    max_value: float,
    error_code: str,
) -> Result[float, DomainError]:
    """Validate an optional bounded finite float scenario parameter without silent fallbacks."""
    raw = params.get(key, default)
    if (
        isinstance(raw, bool)
        or not isinstance(raw, (int, float))
        or not math.isfinite(float(raw))
        or not (min_value <= float(raw) <= max_value)
    ):
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"Parameter '{key}' must be a finite number in [{min_value}, {max_value}].",
                remediation_hint=f"Pass a finite numeric value for '{key}' (default {default}).",
            )
        )
    return Result.ok(float(raw))


__all__ = [
    "ComponentChaosConfigurator",
    "ScenarioExecutionContext",
    "ScenarioHandler",
    "parse_float_param",
    "parse_int_param",
]
