"""Open-Closed EgressReplayTargetRegistry dispatching DeliveryLedgerEntry replays by handler."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from delivery_ledger import DeliveryLedgerEntry
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from seedwork import DomainError, NotFoundError, Result


class EgressReplayHandlerPort(Protocol):
    """Pluggable strategy replaying one outbound delivery family (MDM, ERP, OMS, HES, etc.)."""

    @property
    def handler_name(self) -> str: ...

    def can_handle(self, entry: DeliveryLedgerEntry) -> bool: ...

    async def replay_entry(
        self, entry: DeliveryLedgerEntry, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto: ...


class EgressReplayTargetRegistry:
    """Immutable Open-Closed registry resolving the owning EgressReplayHandlerPort for any target."""

    def __init__(self, handlers: Sequence[EgressReplayHandlerPort] = ()) -> None:
        self._handlers: tuple[EgressReplayHandlerPort, ...] = tuple(handlers)

    @property
    def handler_names(self) -> tuple[str, ...]:
        return tuple(h.handler_name for h in self._handlers)

    def resolve(self, entry: DeliveryLedgerEntry) -> Result[EgressReplayHandlerPort, DomainError]:
        for handler in self._handlers:
            if handler.can_handle(entry):
                return Result.ok(handler)
        return Result.fail(
            NotFoundError(
                code="CONNECTOR_NOT_REGISTERED",
                message=(
                    f"No egress replay handler is registered for target_system "
                    f"'{entry.target_system}' (entity_type='{entry.entity_type}')."
                ),
                remediation_hint=(
                    "Register a matching MDM, ERP, OMS, or HES connector in ReplayActivities."
                ),
            )
        )


__all__ = ["EgressReplayHandlerPort", "EgressReplayTargetRegistry"]
