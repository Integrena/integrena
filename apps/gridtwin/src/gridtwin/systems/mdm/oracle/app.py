"""FastAPI app factory for the Oracle Utilities MDM simulator."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from fastapi import FastAPI

from gridtwin.chaos import ChaosEngine, ChaosPolicy
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.discovery_routes import attach_component_health_route
from gridtwin.systems.mdm.oracle.batch_routes import attach_mdm_batch_route
from gridtwin.systems.mdm.oracle.command_routes import attach_mdm_command_and_crud_routes
from gridtwin.systems.mdm.oracle.state import OracleMdmSimulatorState
from storage.ports import ObjectStoragePort


def create_oracle_mdm_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    claim_storage: ObjectStoragePort | None = None,
    correlation_tracker: CorrelationTracker | None = None,
    clock: Callable[[], datetime] | None = None,
) -> tuple[FastAPI, OracleMdmSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for Oracle Utilities MDM REST batch delivery."""
    state = OracleMdmSimulatorState(chaos=ChaosEngine(chaos_policy))
    resolved_clock = clock or (lambda: datetime.now(UTC))
    app = FastAPI(title="Integrena Oracle MDM Simulator")
    attach_component_health_route(app, component_id="mdm_oracle", chaos=state.chaos)
    attach_mdm_batch_route(
        app,
        state=state,
        claim_storage=claim_storage,
        correlation_tracker=correlation_tracker,
        resolved_clock=resolved_clock,
    )
    attach_mdm_command_and_crud_routes(app, state=state)
    return app, state
