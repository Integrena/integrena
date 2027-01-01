"""FastAPI app factory for the SAP IS-U CIS/ERP simulator."""

from __future__ import annotations

from collections.abc import Callable

from fastapi import FastAPI

from gridtwin.chaos import ChaosEngine, ChaosPolicy
from gridtwin.systems.cis.sap_isu.billing_routes import attach_sap_billing_and_crud_routes
from gridtwin.systems.cis.sap_isu.odata_routes import attach_sap_odata_routes
from gridtwin.systems.cis.sap_isu.state import CIS_ENTITIES, SapIsuSimulatorState
from gridtwin.systems.common.discovery_routes import (
    OAuthTokenState,
    attach_component_health_route,
    attach_entity_discovery_routes,
)
from gridtwin.systems.common.http_parsing import IdempotencyTracker
from gridtwin.world import UtilityAssetRegistry, WorldRuntime


def create_sap_isu_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    registry: UtilityAssetRegistry | None = None,
    world: WorldRuntime | None = None,
    require_auth: bool = False,
    auth_expire_every_n: int = 0,
    default_page_size_fn: Callable[[], int] | None = None,
    is_degraded_fn: Callable[[], bool] | None = None,
    on_request_served: Callable[[int], None] | None = None,
    id_namespace: str = "",
) -> tuple[FastAPI, SapIsuSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for SAP IS-U CIS/ERP OData & discovery endpoints."""
    state = SapIsuSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        idempotency=IdempotencyTracker(id_namespace=id_namespace),
        oauth=OAuthTokenState(
            require_auth=require_auth,
            expire_every_n=auth_expire_every_n,
        ),
    )
    app = FastAPI(title="Integrena SAP IS-U CIS/ERP Simulator")
    attach_component_health_route(app, component_id="cis_sap_isu", chaos=state.chaos)
    if registry is not None:
        attach_entity_discovery_routes(
            app,
            vendor_label="sap_isu".upper(),
            registry=registry,
            chaos=state.chaos,
            allowed_entities=CIS_ENTITIES,
            default_page_size_fn=default_page_size_fn or (lambda: 25),
            is_degraded_fn=is_degraded_fn or (lambda: False),
            oauth_state=state.oauth,
            on_request_served=on_request_served,
        )
    attach_sap_odata_routes(app, state=state)
    attach_sap_billing_and_crud_routes(app, state=state, world=world)
    return app, state
