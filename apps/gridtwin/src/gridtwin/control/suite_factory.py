"""Factory composing all 10 isolated GridTwin utility system facades on one shared WorldRuntime."""

from __future__ import annotations

from pathlib import Path

from gridtwin.chaos import HealthProfile, LoadProfile
from gridtwin.control.registry import ComponentSimulatorRegistry
from gridtwin.domain.clock import ClockMode, SimulationClock
from gridtwin.domain.ports import FileDropPort
from gridtwin.systems.cis.sap_isu import SapIsuCisComponent
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.ports import (
    ExtractionTriggerPort,
    OutageBusPublisherPort,
    WebhookTransportPort,
)
from gridtwin.systems.eam.maximo import MaximoEamComponent
from gridtwin.systems.gis.esri import EsriGisComponent
from gridtwin.systems.hes import create_all_hes_components
from gridtwin.systems.mdm import ItronEeMdmComponent, OracleMdmComponent
from gridtwin.systems.oms import CoreOmsComponent
from gridtwin.world import FleetScale, WorldRuntime
from storage.ports import ObjectStoragePort


def build_default_utility_suite(
    *,
    scale: FleetScale = FleetScale.STANDARD,
    seed: int = 42,
    bronze_storage: ObjectStoragePort | None = None,
    file_drop: FileDropPort | None = None,
    claim_storage: ObjectStoragePort | None = None,
    outage_publisher: OutageBusPublisherPort | None = None,
    webhook_transport: WebhookTransportPort | None = None,
    extraction_trigger: ExtractionTriggerPort | None = None,
    require_cis_auth: bool = False,
    initial_load: LoadProfile = LoadProfile.NORMAL,
    initial_health: HealthProfile = HealthProfile.HEALTHY,
    clock: SimulationClock | None = None,
    checkpoint_path: Path | None = None,
    id_namespace: str = "",
) -> ComponentSimulatorRegistry:
    """Build the complete 10-component GridTwin Utility Suite backed by one WorldRuntime."""
    resolved_clock = clock or SimulationClock(mode=ClockMode.LIVE_REALTIME)
    world = WorldRuntime(
        scale=scale,
        seed=seed,
        clock=resolved_clock,
        checkpoint_path=checkpoint_path,
    )
    asset_registry = world.registry
    correlation_tracker = CorrelationTracker()
    suite = ComponentSimulatorRegistry(
        asset_registry=asset_registry,
        clock=resolved_clock,
        world=world,
        correlation_tracker=correlation_tracker,
        file_drop=file_drop,
    )

    for hes_comp in create_all_hes_components(
        registry=asset_registry,
        bronze_storage=bronze_storage,
        file_drop=file_drop,
        outage_publisher=outage_publisher,
        world=world,
        correlation_tracker=correlation_tracker,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed,
    ):
        suite.register(hes_comp, hes_comp.app).unwrap()

    cis = SapIsuCisComponent(
        registry=asset_registry,
        world=world,
        correlation_tracker=correlation_tracker,
        webhook_transport=webhook_transport,
        require_auth=require_cis_auth,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 100,
        id_namespace=id_namespace,
    )
    suite.register(cis, cis.app).unwrap()

    gis = EsriGisComponent(
        registry=asset_registry,
        world=world,
        correlation_tracker=correlation_tracker,
        webhook_transport=webhook_transport,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 200,
    )
    suite.register(gis, gis.app).unwrap()

    eam = MaximoEamComponent(
        registry=asset_registry,
        correlation_tracker=correlation_tracker,
        webhook_transport=webhook_transport,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 300,
    )
    suite.register(eam, eam.app).unwrap()

    mdm_oracle = OracleMdmComponent(
        registry=asset_registry,
        claim_storage=claim_storage or bronze_storage,
        extraction_trigger=extraction_trigger,
        correlation_tracker=correlation_tracker,
        clock=resolved_clock,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 400,
    )
    suite.register(mdm_oracle, mdm_oracle.app).unwrap()

    mdm_itron_ee = ItronEeMdmComponent(
        correlation_tracker=correlation_tracker,
        clock=resolved_clock,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 401,
    )
    suite.register(mdm_itron_ee, mdm_itron_ee.app).unwrap()

    oms = CoreOmsComponent(
        correlation_tracker=correlation_tracker,
        clock=resolved_clock,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 500,
    )
    suite.register(oms, oms.app).unwrap()

    return suite


__all__ = ["build_default_utility_suite"]
