"""Typed EnergyApiState container stored under app.state.api_host.module_extensions (FastAPI-free)."""

from __future__ import annotations

from dataclasses import dataclass

from audit import RawEventAuditRepositoryPort
from connections import ConnectionRepositoryPort
from energy.data.read_models.ports import EnergyOpsStorePort, QuarantineQueryPort
from energy.data.read_models.temporal_ops import EnergyTemporalOpsPort
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    ConsumerRepositoryPort,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ProfileReadRepositoryPort,
)
from energy.domain.vee.ports import SilverReadingsQueryPort
from entity_map import EntitySyncRouteRepositoryPort, GlobalEntityMapRepositoryPort
from policies.ports import PolicyRepositoryPort
from runtime.read_model_contracts import IngressTemporalDispatcherPort
from storage.ports import ObjectStoragePort

ENERGY_STATE_KEY = ENERGY_MODULE_NAME


@dataclass(frozen=True)
class EnergyApiState:
    """Energy vertical runtime dependencies bound during API lifespan (zero FastAPI imports)."""

    ops_store: EnergyOpsStorePort | None = None
    object_storage: ObjectStoragePort | None = None
    quarantine_query: QuarantineQueryPort | None = None
    silver_query: SilverReadingsQueryPort | None = None
    temporal_ops: EnergyTemporalOpsPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    disconnect_policy_repo: DisconnectPolicyRepositoryPort | None = None
    device_command_repo: DeviceCommandRepositoryPort | None = None
    obis_catalog_repo: ObisCatalogRepositoryPort | None = None
    obis_catalog_provider: ObisCatalogProviderPort | None = None
    profile_read_repo: ProfileReadRepositoryPort | None = None
    consumer_repo: ConsumerRepositoryPort | None = None
    gem_repo: GlobalEntityMapRepositoryPort | None = None
    sync_route_repo: EntitySyncRouteRepositoryPort | None = None
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None


__all__ = [
    "ENERGY_STATE_KEY",
    "EnergyApiState",
]
