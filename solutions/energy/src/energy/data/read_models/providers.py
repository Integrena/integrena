"""FastAPI-free factory assembling Energy read-model hooks for Layer-1 runtime auto-wiring."""

from __future__ import annotations

from types import MappingProxyType

from audit import DatabaseProviderRawEventRepository
from energy.data.lakehouse import (
    IntervalReadingEntityReader,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
)
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.data.read_models.health_overview import EnergyHealthOverviewProvider
from energy.data.read_models.lineage_search import EnergyLineageSearchProvider
from energy.data.read_models.pipeline_metrics import EnergyPipelineMetricsProvider
from energy.data.read_models.record_lineage import EnergyRecordLineageResolver
from energy.data.read_models.store import SqlAlchemyEnergyOpsStore
from energy.data.read_models.temporal_ops import EnergyTemporalOpsAdapter
from energy.data.read_models.workflow_enricher import EnergyWorkflowPipelineEnricher
from energy.data.repositories import (
    CachedObisCatalogProvider,
    DatabaseProviderConsumerRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderProfileReadRepository,
)
from energy.domain.models import EnergyEntity
from entity_map import (
    DatabaseProviderEntitySyncRouteRepository,
    DatabaseProviderGlobalEntityMapRepository,
)
from runtime.read_model_contracts import (
    CustomEntityReaderPort,
    ModuleProviderContext,
    ModuleReadModelProviders,
)


def build_energy_api_providers(ctx: ModuleProviderContext) -> ModuleReadModelProviders:
    """Build Energy read-model providers, Lakehouse reader, and typed EnergyApiState."""
    energy_ops_store = (
        SqlAlchemyEnergyOpsStore(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    device_command_repo = (
        DatabaseProviderDeviceCommandRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    disconnect_policy_repo = (
        DatabaseProviderDisconnectPolicyRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    obis_catalog_repo = (
        DatabaseProviderObisCatalogRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    obis_catalog_provider = CachedObisCatalogProvider(repo=obis_catalog_repo)
    profile_read_repo = (
        DatabaseProviderProfileReadRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    consumer_repo = (
        DatabaseProviderConsumerRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    gem_repo = (
        DatabaseProviderGlobalEntityMapRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    sync_route_repo = (
        DatabaseProviderEntitySyncRouteRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    raw_event_repo = (
        DatabaseProviderRawEventRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    quarantine_query = (
        ParquetQuarantineQueryAdapter(object_storage=ctx.object_storage)
        if ctx.object_storage is not None
        else None
    )
    silver_query = (
        ParquetSilverQueryAdapter(object_storage=ctx.object_storage)
        if ctx.object_storage is not None
        else None
    )
    custom_readers: dict[str, CustomEntityReaderPort] = {}
    if energy_ops_store is not None:
        custom_readers[EnergyEntity.INTERVAL_READINGS.explorer_key] = IntervalReadingEntityReader(
            ops_store=energy_ops_store,
            silver_query=silver_query,
            connection_repo=ctx.connection_repo,
        )
    record_lineage_resolver = (
        EnergyRecordLineageResolver(
            ops_store=energy_ops_store,
            delivery_workflow_id_resolver=ctx.delivery_workflow_id_resolver,
        )
        if energy_ops_store is not None
        else None
    )
    temporal_ops = (
        EnergyTemporalOpsAdapter(
            workflow_query=ctx.workflow_query,
            replay_dispatcher=ctx.replay_dispatcher,
        )
        if ctx.workflow_query is not None or ctx.replay_dispatcher is not None
        else None
    )
    state = EnergyApiState(
        ops_store=energy_ops_store,
        object_storage=ctx.object_storage,
        quarantine_query=quarantine_query,
        silver_query=silver_query,
        temporal_ops=temporal_ops,
        ingress_dispatcher=ctx.ingress_dispatcher,
        connection_repo=ctx.connection_repo,
        disconnect_policy_repo=disconnect_policy_repo,
        device_command_repo=device_command_repo,
        obis_catalog_repo=obis_catalog_repo,
        obis_catalog_provider=obis_catalog_provider,
        profile_read_repo=profile_read_repo,
        consumer_repo=consumer_repo,
        gem_repo=gem_repo,
        sync_route_repo=sync_route_repo,
        raw_event_repo=raw_event_repo,
        policy_repo=ctx.policy_repo,
    )
    return ModuleReadModelProviders(
        health_overview_provider=(
            EnergyHealthOverviewProvider(ops_store=energy_ops_store)
            if energy_ops_store is not None
            else None
        ),
        lineage_search_provider=(
            EnergyLineageSearchProvider(ops_store=energy_ops_store)
            if energy_ops_store is not None
            else None
        ),
        pipeline_metrics_provider=(
            EnergyPipelineMetricsProvider(db_provider=ctx.db_provider)
            if ctx.db_provider is not None
            else None
        ),
        workflow_pipeline_enricher=EnergyWorkflowPipelineEnricher(db_provider=ctx.db_provider),
        custom_entity_readers=MappingProxyType(custom_readers),
        record_lineage_resolver=record_lineage_resolver,
        module_state=MappingProxyType({ENERGY_STATE_KEY: state}),
    )


__all__ = ["build_energy_api_providers"]
