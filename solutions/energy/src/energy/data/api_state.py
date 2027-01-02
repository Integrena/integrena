"""Thin EnergyApiState DI holder & Lakehouse custom reader factory (zero read_models)."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from audit import DatabaseProviderRawEventRepository, RawEventAuditRepositoryPort
from connections import ConnectionRepositoryPort
from energy.data.lakehouse import (
    IntervalReadingEntityReader,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
    QuarantineQueryPort,
)
from energy.data.repositories import (
    CachedObisCatalogProvider,
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderProfileReadRepository,
)
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    BatchManifestRepositoryPort,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    EnergyEntity,
    ExtractionJobRepositoryPort,
    MeterEventRepositoryPort,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ProfileReadRepositoryPort,
)
from energy.domain.vee.ports import SilverReadingsQueryPort
from energy.use_cases.bulk_ami_extract.temporal_ops import (
    EnergyTemporalOpsAdapter,
    EnergyTemporalOpsPort,
)
from policies.ports import PolicyRepositoryPort
from runtime.read_model_contracts import (
    CustomEntityReaderPort,
    IngressTemporalDispatcherPort,
    ModuleProviderContext,
    ModuleReadModelProviders,
)
from storage.ports import ObjectStoragePort

ENERGY_STATE_KEY = ENERGY_MODULE_NAME


@dataclass(frozen=True)
class EnergyApiState:
    """Thin Energy custom-endpoint repository holder (zero FastAPI imports, zero ops_read)."""

    batch_manifest_repo: BatchManifestRepositoryPort | None = None
    extraction_job_repo: ExtractionJobRepositoryPort | None = None
    meter_event_repo: MeterEventRepositoryPort | None = None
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
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None


def build_energy_api_providers(ctx: ModuleProviderContext) -> ModuleReadModelProviders:
    """Build thin EnergyApiState and Silver Parquet IntervalReadingEntityReader."""
    batch_manifest_repo = (
        DatabaseProviderBatchManifestRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    extraction_job_repo = (
        DatabaseProviderExtractionJobRepository(db_provider=ctx.db_provider)
        if ctx.db_provider is not None
        else None
    )
    meter_event_repo = (
        DatabaseProviderMeterEventRepository(db_provider=ctx.db_provider)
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
    if batch_manifest_repo is not None:
        custom_readers[EnergyEntity.INTERVAL_READINGS.explorer_key] = IntervalReadingEntityReader(
            batch_manifest_repo=batch_manifest_repo,
            silver_query=silver_query,
            connection_repo=ctx.connection_repo,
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
        batch_manifest_repo=batch_manifest_repo,
        extraction_job_repo=extraction_job_repo,
        meter_event_repo=meter_event_repo,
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
        raw_event_repo=raw_event_repo,
        policy_repo=ctx.policy_repo,
    )
    return ModuleReadModelProviders(
        custom_entity_readers=MappingProxyType(custom_readers),
        module_state=MappingProxyType({ENERGY_STATE_KEY: state}),
    )


__all__ = [
    "ENERGY_STATE_KEY",
    "EnergyApiState",
    "build_energy_api_providers",
]
