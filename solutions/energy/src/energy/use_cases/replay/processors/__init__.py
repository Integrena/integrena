"""Energy 4-stage StageReplayProcessorPort factory."""

from __future__ import annotations

from energy.data.read_models import (
    EnergyOpsStorePort,
    EnergyTemporalOpsAdapter,
    EnergyTemporalOpsPort,
    SqlAlchemyEnergyOpsStore,
)
from energy.use_cases.replay.processors.processors import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
)
from http_api import (
    ApiHostContext,
    PlatformOpsStorePort,
    ReplayWorkflowDispatcherPort,
)
from replay import StageReplayProcessorPort
from storage import ObjectStoragePort


def build_energy_stage_processors(
    *,
    energy_ops_store: EnergyOpsStorePort,
    platform_ops_store: PlatformOpsStorePort,
    object_storage: ObjectStoragePort,
    temporal_ops: EnergyTemporalOpsPort | None,
    workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble all 4 concrete Energy stage replay processors for UniversalReplayCoordinator."""
    return (
        SourceRefetchReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        BronzeReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        QuarantineReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        SilverEgressReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
    )


def build_energy_replay_processors_from_host(
    ctx: ApiHostContext,
    *,
    temporal_ops: EnergyTemporalOpsPort | None = None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble Energy stage replay processors from Layer-1 ApiHostContext."""
    if ctx.db_provider is None or ctx.platform_ops_store is None or ctx.object_storage is None:
        return ()
    resolved_temporal_ops: EnergyTemporalOpsPort | None = temporal_ops
    if resolved_temporal_ops is None and (
        ctx.workflow_query is not None or ctx.replay_dispatcher is not None
    ):
        resolved_temporal_ops = EnergyTemporalOpsAdapter(
            workflow_query=ctx.workflow_query,
            replay_dispatcher=ctx.replay_dispatcher,
        )
    return build_energy_stage_processors(
        energy_ops_store=SqlAlchemyEnergyOpsStore(db_provider=ctx.db_provider),
        platform_ops_store=ctx.platform_ops_store,
        object_storage=ctx.object_storage,
        temporal_ops=resolved_temporal_ops,
        workflow_dispatcher=ctx.replay_dispatcher,
    )


__all__ = [
    "BronzeReplayProcessor",
    "QuarantineReplayProcessor",
    "SilverEgressReplayProcessor",
    "SourceRefetchReplayProcessor",
    "build_energy_replay_processors_from_host",
    "build_energy_stage_processors",
]
