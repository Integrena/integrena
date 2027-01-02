"""Energy universal 3-checkpoint StageReplayProcessorPort factory."""

from __future__ import annotations

from audit import RawEventAuditQueryPort
from energy.data.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderExtractionJobRepository,
)
from energy.domain.models import (
    BatchManifestRepositoryPort,
    ExtractionJobRepositoryPort,
)
from energy.use_cases.bulk_ami_extract.temporal_ops import (
    EnergyTemporalOpsAdapter,
    EnergyTemporalOpsPort,
)
from energy.use_cases.replay.processors.processors import (
    EgressReplayProcessor,
    IngressReplayProcessor,
    QuarantineReplayProcessor,
)
from http_api import (
    ApiHostContext,
    PlatformOpsStorePort,
    ReplayWorkflowDispatcherPort,
)
from replay import RawEventReplayDispatcherPort, StageReplayProcessorPort
from storage import ObjectStoragePort


def build_energy_stage_processors(
    *,
    batch_manifest_repo: BatchManifestRepositoryPort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    platform_ops_store: PlatformOpsStorePort,
    object_storage: ObjectStoragePort,
    temporal_ops: EnergyTemporalOpsPort | None,
    workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
    raw_event_query: RawEventAuditQueryPort | None = None,
    raw_event_replayer: RawEventReplayDispatcherPort | None = None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble all 3 universal Energy replay checkpoint processors (INGRESS, QUARANTINE, EGRESS)."""
    return (
        IngressReplayProcessor(
            batch_manifest_repo=batch_manifest_repo,
            extraction_job_repo=extraction_job_repo,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
            raw_event_query=raw_event_query,
            raw_event_replayer=raw_event_replayer,
        ),
        QuarantineReplayProcessor(
            batch_manifest_repo=batch_manifest_repo,
            extraction_job_repo=extraction_job_repo,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
            raw_event_query=raw_event_query,
            raw_event_replayer=raw_event_replayer,
        ),
        EgressReplayProcessor(
            batch_manifest_repo=batch_manifest_repo,
            extraction_job_repo=extraction_job_repo,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
            raw_event_query=raw_event_query,
            raw_event_replayer=raw_event_replayer,
        ),
    )


def build_energy_replay_processors_from_host(
    ctx: ApiHostContext,
    *,
    temporal_ops: EnergyTemporalOpsPort | None = None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble Energy universal replay processors from Layer-1 ApiHostContext."""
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
        batch_manifest_repo=DatabaseProviderBatchManifestRepository(ctx.db_provider),
        extraction_job_repo=DatabaseProviderExtractionJobRepository(ctx.db_provider),
        platform_ops_store=ctx.platform_ops_store,
        object_storage=ctx.object_storage,
        temporal_ops=resolved_temporal_ops,
        workflow_dispatcher=ctx.replay_dispatcher,
        raw_event_query=ctx.raw_event_query,
        raw_event_replayer=ctx.raw_event_replayer,
    )


__all__ = [
    "EgressReplayProcessor",
    "IngressReplayProcessor",
    "QuarantineReplayProcessor",
    "build_energy_replay_processors_from_host",
    "build_energy_stage_processors",
]
