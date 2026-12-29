"""FastAPI-free Layer-1 read-model provider, lineage, and enrichment port contracts."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

from audit import RawEventAudit
from connections import ConnectionRepositoryPort, PipelineGraphSpec
from database import SessionProviderPort
from delivery_ledger import DeliveryLedgerEntry
from policies.ports import PolicyRepositoryPort
from runtime.entity_specs import PiiVisibilityMode
from runtime.pipeline_summary_contracts import (
    PipelineStageId,
    PipelineStageOutcomeKind,
    WorkflowPipelineStages,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
    build_sync_run_pipeline_summary,
)
from runtime.record_lineage_contracts import (
    RecordContextItemDto,
    empty_record_lineage_dict,
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
    serialize_record_context_item_dict,
)
from seedwork import DomainError, JsonDict, JsonValue, OpsPage, Result
from storage.ports import ObjectStoragePort
from strace.domain import TraceLineageItemDTO
from temporal.tenancy_contracts import strip_tenant_workflow_prefix

MAX_WORKFLOW_BATCH_RECORDS = 200
WORKFLOW_PREFIX_STREAM = "stream-"
WORKFLOW_PREFIX_SYNC = "sync:"


class WorkflowRecordDeliveryStatus(StrEnum):
    """Display status fallback for workflow pipeline batch records."""

    UNKNOWN = "UNKNOWN"
    SKIPPED = "SKIPPED"
    PENDING = "PENDING"


def extract_workflow_correlation_id(workflow_id: str) -> str:
    """Derive the domain batch/run correlation ID from a Temporal workflow ID."""
    clean = strip_tenant_workflow_prefix(workflow_id)
    if clean.startswith(WORKFLOW_PREFIX_STREAM):
        parts = clean.split("-", 2)
        if len(parts) == 3 and parts[2].strip():
            return parts[2].strip()
    if clean.startswith(WORKFLOW_PREFIX_SYNC):
        parts = clean.split(":")
        if len(parts) >= 4 and parts[3].strip():
            return parts[3].strip()
    return clean


@dataclass(frozen=True)
class PipelineStageStatusDto:
    """Live per-stage operational metrics merged onto PipelineGraphSpec nodes."""

    stage_id: str
    processed_24h: int = 0
    failed_24h: int = 0
    lag_count: int = 0


class PipelineMetricsProviderPort(Protocol):
    """Vertical IoC seam computing 24h stage metrics for declarative pipeline graphs."""

    async def compute_stage_metrics(
        self, specs: Sequence[PipelineGraphSpec], *, since_utc: datetime
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]: ...


@dataclass(frozen=True)
class WorkflowPipelineBatchRecord:
    """Normalized record summary processed inside one batch or workflow execution."""

    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


@dataclass(frozen=True)
class WorkflowPipelineContext:
    """Single-session inbound, outbound delivery, trace, and record context for a workflow run."""

    trace_id: str | None = None
    correlation_id: str | None = None
    raw_event: RawEventAudit | None = None
    quarantined_events: tuple[RawEventAudit, ...] = ()
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    batch_records: tuple[WorkflowPipelineBatchRecord, ...] = ()
    batch_records_total: int = 0
    traces: tuple[TraceLineageItemDTO, ...] = ()
    pipeline_summary: WorkflowRunPipelineSummaryDto | None = None


class WorkflowPipelineEnricherPort(Protocol):
    """Vertical IoC seam enriching workflow pipeline context with solution-specific records."""

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None: ...

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]: ...


class DeliveryWorkflowIdResolverPort(Protocol):
    """Vertical IoC seam deriving originating workflow IDs for vertical delivery ledger entries."""

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None: ...


class HealthOverviewProviderPort(Protocol):
    """Vertical IoC seam serving the 24-hour operational integration health overview."""

    async def get_health_overview(
        self,
        *,
        instance_id: str,
        env: str,
    ) -> Result[JsonDict, DomainError]: ...


class LineageSearchProviderPort(Protocol):
    """Vertical IoC seam serving global <2s support search and 4-stage lineage projection."""

    async def search_lineage(self, *, query: str) -> Result[JsonDict, DomainError]: ...


class CustomEntityReaderPort(Protocol):
    """Optional vertical reader for non-PostgreSQL storage tiers (e.g., Lakehouse Parquet)."""

    async def list_rows(
        self,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
        visibility_mode: PiiVisibilityMode,
    ) -> Result[OpsPage[JsonDict], DomainError]: ...


class RecordLineageResolverPort(Protocol):
    """Optional vertical hook enriching a single canonical record with cross-entity lineage."""

    async def resolve_record_lineage(
        self,
        *,
        entity_key: str,
        record_id: str,
        raw_row: Mapping[str, object],
        pii_masked: bool,
        non_pii_lineage_payload: bool,
        pii_protected: bool,
    ) -> JsonDict: ...


class TemporalWorkflowQueryPort(Protocol):
    """Generic Layer-1 Temporal workflow query port returning JSON-serializable snapshots."""

    async def query_workflow(
        self,
        *,
        workflow_id: str,
        query_name: str,
    ) -> Result[JsonValue | None, DomainError]: ...


class ReplayWorkflowDispatcherPort(Protocol):
    """Outbound port launching durable Temporal workflows for 4-stage pipeline replays."""

    async def trigger_stage_replay(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...


class IngressTemporalDispatcherPort(Protocol):
    """Domain-agnostic Temporal dispatcher for unified COMMAND ingress routes."""

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]: ...

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]: ...


_EMPTY_CUSTOM_READERS: Mapping[str, CustomEntityReaderPort] = MappingProxyType({})
_EMPTY_STATE: Mapping[str, object] = MappingProxyType({})


@dataclass(frozen=True)
class ModuleProviderContext:
    """FastAPI-free infrastructure context passed to ``ModuleManifest.api_providers_factory``."""

    db_provider: SessionProviderPort | None = None
    object_storage: ObjectStoragePort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    workflow_query: TemporalWorkflowQueryPort | None = None
    replay_dispatcher: ReplayWorkflowDispatcherPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None
    policy_repo: PolicyRepositoryPort | None = None


@dataclass(frozen=True)
class ModuleReadModelProviders:
    """FastAPI-free vertical read-model hooks returned by ``ModuleManifest.api_providers_factory``."""

    health_overview_provider: HealthOverviewProviderPort | None = None
    lineage_search_provider: LineageSearchProviderPort | None = None
    pipeline_metrics_provider: PipelineMetricsProviderPort | None = None
    workflow_pipeline_enricher: WorkflowPipelineEnricherPort | None = None
    custom_entity_readers: Mapping[str, CustomEntityReaderPort] = field(
        default_factory=lambda: _EMPTY_CUSTOM_READERS
    )
    record_lineage_resolver: RecordLineageResolverPort | None = None
    module_state: Mapping[str, object] = field(default_factory=lambda: _EMPTY_STATE)
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


__all__ = [
    "MAX_WORKFLOW_BATCH_RECORDS",
    "WORKFLOW_PREFIX_STREAM",
    "WORKFLOW_PREFIX_SYNC",
    "CustomEntityReaderPort",
    "DeliveryWorkflowIdResolverPort",
    "HealthOverviewProviderPort",
    "IngressTemporalDispatcherPort",
    "LineageSearchProviderPort",
    "ModuleProviderContext",
    "ModuleReadModelProviders",
    "PipelineMetricsProviderPort",
    "PipelineStageId",
    "PipelineStageOutcomeKind",
    "PipelineStageStatusDto",
    "RecordContextItemDto",
    "RecordLineageResolverPort",
    "ReplayWorkflowDispatcherPort",
    "TemporalWorkflowQueryPort",
    "WorkflowPipelineBatchRecord",
    "WorkflowPipelineContext",
    "WorkflowPipelineEnricherPort",
    "WorkflowPipelineStages",
    "WorkflowRecordDeliveryStatus",
    "WorkflowRunPipelineSummaryDto",
    "WorkflowStageSummaryDto",
    "build_sync_run_pipeline_summary",
    "empty_record_lineage_dict",
    "extract_workflow_correlation_id",
    "serialize_delivery_lineage_dict",
    "serialize_raw_event_lineage_dict",
    "serialize_record_context_item_dict",
]
