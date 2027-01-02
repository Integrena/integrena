"""Base universal checkpoint replay processor shared by the 3 Energy StageReplayProcessorPort adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

import structlog

from audit import RawEventAudit, RawEventAuditQueryPort, RawEventStatus
from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    ExtractionJobRepositoryPort,
    ExtractionSlice,
)
from energy.use_cases.bulk_ami_extract.temporal_ops import EnergyTemporalOpsPort
from http_api import PlatformOpsStorePort, ReplayWorkflowDispatcherPort
from replay import (
    RawEventReplayDispatcherPort,
    RawEventReplayRequest,
    ReplayKind,
    ReplayPreviewResponseDTO,
    ReplayStage,
    ReplayTargetType,
)
from seedwork import (
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
from storage import ObjectStoragePort

logger = structlog.get_logger(__name__)


class _ReplayDispatchMode(StrEnum):
    """Internal dispatch routing discriminator for resolved universal replay targets."""

    TEMPORAL = "TEMPORAL"
    RAW_EVENT = "RAW_EVENT"
    SLICE_REFETCH = "SLICE_REFETCH"
    BRONZE_BATCH = "BRONZE_BATCH"
    QUARANTINE_BATCH = "QUARANTINE_BATCH"


@dataclass(frozen=True)
class _ResolvedStageTarget:
    target_id: str
    target_type: ReplayTargetType
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    correlation_id: str
    artifact_uri: str | None = None
    job_id: str | None = None
    raw_event: RawEventAudit | None = None
    dispatch_mode: _ReplayDispatchMode = _ReplayDispatchMode.TEMPORAL


def _not_found_error(stage: ReplayStage, target_id: str) -> DomainError:
    return NotFoundError(
        code="REPLAY_TARGET_NOT_FOUND",
        message=f"Target '{target_id}' was not found for checkpoint {stage.value}.",
        remediation_hint=(
            "Verify the batch, slice, extraction job, raw event, or delivery ID before replaying."
        ),
    )


class _BaseStageReplayProcessor(ABC):
    """Shared base providing artifact verification, preview construction, and flow-native dispatch."""

    stage: ReplayStage

    def __init__(
        self,
        *,
        batch_manifest_repo: BatchManifestRepositoryPort,
        extraction_job_repo: ExtractionJobRepositoryPort,
        platform_ops_store: PlatformOpsStorePort,
        object_storage: ObjectStoragePort,
        temporal_ops: EnergyTemporalOpsPort | None,
        workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
        raw_event_query: RawEventAuditQueryPort | None = None,
        raw_event_replayer: RawEventReplayDispatcherPort | None = None,
    ) -> None:
        self._batch_manifest_repo = batch_manifest_repo
        self._extraction_job_repo = extraction_job_repo
        self._platform_ops = platform_ops_store
        self._object_storage = object_storage
        self._temporal_ops = temporal_ops
        self._workflow_dispatcher = workflow_dispatcher
        self._raw_event_query = raw_event_query
        self._raw_event_replayer = raw_event_replayer

    async def _resolve_batch_for_target(
        self, target_id: str
    ) -> tuple[BatchManifest, ExtractionSlice | None] | None:
        direct_batch = await self._batch_manifest_repo.get_by_id(target_id)
        if direct_batch is not None:
            return (direct_batch, None)
        slc = await self._extraction_job_repo.get_slice_by_id(target_id)
        if slc is not None and slc.batch_manifest_id is not None:
            linked_batch = await self._batch_manifest_repo.get_by_id(slc.batch_manifest_id)
            if linked_batch is not None:
                return (linked_batch, slc)
        return None

    async def _require_storage_artifact(
        self,
        uri: str | None,
        *,
        missing_code: str,
        missing_message: str,
        hint: str,
    ) -> Result[str, DomainError]:
        if not uri or not uri.strip():
            return Result.fail(
                ValidationError(
                    code=missing_code,
                    message=missing_message,
                    remediation_hint=hint,
                )
            )
        exists_res = await self._object_storage.exists(uri)
        if exists_res.is_err:
            return Result.fail(exists_res.unwrap_err())
        if not exists_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code=missing_code,
                    message=f"Object Storage artifact '{uri}' does not exist.",
                    remediation_hint=hint,
                )
            )
        return Result.ok(uri)

    async def _resolve_raw_event_target(
        self,
        raw_event: RawEventAudit,
        *,
        require_failed_or_quarantined: bool,
    ) -> Result[_ResolvedStageTarget, DomainError]:
        if require_failed_or_quarantined and raw_event.status not in (
            RawEventStatus.QUARANTINED,
            RawEventStatus.FAILED,
        ):
            return Result.fail(
                ValidationError(
                    code="RAW_EVENT_NOT_QUARANTINED",
                    message=(
                        f"RawEventAudit '{raw_event.id}' has status {raw_event.status.value}; "
                        "only QUARANTINED or FAILED events can be reprocessed via QUARANTINE."
                    ),
                    remediation_hint="Use the INGRESS checkpoint to replay a NORMALIZED raw event.",
                )
            )
        artifact_uri: str | None = None
        if raw_event.request_payload_json is None and raw_event.payload_hot_ref is None:
            uri_res = await self._require_storage_artifact(
                raw_event.bronze_uri,
                missing_code="RAW_EVENT_ARTIFACT_MISSING",
                missing_message=(
                    f"RawEventAudit '{raw_event.id}' has no inline JSON, "
                    "payload_hot_ref, or bronze_uri."
                ),
                hint="Verify Kafka audit buffer or S3 / RustFS Bronze WORM object availability.",
            )
            if uri_res.is_err:
                return Result.fail(uri_res.unwrap_err())
            artifact_uri = uri_res.unwrap()
        else:
            artifact_uri = raw_event.bronze_uri
        return Result.ok(
            _ResolvedStageTarget(
                target_id=raw_event.id,
                target_type=ReplayTargetType.RAW_EVENT,
                affected_entity_count=1,
                total_record_count=1,
                window_start_utc=raw_event.received_at_utc,
                window_end_utc=raw_event.processed_at_utc or raw_event.received_at_utc,
                correlation_id=raw_event.correlation_id or raw_event.id,
                artifact_uri=artifact_uri,
                raw_event=raw_event,
                dispatch_mode=_ReplayDispatchMode.RAW_EVENT,
            )
        )

    async def _dispatch_raw_event(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        parent_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
        replay_id: str | None = None,
    ) -> Result[str, DomainError]:
        raw_event = resolved.raw_event
        if raw_event is not None and self._raw_event_replayer is not None:
            receipt_res = await self._raw_event_replayer.replay_raw_event(
                RawEventReplayRequest(
                    raw_event_id=raw_event.id,
                    source_system=raw_event.source_system,
                    event_type=raw_event.event_type,
                    new_trace_id=new_trace_id,
                    parent_trace_id=parent_trace_id,
                    actor=actor_subject,
                    reason=reason,
                    correlation_id=raw_event.correlation_id,
                    request_payload_json=raw_event.request_payload_json,
                    bronze_uri=resolved.artifact_uri,
                    bronze_byte_offset=raw_event.bronze_byte_offset,
                    bronze_byte_length=raw_event.bronze_byte_length,
                    bronze_codec=raw_event.bronze_codec,
                    bronze_frame_sha256=raw_event.bronze_frame_sha256,
                    payload_hot_ref=raw_event.payload_hot_ref,
                    source_stream_ref=raw_event.source_stream_ref,
                    payload_override=payload_override,
                    replay_id=replay_id,
                )
            )
            if receipt_res.is_err:
                return Result.fail(receipt_res.unwrap_err())
            rec = receipt_res.unwrap()
            return Result.ok(f"{rec.execution_engine.value}:{rec.destination}")

        if self._workflow_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="REPLAY_DISPATCHER_UNAVAILABLE",
                    message="Neither RawEventReplayDispatcherPort nor Temporal dispatcher is wired.",
                    remediation_hint="Wire Kafka raw-event replayer or Temporal replay dispatcher.",
                )
            )
        return await self._workflow_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.RAW_EVENT_REPLAY.value,
            target_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=resolved.artifact_uri,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )

    @abstractmethod
    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        raise NotImplementedError

    @abstractmethod
    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        parent_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
        replay_id: str | None = None,
    ) -> Result[str, DomainError]:
        raise NotImplementedError

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        _ = modified_payload
        resolved_res = await self._resolve_target(target_id)
        if resolved_res.is_err:
            return Result.fail(resolved_res.unwrap_err())
        resolved = resolved_res.unwrap()
        est_seconds = round(max(1.0, min(300.0, resolved.total_record_count * 0.01)), 2)
        return Result.ok(
            ReplayPreviewResponseDTO(
                target_id=resolved.target_id,
                target_type=resolved.target_type,
                target_stage=self.stage,
                affected_entity_count=resolved.affected_entity_count,
                total_record_count=resolved.total_record_count,
                window_start_utc=resolved.window_start_utc,
                window_end_utc=resolved.window_end_utc,
                estimated_duration_seconds=est_seconds,
                will_deliver_to_egress=self.stage is ReplayStage.EGRESS,
                requires_idempotency_key=True,
            )
        )

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
        replay_id: str | None = None,
    ) -> Result[bool, DomainError]:
        resolved_res = await self._resolve_target(target_id)
        if resolved_res.is_err:
            return Result.fail(resolved_res.unwrap_err())
        resolved = resolved_res.unwrap()
        dispatch_res = await self._dispatch_replay(
            resolved,
            new_trace_id=new_trace_id,
            parent_trace_id=parent_trace_id,
            actor_subject=actor.strip(),
            reason=reason.strip(),
            payload_override=modified_payload,
            replay_id=replay_id,
        )
        if dispatch_res.is_err:
            return Result.fail(dispatch_res.unwrap_err())
        logger.info(
            "stage_replay_dispatched",
            stage=self.stage.value,
            target_id=resolved.target_id,
            new_trace_id=new_trace_id,
            parent_trace_id=parent_trace_id,
            dispatch_ref=dispatch_res.unwrap(),
        )
        return Result.ok(True)
