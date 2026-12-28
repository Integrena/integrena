"""Concrete 3-checkpoint Universal Energy StageReplayProcessorPort implementations."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from energy.domain.models import (
    ExtractionJob,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.use_cases.replay.processors._base import (
    _BaseStageReplayProcessor,
    _not_found_error,
    _ReplayDispatchMode,
    _ResolvedStageTarget,
)
from replay import (
    ReplayKind,
    ReplayStage,
    ReplayTargetType,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError


class IngressReplayProcessor(_BaseStageReplayProcessor):
    """Universal INGRESS checkpoint: source re-fetch, Bronze WORM batch, or RawEventAudit."""

    stage = ReplayStage.INGRESS

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        slc = await self._energy_ops.get_extraction_slice_by_id(target_id)
        if slc is not None:
            if slc.status is ExtractionSliceStatus.DELIVERED:
                return Result.fail(
                    ConflictError(
                        code="SLICE_ALREADY_DELIVERED",
                        message=(
                            f"Slice '{slc.id}' is already DELIVERED and cannot be re-fetched "
                            "at INGRESS."
                        ),
                        remediation_hint="Use the EGRESS checkpoint to replay delivery instead.",
                    )
                )
            job = await self._energy_ops.get_extraction_job_by_id(slc.job_id)
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=slc.id,
                    target_type=ReplayTargetType.SLICE,
                    affected_entity_count=1,
                    total_record_count=slc.meter_count,
                    window_start_utc=slc.slice_start_utc,
                    window_end_utc=slc.slice_end_utc,
                    correlation_id=job.correlation_id if job is not None else slc.job_id,
                    job_id=slc.job_id,
                    dispatch_mode=_ReplayDispatchMode.SLICE_REFETCH,
                )
            )

        job_pair: (
            tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None
        ) = await self._energy_ops.get_extraction_job_with_slices(target_id)
        if job_pair is not None:
            job, slices = job_pair
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=job.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=max(1, len(slices)),
                    total_record_count=sum(s.meter_count for s in slices),
                    window_start_utc=job.range_start_utc,
                    window_end_utc=job.range_end_utc,
                    correlation_id=job.correlation_id,
                    job_id=job.id,
                    dispatch_mode=_ReplayDispatchMode.SLICE_REFETCH,
                )
            )

        batch = await self._energy_ops.get_batch_by_id(target_id)
        if batch is not None:
            uri_res = await self._require_storage_artifact(
                batch.bronze_uri,
                missing_code="BRONZE_ARTIFACT_MISSING",
                missing_message=f"Batch '{batch.id}' has no Bronze raw payload URI.",
                hint="Verify S3 / RustFS Bronze WORM object availability.",
            )
            if uri_res.is_err:
                return Result.fail(uri_res.unwrap_err())
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=batch.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=1,
                    total_record_count=batch.raw_row_count,
                    window_start_utc=batch.received_at_utc,
                    window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                    correlation_id=batch.correlation_id or batch.id,
                    artifact_uri=uri_res.unwrap(),
                    dispatch_mode=_ReplayDispatchMode.BRONZE_BATCH,
                )
            )

        if self._raw_event_query is not None:
            raw_event = await self._raw_event_query.get_by_id(target_id)
            if raw_event is not None:
                return await self._resolve_raw_event_target(
                    raw_event, require_failed_or_quarantined=False
                )

        return Result.fail(_not_found_error(self.stage, target_id))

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
        if resolved.dispatch_mode is _ReplayDispatchMode.RAW_EVENT:
            return await self._dispatch_raw_event(
                resolved,
                new_trace_id=new_trace_id,
                parent_trace_id=parent_trace_id,
                actor_subject=actor_subject,
                reason=reason,
                payload_override=payload_override,
                replay_id=replay_id,
            )
        if resolved.dispatch_mode is _ReplayDispatchMode.SLICE_REFETCH:
            if self._temporal_ops is None:
                return Result.fail(
                    TransientError(
                        code="TEMPORAL_UNAVAILABLE",
                        message="Temporal operations adapter is not configured.",
                        remediation_hint="Wire EnergyTemporalOpsAdapter before slice replay.",
                    )
                )
            return await self._temporal_ops.trigger_slice_replay(
                job_id=resolved.job_id or resolved.target_id,
                slice_id=resolved.target_id,
                correlation_id=resolved.correlation_id,
                actor_subject=actor_subject,
                reason=reason,
                trace_id=new_trace_id,
                payload_override=payload_override,
            )
        if self._workflow_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Wire ReplayWorkflowDispatcherPort before INGRESS replay.",
                )
            )
        return await self._workflow_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.BRONZE_REPLAY.value,
            target_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=resolved.artifact_uri,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )


class QuarantineReplayProcessor(_BaseStageReplayProcessor):
    """Universal QUARANTINE checkpoint: bulk Parquet quarantine or failed/quarantined RawEventAudit."""

    stage = ReplayStage.QUARANTINE

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        loaded = await self._resolve_batch_for_target(target_id)
        if loaded is not None:
            batch, _ = loaded
            uri_res = await self._require_storage_artifact(
                batch.quarantine_uri,
                missing_code="NO_QUARANTINE_ARTIFACT",
                missing_message=f"Batch '{batch.id}' has no quarantine Parquet artifact to replay.",
                hint="Select a batch with quarantined_row_count > 0.",
            )
            if uri_res.is_err:
                return Result.fail(uri_res.unwrap_err())
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=batch.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=1,
                    total_record_count=batch.quarantined_row_count,
                    window_start_utc=batch.received_at_utc,
                    window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                    correlation_id=batch.correlation_id or batch.id,
                    artifact_uri=uri_res.unwrap(),
                    dispatch_mode=_ReplayDispatchMode.QUARANTINE_BATCH,
                )
            )

        if self._raw_event_query is not None:
            raw_event = await self._raw_event_query.get_by_id(target_id)
            if raw_event is not None:
                return await self._resolve_raw_event_target(
                    raw_event, require_failed_or_quarantined=True
                )

        return Result.fail(_not_found_error(self.stage, target_id))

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
        if resolved.dispatch_mode is _ReplayDispatchMode.RAW_EVENT:
            return await self._dispatch_raw_event(
                resolved,
                new_trace_id=new_trace_id,
                parent_trace_id=parent_trace_id,
                actor_subject=actor_subject,
                reason=reason,
                payload_override=payload_override,
                replay_id=replay_id,
            )
        if self._temporal_ops is None or resolved.artifact_uri is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Wire EnergyTemporalOpsAdapter before QUARANTINE replay.",
                )
            )
        return await self._temporal_ops.trigger_quarantine_reprocess(
            batch_id=resolved.target_id,
            quarantine_uri=resolved.artifact_uri,
            actor_subject=actor_subject,
            reason=reason,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )


class EgressReplayProcessor(_BaseStageReplayProcessor):
    """Universal EGRESS checkpoint: DeliveryLedgerEntry (MDM/ERP/OMS/HES) or Silver BatchManifest."""

    stage = ReplayStage.EGRESS

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        delivery: DeliveryLedgerEntry | None = await self._platform_ops.get_delivery_by_id(
            target_id
        )
        if delivery is not None:
            if delivery.status in (DeliveryStatus.DELIVERED, DeliveryStatus.IN_FLIGHT):
                return Result.fail(
                    ConflictError(
                        code="DELIVERY_NOT_REPLAYABLE",
                        message=(
                            f"Delivery '{delivery.id}' is currently {delivery.status.value} "
                            "and cannot be replayed."
                        ),
                        remediation_hint=(
                            "Only FAILED or RETRYING delivery ledger entries can be replayed."
                        ),
                    )
                )
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=delivery.id,
                    target_type=ReplayTargetType.RECORD,
                    affected_entity_count=1,
                    total_record_count=delivery.record_count,
                    window_start_utc=delivery.created_at_utc,
                    window_end_utc=delivery.updated_at_utc,
                    correlation_id=delivery.correlation_id or delivery.id,
                    artifact_uri=delivery.outbound_payload_uri,
                )
            )

        batch = await self._energy_ops.get_batch_by_id(target_id)
        if batch is not None:
            uri_res = await self._require_storage_artifact(
                batch.silver_uri,
                missing_code="SILVER_ARTIFACT_MISSING",
                missing_message=f"Batch '{batch.id}' has no Silver Parquet artifact for EGRESS replay.",
                hint="Run INGRESS normalization before replaying EGRESS delivery.",
            )
            if uri_res.is_err:
                return Result.fail(uri_res.unwrap_err())
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=batch.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=1,
                    total_record_count=batch.valid_row_count,
                    window_start_utc=batch.received_at_utc,
                    window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                    correlation_id=batch.correlation_id or batch.id,
                    artifact_uri=uri_res.unwrap(),
                )
            )

        return Result.fail(_not_found_error(self.stage, target_id))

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
        _ = (parent_trace_id, replay_id)
        if self._workflow_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Wire ReplayWorkflowDispatcherPort before EGRESS replay.",
                )
            )
        return await self._workflow_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=resolved.artifact_uri,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )
