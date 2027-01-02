"""RawEventAudit replay activity handler for Temporal-backed sync and command raw events."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from audit import (
    RawEventAuditRepositoryPort,
    RawEventStatus,
    load_raw_event_json_payload,
)
from energy.mappers.ingestors import EntityRecordIngestorRegistry
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import merge_json_override
from seedwork import JsonDict, ReplayKind, utc_now
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error, safe_heartbeat
from temporal.errors import raise_temporal_for_domain_error


def _extract_records(payload: JsonDict) -> list[JsonDict]:
    raw_records = payload.get("records")
    if isinstance(raw_records, list):
        return [item for item in raw_records if isinstance(item, dict)]
    return [payload]


async def execute_raw_event_replay(
    cmd: ReplayWorkflowInput,
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort,
    ingestor_registry: EntityRecordIngestorRegistry | None,
    clock: Callable[[], datetime] = utc_now,
) -> ReplayWorkflowOutcomeDto:
    """Replay a captured RawEventAudit row through its registered canonical entity ingestor."""
    if raw_event_repo is None or ingestor_registry is None:
        raise_temporal_non_retryable_error(
            code="RAW_EVENT_REPLAY_UNCONFIGURED",
            message="raw_event_repo and ingestor_registry are required for RAW_EVENT_REPLAY.",
        )
    safe_heartbeat(f"raw_event_replay:{cmd.target_id}")

    loaded_res = await load_raw_event_json_payload(
        raw_event_repo,
        object_storage,
        raw_event_id=cmd.target_id,
        bronze_uri=cmd.artifact_uri,
    )
    if loaded_res.is_err:
        raise_temporal_for_domain_error(loaded_res.unwrap_err())
    raw_event, base_payload = loaded_res.unwrap()
    if raw_event is None:
        raise_temporal_non_retryable_error(
            code="RAW_EVENT_NOT_FOUND",
            message=f"RawEventAudit '{cmd.target_id}' was not found.",
        )

    effective_payload = merge_json_override(base_payload, cmd.payload_override)
    canonical_entity = (
        str(effective_payload.get("canonical_entity_type") or "").strip() or raw_event.event_type
    )
    ingestor = ingestor_registry.resolve(canonical_entity)
    if ingestor is None:
        raise_temporal_non_retryable_error(
            code="UNSUPPORTED_RAW_EVENT_ENTITY",
            message=f"No entity ingestor registered for '{canonical_entity}'.",
        )

    now = clock()
    records = _extract_records(effective_payload)
    ingested_count = 0
    for rec in records:
        ingest_res = await ingestor.ingest_record(
            record=rec,
            correlation_id=cmd.correlation_id or raw_event.correlation_id or cmd.trace_id or "",
            now_utc=now,
            source_event_id=raw_event.id,
        )
        if ingest_res.is_err:
            raise_temporal_for_domain_error(ingest_res.unwrap_err())
        ingested_count += 1

    if raw_event.can_transition_to(RawEventStatus.NORMALIZED):
        norm_res = raw_event.mark_normalized(processed_at_utc=now)
        if norm_res.is_ok:
            save_res = await raw_event_repo.save(norm_res.unwrap())
            if save_res.is_err:
                raise_temporal_for_domain_error(save_res.unwrap_err())

    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.RAW_EVENT_REPLAY.value,
        target_id=raw_event.id,
        status="COMPLETED",
        detail=(
            f"Replayed RawEventAudit '{raw_event.id}' ({canonical_entity}, "
            f"records={ingested_count})"
        ),
        promoted_row_count=ingested_count,
    )


__all__ = ["execute_raw_event_replay"]
