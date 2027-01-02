"""RawEventAudit replay activity handler for Temporal-backed sync and command raw events."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime

from temporalio import activity

from audit import RawEventAuditRepositoryPort, RawEventStatus
from energy.mappers.ingestors import EntityRecordIngestorRegistry
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import merge_json_override
from seedwork import JsonDict, ReplayKind, utc_now
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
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
    if activity.in_activity():
        activity.heartbeat(f"raw_event_replay:{cmd.target_id}")

    raw_event = await raw_event_repo.get_by_id(cmd.target_id)
    if raw_event is None:
        raise_temporal_non_retryable_error(
            code="RAW_EVENT_NOT_FOUND",
            message=f"RawEventAudit '{cmd.target_id}' was not found.",
        )

    base_payload: JsonDict | None = raw_event.request_payload_json
    if base_payload is None:
        uri = cmd.artifact_uri or raw_event.bronze_uri
        if not uri:
            raise_temporal_non_retryable_error(
                code="RAW_EVENT_PAYLOAD_MISSING",
                message=f"RawEventAudit '{raw_event.id}' has neither inline JSON nor bronze_uri.",
            )
        blob_res = await object_storage.get_bytes(uri)
        if blob_res.is_err:
            raise_temporal_for_domain_error(blob_res.unwrap_err())
        try:
            decoded = json.loads(blob_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise_temporal_non_retryable_error(
                code="RAW_EVENT_JSON_INVALID",
                message=f"Bronze artifact '{uri}' is not valid JSON: {exc}",
            )
        if not isinstance(decoded, dict):
            raise_temporal_non_retryable_error(
                code="RAW_EVENT_JSON_INVALID",
                message=f"Bronze artifact '{uri}' must decode to a JSON object.",
            )
        base_payload = decoded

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
