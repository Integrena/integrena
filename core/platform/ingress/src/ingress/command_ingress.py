"""Single Root-1 HTTP/API Command Ingress auditing (>100 KiB Bronze spill) & workflow dispatch."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from seedwork import DomainError, JsonDict, Result, TransientError
from storage.ports import ObjectStoragePort, StorageLayer


class CommandWorkflowDispatcherPort(Protocol):
    """Narrow structural port satisfied by IngressTemporalDispatcherPort for workflow start."""

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
    ) -> Result[str, DomainError]: ...


@dataclass(frozen=True, slots=True)
class PersistedCommandReceipt[BatchT]:
    """Result returned by a solution's idempotent store-before-forward persistence hook."""

    batch: BatchT
    is_replay: bool
    needs_workflow_dispatch: bool
    workflow_type: str
    workflow_id: str
    workflow_payload: JsonDict


async def record_command_intake_audit(
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    stream_name: str,
    batch_id: str,
    source_system: str,
    event_type: str,
    trace_id: str,
    correlation_id: str,
    raw_body: JsonDict,
    response_preview: JsonDict,
    now_utc: datetime,
    http_status_code: int = 202,
) -> str | None:
    """Persist RawEventAudit for bulk command intake, spilling oversized payloads to Bronze."""
    if raw_event_repo is None:
        return None
    raw_bytes = json.dumps(raw_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    inline_req: JsonDict | None = raw_body
    bronze_uri: str | None = None
    if len(raw_bytes) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
        inline_req = None
        if object_storage is not None:
            spill_res = await object_storage.put_partitioned(
                layer=StorageLayer.BRONZE,
                stream_name=stream_name,
                batch_id=batch_id,
                data=raw_bytes,
                extension="json",
                content_type="application/json",
                partition_date_utc=now_utc,
            )
            if spill_res.is_ok:
                bronze_uri = spill_res.unwrap()
    ev_res = RawEventAudit.received(
        source_system=source_system,
        event_type=event_type,
        payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
        payload_bytes=len(raw_bytes),
        received_at_utc=now_utc,
        trace_id=trace_id,
        correlation_id=correlation_id,
        http_status_code=http_status_code,
        request_payload_json=inline_req,
        response_payload_json=response_preview,
        bronze_uri=bronze_uri,
        status=RawEventStatus.NORMALIZED,
        processed_at_utc=now_utc,
    )
    if ev_res.is_err:
        return None
    save_res = await raw_event_repo.save(ev_res.unwrap())
    return save_res.unwrap().id if save_res.is_ok else None


async def execute_audited_command_intake[BatchT](
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    dispatcher: CommandWorkflowDispatcherPort | None,
    stream_name: str,
    batch_id: str,
    source_system: str,
    event_type: str,
    trace_id: str,
    correlation_id: str,
    raw_body: JsonDict,
    response_preview: JsonDict,
    now_utc: datetime,
    persist_fn: Callable[
        [str | None], Awaitable[Result[PersistedCommandReceipt[BatchT], DomainError]]
    ],
    unavailable_error_code: str = "TEMPORAL_UNAVAILABLE",
) -> Result[PersistedCommandReceipt[BatchT], DomainError]:
    """Audit raw request (>100 KiB Bronze spill), durably persist batch, and start workflow."""
    raw_event_id = await record_command_intake_audit(
        raw_event_repo=raw_event_repo,
        object_storage=object_storage,
        stream_name=stream_name,
        batch_id=batch_id,
        source_system=source_system,
        event_type=event_type,
        trace_id=trace_id,
        correlation_id=correlation_id,
        raw_body=raw_body,
        response_preview=response_preview,
        now_utc=now_utc,
    )
    persist_res = await persist_fn(raw_event_id)
    if persist_res.is_err:
        return Result.fail(persist_res.unwrap_err())
    receipt = persist_res.unwrap()
    if receipt.needs_workflow_dispatch:
        if dispatcher is None:
            return Result.fail(
                TransientError(
                    code=unavailable_error_code,
                    message="Temporal workflow dispatcher is not configured on this API instance.",
                    remediation_hint=(
                        "Verify Temporal connectivity and replay the identical requestId once recovered."
                    ),
                )
            )
        start_res = await dispatcher.start_command_workflow(
            workflow_type=receipt.workflow_type,
            workflow_id=receipt.workflow_id,
            payload=receipt.workflow_payload,
        )
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
    return Result.ok(receipt)


__all__ = [
    "CommandWorkflowDispatcherPort",
    "PersistedCommandReceipt",
    "execute_audited_command_intake",
    "record_command_intake_audit",
]
