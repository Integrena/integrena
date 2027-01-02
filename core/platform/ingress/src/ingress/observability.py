"""Bulk observability, DeliveryLedger, WorkflowLink & WorkflowIndex persistence for Ingress."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime

import structlog

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from audit.stream_archive.ports import StreamAuditTapFrame, StreamAuditTapPort
from correlation.links_domain import WorkflowLink, WorkflowLinkStatus
from correlation.links_ports import WorkflowLinkRepositoryPort
from delivery_ledger import DeliveryLedgerEntry, DeliveryLedgerRepositoryPort
from ingress.contracts import (
    INGRESS_STREAM_DIRECT_TASK_QUEUE,
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    IngressErrorCode,
)
from ingress.correlation_binder import LateLinkRecord
from seedwork import DomainError, JsonDict, Result, TransientError
from storage.ports import ObjectStoragePort, StorageLayer
from strace import TraceRecordLink, TraceRecordLinkRepositoryPort
from temporal import WorkflowExecutionStatus, WorkflowExecutionSummary
from temporal.index.ports import WorkflowIndexWritePort

logger = structlog.get_logger(__name__)

_STORAGE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")
_INLINE_SPILL_CHECK_THRESHOLD = INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES - 16_384


def _safe_storage_segment(raw: str, fallback: str) -> str:
    cleaned = _STORAGE_SEGMENT_RE.sub("_", raw.strip()).strip("._-")
    return cleaned[:120] if cleaned else fallback


def _raw_bytes_for_message(msg: InboundMessage) -> bytes:
    return json.dumps(msg.payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _status_for_disposition(disposition: InboundDisposition) -> RawEventStatus:
    if disposition is InboundDisposition.QUARANTINED:
        return RawEventStatus.QUARANTINED
    if disposition is InboundDisposition.PROCESSED:
        return RawEventStatus.NORMALIZED
    if disposition in (InboundDisposition.DUPLICATE, InboundDisposition.LATE):
        return RawEventStatus.NORMALIZED
    return RawEventStatus.RECEIVED


async def _tap_hot_audit_frames(
    *,
    stream_audit_tap: StreamAuditTapPort | None,
    messages: Sequence[InboundMessage],
    outcomes: Sequence[InboundOutcome],
    raw_bytes_override: Mapping[int, bytes] | None,
) -> dict[str, str]:
    """Publish raw inbound+outbound byte pairs to hot Kafka audit tap when wired."""
    if stream_audit_tap is None or not messages:
        return {}
    tap_frames: list[StreamAuditTapFrame] = []
    for idx, (msg, outcome) in enumerate(zip(messages, outcomes, strict=True)):
        in_bytes = (
            raw_bytes_override[idx]
            if raw_bytes_override is not None and idx in raw_bytes_override
            else _raw_bytes_for_message(msg)
        )
        out_bytes = outcome.emissions[0].payload_bytes if outcome.emissions else None
        tap_frames.append(
            StreamAuditTapFrame(
                trace_id=msg.trace_id,
                inbound_bytes=in_bytes,
                outbound_bytes=out_bytes,
                transform_meta={
                    "handler_key": msg.handler_key,
                    "transport": msg.transport.value,
                    "disposition": outcome.disposition.value,
                },
            )
        )
    tap_res = await stream_audit_tap.publish_tap_batch(tap_frames)
    if tap_res.is_err:
        logger.warning(
            "platform_ingress_audit_tap_failed",
            error_code=tap_res.unwrap_err().code,
        )
        return {}
    return {
        frame.trace_id: ref.to_uri()
        for frame, ref in zip(tap_frames, tap_res.unwrap(), strict=True)
    }


async def persist_inbound_observability(
    *,
    binding: InboundBindingConfig,
    messages: Sequence[InboundMessage],
    outcomes: Sequence[InboundOutcome],
    late_records: Sequence[LateLinkRecord],
    raw_event_repo: RawEventAuditRepositoryPort | None,
    delivery_ledger_repo: DeliveryLedgerRepositoryPort | None,
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    workflow_index_repo: WorkflowIndexWritePort | None,
    stream_audit_tap: StreamAuditTapPort | None,
    now_utc: datetime,
    record_raw_audits: bool,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
    object_storage: ObjectStoragePort | None = None,
    index_task_queue: str = INGRESS_STREAM_DIRECT_TASK_QUEUE,
    raw_bytes_override: Mapping[int, bytes] | None = None,
    child_workflow_id_override: str | None = None,
) -> Result[Mapping[str, str], DomainError]:
    """Persist RawEventAudit, DeliveryLedger, WorkflowLink & WorkflowIndex in bulk."""
    hot_refs_by_trace = await _tap_hot_audit_frames(
        stream_audit_tap=stream_audit_tap,
        messages=messages,
        outcomes=outcomes,
        raw_bytes_override=raw_bytes_override,
    )

    if record_raw_audits and raw_event_repo is not None:
        raw_audits: list[RawEventAudit] = []
        for idx, (msg, outcome) in enumerate(zip(messages, outcomes, strict=True)):
            hot_ref = hot_refs_by_trace.get(msg.trace_id)
            inline_fallback: JsonDict | None = msg.payload if hot_ref is None else None
            bronze_uri = msg.bronze_uri
            stored_bytes = msg.payload_bytes
            if (
                hot_ref is None
                and bronze_uri is None
                and msg.payload_bytes > _INLINE_SPILL_CHECK_THRESHOLD
            ):
                raw_bytes = (
                    raw_bytes_override[idx]
                    if raw_bytes_override is not None and idx in raw_bytes_override
                    else _raw_bytes_for_message(msg)
                )
                inline_bytes = (
                    len(json.dumps(inline_fallback, sort_keys=True).encode("utf-8"))
                    if inline_fallback is not None
                    else 0
                )
                effective_bytes = max(msg.payload_bytes, len(raw_bytes), inline_bytes)
                if effective_bytes > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
                    if object_storage is not None:
                        spill_res = await object_storage.put_partitioned(
                            layer=StorageLayer.BRONZE,
                            stream_name=_safe_storage_segment(
                                binding.handler_key.replace(".", "-"), "ingress-stream"
                            ),
                            batch_id=_safe_storage_segment(msg.trace_id, msg.payload_sha256[:32]),
                            data=raw_bytes,
                            extension="json",
                            content_type="application/json",
                            partition_date_utc=now_utc,
                        )
                        if spill_res.is_ok:
                            bronze_uri = spill_res.unwrap()
                            inline_fallback = None
                        else:
                            logger.error(
                                "platform_ingress_bronze_spill_failed",
                                trace_id=msg.trace_id,
                                handler_key=binding.handler_key,
                                error_code=spill_res.unwrap_err().code,
                            )
                    if bronze_uri is None:
                        inline_fallback = {
                            "truncated": True,
                            "originalPayloadBytes": effective_bytes,
                            "traceId": msg.trace_id,
                        }
                        stored_bytes = len(
                            json.dumps(inline_fallback, separators=(",", ":")).encode("utf-8")
                        )
            ev_status = _status_for_disposition(outcome.disposition)
            ev_processed = now_utc if ev_status is not RawEventStatus.RECEIVED else None
            rec_res = RawEventAudit.received(
                source_system=msg.source_system,
                event_type=msg.event_type,
                payload_sha256=msg.payload_sha256,
                payload_bytes=stored_bytes,
                received_at_utc=now_utc,
                trace_id=msg.trace_id,
                correlation_id=(
                    outcome.correlation_id_for_audit or msg.external_correlation_id or msg.trace_id
                ),
                request_payload_json=inline_fallback,
                bronze_uri=bronze_uri,
                payload_hot_ref=hot_ref,
                source_stream_ref=msg.source_stream_ref,
                remediation_hint=outcome.remediation_hint,
                status=ev_status,
                quarantine_reason_code=outcome.quarantine_code,
                processed_at_utc=ev_processed,
            )
            if rec_res.is_ok:
                raw_audits.append(rec_res.unwrap())
            else:
                logger.error(
                    "platform_ingress_raw_audit_build_failed",
                    trace_id=msg.trace_id,
                    handler_key=binding.handler_key,
                    error_code=rec_res.unwrap_err().code,
                )
        if raw_audits:
            save_res = await raw_event_repo.save_batch(raw_audits)
            if save_res.is_err:
                return Result.fail(
                    TransientError(
                        code=IngressErrorCode.AUDIT_PERSISTENCE_FAILED.value,
                        message=f"Bulk RawEventAudit persistence failed: {save_res.unwrap_err().message}",
                        remediation_hint="Verify PostgreSQL connectivity and retry batch.",
                    )
                )

    dlv_entries: list[DeliveryLedgerEntry] = []
    for msg, outcome in zip(messages, outcomes, strict=True):
        hot_ref = hot_refs_by_trace.get(msg.trace_id)
        for emission in outcome.emissions:
            entry_res = DeliveryLedgerEntry.delivered_direct(
                idempotency_key=emission.idempotency_key,
                target_system=emission.target_system,
                transport=emission.transport,
                payload_sha256=hashlib.sha256(emission.payload_bytes).hexdigest(),
                record_count=emission.record_count,
                delivered_at_utc=now_utc,
                entity_type=emission.entity_type,
                entity_id=emission.entity_id,
                contains_pii=emission.contains_pii,
                trace_id=msg.trace_id,
                correlation_id=msg.trace_id,
                http_status_code=emission.http_status_code,
                external_ack_id=emission.external_ack_id,
                request_payload_json=(emission.audit_json if hot_ref is None else None),
                response_payload_json=emission.response_payload_json,
                payload_hot_ref=hot_ref,
            )
            if entry_res.is_ok:
                dlv_entries.append(entry_res.unwrap())

    dlv_id_by_key: Mapping[str, str] = {}
    if dlv_entries and delivery_ledger_repo is not None:
        dlv_res = await delivery_ledger_repo.record_delivered_batch(dlv_entries)
        if dlv_res.is_err:
            return Result.fail(
                TransientError(
                    code=IngressErrorCode.LEDGER_PERSISTENCE_FAILED.value,
                    message=f"Bulk DeliveryLedger persistence failed: {dlv_res.unwrap_err().message}",
                    remediation_hint="Verify PostgreSQL connectivity and retry batch.",
                )
            )
        dlv_id_by_key = dlv_res.unwrap()

    if workflow_link_repo is not None:
        if late_records:
            late_res = await workflow_link_repo.record_late_response_links_batch(
                entries=[
                    (
                        rec.parent_link,
                        rec.child_workflow_id,
                        rec.child_workflow_type,
                        rec.child_trace_id,
                    )
                    for rec in late_records
                ],
                now_utc=now_utc,
            )
            if late_res.is_err:
                return Result.fail(late_res.unwrap_err())

        terminal_links: dict[str, tuple[WorkflowLinkStatus, datetime | None]] = {}
        terminal_types: dict[str, str] = {}
        replay_entries: list[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]] = []
        index_summaries: list[WorkflowExecutionSummary] = []

        for msg, outcome in zip(messages, outcomes, strict=True):
            if msg.matched_link is None and outcome.workflow_type_for_index is None:
                continue
            wf_id = child_workflow_id_override or msg.trace_id
            wf_type = (
                outcome.workflow_type_for_index
                or (msg.matched_link.child_workflow_type if msg.matched_link else None)
                or binding.handler_key
            )
            link_status = outcome.terminal_link_status or (
                WorkflowLinkStatus.COMPLETED
                if outcome.disposition is InboundDisposition.PROCESSED
                else WorkflowLinkStatus.FAILED
            )
            wf_status = (
                WorkflowExecutionStatus.COMPLETED
                if link_status is WorkflowLinkStatus.COMPLETED
                else WorkflowExecutionStatus.FAILED
            )
            if msg.matched_link is not None:
                if msg.is_replay_append:
                    replay_entries.append(
                        (msg.matched_link, wf_id, wf_type, msg.trace_id, link_status)
                    )
                else:
                    terminal_links[wf_id] = (link_status, now_utc)
                    terminal_types[wf_id] = wf_type
            if outcome.workflow_type_for_index is not None:
                index_summaries.append(
                    WorkflowExecutionSummary(
                        workflow_id=wf_id,
                        run_id=wf_id,
                        workflow_type=wf_type,
                        status=wf_status,
                        task_queue=index_task_queue,
                        start_time_utc=now_utc,
                        close_time_utc=now_utc,
                        execution_duration_ms=0,
                        history_length=0,
                    )
                )

        if replay_entries:
            rep_res = await workflow_link_repo.record_replay_links_batch(
                entries=replay_entries, now_utc=now_utc
            )
            if rep_res.is_err:
                return Result.fail(rep_res.unwrap_err())

        if terminal_links:
            rec_links = await workflow_link_repo.reconcile_terminal_children(
                child_statuses=terminal_links,
                child_workflow_types=terminal_types,
                now_utc=now_utc,
            )
            if rec_links.is_err:
                return Result.fail(rec_links.unwrap_err())

        if index_summaries and workflow_index_repo is not None:
            idx_res = await workflow_index_repo.upsert_executions(
                index_summaries, synced_at_utc=now_utc
            )
            if idx_res.is_err:
                logger.error(
                    "platform_ingress_workflow_index_upsert_failed",
                    error_code=idx_res.unwrap_err().code,
                )

    if trace_record_link_repo is not None:
        all_links: list[TraceRecordLink] = [
            link for outcome in outcomes for link in outcome.record_links
        ]
        if all_links:
            link_res = await trace_record_link_repo.bulk_upsert(all_links)
            if link_res.is_err:
                link_err = link_res.unwrap_err()
                logger.error(
                    "platform_ingress_trace_record_links_upsert_failed",
                    error_code=link_err.code,
                    retryable=link_err.retryable,
                    link_count=len(all_links),
                )
                if link_err.retryable:
                    return Result.fail(link_err)

    return Result.ok(dlv_id_by_key)


__all__ = ["persist_inbound_observability"]
