"""Bulk PostgreSQL observability & terminal-state persistence for Profile Read Kafka streams."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from datetime import datetime

import structlog

from audit import RawEventAudit, RawEventStatus
from correlation import WorkflowLink, WorkflowLinkStatus
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from energy.domain.models import (
    EnergyEntity,
    ProfileReadCommandTerminalUpdate,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read._stream_frames import ParsedStreamFrame, decode_stream_frame
from energy.use_cases.profile_read.contracts import PROFILE_READ_STREAM_DIRECT_TASK_QUEUE
from runtime.worker import RuntimeContext
from seedwork import JsonDict
from temporal import WorkflowExecutionStatus, WorkflowExecutionSummary

logger = structlog.get_logger(__name__)

CALLBACK_KAFKA_EVENT_TYPE = "energy.profile_read.callback.kafka"


async def persist_profile_stream_batch_observability(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    frames: Sequence[ParsedStreamFrame],
    outbound_frames: Sequence[ParsedStreamFrame],
    late_entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
    hot_refs_by_trace: Mapping[str, str],
    target_system: str,
    now_utc: datetime,
) -> bool:
    """Persist raw_event_audit, delivery_ledger, commands, links & workflow index in bulk."""
    raw_audits: list[RawEventAudit] = []
    for f in frames:
        hot_ref = hot_refs_by_trace.get(f.trace_id)
        inline_fallback: JsonDict | None = (
            {"raw": f.msg.payload_bytes.decode("utf-8", errors="replace")}
            if hot_ref is None
            else None
        )
        src_sys = f.parsed.vendor if f.parsed and f.parsed.vendor else "hes_kafka"
        ev_status = (
            RawEventStatus.QUARANTINED
            if f.quarantine_code is not None
            else (
                RawEventStatus.NORMALIZED if f.transformed is not None else RawEventStatus.RECEIVED
            )
        )
        ev_processed = now_utc if ev_status is not RawEventStatus.RECEIVED else None
        rec_res = RawEventAudit.received(
            source_system=src_sys,
            event_type=CALLBACK_KAFKA_EVENT_TYPE,
            payload_sha256=f.inbound_sha256,
            payload_bytes=len(f.msg.payload_bytes),
            received_at_utc=now_utc,
            trace_id=f.trace_id,
            correlation_id=(f.batch.request_id if f.batch is not None else f.trace_id),
            request_payload_json=inline_fallback,
            payload_hot_ref=hot_ref,
            source_stream_ref=f.source_stream_ref,
            remediation_hint=f.remediation_hint,
            status=ev_status,
            quarantine_reason_code=f.quarantine_code,
            processed_at_utc=ev_processed,
        )
        if rec_res.is_ok:
            raw_audits.append(rec_res.unwrap())

    if raw_audits:
        save_res = await ctx.raw_event_repo.save_batch(raw_audits)
        if save_res.is_err:
            logger.error(
                "profile_read_stream_raw_audit_save_failed",
                error_code=save_res.unwrap_err().code,
            )
            return False

    dlv_entries: list[DeliveryLedgerEntry] = []
    frame_idem_keys: list[tuple[ParsedStreamFrame, str, str | None]] = []
    for f in outbound_frames:
        if f.command is None or f.batch is None or f.transformed is None:
            continue
        hot_ref = hot_refs_by_trace.get(f.trace_id)
        term_key = (
            f"pr:{f.batch.id}:{f.command.tracking_id}:replay:{f.replay_id}"
            if f.replay_id
            else f"pr:{f.batch.id}:{f.command.tracking_id}:terminal"
        )
        term_res = DeliveryLedgerEntry.delivered_direct(
            idempotency_key=term_key,
            target_system=target_system,
            transport=DeliveryTransport.KAFKA,
            payload_sha256=hashlib.sha256(f.transformed.outcome_bytes).hexdigest(),
            record_count=len(f.transformed.captures),
            delivered_at_utc=now_utc,
            entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
            entity_id=f.command.id,
            contains_pii=False,
            trace_id=f.trace_id,
            correlation_id=f.trace_id,
            request_payload_json=(f.transformed.outcome_audit_json if hot_ref is None else None),
            payload_hot_ref=hot_ref,
        )
        if term_res.is_ok:
            dlv_entries.append(term_res.unwrap())

        status_key: str | None = None
        if f.transformed.status_bytes is not None and f.transformed.status_audit_json is not None:
            status_key = f"pr:{f.batch.id}:{f.command.tracking_id}:status"
            st_res = DeliveryLedgerEntry.delivered_direct(
                idempotency_key=status_key,
                target_system=target_system,
                transport=DeliveryTransport.KAFKA,
                payload_sha256=hashlib.sha256(f.transformed.status_bytes).hexdigest(),
                record_count=1,
                delivered_at_utc=now_utc,
                entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
                entity_id=f.command.id,
                contains_pii=False,
                trace_id=f.trace_id,
                correlation_id=f.trace_id,
                request_payload_json=f.transformed.status_audit_json,
            )
            if st_res.is_ok:
                dlv_entries.append(st_res.unwrap())
        frame_idem_keys.append((f, term_key, status_key))

    dlv_id_by_key: Mapping[str, str] = {}
    if dlv_entries:
        dlv_res = await ctx.delivery_ledger_repo.record_delivered_batch(dlv_entries)
        if dlv_res.is_err:
            logger.error(
                "profile_read_stream_delivery_ledger_failed",
                error_code=dlv_res.unwrap_err().code,
            )
            return False
        dlv_id_by_key = dlv_res.unwrap()

    if frame_idem_keys:
        cmd_updates = [
            ProfileReadCommandTerminalUpdate(
                command_id=f.command.id,
                status=f.transformed.command_status,
                attempts_used=f.command.attempts_used,
                records_published=len(f.transformed.captures),
                delivery_ledger_id=dlv_id_by_key.get(term_key),
                status_delivery_ledger_id=(dlv_id_by_key.get(status_key) if status_key else None),
                bronze_uri=f.command.bronze_uri,
                hes_vendor=f.parsed.vendor if f.parsed else f.command.hes_vendor,
                hes_connection_id=f.command.hes_connection_id,
                error_code=f.transformed.error_code,
                error_message=f.transformed.error_message,
            )
            for f, term_key, status_key in frame_idem_keys
            if f.command is not None and f.transformed is not None
        ]
        term_cmd_res = await profile_repo.mark_commands_terminal_batch(
            updates=cmd_updates, now_utc=now_utc
        )
        if term_cmd_res.is_err:
            logger.error(
                "profile_read_stream_commands_terminal_failed",
                error_code=term_cmd_res.unwrap_err().code,
            )
            return False
        fin_res = await profile_repo.finalize_batches_bulk(
            batch_ids=[f.batch.id for f, _, _ in frame_idem_keys if f.batch is not None],
            now_utc=now_utc,
        )
        if fin_res.is_err:
            logger.error(
                "profile_read_stream_finalize_batches_failed",
                error_code=fin_res.unwrap_err().code,
            )
            return False

    if ctx.workflow_link_repo is None:
        logger.error("profile_read_stream_missing_workflow_link_repo")
        return False
    if late_entries:
        late_res = await ctx.workflow_link_repo.record_late_callback_links_batch(
            entries=late_entries, now_utc=now_utc
        )
        if late_res.is_err:
            logger.error(
                "profile_read_stream_late_links_failed",
                error_code=late_res.unwrap_err().code,
            )
            return False

    terminal_links: dict[str, tuple[WorkflowLinkStatus, datetime | None]] = {}
    terminal_types: dict[str, str] = {}
    replay_entries: list[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]] = []
    index_summaries: list[WorkflowExecutionSummary] = []
    for f in frames:
        if f.bound_link is None:
            continue
        wf_type = f.kafka_wf_type or f.bound_link.child_workflow_type or CALLBACK_KAFKA_EVENT_TYPE
        if f.transformed is not None:
            link_status = f.transformed.link_status
            wf_status = (
                WorkflowExecutionStatus.COMPLETED
                if link_status is WorkflowLinkStatus.COMPLETED
                else WorkflowExecutionStatus.FAILED
            )
        else:
            link_status = WorkflowLinkStatus.FAILED
            wf_status = WorkflowExecutionStatus.FAILED
        if f.is_replay_append:
            replay_entries.append((f.bound_link, f.trace_id, wf_type, f.trace_id, link_status))
        else:
            terminal_links[f.trace_id] = (link_status, now_utc)
            terminal_types[f.trace_id] = wf_type
        index_summaries.append(
            WorkflowExecutionSummary(
                workflow_id=f.trace_id,
                run_id=f.trace_id,
                workflow_type=wf_type,
                status=wf_status,
                task_queue=PROFILE_READ_STREAM_DIRECT_TASK_QUEUE,
                start_time_utc=now_utc,
                close_time_utc=now_utc,
                execution_duration_ms=0,
                history_length=0,
            )
        )

    if replay_entries:
        rep_res = await ctx.workflow_link_repo.record_replay_links_batch(
            entries=replay_entries, now_utc=now_utc
        )
        if rep_res.is_err:
            logger.error(
                "profile_read_stream_replay_links_failed",
                error_code=rep_res.unwrap_err().code,
            )
            return False

    if terminal_links:
        reconcile_res = await ctx.workflow_link_repo.reconcile_terminal_children(
            child_statuses=terminal_links,
            child_workflow_types=terminal_types,
            now_utc=now_utc,
        )
        if reconcile_res.is_err:
            logger.error(
                "profile_read_stream_reconcile_links_failed",
                error_code=reconcile_res.unwrap_err().code,
            )
            return False

    if index_summaries and ctx.workflow_index_repo is not None:
        idx_res = await ctx.workflow_index_repo.upsert_executions(
            index_summaries, synced_at_utc=now_utc
        )
        if idx_res.is_err:
            logger.error(
                "profile_read_stream_index_upsert_failed",
                error_code=idx_res.unwrap_err().code,
            )
    return True


__all__ = [
    "CALLBACK_KAFKA_EVENT_TYPE",
    "ParsedStreamFrame",
    "decode_stream_frame",
    "persist_profile_stream_batch_observability",
]
