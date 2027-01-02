"""Step 2 (Receive from HES), MDM Result Delivery, Signals, Finalization & Expiry Sweeper."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol

import structlog
from temporalio.exceptions import ApplicationError

from audit import load_raw_event_json_payload, mark_raw_event_normalized_best_effort
from connectors.runtime.result_delivery import (
    ResultDeliveryRequest,
    ResultDeliveryTransportPort,
    ResultPayloadPart,
)
from correlation import (
    WorkflowLink,
    WorkflowLinkStatus,
    format_scoped_correlation_key,
    parse_scoped_correlation_key,
)
from delivery_ledger import DeliveryReceipt, DeliveryStatus
from energy.domain.catalog import ENERGY_MDM_RESULT_TOPIC
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectReasonCode,
    EnergyConnectionCategory,
    EnergyEntity,
)
from energy.domain.rules import classify_hes_terminal_outcome
from energy.mappers.mdms_profile_kafka.command_payloads import build_mdm_result_parts
from energy.use_cases.remote_disconnection.dispatch import (
    DisconnectActivityDeps,
    best_effort_hes_cancel,
    ensure_utc,
    is_retryable_delivery_error,
    load_all_batch_commands,
    load_batch_or_raise,
    mark_payment_group_correlation_terminal,
    raise_for_retryable_delivery_error,
    record_command_trace_links,
)
from energy.use_cases.remote_disconnection.workflow import (
    REMOTE_DISCONNECT_INBOUND_EVENT_TYPE,
    REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    DisconnectWorkflowOutcomeStatus,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    ProcessDisconnectResponseInput,
    ProcessDisconnectResponseOutcomeDto,
    ProcessPaymentSignalsRequestDto,
    ProcessPaymentSignalsResultDto,
    RemoteDisconnectInboundOutcome,
)
from ingress import (
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
    execute_single_claim_check_outcome,
)
from seedwork import DomainError, JsonDict, Result, optional_non_empty_str
from strace import TraceRecordLink
from temporal import raise_temporal_for_domain_error, safe_heartbeat

logger = structlog.get_logger(__name__)

_FINALIZE_FLUSH_CHUNK_SIZE = 200
_ORPHAN_DISCONNECT_RESPONSE_CODE = "DISCONNECT_RESPONSE_ORPHAN_COMMAND"
_MDM_RESULT_ERROR_PREFIX = "MDM_RESULT"
_MDM_RESULT_TARGET_LABEL = "MDM"
_MDM_RESULT_EVENT_TYPE_PREFIX = "mdm.command"


class MdmResultEventKind(StrEnum):
    """Canonical outbound MDM result event kinds emitted by remote disconnect activities."""

    COMMAND_RESULT = "COMMAND_RESULT"
    BATCH_COMPLETED = "BATCH_COMPLETED"
    AGGREGATED_FINAL = "AGGREGATED_FINAL"


class _ExpireOverdueLinksCapable(Protocol):
    async def expire_overdue_links(
        self, *, expired_links: Sequence[WorkflowLink], now_utc: datetime
    ) -> int: ...


def extract_disconnect_correlation_key(message: InboundMessage) -> str | None:
    """Return ``{vendor}:{hes_command_id}`` or fallback ``command_id`` for WorkflowLink binding."""
    payload = message.payload
    hes_vendor = optional_non_empty_str(payload.get("hes_vendor"))
    hes_cmd_id = optional_non_empty_str(payload.get("hes_command_id"))
    cmd_id = optional_non_empty_str(payload.get("command_id"))
    if hes_vendor and hes_cmd_id:
        return format_scoped_correlation_key(hes_vendor, hes_cmd_id)
    if cmd_id:
        return cmd_id
    if hes_cmd_id and message.source_system and message.source_system.strip():
        return format_scoped_correlation_key(message.source_system, hes_cmd_id)
    return optional_non_empty_str(payload.get("correlation_key"))


def extract_disconnect_vendor(message: InboundMessage) -> str | None:
    """Return normalized HES vendor for unbound stream correlation scoping, or None."""
    payload = message.payload
    hes_vendor = optional_non_empty_str(payload.get("hes_vendor")) or optional_non_empty_str(
        payload.get("vendor")
    )
    return hes_vendor.lower() if hes_vendor else None


def parse_hes_response_payload(
    payload: JsonDict,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    """Normalize an inbound HES response JSON payload into a canonical terminal outcome."""
    raw_status = str(payload.get("status") or payload.get("outcome") or "")
    raw_reason = str(payload.get("reason_code") or payload.get("error_code") or "")
    detail = str(
        payload.get("detail") or payload.get("message") or payload.get("outcome_detail") or ""
    )
    return classify_hes_terminal_outcome(
        raw_status=raw_status,
        raw_reason=raw_reason,
        detail=detail,
        default_success_detail="HES confirmed asynchronous meter disconnection.",
        missing_status_detail="HES response omitted required 'status' field (fail-closed).",
        failure_prefix="HES reported failure status",
    )


# ---------------------------------------------------------------------------
# MDM Result Delivery Helpers
# ---------------------------------------------------------------------------


async def deliver_mdm_command_result(
    transport: ResultDeliveryTransportPort,
    *,
    batch: DeviceCommandBatch,
    commands: tuple[DeviceCommand, ...],
    event_kind: str,
    idempotency_key: str,
    correlation_id: str,
) -> Result[DeliveryReceipt, DomainError]:
    """Serialize DeviceCommandBatch via pure mapper and deliver through Root-2 result transport."""
    serialized_parts = build_mdm_result_parts(
        batch=batch,
        commands=commands,
        event_kind=event_kind,
        correlation_id=correlation_id,
    )
    wire_parts = tuple(
        ResultPayloadPart(
            payload_dict=p.payload_dict,
            payload_bytes=p.payload_bytes,
            record_count=p.record_count,
        )
        for p in serialized_parts
    )
    return await transport.deliver(
        ResultDeliveryRequest(
            batch_id=batch.id,
            external_batch_id=batch.external_batch_id,
            source_system=batch.source_system,
            result_transport=batch.callback_transport,
            result_target=batch.callback_target,
            entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
            event_kind=event_kind,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            command_count=len(commands),
            parts=wire_parts,
            connection_category=EnergyConnectionCategory.MDM.value,
            default_kafka_topic=ENERGY_MDM_RESULT_TOPIC,
            error_code_prefix=_MDM_RESULT_ERROR_PREFIX,
            target_label=_MDM_RESULT_TARGET_LABEL,
            event_type_prefix=_MDM_RESULT_EVENT_TYPE_PREFIX,
        )
    )


async def deliver_streaming_result(
    deps: DisconnectActivityDeps,
    *,
    batch: DeviceCommandBatch,
    cmd: DeviceCommand,
    correlation_id: str,
) -> DeviceCommand:
    if (
        batch.response_mode is not CommandResponseMode.STREAMING
        or cmd.mdm_callback_delivery_id is not None
    ):
        return cmd
    cb_res = await deliver_mdm_command_result(
        deps.mdm_result_transport,
        batch=batch,
        commands=(cmd,),
        event_kind=MdmResultEventKind.COMMAND_RESULT.value,
        idempotency_key=f"mdm-cb:{batch.id}:{cmd.id}",
        correlation_id=correlation_id,
    )
    if cb_res.is_err:
        err = cb_res.unwrap_err()
        if is_retryable_delivery_error(err):
            raise_for_retryable_delivery_error(err)
        logger.error(
            "disconnect_streaming_result_failed",
            batch_id=batch.id,
            command_id=cmd.id,
            error_code=err.code,
            error=err.message,
        )
        return cmd
    updated = replace(cmd, mdm_callback_delivery_id=cb_res.unwrap().delivery_ledger_id)
    save_res = await deps.command_repo.save_commands((updated,))
    if save_res.is_err:
        raise_temporal_for_domain_error(save_res.unwrap_err())
    saved_cmds = save_res.unwrap()
    return saved_cmds[0] if saved_cmds else updated


async def deliver_final_batch_result(
    deps: DisconnectActivityDeps,
    *,
    batch: DeviceCommandBatch,
    commands: Sequence[DeviceCommand],
    correlation_id: str,
) -> tuple[bool, str | None]:
    event_kind = (
        MdmResultEventKind.BATCH_COMPLETED.value
        if batch.response_mode is CommandResponseMode.STREAMING
        else MdmResultEventKind.AGGREGATED_FINAL.value
    )
    cb_res = await deliver_mdm_command_result(
        deps.mdm_result_transport,
        batch=batch,
        commands=tuple(commands),
        event_kind=event_kind,
        idempotency_key=f"mdm-cb-final:{batch.id}",
        correlation_id=correlation_id,
    )
    if cb_res.is_ok:
        return True, cb_res.unwrap().delivery_ledger_id
    cb_err = cb_res.unwrap_err()
    if is_retryable_delivery_error(cb_err):
        raise_for_retryable_delivery_error(cb_err)
    logger.error(
        "disconnect_final_result_failed",
        batch_id=batch.id,
        event_kind=event_kind,
        error_code=cb_err.code,
        error=cb_err.message,
    )
    return False, None


async def sweep_and_deliver_final_results(
    deps: DisconnectActivityDeps,
    *,
    batch: DeviceCommandBatch,
    correlation_id: str,
) -> tuple[bool, str | None]:
    """Sweep any unsent streaming command results and deliver the idempotent final batch result."""
    final_commands = await load_all_batch_commands(deps, batch.id)
    if batch.response_mode is CommandResponseMode.STREAMING:
        swept: list[DeviceCommand] = []
        for idx, final_cmd in enumerate(final_commands):
            if final_cmd.mdm_callback_delivery_id is None:
                safe_heartbeat(("finalize_stream_sweep", idx))
                swept.append(
                    await deliver_streaming_result(
                        deps,
                        batch=batch,
                        cmd=final_cmd,
                        correlation_id=correlation_id,
                    )
                )
            else:
                swept.append(final_cmd)
        final_commands = swept
    return await deliver_final_batch_result(
        deps,
        batch=batch,
        commands=final_commands,
        correlation_id=correlation_id,
    )


# ---------------------------------------------------------------------------
# Payment Signals & Batch Finalization
# ---------------------------------------------------------------------------


async def process_payment_signals(
    deps: DisconnectActivityDeps, req: ProcessPaymentSignalsRequestDto
) -> ProcessPaymentSignalsResultDto:
    """Process pre-dispatch CIS payment-cleared signals while waiting for regulatory window."""
    batch = await load_batch_or_raise(
        deps,
        req.batch_id,
        remediation_hint="Verify batch exists before processing payment signals.",
    )
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    processed = 0
    cached_all: list[DeviceCommand] | None = None

    for idx, pay_sig in enumerate(req.payment_signals):
        safe_heartbeat(("payment_signal", idx))
        payload: JsonDict = {}
        if pay_sig.raw_event_id.strip() or pay_sig.bronze_uri:
            loaded = await load_raw_event_json_payload(
                deps.raw_event_repo,
                deps.object_storage,
                raw_event_id=pay_sig.raw_event_id,
                bronze_uri=pay_sig.bronze_uri,
            )
            if loaded.is_err:
                raise_temporal_for_domain_error(loaded.unwrap_err())
            _, payload = loaded.unwrap()

        clean_acct = (
            optional_non_empty_str(pay_sig.account_number)
            or optional_non_empty_str(payload.get("account_number"))
            or optional_non_empty_str(pay_sig.correlation_key)
        )
        clean_serial = optional_non_empty_str(pay_sig.meter_serial) or optional_non_empty_str(
            payload.get("meter_serial")
        )
        pay_ref = optional_non_empty_str(pay_sig.payment_reference) or optional_non_empty_str(
            payload.get("payment_reference")
        )
        detail = (
            f"Skipped: payment cleared mid-wait (ref={pay_ref})."
            if pay_ref
            else "Skipped: payment cleared prior to HES disconnect dispatch."
        )

        candidates: list[DeviceCommand] = []
        if clean_acct:
            candidates.extend(
                await deps.command_repo.list_commands_by_batch_and_accounts(batch.id, (clean_acct,))
            )
        if clean_serial and not candidates:
            if cached_all is None:
                cached_all = await load_all_batch_commands(deps, batch.id)
            candidates.extend(
                c
                for c in cached_all
                if c.meter_serial == clean_serial
                and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
            )

        seen_ids: set[str] = set()
        for cmd in candidates:
            if cmd.id in seen_ids or cmd.status not in (
                DeviceCommandStatus.PENDING,
                DeviceCommandStatus.WAITING_WINDOW,
            ):
                continue
            seen_ids.add(cmd.id)
            term_res = cmd.mark_terminal(
                status=DeviceCommandStatus.SKIPPED,
                reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
                detail=detail,
                completed_at_utc=now_utc,
            )
            if term_res.is_err:
                continue
            saved = await deps.command_repo.save_commands((term_res.unwrap(),))
            if saved.is_err:
                raise_temporal_for_domain_error(saved.unwrap_err())
            await mark_payment_group_correlation_terminal(deps, command_id=cmd.id, now_utc=now_utc)
            if saved.unwrap():
                await deliver_streaming_result(
                    deps, batch=batch, cmd=saved.unwrap()[0], correlation_id=req.correlation_id
                )
                processed += 1
        await mark_raw_event_normalized_best_effort(
            deps.raw_event_repo,
            pay_sig.raw_event_id,
            now_utc=now_utc,
            log_prefix="disconnect_raw_event",
        )
    return ProcessPaymentSignalsResultDto(processed_payment_signals=processed)


async def finalize_disconnect_batch(
    deps: DisconnectActivityDeps, req: FinalizeDisconnectBatchRequestDto
) -> FinalizeDisconnectBatchResultDto:
    """Finalize batch when all commands are terminal (or cancel/expire remaining commands)."""
    batch = await load_batch_or_raise(
        deps, req.batch_id, remediation_hint="Verify batch exists before finalization."
    )
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
    policy = await deps.policy_repo.get_policy(effective_policy_key)
    cancel_hes_on_expiry = policy.cancel_hes_on_expiry if policy is not None else True

    is_cancelled = req.finalization_reason is FinalizationReason.CANCELLED
    is_expired_before_window = req.finalization_reason is FinalizationReason.EXPIRED_BEFORE_WINDOW
    force_close = req.finalization_reason is not FinalizationReason.DISPATCH_COMPLETED

    if force_close:
        if is_cancelled and deps.workflow_link_repo is not None and batch.temporal_workflow_id:
            cancel_links = await deps.workflow_link_repo.cancel_waiting_links_by_parent(
                parent_workflow_id=batch.temporal_workflow_id, now_utc=now_utc
            )
            if cancel_links.is_err:
                logger.error(
                    "disconnect_cancel_waiting_links_failed",
                    batch_id=batch.id,
                    error_code=cancel_links.unwrap_err().code,
                )

        commands = await load_all_batch_commands(deps, batch.id)
        to_persist: list[DeviceCommand] = []
        for idx, cmd in enumerate(commands):
            if idx % 50 == 0:
                safe_heartbeat(("finalize", idx))
            if cmd.is_terminal:
                continue
            completed_at = max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
            if is_cancelled:
                if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC and cmd.hes_command_id:
                    safe_heartbeat(("finalize_hes_cancel", idx, cmd.id))
                    await best_effort_hes_cancel(
                        deps,
                        batch_id=batch.id,
                        cmd=cmd,
                        reason=req.cancel_reason or "Cancelled by operator",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.CANCELLED,
                    reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
                    detail=req.cancel_reason or "Cancelled by operator.",
                    completed_at_utc=completed_at,
                )
            elif is_expired_before_window:
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
                    detail="Command expired before regulatory disconnect window opened.",
                    completed_at_utc=completed_at,
                )
            else:
                if (
                    cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                    and cancel_hes_on_expiry
                    and cmd.hes_command_id
                ):
                    safe_heartbeat(("finalize_hes_cancel", idx, cmd.id))
                    await best_effort_hes_cancel(
                        deps,
                        batch_id=batch.id,
                        cmd=cmd,
                        reason="Command TTL expired while awaiting HES confirmation",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
                    detail="Command TTL expired before HES returned a terminal outcome.",
                    completed_at_utc=completed_at,
                )
            if term_res.is_ok:
                to_persist.append(term_res.unwrap())
                if len(to_persist) >= _FINALIZE_FLUSH_CHUNK_SIZE:
                    save_c = await deps.command_repo.save_commands(to_persist)
                    if save_c.is_err:
                        raise_temporal_for_domain_error(save_c.unwrap_err())
                    for closed_cmd in to_persist:
                        await mark_payment_group_correlation_terminal(
                            deps, command_id=closed_cmd.id, now_utc=now_utc
                        )
                    to_persist.clear()
        if to_persist:
            save_c = await deps.command_repo.save_commands(to_persist)
            if save_c.is_err:
                raise_temporal_for_domain_error(save_c.unwrap_err())
            for closed_cmd in to_persist:
                await mark_payment_group_correlation_terminal(
                    deps, command_id=closed_cmd.id, now_utc=now_utc
                )

    fin_res = await deps.command_repo.try_finalize_batch_if_all_terminal(
        batch_id=batch.id, now_utc=now_utc, cancelled=is_cancelled
    )
    if fin_res.is_err:
        raise_temporal_for_domain_error(fin_res.unwrap_err())
    newly_finalized = fin_res.unwrap()

    await mark_raw_event_normalized_best_effort(
        deps.raw_event_repo,
        batch.raw_event_id,
        now_utc=now_utc,
        log_prefix="disconnect_raw_event",
    )

    if newly_finalized is not None:
        cb_ok, cb_ledger = await sweep_and_deliver_final_results(
            deps,
            batch=newly_finalized,
            correlation_id=req.correlation_id,
        )
        return FinalizeDisconnectBatchResultDto(
            batch_id=newly_finalized.id,
            external_batch_id=newly_finalized.external_batch_id,
            status=newly_finalized.status.value,
            total_count=newly_finalized.total_count,
            succeeded_count=newly_finalized.succeeded_count,
            failed_count=newly_finalized.failed_count,
            skipped_count=newly_finalized.skipped_count,
            blocked_count=newly_finalized.blocked_count,
            expired_count=newly_finalized.expired_count,
            cancelled_count=newly_finalized.cancelled_count,
            awaiting_hes_count=0,
            result_delivered=cb_ok,
            result_delivery_ledger_id=cb_ledger,
        )

    counts = await deps.command_repo.count_commands_by_status(batch.id)
    awaiting = counts.get(DeviceCommandStatus.DISPATCHED_ASYNC, 0)
    refreshed = await deps.command_repo.get_batch_by_id(batch.id) or batch
    cb_ok = False
    cb_ledger = None
    if refreshed.is_terminal:
        cb_ok, cb_ledger = await sweep_and_deliver_final_results(
            deps,
            batch=refreshed,
            correlation_id=req.correlation_id,
        )
    return FinalizeDisconnectBatchResultDto(
        batch_id=refreshed.id,
        external_batch_id=refreshed.external_batch_id,
        status=(
            DisconnectWorkflowOutcomeStatus.AWAITING_HES_RESPONSES.value
            if awaiting > 0 and not refreshed.is_terminal
            else refreshed.status.value
        ),
        total_count=refreshed.total_count,
        succeeded_count=counts.get(DeviceCommandStatus.SUCCEEDED, 0),
        failed_count=counts.get(DeviceCommandStatus.FAILED, 0),
        skipped_count=counts.get(DeviceCommandStatus.SKIPPED, 0),
        blocked_count=counts.get(DeviceCommandStatus.BLOCKED, 0),
        expired_count=counts.get(DeviceCommandStatus.EXPIRED, 0),
        cancelled_count=counts.get(DeviceCommandStatus.CANCELLED, 0),
        awaiting_hes_count=awaiting,
        result_delivered=cb_ok,
        result_delivery_ledger_id=cb_ledger,
    )


# ---------------------------------------------------------------------------
# Step 2 Inbound Response Handling & Expiry Sweeper
# ---------------------------------------------------------------------------


def build_disconnect_inbound_binding(deps: DisconnectActivityDeps) -> InboundBindingConfig:
    """Build the single Root-1 InboundBindingConfig reused across Webhook, Kafka, and API."""

    async def _process_batch(messages: Sequence[InboundMessage]) -> tuple[InboundOutcome, ...]:
        return await process_inbound_disconnect_batch(deps, messages)

    return InboundBindingConfig(
        handler_key=REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
        module_name=ENERGY_MODULE_NAME,
        event_type=REMOTE_DISCONNECT_INBOUND_EVENT_TYPE,
        extract_correlation_key=extract_disconnect_correlation_key,
        extract_vendor=extract_disconnect_vendor,
        process_batch=_process_batch,
        workflow_type_resolver=lambda _msg: WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
        require_correlation_match=True,
        orphan_quarantine_code=_ORPHAN_DISCONNECT_RESPONSE_CODE,
        orphan_remediation_hint=(
            "No pending RemoteDisconnectWorkflow WorkflowLink matched this HES response. "
            "Verify hes_command_id / command_id and vendor scope."
        ),
    )


async def process_inbound_disconnect_batch(
    deps: DisconnectActivityDeps, messages: Sequence[InboundMessage]
) -> tuple[InboundOutcome, ...]:
    """Process inbound HES disconnect responses in bulk (zero N+1) and finalize completed batches."""
    if not messages:
        return ()
    now_utc = deps.clock().astimezone(UTC)

    cmd_ids: list[str] = []
    hes_keys: list[tuple[str, str]] = []
    for msg in messages:
        payload = msg.payload
        cid = optional_non_empty_str(payload.get("command_id"))
        if cid:
            cmd_ids.append(cid)
        if msg.matched_link is not None:
            if msg.matched_link.secondary_key:
                cmd_ids.append(msg.matched_link.secondary_key)
            parsed_vk = parse_scoped_correlation_key(msg.matched_link.correlation_key)
            if parsed_vk is not None:
                hes_keys.append(parsed_vk)
        hv = optional_non_empty_str(payload.get("hes_vendor")) or (
            msg.source_system.strip() if msg.source_system and msg.source_system.strip() else None
        )
        hc = optional_non_empty_str(payload.get("hes_command_id"))
        if hv and hc:
            hes_keys.append((hv.lower(), hc))

    (
        by_id,
        by_hes,
        batches_by_id,
    ) = await deps.command_repo.get_commands_and_batches_by_lookup_keys(
        command_ids=cmd_ids, hes_keys=hes_keys
    )

    outcomes: list[InboundOutcome] = []
    touched_batches: dict[str, tuple[DeviceCommandBatch, str, list[int]]] = {}

    for msg_idx, msg in enumerate(messages):
        payload = msg.payload
        target_cmd: DeviceCommand | None = None
        cid = optional_non_empty_str(payload.get("command_id"))
        if cid and cid in by_id:
            target_cmd = by_id[cid]
        if target_cmd is None and msg.matched_link is not None and msg.matched_link.secondary_key:
            target_cmd = by_id.get(msg.matched_link.secondary_key)
        if target_cmd is None:
            hv = optional_non_empty_str(payload.get("hes_vendor")) or (
                msg.source_system.strip()
                if msg.source_system and msg.source_system.strip()
                else None
            )
            hc = optional_non_empty_str(payload.get("hes_command_id"))
            if hv and hc:
                target_cmd = by_hes.get((hv.lower(), hc))
        if target_cmd is None and msg.matched_link is not None:
            parsed_vk = parse_scoped_correlation_key(msg.matched_link.correlation_key)
            if parsed_vk is not None:
                target_cmd = by_hes.get(parsed_vk)

        batch = batches_by_id.get(target_cmd.batch_id) if target_cmd is not None else None
        if target_cmd is None or batch is None:
            qcode = (
                RemoteDisconnectInboundOutcome.COMMAND_NOT_FOUND.value
                if target_cmd is None
                else RemoteDisconnectInboundOutcome.BATCH_NOT_FOUND.value
            )
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=qcode,
                    remediation_hint=(
                        "No matching DeviceCommand/Batch found for inbound HES response."
                    ),
                )
            )
            continue

        corr_id = msg.trace_id
        if target_cmd.is_terminal:
            if (
                batch.response_mode is CommandResponseMode.STREAMING
                and target_cmd.mdm_callback_delivery_id is None
                and target_cmd.status
                not in (DeviceCommandStatus.EXPIRED, DeviceCommandStatus.CANCELLED)
            ):
                try:
                    delivered = await deliver_streaming_result(
                        deps, batch=batch, cmd=target_cmd, correlation_id=corr_id
                    )
                except ApplicationError as exc:
                    if not exc.non_retryable:
                        outcomes.append(
                            InboundOutcome(
                                disposition=InboundDisposition.RETRYABLE_ERROR,
                                remediation_hint=str(exc),
                            )
                        )
                        continue
                    logger.error(
                        "disconnect_inbound_streaming_result_non_retryable",
                        batch_id=batch.id,
                        command_id=target_cmd.id,
                        error=str(exc),
                    )
                    delivered = target_cmd
                by_id[delivered.id] = delivered
            else:
                late_payload: JsonDict = dict(payload)
                late_payload.setdefault("received_at_utc", now_utc.isoformat())
                audited = target_cmd.record_late_response(late_payload)
                save_res = await deps.command_repo.save_commands((audited,))
                if save_res.is_err:
                    outcomes.append(
                        InboundOutcome(
                            disposition=InboundDisposition.RETRYABLE_ERROR,
                            remediation_hint=save_res.unwrap_err().message,
                        )
                    )
                    continue
                by_id[audited.id] = audited
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.PROCESSED,
                    workflow_type_for_index=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                    terminal_link_status=WorkflowLinkStatus.COMPLETED,
                    correlation_id_for_audit=batch.external_batch_id,
                )
            )
            continue

        term_status, reason_code, detail = parse_hes_response_payload(payload)
        completed_at = (
            max(now_utc, target_cmd.dispatched_at_utc)
            if target_cmd.dispatched_at_utc is not None
            else now_utc
        )
        term_res = target_cmd.mark_terminal(
            status=term_status,
            reason_code=reason_code,
            detail=detail,
            completed_at_utc=completed_at,
        )
        if term_res.is_err:
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code="INVALID_COMMAND_TRANSITION",
                    remediation_hint=term_res.unwrap_err().message,
                )
            )
            continue

        term_cmd = term_res.unwrap()
        save_res = await deps.command_repo.save_commands((term_cmd,))
        if save_res.is_err:
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.RETRYABLE_ERROR,
                    remediation_hint=save_res.unwrap_err().message,
                )
            )
            continue
        persisted = save_res.unwrap()[0] if save_res.unwrap() else term_cmd
        try:
            delivered = await deliver_streaming_result(
                deps, batch=batch, cmd=persisted, correlation_id=corr_id
            )
        except ApplicationError as exc:
            if not exc.non_retryable:
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.RETRYABLE_ERROR,
                        remediation_hint=str(exc),
                    )
                )
                continue
            logger.error(
                "disconnect_inbound_streaming_callback_non_retryable",
                batch_id=batch.id,
                command_id=persisted.id,
                error=str(exc),
            )
            delivered = persisted
        by_id[delivered.id] = delivered
        existing_touch = touched_batches.get(batch.id)
        if existing_touch is None:
            touched_batches[batch.id] = (batch, corr_id, [msg_idx])
        else:
            existing_touch[2].append(msg_idx)

        record_links: list[TraceRecordLink] = []
        root_trace = (
            msg.matched_link.root_trace_id
            if msg.matched_link is not None and msg.matched_link.root_trace_id
            else batch.trace_id
        )
        if root_trace and root_trace.strip():
            record_links.append(
                TraceRecordLink.create(
                    trace_id=root_trace.strip(),
                    entity_key=EnergyEntity.DEVICE_COMMAND.explorer_key,
                    record_id=delivered.id,
                    display_key=delivered.external_command_id,
                    secondary_key=delivered.meter_serial,
                    summary=reason_code.value,
                    status=delivered.status.value,
                    delivery_status=DeliveryStatus.DELIVERED.value,
                    created_at_utc=now_utc,
                )
            )
        link_status = (
            WorkflowLinkStatus.COMPLETED
            if term_status is DeviceCommandStatus.SUCCEEDED
            else WorkflowLinkStatus.FAILED
        )
        outcomes.append(
            InboundOutcome(
                disposition=InboundDisposition.PROCESSED,
                workflow_type_for_index=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                record_links=tuple(record_links),
                terminal_link_status=link_status,
                correlation_id_for_audit=batch.external_batch_id,
            )
        )

    for batch_id, (_batch, corr_id, msg_indices) in touched_batches.items():
        fin_res = await deps.command_repo.try_finalize_batch_if_all_terminal(
            batch_id=batch_id, now_utc=now_utc
        )
        if fin_res.is_err:
            retry_out = InboundOutcome(
                disposition=InboundDisposition.RETRYABLE_ERROR,
                remediation_hint=fin_res.unwrap_err().message,
            )
            for m_idx in msg_indices:
                outcomes[m_idx] = retry_out
            continue
        finalized = fin_res.unwrap()
        if finalized is not None:
            try:
                await sweep_and_deliver_final_results(deps, batch=finalized, correlation_id=corr_id)
            except ApplicationError as exc:
                if not exc.non_retryable:
                    retry_out = InboundOutcome(
                        disposition=InboundDisposition.RETRYABLE_ERROR,
                        remediation_hint=str(exc),
                    )
                    for m_idx in msg_indices:
                        outcomes[m_idx] = retry_out
                else:
                    logger.error(
                        "disconnect_inbound_final_result_non_retryable",
                        batch_id=finalized.id,
                        error=str(exc),
                    )

    return tuple(outcomes)


async def process_single_disconnect_inbound_response(
    deps: DisconnectActivityDeps,
    payload: ProcessDisconnectResponseInput,
    *,
    binding: InboundBindingConfig,
) -> ProcessDisconnectResponseOutcomeDto:
    """Run one inbound claim-check envelope via Root-1 Platform Ingress."""
    req = payload.request
    claim_res = await execute_single_claim_check_outcome(
        claim=InboundClaimCheckInput(
            handler_key=REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
            raw_event_id=req.raw_event_id,
            trace_id=req.trace_id,
            endpoint_slug=req.endpoint_slug,
            event_name=req.event_name,
            correlation_id=req.correlation_id,
            bronze_uri=req.bronze_uri,
            connection_id=req.connection_id,
            transport=InboundTransport.WEBHOOK.value,
        ),
        binding=binding,
        raw_event_repo=deps.raw_event_repo,
        object_storage=deps.object_storage,
        connection_repo=deps.ctx.connection_repo if deps.ctx is not None else None,
        delivery_ledger_repo=deps.ctx.delivery_ledger_repo if deps.ctx is not None else None,
        workflow_link_repo=deps.workflow_link_repo,
        workflow_index_repo=deps.ctx.workflow_index_repo if deps.ctx is not None else None,
        stream_audit_tap=deps.ctx.stream_audit_tap if deps.ctx is not None else None,
        trace_record_link_repo=deps.trace_record_link_repo,
        clock=deps.clock,
        child_workflow_id_override=payload.child_workflow_id,
        child_workflow_type_override=payload.child_workflow_type,
    )
    if claim_res.is_err:
        raise_temporal_for_domain_error(claim_res.unwrap_err())
    norm = claim_res.unwrap()
    return ProcessDisconnectResponseOutcomeDto(
        outcome=norm.status,
        parent_workflow_id=norm.parent_workflow_id,
    )


async def expire_overdue_disconnect_links(
    deps: DisconnectActivityDeps,
    *,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
) -> int:
    """Expire overdue async HES disconnect commands, issue best-effort HES cancel, and finalize."""
    if not expired_links:
        return 0
    cmd_ids = [lnk.secondary_key for lnk in expired_links if lnk.secondary_key]
    hes_keys = [
        vk
        for lnk in expired_links
        if (vk := parse_scoped_correlation_key(lnk.correlation_key)) is not None
    ]
    (
        by_id,
        by_hes,
        batches_by_id,
    ) = await deps.command_repo.get_commands_and_batches_by_lookup_keys(
        command_ids=cmd_ids, hes_keys=hes_keys
    )

    policy_cache: dict[str, DisconnectPolicy | None] = {}
    touched_batches: dict[str, tuple[DeviceCommandBatch, str]] = {}
    expired_count = 0

    for lnk in expired_links:
        cmd: DeviceCommand | None = by_id.get(lnk.secondary_key) if lnk.secondary_key else None
        if cmd is None:
            vk = parse_scoped_correlation_key(lnk.correlation_key)
            if vk is not None:
                cmd = by_hes.get(vk)
        if cmd is None or cmd.is_terminal:
            continue
        batch = batches_by_id.get(cmd.batch_id)
        if batch is None:
            continue

        pkey = batch.policy_key.strip().lower()
        if pkey not in policy_cache:
            policy_cache[pkey] = await deps.policy_repo.get_policy(pkey)
        policy = policy_cache[pkey]
        cancel_hes = policy.cancel_hes_on_expiry if policy is not None else True
        corr_id = batch.trace_id or lnk.root_trace_id or batch.external_batch_id

        if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC and cancel_hes and cmd.hes_command_id:
            await best_effort_hes_cancel(
                deps,
                batch_id=batch.id,
                cmd=cmd,
                reason="Command TTL expired while awaiting HES confirmation",
                correlation_id=corr_id,
            )

        completed_at = max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
        term_res = cmd.mark_terminal(
            status=DeviceCommandStatus.EXPIRED,
            reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
            detail="Command TTL expired before HES returned a terminal outcome.",
            completed_at_utc=completed_at,
        )
        if term_res.is_err:
            continue
        save_res = await deps.command_repo.save_commands((term_res.unwrap(),))
        if save_res.is_err:
            logger.error(
                "disconnect_expiry_command_save_failed",
                batch_id=batch.id,
                command_id=cmd.id,
                error_code=save_res.unwrap_err().code,
            )
            continue
        persisted = save_res.unwrap()[0] if save_res.unwrap() else term_res.unwrap()
        delivered = await deliver_streaming_result(
            deps, batch=batch, cmd=persisted, correlation_id=corr_id
        )
        await record_command_trace_links(
            deps,
            trace_id=lnk.root_trace_id or batch.trace_id,
            commands=(delivered,),
            now_utc=now_utc,
        )
        touched_batches[batch.id] = (batch, corr_id)
        expired_count += 1

    for batch_id, (_batch, corr_id) in touched_batches.items():
        fin_res = await deps.command_repo.try_finalize_batch_if_all_terminal(
            batch_id=batch_id, now_utc=now_utc
        )
        if fin_res.is_err:
            fin_err = fin_res.unwrap_err()
            logger.error(
                "disconnect_expiry_batch_finalize_failed",
                batch_id=batch_id,
                error_code=fin_err.code,
                error=fin_err.message,
            )
            continue
        finalized = fin_res.unwrap()
        if finalized is not None:
            await sweep_and_deliver_final_results(deps, batch=finalized, correlation_id=corr_id)
    return expired_count


async def handle_expired_disconnect_links(
    *,
    activities: _ExpireOverdueLinksCapable,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
) -> int:
    """Expire overdue async HES disconnect commands, issue best-effort HES cancel, and finalize."""
    return await activities.expire_overdue_links(expired_links=expired_links, now_utc=now_utc)


__all__ = [
    "MdmResultEventKind",
    "build_disconnect_inbound_binding",
    "deliver_final_batch_result",
    "deliver_mdm_command_result",
    "deliver_streaming_result",
    "expire_overdue_disconnect_links",
    "extract_disconnect_correlation_key",
    "extract_disconnect_vendor",
    "finalize_disconnect_batch",
    "handle_expired_disconnect_links",
    "parse_hes_response_payload",
    "process_inbound_disconnect_batch",
    "process_payment_signals",
    "process_single_disconnect_inbound_response",
    "sweep_and_deliver_final_results",
]
