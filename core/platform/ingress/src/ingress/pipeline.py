"""Transport-agnostic InboundPipelineRunner composing correlation, handler & observability."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from audit import RawEventAuditRepositoryPort
from audit.stream_archive.ports import StreamAuditTapPort
from connections import ConnectionRepositoryPort
from correlation.links_ports import WorkflowLinkRepositoryPort
from delivery_ledger import DeliveryLedgerRepositoryPort
from ingress.contracts import (
    INGRESS_STREAM_DIRECT_TASK_QUEUE,
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
)
from ingress.correlation_binder import bind_inbound_correlations
from ingress.observability import persist_inbound_observability
from ingress.payload_loader import hydrate_inbound_message
from seedwork import DomainError, ErrorCategory, Result, utc_now
from storage.ports import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort
from temporal.index.ports import WorkflowIndexWritePort


@dataclass(frozen=True, slots=True)
class InboundBatchResult:
    """Ordered outcomes, bound messages, and DeliveryLedger IDs for an inbound batch."""

    outcomes: tuple[InboundOutcome, ...]
    delivery_ledger_ids: Mapping[str, str]
    messages: tuple[InboundMessage, ...] = ()


class InboundPipelineRunner:
    """Executes correlation bind -> Solution handler -> bulk observability for any transport."""

    def __init__(
        self,
        *,
        raw_event_repo: RawEventAuditRepositoryPort | None,
        delivery_ledger_repo: DeliveryLedgerRepositoryPort | None,
        workflow_link_repo: WorkflowLinkRepositoryPort | None,
        workflow_index_repo: WorkflowIndexWritePort | None = None,
        stream_audit_tap: StreamAuditTapPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._raw_event_repo = raw_event_repo
        self._delivery_ledger_repo = delivery_ledger_repo
        self._workflow_link_repo = workflow_link_repo
        self._workflow_index_repo = workflow_index_repo
        self._stream_audit_tap = stream_audit_tap
        self._trace_record_link_repo = trace_record_link_repo
        self._object_storage = object_storage
        self._clock = clock

    async def run_batch(
        self,
        *,
        binding: InboundBindingConfig,
        messages: Sequence[InboundMessage],
        record_raw_audits: bool,
        index_task_queue: str = INGRESS_STREAM_DIRECT_TASK_QUEUE,
        raw_bytes_override: Mapping[int, bytes] | None = None,
        child_workflow_id_override: str | None = None,
        child_workflow_type_override: str | None = None,
        pre_outcomes: Mapping[int, InboundOutcome] | None = None,
    ) -> Result[InboundBatchResult, DomainError]:
        """Run one batch (size 1..N) through correlation, business activity, and observability."""
        if not messages:
            return Result.ok(InboundBatchResult(outcomes=(), delivery_ledger_ids={}, messages=()))

        now_utc = self._clock()
        skip_indices = frozenset(pre_outcomes.keys()) if pre_outcomes else frozenset()
        bind_res = await bind_inbound_correlations(
            binding=binding,
            messages=messages,
            workflow_link_repo=self._workflow_link_repo,
            now_utc=now_utc,
            child_workflow_id_override=child_workflow_id_override,
            child_workflow_type_override=child_workflow_type_override,
            skip_indices=skip_indices,
        )
        if bind_res.is_err:
            return Result.fail(bind_res.unwrap_err())
        bound = bind_res.unwrap()

        final_messages: list[InboundMessage] = list(messages)
        outcomes_by_idx: dict[int, InboundOutcome] = dict(pre_outcomes or {})
        outcomes_by_idx.update(bound.pre_outcomes)

        if bound.ready_messages:
            handler_outcomes = await binding.process_batch(bound.ready_messages)
            if len(handler_outcomes) != len(bound.ready_messages):
                raise RuntimeError(
                    f"Inbound handler '{binding.handler_key}' returned {len(handler_outcomes)} "
                    f"outcomes for {len(bound.ready_messages)} messages."
                )
            for idx, bound_msg, out in zip(
                bound.ready_indices, bound.ready_messages, handler_outcomes, strict=True
            ):
                final_messages[idx] = bound_msg
                outcomes_by_idx[idx] = out

        ordered_outcomes = tuple(
            outcomes_by_idx.get(
                i,
                InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=binding.orphan_quarantine_code,
                    remediation_hint=binding.orphan_remediation_hint,
                ),
            )
            for i in range(len(messages))
        )

        obs_res = await persist_inbound_observability(
            binding=binding,
            messages=final_messages,
            outcomes=ordered_outcomes,
            late_records=bound.late_records,
            raw_event_repo=self._raw_event_repo,
            delivery_ledger_repo=self._delivery_ledger_repo,
            workflow_link_repo=self._workflow_link_repo,
            workflow_index_repo=self._workflow_index_repo,
            stream_audit_tap=self._stream_audit_tap,
            trace_record_link_repo=self._trace_record_link_repo,
            object_storage=self._object_storage,
            now_utc=now_utc,
            record_raw_audits=record_raw_audits,
            index_task_queue=index_task_queue,
            raw_bytes_override=raw_bytes_override,
            child_workflow_id_override=child_workflow_id_override,
        )
        if obs_res.is_err:
            return Result.fail(obs_res.unwrap_err())

        return Result.ok(
            InboundBatchResult(
                outcomes=ordered_outcomes,
                delivery_ledger_ids=obs_res.unwrap(),
                messages=tuple(final_messages),
            )
        )

    async def run_single(
        self,
        *,
        binding: InboundBindingConfig,
        message: InboundMessage,
        record_raw_audits: bool = False,
        index_task_queue: str = "default",
        child_workflow_id_override: str | None = None,
        child_workflow_type_override: str | None = None,
    ) -> Result[tuple[InboundOutcome, Mapping[str, str]], DomainError]:
        """Run one hydrated InboundMessage (Webhook/API/SFTP Temporal path)."""
        res = await self.run_batch(
            binding=binding,
            messages=(message,),
            record_raw_audits=record_raw_audits,
            index_task_queue=index_task_queue,
            child_workflow_id_override=child_workflow_id_override,
            child_workflow_type_override=child_workflow_type_override,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        batch_res = res.unwrap()
        return Result.ok((batch_res.outcomes[0], batch_res.delivery_ledger_ids))


@dataclass(frozen=True, slots=True)
class SingleInboundClaimOutcome:
    """Hydrated + pipeline-executed result for a single Webhook/API/SFTP claim-check message."""

    outcome: InboundOutcome
    message: InboundMessage
    delivery_ledger_ids: Mapping[str, str]
    parent_workflow_id: str | None


async def run_single_inbound_claim_check(
    *,
    claim: InboundClaimCheckInput,
    binding: InboundBindingConfig,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    connection_repo: ConnectionRepositoryPort | None,
    delivery_ledger_repo: DeliveryLedgerRepositoryPort | None,
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    workflow_index_repo: WorkflowIndexWritePort | None = None,
    stream_audit_tap: StreamAuditTapPort | None = None,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
    clock: Callable[[], datetime] = utc_now,
    index_task_queue: str = "default",
    child_workflow_id_override: str | None = None,
    child_workflow_type_override: str | None = None,
) -> Result[SingleInboundClaimOutcome, DomainError]:
    """Hydrate one claim-check envelope and run it through InboundPipelineRunner."""
    msg_res = await hydrate_inbound_message(
        claim,
        event_type=binding.event_type,
        raw_event_repo=raw_event_repo,
        object_storage=object_storage,
        connection_repo=connection_repo,
        clock=clock,
    )
    if msg_res.is_err:
        return Result.fail(msg_res.unwrap_err())
    pipeline = InboundPipelineRunner(
        raw_event_repo=raw_event_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        workflow_link_repo=workflow_link_repo,
        workflow_index_repo=workflow_index_repo,
        stream_audit_tap=stream_audit_tap,
        trace_record_link_repo=trace_record_link_repo,
        clock=clock,
    )
    run_res = await pipeline.run_batch(
        binding=binding,
        messages=(msg_res.unwrap(),),
        record_raw_audits=False,
        index_task_queue=index_task_queue,
        child_workflow_id_override=child_workflow_id_override,
        child_workflow_type_override=child_workflow_type_override,
    )
    if run_res.is_err:
        return Result.fail(run_res.unwrap_err())
    batch_out = run_res.unwrap()
    bound_msg = batch_out.messages[0]
    parent_wf_id = bound_msg.matched_link.parent_workflow_id if bound_msg.matched_link else None
    return Result.ok(
        SingleInboundClaimOutcome(
            outcome=batch_out.outcomes[0],
            message=bound_msg,
            delivery_ledger_ids=batch_out.delivery_ledger_ids,
            parent_workflow_id=parent_wf_id,
        )
    )


class ClaimCheckOutcomeStatus(StrEnum):
    """Canonical Step-2 claim-check disposition statuses returned by single-envelope runners."""

    SUCCESS = "SUCCESS"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    LATE_SUPPRESSED = "LATE_SUPPRESSED"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    NOT_FOUND = "NOT_FOUND"


@dataclass(frozen=True, slots=True)
class NormalizedSingleClaimOutcome:
    """Normalized Step-2 single-envelope claim-check result shared across all async use cases."""

    status: str
    parent_workflow_id: str | None = None
    records_published: int = 0


async def execute_single_claim_check_outcome(
    *,
    claim: InboundClaimCheckInput,
    binding: InboundBindingConfig,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    connection_repo: ConnectionRepositoryPort | None,
    delivery_ledger_repo: DeliveryLedgerRepositoryPort | None,
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    workflow_index_repo: WorkflowIndexWritePort | None = None,
    stream_audit_tap: StreamAuditTapPort | None = None,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
    clock: Callable[[], datetime] = utc_now,
    index_task_queue: str = "default",
    child_workflow_id_override: str | None = None,
    child_workflow_type_override: str | None = None,
) -> Result[NormalizedSingleClaimOutcome, DomainError]:
    """Run one claim-check envelope and normalize disposition into a canonical Step-2 outcome."""
    claim_res = await run_single_inbound_claim_check(
        claim=claim,
        binding=binding,
        raw_event_repo=raw_event_repo,
        object_storage=object_storage,
        connection_repo=connection_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        workflow_link_repo=workflow_link_repo,
        workflow_index_repo=workflow_index_repo,
        stream_audit_tap=stream_audit_tap,
        trace_record_link_repo=trace_record_link_repo,
        clock=clock,
        index_task_queue=index_task_queue,
        child_workflow_id_override=child_workflow_id_override,
        child_workflow_type_override=child_workflow_type_override,
    )
    if claim_res.is_err:
        err = claim_res.unwrap_err()
        if err.category is ErrorCategory.VALIDATION:
            return Result.ok(
                NormalizedSingleClaimOutcome(status=ClaimCheckOutcomeStatus.INVALID_PAYLOAD.value)
            )
        return Result.fail(err)

    single = claim_res.unwrap()
    outcome = single.outcome
    if outcome.disposition is InboundDisposition.DUPLICATE:
        return Result.ok(
            NormalizedSingleClaimOutcome(
                status=ClaimCheckOutcomeStatus.DUPLICATE_IGNORED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        )
    if outcome.disposition is InboundDisposition.LATE:
        return Result.ok(
            NormalizedSingleClaimOutcome(
                status=ClaimCheckOutcomeStatus.LATE_SUPPRESSED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        )
    if outcome.disposition is InboundDisposition.QUARANTINED:
        qcode = outcome.quarantine_code
        mapped = (
            ClaimCheckOutcomeStatus.NOT_FOUND.value
            if qcode == binding.orphan_quarantine_code
            else (qcode or ClaimCheckOutcomeStatus.NOT_FOUND.value)
        )
        return Result.ok(
            NormalizedSingleClaimOutcome(
                status=mapped,
                parent_workflow_id=single.parent_workflow_id,
            )
        )
    return Result.ok(
        NormalizedSingleClaimOutcome(
            status=ClaimCheckOutcomeStatus.SUCCESS.value,
            parent_workflow_id=single.parent_workflow_id,
            records_published=sum(e.record_count for e in outcome.emissions[:1]),
        )
    )


__all__ = [
    "ClaimCheckOutcomeStatus",
    "InboundBatchResult",
    "InboundPipelineRunner",
    "NormalizedSingleClaimOutcome",
    "SingleInboundClaimOutcome",
    "execute_single_claim_check_outcome",
    "run_single_inbound_claim_check",
]
