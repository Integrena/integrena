"""Bulk WorkflowLink correlation binding for Platform Ingress (zero N+1 SQL CTE)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindStatus,
)
from correlation.links_ports import WorkflowLinkRepositoryPort
from ingress.contracts import (
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    IngressErrorCode,
)
from seedwork import DomainError, Result, TransientError


@dataclass(frozen=True, slots=True)
class LateLinkRecord:
    """Late inbound arrival linked back to an already-expired outbound WorkflowLink."""

    parent_link: WorkflowLink
    child_workflow_id: str
    child_workflow_type: str
    child_trace_id: str


@dataclass(frozen=True, slots=True)
class BoundInboundBatch:
    """Partitioned inbound batch after bulk platform correlation matching."""

    ready_indices: tuple[int, ...]
    ready_messages: tuple[InboundMessage, ...]
    pre_outcomes: dict[int, InboundOutcome]
    late_records: tuple[LateLinkRecord, ...]


async def bind_inbound_correlations(
    *,
    binding: InboundBindingConfig,
    messages: Sequence[InboundMessage],
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    now_utc: datetime,
    child_workflow_id_override: str | None = None,
    child_workflow_type_override: str | None = None,
    skip_indices: frozenset[int] = frozenset(),
) -> Result[BoundInboundBatch, DomainError]:
    """Bind inbound messages to pending outbound WorkflowLinks in 1 bulk SQL CTE."""
    if not messages:
        return Result.ok(
            BoundInboundBatch(
                ready_indices=(),
                ready_messages=(),
                pre_outcomes={},
                late_records=(),
            )
        )

    if binding.extract_correlation_key is None:
        kept = [(idx, msg) for idx, msg in enumerate(messages) if idx not in skip_indices]
        return Result.ok(
            BoundInboundBatch(
                ready_indices=tuple(idx for idx, _ in kept),
                ready_messages=tuple(msg for _, msg in kept),
                pre_outcomes={},
                late_records=(),
            )
        )

    if workflow_link_repo is None:
        return Result.fail(
            TransientError(
                code=IngressErrorCode.CORRELATION_UNAVAILABLE.value,
                message=(
                    f"workflow_link_repo is required for correlated inbound handler "
                    f"'{binding.handler_key}'."
                ),
                remediation_hint="Verify workflow_link_repo is wired on worker RuntimeContext.",
            )
        )

    ready_indices: list[int] = []
    ready_messages: list[InboundMessage] = []
    pre_outcomes: dict[int, InboundOutcome] = {}
    late_records: list[LateLinkRecord] = []

    candidates: list[tuple[int, InboundMessage, str, str, WorkflowLinkBatchBindRequest]] = []
    for idx, msg in enumerate(messages):
        if idx in skip_indices:
            continue
        corr_key = binding.extract_correlation_key(msg)
        clean_key = corr_key.strip() if corr_key and corr_key.strip() else None
        if clean_key is None:
            if binding.require_correlation_match:
                pre_outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=binding.orphan_quarantine_code,
                    remediation_hint=binding.orphan_remediation_hint,
                )
            else:
                ready_indices.append(idx)
                ready_messages.append(msg)
            continue

        child_wf_id = child_workflow_id_override or msg.trace_id
        child_wf_type = (
            child_workflow_type_override
            or (binding.workflow_type_resolver(msg) if binding.workflow_type_resolver else None)
            or binding.handler_key
        )
        if msg.connection_id is not None:
            resolved_vendor: str | None = msg.source_system
        elif binding.extract_vendor is not None:
            extracted_vendor = binding.extract_vendor(msg)
            resolved_vendor = (
                extracted_vendor.strip().lower()
                if extracted_vendor and extracted_vendor.strip()
                else None
            )
        else:
            resolved_vendor = msg.source_system
        candidates.append(
            (
                idx,
                msg,
                clean_key,
                child_wf_type,
                WorkflowLinkBatchBindRequest(
                    correlation_key=clean_key,
                    child_workflow_id=child_wf_id,
                    child_workflow_type=child_wf_type,
                    child_trace_id=msg.trace_id,
                    connection_id=msg.connection_id,
                    vendor=resolved_vendor,
                ),
            )
        )

    if not candidates:
        return Result.ok(
            BoundInboundBatch(
                ready_indices=tuple(ready_indices),
                ready_messages=tuple(ready_messages),
                pre_outcomes=pre_outcomes,
                late_records=(),
            )
        )

    bind_res = await workflow_link_repo.bind_children_by_correlation_keys(
        module_name=binding.module_name,
        requests=[req for _, _, _, _, req in candidates],
        now_utc=now_utc,
    )
    if bind_res.is_err:
        return Result.fail(bind_res.unwrap_err())

    for (idx, msg, clean_key, child_wf_type, req), outcome in zip(
        candidates, bind_res.unwrap(), strict=True
    ):
        if (
            outcome.status in (WorkflowLinkBindStatus.BOUND, WorkflowLinkBindStatus.RESUMED_SELF)
            and outcome.link is not None
        ):
            ready_indices.append(idx)
            ready_messages.append(
                msg.with_correlation(correlation_key=clean_key, matched_link=outcome.link)
            )
        elif (
            msg.replay_id is not None
            and outcome.link is not None
            and outcome.status
            in (
                WorkflowLinkBindStatus.DUPLICATE_RESPONSE,
                WorkflowLinkBindStatus.ALREADY_EXPIRED,
            )
        ):
            ready_indices.append(idx)
            ready_messages.append(
                msg.with_correlation(
                    correlation_key=clean_key,
                    matched_link=outcome.link,
                    is_replay_append=True,
                )
            )
        elif outcome.status is WorkflowLinkBindStatus.DUPLICATE_RESPONSE:
            pre_outcomes[idx] = InboundOutcome(
                disposition=InboundDisposition.DUPLICATE,
            )
        elif outcome.status is WorkflowLinkBindStatus.ALREADY_EXPIRED:
            if outcome.link is not None:
                late_records.append(
                    LateLinkRecord(
                        parent_link=outcome.link,
                        child_workflow_id=req.child_workflow_id,
                        child_workflow_type=child_wf_type,
                        child_trace_id=msg.trace_id,
                    )
                )
            pre_outcomes[idx] = InboundOutcome(
                disposition=InboundDisposition.LATE,
                quarantine_code="INBOUND_LATE_AFTER_EXPIRY",
                remediation_hint=(
                    "Inbound message arrived after the outbound request expired. "
                    "Use Replay if reprocessing is desired."
                ),
            )
        elif outcome.status is WorkflowLinkBindStatus.NOT_FOUND:
            if binding.require_correlation_match:
                pre_outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=binding.orphan_quarantine_code,
                    remediation_hint=binding.orphan_remediation_hint,
                )
            else:
                ready_indices.append(idx)
                ready_messages.append(msg.with_correlation(correlation_key=clean_key))

    return Result.ok(
        BoundInboundBatch(
            ready_indices=tuple(ready_indices),
            ready_messages=tuple(ready_messages),
            pre_outcomes=pre_outcomes,
            late_records=tuple(late_records),
        )
    )


__all__ = ["BoundInboundBatch", "LateLinkRecord", "bind_inbound_correlations"]
