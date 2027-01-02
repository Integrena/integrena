"""Industry-agnostic, Temporal-free Platform Inbound Message Pipeline (API, Webhook, Kafka, SFTP)."""

from __future__ import annotations

from ingress.command_ingress import (
    CommandWorkflowDispatcherPort,
    PersistedCommandReceipt,
    execute_audited_command_intake,
    record_command_intake_audit,
)
from ingress.contracts import (
    INGRESS_STREAM_DIRECT_TASK_QUEUE,
    InboundBatchProcessorFn,
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundCorrelationKeyExtractor,
    InboundDisposition,
    InboundHandlerRegistry,
    InboundMessage,
    InboundMessageOutcomeDto,
    InboundOutcome,
    InboundTransport,
    InboundVendorExtractor,
    IngressErrorCode,
    OutboundEmission,
)
from ingress.correlation_binder import (
    BoundInboundBatch,
    LateLinkRecord,
    bind_inbound_correlations,
)
from ingress.observability import persist_inbound_observability
from ingress.payload_loader import hydrate_inbound_message
from ingress.pipeline import (
    ClaimCheckOutcomeStatus,
    InboundBatchResult,
    InboundPipelineRunner,
    NormalizedSingleClaimOutcome,
    SingleInboundClaimOutcome,
    execute_single_claim_check_outcome,
    run_single_inbound_claim_check,
)
from ingress.stream_adapter import InboundStreamBatchAdapter, decode_pubsub_inbound_message

__all__ = [
    "INGRESS_STREAM_DIRECT_TASK_QUEUE",
    "BoundInboundBatch",
    "ClaimCheckOutcomeStatus",
    "CommandWorkflowDispatcherPort",
    "InboundBatchProcessorFn",
    "InboundBatchResult",
    "InboundBindingConfig",
    "InboundClaimCheckInput",
    "InboundCorrelationKeyExtractor",
    "InboundDisposition",
    "InboundHandlerRegistry",
    "InboundMessage",
    "InboundMessageOutcomeDto",
    "InboundOutcome",
    "InboundPipelineRunner",
    "InboundStreamBatchAdapter",
    "InboundTransport",
    "InboundVendorExtractor",
    "IngressErrorCode",
    "LateLinkRecord",
    "NormalizedSingleClaimOutcome",
    "OutboundEmission",
    "PersistedCommandReceipt",
    "SingleInboundClaimOutcome",
    "bind_inbound_correlations",
    "decode_pubsub_inbound_message",
    "execute_audited_command_intake",
    "execute_single_claim_check_outcome",
    "hydrate_inbound_message",
    "persist_inbound_observability",
    "record_command_intake_audit",
    "run_single_inbound_claim_check",
]
