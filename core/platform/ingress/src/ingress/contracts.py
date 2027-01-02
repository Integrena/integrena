"""Industry-agnostic unified inbound message contracts for API, Webhook, Kafka, and SFTP."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

from correlation.links_domain import WorkflowLink, WorkflowLinkStatus
from delivery_ledger import DeliveryTransport
from seedwork import JsonDict
from strace import TraceRecordLink

INGRESS_STREAM_DIRECT_TASK_QUEUE = "stream-direct"


class InboundTransport(StrEnum):
    """External transport through which an inbound message entered the platform."""

    API = "API"
    WEBHOOK = "WEBHOOK"
    KAFKA = "KAFKA"
    SFTP = "SFTP"


class InboundDisposition(StrEnum):
    """Outcome classification for a single inbound message."""

    PROCESSED = "PROCESSED"
    QUARANTINED = "QUARANTINED"
    DUPLICATE = "DUPLICATE"
    LATE = "LATE"
    RETRYABLE_ERROR = "RETRYABLE_ERROR"


class IngressErrorCode(StrEnum):
    """Typed error codes for unified platform inbound processing."""

    INVALID_PAYLOAD = "INBOUND_INVALID_PAYLOAD"
    HANDLER_NOT_FOUND = "INBOUND_HANDLER_NOT_FOUND"
    ORPHAN_CORRELATION = "INBOUND_ORPHAN_CORRELATION"
    CORRELATION_UNAVAILABLE = "INBOUND_CORRELATION_UNAVAILABLE"
    AUDIT_PERSISTENCE_FAILED = "INBOUND_AUDIT_PERSISTENCE_FAILED"
    LEDGER_PERSISTENCE_FAILED = "INBOUND_LEDGER_PERSISTENCE_FAILED"


@dataclass(frozen=True, slots=True)
class InboundMessage:
    """Transport-agnostic inbound message handed by Platform to a Solution activity."""

    trace_id: str
    transport: InboundTransport
    source_system: str
    payload: JsonDict
    payload_sha256: str
    payload_bytes: int
    received_at_utc: datetime
    handler_key: str
    event_type: str
    external_correlation_id: str | None = None
    connection_id: str | None = None
    raw_event_id: str | None = None
    bronze_uri: str | None = None
    source_stream_ref: str | None = None
    replay_id: str | None = None
    matched_link: WorkflowLink | None = None
    is_replay_append: bool = False
    correlation_key: str | None = None

    def with_correlation(
        self,
        *,
        correlation_key: str,
        matched_link: WorkflowLink | None = None,
        is_replay_append: bool = False,
    ) -> InboundMessage:
        """Return a copy with bound correlation metadata without dataclass reflection overhead."""
        return InboundMessage(
            trace_id=self.trace_id,
            transport=self.transport,
            source_system=self.source_system,
            payload=self.payload,
            payload_sha256=self.payload_sha256,
            payload_bytes=self.payload_bytes,
            received_at_utc=self.received_at_utc,
            handler_key=self.handler_key,
            event_type=self.event_type,
            external_correlation_id=self.external_correlation_id,
            connection_id=self.connection_id,
            raw_event_id=self.raw_event_id,
            bronze_uri=self.bronze_uri,
            source_stream_ref=self.source_stream_ref,
            replay_id=self.replay_id,
            matched_link=matched_link,
            is_replay_append=is_replay_append,
            correlation_key=correlation_key,
        )


@dataclass(frozen=True, slots=True)
class OutboundEmission:
    """Declarative outbound delivery produced by a Solution; Platform writes DeliveryLedger."""

    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    entity_type: str
    entity_id: str
    record_count: int
    payload_bytes: bytes
    audit_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    http_status_code: int | None = None
    external_ack_id: str | None = None
    contains_pii: bool = False


@dataclass(frozen=True, slots=True)
class InboundOutcome:
    """Result returned by a Solution inbound activity for one InboundMessage."""

    disposition: InboundDisposition
    workflow_type_for_index: str | None = None
    emissions: tuple[OutboundEmission, ...] = ()
    record_links: tuple[TraceRecordLink, ...] = ()
    quarantine_code: str | None = None
    remediation_hint: str | None = None
    terminal_link_status: WorkflowLinkStatus | None = None
    correlation_id_for_audit: str | None = None


@dataclass(frozen=True, slots=True)
class InboundClaimCheckInput:
    """Temporal workflow payload for platform.InboundMessageWorkflow (Claim-Check safe)."""

    handler_key: str
    raw_event_id: str
    trace_id: str
    endpoint_slug: str = ""
    event_name: str = ""
    correlation_id: str | None = None
    bronze_uri: str | None = None
    connection_id: str | None = None
    transport: str = InboundTransport.WEBHOOK.value
    replay_id: str | None = None
    source_system: str | None = None


@dataclass(frozen=True, slots=True)
class InboundMessageOutcomeDto:
    """Temporal workflow result returned by platform.InboundMessageWorkflow."""

    handler_key: str
    disposition: str
    trace_id: str
    quarantine_code: str | None = None
    emissions_recorded: int = 0


InboundCorrelationKeyExtractor = Callable[[InboundMessage], str | None]
InboundVendorExtractor = Callable[[InboundMessage], str | None]
InboundBatchProcessorFn = Callable[[Sequence[InboundMessage]], Awaitable[Sequence[InboundOutcome]]]


@dataclass(frozen=True, slots=True)
class InboundBindingConfig:
    """Declarative registration binding a Solution activity function to Platform Ingress."""

    handler_key: str
    module_name: str
    event_type: str
    process_batch: InboundBatchProcessorFn
    extract_correlation_key: InboundCorrelationKeyExtractor | None = None
    extract_vendor: InboundVendorExtractor | None = None
    require_correlation_match: bool = False
    orphan_quarantine_code: str = IngressErrorCode.ORPHAN_CORRELATION.value
    orphan_remediation_hint: str = (
        "No pending outbound correlation link matched this inbound message. "
        "Verify the outbound request succeeded or replay after resolving correlation."
    )
    record_raw_event_audit_on_stream: bool = True
    reject_quarantined_on_stream: bool = False
    workflow_type_resolver: Callable[[InboundMessage], str | None] | None = None
    extra_metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        clean_key = self.handler_key.strip()
        if not clean_key:
            raise ValueError("InboundBindingConfig.handler_key must be non-empty.")
        clean_mod = self.module_name.strip().lower()
        if not clean_mod:
            raise ValueError("InboundBindingConfig.module_name must be non-empty.")
        clean_ev = self.event_type.strip()
        if not clean_ev:
            raise ValueError("InboundBindingConfig.event_type must be non-empty.")
        object.__setattr__(self, "handler_key", clean_key)
        object.__setattr__(self, "module_name", clean_mod)
        object.__setattr__(self, "event_type", clean_ev)


InboundHandlerRegistry = Mapping[str, InboundBindingConfig]

__all__ = [
    "INGRESS_STREAM_DIRECT_TASK_QUEUE",
    "InboundBatchProcessorFn",
    "InboundBindingConfig",
    "InboundClaimCheckInput",
    "InboundCorrelationKeyExtractor",
    "InboundDisposition",
    "InboundHandlerRegistry",
    "InboundMessage",
    "InboundMessageOutcomeDto",
    "InboundOutcome",
    "InboundTransport",
    "IngressErrorCode",
    "OutboundEmission",
]
