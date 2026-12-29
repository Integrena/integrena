"""Domain-agnostic Temporal connection configs, worker pool specs, and Claim-Check payload guards."""

from __future__ import annotations

import base64
import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Never, Protocol

from temporalio.converter import DataConverter

from seedwork import DomainError, JsonDict, PayloadTooLargeError, Result, ValidationError

# Safe ceiling below Temporal Server's hard 2 MiB gRPC blob payload limit (Claim-Check Law).
MAX_TEMPORAL_PAYLOAD_BYTES = 1_500_000
HARD_TEMPORAL_GRPC_PAYLOAD_BYTES = 2_000_000
# Safe ceiling well below Temporal's 50,000-event workflow history limit.
DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS = 10_000

EGRESS_TASK_QUEUE_PREFIX = "egress."
_EGRESS_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")

type TemporalActivityFn = (
    Callable[[], object]
    | Callable[[Never], object]
    | Callable[[Never, Never], object]
    | Callable[[Never, Never, Never], object]
    | Callable[[Never, Never, Never, Never], object]
    | Callable[[Never, Never, Never, Never, Never], object]
    | Callable[[Never, Never, Never, Never, Never, Never], object]
)


class WorkflowTaskQueue(StrEnum):
    """Domain-agnostic Temporal execution tiers isolated by SLA and resource profile."""

    CRITICAL = "critical"
    DEFAULT = "default"
    BATCH = "batch"


class StreamDispatchMode(StrEnum):
    """How the platform stream worker dispatches Kafka/broker micro-batches."""

    EXECUTE_SYNC = "EXECUTE_SYNC"
    START_ASYNC = "START_ASYNC"
    SIGNAL_WORKFLOW = "SIGNAL_WORKFLOW"
    DIRECT_INGEST = "DIRECT_INGEST"


class WorkflowBulkViewKind(StrEnum):
    """Generic bulk/batch data workspace view associated with a workflow definition."""

    INGEST_BATCHES = "INGEST_BATCHES"
    BULK_EXTRACTIONS = "BULK_EXTRACTIONS"


class WorkflowTriggerKind(StrEnum):
    """Primary trigger mechanism for a workflow definition or execution."""

    STREAM = "STREAM"
    SCHEDULED = "SCHEDULED"
    MANUAL = "MANUAL"
    WEBHOOK = "WEBHOOK"
    EVENT = "EVENT"


class WorkflowPipelineStages(StrEnum):
    """Declarative stage topology shown in the Cockpit Run Pipeline stepper."""

    INBOUND_PROCESS = "INBOUND_PROCESS"
    INBOUND_PROCESS_OUTBOUND = "INBOUND_PROCESS_OUTBOUND"
    PROCESS_OUTBOUND = "PROCESS_OUTBOUND"


@dataclass(frozen=True)
class WorkflowEntityFilterDto:
    """Declarative server-side filter scoping a workflow's Data tab for one entity_key."""

    entity_key: str
    param: str
    value: str


@dataclass(frozen=True)
class WorkflowCatalogEntryDto:
    """Declarative metadata for a registered Temporal workflow type exposed to the Cockpit API."""

    workflow_type: str
    display_name: str
    trigger_kind: WorkflowTriggerKind
    task_queue: str
    description: str
    tags: tuple[str, ...] = ()
    entity_keys: tuple[str, ...] = ()
    entity_filters: tuple[WorkflowEntityFilterDto, ...] = ()
    bulk_view: WorkflowBulkViewKind | None = None
    pipeline_stages: WorkflowPipelineStages = WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    is_system: bool = False
    contains_pii: bool = True


@dataclass(frozen=True)
class StreamSignalTarget:
    """Resolved target workflow execution for an inbound ``SIGNAL_WORKFLOW`` broker event."""

    workflow_id: str
    record_id: str | None = None
    is_terminal: bool = False


class StreamCorrelationResolverPort(Protocol):
    """Domain-agnostic Port resolving a correlation key to a running Temporal workflow ID."""

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]: ...

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]: ...


def egress_task_queue(connection_slug: str) -> str:
    """Resolve a dedicated rate-limited outbound egress queue for a connection slug."""
    normalized = connection_slug.strip().lower()
    if not normalized or not _EGRESS_SLUG_RE.fullmatch(normalized):
        raise ValueError(
            "connection_slug must match ^[a-z0-9][a-z0-9_-]{0,63}$ "
            "(lowercase alphanumeric start, up to 64 chars)"
        )
    return f"{EGRESS_TASK_QUEUE_PREFIX}{normalized}"


def _reject_blank_optional(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} cannot be blank whitespace")
    return cleaned


def validate_temporal_payload_size(
    payload_obj: object,
    *,
    max_bytes: int = MAX_TEMPORAL_PAYLOAD_BYTES,
    data_converter: DataConverter | None = None,
) -> Result[int, DomainError]:
    """Verify a Temporal workflow/activity DTO stays under the Claim-Check wire payload ceiling."""
    if isinstance(max_bytes, bool) or not (0 < max_bytes <= HARD_TEMPORAL_GRPC_PAYLOAD_BYTES):
        raise ValueError(f"max_bytes must be between 1 and {HARD_TEMPORAL_GRPC_PAYLOAD_BYTES}")
    converter = data_converter or DataConverter.default
    try:
        wire_payload = converter.payload_converter.to_payload(payload_obj)
    except (TypeError, ValueError) as exc:
        return Result.fail(
            ValidationError(
                code="TEMPORAL_PAYLOAD_NOT_SERIALIZABLE",
                message=f"Temporal payload cannot be serialized by PayloadConverter: {exc}",
                remediation_hint="Pass JSON/dataclass-serializable DTOs across Temporal boundaries.",
            )
        )

    size_bytes = wire_payload.ByteSize()
    if size_bytes > max_bytes:
        return Result.fail(
            PayloadTooLargeError(
                code="TEMPORAL_PAYLOAD_TOO_LARGE",
                message=f"Temporal wire payload ({size_bytes}B) exceeds ceiling ({max_bytes}B).",
                remediation_hint="Persist bulk data to Object Storage and pass URI/batch_id refs.",
            )
        )
    return Result.ok(size_bytes)


@dataclass(frozen=True)
class TemporalTlsConfig:
    """Pure mTLS certificate path configuration (file I/O performed off-loop in runtime.py)."""

    ca_cert_path: str | None = None
    client_cert_path: str | None = None
    client_key_path: str | None = None
    domain: str | None = None

    def __post_init__(self) -> None:
        ca = _reject_blank_optional(self.ca_cert_path, field_name="ca_cert_path")
        cert = _reject_blank_optional(self.client_cert_path, field_name="client_cert_path")
        key = _reject_blank_optional(self.client_key_path, field_name="client_key_path")
        dom = _reject_blank_optional(self.domain, field_name="domain")
        if bool(cert) != bool(key):
            raise ValueError("client_cert_path and client_key_path must both be set for mTLS")
        for attr, val in (
            ("ca_cert_path", ca),
            ("client_cert_path", cert),
            ("client_key_path", key),
            ("domain", dom),
        ):
            object.__setattr__(self, attr, val)


@dataclass(frozen=True)
class TemporalConnectionConfig:
    """Validated connection parameters for a Single-Tenant Utility Cell Temporal Server."""

    target_host: str
    namespace: str = "default"
    tls: TemporalTlsConfig | None = None
    identity: str | None = None

    def __post_init__(self) -> None:
        host, ns = self.target_host.strip(), self.namespace.strip()
        if not host or not ns:
            raise ValueError("target_host and namespace must be non-empty")
        object.__setattr__(self, "target_host", host)
        object.__setattr__(self, "namespace", ns)
        object.__setattr__(
            self, "identity", _reject_blank_optional(self.identity, field_name="identity")
        )


@dataclass(frozen=True)
class WorkerPoolSpec:
    """Bulkhead worker specification enforcing per-queue rate limits and graceful SIGTERM drain."""

    task_queue: str
    max_concurrent_activities: int = 32
    max_concurrent_workflow_tasks: int = 32
    max_task_queue_activities_per_second: float | None = None
    max_activities_per_second: float | None = None
    graceful_shutdown_timeout_seconds: float = 30.0
    max_cached_workflows: int = 1000
    build_id: str | None = None
    identity: str | None = None

    def __post_init__(self) -> None:
        tq = self.task_queue.strip()
        if not tq:
            raise ValueError("task_queue must be non-empty")
        if isinstance(self.max_concurrent_activities, bool) or self.max_concurrent_activities <= 0:
            raise ValueError("max_concurrent_activities must be positive")
        if (
            isinstance(self.max_concurrent_workflow_tasks, bool)
            or self.max_concurrent_workflow_tasks <= 0
        ):
            raise ValueError("max_concurrent_workflow_tasks must be positive")
        if isinstance(self.max_cached_workflows, bool) or self.max_cached_workflows < 0:
            raise ValueError("max_cached_workflows must be >= 0")
        if (
            isinstance(self.graceful_shutdown_timeout_seconds, bool)
            or not math.isfinite(self.graceful_shutdown_timeout_seconds)
            or self.graceful_shutdown_timeout_seconds < 0.0
        ):
            raise ValueError("graceful_shutdown_timeout_seconds must be finite and >= 0")
        for rate_name, rate_val in (
            ("max_task_queue_activities_per_second", self.max_task_queue_activities_per_second),
            ("max_activities_per_second", self.max_activities_per_second),
        ):
            if rate_val is not None and (
                isinstance(rate_val, bool) or not math.isfinite(rate_val) or rate_val <= 0.0
            ):
                raise ValueError(f"{rate_name} must be finite and > 0")
        bid = _reject_blank_optional(self.build_id, field_name="build_id")
        ident = _reject_blank_optional(self.identity, field_name="identity")
        object.__setattr__(self, "task_queue", tq)
        object.__setattr__(self, "build_id", bid)
        object.__setattr__(self, "identity", ident)


@dataclass(frozen=True)
class StreamMessageCoordinateDto:
    """Opaque broker acknowledgment token identifying one message inside a micro-batch."""

    ack_token: str

    def __post_init__(self) -> None:
        cleaned = self.ack_token.strip()
        if not cleaned:
            raise ValueError("StreamMessageCoordinateDto.ack_token must be non-empty")
        object.__setattr__(self, "ack_token", cleaned)


@dataclass(frozen=True)
class StreamBatchMessageDto:
    """Broker-agnostic immutable frame passed into a stream-triggered Temporal workflow."""

    topic: str
    ack_token: str
    message_id: str
    payload_b64: str
    key: str | None = None
    partition: int | None = None
    offset: int | None = None

    def __post_init__(self) -> None:
        cleaned = self.ack_token.strip()
        if not cleaned:
            raise ValueError("StreamBatchMessageDto.ack_token must be non-empty")
        object.__setattr__(self, "ack_token", cleaned)

    @classmethod
    def from_raw(
        cls,
        *,
        topic: str,
        ack_token: str,
        message_id: str,
        payload_bytes: bytes,
        key: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> StreamBatchMessageDto:
        """Encode raw broker bytes deterministically into a JSON-safe DTO."""
        return cls(
            topic=topic,
            ack_token=ack_token,
            message_id=message_id,
            payload_b64=base64.b64encode(payload_bytes).decode("ascii"),
            key=key,
            partition=partition,
            offset=offset,
        )

    def decode_payload_bytes(self) -> bytes:
        """Decode base64 payload bytes back into raw immutable bytes."""
        return base64.b64decode(self.payload_b64.encode("ascii"), validate=True)


@dataclass(frozen=True)
class StreamBatchWorkflowInput:
    """Generic micro-batch payload passed from a stream ingress bridge into a Temporal workflow."""

    batch_id: str
    source_topic: str
    messages: tuple[StreamBatchMessageDto, ...] = ()


@dataclass(frozen=True)
class StreamBatchWorkflowOutcome:
    """Generic micro-batch execution outcome returned to the platform stream bridge."""

    received_count: int
    processed_count: int = 0
    rejected_coordinates: tuple[StreamMessageCoordinateDto, ...] = ()
    nack_batch: bool = False
    failure_reason: str | None = None
