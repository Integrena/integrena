"""Domain-agnostic stream ingress DTOs and signal correlation contracts for Temporal workflows."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from seedwork import DomainError, JsonDict, Result


class StreamDispatchMode(StrEnum):
    """How the platform stream worker dispatches Kafka/broker micro-batches."""

    EXECUTE_SYNC = "EXECUTE_SYNC"
    START_ASYNC = "START_ASYNC"
    SIGNAL_WORKFLOW = "SIGNAL_WORKFLOW"
    DIRECT_INGEST = "DIRECT_INGEST"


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


__all__ = [
    "StreamBatchMessageDto",
    "StreamBatchWorkflowInput",
    "StreamBatchWorkflowOutcome",
    "StreamCorrelationResolverPort",
    "StreamDispatchMode",
    "StreamMessageCoordinateDto",
    "StreamSignalTarget",
]
