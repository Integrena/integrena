"""Industry-agnostic outbound command wire DTOs and transport protocols (Root 2)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from connections import ConnectionProtocol, ConnectionSpec
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class WireCommandDispatchRequest:
    """Industry-agnostic outbound command dispatch wire payload (REST & Kafka)."""

    batch_id: str
    command_id: str
    partition_key: str
    vendor: str
    connection_id: str | None
    entity_type: str
    correlation_id: str
    rest_payload: JsonDict
    kafka_payload: JsonDict
    idempotency_prefix: str = "cmd"
    event_type: str = "device_command.requested"
    error_code_prefix: str = "CMD"
    target_label_prefix: str = "Command"
    ack_id_field: str | None = None


@dataclass(frozen=True)
class WireCommandDispatchOutcome:
    """Raw wire outcome returned by REST or Kafka outbound command transport."""

    vendor: str
    connection_id: str
    transport: ConnectionProtocol
    external_command_id: str
    http_status_code: int | None
    response_payload_json: JsonDict | None
    dispatched_at_utc: datetime
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False


@dataclass(frozen=True)
class WireCommandCancelRequest:
    """Industry-agnostic outbound command cancel wire payload (REST & Kafka)."""

    batch_id: str
    command_id: str
    external_command_id: str
    partition_key: str
    vendor: str
    connection_id: str | None
    entity_type: str
    correlation_id: str
    rest_payload: JsonDict
    kafka_payload: JsonDict
    idempotency_prefix: str = "cmd_cancel"
    event_type: str = "device_command.cancel"
    error_code_prefix: str = "CMD_CANCEL"
    target_label_prefix: str = "Command"


@dataclass(frozen=True)
class WireCommandCancelOutcome:
    """Raw wire outcome returned by REST or Kafka command cancellation."""

    vendor: str
    external_command_id: str
    cancelled: bool
    detail: str
    delivery_ledger_id: str | None = None


class WireCommandTransportPort(Protocol):
    """Protocol implemented by REST and Kafka outbound command wire transports."""

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandDispatchRequest,
    ) -> Result[WireCommandDispatchOutcome, DomainError]: ...

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandCancelRequest,
    ) -> Result[WireCommandCancelOutcome, DomainError]: ...


class CommandRouterPort(Protocol):
    """Connection-routed outbound command transport contract (REST / Kafka)."""

    async def dispatch_command(
        self, request: WireCommandDispatchRequest
    ) -> Result[WireCommandDispatchOutcome, DomainError]: ...

    async def cancel_command(
        self, request: WireCommandCancelRequest
    ) -> Result[WireCommandCancelOutcome, DomainError]: ...


__all__ = [
    "CommandRouterPort",
    "WireCommandCancelOutcome",
    "WireCommandCancelRequest",
    "WireCommandDispatchOutcome",
    "WireCommandDispatchRequest",
    "WireCommandTransportPort",
]
