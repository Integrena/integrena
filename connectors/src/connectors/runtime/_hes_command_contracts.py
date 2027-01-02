"""Domain-agnostic HES device-command wire DTOs and transport protocol (Root 2)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from connections import ConnectionProtocol, ConnectionSpec
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class HesWireCommandDispatchRequest:
    """Domain-agnostic outbound HES device command wire payload."""

    batch_id: str
    command_id: str
    meter_serial: str
    hes_vendor: str
    hes_connection_id: str | None
    entity_type: str
    correlation_id: str
    rest_payload: JsonDict
    kafka_payload: JsonDict


@dataclass(frozen=True)
class HesWireCommandDispatchOutcome:
    """Raw wire outcome returned by HES REST or Kafka command transport."""

    hes_vendor: str
    hes_connection_id: str
    hes_transport: ConnectionProtocol
    hes_command_id: str
    http_status_code: int | None
    response_payload_json: JsonDict | None
    dispatched_at_utc: datetime
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False


@dataclass(frozen=True)
class HesWireCommandCancelRequest:
    """Domain-agnostic outbound HES command cancel wire payload."""

    batch_id: str
    command_id: str
    hes_command_id: str
    meter_serial: str
    hes_vendor: str
    hes_connection_id: str | None
    entity_type: str
    correlation_id: str
    rest_payload: JsonDict
    kafka_payload: JsonDict


@dataclass(frozen=True)
class HesWireCommandCancelOutcome:
    """Raw wire outcome returned by HES REST or Kafka command cancellation."""

    hes_vendor: str
    hes_command_id: str
    cancelled: bool
    detail: str
    delivery_ledger_id: str | None = None


class HesWireTransportPort(Protocol):
    """Protocol implemented by REST and Kafka HES wire transports."""

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: HesWireCommandDispatchRequest,
    ) -> Result[HesWireCommandDispatchOutcome, DomainError]: ...

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: HesWireCommandCancelRequest,
    ) -> Result[HesWireCommandCancelOutcome, DomainError]: ...


__all__ = [
    "HesWireCommandCancelOutcome",
    "HesWireCommandCancelRequest",
    "HesWireCommandDispatchOutcome",
    "HesWireCommandDispatchRequest",
    "HesWireTransportPort",
]
