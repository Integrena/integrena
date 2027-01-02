"""Pure stdlib industry-agnostic wire protocol and replay-stage enumerations."""

from __future__ import annotations

from enum import StrEnum


class ConnectionProtocol(StrEnum):
    """Wire transport protocol supported by a configured integration endpoint."""

    REST = "REST"
    SOAP = "SOAP"
    SFTP = "SFTP"
    WEBHOOK = "WEBHOOK"
    KAFKA = "KAFKA"


class ReplayKind(StrEnum):
    """Supported pipeline replay execution modes across Ingress, Quarantine, and Egress."""

    SLICE_REPLAY = "SLICE_REPLAY"
    BRONZE_REPLAY = "BRONZE_REPLAY"
    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    DELIVERY_REPLAY = "DELIVERY_REPLAY"
    RAW_EVENT_REPLAY = "RAW_EVENT_REPLAY"


__all__ = [
    "ConnectionProtocol",
    "ReplayKind",
]
