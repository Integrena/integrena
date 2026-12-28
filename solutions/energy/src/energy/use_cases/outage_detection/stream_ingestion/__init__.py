"""Direct-ingest outage telemetry stream package (zero Temporal coupling)."""

from __future__ import annotations

from energy.use_cases.outage_detection.stream_ingestion.handler import OutageTelemetryStreamHandler
from energy.use_cases.outage_detection.stream_ingestion.payload_parser import (
    decode_outage_messages,
    parse_outage_event_bytes,
)

__all__ = [
    "OutageTelemetryStreamHandler",
    "decode_outage_messages",
    "parse_outage_event_bytes",
]
