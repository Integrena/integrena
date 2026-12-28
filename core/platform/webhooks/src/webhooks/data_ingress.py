"""Pure Hexagonal contracts for Kafka-first untouched raw-byte DATA webhook ingress."""

from __future__ import annotations

import base64
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from seedwork import DomainError, JsonDict, Result, ValidationError

INLINE_WEBHOOK_KAFKA_MAX_BYTES = 512 * 1024  # 512 KiB Bronze S3 spill threshold before Kafka
DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION = 1
DATA_WEBHOOK_EVENT_TYPE = "platform.webhook.data.received"
DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE = "DATA_WEBHOOK_BROKER_UNAVAILABLE"

_PARTITION_KEY_CANDIDATES: tuple[str, ...] = (
    "external_id",
    "id",
    "account_number",
    "record_id",
    "serial_number",
    "code",
    "key",
    "order_id",
    "external_order_id",
)


def extract_webhook_partition_key(
    *,
    connection_id: str,
    entity_id: str,
    records: Sequence[JsonDict],
    tenant_id: str | None = None,
) -> str:
    """Compute a deterministic Kafka partition key preserving per-tenant, per-record order."""
    clean_tenant = tenant_id.strip() if tenant_id is not None else ""
    prefix = f"{clean_tenant}:" if clean_tenant else ""
    base = f"{prefix}{connection_id.strip()}:{entity_id.strip()}"
    if len(records) == 1:
        rec = records[0]
        for field_name in _PARTITION_KEY_CANDIDATES:
            raw = rec.get(field_name)
            if isinstance(raw, str) and raw.strip():
                return f"{base}:{raw.strip()[:128]}"
            if isinstance(raw, int) and not isinstance(raw, bool):
                return f"{base}:{raw}"
    return base


@dataclass(frozen=True, slots=True)
class DataWebhookEnvelope:
    """Immutable raw-byte DATA webhook envelope transported verbatim through Kafka.

    Carries EITHER ``raw_body_b64`` (exact untouched HTTP body bytes for payloads <= 512 KiB)
    OR ``bronze_uri`` (WORM S3/RustFS pointer for payloads > 512 KiB), never a mutated JSON
    re-serialization — preserving bit-for-bit ``payload_sha256`` Customer Support Observability.
    """

    trace_id: str
    correlation_id: str | None
    endpoint_slug: str
    event_name: str | None
    connection_id: str
    entity_id: str
    canonical_entity_type: str
    external_dedup_key: str | None
    payload_sha256: str
    payload_bytes: int
    received_at_utc: datetime
    headers: tuple[tuple[str, str], ...] = ()
    raw_body_b64: str | None = None
    bronze_uri: str | None = None
    records_count: int = 0
    partition_key: str = ""
    tenant_id: str | None = None
    app_slug: str | None = None
    schema_version: int = DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not self.trace_id.strip():
            raise ValueError("DataWebhookEnvelope.trace_id must be non-empty.")
        if not self.connection_id.strip() or not self.entity_id.strip():
            raise ValueError("DataWebhookEnvelope requires connection_id and entity_id.")
        if (self.raw_body_b64 is None) == (self.bronze_uri is None):
            raise ValueError(
                "DataWebhookEnvelope must carry exactly one of raw_body_b64 or bronze_uri."
            )
        if not self.partition_key.strip():
            clean_tenant = self.tenant_id.strip() if self.tenant_id is not None else ""
            prefix = f"{clean_tenant}:" if clean_tenant else ""
            object.__setattr__(
                self,
                "partition_key",
                f"{prefix}{self.connection_id.strip()}:{self.entity_id.strip()}",
            )

    @classmethod
    def from_raw_bytes(
        cls,
        *,
        trace_id: str,
        correlation_id: str | None,
        endpoint_slug: str,
        event_name: str | None,
        connection_id: str,
        entity_id: str,
        canonical_entity_type: str,
        external_dedup_key: str | None,
        payload_sha256: str,
        raw_body: bytes | None,
        bronze_uri: str | None,
        payload_bytes: int,
        received_at_utc: datetime,
        headers: Sequence[tuple[str, str]] = (),
        records_count: int = 0,
        partition_key: str = "",
        tenant_id: str | None = None,
        app_slug: str | None = None,
    ) -> DataWebhookEnvelope:
        encoded = base64.b64encode(raw_body).decode("ascii") if raw_body is not None else None
        return cls(
            trace_id=trace_id,
            correlation_id=correlation_id,
            endpoint_slug=endpoint_slug,
            event_name=event_name,
            connection_id=connection_id,
            entity_id=entity_id,
            canonical_entity_type=canonical_entity_type,
            external_dedup_key=external_dedup_key,
            payload_sha256=payload_sha256,
            payload_bytes=payload_bytes,
            received_at_utc=received_at_utc.astimezone(UTC),
            headers=tuple(headers),
            raw_body_b64=encoded,
            bronze_uri=bronze_uri,
            records_count=records_count,
            partition_key=partition_key,
            tenant_id=tenant_id,
            app_slug=app_slug,
        )

    def decode_inline_raw_bytes(self) -> Result[bytes | None, DomainError]:
        """Decode untouched inline raw HTTP bytes when ``raw_body_b64`` is present."""
        if self.raw_body_b64 is None:
            return Result.ok(None)
        try:
            return Result.ok(base64.b64decode(self.raw_body_b64.encode("ascii"), validate=True))
        except (ValueError, UnicodeEncodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="CORRUPT_DATA_WEBHOOK_ENVELOPE",
                    message=f"Invalid base64 raw_body_b64 in webhook envelope: {exc}",
                    remediation_hint="Inspect DLQ frame for corrupted webhook payload encoding.",
                )
            )

    def to_wire_bytes(self) -> bytes:
        """Serialize envelope into compact UTF-8 JSON bytes for Kafka transport."""
        payload = {
            "v": self.schema_version,
            "trace_id": self.trace_id,
            "correlation_id": self.correlation_id,
            "endpoint_slug": self.endpoint_slug,
            "event_name": self.event_name,
            "connection_id": self.connection_id,
            "entity_id": self.entity_id,
            "canonical_entity_type": self.canonical_entity_type,
            "external_dedup_key": self.external_dedup_key,
            "payload_sha256": self.payload_sha256,
            "payload_bytes": self.payload_bytes,
            "received_at_utc": self.received_at_utc.astimezone(UTC).isoformat(),
            "headers": [[k, v] for k, v in self.headers],
            "raw_body_b64": self.raw_body_b64,
            "bronze_uri": self.bronze_uri,
            "records_count": self.records_count,
            "partition_key": self.partition_key,
            "tenant_id": self.tenant_id,
            "app_slug": self.app_slug,
        }
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_wire_bytes(cls, data: bytes) -> Result[DataWebhookEnvelope, DomainError]:
        """Parse and validate a Kafka wire frame into ``DataWebhookEnvelope``."""
        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="CORRUPT_DATA_WEBHOOK_ENVELOPE",
                    message=f"Webhook ingress frame is not valid UTF-8 JSON: {exc}",
                    remediation_hint="Inspect the DLQ topic frame for malformed producer output.",
                )
            )
        if not isinstance(obj, dict):
            return Result.fail(
                ValidationError(
                    code="CORRUPT_DATA_WEBHOOK_ENVELOPE",
                    message="Webhook ingress frame must decode to a JSON object.",
                    remediation_hint="Inspect the DLQ topic frame for malformed producer output.",
                )
            )
        try:
            raw_headers = obj.get("headers") or []
            parsed_headers = tuple(
                (str(pair[0]), str(pair[1]))
                for pair in raw_headers
                if isinstance(pair, list) and len(pair) == 2
            )
            received = datetime.fromisoformat(str(obj["received_at_utc"])).astimezone(UTC)
            env = cls(
                schema_version=int(obj.get("v", DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION)),
                trace_id=str(obj["trace_id"]),
                correlation_id=(
                    str(obj["correlation_id"]) if obj.get("correlation_id") is not None else None
                ),
                endpoint_slug=str(obj["endpoint_slug"]),
                event_name=(str(obj["event_name"]) if obj.get("event_name") is not None else None),
                connection_id=str(obj["connection_id"]),
                entity_id=str(obj["entity_id"]),
                canonical_entity_type=str(obj["canonical_entity_type"]),
                external_dedup_key=(
                    str(obj["external_dedup_key"])
                    if obj.get("external_dedup_key") is not None
                    else None
                ),
                payload_sha256=str(obj["payload_sha256"]),
                payload_bytes=int(obj["payload_bytes"]),
                received_at_utc=received,
                headers=parsed_headers,
                raw_body_b64=(
                    str(obj["raw_body_b64"]) if obj.get("raw_body_b64") is not None else None
                ),
                bronze_uri=(str(obj["bronze_uri"]) if obj.get("bronze_uri") is not None else None),
                records_count=int(obj.get("records_count", 0)),
                partition_key=str(obj.get("partition_key", "")),
                tenant_id=(str(obj["tenant_id"]) if obj.get("tenant_id") is not None else None),
                app_slug=(str(obj["app_slug"]) if obj.get("app_slug") is not None else None),
            )
            return Result.ok(env)
        except (KeyError, TypeError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="CORRUPT_DATA_WEBHOOK_ENVELOPE",
                    message=f"Invalid webhook ingress envelope fields: {exc}",
                    remediation_hint="Verify producer and consumer envelope schema versions.",
                )
            )


@dataclass(frozen=True, slots=True)
class DataWebhookReceipt:
    """Durable acceptance receipt returned by ``DataWebhookIngressPort``."""

    trace_id: str
    topic: str
    partition: int | None = None
    offset: int | None = None
    raw_event_id: str | None = None
    sync_run_id: str | None = None


class DataWebhookIngressPort(Protocol):
    """Pure Hexagonal ingress port decoupling HTTP DATA webhooks from Kafka/direct delivery."""

    async def enqueue_data_webhook(
        self,
        envelope: DataWebhookEnvelope,
    ) -> Result[DataWebhookReceipt, DomainError]: ...


__all__ = [
    "DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE",
    "DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION",
    "DATA_WEBHOOK_EVENT_TYPE",
    "INLINE_WEBHOOK_KAFKA_MAX_BYTES",
    "DataWebhookEnvelope",
    "DataWebhookIngressPort",
    "DataWebhookReceipt",
    "extract_webhook_partition_key",
]
