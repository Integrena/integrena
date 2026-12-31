"""Generic Layer-1 record-detail lineage DTOs and empty-envelope serializer.

Vertical modules project domain-specific cross-entity links into ``RecordContextItemDto``
entries so the Layer-1 Operations Cockpit UI renders linked context declaratively with
zero vertical field leakage.
"""

from __future__ import annotations

from dataclasses import dataclass

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from runtime.entity_specs import PiiVisibilityMode
from seedwork import JsonDict


@dataclass(frozen=True, slots=True)
class RecordContextItemDto:
    """Declarative linked-context entry rendered by generic record detail screens."""

    key: str
    label: str
    value: str
    target_entity_key: str | None = None
    target_record_id: str | None = None
    search_entity_key: str | None = None
    search_query: str | None = None


def serialize_record_context_item_dict(item: RecordContextItemDto) -> JsonDict:
    """Serialize a ``RecordContextItemDto`` into its wire JSON mapping."""
    return {
        "key": item.key,
        "label": item.label,
        "value": item.value,
        "target_entity_key": item.target_entity_key,
        "target_record_id": item.target_record_id,
        "search_entity_key": item.search_entity_key,
        "search_query": item.search_query,
    }


def empty_record_lineage_dict() -> JsonDict:
    """Return the canonical empty Layer-1 record lineage envelope."""
    return {
        "context_items": [],
        "raw_event": None,
        "batches": [],
        "deliveries": [],
        "gem_entries": [],
        "traces": [],
        "workflow_id": None,
    }


def serialize_raw_event_lineage_dict(
    raw_event: RawEventAudit,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> JsonDict:
    """Serialize one RawEventAudit domain object to a plain JSON dict (fail-closed masked)."""
    redact_payloads = visibility_mode is not PiiVisibilityMode.UNMASKED
    return {
        "id": raw_event.id,
        "source_system": raw_event.source_system,
        "event_type": raw_event.event_type,
        "status": raw_event.status.value,
        "quarantine_reason_code": raw_event.quarantine_reason_code,
        "remediation_hint": raw_event.remediation_hint,
        "trace_id": raw_event.trace_id,
        "correlation_id": raw_event.correlation_id,
        "http_status_code": raw_event.http_status_code,
        "payload_sha256": raw_event.payload_sha256,
        "payload_bytes": raw_event.payload_bytes,
        "bronze_uri": raw_event.bronze_uri,
        "payload_hot_ref": raw_event.payload_hot_ref,
        "source_stream_ref": raw_event.source_stream_ref,
        "request_payload_json": None if redact_payloads else raw_event.request_payload_json,
        "response_payload_json": None if redact_payloads else raw_event.response_payload_json,
        "received_at_utc": raw_event.received_at_utc.isoformat(),
        "processed_at_utc": (
            raw_event.processed_at_utc.isoformat() if raw_event.processed_at_utc else None
        ),
    }


def serialize_delivery_lineage_dict(
    delivery: DeliveryLedgerEntry,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> JsonDict:
    """Serialize one DeliveryLedgerEntry to a plain JSON dict (fail-closed masked)."""
    redact_payloads = visibility_mode is not PiiVisibilityMode.UNMASKED
    return {
        "id": delivery.id,
        "idempotency_key": delivery.idempotency_key,
        "target_system": delivery.target_system,
        "transport": delivery.transport.value,
        "entity_type": delivery.entity_type,
        "entity_id": delivery.entity_id,
        "contains_pii": delivery.contains_pii,
        "trace_id": delivery.trace_id,
        "correlation_id": delivery.correlation_id,
        "status": delivery.status.value,
        "attempt_count": delivery.attempt_count,
        "record_count": delivery.record_count,
        "payload_sha256": delivery.payload_sha256,
        "external_ack_id": delivery.external_ack_id,
        "http_status_code": delivery.http_status_code,
        "error_code": delivery.error_code,
        "error_detail": delivery.error_detail,
        "outbound_payload_uri": delivery.outbound_payload_uri,
        "payload_hot_ref": delivery.payload_hot_ref,
        "request_payload_json": None if redact_payloads else delivery.request_payload_json,
        "response_payload_json": None if redact_payloads else delivery.response_payload_json,
        "created_at_utc": delivery.created_at_utc.isoformat(),
        "delivered_at_utc": (
            delivery.delivered_at_utc.isoformat() if delivery.delivered_at_utc is not None else None
        ),
    }


__all__ = [
    "RecordContextItemDto",
    "empty_record_lineage_dict",
    "serialize_delivery_lineage_dict",
    "serialize_raw_event_lineage_dict",
    "serialize_record_context_item_dict",
]
