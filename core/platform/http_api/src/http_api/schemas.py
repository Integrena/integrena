"""Generic Layer-1 Pydantic wire schemas and lineage serializers shared by API and plugins."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from pydantic import BaseModel

from audit import RawEventAudit
from correlation import WorkflowLink, WorkflowLinkKind
from delivery_ledger import DeliveryLedgerEntry
from http_api.ports import PiiVisibilityMode
from runtime.read_model_contracts import (
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
)
from seedwork import JsonDict
from temporal import WorkflowTriggerKind


class EntityColumnSchemaResponse(BaseModel):
    key: str
    label: str
    data_type: str
    primary: bool = False
    pii: bool = False
    filterable: bool = True
    sortable: bool = True
    hidden_by_default: bool = False


class EntityRecordsResponse(BaseModel):
    entity_key: str
    label: str
    total_count: int
    limit: int
    offset: int
    pii_masked: bool
    columns: list[EntityColumnSchemaResponse]
    rows: list[JsonDict]


class RecordLineageDeliveryResponse(BaseModel):
    id: str
    idempotency_key: str
    target_system: str
    transport: str
    entity_type: str | None = None
    entity_id: str | None = None
    contains_pii: bool = True
    trace_id: str | None = None
    correlation_id: str | None = None
    status: str
    attempt_count: int = 1
    record_count: int = 0
    payload_sha256: str = ""
    external_ack_id: str | None = None
    http_status_code: int | None = None
    error_code: str | None = None
    error_detail: str | None = None
    outbound_payload_uri: str | None = None
    payload_hot_ref: str | None = None
    payload_read_source: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    created_at_utc: str | None = None
    delivered_at_utc: str | None = None


class RecordLineageGemResponse(BaseModel):
    external_system: str
    external_id: str
    entity_type: str


class RecordLineageTraceResponse(BaseModel):
    trace_id: str
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    status: str
    primary_layer: str
    replay_count: int
    created_at: str | None = None


class RecordRawEventLineageResponse(BaseModel):
    id: str
    source_system: str
    event_type: str
    status: str
    quarantine_reason_code: str | None = None
    remediation_hint: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    http_status_code: int | None = None
    payload_sha256: str
    payload_bytes: int
    bronze_uri: str | None = None
    payload_hot_ref: str | None = None
    source_stream_ref: str | None = None
    payload_read_source: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    received_at_utc: str
    processed_at_utc: str | None = None


def serialize_raw_event_lineage(
    raw_event: RawEventAudit,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> RecordRawEventLineageResponse:
    """Serialize one RawEventAudit domain object to its wire DTO (fail-closed masked by default)."""
    return RecordRawEventLineageResponse.model_validate(
        serialize_raw_event_lineage_dict(raw_event, visibility_mode=visibility_mode)
    )


def serialize_delivery_lineage(
    delivery: DeliveryLedgerEntry,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> RecordLineageDeliveryResponse:
    """Serialize one DeliveryLedgerEntry to its wire DTO (fail-closed masked by default)."""
    return RecordLineageDeliveryResponse.model_validate(
        serialize_delivery_lineage_dict(delivery, visibility_mode=visibility_mode)
    )


class WorkflowLinkNodeResponse(BaseModel):
    """Canonical wire schema for a single connected workflow link node."""

    id: str
    module_name: str
    root_workflow_id: str
    parent_workflow_id: str
    parent_workflow_type: str
    parent_display_name: str | None = None
    parent_trigger_label: str | None = None
    child_workflow_id: str | None = None
    child_workflow_type: str | None = None
    child_display_name: str | None = None
    child_trigger_label: str | None = None
    link_kind: str
    status: str
    correlation_key: str
    secondary_key: str | None = None
    item_label: str | None = None
    waiting_on_label: str | None = None
    root_trace_id: str | None = None
    child_trace_id: str | None = None
    connection_id: str | None = None
    vendor: str | None = None
    expires_at_utc: datetime | None = None
    linked_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None
    created_at_utc: datetime
    updated_at_utc: datetime


def serialize_workflow_link(
    link: WorkflowLink,
    *,
    display_names: Mapping[str, str] | None = None,
    trigger_labels: Mapping[str, str] | None = None,
) -> WorkflowLinkNodeResponse:
    """Single-source serializer for ``WorkflowLink`` across workflow trees and global search."""
    names = display_names or {}
    triggers = trigger_labels or {}
    child_trigger = (
        WorkflowTriggerKind.REPLAY.label
        if link.link_kind is WorkflowLinkKind.REPLAY
        else (
            triggers.get(link.child_workflow_type) if link.child_workflow_type is not None else None
        )
    )
    return WorkflowLinkNodeResponse(
        id=link.id,
        module_name=link.module_name,
        root_workflow_id=link.root_workflow_id,
        parent_workflow_id=link.parent_workflow_id,
        parent_workflow_type=link.parent_workflow_type,
        parent_display_name=names.get(link.parent_workflow_type),
        parent_trigger_label=triggers.get(link.parent_workflow_type),
        child_workflow_id=link.child_workflow_id,
        child_workflow_type=link.child_workflow_type,
        child_display_name=(
            names.get(link.child_workflow_type) if link.child_workflow_type is not None else None
        ),
        child_trigger_label=child_trigger,
        link_kind=link.link_kind.value,
        status=link.status.value,
        correlation_key=link.correlation_key,
        secondary_key=link.secondary_key,
        item_label=link.item_label,
        waiting_on_label=link.waiting_on_label,
        root_trace_id=link.root_trace_id,
        child_trace_id=link.child_trace_id,
        connection_id=link.connection_id,
        vendor=link.vendor,
        expires_at_utc=link.expires_at_utc,
        linked_at_utc=link.linked_at_utc,
        completed_at_utc=link.completed_at_utc,
        created_at_utc=link.created_at_utc,
        updated_at_utc=link.updated_at_utc,
    )
