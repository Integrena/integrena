"""Explicit dot-notation mappers and cursor codecs for ``WorkflowLink``."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime

from correlation.links_domain import WorkflowLink, WorkflowLinkKind, WorkflowLinkStatus
from correlation.links_models import WorkflowLinkRecord
from correlation.links_ports import WorkflowLinkErrorCode
from seedwork import DomainError, Result, ValidationError, normalize_optional_utc


def workflow_link_to_record(link: WorkflowLink) -> WorkflowLinkRecord:
    """Explicit dot-notation domain -> ORM mapper for ``WorkflowLink``."""
    return WorkflowLinkRecord(
        id=link.id,
        module_name=link.module_name,
        root_workflow_id=link.root_workflow_id,
        parent_workflow_id=link.parent_workflow_id,
        parent_workflow_type=link.parent_workflow_type,
        child_workflow_id=link.child_workflow_id,
        child_workflow_type=link.child_workflow_type,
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


def workflow_link_to_domain(rec: WorkflowLinkRecord) -> WorkflowLink:
    """Explicit dot-notation ORM -> domain mapper for ``WorkflowLink``."""
    return WorkflowLink(
        id=rec.id,
        module_name=rec.module_name,
        root_workflow_id=rec.root_workflow_id,
        parent_workflow_id=rec.parent_workflow_id,
        parent_workflow_type=rec.parent_workflow_type,
        child_workflow_id=rec.child_workflow_id,
        child_workflow_type=rec.child_workflow_type,
        link_kind=WorkflowLinkKind(rec.link_kind),
        status=WorkflowLinkStatus(rec.status),
        correlation_key=rec.correlation_key,
        secondary_key=rec.secondary_key,
        item_label=rec.item_label,
        waiting_on_label=rec.waiting_on_label,
        root_trace_id=rec.root_trace_id,
        child_trace_id=rec.child_trace_id,
        connection_id=rec.connection_id,
        vendor=rec.vendor,
        expires_at_utc=rec.expires_at_utc,
        linked_at_utc=rec.linked_at_utc,
        completed_at_utc=rec.completed_at_utc,
        created_at_utc=rec.created_at_utc,
        updated_at_utc=rec.updated_at_utc,
    )


def workflow_link_row_dict(link: WorkflowLink) -> dict[str, object]:
    """Serialize a ``WorkflowLink`` into an INSERT value mapping."""
    return {
        "id": link.id,
        "module_name": link.module_name,
        "root_workflow_id": link.root_workflow_id,
        "parent_workflow_id": link.parent_workflow_id,
        "parent_workflow_type": link.parent_workflow_type,
        "child_workflow_id": link.child_workflow_id,
        "child_workflow_type": link.child_workflow_type,
        "link_kind": link.link_kind.value,
        "status": link.status.value,
        "correlation_key": link.correlation_key,
        "secondary_key": link.secondary_key,
        "item_label": link.item_label,
        "waiting_on_label": link.waiting_on_label,
        "root_trace_id": link.root_trace_id,
        "child_trace_id": link.child_trace_id,
        "connection_id": link.connection_id,
        "vendor": link.vendor,
        "expires_at_utc": link.expires_at_utc,
        "linked_at_utc": link.linked_at_utc,
        "completed_at_utc": link.completed_at_utc,
        "created_at_utc": link.created_at_utc,
        "updated_at_utc": link.updated_at_utc,
    }


def encode_link_cursor(created_at_utc: datetime, link_id: str) -> str:
    """Encode a stable keyset pagination cursor for ``platform_workflow_links``."""
    raw = json.dumps({"ts": created_at_utc.astimezone(UTC).isoformat(), "id": link_id}).encode()
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_link_cursor(
    cursor: str | None,
) -> Result[tuple[datetime, str] | None, DomainError]:
    """Decode and validate a keyset cursor, failing closed with ``ValidationError`` if malformed."""
    if cursor is None or not cursor.strip():
        return Result.ok(None)
    invalid = ValidationError(
        code=WorkflowLinkErrorCode.INVALID_CURSOR.value,
        message="Malformed workflow link pagination cursor.",
        remediation_hint="Pass an unmodified next_cursor returned by the previous page.",
    )
    try:
        payload = json.loads(
            base64.urlsafe_b64decode(cursor.strip().encode("ascii")).decode("utf-8")
        )
    except (ValueError, TypeError):
        return Result.fail(invalid)
    if not isinstance(payload, dict):
        return Result.fail(invalid)
    raw_ts = payload.get("ts")
    raw_id = payload.get("id")
    if not isinstance(raw_ts, str) or not isinstance(raw_id, str) or not raw_id.strip():
        return Result.fail(invalid)
    try:
        parsed_ts = datetime.fromisoformat(raw_ts)
    except ValueError:
        return Result.fail(invalid)
    norm_ts = normalize_optional_utc(parsed_ts, field_name="cursor.ts")
    if norm_ts.is_err:
        return Result.fail(invalid)
    return Result.ok((norm_ts.unwrap(), raw_id))


__all__ = [
    "decode_link_cursor",
    "encode_link_cursor",
    "workflow_link_row_dict",
    "workflow_link_to_domain",
    "workflow_link_to_record",
]
