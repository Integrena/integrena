"""ORM <-> domain mappers and DatabaseError translation for Platform Workflow Correlation."""

from __future__ import annotations

from correlation.domain import WorkflowCorrelation
from correlation.models import WorkflowCorrelationRecord
from database.exceptions import DatabaseError, DuplicateEntityError
from security import scrub_string_value
from seedwork import ConflictError, DomainError, TransientError


def db_error_to_domain(exc: DatabaseError) -> DomainError:
    scrubbed = scrub_string_value(str(exc))
    if isinstance(exc, DuplicateEntityError):
        return ConflictError(
            code="CORRELATION_CONFLICT",
            message=f"Workflow correlation conflicted with an existing row: {scrubbed}",
            remediation_hint="Retry correlation registration with the existing correlation key.",
        )
    return TransientError(
        code="CORRELATION_DB_ERROR",
        message=f"Database error updating workflow correlation: {scrubbed}",
        remediation_hint="Retry the correlation update after database connectivity recovers.",
    )


def correlation_to_domain(record: WorkflowCorrelationRecord) -> WorkflowCorrelation:
    return WorkflowCorrelation(
        id=record.id,
        module_name=record.module_name,
        correlation_key=record.correlation_key,
        secondary_key=record.secondary_key,
        group_key=record.group_key,
        connection_id=record.connection_id,
        vendor=record.vendor,
        workflow_id=record.workflow_id,
        workflow_type=record.workflow_type,
        signal_name=record.signal_name,
        is_terminal=record.is_terminal,
        expires_at_utc=record.expires_at_utc,
        late_signal_count=record.late_signal_count,
        last_late_signal_at_utc=record.last_late_signal_at_utc,
        last_late_payload_json=(
            dict(record.last_late_payload_json)
            if record.last_late_payload_json is not None
            else None
        ),
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def correlation_to_record(correlation: WorkflowCorrelation) -> WorkflowCorrelationRecord:
    return WorkflowCorrelationRecord(
        id=correlation.id,
        module_name=correlation.module_name,
        correlation_key=correlation.correlation_key,
        secondary_key=correlation.secondary_key,
        group_key=correlation.group_key,
        connection_id=correlation.connection_id,
        vendor=correlation.vendor,
        workflow_id=correlation.workflow_id,
        workflow_type=correlation.workflow_type,
        signal_name=correlation.signal_name,
        is_terminal=correlation.is_terminal,
        expires_at_utc=correlation.expires_at_utc,
        late_signal_count=correlation.late_signal_count,
        last_late_signal_at_utc=correlation.last_late_signal_at_utc,
        last_late_payload_json=(
            dict(correlation.last_late_payload_json)
            if correlation.last_late_payload_json is not None
            else None
        ),
        created_at_utc=correlation.created_at_utc,
        updated_at_utc=correlation.updated_at_utc,
    )


__all__ = [
    "correlation_to_domain",
    "correlation_to_record",
    "db_error_to_domain",
]
