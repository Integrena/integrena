"""Explicit ORM <-> domain mappers for ProfileReadBatchRecord & ProfileReadCommandRecord."""

from __future__ import annotations

from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import (
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPriority,
)


def profile_read_batch_to_domain(row: ProfileReadBatchRecord) -> ProfileReadBatch:
    return ProfileReadBatch(
        id=row.id,
        source_system=row.source_system,
        request_id=row.request_id,
        request_fingerprint_sha256=row.request_fingerprint_sha256,
        key_reference=row.key_reference,
        profile_name=ProfileReadName(row.profile_name),
        profile_obis=row.profile_obis,
        command_to=ProfileCommandDestination(row.command_to),
        priority=ProfileReadPriority(row.priority),
        start_date_utc=row.start_date_utc,
        end_date_utc=row.end_date_utc,
        expiry_at_utc=row.expiry_at_utc,
        retry_count_limit=row.retry_count_limit,
        retry_interval_seconds=row.retry_interval_seconds,
        total_devices=row.total_devices,
        succeeded_count=row.succeeded_count,
        partial_count=row.partial_count,
        no_data_count=row.no_data_count,
        failed_count=row.failed_count,
        expired_count=row.expired_count,
        status=ProfileReadBatchStatus(row.status),
        temporal_workflow_id=row.temporal_workflow_id,
        trace_id=row.trace_id,
        raw_event_id=row.raw_event_id,
        ack_timestamp_utc=row.ack_timestamp_utc,
        created_at_utc=row.created_at_utc,
        completed_at_utc=row.completed_at_utc,
    )


def profile_read_batch_to_record(batch: ProfileReadBatch) -> ProfileReadBatchRecord:
    return ProfileReadBatchRecord(
        id=batch.id,
        source_system=batch.source_system,
        request_id=batch.request_id,
        request_fingerprint_sha256=batch.request_fingerprint_sha256,
        key_reference=batch.key_reference,
        profile_name=batch.profile_name.value,
        profile_obis=batch.profile_obis,
        command_to=batch.command_to.value,
        priority=batch.priority.value,
        start_date_utc=batch.start_date_utc,
        end_date_utc=batch.end_date_utc,
        expiry_at_utc=batch.expiry_at_utc,
        retry_count_limit=batch.retry_count_limit,
        retry_interval_seconds=batch.retry_interval_seconds,
        total_devices=batch.total_devices,
        succeeded_count=batch.succeeded_count,
        partial_count=batch.partial_count,
        no_data_count=batch.no_data_count,
        failed_count=batch.failed_count,
        expired_count=batch.expired_count,
        status=batch.status.value,
        temporal_workflow_id=batch.temporal_workflow_id,
        trace_id=batch.trace_id,
        raw_event_id=batch.raw_event_id,
        ack_timestamp_utc=batch.ack_timestamp_utc,
        created_at_utc=batch.created_at_utc,
        completed_at_utc=batch.completed_at_utc,
    )


def profile_read_command_to_domain(row: ProfileReadCommandRecord) -> ProfileReadCommand:
    return ProfileReadCommand(
        id=row.id,
        batch_id=row.batch_id,
        device_id=row.device_id,
        tracking_id=row.tracking_id,
        status=ProfileReadCommandStatus(row.status),
        attempts_used=row.attempts_used,
        next_attempt_at_utc=row.next_attempt_at_utc,
        dispatch_lease_expires_at_utc=row.dispatch_lease_expires_at_utc,
        hes_vendor=row.hes_vendor,
        hes_connection_id=row.hes_connection_id,
        hes_job_id=row.hes_job_id,
        bronze_uri=row.bronze_uri,
        delivery_ledger_id=row.delivery_ledger_id,
        status_delivery_ledger_id=row.status_delivery_ledger_id,
        records_published=row.records_published,
        error_code=row.error_code,
        error_message=row.error_message,
        execution_started_at_utc=row.execution_started_at_utc,
        completed_at_utc=row.completed_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def profile_read_command_values(cmd: ProfileReadCommand) -> dict[str, object]:
    return {
        "id": cmd.id,
        "batch_id": cmd.batch_id,
        "device_id": cmd.device_id,
        "tracking_id": cmd.tracking_id,
        "status": cmd.status.value,
        "attempts_used": cmd.attempts_used,
        "next_attempt_at_utc": cmd.next_attempt_at_utc,
        "dispatch_lease_expires_at_utc": cmd.dispatch_lease_expires_at_utc,
        "hes_vendor": cmd.hes_vendor,
        "hes_connection_id": cmd.hes_connection_id,
        "hes_job_id": cmd.hes_job_id,
        "bronze_uri": cmd.bronze_uri,
        "delivery_ledger_id": cmd.delivery_ledger_id,
        "status_delivery_ledger_id": cmd.status_delivery_ledger_id,
        "records_published": cmd.records_published,
        "error_code": cmd.error_code,
        "error_message": cmd.error_message,
        "execution_started_at_utc": cmd.execution_started_at_utc,
        "completed_at_utc": cmd.completed_at_utc,
        "updated_at_utc": cmd.updated_at_utc,
    }


__all__ = [
    "profile_read_batch_to_domain",
    "profile_read_batch_to_record",
    "profile_read_command_to_domain",
    "profile_read_command_values",
]
