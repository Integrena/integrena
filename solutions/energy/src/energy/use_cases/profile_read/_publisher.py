"""Terminal Kafka delivery publication and error-code mapping for HES On-Demand Profile Reads."""

from __future__ import annotations

from dataclasses import dataclass

from connections import ConnectionSpec
from energy.domain.models import (
    PROFILE_COMMAND_STATUS_TOPIC,
    PROFILE_READ_CATALOG,
    CanonicalProfileCapture,
    EnergyEntity,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.mappers.mdms_profile_kafka.serializer import (
    serialize_profile_outcome_message,
    serialize_profile_status_message,
)
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import DomainError, ErrorCategory, Result

_DEFAULT_MDM_TARGET_SYSTEM = "oracle_mdm"
_EVENT_TYPE_PREFIX = "energy.profile_read"


@dataclass(frozen=True)
class CommandExecutionOutcome:
    """Outcome summary returned to ``execute_profile_chunk`` for batch metrics."""

    is_terminal: bool
    is_retry_scheduled: bool
    is_awaiting_callback: bool = False


def map_domain_error_to_profile_code(err: DomainError) -> ProfileReadErrorCode:
    try:
        return ProfileReadErrorCode(err.code)
    except ValueError:
        pass
    if err.category is ErrorCategory.NOT_FOUND:
        return ProfileReadErrorCode.DEVICE_NOT_FOUND
    if err.category in (ErrorCategory.AUTHENTICATION, ErrorCategory.AUTHORIZATION):
        return ProfileReadErrorCode.AUTHENTICATION_FAILED
    if err.code.endswith("_TIMEOUT"):
        return ProfileReadErrorCode.METER_RESPONSE_TIMEOUT
    if err.category is ErrorCategory.TRANSIENT:
        return ProfileReadErrorCode.COMMUNICATION_FAILURE
    if err.category is ErrorCategory.VALIDATION:
        return ProfileReadErrorCode.PROFILE_NOT_SUPPORTED
    return ProfileReadErrorCode.INTERNAL_ERROR


async def publish_terminal_profile_outcome(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    status: ProfileReadCommandStatus,
    attempts_used: int,
    iana_timezone: str,
    policy: ProfileReadPolicyConfig,
    kafka_conn: ConnectionSpec | None,
    captures: tuple[CanonicalProfileCapture, ...] = (),
    bronze_uri: str | None = None,
    hes_vendor: str | None = None,
    hes_connection_id: str | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    delivery_correlation_id: str | None = None,
) -> Result[CommandExecutionOutcome, DomainError]:
    """Publish terminal MDMS UTF-8 JSON array via Two-Phase Delivery Ledger and update Postgres."""
    now_utc = ctx.clock()
    effective_correlation_id = delivery_correlation_id or batch.temporal_workflow_id
    catalog_entry = PROFILE_READ_CATALOG[(batch.profile_name, batch.command_to)]
    safe_error_message = scrub_string_value(error_message) if error_message is not None else None
    target_system = (
        kafka_conn.vendor.strip().lower()
        if kafka_conn is not None and kafka_conn.vendor.strip()
        else _DEFAULT_MDM_TARGET_SYSTEM
    )
    serialized = serialize_profile_outcome_message(
        topic=catalog_entry.kafka_topic,
        request_id=batch.request_id,
        tracking_id=command.tracking_id,
        device_id=command.device_id,
        profile_name=batch.profile_name,
        profile_obis_dotted=catalog_entry.profile_obis_dotted,
        response_from=batch.command_to,
        status=status,
        hes_datetime_utc=now_utc,
        iana_timezone=iana_timezone,
        captures=captures,
        error_code=error_code,
        error_message=safe_error_message,
    )
    delivery_res = await ctx.publish_kafka_idempotent(
        connection=kafka_conn,
        topic=catalog_entry.kafka_topic,
        key=command.device_id,
        event_type=f"{_EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
        idempotency_key=f"pr:{batch.id}:{command.tracking_id}:terminal",
        target_system=target_system,
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=command.id,
        contains_pii=False,
        record_count=serialized.capture_count,
        payload_bytes=serialized.payload_bytes,
        audit_payload_json=serialized.audit_payload_json,
        correlation_id=effective_correlation_id,
    )
    if delivery_res.is_err:
        return Result.fail(delivery_res.unwrap_err())
    ledger_id = delivery_res.unwrap().delivery_ledger_id

    status_ledger_id: str | None = None
    if policy.publish_status_topic:
        status_bytes, status_json = serialize_profile_status_message(
            request_id=batch.request_id,
            tracking_id=command.tracking_id,
            device_id=command.device_id,
            profile_name=batch.profile_name,
            profile_obis_dotted=catalog_entry.profile_obis_dotted,
            response_from=batch.command_to,
            status=status,
            attempts_used=attempts_used,
            records_published=serialized.capture_count,
            completed_at_utc=now_utc,
            iana_timezone=iana_timezone,
            error_code=error_code,
            error_message=safe_error_message,
        )
        status_res = await ctx.publish_kafka_idempotent(
            connection=kafka_conn,
            topic=PROFILE_COMMAND_STATUS_TOPIC,
            key=command.device_id,
            event_type=f"{_EVENT_TYPE_PREFIX}.command_status",
            idempotency_key=f"pr:{batch.id}:{command.tracking_id}:status",
            target_system=target_system,
            entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
            entity_id=command.id,
            contains_pii=False,
            record_count=1,
            payload_bytes=status_bytes,
            audit_payload_json=status_json,
            correlation_id=effective_correlation_id,
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        status_ledger_id = status_res.unwrap().delivery_ledger_id

    mark_res = await profile_repo.mark_command_terminal(
        command_id=command.id,
        status=status,
        attempts_used=attempts_used,
        records_published=serialized.capture_count,
        delivery_ledger_id=ledger_id,
        status_delivery_ledger_id=status_ledger_id,
        bronze_uri=bronze_uri,
        hes_vendor=hes_vendor,
        hes_connection_id=hes_connection_id,
        error_code=error_code,
        error_message=safe_error_message,
        now_utc=now_utc,
    )
    if mark_res.is_err:
        return Result.fail(mark_res.unwrap_err())
    return Result.ok(CommandExecutionOutcome(is_terminal=True, is_retry_scheduled=False))


__all__ = [
    "CommandExecutionOutcome",
    "map_domain_error_to_profile_code",
    "publish_terminal_profile_outcome",
]
