"""Step 1 (MDM -> HES) Profile Read execution, retry evaluation, & MDMS outcome publishing."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC

from command_dispatch import (
    CommandItemOutcome,
    OutboundAuditMetadata,
    execute_audited_outbound_call,
    is_deadline_expired,
)
from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory
from connectors.runtime.rest_query import (
    RestWireQueryClientPort,
    WireQueryRequest,
    WireQueryResponseKind,
)
from connectors.runtime.result_delivery import TopicMessage, publish_topic_messages
from delivery_ledger import DeliveryStatus
from energy.domain.catalog import (
    resolve_profile_read_response_workflow_name,
    resolve_profile_read_workflow_name,
)
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    ENERGY_MODULE_NAME,
    PROFILE_COMMAND_STATUS_TOPIC,
    PROFILE_READ_CATALOG,
    CanonicalProfileCapture,
    EnergyConnectionCategory,
    EnergyEntity,
    HesProfilePayloadMapperPort,
    MeterAsset,
    MeterHesBinding,
    ObisCatalogRepositoryPort,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.rules import (
    is_profile_read_error_retryable,
    map_domain_error_to_profile_code,
)
from energy.mappers.mdms_profile_kafka.serializer import (
    serialize_profile_outcome_message,
    serialize_profile_status_message,
)
from energy.mappers.zonos.profile_mapper import build_hes_profile_payload_mappers
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import (
    DomainError,
    JsonDict,
    Result,
    RetryDecisionKind,
    clamp_attempt_timeout,
    evaluate_retry_decision,
)
from strace import TraceRecordLink, upsert_trace_record_links_best_effort

BRONZE_STREAM_PREFIX = "hes_profile_read"
EVENT_TYPE_PREFIX = "energy.profile_read"
DEFAULT_SENTINELS = frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL})
DEFAULT_MDM_TARGET_SYSTEM = "oracle_mdms"
MDM_KAFKA_CATEGORIES: tuple[str, ...] = (
    EnergyConnectionCategory.MDM.value,
    PlatformConnectionCategory.MESSAGING.value,
)


async def load_diagnostic_sentinels(obis_repo: ObisCatalogRepositoryPort | None) -> frozenset[str]:
    """Load canonical diagnostic sentinel OBIS codes from catalog (fallback to default)."""
    if obis_repo is None:
        return DEFAULT_SENTINELS
    active_defs = await obis_repo.list_all_active()
    found = {d.obis_code_canonical for d in active_defs if d.is_diagnostic_sentinel}
    return frozenset(found) if found else DEFAULT_SENTINELS


def _fallback_hes_request(
    *, endpoint_url: str, hes_device_id: str, profile_obis_canonical: str, batch: ProfileReadBatch
) -> JsonDict:
    body: JsonDict = {"deviceId": hes_device_id, "profileObis": profile_obis_canonical}
    if batch.start_date_utc is not None:
        body["fromUtc"] = batch.start_date_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if batch.end_date_utc is not None:
        body["toUtc"] = batch.end_date_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return {"method": "POST", "endpointUrl": endpoint_url, "body": body}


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
) -> Result[CommandItemOutcome, DomainError]:
    """Serialize terminal MDMS payload, deliver via Root-2 MDM connector, and mark terminal."""
    now_utc = ctx.clock()
    effective_corr = delivery_correlation_id or batch.temporal_workflow_id
    catalog_entry = PROFILE_READ_CATALOG[(batch.profile_name, batch.command_to)]
    safe_err = scrub_string_value(error_message) if error_message is not None else None
    target_system = (
        kafka_conn.vendor.strip().lower()
        if kafka_conn is not None and kafka_conn.vendor.strip()
        else DEFAULT_MDM_TARGET_SYSTEM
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
        error_message=safe_err,
    )
    outbound_msgs: list[TopicMessage] = [
        TopicMessage(
            topic=catalog_entry.kafka_topic,
            key=command.device_id,
            event_type=f"{EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
            idempotency_key=f"pr:{batch.id}:{command.tracking_id}:terminal",
            entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
            entity_id=command.id,
            record_count=serialized.capture_count,
            payload_bytes=serialized.payload_bytes,
            audit_payload_json=serialized.audit_payload_json,
            correlation_id=effective_corr,
        )
    ]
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
            error_message=safe_err,
        )
        outbound_msgs.append(
            TopicMessage(
                topic=PROFILE_COMMAND_STATUS_TOPIC,
                key=command.device_id,
                event_type=f"{EVENT_TYPE_PREFIX}.command_status",
                idempotency_key=f"pr:{batch.id}:{command.tracking_id}:status",
                entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
                entity_id=command.id,
                record_count=1,
                payload_bytes=status_bytes,
                audit_payload_json=status_json,
                correlation_id=effective_corr,
            )
        )

    pub_res = await publish_topic_messages(
        ctx,
        connection=kafka_conn,
        target_system=target_system,
        messages=outbound_msgs,
    )
    if pub_res.is_err:
        return Result.fail(pub_res.unwrap_err())
    receipts = pub_res.unwrap()
    mark_res = await profile_repo.mark_command_terminal(
        command_id=command.id,
        status=status,
        attempts_used=attempts_used,
        records_published=serialized.capture_count,
        delivery_ledger_id=receipts[0].delivery_ledger_id,
        status_delivery_ledger_id=receipts[1].delivery_ledger_id if len(receipts) > 1 else None,
        bronze_uri=bronze_uri,
        hes_vendor=hes_vendor,
        hes_connection_id=hes_connection_id,
        error_code=error_code,
        error_message=safe_err,
        now_utc=now_utc,
    )
    if mark_res.is_err:
        return Result.fail(mark_res.unwrap_err())
    if batch.trace_id and batch.trace_id.strip():
        await upsert_trace_record_links_best_effort(
            ctx.trace_record_link_repo,
            (
                TraceRecordLink.create(
                    trace_id=batch.trace_id,
                    entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
                    record_id=command.id,
                    display_key=command.tracking_id,
                    secondary_key=command.device_id,
                    summary=f"{batch.profile_name.value} ({batch.command_to.value})",
                    status=status.value,
                    delivery_status=DeliveryStatus.DELIVERED.value,
                    created_at_utc=now_utc,
                ),
            ),
            log_event="profile_read_trace_record_links_upsert_failed",
            context={"trace_id": batch.trace_id, "command_id": command.id},
        )
    return Result.ok(CommandItemOutcome(is_terminal=True, is_retry_scheduled=False))


async def _handle_attempt_failure(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    err: DomainError,
    iana_timezone: str,
    policy: ProfileReadPolicyConfig,
    kafka_conn: ConnectionSpec | None,
    hes_vendor: str,
    hes_connection_id: str | None,
    bronze_uri: str | None = None,
) -> Result[CommandItemOutcome, DomainError]:
    now_utc = ctx.clock()
    mapped_code = map_domain_error_to_profile_code(err)
    decision = evaluate_retry_decision(
        attempts_used=command.attempts_used,
        retry_count_limit=batch.retry_count_limit,
        retry_interval_seconds=batch.retry_interval_seconds,
        now_utc=now_utc,
        expiry_at_utc=batch.expiry_at_utc,
        is_retryable=is_profile_read_error_retryable(mapped_code, destination=batch.command_to),
    )
    scrubbed_msg = scrub_string_value(err.message)
    if (
        decision.kind is RetryDecisionKind.RETRY_SCHEDULED
        and decision.next_attempt_at_utc is not None
    ):
        retry_res = await profile_repo.mark_command_retry(
            command_id=command.id,
            attempts_used=decision.attempts_used,
            next_attempt_at_utc=decision.next_attempt_at_utc,
            error_code=mapped_code.value,
            error_message=scrubbed_msg,
            hes_vendor=hes_vendor,
            hes_connection_id=hes_connection_id,
            bronze_uri=bronze_uri,
            now_utc=now_utc,
        )
        if retry_res.is_err:
            return Result.fail(retry_res.unwrap_err())
        return Result.ok(CommandItemOutcome(is_terminal=False, is_retry_scheduled=True))
    terminal_status = (
        ProfileReadCommandStatus.EXPIRED
        if decision.kind is RetryDecisionKind.EXPIRED
        else ProfileReadCommandStatus.FAILED
    )
    return await publish_terminal_profile_outcome(
        ctx=ctx,
        profile_repo=profile_repo,
        batch=batch,
        command=command,
        status=terminal_status,
        attempts_used=decision.attempts_used,
        iana_timezone=iana_timezone,
        policy=policy,
        kafka_conn=kafka_conn,
        bronze_uri=bronze_uri,
        hes_vendor=hes_vendor,
        hes_connection_id=hes_connection_id,
        error_code=mapped_code.value,
        error_message=scrubbed_msg,
    )


async def execute_single_profile_command(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    profile_clients: Mapping[str, RestWireQueryClientPort],
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    binding: MeterHesBinding | None,
    asset: MeterAsset | None,
    policy: ProfileReadPolicyConfig,
    kafka_conn: ConnectionSpec | None,
    sentinel_canonical_codes: frozenset[str],
    payload_mappers: Mapping[str, HesProfilePayloadMapperPort] | None = None,
) -> Result[CommandItemOutcome, DomainError]:
    """Dispatch one profile command via Root-2 wire client -> pure mapper -> MDM publish."""
    tz = asset.iana_timezone if asset is not None and asset.iana_timezone else policy.iana_timezone
    now_utc = ctx.clock()
    catalog_entry = PROFILE_READ_CATALOG[(batch.profile_name, batch.command_to)]

    if binding is None:
        return await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            status=ProfileReadCommandStatus.FAILED,
            attempts_used=command.attempts_used + 1,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            error_code=ProfileReadErrorCode.DEVICE_NOT_FOUND.value,
            error_message=f"Device '{command.device_id}' has no active HES binding in master data.",
        )

    vendor = binding.hes_vendor.strip().lower()
    resolved_mappers = (
        payload_mappers if payload_mappers is not None else build_hes_profile_payload_mappers()
    )
    wire_client = profile_clients.get(vendor)
    payload_mapper = resolved_mappers.get(vendor)
    if wire_client is None or payload_mapper is None:
        return await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            status=ProfileReadCommandStatus.FAILED,
            attempts_used=command.attempts_used + 1,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            error_code=ProfileReadErrorCode.PROFILE_NOT_SUPPORTED.value,
            error_message=f"No profile wire client/mapper registered for HES vendor '{vendor}'.",
        )

    default_timeout = (
        policy.meter_attempt_timeout_seconds
        if batch.command_to is ProfileCommandDestination.METER
        else policy.hesdb_attempt_timeout_seconds
    )
    timeout_seconds = clamp_attempt_timeout(
        default_timeout, now_utc=now_utc, expiry_at_utc=batch.expiry_at_utc
    )
    if timeout_seconds is None:
        return await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            status=ProfileReadCommandStatus.EXPIRED,
            attempts_used=command.attempts_used,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            error_code=command.error_code or ProfileReadErrorCode.COMMAND_EXPIRED.value,
            error_message="Command reached expiryTimestamp before execution.",
        )

    attempt_num = command.attempts_used + 1
    outbound_res = await execute_audited_outbound_call(
        ctx=ctx,
        categories=EnergyConnectionCategory.HES.value,
        protocol=ConnectionProtocol.REST,
        vendor=vendor,
        target_label=f"HES ({vendor})",
        idempotency_key=f"pr:{batch.id}:{command.tracking_id}:hes-dispatch:a{attempt_num}",
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=command.id,
        trace_id=batch.trace_id,
        correlation_id=batch.request_id,
        bronze_stream_name=f"{BRONZE_STREAM_PREFIX}_{vendor}",
        bronze_batch_id=f"{batch.id}_{command.id}_a{attempt_num}",
        fallback_request_fn=lambda conn: _fallback_hes_request(
            endpoint_url=conn.endpoint_url,
            hes_device_id=binding.hes_device_id,
            profile_obis_canonical=catalog_entry.profile_obis_canonical,
            batch=batch,
        ),
        call_fn=lambda conn, auth_headers: wire_client.execute_query(
            base_url=conn.endpoint_url,
            request=WireQueryRequest(
                target_id=binding.hes_device_id,
                resource_code=catalog_entry.profile_obis_canonical,
                destination=batch.command_to.value,
                start_utc=batch.start_date_utc,
                end_utc=batch.end_date_utc,
                timeout_seconds=timeout_seconds,
                auth_headers=auth_headers,
            ),
        ),
        extract_audit_fn=lambda out: OutboundAuditMetadata(
            raw_bytes=out.raw_bytes,
            http_status_code=out.http_status_code,
            external_ack_id=out.async_job_id,
            request_payload_json=out.request_payload_json,
            response_payload_json=out.response_payload_json,
        ),
    )
    if outbound_res.is_err:
        fail = outbound_res.unwrap_err()
        return await _handle_attempt_failure(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            err=fail.error,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            hes_connection_id=fail.connection_id,
        )

    audited = outbound_res.unwrap()
    wire_out = audited.result
    hes_conn = audited.connection
    bronze_uri = audited.bronze_uri
    after_utc = audited.completed_at_utc

    if is_deadline_expired(after_utc, batch.expiry_at_utc):
        return await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            status=ProfileReadCommandStatus.EXPIRED,
            attempts_used=attempt_num,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            bronze_uri=bronze_uri,
            hes_vendor=vendor,
            hes_connection_id=hes_conn.id,
            error_code=ProfileReadErrorCode.COMMAND_EXPIRED.value,
            error_message="Hard expiryTimestamp elapsed before publication; stale payload suppressed.",
        )

    if (
        wire_out.response_kind is WireQueryResponseKind.ASYNC_ACCEPTED
        and wire_out.async_job_id is not None
    ):
        reg_res = await ctx.register_outbound_correlation(
            module_name=ENERGY_MODULE_NAME,
            root_workflow_id=batch.temporal_workflow_id,
            parent_workflow_id=batch.temporal_workflow_id,
            parent_workflow_type=resolve_profile_read_workflow_name(
                batch.profile_name, batch.command_to
            ),
            child_workflow_type=resolve_profile_read_response_workflow_name(
                batch.profile_name, batch.command_to
            ),
            correlation_key=f"{vendor}:{wire_out.async_job_id}",
            secondary_key=command.tracking_id,
            item_label=command.device_id,
            waiting_on_label=hes_conn.name,
            root_trace_id=batch.trace_id,
            connection_id=hes_conn.id,
            vendor=vendor,
            expires_at_utc=batch.expiry_at_utc,
            now_utc=after_utc,
        )
        if reg_res.is_err:
            return Result.fail(reg_res.unwrap_err())
        mark_res = await profile_repo.mark_command_awaiting_hes_data(
            command_id=command.id,
            attempts_used=attempt_num,
            hes_vendor=vendor,
            hes_connection_id=hes_conn.id,
            hes_job_id=wire_out.async_job_id,
            bronze_uri=bronze_uri,
            now_utc=after_utc,
        )
        if mark_res.is_err:
            return Result.fail(mark_res.unwrap_err())
        if batch.trace_id and batch.trace_id.strip():
            await upsert_trace_record_links_best_effort(
                ctx.trace_record_link_repo,
                (
                    TraceRecordLink.create(
                        trace_id=batch.trace_id,
                        entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
                        record_id=command.id,
                        display_key=command.tracking_id,
                        secondary_key=command.device_id,
                        summary=f"{batch.profile_name.value} ({vendor})",
                        status=ProfileReadCommandStatus.AWAITING_HES_DATA.value,
                        delivery_status=DeliveryStatus.IN_FLIGHT.value,
                        created_at_utc=after_utc,
                    ),
                ),
                log_event="profile_read_trace_record_links_upsert_failed",
                context={"trace_id": batch.trace_id, "command_id": command.id},
            )
        return Result.ok(
            CommandItemOutcome(
                is_terminal=False, is_retry_scheduled=False, is_awaiting_response=True
            )
        )

    mapped_res = payload_mapper.map_envelopes(
        wire_out.records,
        start_utc=batch.start_date_utc,
        end_utc=batch.end_date_utc,
        sentinel_canonical_codes=sentinel_canonical_codes,
        include_vendor_diagnostic_registers=policy.include_vendor_diagnostic_registers,
    )
    if mapped_res.is_err:
        return await _handle_attempt_failure(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            err=mapped_res.unwrap_err(),
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            hes_connection_id=hes_conn.id,
            bronze_uri=bronze_uri,
        )

    captures = mapped_res.unwrap()
    if not captures:
        terminal_status, err_code, err_msg = ProfileReadCommandStatus.NO_DATA, None, None
    elif wire_out.is_partial:
        terminal_status = ProfileReadCommandStatus.PARTIAL_SUCCESS
        err_code = ProfileReadErrorCode.PARTIAL_DATA_AVAILABLE.value
        err_msg = "Only part of the requested profile data was returned by HES."
    else:
        terminal_status, err_code, err_msg = ProfileReadCommandStatus.SUCCESS, None, None

    return await publish_terminal_profile_outcome(
        ctx=ctx,
        profile_repo=profile_repo,
        batch=batch,
        command=command,
        status=terminal_status,
        attempts_used=attempt_num,
        iana_timezone=tz,
        policy=policy,
        kafka_conn=kafka_conn,
        captures=captures,
        bronze_uri=bronze_uri,
        hes_vendor=vendor,
        hes_connection_id=hes_conn.id,
        error_code=err_code,
        error_message=err_msg,
    )


__all__ = [
    "BRONZE_STREAM_PREFIX",
    "DEFAULT_MDM_TARGET_SYSTEM",
    "DEFAULT_SENTINELS",
    "EVENT_TYPE_PREFIX",
    "MDM_KAFKA_CATEGORIES",
    "execute_single_profile_command",
    "load_diagnostic_sentinels",
    "publish_terminal_profile_outcome",
]
