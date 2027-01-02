"""Profile Read Temporal activities powered by Root-1 engines & Root-2 connectors."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import structlog
from temporalio import activity

from command_dispatch import (
    CommandItemOutcome,
    OutboundAuditMetadata,
    execute_audited_outbound_call,
    group_items_by_vendor,
    is_deadline_expired,
    run_bounded_command_batch,
)
from connections import (
    ConnectionProtocol,
    ConnectionSpec,
    JsonBatchMessage,
    PlatformConnectionCategory,
)
from connectors.runtime.rest_query import (
    RestWireQueryClientPort,
    WireQueryRequest,
    WireQueryResponseKind,
)
from connectors.runtime.result_delivery import (
    TopicMessage,
    publish_topic_messages,
    resolve_kafka_target,
)
from correlation import WorkflowLink
from delivery_ledger import DeliveryStatus, DeliveryTransport
from energy.domain.catalog import (
    PROFILE_READ_INBOUND_EVENT_TYPE,
    PROFILE_READ_INBOUND_HANDLER_KEY,
    resolve_profile_read_response_workflow_name,
    resolve_profile_read_workflow_name,
)
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    DEFAULT_PROFILE_READ_POLICY_KEY,
    ENERGY_MODULE_NAME,
    PROFILE_COMMAND_STATUS_TOPIC,
    PROFILE_READ_CATALOG,
    CanonicalProfileCapture,
    EnergyConnectionCategory,
    EnergyEntity,
    HesProfilePayloadMapperPort,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.domain.rules import (
    is_profile_read_error_retryable,
    map_domain_error_to_profile_code,
)
from energy.mappers.mdms_profile_kafka.response_normalizer import (
    extract_profile_payload_fields,
    normalize_profile_response_to_mdms,
)
from energy.mappers.mdms_profile_kafka.serializer import (
    serialize_profile_outcome_message,
    serialize_profile_status_message,
)
from energy.mappers.zonos.profile_mapper import build_hes_profile_payload_mappers
from energy.use_cases.profile_read.workflow import (
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_PROCESS_PROFILE_READ_RESPONSE,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    UNBOUND_VENDOR_BUCKET,
    ExecuteProfileChunkInput,
    ExecuteProfileChunkResult,
    FinalizeProfileBatchInput,
    LoadDueProfileChunkInput,
    LoadDueProfileChunkResult,
    ProcessProfileReadResponseInput,
    ProcessProfileReadResponseOutcomeDto,
    ProfileReadBatchOutcomeDto,
    ProfileReadInboundOutcome,
    PublishExpiredOutcomesInput,
    VendorCommandGroupDto,
)
from ingress import (
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
    OutboundEmission,
    run_single_inbound_claim_check,
)
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import (
    DomainError,
    ErrorCategory,
    JsonDict,
    Result,
    RetryDecisionKind,
    clamp_attempt_timeout,
    evaluate_retry_decision,
)
from strace import TraceRecordLink
from temporal.errors import raise_temporal_for_domain_error
from temporal.registry import ActivityQueueTarget, activity_tier

logger = structlog.get_logger(__name__)

_BRONZE_STREAM_PREFIX = "hes_profile_read"
_EVENT_TYPE_PREFIX = "energy.profile_read"
_DEFAULT_DISPATCH_LEASE_SECONDS = 300
_DEFAULT_SENTINELS = frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL})
_DEFAULT_MDM_TARGET_SYSTEM = "oracle_mdms"
_MDM_KAFKA_CATEGORIES: tuple[str, ...] = (
    EnergyConnectionCategory.MDM.value,
    PlatformConnectionCategory.MESSAGING.value,
)


def extract_profile_correlation_key(message: InboundMessage) -> str | None:
    """Return ``{vendor}:{hesJobId}`` correlation key for Platform WorkflowLink binding."""
    parsed = extract_profile_payload_fields(
        message.payload, default_source_system=message.source_system
    )
    return f"{parsed.vendor}:{parsed.hes_job_id}" if parsed.hes_job_id and parsed.vendor else None


async def _load_sentinels(obis_repo: ObisCatalogRepositoryPort | None) -> frozenset[str]:
    if obis_repo is None:
        return _DEFAULT_SENTINELS
    active_defs = await obis_repo.list_all_active()
    found = {d.obis_code_canonical for d in active_defs if d.is_diagnostic_sentinel}
    return frozenset(found) if found else _DEFAULT_SENTINELS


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
        error_message=safe_err,
    )
    outbound_msgs: list[TopicMessage] = [
        TopicMessage(
            topic=catalog_entry.kafka_topic,
            key=command.device_id,
            event_type=f"{_EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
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
                event_type=f"{_EVENT_TYPE_PREFIX}.command_status",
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
    if ctx.trace_record_link_repo is not None and batch.trace_id and batch.trace_id.strip():
        link_res = await ctx.trace_record_link_repo.bulk_upsert(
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
            )
        )
        if link_res.is_err:
            logger.error(
                "profile_read_trace_record_links_upsert_failed",
                trace_id=batch.trace_id,
                command_id=command.id,
                error_code=link_res.unwrap_err().code,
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
        bronze_stream_name=f"{_BRONZE_STREAM_PREFIX}_{vendor}",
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
        if ctx.trace_record_link_repo is not None and batch.trace_id and batch.trace_id.strip():
            link_res = await ctx.trace_record_link_repo.bulk_upsert(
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
                )
            )
            if link_res.is_err:
                logger.error(
                    "profile_read_trace_record_links_upsert_failed",
                    trace_id=batch.trace_id,
                    command_id=command.id,
                    error_code=link_res.unwrap_err().code,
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


async def handle_expired_profile_links(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    meter_asset_repo: MeterAssetRepositoryPort,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY,
    limit: int = 250,
) -> int:
    """Expire awaiting profile commands matching overdue WorkflowLinks + overdue safety sweep."""
    commands_by_id: dict[str, ProfileReadCommand] = {}
    for link in expired_links:
        if ":" not in link.correlation_key:
            continue
        vendor, hes_job_id = link.correlation_key.split(":", 1)
        cmd = await profile_repo.get_command_by_hes_job_id(hes_vendor=vendor, hes_job_id=hes_job_id)
        if cmd is not None and not cmd.is_terminal:
            commands_by_id[cmd.id] = cmd
    for overdue in await profile_repo.list_overdue_awaiting_commands(now_utc=now_utc, limit=limit):
        if not overdue.is_terminal:
            commands_by_id.setdefault(overdue.id, overdue)
    if not commands_by_id:
        return 0
    policy = await resolve_profile_read_policy(ctx.policy_repo, policy_key=policy_key)
    kafka_conn, _ = await resolve_kafka_target(
        ctx,
        categories=_MDM_KAFKA_CATEGORIES,
        slug=policy.destination_kafka_connection_slug,
        target_label="MDMS profile Kafka",
        default_target_system=_DEFAULT_MDM_TARGET_SYSTEM,
    )
    serials = tuple({c.device_id for c in commands_by_id.values()})
    assets = await meter_asset_repo.get_current_by_serials(serials) if serials else {}
    batches: dict[str, ProfileReadBatch] = {}
    touched_batches: set[str] = set()
    published = 0
    for cmd in commands_by_id.values():
        batch = batches.get(cmd.batch_id)
        if batch is None:
            loaded = await profile_repo.get_batch_by_id(cmd.batch_id)
            if loaded is None:
                continue
            batches[cmd.batch_id] = loaded
            batch = loaded
        asset = assets.get(cmd.device_id)
        tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
        pub_res = await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=cmd,
            status=ProfileReadCommandStatus.EXPIRED,
            attempts_used=cmd.attempts_used,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            bronze_uri=cmd.bronze_uri,
            hes_vendor=cmd.hes_vendor,
            hes_connection_id=cmd.hes_connection_id,
            error_code=ProfileReadErrorCode.COMMAND_EXPIRED.value,
            error_message="Async HES response was not received before hard expiryTimestamp.",
        )
        if pub_res.is_err:
            raise_temporal_for_domain_error(pub_res.unwrap_err())
        published += 1
        touched_batches.add(batch.id)
    for batch_id in touched_batches:
        await profile_repo.finalize_batch(batch_id=batch_id, now_utc=now_utc)
    return published


def _make_emission(
    key: str,
    target: str,
    entity_id: str,
    count: int,
    payload_bytes: bytes,
    audit_json: JsonDict | None,
    *,
    response_payload_json: JsonDict | None = None,
    external_ack_id: str | None = None,
) -> OutboundEmission:
    return OutboundEmission(
        idempotency_key=key,
        target_system=target,
        transport=DeliveryTransport.KAFKA,
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=entity_id,
        record_count=count,
        payload_bytes=payload_bytes,
        audit_json=audit_json,
        response_payload_json=response_payload_json,
        external_ack_id=external_ack_id,
    )


def _retry_all(messages: Sequence[InboundMessage], hint: str) -> tuple[InboundOutcome, ...]:
    return tuple(
        InboundOutcome(disposition=InboundDisposition.RETRYABLE_ERROR, remediation_hint=hint)
        for _ in messages
    )


class ProfileReadActivities:
    """Temporal @activity.defn workers for Profile Read Send-to-HES and Receive-from-HES."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext,
        profile_repo: ProfileReadRepositoryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort | None = None,
        obis_catalog_repo: ObisCatalogRepositoryPort | None = None,
        profile_clients: Mapping[str, RestWireQueryClientPort] | None = None,
        payload_mappers: Mapping[str, HesProfilePayloadMapperPort] | None = None,
    ) -> None:
        self._ctx = ctx
        self._profile_repo = profile_repo
        self._asset_repo = meter_asset_repo
        self._binding_repo = meter_hes_binding_repo
        self._obis_repo = obis_catalog_repo
        self._profile_clients: Mapping[str, RestWireQueryClientPort] = dict(profile_clients or {})
        self._payload_mappers: Mapping[str, HesProfilePayloadMapperPort] = (
            dict(payload_mappers)
            if payload_mappers is not None
            else dict(build_hes_profile_payload_mappers())
        )

    def build_inbound_binding(self) -> InboundBindingConfig:
        """Return the Platform Ingress binding reused across Kafka, Webhook, API, SFTP."""
        return InboundBindingConfig(
            handler_key=PROFILE_READ_INBOUND_HANDLER_KEY,
            module_name=ENERGY_MODULE_NAME,
            event_type=PROFILE_READ_INBOUND_EVENT_TYPE,
            process_batch=self.process_inbound_batch,
            extract_correlation_key=extract_profile_correlation_key,
            require_correlation_match=True,
            orphan_quarantine_code="PROFILE_RESPONSE_ORPHAN_JOB_ID",
            orphan_remediation_hint=(
                "No pending profile read link matched this vendor:hesJobId. "
                "Verify the outbound dispatch succeeded or replay after resolving correlation."
            ),
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_LOAD_DUE_PROFILE_CHUNK)
    async def load_due_chunk(self, payload: LoadDueProfileChunkInput) -> LoadDueProfileChunkResult:
        now_utc = datetime.fromisoformat(payload.now_iso_utc).astimezone(UTC)
        chunk = await self._profile_repo.claim_due_chunk(
            batch_id=payload.batch_id,
            now_utc=now_utc,
            lease_seconds=_DEFAULT_DISPATCH_LEASE_SECONDS,
            limit=payload.limit,
        )
        serials = tuple({cmd.device_id for cmd in chunk.claimed_commands})
        bindings = (
            await self._binding_repo.get_by_serials(serials)
            if serials and self._binding_repo is not None
            else {}
        )
        groups = group_items_by_vendor(
            chunk.claimed_commands,
            id_fn=lambda cmd: cmd.id,
            vendor_fn=lambda cmd: (
                bindings[cmd.device_id].hes_vendor if cmd.device_id in bindings else None
            ),
            unbound_bucket=UNBOUND_VENDOR_BUCKET,
        )
        return LoadDueProfileChunkResult(
            expired_command_ids=chunk.expired_command_ids,
            vendor_groups=tuple(
                VendorCommandGroupDto(vendor=g.vendor, command_ids=g.item_ids) for g in groups
            ),
            next_wake_iso_utc=(
                chunk.next_wake_utc.astimezone(UTC).isoformat()
                if chunk.next_wake_utc is not None
                else None
            ),
            has_unfinished_commands=chunk.has_unfinished_commands,
        )

    @activity_tier((ActivityQueueTarget.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_EXECUTE_PROFILE_CHUNK)
    async def execute_profile_chunk(
        self, payload: ExecuteProfileChunkInput
    ) -> ExecuteProfileChunkResult:
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return ExecuteProfileChunkResult(0, 0, 0)
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if not cmd.is_terminal)
        if not commands:
            return ExecuteProfileChunkResult(0, 0, 0)
        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        bindings = (
            await self._binding_repo.get_by_serials(serials)
            if self._binding_repo is not None
            else {}
        )
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.policy_key
        )
        kafka_conn, _ = await resolve_kafka_target(
            self._ctx,
            categories=_MDM_KAFKA_CATEGORIES,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
            default_target_system=_DEFAULT_MDM_TARGET_SYSTEM,
        )
        sentinels = await _load_sentinels(self._obis_repo)

        batch_res = await run_bounded_command_batch(
            commands,
            lambda cmd: execute_single_profile_command(
                ctx=self._ctx,
                profile_repo=self._profile_repo,
                profile_clients=self._profile_clients,
                payload_mappers=self._payload_mappers,
                batch=batch,
                command=cmd,
                binding=bindings.get(cmd.device_id),
                asset=assets.get(cmd.device_id),
                policy=policy,
                kafka_conn=kafka_conn,
                sentinel_canonical_codes=sentinels,
            ),
        )
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        summary = batch_res.unwrap()
        return ExecuteProfileChunkResult(
            processed_count=summary.processed_count,
            terminal_count=summary.terminal_count,
            retry_scheduled_count=summary.retry_scheduled_count,
            awaiting_response_count=summary.awaiting_response_count,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES)
    async def publish_expired_outcomes(self, payload: PublishExpiredOutcomesInput) -> int:
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return 0
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if cmd.delivery_ledger_id is None)
        if not commands:
            return 0
        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.policy_key
        )
        kafka_conn, _ = await resolve_kafka_target(
            self._ctx,
            categories=_MDM_KAFKA_CATEGORIES,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
            default_target_system=_DEFAULT_MDM_TARGET_SYSTEM,
        )

        async def _publish_one(cmd: ProfileReadCommand) -> Result[CommandItemOutcome, DomainError]:
            asset = assets.get(cmd.device_id)
            tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
            return await publish_terminal_profile_outcome(
                ctx=self._ctx,
                profile_repo=self._profile_repo,
                batch=batch,
                command=cmd,
                status=ProfileReadCommandStatus.EXPIRED,
                attempts_used=cmd.attempts_used,
                iana_timezone=tz,
                policy=policy,
                kafka_conn=kafka_conn,
                hes_vendor=cmd.hes_vendor,
                hes_connection_id=cmd.hes_connection_id,
                bronze_uri=cmd.bronze_uri,
                error_code=cmd.error_code or ProfileReadErrorCode.COMMAND_EXPIRED.value,
                error_message=cmd.error_message or "Command expired before completion.",
            )

        batch_res = await run_bounded_command_batch(commands, _publish_one)
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        return batch_res.unwrap().processed_count

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_PROFILE_BATCH)
    async def finalize_batch(
        self, payload: FinalizeProfileBatchInput
    ) -> ProfileReadBatchOutcomeDto:
        res = await self._profile_repo.finalize_batch(
            batch_id=payload.batch_id, now_utc=self._ctx.clock()
        )
        if res.is_err:
            raise_temporal_for_domain_error(res.unwrap_err())
        batch = res.unwrap()
        return ProfileReadBatchOutcomeDto(
            batch_id=batch.id,
            status=batch.status.value,
            total_devices=batch.total_devices,
            succeeded_count=batch.succeeded_count,
            partial_count=batch.partial_count,
            no_data_count=batch.no_data_count,
            failed_count=batch.failed_count,
            expired_count=batch.expired_count,
        )

    async def process_inbound_batch(
        self, messages: Sequence[InboundMessage]
    ) -> tuple[InboundOutcome, ...]:
        """Normalize inbound HES profile responses in bulk and publish to MDM Kafka."""
        if not messages:
            return ()
        now_utc = self._ctx.clock()
        parsed_list = [
            extract_profile_payload_fields(m.payload, default_source_system=m.source_system)
            for m in messages
        ]
        job_keys = [(p.vendor, p.hes_job_id) for p in parsed_list if p.vendor and p.hes_job_id]
        commands_by_key, batches_by_id = (
            await self._profile_repo.get_commands_and_batches_by_hes_job_ids(job_keys)
            if job_keys
            else ({}, {})
        )
        serials = tuple({cmd.device_id for cmd in commands_by_key.values()})
        assets_by_serial = await self._asset_repo.get_current_by_serials(serials) if serials else {}
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=DEFAULT_PROFILE_READ_POLICY_KEY
        )
        kafka_conn, target_system = await resolve_kafka_target(
            self._ctx,
            categories=_MDM_KAFKA_CATEGORIES,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
            default_target_system=_DEFAULT_MDM_TARGET_SYSTEM,
        )
        sentinels = await _load_sentinels(self._obis_repo)

        outcomes: list[InboundOutcome] = []
        outbound_kafka: list[JsonBatchMessage] = []
        terminal_updates: list[ProfileReadCommandTerminalUpdate] = []
        touched_batches: list[str] = []

        for msg, parsed in zip(messages, parsed_list, strict=True):
            if parsed.hes_job_id is None:
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.QUARANTINED,
                        quarantine_code="MISSING_HES_JOB_ID",
                        remediation_hint="Inbound HES profile payload is missing hesJobId/jobId.",
                    )
                )
                continue
            cmd = commands_by_key.get((parsed.vendor, parsed.hes_job_id))
            batch = batches_by_id.get(cmd.batch_id) if cmd is not None else None
            if cmd is None or batch is None:
                qcode = (
                    ProfileReadInboundOutcome.COMMAND_NOT_FOUND.value
                    if cmd is None
                    else ProfileReadInboundOutcome.BATCH_NOT_FOUND.value
                )
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.QUARANTINED,
                        quarantine_code=qcode,
                        remediation_hint=(
                            f"No matching ProfileReadCommand/Batch for ({parsed.vendor}, {parsed.hes_job_id})."
                        ),
                    )
                )
                continue

            asset = assets_by_serial.get(cmd.device_id)
            tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
            norm = normalize_profile_response_to_mdms(
                parsed=parsed,
                batch=batch,
                command=cmd,
                iana_timezone=tz,
                policy=policy,
                sentinel_canonical_codes=sentinels,
                payload_mappers=self._payload_mappers,
                now_utc=now_utc,
            )
            wf_type = resolve_profile_read_response_workflow_name(
                batch.profile_name, batch.command_to
            )
            term_key = (
                f"pr:{batch.id}:{cmd.tracking_id}:replay:{msg.replay_id}"
                if msg.replay_id
                else f"pr:{batch.id}:{cmd.tracking_id}:terminal"
            )
            outbound_kafka.append(
                JsonBatchMessage(
                    topic=norm.outcome_topic,
                    key=cmd.device_id,
                    event_type=f"{_EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
                    payload_bytes=norm.outcome_bytes,
                    correlation_id=msg.trace_id,
                )
            )
            emissions = [
                _make_emission(
                    term_key,
                    target_system,
                    cmd.id,
                    len(norm.captures),
                    norm.outcome_bytes,
                    norm.outcome_audit_json,
                )
            ]
            if norm.status_topic and norm.status_bytes is not None:
                outbound_kafka.append(
                    JsonBatchMessage(
                        topic=norm.status_topic,
                        key=cmd.device_id,
                        event_type=f"{_EVENT_TYPE_PREFIX}.command_status",
                        payload_bytes=norm.status_bytes,
                        correlation_id=msg.trace_id,
                    )
                )
                emissions.append(
                    _make_emission(
                        f"pr:{batch.id}:{cmd.tracking_id}:status",
                        target_system,
                        cmd.id,
                        1,
                        norm.status_bytes,
                        norm.status_audit_json,
                    )
                )
            terminal_updates.append(
                ProfileReadCommandTerminalUpdate(
                    command_id=cmd.id,
                    status=norm.command_status,
                    attempts_used=cmd.attempts_used,
                    records_published=len(norm.captures),
                    delivery_ledger_id=None,
                    status_delivery_ledger_id=None,
                    bronze_uri=cmd.bronze_uri,
                    hes_vendor=parsed.vendor or cmd.hes_vendor,
                    hes_connection_id=cmd.hes_connection_id,
                    error_code=norm.error_code,
                    error_message=norm.error_message,
                )
            )
            touched_batches.append(batch.id)
            record_links: list[TraceRecordLink] = []
            if batch.trace_id and batch.trace_id.strip():
                record_links.append(
                    TraceRecordLink.create(
                        trace_id=batch.trace_id.strip(),
                        entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
                        record_id=cmd.id,
                        display_key=cmd.tracking_id,
                        secondary_key=cmd.device_id,
                        summary=f"{batch.profile_name.value} ({parsed.vendor or cmd.hes_vendor or ''})".strip(),
                        status=norm.command_status.value,
                        delivery_status="DELIVERED",
                        created_at_utc=now_utc,
                    )
                )
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.PROCESSED,
                    workflow_type_for_index=wf_type,
                    emissions=tuple(emissions),
                    record_links=tuple(record_links),
                    terminal_link_status=norm.link_status,
                    correlation_id_for_audit=batch.request_id,
                )
            )

        if outbound_kafka:
            pub_res = await self._ctx.message_publisher.publish_json_batch(
                connection=kafka_conn, messages=outbound_kafka
            )
            if pub_res.is_err:
                return _retry_all(messages, pub_res.unwrap_err().message)
            broker_msg_ids = pub_res.unwrap()
            kafka_cursor = 0
            enriched_outcomes: list[InboundOutcome] = []
            for out in outcomes:
                if not out.emissions:
                    enriched_outcomes.append(out)
                    continue
                updated_emissions: list[OutboundEmission] = []
                for em in out.emissions:
                    if kafka_cursor < len(outbound_kafka) and kafka_cursor < len(broker_msg_ids):
                        kmsg = outbound_kafka[kafka_cursor]
                        ack_id = broker_msg_ids[kafka_cursor]
                        kafka_cursor += 1
                        updated_emissions.append(
                            OutboundEmission(
                                idempotency_key=em.idempotency_key,
                                target_system=em.target_system,
                                transport=em.transport,
                                entity_type=em.entity_type,
                                entity_id=em.entity_id,
                                record_count=em.record_count,
                                payload_bytes=em.payload_bytes,
                                audit_json=em.audit_json,
                                response_payload_json={
                                    "transport": "KAFKA",
                                    "topic": kmsg.topic,
                                    "partition_key": kmsg.key,
                                    "event_type": kmsg.event_type,
                                    "message_id": ack_id,
                                    "status": "BROKER_ACKNOWLEDGED",
                                },
                                external_ack_id=ack_id,
                                contains_pii=em.contains_pii,
                            )
                        )
                    else:
                        updated_emissions.append(em)
                enriched_outcomes.append(
                    InboundOutcome(
                        disposition=out.disposition,
                        workflow_type_for_index=out.workflow_type_for_index,
                        emissions=tuple(updated_emissions),
                        record_links=out.record_links,
                        quarantine_code=out.quarantine_code,
                        remediation_hint=out.remediation_hint,
                        terminal_link_status=out.terminal_link_status,
                        correlation_id_for_audit=out.correlation_id_for_audit,
                    )
                )
            outcomes = enriched_outcomes
        if terminal_updates:
            upd_res = await self._profile_repo.mark_commands_terminal_batch(
                updates=terminal_updates, now_utc=now_utc
            )
            if upd_res.is_err:
                return _retry_all(messages, upd_res.unwrap_err().message)
            fin_res = await self._profile_repo.finalize_batches_bulk(
                batch_ids=touched_batches, now_utc=now_utc
            )
            if fin_res.is_err:
                return _retry_all(messages, fin_res.unwrap_err().message)
        return tuple(outcomes)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_PROFILE_READ_RESPONSE)
    async def process_inbound_response(
        self, payload: ProcessProfileReadResponseInput
    ) -> ProcessProfileReadResponseOutcomeDto:
        """Run one inbound claim-check envelope via Root-1 Platform Ingress."""
        req = payload.request
        claim_res = await run_single_inbound_claim_check(
            claim=InboundClaimCheckInput(
                handler_key=PROFILE_READ_INBOUND_HANDLER_KEY,
                raw_event_id=req.raw_event_id,
                trace_id=req.trace_id,
                endpoint_slug=req.endpoint_slug,
                event_name=req.event_name,
                correlation_id=req.correlation_id,
                bronze_uri=req.bronze_uri,
                connection_id=req.connection_id,
                transport=InboundTransport.WEBHOOK.value,
            ),
            binding=self.build_inbound_binding(),
            raw_event_repo=self._ctx.raw_event_repo,
            object_storage=self._ctx.object_storage,
            connection_repo=self._ctx.connection_repo,
            delivery_ledger_repo=self._ctx.delivery_ledger_repo,
            workflow_link_repo=self._ctx.workflow_link_repo,
            workflow_index_repo=self._ctx.workflow_index_repo,
            stream_audit_tap=self._ctx.stream_audit_tap,
            trace_record_link_repo=self._ctx.trace_record_link_repo,
            clock=self._ctx.clock,
            child_workflow_id_override=payload.child_workflow_id,
            child_workflow_type_override=payload.child_workflow_type,
        )
        if claim_res.is_err:
            err = claim_res.unwrap_err()
            if err.category is ErrorCategory.VALIDATION:
                return ProcessProfileReadResponseOutcomeDto(
                    outcome=ProfileReadInboundOutcome.INVALID_PAYLOAD.value
                )
            raise_temporal_for_domain_error(err)
        single = claim_res.unwrap()
        outcome = single.outcome
        if outcome.disposition is InboundDisposition.DUPLICATE:
            return ProcessProfileReadResponseOutcomeDto(
                outcome=ProfileReadInboundOutcome.DUPLICATE_IGNORED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        if outcome.disposition is InboundDisposition.LATE:
            return ProcessProfileReadResponseOutcomeDto(
                outcome=ProfileReadInboundOutcome.LATE_SUPPRESSED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        if outcome.disposition is InboundDisposition.QUARANTINED:
            qcode = outcome.quarantine_code
            mapped = (
                ProfileReadInboundOutcome.NOT_FOUND.value
                if qcode == "PROFILE_RESPONSE_ORPHAN_JOB_ID"
                else (qcode or ProfileReadInboundOutcome.NOT_FOUND.value)
            )
            return ProcessProfileReadResponseOutcomeDto(
                outcome=mapped,
                parent_workflow_id=single.parent_workflow_id,
            )
        return ProcessProfileReadResponseOutcomeDto(
            outcome=ProfileReadInboundOutcome.SUCCESS.value,
            parent_workflow_id=single.parent_workflow_id,
            records_published=sum(e.record_count for e in outcome.emissions[:1]),
        )


__all__ = [
    "ProfileReadActivities",
    "execute_single_profile_command",
    "extract_profile_correlation_key",
    "handle_expired_profile_links",
    "publish_terminal_profile_outcome",
]
