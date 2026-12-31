"""Single-device HES profile read execution, Bronze archiving, and retry scheduling."""

from __future__ import annotations

from collections.abc import Mapping

import structlog

from connections import ConnectionProtocol, ConnectionSpec
from energy.domain.models import (
    PROFILE_READ_CATALOG,
    EnergyConnectionCategory,
    MeterAsset,
    MeterHesBinding,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.rules import is_profile_read_error_retryable
from energy.use_cases.profile_read._async_links import record_awaiting_profile_command
from energy.use_cases.profile_read._hes_dispatch_audit import (
    build_fallback_hes_request_payload,
    record_hes_dispatch_delivered,
    record_hes_dispatch_failed,
)
from energy.use_cases.profile_read._publisher import (
    CommandExecutionOutcome,
    map_domain_error_to_profile_code,
    publish_terminal_profile_outcome,
)
from energy.use_cases.profile_read.ports import HesProfileReaderPort, HesProfileReadOutcomeKind
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import (
    DomainError,
    Result,
    RetryDecisionKind,
    clamp_attempt_timeout,
    evaluate_retry_decision,
)

logger = structlog.get_logger(__name__)

_BRONZE_STREAM_PREFIX = "profile_read"


async def execute_single_profile_command(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    readers: Mapping[str, HesProfileReaderPort],
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    binding: MeterHesBinding | None,
    asset: MeterAsset | None,
    policy: ProfileReadPolicyConfig,
    kafka_conn: ConnectionSpec | None,
    sentinel_canonical_codes: frozenset[str],
) -> Result[CommandExecutionOutcome, DomainError]:
    """Execute one device profile read attempt (zero DB transaction held during external I/O)."""
    tz = asset.iana_timezone if asset is not None and asset.iana_timezone else policy.iana_timezone
    now_utc = ctx.clock()
    catalog_entry = PROFILE_READ_CATALOG[(batch.profile_name, batch.command_to)]

    # 1. Fail fast if device is absent from master data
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
    reader = readers.get(vendor)
    if reader is None:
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
            error_message=f"No profile reader registered for HES vendor '{vendor}'.",
        )

    # 2. Clamp per-attempt timeout against hard batch deadline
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

    # 3. Resolve HES REST connection & outbound HTTP auth via Layer-1 RuntimeContext
    conn_res = await ctx.resolve_connection(
        categories=EnergyConnectionCategory.HES.value,
        protocol=ConnectionProtocol.REST,
        vendor=vendor,
        target_label=f"HES ({vendor})",
    )
    if conn_res.is_err:
        return await _handle_attempt_failure(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            err=conn_res.unwrap_err(),
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            hes_connection_id=None,
        )
    hes_conn = conn_res.unwrap()
    auth_res = await ctx.resolve_http_auth(hes_conn)
    if auth_res.is_err:
        return await _handle_attempt_failure(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            err=auth_res.unwrap_err(),
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            hes_connection_id=hes_conn.id,
        )

    # 4. Call vendor OCP HesProfileReaderPort (outside any DB transaction)
    fallback_req = build_fallback_hes_request_payload(
        endpoint_url=hes_conn.endpoint_url,
        hes_device_id=binding.hes_device_id,
        profile_obis_canonical=catalog_entry.profile_obis_canonical,
        batch=batch,
    )
    read_res = await reader.read_profile(
        base_url=hes_conn.endpoint_url,
        destination=batch.command_to,
        hes_device_id=binding.hes_device_id,
        profile_obis_canonical=catalog_entry.profile_obis_canonical,
        start_utc=batch.start_date_utc,
        end_utc=batch.end_date_utc,
        timeout_seconds=timeout_seconds,
        auth_headers=auth_res.unwrap().headers,
        sentinel_canonical_codes=sentinel_canonical_codes,
        include_vendor_diagnostic_registers=policy.include_vendor_diagnostic_registers,
    )
    if read_res.is_err:
        read_err = read_res.unwrap_err()
        await record_hes_dispatch_failed(
            ctx=ctx,
            batch=batch,
            command=command,
            attempt_num=command.attempts_used + 1,
            vendor=vendor,
            request_payload_json=fallback_req,
            err=read_err,
            now_utc=ctx.clock(),
        )
        return await _handle_attempt_failure(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            err=read_err,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            hes_vendor=vendor,
            hes_connection_id=hes_conn.id,
        )

    read_out = read_res.unwrap()
    attempt_num = command.attempts_used + 1

    # 5. Archive raw JSON bytes to Bronze WORM (always archived for audit forensics)
    bronze_res = await ctx.archive_bronze(
        stream_name=f"{_BRONZE_STREAM_PREFIX}_{vendor}",
        batch_id=f"{batch.id}_{command.id}_a{attempt_num}",
        payload_bytes=read_out.raw_bytes,
    )
    bronze_uri: str | None = bronze_res.unwrap().uri if bronze_res.is_ok else None
    if bronze_res.is_err:
        bronze_err = bronze_res.unwrap_err()
        logger.error(
            "profile_read_bronze_archive_failed",
            batch_id=batch.id,
            command_id=command.id,
            hes_vendor=vendor,
            error_code=bronze_err.code,
            message=scrub_string_value(bronze_err.message),
        )

    after_utc = ctx.clock()
    await record_hes_dispatch_delivered(
        ctx=ctx,
        batch=batch,
        command=command,
        attempt_num=attempt_num,
        vendor=vendor,
        http_status_code=read_out.http_status_code,
        external_ack_id=read_out.hes_job_id,
        request_payload_json=read_out.request_payload_json or fallback_req,
        response_payload_json=read_out.response_payload_json,
        bronze_uri=bronze_uri,
        now_utc=after_utc,
    )

    # 6. Stale result suppression if hard deadline elapsed while waiting for HES
    if batch.expiry_at_utc is not None and after_utc >= batch.expiry_at_utc:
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

    # 6.5. Async 202 Sync ACK: persist AWAITING_HES_DATA + register WAITING platform link
    if (
        read_out.outcome_kind is HesProfileReadOutcomeKind.ASYNC_ACCEPTED
        and read_out.hes_job_id is not None
    ):
        return await record_awaiting_profile_command(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            attempts_used=attempt_num,
            vendor=vendor,
            hes_conn=hes_conn,
            hes_job_id=read_out.hes_job_id,
            bronze_uri=bronze_uri,
            now_utc=after_utc,
        )

    # 7. Classify terminal success / partial / no_data and publish UTF-8 JSON array
    if not read_out.captures:
        terminal_status = ProfileReadCommandStatus.NO_DATA
        err_code: str | None = None
        err_msg: str | None = None
    elif read_out.is_partial:
        terminal_status = ProfileReadCommandStatus.PARTIAL_SUCCESS
        err_code = ProfileReadErrorCode.PARTIAL_DATA_AVAILABLE.value
        err_msg = "Only part of the requested profile data was returned by HES."
    else:
        terminal_status = ProfileReadCommandStatus.SUCCESS
        err_code = None
        err_msg = None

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
        captures=read_out.captures,
        bronze_uri=bronze_uri,
        hes_vendor=vendor,
        hes_connection_id=hes_conn.id,
        error_code=err_code,
        error_message=err_msg,
    )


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
) -> Result[CommandExecutionOutcome, DomainError]:
    now_utc = ctx.clock()
    mapped_code = map_domain_error_to_profile_code(err)
    retryable = is_profile_read_error_retryable(mapped_code, destination=batch.command_to)
    decision = evaluate_retry_decision(
        attempts_used=command.attempts_used,
        retry_count_limit=batch.retry_count_limit,
        retry_interval_seconds=batch.retry_interval_seconds,
        now_utc=now_utc,
        expiry_at_utc=batch.expiry_at_utc,
        is_retryable=retryable,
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
            now_utc=now_utc,
        )
        if retry_res.is_err:
            return Result.fail(retry_res.unwrap_err())
        return Result.ok(CommandExecutionOutcome(is_terminal=False, is_retry_scheduled=True))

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
        hes_vendor=hes_vendor,
        hes_connection_id=hes_connection_id,
        error_code=mapped_code.value,
        error_message=scrubbed_msg,
    )


__all__ = ["execute_single_profile_command"]
