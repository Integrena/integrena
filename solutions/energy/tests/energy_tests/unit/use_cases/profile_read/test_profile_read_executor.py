"""SRP unit tests for single-device Profile Read executor, Bronze archive, retries, and Kafka delivery."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest

from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    CanonicalProfileCapture,
    CanonicalRegisterValue,
    EnergyEntity,
    MeterHesBinding,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadName,
    ProfileReadPolicyConfig,
    ProfileReadPriority,
)
from energy.use_cases.profile_read._executor import execute_single_profile_command
from energy.use_cases.profile_read.ports import HesProfileReadResult
from seedwork import ConnectionProtocol, Result, TransientError

from ._fakes import (
    T0_UTC,
    FakeHesProfileReader,
    FakeProfileRuntimeContext,
    InMemoryProfileReadRepo,
)


def _make_batch_and_command(
    *,
    destination: ProfileCommandDestination = ProfileCommandDestination.HESDB,
    expiry_offset_secs: int | None = 3600,
    retry_count_limit: int | None = 2,
    attempts_used: int = 0,
    tracking_id: str = "TRK-1",
) -> tuple[ProfileReadBatch, ProfileReadCommand]:
    batch = ProfileReadBatch(
        id="ig_prb_1",
        source_system="ORACLE_MDMS",
        request_id="REQ-1",
        request_fingerprint_sha256="a" * 64,
        key_reference=None,
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        profile_obis="1.0.99.2.0.255",
        command_to=destination,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=T0_UTC - timedelta(days=1),
        end_date_utc=T0_UTC,
        expiry_at_utc=(
            T0_UTC + timedelta(seconds=expiry_offset_secs)
            if expiry_offset_secs is not None
            else None
        ),
        retry_count_limit=retry_count_limit,
        retry_interval_seconds=900,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.PROCESSING,
        temporal_workflow_id="profile-read:ig_prb_1",
        raw_event_id=None,
        ack_timestamp_utc=T0_UTC,
        created_at_utc=T0_UTC,
    )
    cmd = ProfileReadCommand(
        id="ig_prc_1",
        batch_id=batch.id,
        device_id="MTR-1001",
        tracking_id=tracking_id,
        status=ProfileReadCommandStatus.DISPATCHING,
        attempts_used=attempts_used,
        next_attempt_at_utc=None,
        dispatch_lease_expires_at_utc=T0_UTC + timedelta(minutes=5),
        hes_vendor=None,
        hes_connection_id=None,
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=T0_UTC,
        completed_at_utc=None,
        updated_at_utc=T0_UTC,
    )
    return batch, cmd


def _binding() -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial="MTR-1001",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-primary",
        hes_device_id="ZONOS-DEV-1",
        protocol=ConnectionProtocol.REST,
    ).unwrap()


def _sample_capture() -> CanonicalProfileCapture:
    return CanonicalProfileCapture(
        meter_at_utc=T0_UTC,
        values=(
            CanonicalRegisterValue(
                obis_dotted="1.0.1.8.0.255",
                obis_canonical="1-0:1.8.0*255",
                value=42.5,
                unit="kWh",
                captured_at_utc=T0_UTC,
            ),
        ),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_archives_bronze_publishes_kafka_delivery_on_success() -> None:
    batch, cmd = _make_batch_and_command(tracking_id="MDMS/TRK:001")
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    ctx = FakeProfileRuntimeContext()
    reader = FakeHesProfileReader(
        outcome=Result.ok(
            HesProfileReadResult(raw_bytes=b'[{"success":true}]', captures=(_sample_capture(),))
        )
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=_binding(),
        asset=None,
        policy=ProfileReadPolicyConfig(publish_status_topic=True),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}),
    )
    assert res.is_ok
    assert res.unwrap().is_terminal
    assert len(ctx.bronze_writes) == 1
    assert len(ctx.kafka_publishes) == 2
    main_pub = ctx.kafka_publishes[0]
    assert main_pub.topic == "DAILY_LOAD_PROFILE"
    assert main_pub.entity_type == EnergyEntity.PROFILE_READ_COMMAND.value
    assert main_pub.entity_id == cmd.id
    assert main_pub.contains_pii is False
    wire = json.loads(main_pub.payload_bytes.decode("utf-8"))
    assert wire[0]["status"] == ProfileReadCommandStatus.SUCCESS.value
    assert wire[0]["trackingId"] == "MDMS/TRK:001"
    assert repo.commands[cmd.id].bronze_uri is not None
    assert repo.commands[cmd.id].status is ProfileReadCommandStatus.SUCCESS
    assert repo.commands[cmd.id].records_published == 1
    assert repo.commands[cmd.id].delivery_ledger_id == "ig_dlv_1"
    assert repo.commands[cmd.id].status_delivery_ledger_id == "ig_dlv_2"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_fails_fast_when_device_has_no_hes_binding() -> None:
    batch, cmd = _make_batch_and_command()
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    ctx = FakeProfileRuntimeContext()

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={},
        batch=batch,
        command=cmd,
        binding=None,
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert res.is_ok
    saved = repo.commands[cmd.id]
    assert saved.status is ProfileReadCommandStatus.FAILED
    assert saved.error_code == ProfileReadErrorCode.DEVICE_NOT_FOUND.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_schedules_retry_on_transient_timeout() -> None:
    batch, cmd = _make_batch_and_command(retry_count_limit=2, expiry_offset_secs=3600)
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    ctx = FakeProfileRuntimeContext()
    reader = FakeHesProfileReader(
        outcome=Result.fail(TransientError(code="ZONOS_PROFILE_READ_TIMEOUT", message="timed out"))
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=_binding(),
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert res.is_ok
    assert res.unwrap().is_retry_scheduled
    assert not ctx.kafka_publishes
    saved = repo.commands[cmd.id]
    assert saved.status is ProfileReadCommandStatus.RETRY_SCHEDULED
    assert saved.attempts_used == 1
    assert saved.error_code == ProfileReadErrorCode.METER_RESPONSE_TIMEOUT.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_suppresses_stale_result_when_expiry_elapsed_during_call() -> None:
    batch, cmd = _make_batch_and_command(expiry_offset_secs=10)
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    clock_state = [T0_UTC]

    def _advance_past_expiry() -> None:
        clock_state[0] = T0_UTC + timedelta(seconds=15)

    ctx = FakeProfileRuntimeContext(clock=lambda: clock_state[0])
    reader = FakeHesProfileReader(
        outcome=Result.ok(HesProfileReadResult(raw_bytes=b"[]", captures=(_sample_capture(),))),
        on_call=_advance_past_expiry,
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=_binding(),
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert res.is_ok
    saved = repo.commands[cmd.id]
    assert saved.status is ProfileReadCommandStatus.EXPIRED
    assert saved.bronze_uri is not None
    assert saved.records_published == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_fails_closed_without_marking_terminal_when_kafka_publish_errors() -> None:
    batch, cmd = _make_batch_and_command()
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    ctx = FakeProfileRuntimeContext(
        publish_error=TransientError(code="KAFKA_UNAVAILABLE", message="broker unreachable")
    )
    reader = FakeHesProfileReader(
        outcome=Result.ok(HesProfileReadResult(raw_bytes=b"[]", captures=(_sample_capture(),)))
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=_binding(),
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_UNAVAILABLE"
    assert repo.commands[cmd.id].status is ProfileReadCommandStatus.DISPATCHING


@pytest.mark.unit
@pytest.mark.asyncio
async def test_executor_scrubs_secrets_from_upstream_error_messages() -> None:
    batch, cmd = _make_batch_and_command(retry_count_limit=0)
    repo = InMemoryProfileReadRepo()
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    ctx = FakeProfileRuntimeContext()
    reader = FakeHesProfileReader(
        outcome=Result.fail(
            TransientError(
                code="ZONOS_PROFILE_READ_TIMEOUT",
                message="Upstream failed with Authorization: Bearer super-secret-token-12345",
            )
        )
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=_binding(),
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert res.is_ok
    saved = repo.commands[cmd.id]
    assert saved.error_message is not None
    assert "super-secret-token-12345" not in saved.error_message
    wire = json.loads(ctx.kafka_publishes[0].payload_bytes.decode("utf-8"))
    assert "super-secret-token-12345" not in wire[0]["error"]["message"]
