"""Unit tests for Step-1 Support payload audit capture (MDM Inbound + HES Outbound)."""

from __future__ import annotations

from pathlib import Path
from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort, RawEventStatus
from delivery_ledger import DeliveryStatus, DeliveryTransport
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    CanonicalProfileCapture,
    CanonicalRegisterValue,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read._executor import execute_single_profile_command
from energy.use_cases.profile_read.commands import SubmitBulkProfileReadUseCase
from energy.use_cases.profile_read.ports import HesProfileReadOutcomeKind, HesProfileReadResult
from seedwork import JsonDict, JsonValue, Result, TransientError
from storage.adapters.filesystem import FileSystemObjectStorage

from ..http_api._energy_fakes._energy_adapters import StubIngressDispatcher
from ._fakes import (
    T0_UTC,
    FakeHesProfileReader,
    FakeProfileRuntimeContext,
    InMemoryProfileReadRepo,
    sample_valid_request_body,
)
from ._fakes_async import InMemoryWorkflowLinkRepo
from ._fakes_step1_audit import (
    RecordingDeliveryLedgerRepo,
    RecordingRawEventRepo,
    build_step1_batch_pair,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_profile_read_persists_inline_mdm_request_response() -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    raw_repo = RecordingRawEventRepo()
    uc = SubmitBulkProfileReadUseCase(
        repo=cast(ProfileReadRepositoryPort, repo),
        ingress_dispatcher=dispatcher,
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        policy=ProfileReadPolicyConfig(iana_timezone="Asia/Kolkata"),
        clock=lambda: T0_UTC,
    )

    body = sample_valid_request_body(requestId="REQ-INLINE-1")
    res = await uc.execute(body)
    assert res.is_ok
    batch = res.unwrap().batch
    assert len(raw_repo.saved) == 1
    ev = raw_repo.saved[0]
    assert batch.raw_event_id == ev.id
    assert batch.trace_id == ev.trace_id
    assert ev.http_status_code == 202
    assert ev.status is RawEventStatus.NORMALIZED
    assert ev.bronze_uri is None
    assert ev.request_payload_json == body
    assert ev.response_payload_json is not None
    assert ev.response_payload_json["requestId"] == "REQ-INLINE-1"
    assert ev.response_payload_json["result"] is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_profile_read_spills_oversized_mdm_request_to_bronze(
    tmp_path: Path,
) -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    raw_repo = RecordingRawEventRepo()
    storage = FileSystemObjectStorage(tmp_path)
    uc = SubmitBulkProfileReadUseCase(
        repo=cast(ProfileReadRepositoryPort, repo),
        ingress_dispatcher=dispatcher,
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        object_storage=storage,
        policy=ProfileReadPolicyConfig(iana_timezone="Asia/Kolkata", max_bulk_devices=5000),
        clock=lambda: T0_UTC,
    )

    # 2,000 devices produces > 100 KiB JSON request so it spills cleanly to Bronze.
    devices: list[JsonValue] = [
        {"deviceId": f"MTR-BULK-{i:06d}", "trackingId": f"TRK-BULK-{i:06d}"} for i in range(2000)
    ]
    body = sample_valid_request_body(requestId="REQ-OVERSIZED-1", devices=devices)
    res = await uc.execute(body)
    assert res.is_ok
    ev = raw_repo.saved[0]
    assert ev.request_payload_json is None
    assert ev.bronze_uri is not None
    assert ev.response_payload_json is not None
    assert ev.response_payload_json["requestId"] == "REQ-OVERSIZED-1"
    blob_res = await storage.get_bytes(ev.bronze_uri)
    assert blob_res.is_ok
    assert b"MTR-BULK-001999" in blob_res.unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hes_dispatch_records_202_async_ack_request_response() -> None:
    batch, command, binding = build_step1_batch_pair()
    profile_repo = InMemoryProfileReadRepo()
    profile_repo.batches[batch.id] = batch
    profile_repo.commands[command.id] = command
    ledger = RecordingDeliveryLedgerRepo()
    links = InMemoryWorkflowLinkRepo()
    ctx = FakeProfileRuntimeContext(workflow_link_repo=links, delivery_ledger_repo=ledger)

    req_json: JsonDict = {
        "method": "POST",
        "endpointUrl": "https://zonos.internal/api/v1/profiles/read",
        "body": {"deviceId": "ZONOS-MTR-1001", "profileObis": "1-0:99.2.0*255"},
    }
    resp_json: JsonDict = {"status": "ACCEPTED", "jobId": "HES-JOB-202"}
    reader = FakeHesProfileReader(
        outcome=Result.ok(
            HesProfileReadResult(
                captures=(),
                is_partial=False,
                raw_bytes=b'{"status":"ACCEPTED","jobId":"HES-JOB-202"}',
                outcome_kind=HesProfileReadOutcomeKind.ASYNC_ACCEPTED,
                hes_job_id="HES-JOB-202",
                http_status_code=202,
                request_payload_json=req_json,
                response_payload_json=resp_json,
            )
        )
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=cast(ProfileReadRepositoryPort, profile_repo),
        readers={"zonos": reader},
        batch=batch,
        command=command,
        binding=binding,
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}),
    )
    assert res.is_ok
    assert len(ledger.delivered) == 1
    entry = ledger.delivered[0]
    assert entry.transport is DeliveryTransport.REST
    assert entry.target_system == "zonos"
    assert entry.http_status_code == 202
    assert entry.external_ack_id == "HES-JOB-202"
    assert entry.trace_id == "ig_trc_s1_trace"
    assert entry.correlation_id == "REQ-S1-001"
    assert entry.request_payload_json == req_json
    assert entry.response_payload_json == resp_json


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hes_dispatch_records_200_sync_request_response() -> None:
    batch, command, binding = build_step1_batch_pair()
    profile_repo = InMemoryProfileReadRepo()
    profile_repo.batches[batch.id] = batch
    profile_repo.commands[command.id] = command
    ledger = RecordingDeliveryLedgerRepo()
    ctx = FakeProfileRuntimeContext(delivery_ledger_repo=ledger)

    capture = CanonicalProfileCapture(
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
    req_json: JsonDict = {
        "method": "POST",
        "endpointUrl": "https://zonos.internal/api/v1/profiles/read",
    }
    resp_json: JsonDict = {"captures": [{"obis": "1-0:1.8.0*255", "value": "42.5"}]}
    reader = FakeHesProfileReader(
        outcome=Result.ok(
            HesProfileReadResult(
                captures=(capture,),
                is_partial=False,
                raw_bytes=b'{"captures":[]}',
                outcome_kind=HesProfileReadOutcomeKind.SYNC_DATA,
                http_status_code=200,
                request_payload_json=req_json,
                response_payload_json=resp_json,
            )
        )
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=cast(ProfileReadRepositoryPort, profile_repo),
        readers={"zonos": reader},
        batch=batch,
        command=command,
        binding=binding,
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}),
    )
    assert res.is_ok
    assert len(ledger.delivered) == 1
    entry = ledger.delivered[0]
    assert entry.http_status_code == 200
    assert entry.request_payload_json == req_json
    assert entry.response_payload_json == resp_json


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hes_dispatch_records_503_failure_request_error_response() -> None:
    batch, command, binding = build_step1_batch_pair()
    profile_repo = InMemoryProfileReadRepo()
    profile_repo.batches[batch.id] = batch
    profile_repo.commands[command.id] = command
    ledger = RecordingDeliveryLedgerRepo()
    ctx = FakeProfileRuntimeContext(delivery_ledger_repo=ledger)

    reader = FakeHesProfileReader(
        outcome=Result.fail(
            TransientError(
                code="HES_HTTP_503",
                message="Upstream ZONOS HES unavailable (503)",
                details={"status_code": 503},
            )
        )
    )

    res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=cast(ProfileReadRepositoryPort, profile_repo),
        readers={"zonos": reader},
        batch=batch,
        command=command,
        binding=binding,
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}),
    )
    assert res.is_ok
    assert len(ledger.finalized) == 1
    failed = ledger.finalized[0]
    assert failed.status is DeliveryStatus.FAILED
    assert failed.http_status_code == 503
    assert failed.error_code == "HES_HTTP_503"
    assert failed.request_payload_json is not None
    assert "Authorization" not in str(failed.request_payload_json)
    assert failed.response_payload_json == {
        "errorCode": "HES_HTTP_503",
        "message": "Upstream ZONOS HES unavailable (503)",
        "httpStatusCode": 503,
    }
