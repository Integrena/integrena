"""Unit tests for PR 6A Temporal workflow SLA hardening, bounded concurrency, and RAM caps."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from energy.domain.vee.engine_rules import PolarsPreVeeEngine
from energy.domain.vee.pipeline import (
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineCoordinator,
)
from energy.domain.vee.ports import BatchIngestContext
from energy.domain.vee.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    table_to_parquet_bytes,
)
from energy.domain.vee.sinks import ParquetSilverSink
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.contracts import SliceDeliverRequestDto
from energy.use_cases.bulk_ami_extract.workflow import _MAX_CONCURRENT_CHILD_WORKFLOWS
from energy.use_cases.replay.activities import ReplayActivities
from energy.use_cases.replay.contracts import ReplayWorkflowInput
from seedwork import ReplayKind

from ._fakes import (
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)

_REPO_ROOT = Path(__file__).resolve().parents[7]
_USE_CASES_DIR = Path(__file__).resolve().parents[5] / "src" / "energy" / "use_cases"


def _find_call_keywords(source_file: Path, attr_name: str) -> list[dict[str, str]]:
    tree = ast.parse(source_file.read_text(encoding="utf-8"), filename=str(source_file))
    found: list[dict[str, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            matches = (isinstance(func, ast.Attribute) and func.attr == attr_name) or (
                isinstance(func, ast.Name) and func.id == attr_name
            )
            if matches:
                found.append(
                    {kw.arg: ast.unparse(kw.value) for kw in node.keywords if kw.arg is not None}
                )
    return found


@pytest.mark.unit
def test_connection_entity_sync_workflow_caps_retries_with_non_retryables() -> None:
    calls = _find_call_keywords(
        _USE_CASES_DIR / "master_data_sync" / "workflows" / "connection_entity_sync.py",
        "build_activity_retry_policy",
    )
    assert len(calls) == 1
    assert calls[0]["maximum_attempts"] == "10"
    assert calls[0]["maximum_interval_seconds"] == "300.0"
    for code in ("VALIDATION_ERROR", "UNSUPPORTED_ENTITY", "INVALID_CONNECTION", "NOT_FOUND"):
        assert code in calls[0]["non_retryable_error_types"]


@pytest.mark.unit
def test_replay_workflow_declares_heartbeat_timeout() -> None:
    calls = _find_call_keywords(_USE_CASES_DIR / "replay" / "workflow.py", "execute_activity")
    assert len(calls) == 1
    assert calls[0]["heartbeat_timeout"] == "timedelta(seconds=30)"


@pytest.mark.unit
def test_parent_gated_erp_sync_declares_heartbeat_timeout() -> None:
    calls = _find_call_keywords(
        _REPO_ROOT / "core" / "platform" / "temporal" / "src" / "temporal" / "parent_wait.py",
        "execute_activity",
    )
    sync_calls = [c for c in calls if c.get("start_to_close_timeout") == "timedelta(minutes=2)"]
    assert len(sync_calls) == 1
    assert sync_calls[0]["heartbeat_timeout"] == "timedelta(seconds=30)"


@pytest.mark.unit
def test_mdm_hes_extract_bounds_child_concurrency_wave_size() -> None:
    assert _MAX_CONCURRENT_CHILD_WORKFLOWS == 12
    child_calls = _find_call_keywords(
        _USE_CASES_DIR / "bulk_ami_extract" / "child_workflow.py", "execute_activity"
    )
    deliver_calls = [
        c for c in child_calls if c.get("start_to_close_timeout") == "timedelta(minutes=5)"
    ]
    assert len(deliver_calls) == 1
    assert deliver_calls[0]["heartbeat_timeout"] == "timedelta(seconds=30)"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_mdm_extract_activities_rejects_oversized_silver_payload() -> None:
    storage = InMemoryObjectStorage()
    put_res = await storage.put_bytes("silver/oversized.parquet", b"x" * 128)
    assert put_res.is_ok

    mdm_registry = MdmEgressRegistry()
    mdm_registry.register(FakeMdmEgress("oracle_mdm"))

    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=mdm_registry,
        max_decoded_table_bytes=64,
    )
    with pytest.raises(ApplicationError) as exc_info:
        await acts.deliver_silver_slice_to_mdm(
            SliceDeliverRequestDto(
                correlation_id="corr-1",
                requested_by_system="oracle_mdm",
                slice_id="slc_1",
                batch_id="bat_1",
                silver_uri="silver/oversized.parquet",
                record_count=10,
                payload_sha256="abc",
                hes_vendor="landis_gyr",
            )
        )
    assert exc_info.value.non_retryable is True
    assert exc_info.value.type == "SILVER_PAYLOAD_TOO_LARGE"


@pytest.mark.unit
def test_mdm_extract_activities_rejects_non_positive_memory_budget() -> None:
    with pytest.raises(ValueError, match="max_decoded_table_bytes must be positive"):
        MdmExtractActivities(
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            extraction_job_repo=InMemoryExtractionJobRepo(),
            hes_registry=HesConnectorRegistry(),
            object_storage=InMemoryObjectStorage(),
            mdm_registry=MdmEgressRegistry(),
            max_decoded_table_bytes=0,
        )


@pytest.mark.unit
def test_replay_activities_rejects_non_positive_memory_budget() -> None:
    with pytest.raises(ValueError, match="max_decoded_table_bytes must be positive"):
        ReplayActivities(
            extraction_job_repo=InMemoryExtractionJobRepo(),
            object_storage=InMemoryObjectStorage(),
            max_decoded_table_bytes=-1,
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_replay_activities_enforces_decoded_table_budget_on_bronze_replay() -> None:
    storage = InMemoryObjectStorage()
    cmep_csv = (
        b"meter_serial,obis_code,measured_at,value,unit,interval_minutes,quality\n"
        b"MTR-BUDGET-1,1-0:1.8.0,2026-06-01T00:15:00Z,12.5,kWh,15,OK\n"
    )
    put_res = await storage.put_bytes("bronze/tiny.csv", cmep_csv)
    assert put_res.is_ok

    acts = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=storage,
        max_decoded_table_bytes=8,
    )
    with pytest.raises(ApplicationError) as exc_info:
        await acts.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.BRONZE_REPLAY.value,
                target_id="bat_1",
                artifact_uri="bronze/tiny.csv",
                reason="Verify decoded Arrow RAM budget enforcement",
                correlation_id="corr-budget",
                actor_subject="ops@utility.test",
            )
        )
    assert exc_info.value.non_retryable is True
    assert exc_info.value.type == "STREAM_PAYLOAD_LIMIT_EXCEEDED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_replay_activities_rejects_oversized_silver_payload_on_delivery_replay() -> None:
    storage = InMemoryObjectStorage()
    put_res = await storage.put_bytes("silver/replay_huge.parquet", b"y" * 128)
    assert put_res.is_ok

    mdm_registry = MdmEgressRegistry()
    mdm_registry.register(FakeMdmEgress("oracle_mdm"))

    acts = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=storage,
        mdm_registry=mdm_registry,
        max_decoded_table_bytes=64,
    )
    with pytest.raises(ApplicationError) as exc_info:
        await acts.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.DELIVERY_REPLAY.value,
                target_id="bat_silver_huge",
                artifact_uri="silver/replay_huge.parquet",
                reason="Verify delivery replay RAM cap",
                correlation_id="corr-delivery-budget",
                actor_subject="ops@utility.test",
            )
        )
    assert exc_info.value.non_retryable is True
    assert exc_info.value.type == "SILVER_PAYLOAD_TOO_LARGE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_reprocess_quarantine_coordinator_enforces_decoded_table_budget() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    row = {
        "batch_id": ["bat_q1"],
        "original_batch_id": ["bat_q1"],
        "hes_vendor": ["landis_gyr"],
        "hes_endpoint_key": ["lg-1"],
        "bronze_uri": ["bronze/q1.csv"],
        "row_index": [0],
        "meter_serial": ["M-1"],
        "service_point_code": ["SP-1"],
        "profile_type": ["INTERVAL"],
        "obis_code": ["1-0:1.8.0"],
        "raw_captured_at": ["2026-06-01T00:15:00Z"],
        "raw_measured_at": ["2026-06-01T00:15:00Z"],
        "interval_minutes": [15],
        "raw_value": ["12.5"],
        "unit": ["kWh"],
        "revision": [1],
        "status_word": [0],
        "reading_reason": [0],
        "data_source": [0],
        "voltage_v": [120.0],
        "vendor_quality_flag": ["OK"],
        "reason_code": ["UNKNOWN_METER"],
        "reason_detail": ["Meter not onboarded"],
        "remediation_hint": ["Onboard meter"],
        "raw_byte_offset": [0],
        "raw_byte_length": [42],
        "quarantined_at_utc": [now],
    }
    q_table = pa.table(row, schema=QUARANTINE_READINGS_SCHEMA)
    q_bytes = table_to_parquet_bytes(q_table)
    storage = InMemoryObjectStorage({"quarantine/q1.parquet": q_bytes})

    coordinator = ReprocessQuarantineCoordinator(
        storage=storage,
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        max_decoded_table_bytes=16,
    )
    res = await coordinator.preview(
        ReprocessQuarantineCommand(
            quarantine_uri="quarantine/q1.parquet",
            context=BatchIngestContext(
                batch_id="bat_q1",
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-1",
                source_filename="q1.parquet",
                correlation_id="corr-q1",
                partition_date_utc=now,
            ),
            meter_assets=(),
            mode=ReprocessMode.DRY_RUN,
        ),
        now_utc=now,
    )
    assert res.is_err
    assert res.unwrap_err().code == "PARQUET_BOMB_DETECTED"
