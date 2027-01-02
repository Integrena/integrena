"""Unit tests for outage manifest trigger declaration (S-06) and strict payload parser."""

from __future__ import annotations

import json

import pytest

from energy.domain.catalog import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from energy.domain.models import UtilityTopic
from energy.manifest import build_module
from energy.mappers.outage_telemetry import parse_outage_event_bytes
from energy.use_cases.outage_detection.workflow import OutageEscalationSweepWorkflow
from runtime.loader import resolve_callable_ref
from runtime.worker import resolve_worker_modules
from temporal import WorkflowCatalog, WorkflowTaskQueue


@pytest.mark.unit
def test_outage_telemetry_manifest_uses_direct_ingest_with_zero_temporal_workflow() -> None:
    manifest = build_module()
    worker_spec = resolve_worker_modules((manifest,))[0]
    catalog = WorkflowCatalog.from_workflows(worker_spec.workflow_classes)

    inbound_spec = next(
        (
            h
            for h in manifest.inbound_handlers
            if h.handler_key == OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY
        ),
        None,
    )
    assert inbound_spec is not None
    assert inbound_spec.stream_trigger_name == OUTAGE_TELEMETRY_TRIGGER_NAME
    assert inbound_spec.stream_topic == UtilityTopic.OUTAGES_REALTIME.value
    assert inbound_spec.stream_consumer_group == DEFAULT_OUTAGE_CONSUMER_GROUP
    assert callable(resolve_callable_ref(inbound_spec.factory).unwrap())

    critical_names = {
        catalog.workflow_type_names()[wf]
        for wf in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)
    }
    assert "energy.OutageBatchWorkflow" not in critical_names
    assert OutageEscalationSweepWorkflow in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_invalid_inputs() -> None:
    assert "JSON object" in parse_outage_event_bytes(b"[]").unwrap_err().message
    assert "non-empty string" in parse_outage_event_bytes(b"{}").unwrap_err().message
    assert "Invalid UTF-8" in parse_outage_event_bytes(b"\xff\xfe").unwrap_err().message

    naive = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "timezone-aware" in parse_outage_event_bytes(naive).unwrap_err().message

    oversized_serial = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M" * 200,
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "meter_serial" in parse_outage_event_bytes(oversized_serial).unwrap_err().message

    nul_poison = json.dumps(
        {
            "external_outage_id": "out-\x00poison",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "control/NUL" in parse_outage_event_bytes(nul_poison).unwrap_err().message

    non_outage = json.dumps(
        {
            "external_outage_id": "out-2",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "event_category": "TAMPER",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert parse_outage_event_bytes(non_outage).unwrap_err().code == "NON_OUTAGE_METER_EVENT"

    bad_details = json.dumps(
        {
            "external_outage_id": "out-3",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "details_json": {"note": "bad\x00nul"},
        }
    ).encode("utf-8")
    assert "NUL" in parse_outage_event_bytes(bad_details).unwrap_err().message
