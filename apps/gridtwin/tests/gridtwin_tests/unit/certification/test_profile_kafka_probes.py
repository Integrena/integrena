"""Unit tests for SCEN-07 Profile Read Kafka probes and certification flow."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

import httpx
import pytest

from gridtwin.certification._profile_kafka_probes import (
    _PROFILE_SPECS,
    _poll_profile_completion,
    _probe_single_kafka_profile,
    _verify_replay_and_link,
    _wait_cold_archive,
)
from gridtwin.certification.client import CertificationConfig, LiveCellClient
from gridtwin.certification.flows_scenarios_profile_kafka import (
    check_scen7_profile_read_kafka_observability,
)

_FIXED_NOW = datetime(2026, 12, 31, 10, 0, 0, tzinfo=UTC)


class _StubDbLiveCellClient(LiveCellClient):
    """LiveCellClient subclass with deterministic in-memory SQL responses."""

    def __init__(
        self,
        transport: httpx.MockTransport,
        *,
        row_responses: dict[str, dict[str, object] | None] | None = None,
        string_responses: dict[str, tuple[str, ...]] | None = None,
    ) -> None:
        cfg = CertificationConfig(
            api_base_url="http://api.test",
            gridtwin_base_url="http://gridtwin.test",
            keycloak_token_url="http://kc.test/token",
            gridtwin_admin_token="gt-admin-tok",
            kafka_bootstrap_servers="127.0.0.1:19092",
        )
        super().__init__(cfg, http_client=httpx.AsyncClient(transport=transport))
        self._row_responses: dict[str, dict[str, object] | None] = row_responses or {}
        self._string_responses: dict[str, tuple[str, ...]] = string_responses or {}

    async def fetch_first_row(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> dict[str, object] | None:
        _ = params
        for needle, row in self._row_responses.items():
            if needle in sql:
                return row
        return None

    async def fetch_strings(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> tuple[str, ...]:
        _ = params
        for needle, values in self._string_responses.items():
            if needle in sql:
                return values
        return ()


def _full_success_rows() -> dict[str, dict[str, object] | None]:
    return {
        "FROM profile_read_batches": {
            "parent_wf_id": "cmd:profile-read:parent-1",
            "batch_status": "COMPLETED",
            "cmd_status": "SUCCESS",
            "hes_job_id": "job-42",
            "records_published": 3,
            "delivery_ledger_id": "dlv-99",
        },
        "FROM platform_workflow_links": {
            "child_workflow_id": "stream:profile:child-1",
            "child_trace_id": "trace-child-1",
            "status": "COMPLETED",
        },
        "SELECT id FROM raw_event_audit": {"id": "raw-ev-1"},
        "SELECT bronze_uri": {
            "bronze_uri": "s3://integrena-data/bronze/2026/12/31/b.igb",
            "bronze_byte_length": 512,
        },
    }


def _build_scen7_transport() -> tuple[httpx.MockTransport, list[str]]:
    child_detail_calls = 0
    config_modes: list[str] = []
    catalog_items: list[dict[str, object]] = [
        {"workflow_type": "", "waiting_links_count": 0},
        {
            "workflow_type": "energy.InstantaneousHesdbProfileReadWorkflow",
            "waiting_links_count": 0,
        },
        *[
            {
                "workflow_type": wf_type,
                "step_order": 2,
                "latest_run_status": "COMPLETED",
                "waiting_links_count": 0,
            }
            for _, _, wf_type in _PROFILE_SPECS
        ],
    ]

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal child_detail_calls
        path = req.url.path
        if path == "/token":
            return httpx.Response(200, json={"access_token": "tok-cert"})
        if req.method == "GET" and path == "/api/v1/connections":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "connection": {
                                "id": "ig_con_zonos",
                                "category": "HES",
                                "vendor": "zonos",
                                "status": "ACTIVE",
                            }
                        }
                    ]
                },
            )
        if req.method == "GET" and path == "/api/v1/workflows/catalog":
            return httpx.Response(200, json={"items": catalog_items})
        if req.method == "PUT" and path == "/hes/zonos/twin/async-profile-config":
            config_modes.append(req.content.decode("utf-8"))
            return httpx.Response(200, json={"ok": True})
        if req.method == "POST" and path == "/api/v1/cmd/bulk/profile/async":
            return httpx.Response(202, json={"status": "ACCEPTED"})
        if req.method == "GET" and path == "/api/v1/lineage/search":
            return httpx.Response(200, json={"items": [{"trace_id": "trace-child-1"}]})
        if req.method == "GET" and path == "/api/v1/workflows":
            return httpx.Response(200, json={"items": [{"workflow_id": "trace-child-1"}]})
        if req.method == "GET" and path.endswith("/cmd:profile-read:parent-1"):
            return httpx.Response(
                200,
                json={
                    "raw_event": {
                        "http_status_code": 202,
                        "request_payload_json": {"requestId": "R1"},
                        "response_payload_json": {"status": "ACCEPTED"},
                    },
                    "deliveries": [
                        {
                            "http_status_code": 202,
                            "request_payload_json": {"meter": "ZON-4200001"},
                            "response_payload_json": {"hesJobId": "job-42"},
                        }
                    ],
                },
            )
        if req.method == "GET" and path.endswith("/trace-child-1"):
            child_detail_calls += 1
            source = "INLINE_DB" if child_detail_calls % 2 == 1 else "COLD_OBJECT_RANGE"
            return httpx.Response(
                200,
                json={
                    "raw_event": {
                        "payload_read_source": source,
                        "request_payload_json": {"hesJobId": "job-42", "envelopes": [1]},
                    },
                    "deliveries": [{"request_payload_json": {"records": [1]}}],
                },
            )
        if req.method == "POST" and path == "/api/v1/replay/execute":
            return httpx.Response(202, json={"trace_id": "replay-trace-1"})
        if req.method == "GET" and path.endswith("/links"):
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "link_kind": "REPLAY",
                            "child_workflow_id": "replay-trace-1",
                        }
                    ]
                },
            )
        return httpx.Response(404)

    return httpx.MockTransport(_handle), config_modes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen7_profile_kafka_observability_passes_all_eight_profiles() -> None:
    transport, config_modes = _build_scen7_transport()
    cell = _StubDbLiveCellClient(
        transport,
        row_responses=_full_success_rows(),
        string_responses={"FROM meter_hes_bindings": ("ZON-4200001",)},
    )
    try:
        result = await check_scen7_profile_read_kafka_observability(cell, clock=lambda: _FIXED_NOW)
    finally:
        await cell.http.aclose()

    assert result.check_id == "SCEN-07"
    assert result.passed is True
    assert result.metrics["completed_count"] == 8
    assert result.metrics["hot_obs_count"] == 8
    assert result.metrics["cold_igb_count"] == 8
    assert result.metrics["runs_list_count"] == 8
    assert result.metrics["replay_count"] == 8
    assert result.metrics["zero_leaked_waiting"] is True
    assert result.metrics["catalog_step2_ok"] is True
    assert len(config_modes) == 2
    assert '"transport":"KAFKA_INTEGRENA"' in config_modes[0]
    assert '"mode":"SYNC"' in config_modes[1]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_probe_single_kafka_profile_handles_rejected_submit() -> None:
    cell = _StubDbLiveCellClient(httpx.MockTransport(lambda _req: httpx.Response(500)))
    try:
        outcome = await _probe_single_kafka_profile(
            cell,
            profile_name="INSTANTANEOUS_PROFILE",
            command_to="HESDB",
            workflow_type="energy.InstantaneousHesdbProfileKafkaStream",
            req_id="REQ-FAIL",
            device_id="ZON-4200001",
            now=_FIXED_NOW,
            admin_hdr={},
            op_hdr={},
            run_full_obs_checks=True,
        )
    finally:
        await cell.http.aclose()

    assert outcome.batch_completed is False
    assert outcome.hydrated_ok is False
    assert outcome.replay_ok is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_probe_single_kafka_profile_fast_mode_skips_deep_checks() -> None:
    cell = _StubDbLiveCellClient(
        httpx.MockTransport(lambda _req: httpx.Response(202, json={"status": "ACCEPTED"})),
        row_responses=_full_success_rows(),
    )
    try:
        outcome = await _probe_single_kafka_profile(
            cell,
            profile_name="INSTANTANEOUS_PROFILE",
            command_to="Meter",
            workflow_type="energy.InstantaneousMeterProfileKafkaStream",
            req_id="REQ-FAST",
            device_id="ZON-4200001",
            now=_FIXED_NOW,
            admin_hdr={},
            op_hdr={},
            run_full_obs_checks=False,
        )
    finally:
        await cell.http.aclose()

    assert outcome.batch_completed is True
    assert outcome.hydrated_ok is True
    assert outcome.cold_archived_ok is True
    assert outcome.runs_list_ok is True
    assert outcome.replay_ok is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_poll_helpers_return_false_on_timeout() -> None:
    cell = _StubDbLiveCellClient(httpx.MockTransport(lambda _req: httpx.Response(200)))
    try:
        ok, parent_wf, child_trace, hes_job, raw_id = await _poll_profile_completion(
            cell, req_id="REQ-MISSING", timeout_s=0.01
        )
        cold_ok = await _wait_cold_archive(cell, trace_id="trace-none", timeout_s=0.01)
    finally:
        await cell.http.aclose()

    assert (ok, parent_wf, child_trace, hes_job, raw_id) == (False, "", "", "", "")
    assert cold_ok is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_verify_replay_handles_rejected_response_or_empty_trace() -> None:
    cell_err = _StubDbLiveCellClient(httpx.MockTransport(lambda _req: httpx.Response(503)))
    cell_empty = _StubDbLiveCellClient(
        httpx.MockTransport(lambda _req: httpx.Response(202, json={"trace_id": ""}))
    )
    try:
        assert (
            await _verify_replay_and_link(
                cell_err,
                raw_event_id="raw-1",
                parent_wf_id="wf/parent",
                orig_trace_id="trace-1",
                admin_hdr={},
            )
            is False
        )
        assert (
            await _verify_replay_and_link(
                cell_empty,
                raw_event_id="raw-1",
                parent_wf_id="wf/parent",
                orig_trace_id="trace-1",
                admin_hdr={},
            )
            is False
        )
    finally:
        await cell_err.http.aclose()
        await cell_empty.http.aclose()
