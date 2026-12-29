"""Unit tests for exhaustive 21/21 workflow matrix, payload builder & outcome guard."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gridtwin.certification.exhaustive_bootstrap import (
    build_local_object_store,
    build_profile_read_payload,
    is_valid_workflow_outcome,
)
from gridtwin.certification.flows_exhaustive import ALL_PROFILE_READ_SPECS


@pytest.mark.unit
def test_exhaustive_profile_read_matrix_covers_all_eight_workflows() -> None:
    assert len(ALL_PROFILE_READ_SPECS) == 8
    workflow_names = {wf for _p, _t, wf in ALL_PROFILE_READ_SPECS}
    assert len(workflow_names) == 8


@pytest.mark.unit
def test_profile_read_payload_omits_date_range_for_instantaneous_meter() -> None:
    now = datetime(2026, 12, 29, 6, 0, 0, tzinfo=UTC)
    body = build_profile_read_payload(
        request_id="CERT-UNIT-1",
        device_id="ZON-4200004",
        profile_name="INSTANTANEOUS_PROFILE",
        command_to="Meter",
        now_utc=now,
        utility_timezone="Asia/Kolkata",
    )
    assert "startDate" not in body
    assert "endDate" not in body
    assert body["requestTimestamp"] == "2026-12-29T11:30:00"
    assert body["expiryTimestamp"] == "2026-12-29T15:30:00"


@pytest.mark.unit
def test_profile_read_payload_respects_non_ist_utility_timezone() -> None:
    now = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)
    body = build_profile_read_payload(
        request_id="CERT-UNIT-2",
        device_id="ZON-4200004",
        profile_name="DAILY_LOAD_PROFILE",
        command_to="HESDB",
        now_utc=now,
        utility_timezone="America/New_York",
    )
    assert body["requestTimestamp"] == "2026-12-29T07:00:00"
    assert body["startDate"] == "2026-12-28T00:00:00"
    assert body["endDate"] == "2026-12-29T00:00:00"


@pytest.mark.unit
def test_workflow_outcome_guard_rejects_failed_or_none_results() -> None:
    assert not is_valid_workflow_outcome(None)
    assert not is_valid_workflow_outcome({"status": "FAILED"})
    assert not is_valid_workflow_outcome({"status": "TIMED_OUT"})
    assert is_valid_workflow_outcome({"status": "COMPLETED", "completed_slices": 1})


@pytest.mark.unit
def test_build_local_object_store_creates_adapter() -> None:
    assert build_local_object_store() is not None
