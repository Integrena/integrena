"""Unit tests for all-scenario certification profiles, CLI flags, and bootstrap helpers."""

from __future__ import annotations

import asyncio

import pytest

from gridtwin.certification.cli import parse_args, run_check_safe
from gridtwin.certification.client import CertificationConfig, LiveCellClient
from gridtwin.certification.models import CertificationProfile, FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    EAM_COMPONENT_ID,
    MDM_COMPONENT_ID,
    ORACLE_MDM_CONNECTION_SLUG,
    REMOTE_DISCONNECT_EVENT_NAME,
    REMOTE_DISCONNECT_WORKFLOW_TYPE,
    gridtwin_admin_headers,
)


@pytest.mark.unit
def test_scenarios_profile_cli_argument_parses_cleanly() -> None:
    args = parse_args(["--profile", "scenarios"])
    assert args.profile == CertificationProfile.SCENARIOS.value
    assert FlowCategory.ALL_SCENARIOS.value == "ALL_SCENARIOS"


@pytest.mark.unit
def test_gridtwin_admin_headers_omits_auth_when_token_blank() -> None:
    blank_cell = LiveCellClient(CertificationConfig(gridtwin_admin_token="   "))
    assert gridtwin_admin_headers(blank_cell) == {}

    auth_cell = LiveCellClient(CertificationConfig(gridtwin_admin_token="gt-secret-token"))
    assert gridtwin_admin_headers(auth_cell) == {"Authorization": "Bearer gt-secret-token"}


@pytest.mark.unit
def test_scenario_bootstrap_constants_match_canonical_gridtwin_contracts() -> None:
    assert ORACLE_MDM_CONNECTION_SLUG == "gridtwin-oracle-mdm"
    assert REMOTE_DISCONNECT_EVENT_NAME == "meter.remote_disconnect"
    assert REMOTE_DISCONNECT_WORKFLOW_TYPE == "energy.RemoteDisconnectBatchWorkflow"
    assert CIS_COMPONENT_ID == "cis_sap_isu"
    assert EAM_COMPONENT_ID == "eam_maximo"
    assert MDM_COMPONENT_ID == "mdm_oracle"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_check_safe_converts_unexpected_error_into_failed_result() -> None:
    async def _boom() -> SlaCheckResult:
        raise TimeoutError("workflow timed out with Bearer secret-token-123")

    res = await run_check_safe(
        check_id="SCEN-99",
        name="Synthetic Timeout Probe",
        category=FlowCategory.ALL_SCENARIOS,
        sla_ms=1_000.0,
        runner=_boom,
    )
    assert res.passed is False
    assert res.check_id == "SCEN-99"
    assert "TimeoutError" in res.summary
    assert "secret-token-123" not in res.summary


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_check_safe_propagates_cancellation() -> None:
    async def _cancel() -> SlaCheckResult:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await run_check_safe(
            check_id="SCEN-98",
            name="Cancellation Probe",
            category=FlowCategory.ALL_SCENARIOS,
            sla_ms=1_000.0,
            runner=_cancel,
        )
