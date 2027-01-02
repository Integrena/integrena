"""Unit test verifying unified Energy CorrelationExpirySpec routing across use cases."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from correlation import WorkflowLink, WorkflowLinkStatus
from energy.composition import route_expired_energy_links
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import ENERGY_MODULE_NAME

_NOW = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_energy_expiry_handler_partitions_links_by_workflow_type() -> None:
    seen_profile: list[str] = []
    seen_disconnect: list[str] = []
    seen_extract: list[str] = []

    async def _fake_profile_expiry(expired_links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        _ = now_utc
        seen_profile.extend(lnk.correlation_key for lnk in expired_links)
        return len(expired_links)

    async def _fake_disconnect_expiry(
        expired_links: Sequence[WorkflowLink], now_utc: datetime
    ) -> int:
        _ = now_utc
        seen_disconnect.extend(lnk.correlation_key for lnk in expired_links)
        return len(expired_links)

    async def _fake_extract_expiry(expired_links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        _ = now_utc
        seen_extract.extend(lnk.correlation_key for lnk in expired_links)
        return len(expired_links)

    profile_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="profile-read:ig_prb_1",
        parent_workflow_id="profile-read:ig_prb_1",
        parent_workflow_type=EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_READ.value,
        child_workflow_type=EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_RESPONSE.value,
        correlation_key="prof-corr-1",
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_NOW - timedelta(minutes=1),
        clock=lambda: _NOW,
    )
    disconnect_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="cmd-disc-1",
        parent_workflow_id="cmd-disc-1",
        parent_workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT.value,
        child_workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT_RESPONSE.value,
        correlation_key="landis_gyr:hes-1",
        secondary_key="ig_dcmd_1",
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_NOW - timedelta(minutes=1),
        clock=lambda: _NOW,
    )
    extract_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="mdm-extract:corr-ext-1",
        parent_workflow_id="mdm-extract:corr-ext-1",
        parent_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT.value,
        child_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
        correlation_key="ig_slc_1",
        secondary_key="ig_job_1|DELIVER_PARTIAL",
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_NOW - timedelta(minutes=1),
        clock=lambda: _NOW,
    )
    unknown_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="other-wf-1",
        parent_workflow_id="other-wf-1",
        parent_workflow_type="energy.OtherWorkflow",
        child_workflow_type="energy.OtherResponseWorkflow",
        correlation_key="other-corr-1",
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_NOW - timedelta(minutes=1),
        clock=lambda: _NOW,
    )

    handled = await route_expired_energy_links(
        links=(profile_link, disconnect_link, extract_link, unknown_link),
        now_utc=_NOW,
        handle_profile_links=_fake_profile_expiry,
        handle_disconnect_links=_fake_disconnect_expiry,
        handle_extract_links=_fake_extract_expiry,
    )
    assert handled == 3
    assert seen_profile == ["prof-corr-1"]
    assert seen_disconnect == ["landis_gyr:hes-1"]
    assert seen_extract == ["ig_slc_1"]
