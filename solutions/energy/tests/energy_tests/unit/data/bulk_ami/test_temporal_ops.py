"""Unit tests for EnergyTemporalOpsAdapter Stage-0 slice replay & Stage-2 quarantine reprocess."""

from __future__ import annotations

import pytest

from energy.data.bulk_ami.temporal_ops import EnergyTemporalOpsAdapter
from replay import ReplayKind

from ...use_cases.http_api._energy_fakes import FakeReplayDispatcherPort


@pytest.mark.unit
@pytest.mark.asyncio
async def test_energy_temporal_ops_dispatches_slice_replay_payload() -> None:
    dispatcher = FakeReplayDispatcherPort()
    adapter = EnergyTemporalOpsAdapter(replay_dispatcher=dispatcher)

    res = await adapter.trigger_slice_replay(
        job_id="ig_job_1",
        slice_id="ig_slc_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry HES timeout",
        payload_override={"meter_serials": ["LG-1001"]},
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:slice_replay:ig_slc_1:")
    assert len(dispatcher.dispatched) == 1
    sent = dispatcher.dispatched[0]
    assert sent.replay_kind == ReplayKind.SLICE_REPLAY.value
    assert sent.target_id == "ig_slc_1"
    assert sent.correlation_id == "corr-1"
    assert sent.payload_override == {"meter_serials": ["LG-1001"]}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_energy_temporal_ops_dispatches_quarantine_reprocess_payload() -> None:
    dispatcher = FakeReplayDispatcherPort()
    adapter = EnergyTemporalOpsAdapter(replay_dispatcher=dispatcher)

    res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Asset synced",
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:quarantine_reprocess:ig_bat_1:")
    assert len(dispatcher.dispatched) == 1
    sent = dispatcher.dispatched[0]
    assert sent.replay_kind == ReplayKind.QUARANTINE_REPROCESS.value
    assert sent.target_id == "ig_bat_1"
    assert sent.artifact_uri == "quarantine/q.parquet"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_energy_temporal_ops_replays_fail_closed_when_dispatcher_unconfigured() -> None:
    adapter = EnergyTemporalOpsAdapter(replay_dispatcher=None)

    slice_res = await adapter.trigger_slice_replay(
        job_id="ig_job_1",
        slice_id="ig_slc_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry slice",
    )
    assert slice_res.is_err
    assert slice_res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    quar_res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Reprocess batch",
    )
    assert quar_res.is_err
    assert quar_res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"
