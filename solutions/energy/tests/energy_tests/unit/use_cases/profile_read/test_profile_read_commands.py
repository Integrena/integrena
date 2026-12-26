"""SRP unit tests for HES Profile Read CQRS submission and batch query use cases."""

from __future__ import annotations

from dataclasses import replace

import pytest

from energy.domain.models import (
    ProfileReadBatchStatus,
    ProfileReadPolicyConfig,
    ProfileReadValidationErrorCode,
)
from energy.use_cases.profile_read.commands import (
    GetProfileReadBatchUseCase,
    ListProfileReadBatchesUseCase,
    SubmitBulkProfileReadUseCase,
)
from energy.use_cases.profile_read.contracts import (
    WORKFLOW_BILLING_HESDB,
    WORKFLOW_DAILY_LOAD_HESDB,
)

from ..http_api._energy_fakes._energy_adapters import StubIngressDispatcher
from ._fakes import T0_UTC, InMemoryProfileReadRepo, sample_valid_request_body


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_bulk_profile_read_persists_batch_starts_workflow() -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    uc = SubmitBulkProfileReadUseCase(
        repo=repo,
        ingress_dispatcher=dispatcher,
        policy=ProfileReadPolicyConfig(iana_timezone="Asia/Kolkata"),
        clock=lambda: T0_UTC,
    )
    res = await uc.execute(sample_valid_request_body())
    assert res.is_ok
    ack = res.unwrap()
    assert not ack.is_replay
    assert ack.ack_timestamp_local == "2026-10-15T10:00:00"
    assert ack.batch.total_devices == 1
    assert len(dispatcher.started) == 1
    assert dispatcher.started[0][0] == WORKFLOW_DAILY_LOAD_HESDB
    assert dispatcher.started[0][1] == ack.batch.temporal_workflow_id

    billing_res = await uc.execute(
        sample_valid_request_body(
            requestId="REQ-BILL-HESDB",
            profileName="BILLING_PROFILE",
            commandTo="HESDB",
            startDate="2026-10-01T00:00:00",
            endDate="2026-10-10T00:00:00",
        )
    )
    assert billing_res.is_ok
    assert dispatcher.started[1][0] == WORKFLOW_BILLING_HESDB


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_bulk_profile_read_replays_idempotently_without_duplicate_dispatch() -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    uc = SubmitBulkProfileReadUseCase(
        repo=repo, ingress_dispatcher=dispatcher, clock=lambda: T0_UTC
    )
    first = (await uc.execute(sample_valid_request_body())).unwrap()
    repo.batches[first.batch.id] = replace(first.batch, status=ProfileReadBatchStatus.PROCESSING)

    replay = (await uc.execute(sample_valid_request_body())).unwrap()
    assert replay.is_replay
    assert replay.batch.id == first.batch.id
    assert len(dispatcher.started) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_bulk_profile_read_rejects_conflicting_request_id_with_409() -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    uc = SubmitBulkProfileReadUseCase(
        repo=repo, ingress_dispatcher=dispatcher, clock=lambda: T0_UTC
    )
    assert (await uc.execute(sample_valid_request_body())).is_ok

    conflict = await uc.execute(sample_valid_request_body(priority="CRITICAL"))
    assert conflict.is_err
    assert (
        conflict.unwrap_err().code
        == ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_submit_bulk_profile_read_returns_transient_when_dispatcher_missing() -> None:
    repo = InMemoryProfileReadRepo()
    uc = SubmitBulkProfileReadUseCase(repo=repo, ingress_dispatcher=None, clock=lambda: T0_UTC)
    res = await uc.execute(sample_valid_request_body())
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.TEMPORAL_UNAVAILABLE.value
    assert len(repo.batches) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_profile_read_batch_returns_not_found_for_missing_id() -> None:
    repo = InMemoryProfileReadRepo()
    res = await GetProfileReadBatchUseCase(repo=repo).execute("ig_prb_missing")
    assert res.is_err
    assert (
        res.unwrap_err().code == ProfileReadValidationErrorCode.PROFILE_READ_BATCH_NOT_FOUND.value
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_list_profile_read_batches_filters_by_status() -> None:
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    uc = SubmitBulkProfileReadUseCase(
        repo=repo, ingress_dispatcher=dispatcher, clock=lambda: T0_UTC
    )
    b1 = (await uc.execute(sample_valid_request_body(requestId="REQ-1"))).unwrap().batch
    _ = (await uc.execute(sample_valid_request_body(requestId="REQ-2"))).unwrap().batch
    repo.batches[b1.id] = replace(b1, status=ProfileReadBatchStatus.COMPLETED)

    completed = (
        await ListProfileReadBatchesUseCase(repo=repo).execute(
            status=ProfileReadBatchStatus.COMPLETED
        )
    ).unwrap()
    assert completed.total_count == 1
    assert completed.items[0].id == b1.id
