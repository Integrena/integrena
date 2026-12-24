"""SRP FastAPI HTTP & AuthZ contract tests for HES On-Demand Profile Read routes."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi.testclient import TestClient

from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
    ProfileReadPolicyConfig,
    ProfileReadValidationErrorCode,
)
from energy.domain.policies.profile_read import ENERGY_PROFILE_READ_POLICY_TYPE
from policies.domain import Policy
from policies.ports import PolicyRepositoryPort

from ..http_api._energy_fakes import OidcTestHarness, build_energy_test_app
from ..http_api._energy_fakes._energy_adapters import StubIngressDispatcher
from ._fakes import T0_UTC, InMemoryProfileReadRepo, StubPolicyRepo, sample_valid_request_body


def _build_profile_client(
    *,
    policy_config: ProfileReadPolicyConfig | None = None,
) -> tuple[TestClient, OidcTestHarness, InMemoryProfileReadRepo, StubIngressDispatcher]:
    harness = OidcTestHarness()
    repo = InMemoryProfileReadRepo()
    dispatcher = StubIngressDispatcher()
    policy_repo: PolicyRepositoryPort | None = None
    if policy_config is not None:
        policy_repo = cast(
            PolicyRepositoryPort,
            StubPolicyRepo(
                {
                    DEFAULT_PROFILE_READ_POLICY_KEY: Policy(
                        id="ig_pol_pr1",
                        policy_type=ENERGY_PROFILE_READ_POLICY_TYPE,
                        policy_key=DEFAULT_PROFILE_READ_POLICY_KEY,
                        name="Profile Read Policy",
                        description="Test policy override",
                        config_json=policy_config.to_config_dict(),
                        is_active=True,
                        version=1,
                        created_at_utc=T0_UTC,
                        updated_at_utc=T0_UTC,
                    )
                }
            ),
        )
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        profile_read_repo=repo,
        ingress_dispatcher=dispatcher,
        policy_repo=policy_repo,
    )
    return TestClient(app), harness, repo, dispatcher


@pytest.mark.unit
def test_profile_routes_reject_unauthenticated_submission_with_401() -> None:
    client, _, _, _ = _build_profile_client()
    res = client.post("/api/v1/cmd/bulk/profile/async", json=sample_valid_request_body())
    assert res.status_code == 401


@pytest.mark.unit
def test_profile_routes_forbid_viewer_from_submitting_bulk_read() -> None:
    client, harness, _, _ = _build_profile_client()
    viewer = harness.mint_token("usr_viewer")
    res = client.post(
        "/api/v1/cmd/bulk/profile/async",
        json=sample_valid_request_body(),
        headers={"Authorization": f"Bearer {viewer}"},
    )
    assert res.status_code == 403


@pytest.mark.unit
def test_profile_routes_accept_valid_bulk_request_with_202_mdms_envelope() -> None:
    client, harness, repo, dispatcher = _build_profile_client()
    operator = harness.mint_token("usr_operator")
    res = client.post(
        "/api/v1/cmd/bulk/profile/async",
        json=sample_valid_request_body(),
        headers={"Authorization": f"Bearer {operator}"},
    )
    assert res.status_code == 202
    body = res.json()
    assert body["requestId"] == "REQ-100"
    assert body["result"] is True
    assert body["data"] == [{"profileName": ["DAILY_LOAD_PROFILE"], "commandTriggered": "Bulk"}]
    assert len(repo.batches) == 1
    assert len(dispatcher.started) == 1


@pytest.mark.unit
def test_profile_routes_return_400_mdms_error_envelope_on_validation_failure() -> None:
    client, harness, _, _ = _build_profile_client()
    operator = harness.mint_token("usr_operator")
    bad = sample_valid_request_body(profileName="INSTANTANEOUS_PROFILE", commandTo="Meter")
    res = client.post(
        "/api/v1/cmd/bulk/profile/async",
        json=bad,
        headers={"Authorization": f"Bearer {operator}"},
    )
    assert res.status_code == 400
    body = res.json()
    assert body["requestId"] == "REQ-100"
    assert body["result"] is False
    assert body["error"]["code"] == ProfileReadValidationErrorCode.UNEXPECTED_DATE_RANGE.value


@pytest.mark.unit
def test_profile_routes_enforce_active_policy_bulk_device_ceiling() -> None:
    client, harness, _, _ = _build_profile_client(
        policy_config=ProfileReadPolicyConfig(max_bulk_devices=1)
    )
    operator = harness.mint_token("usr_operator")
    payload = sample_valid_request_body(
        devices=[
            {"deviceId": "MTR-1", "trackingId": "TRK-1"},
            {"deviceId": "MTR-2", "trackingId": "TRK-2"},
        ]
    )
    res = client.post(
        "/api/v1/cmd/bulk/profile/async",
        json=payload,
        headers={"Authorization": f"Bearer {operator}"},
    )
    assert res.status_code == 413
    assert res.json()["error"]["code"] == ProfileReadValidationErrorCode.BULK_LIMIT_EXCEEDED.value


@pytest.mark.unit
def test_profile_routes_return_409_on_duplicate_request_id_conflict() -> None:
    client, harness, _, _ = _build_profile_client()
    operator = harness.mint_token("usr_operator")
    headers = {"Authorization": f"Bearer {operator}"}
    assert (
        client.post(
            "/api/v1/cmd/bulk/profile/async", json=sample_valid_request_body(), headers=headers
        ).status_code
        == 202
    )
    res = client.post(
        "/api/v1/cmd/bulk/profile/async",
        json=sample_valid_request_body(priority="CRITICAL"),
        headers=headers,
    )
    assert res.status_code == 409
    assert (
        res.json()["error"]["code"]
        == ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value
    )


@pytest.mark.unit
def test_profile_routes_allow_viewer_to_list_batches() -> None:
    client, harness, _, _ = _build_profile_client()
    operator = harness.mint_token("usr_operator")
    viewer = harness.mint_token("usr_viewer")
    assert (
        client.post(
            "/api/v1/cmd/bulk/profile/async",
            json=sample_valid_request_body(),
            headers={"Authorization": f"Bearer {operator}"},
        ).status_code
        == 202
    )
    list_res = client.get("/api/v1/profile-reads", headers={"Authorization": f"Bearer {viewer}"})
    assert list_res.status_code == 200
    assert list_res.json()["total_count"] == 1


@pytest.mark.unit
def test_profile_routes_allow_viewer_to_fetch_batch_detail() -> None:
    client, harness, repo, _ = _build_profile_client()
    operator = harness.mint_token("usr_operator")
    viewer = harness.mint_token("usr_viewer")
    assert (
        client.post(
            "/api/v1/cmd/bulk/profile/async",
            json=sample_valid_request_body(),
            headers={"Authorization": f"Bearer {operator}"},
        ).status_code
        == 202
    )
    batch_id = next(iter(repo.batches))
    detail_res = client.get(
        f"/api/v1/profile-reads/{batch_id}", headers={"Authorization": f"Bearer {viewer}"}
    )
    assert detail_res.status_code == 200
    assert detail_res.json()["request_id"] == "REQ-100"
