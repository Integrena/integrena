"""Dual-mode Schemathesis OpenAPI contract & fail-closed AuthZ fuzz tests for all API routes."""

from __future__ import annotations

from collections.abc import Sequence

import pytest
import schemathesis
from fastapi import FastAPI
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from schemathesis.core.result import Ok

from api import ApiRuntime, create_app
from api.adapters import DeclarativePipelineCatalogAdapter, RepositoryConnectionHealthAdapter
from config import RuntimeSettings
from policies import PolicyTypeRegistry
from temporal.index.testing import InMemoryWorkflowIndex

from ._connection_test_fakes import (
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemorySyncRunRepo,
    InMemoryWebhookEndpointRepo,
)
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._workflow_test_fakes import StubWorkflowOps

_PUBLIC_PATHS: frozenset[str] = frozenset(
    {
        "/healthz",
        "/readyz",
        "/api/v1/ingress/{endpoint_slug}",
    }
)


def _build_contract_app(*, harness: OidcTestHarness | None) -> FastAPI:
    conn_repo = InMemoryConnectionRepo()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime if harness is not None else None,
        platform_ops_store=InMemoryPlatformOpsStore(),
        pipeline_catalog=DeclarativePipelineCatalogAdapter(specs=()),
        connection_health=RepositoryConnectionHealthAdapter(connection_repo=conn_repo),
        connection_repo=conn_repo,
        sync_run_repo=InMemorySyncRunRepo(),
        raw_event_repo=InMemoryRawEventRepo(),
        webhook_endpoint_repo=InMemoryWebhookEndpointRepo(),
        policy_registry=PolicyTypeRegistry(),
        workflow_ops=StubWorkflowOps(),
        workflow_index=InMemoryWorkflowIndex(),
    )
    return create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=runtime,
        manifests=(),
    )


def _sample_path_params(path: str) -> dict[str, str]:
    params: dict[str, str] = {}
    for segment in path.split("/"):
        if segment.startswith("{") and segment.endswith("}"):
            name = segment[1:-1]
            params[name] = "sample-id-001"
    return params


@pytest.mark.unit
def test_openapi_protected_routes_fail_closed_without_auth() -> None:
    harness = OidcTestHarness()
    app = _build_contract_app(harness=harness)
    schema = schemathesis.openapi.from_asgi("/openapi.json", app)
    checked = 0
    violations: list[str] = []

    for result in schema.get_all_operations():
        assert isinstance(result, Ok), f"Invalid OpenAPI operation schema: {result}"
        op = result.ok()
        if op.path in _PUBLIC_PATHS:
            continue
        checked += 1
        case = op.Case(path_parameters=_sample_path_params(op.path))
        resp = case.call()
        if resp.status_code not in {401, 403, 405}:
            violations.append(
                f"{op.method.upper()} {op.path} returned HTTP {resp.status_code} without credentials"
            )

    assert checked >= 20
    assert not violations, "Unauthenticated fail-closed violations:\n" + "\n".join(violations)


@pytest.mark.unit
def test_openapi_protected_routes_fail_closed_when_authz_unwired() -> None:
    app = _build_contract_app(harness=None)
    schema = schemathesis.openapi.from_asgi("/openapi.json", app)
    violations: list[str] = []
    checked = 0

    for result in schema.get_all_operations():
        assert isinstance(result, Ok), f"Invalid OpenAPI operation schema: {result}"
        op = result.ok()
        if op.path in _PUBLIC_PATHS or op.method.upper() != "GET":
            continue
        checked += 1
        case = op.Case(
            path_parameters=_sample_path_params(op.path),
            headers={"Authorization": "Bearer any-token"},
        )
        resp = case.call()
        if resp.status_code != 503:
            violations.append(
                f"GET {op.path} returned HTTP {resp.status_code} (expected 503 when authz unwired)"
            )

    assert checked >= 10
    assert not violations, "Unwired authz fail-closed violations:\n" + "\n".join(violations)


@pytest.mark.unit
def test_openapi_get_routes_conform_to_schema_across_roles() -> None:
    harness = OidcTestHarness()
    app = _build_contract_app(harness=harness)
    schema = schemathesis.openapi.from_asgi("/openapi.json", app)
    role_subjects: Sequence[str] = ("usr_viewer", "usr_operator", "usr_auditor", "usr_no_roles")
    checked = 0
    schema_validated = 0
    violations: list[str] = []

    for result in schema.get_all_operations():
        assert isinstance(result, Ok), f"Invalid OpenAPI operation schema: {result}"
        op = result.ok()
        if op.method.upper() != "GET" or op.path in _PUBLIC_PATHS:
            continue
        for subject in role_subjects:
            token = harness.mint_token(subject)
            case = op.Case(
                path_parameters=_sample_path_params(op.path),
                headers={"Authorization": f"Bearer {token}"},
            )
            resp = case.call()
            checked += 1
            if resp.status_code == 500:
                violations.append(f"GET {op.path} ({subject}) returned unhandled HTTP 500")
                continue
            if 200 <= resp.status_code < 300:
                case.validate_response(resp)
                schema_validated += 1

    assert checked >= 40
    assert schema_validated >= 10
    assert not violations, "OpenAPI GET schema/500 violations:\n" + "\n".join(violations)


def _fuzz_get_operation[T](
    target_path: str,
    strategy: st.SearchStrategy[T],
    *,
    token: str,
) -> None:
    @settings(
        derandomize=True,
        deadline=None,
        max_examples=4,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much],
    )
    @given(case=strategy)
    def _run_fuzzed_case(case: T) -> None:
        assert isinstance(case, schemathesis.Case)
        resp = case.call(headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code != 500, (
            f"GET {target_path} returned HTTP 500 on fuzzed query={case.query!r}"
        )
        if 200 <= resp.status_code < 300:
            case.validate_response(resp)

    _run_fuzzed_case()


@pytest.mark.unit
def test_openapi_get_routes_resist_schemathesis_query_fuzzing() -> None:
    harness = OidcTestHarness()
    app = _build_contract_app(harness=harness)
    schema = schemathesis.openapi.from_asgi("/openapi.json", app)
    token = harness.mint_token("usr_operator")
    fuzzed_ops = 0

    for result in schema.get_all_operations():
        assert isinstance(result, Ok)
        op = result.ok()
        if op.method.upper() != "GET" or op.path in _PUBLIC_PATHS:
            continue
        _fuzz_get_operation(op.path, op.as_strategy(), token=token)
        fuzzed_ops += 1

    assert fuzzed_ops >= 15
