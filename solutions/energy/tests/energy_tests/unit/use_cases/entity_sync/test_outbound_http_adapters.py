"""Contract unit tests for OCP HttpConsumerOutboundAdapter wire protocol & error isolation."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass

import pytest

from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    ConsumerTargetAppSlug,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
)
from energy.use_cases.entity_sync.outbound_adapters import build_consumer_outbound_adapters
from entity_map import GemOperation, compute_route_projected_hash
from http_client import HttpResponseSnapshot
from seedwork import DomainError, ErrorCategory, JsonDict, Result

from ._fakes import FIXED_NOW


@dataclass(frozen=True)
class _CapturedRequest:
    method: str
    url: str
    headers: dict[str, str]
    json_body: JsonDict | None


class _ScriptedHttpClient:
    """Typed HttpClientPort fake recording real wire requests and returning scripted snapshots."""

    def __init__(self, *, status_code: int = 201, response_body: JsonDict | None = None) -> None:
        self.status_code = status_code
        self.response_body = response_body or {"external_id": "MDM-ACC-55"}
        self.requests: list[_CapturedRequest] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (content, content_factory, params)
        self.requests.append(
            _CapturedRequest(
                method=method,
                url=url,
                headers=dict(headers or {}),
                json_body=dict(json_body) if json_body is not None else None,
            )
        )
        return Result.ok(
            HttpResponseSnapshot(
                status_code=self.status_code,
                headers={"content-type": "application/json"},
                body_bytes=json.dumps(self.response_body).encode("utf-8"),
                url=url,
                attempts=1,
            )
        )


def _intent(op: GemOperation, target_ext_id: str | None = None) -> EntitySyncOutboundIntent:
    fields: JsonDict = {"account_number": "CA-55", "full_name": "Kiran Patel"}
    return EntitySyncOutboundIntent.create(
        route_id="ig_esr_mdm",
        group_id="ig_grp_55",
        entity_type=EnergyEntity.CONSUMER.value,
        operation=op,
        source_connection_id="ig_con_sap",
        target_connection_id="ig_con_mdm",
        target_app_slug=ConsumerTargetAppSlug.ORACLE_MDM.value,
        target_external_entity="Account",
        target_external_id=target_ext_id,
        canonical_fields=fields,
        projected_hash=compute_route_projected_hash(fields),
        origin_trace_id="ig_trc_http_55",
        source_updated_at_utc=FIXED_NOW,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_http_adapter_dispatches_post_patch_delete_with_trace_headers() -> None:
    http = _ScriptedHttpClient(status_code=201, response_body={"account_id": "MDM-ACC-55"})
    adapter = build_consumer_outbound_adapters(http)[ConsumerTargetAppSlug.ORACLE_MDM.value]

    post_res = await adapter.dispatch_consumer(
        base_url="https://mdm.local/",
        intent=_intent(GemOperation.CREATE),
        auth_headers={"Authorization": "Bearer tok"},
    )
    assert post_res.is_ok
    assert post_res.unwrap().external_id == "MDM-ACC-55"
    assert http.requests[0].method == "POST"
    assert http.requests[0].url == "https://mdm.local/api/v1/accounts"
    assert http.requests[0].headers["X-Integrena-Origin-Trace-Id"] == "ig_trc_http_55"
    assert http.requests[0].headers["Idempotency-Key"].startswith("ig_sync:")
    assert http.requests[0].headers["Authorization"] == "Bearer tok"

    http.status_code = 200
    patch_res = await adapter.dispatch_consumer(
        base_url="https://mdm.local",
        intent=_intent(GemOperation.UPDATE, target_ext_id="MDM-ACC-55"),
        auth_headers=None,
    )
    assert patch_res.is_ok
    assert http.requests[1].method == "PATCH"
    assert http.requests[1].url == "https://mdm.local/api/v1/accounts/MDM-ACC-55"

    del_res = await adapter.dispatch_consumer(
        base_url="https://mdm.local",
        intent=_intent(GemOperation.DELETE, target_ext_id="MDM-ACC-55"),
        auth_headers=None,
    )
    assert del_res.is_ok
    assert http.requests[2].method == "DELETE"
    assert http.requests[2].url == "https://mdm.local/api/v1/accounts/MDM-ACC-55"
    assert http.requests[2].json_body is None


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [401, 403])
async def test_http_adapter_isolates_upstream_401_403_as_upstream_failure(status_code: int) -> None:
    http = _ScriptedHttpClient(status_code=status_code, response_body={"error": "unauthorized"})
    adapter = build_consumer_outbound_adapters(http)[ConsumerTargetAppSlug.ORACLE_MDM.value]

    res = await adapter.dispatch_consumer(
        base_url="https://mdm.local",
        intent=_intent(GemOperation.CREATE),
        auth_headers=None,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.UPSTREAM_FAILURE
    assert err.code == EntitySyncErrorCode.UPSTREAM_TARGET_AUTH_REJECTED.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_http_adapter_surfaces_upstream_503_with_remediation_hint() -> None:
    http = _ScriptedHttpClient(status_code=503, response_body={"error": "service unavailable"})
    adapter = build_consumer_outbound_adapters(http)[ConsumerTargetAppSlug.ORACLE_MDM.value]

    res = await adapter.dispatch_consumer(
        base_url="https://mdm.local",
        intent=_intent(GemOperation.CREATE),
        auth_headers=None,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.UPSTREAM_FAILURE
    assert err.code == "UPSTREAM_HTTP_503"
    assert err.remediation_hint
