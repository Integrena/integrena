"""Focused SRP unit tests for Pure V0 Kafka-first ReceiveIngressWebhookUseCase edge cases."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    SyncMode,
)
from security import HmacSha256Signer
from seedwork import DomainError, Result, TransientError
from storage import ObjectStoragePort
from webhooks import (
    DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
    INLINE_WEBHOOK_KAFKA_MAX_BYTES,
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import (
    FakeSecretProvider,
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemoryWebhookEndpointRepo,
)
from ._ingress_test_fakes import FakeDataWebhookIngress

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_SECRET = "super-secret-hmac-key-0123456789"


class _StubObjectStorage:
    def __init__(self, result: Result[str, DomainError]) -> None:
        self._result = result
        self.spilled_bytes: list[bytes] = []

    async def put_partitioned(self, **kwargs: object) -> Result[str, DomainError]:
        data = kwargs.get("data")
        if isinstance(data, bytes):
            self.spilled_bytes.append(data)
        return self._result


def _signed_cmd(
    body: bytes,
    *,
    endpoint_slug: str = "partner-east",
    tenant_id: str | None = None,
    app_slug: str | None = None,
) -> ReceiveIngressWebhookCommand:
    ts_int = int(_NOW.timestamp())
    sig = (
        HmacSha256Signer()
        .sign(secret=_SECRET.encode(), payload=body, timestamp_unix=ts_int)
        .unwrap()
    )
    return ReceiveIngressWebhookCommand(
        endpoint_slug=endpoint_slug,
        raw_body=body,
        headers={
            "X-Integrena-Signature": sig,
            "X-Integrena-Timestamp": str(ts_int),
            "Authorization": "Bearer secret-must-be-stripped",
        },
        query_params={},
        tenant_id=tenant_id,
        app_slug=app_slug,
    )


def _make_uc(
    *,
    data_ingress: FakeDataWebhookIngress | None = None,
    omit_data_ingress: bool = False,
    object_storage: _StubObjectStorage | None = None,
    entity_sync_mode: SyncMode = SyncMode.WEBHOOK,
    entity_enabled: bool = True,
    bound_connection_id: str | None = None,
    semantic: PayloadSemantic = PayloadSemantic.DATA,
) -> tuple[ReceiveIngressWebhookUseCase, InMemoryRawEventRepo, FakeDataWebhookIngress]:
    conn = ConnectionSpec.create(
        slug="partner-east",
        name="Partner East",
        category="GENERIC",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner.internal",
        now_utc=_NOW,
    ).unwrap()
    entity = replace(
        ConnectionEntityConfig.create(
            connection_id=conn.id,
            source_entity_name="records",
            canonical_entity_type="SAMPLE_RECORD",
            sync_mode=entity_sync_mode,
            schedule_interval="15m" if entity_sync_mode is SyncMode.SCHEDULED else None,
            now_utc=_NOW,
        ).unwrap(),
        is_enabled=entity_enabled,
    )
    ep = WebhookEndpoint.create(
        endpoint_slug="partner-east",
        name="Partner Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="wh_secret_ref",
        bound_connection_id=bound_connection_id,
        now_utc=_NOW,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=semantic,
        dispatch_mode=(
            WebhookDispatchMode.SYNC_ENTITY
            if semantic is PayloadSemantic.DATA
            else WebhookDispatchMode.START_WORKFLOW
        ),
        target_ref=entity.id if semantic is PayloadSemantic.DATA else "sample.CommandWorkflow",
        now_utc=_NOW,
    ).unwrap()
    wh_repo = InMemoryWebhookEndpointRepo()
    wh_repo.endpoints[ep.id] = ep
    wh_repo.routes[route.id] = route
    conn_repo = InMemoryConnectionRepo()
    conn_repo.connections[conn.id] = conn
    conn_repo.entities[entity.id] = entity
    raw_repo = InMemoryRawEventRepo()
    eff_ing = data_ingress if data_ingress is not None else FakeDataWebhookIngress()
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        connection_repo=conn_repo,
        data_webhook_ingress=None if omit_data_ingress else eff_ing,
        object_storage=cast("ObjectStoragePort | None", object_storage),
        secret_provider=FakeSecretProvider({"wh_secret_ref": _SECRET}),
        clock=lambda: _NOW,
    )
    return uc, raw_repo, eff_ing


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_missing_runtime_wiring() -> None:
    uc_unwired = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=None, raw_event_repo=None, clock=lambda: _NOW
    )
    res_unwired = await uc_unwired.execute(
        ReceiveIngressWebhookCommand("partner-east", b"{}", {}, {})
    )
    assert res_unwired.unwrap_err().code == "INGRESS_GATEWAY_UNAVAILABLE"

    uc_missing = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=InMemoryWebhookEndpointRepo(),
        raw_event_repo=InMemoryRawEventRepo(),
        clock=lambda: _NOW,
    )
    res_missing = await uc_missing.execute(
        ReceiveIngressWebhookCommand("missing-slug", b"{}", {}, {})
    )
    assert res_missing.unwrap_err().code == "WEBHOOK_ENDPOINT_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_data_webhook_fails_closed_when_kafka_ingress_unwired_or_unavailable() -> None:
    uc_unwired, raw_repo, _ = _make_uc(omit_data_ingress=True)
    res = await uc_unwired.execute(_signed_cmd(b'{"external_id":"R-1"}'))
    assert res.unwrap_err().code == DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE
    assert raw_repo.events == []

    uc_down, _, _ = _make_uc(
        data_ingress=FakeDataWebhookIngress(
            fail_with=TransientError(
                code=DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
                message="Kafka unreachable",
                retry_after_seconds=2,
                remediation_hint="Retry",
            )
        )
    )
    err = (await uc_down.execute(_signed_cmd(b'{"external_id":"R-1"}'))).unwrap_err()
    assert isinstance(err, TransientError)
    assert err.code == DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE
    assert err.retry_after_seconds == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_data_webhook_rejects_malformed_idor_disabled_entity() -> None:
    uc, _, _ = _make_uc()
    assert (await uc.execute(_signed_cmd(b"{not-json"))).unwrap_err().code == (
        "INVALID_WEBHOOK_PAYLOAD"
    )
    assert (await uc.execute(_signed_cmd(b"123"))).unwrap_err().code == "INVALID_WEBHOOK_PAYLOAD"

    uc_idor, _, _ = _make_uc(bound_connection_id="ig_con_other")
    assert (await uc_idor.execute(_signed_cmd(b'{"external_id":"R-1"}'))).unwrap_err().code == (
        "ROUTE_ENTITY_CONNECTION_MISMATCH"
    )

    uc_pull, _, _ = _make_uc(entity_sync_mode=SyncMode.SCHEDULED)
    assert (await uc_pull.execute(_signed_cmd(b'{"external_id":"R-1"}'))).unwrap_err().code == (
        "WEBHOOK_NOT_ENABLED"
    )

    uc_disabled, _, _ = _make_uc(entity_enabled=False)
    assert (await uc_disabled.execute(_signed_cmd(b'{"external_id":"R-1"}'))).unwrap_err().code == (
        "WEBHOOK_NOT_ENABLED"
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_data_webhook_spills_over_512kib_to_bronze_redacting_auth() -> None:
    uc_small, raw_repo, ingress = _make_uc()
    raw_bytes = b'[{"external_id":"R-1"}]'
    arr_res = await uc_small.execute(
        _signed_cmd(raw_bytes, tenant_id="tenant-a", app_slug="billing")
    )
    assert arr_res.is_ok
    assert arr_res.unwrap().records_accepted == 1
    assert raw_repo.events == []
    env = ingress.envelopes[0]
    assert env.tenant_id == "tenant-a"
    assert env.app_slug == "billing"
    assert env.partition_key.startswith("tenant-a:")
    assert env.payload_sha256 == hashlib.sha256(raw_bytes).hexdigest()
    assert env.decode_inline_raw_bytes().unwrap() == raw_bytes
    assert all(k != "authorization" for k, _ in env.headers)

    large_body = (
        b'{"records":[{"blob":"' + (b"x" * (INLINE_WEBHOOK_KAFKA_MAX_BYTES + 1024)) + b'"}]}'
    )
    large_cmd = _signed_cmd(large_body)
    assert (await uc_small.execute(large_cmd)).unwrap_err().code == (
        "INGRESS_OBJECT_STORAGE_UNAVAILABLE"
    )

    s3_ok = _StubObjectStorage(Result.ok("s3://bronze/ingress/large.json"))
    uc_spilled, _, ingress_spilled = _make_uc(object_storage=s3_ok)
    assert (await uc_spilled.execute(large_cmd)).is_ok
    assert s3_ok.spilled_bytes == [large_body]
    assert ingress_spilled.envelopes[0].bronze_uri == "s3://bronze/ingress/large.json"
    assert ingress_spilled.envelopes[0].raw_body_b64 is None

    uc_spill_fail, _, _ = _make_uc(
        object_storage=_StubObjectStorage(
            Result.fail(
                TransientError(code="S3_WRITE_FAILED", message="Down", remediation_hint="Retry")
            )
        )
    )
    assert (await uc_spill_fail.execute(large_cmd)).unwrap_err().code == "S3_WRITE_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_command_webhook_still_requires_raw_event_repo() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    ep = WebhookEndpoint.create(
        endpoint_slug="partner-east",
        name="Partner Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="wh_secret_ref",
        now_utc=_NOW,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="sample.CommandWorkflow",
        now_utc=_NOW,
    ).unwrap()
    wh_repo.endpoints[ep.id] = ep
    wh_repo.routes[route.id] = route
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=None,
        secret_provider=FakeSecretProvider({"wh_secret_ref": _SECRET}),
        clock=lambda: _NOW,
    )
    assert (await uc.execute(_signed_cmd(b'{"external_batch_id":"B-1"}'))).unwrap_err().code == (
        "INGRESS_GATEWAY_UNAVAILABLE"
    )
