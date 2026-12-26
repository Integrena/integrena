"""Unit tests for batch-only (Kafka-free / T0) worker configuration and fail-closed publishing."""

from __future__ import annotations

import pytest

from config import RuntimeSettings
from pubsub import ConnectionBrokerPool
from seedwork import ValidationError
from worker import runner as worker_main
from worker.cli import WorkerCliOptions, WorkerMode
from worker.dependencies import ConnectionBackedCommandMessagePublisher
from worker.pubsub_publisher import DEFAULT_BROKER_UNCONFIGURED_CODE
from worker.stream_runner import run_stream_worker

_PROD_BATCH_ONLY_ENV: dict[str, str] = {
    "INTEGRENA_ENV": "prod",
    "INTEGRENA_INSTANCE_ID": "rural-coop-t0",
    "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://app@pg.internal:5432/integrena",
    "INTEGRENA_TEMPORAL_ADDRESS": "temporal.internal:7233",
    "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://storage.internal:9000",
    "INTEGRENA_OBJECT_STORE_BUCKET": "coop-integrena-prod",
    "INTEGRENA_OIDC_ISSUER_URL": "https://idp.internal/realms/integrena",
    "INTEGRENA_OIDC_JWKS_URI": "https://idp.internal/certs",
    "INTEGRENA_OIDC_AUDIENCE": "integrena-api",
    "INTEGRENA_SECRETS_DIR": "/var/run/integrena/secrets",
    "INTEGRENA_ENABLED_MODULES": "energy",
}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_command_publisher_fails_closed_when_default_kafka_unconfigured() -> None:
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=None,
        broker_pool=ConnectionBrokerPool(),
    )
    res = await publisher.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b'{"ok":true}',
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == DEFAULT_BROKER_UNCONFIGURED_CODE
    assert "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS" in (err.remediation_hint or "")
    await publisher.aclose()


@pytest.mark.unit
def test_temporal_all_tier_check_config_passes_without_kafka_in_prod() -> None:
    rc = worker_main.main(
        ["temporal", "--tier", "all", "--check-config"],
        environ=_PROD_BATCH_ONLY_ENV,
    )
    assert rc == 0


@pytest.mark.unit
def test_stream_worker_check_config_fails_fast_without_kafka() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_KAFKA_BOOTSTRAP_SERVERS"):
        worker_main.main(
            ["stream", "--check-config"],
            environ=_PROD_BATCH_ONLY_ENV,
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_worker_fails_fast_without_kafka() -> None:
    settings = RuntimeSettings.from_env(_PROD_BATCH_ONLY_ENV)
    with pytest.raises(ValueError, match="INTEGRENA_KAFKA_BOOTSTRAP_SERVERS"):
        await run_stream_worker(
            settings,
            WorkerCliOptions(mode=WorkerMode.STREAM),
        )
