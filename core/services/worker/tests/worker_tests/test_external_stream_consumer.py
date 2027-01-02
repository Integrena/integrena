"""Unit tests for external inbound broker stream consumer wiring and --connection CLI flag."""

from __future__ import annotations

import ipaddress
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from config import TenancyMode
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from pubsub import (
    BatchConsumerPort,
    BatchDisposition,
    BatchMessageHandler,
    BrokerConnectionBuilderPort,
    BrokerConnectionBuilderRegistry,
    BrokerConnectionProfile,
    ConnectionBrokerPool,
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    ReceivedMessage,
    SchemaValidatorPort,
)
from runtime import StreamTriggerSpec
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, Result
from temporal import StreamDispatchMode, WorkflowTaskQueue
from worker.broker_profile import build_external_stream_consumer
from worker.cli import WorkerCliOptions, WorkerMode, parse_worker_cli_args
from worker.stream_specs import resolve_stream_specs, validate_stream_connection_tenancy


class _StaticResolver:
    def __init__(self, ips: tuple[IpAddress, ...]) -> None:
        self._ips = ips

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        _ = hostname
        return self._ips


class _StubKafkaBuilder(BrokerConnectionBuilderPort):
    def __init__(self, bus: InMemoryEventBus) -> None:
        self._bus = bus
        self.calls: list[tuple[BrokerConnectionProfile, str, str]] = []

    @property
    def scheme(self) -> str:
        return "kafka"

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]:
        _ = (profile, schema_validator, oauth_token_provider)
        return Result.ok(InMemoryMessagePublisher(self._bus))

    def build_consumer(
        self,
        profile: BrokerConnectionProfile,
        *,
        source_uri: str,
        group_id: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        dlq_destination_uri: str | None = None,
        max_batch_size: int = 1000,
        max_batch_wait_ms: int = 200,
        max_batch_bytes: int | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[BatchConsumerPort, DomainError]:
        _ = (max_batch_wait_ms, max_batch_bytes, oauth_token_provider)
        self.calls.append((profile, source_uri, group_id))
        return Result.ok(
            InMemoryBatchConsumer(
                self._bus,
                source_uri=source_uri,
                group_id=group_id,
                handler=handler,
                dlq_publisher=dlq_publisher,
                dlq_destination_uri=dlq_destination_uri,
                max_batch_size=max_batch_size,
                allowed_scheme="kafka",
            )
        )


class _InMemoryConnectionRepo:
    def __init__(self, specs: tuple[ConnectionSpec, ...]) -> None:
        self._by_slug = {s.slug: s for s in specs}

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return self._by_slug.get(slug)


def _kafka_connection(
    *,
    slug: str = "ext-hes-kafka",
    status: ConnectionStatus = ConnectionStatus.ACTIVE,
    protocol: ConnectionProtocol = ConnectionProtocol.KAFKA,
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE,
    endpoint_url: str = "kafka.utility.example:9093",
) -> ConnectionSpec:
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    return ConnectionSpec(
        id="ig_conn_ext_01",
        slug=slug,
        name="External HES Kafka",
        category="HES",
        vendor="itron",
        protocol=protocol,
        endpoint_url=endpoint_url,
        auth_type=auth_type,
        status=status,
        created_at_utc=now,
        updated_at_utc=now,
    )


async def _ack_handler(batch: Sequence[ReceivedMessage]) -> BatchDisposition:
    _ = batch
    return BatchDisposition.ack_all()


@pytest.mark.unit
def test_parse_stream_cli_accepts_connection_flag() -> None:
    opts = parse_worker_cli_args(
        ["stream", "--trigger", "last_gasp", "--connection", "EXT-HES-KAFKA"],
        environ={},
    )
    assert opts.mode is WorkerMode.STREAM
    assert opts.stream_connection_slug == "ext-hes-kafka"


@pytest.mark.unit
def test_parse_stream_cli_reads_connection_env_default() -> None:
    opts = parse_worker_cli_args(
        ["stream"],
        environ={"INTEGRENA_STREAM_CONNECTION": "ext-hes-kafka"},
    )
    assert opts.stream_connection_slug == "ext-hes-kafka"


@pytest.mark.unit
async def test_build_external_stream_consumer_routes_through_broker_pool() -> None:
    bus = InMemoryEventBus()
    builder = _StubKafkaBuilder(bus)
    pool = ConnectionBrokerPool(
        builder_registry=BrokerConnectionBuilderRegistry((builder,)),
        ssrf_policy=SsrfPolicy(allow_private_ips=False),
        host_resolver=_StaticResolver((ipaddress.ip_address("93.184.216.34"),)),
    )
    repo = _InMemoryConnectionRepo((_kafka_connection(),))

    res = await build_external_stream_consumer(
        connection_slug="EXT-HES-KAFKA",
        topic="ami.events.last-gasp.v1",
        group_id="cell-ext-gasp",
        handler=_ack_handler,
        connection_repo=repo,
        broker_pool=pool,
        secret_provider=None,
        oauth2_token_manager=None,
        mtls_dir=None,
        allow_plaintext_brokers=True,
        dlq_publisher=None,
        dlq_destination_uri="kafka://ami.events.last-gasp.v1.dlq",
        max_batch_size=500,
        max_batch_wait_ms=100,
    )
    assert res.is_ok
    _, source_uri = res.unwrap()
    assert source_uri == "kafka://ami.events.last-gasp.v1"
    assert len(builder.calls) == 1
    assert builder.calls[0][0].connection_id == "ig_conn_ext_01"
    assert builder.calls[0][2] == "cell-ext-gasp"
    await pool.aclose()


@pytest.mark.unit
async def test_build_external_stream_consumer_fails_closed_on_missing_connection() -> None:
    bus = InMemoryEventBus()
    pool = ConnectionBrokerPool(
        builder_registry=BrokerConnectionBuilderRegistry((_StubKafkaBuilder(bus),)),
    )
    res = await build_external_stream_consumer(
        connection_slug="missing-broker",
        topic="ami.events.last-gasp.v1",
        group_id="cell-ext-gasp",
        handler=_ack_handler,
        connection_repo=_InMemoryConnectionRepo(()),
        broker_pool=pool,
        secret_provider=None,
        oauth2_token_manager=None,
        mtls_dir=None,
        allow_plaintext_brokers=True,
        dlq_publisher=None,
        dlq_destination_uri=None,
        max_batch_size=500,
        max_batch_wait_ms=100,
    )
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_CONNECTION_NOT_FOUND"
    await pool.aclose()


@pytest.mark.unit
async def test_build_external_stream_consumer_fails_closed_on_ssrf_violation() -> None:
    bus = InMemoryEventBus()
    pool = ConnectionBrokerPool(
        builder_registry=BrokerConnectionBuilderRegistry((_StubKafkaBuilder(bus),)),
        ssrf_policy=SsrfPolicy(allow_private_ips=False),
        host_resolver=_StaticResolver((ipaddress.ip_address("169.254.169.254"),)),
    )
    res = await build_external_stream_consumer(
        connection_slug="ext-hes-kafka",
        topic="ami.events.last-gasp.v1",
        group_id="cell-ext-gasp",
        handler=_ack_handler,
        connection_repo=_InMemoryConnectionRepo((_kafka_connection(),)),
        broker_pool=pool,
        secret_provider=None,
        oauth2_token_manager=None,
        mtls_dir=None,
        allow_plaintext_brokers=True,
        dlq_publisher=None,
        dlq_destination_uri=None,
        max_batch_size=500,
        max_batch_wait_ms=100,
    )
    assert res.is_err
    assert res.unwrap_err().code == "SSRF_BLOCKED"
    await pool.aclose()


def _sample_trigger(name: str, topic: str) -> StreamTriggerSpec:
    return StreamTriggerSpec(
        trigger_name=name,
        topic=topic,
        consumer_group=f"cg-{name}",
        workflow_type_name="SampleWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )


@pytest.mark.unit
def test_resolve_stream_specs_rejects_connection_override_across_multiple_triggers() -> None:
    triggers = {
        "alpha": _sample_trigger("alpha", "ami.alpha.v1"),
        "beta": _sample_trigger("beta", "ami.beta.v1"),
    }
    opts = WorkerCliOptions(
        mode=WorkerMode.STREAM,
        stream_connection_slug="ext-hes-kafka",
    )
    with pytest.raises(ValueError, match="--connection overrides require --trigger"):
        resolve_stream_specs(opts, stream_triggers=triggers)


@pytest.mark.unit
def test_validate_stream_connection_tenancy_fails_closed_in_multi_tenant_mode() -> None:
    opts = WorkerCliOptions(
        mode=WorkerMode.STREAM,
        stream_trigger="alpha",
        stream_connection_slug="ext-hes-kafka",
    )
    validate_stream_connection_tenancy(opts, TenancyMode.DEDICATED)
    with pytest.raises(ValueError, match="MULTI_TENANT"):
        validate_stream_connection_tenancy(opts, TenancyMode.MULTI_TENANT)
