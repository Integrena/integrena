"""Unit tests for Open-Closed BrokerConnectionBuilderRegistry extensibility."""

from __future__ import annotations

import ipaddress
from collections.abc import Sequence

import pytest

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
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, Result


class _StaticResolver:
    def __init__(self, ips: tuple[IpAddress, ...]) -> None:
        self._ips = ips

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        _ = hostname
        return self._ips


class _StubAmqpBuilder(BrokerConnectionBuilderPort):
    def __init__(self, bus: InMemoryEventBus) -> None:
        self._bus = bus
        self.built_consumer_uris: list[str] = []

    @property
    def scheme(self) -> str:
        return "amqp"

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
        _ = (profile, max_batch_wait_ms, max_batch_bytes, oauth_token_provider)
        self.built_consumer_uris.append(source_uri)
        return Result.ok(
            InMemoryBatchConsumer(
                self._bus,
                source_uri=source_uri,
                group_id=group_id,
                handler=handler,
                dlq_publisher=dlq_publisher,
                dlq_destination_uri=dlq_destination_uri,
                max_batch_size=max_batch_size,
                allowed_scheme="amqp",
            )
        )


@pytest.mark.unit
def test_broker_builder_registry_supports_open_closed_scheme_extension() -> None:
    bus = InMemoryEventBus()
    base = BrokerConnectionBuilderRegistry.with_defaults()
    assert base.supported_schemes == ("kafka",)

    extended = base.with_builder(_StubAmqpBuilder(bus))
    assert extended.supported_schemes == ("amqp", "kafka")
    assert base.supported_schemes == ("kafka",)
    assert extended.resolve("AMQP").is_ok
    assert extended.resolve("mqtt").unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"


@pytest.mark.unit
def test_broker_builder_registry_rejects_duplicate_scheme() -> None:
    bus = InMemoryEventBus()
    base = BrokerConnectionBuilderRegistry.with_defaults(extra_builders=(_StubAmqpBuilder(bus),))
    with pytest.raises(ValueError, match="Duplicate broker connection builder"):
        base.with_builder(_StubAmqpBuilder(bus))


@pytest.mark.unit
async def test_connection_broker_pool_builds_consumer_via_custom_registry() -> None:
    bus = InMemoryEventBus()
    amqp_builder = _StubAmqpBuilder(bus)
    registry = BrokerConnectionBuilderRegistry.with_defaults(extra_builders=(amqp_builder,))
    pool = ConnectionBrokerPool(
        builder_registry=registry,
        ssrf_policy=SsrfPolicy(allow_private_ips=False),
        host_resolver=_StaticResolver((ipaddress.ip_address("93.184.216.34"),)),
    )
    assert pool.supported_schemes == ("amqp", "kafka")

    async def _handler(batch: Sequence[ReceivedMessage]) -> BatchDisposition:
        _ = batch
        return BatchDisposition.ack_all()

    profile = BrokerConnectionProfile(
        connection_id="ig_conn_amqp_01",
        scheme="amqp",
        endpoints="broker.utility.example:5671",
    )
    res = await pool.build_consumer(
        profile,
        source_uri="amqp://ami.events.v1",
        group_id="cell-stream-01",
        handler=_handler,
    )
    assert res.is_ok
    assert amqp_builder.built_consumer_uris == ["amqp://ami.events.v1"]
    await pool.aclose()


@pytest.mark.unit
def test_connection_broker_pool_rejects_both_builders_registry_args() -> None:
    bus = InMemoryEventBus()
    registry = BrokerConnectionBuilderRegistry.with_defaults()
    with pytest.raises(ValueError, match="Specify either builders or builder_registry"):
        ConnectionBrokerPool(
            builders=(_StubAmqpBuilder(bus),),
            builder_registry=registry,
        )
