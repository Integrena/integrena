"""Immutable Open-Closed registry mapping broker URI schemes to BrokerConnectionBuilderPort."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType

from pubsub.connection_factory._builders import (
    BrokerConnectionBuilderPort,
    KafkaConnectionBuilder,
)
from seedwork import DomainError, Result, ValidationError


class BrokerConnectionBuilderRegistry:
    """Immutable Open-Closed registry mapping broker URI schemes to BrokerConnectionBuilderPort."""

    def __init__(self, builders: Sequence[BrokerConnectionBuilderPort]) -> None:
        resolved: dict[str, BrokerConnectionBuilderPort] = {}
        for builder in builders:
            scheme = builder.scheme.strip().lower()
            if not scheme:
                raise ValueError("BrokerConnectionBuilderPort.scheme must be non-empty")
            if scheme in resolved:
                raise ValueError(f"Duplicate broker connection builder for scheme '{scheme}'")
            resolved[scheme] = builder
        self._builders: Mapping[str, BrokerConnectionBuilderPort] = MappingProxyType(resolved)

    @classmethod
    def with_defaults(
        cls,
        extra_builders: Sequence[BrokerConnectionBuilderPort] = (),
    ) -> BrokerConnectionBuilderRegistry:
        """Build a registry preloaded with Kafka plus any additional AMQP/MQTT/JMS builders."""
        return cls((KafkaConnectionBuilder(), *extra_builders))

    @property
    def supported_schemes(self) -> tuple[str, ...]:
        return tuple(sorted(self._builders.keys()))

    def with_builder(
        self,
        builder: BrokerConnectionBuilderPort,
    ) -> BrokerConnectionBuilderRegistry:
        """Return a new immutable registry extended with one additional broker builder."""
        return BrokerConnectionBuilderRegistry((*self._builders.values(), builder))

    def resolve(self, scheme: str) -> Result[BrokerConnectionBuilderPort, DomainError]:
        clean = scheme.strip().lower()
        builder = self._builders.get(clean)
        if builder is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=f"No broker connection builder registered for scheme '{clean}'.",
                    remediation_hint=(
                        f"Register a BrokerConnectionBuilderPort for '{clean}' in "
                        "BrokerConnectionBuilderRegistry."
                    ),
                )
            )
        return Result.ok(builder)
