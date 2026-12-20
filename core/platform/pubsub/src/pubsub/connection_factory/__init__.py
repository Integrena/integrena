"""Connection-driven multi-broker factory, builder registry, and ref-counted publisher pool."""

from pubsub.connection_factory._builders import (
    BrokerAuthMode,
    BrokerConnectionBuilderPort,
    BrokerConnectionProfile,
    KafkaConnectionBuilder,
)
from pubsub.connection_factory._pool import ConnectionBrokerPool
from pubsub.connection_factory._registry import BrokerConnectionBuilderRegistry
from pubsub.connection_factory._ssrf import validate_broker_endpoints_ssrf

__all__ = [
    "BrokerAuthMode",
    "BrokerConnectionBuilderPort",
    "BrokerConnectionBuilderRegistry",
    "BrokerConnectionProfile",
    "ConnectionBrokerPool",
    "KafkaConnectionBuilder",
    "validate_broker_endpoints_ssrf",
]
