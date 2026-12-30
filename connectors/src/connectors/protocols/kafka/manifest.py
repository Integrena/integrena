"""Manifest for the Apache Kafka / Redpanda streaming broker connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveryStrategy,
    OnboardingCapabilityProfile,
)
from connectors.contracts import ConnectorKind, ConnectorManifest
from seedwork import CallableRef

MANIFEST = ConnectorManifest(
    kind=ConnectorKind.PROTOCOL,
    catalog_item=ConnectorCatalogItemDto(
        vendor="kafka",
        name="Apache Kafka / Redpanda",
        category=PlatformConnectionCategory.MESSAGING,
        protocol=ConnectionProtocol.KAFKA,
        description=(
            "Distributed event streaming broker for high-throughput telemetry and async command buses."
        ),
        default_auth_type=ConnectionAuthType.NONE,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_topic_inspection=True,
            supports_outbound_delivery=True,
            supported_sync_modes=(),
        ),
        sample_endpoint_url="redpanda:9092",
    ),
    supports_egress_queue=True,
    client_factory_ref=CallableRef("connectors.protocols.kafka.client", "build_client"),
)

__all__ = ["MANIFEST"]
