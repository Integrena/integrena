"""Default industry-agnostic platform protocol connectors for Connections Hub."""

from __future__ import annotations

from connections.capabilities import DiscoveryStrategy, OnboardingCapabilityProfile
from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
    SyncMode,
)
from connections.manifests import ConnectorCatalogItemDto

PLATFORM_CONNECTOR_CATALOG: tuple[ConnectorCatalogItemDto, ...] = (
    ConnectorCatalogItemDto(
        vendor="generic_rest",
        name="HTTP / REST API",
        category=PlatformConnectionCategory.GENERIC,
        protocol=ConnectionProtocol.REST,
        description=(
            "Connect any enterprise or partner system via REST API and live entity discovery."
        ),
        default_auth_type=ConnectionAuthType.API_KEY,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.GENERIC_REST,
            supports_webhook_ingress=True,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED, SyncMode.WEBHOOK, SyncMode.MANUAL),
        ),
        sample_endpoint_url="https://api.cell.internal",
    ),
    ConnectorCatalogItemDto(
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
    ConnectorCatalogItemDto(
        vendor="sftp",
        name="SFTP File Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.SFTP,
        description=(
            "Secure SSH File Transfer Protocol gateway for scheduled batch file drops and extracts."
        ),
        default_auth_type=ConnectionAuthType.BASIC,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_path_inspection=True,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED,),
        ),
        sample_endpoint_url="sftp://files.cell.internal:22/drops",
    ),
    ConnectorCatalogItemDto(
        vendor="webhook",
        name="Webhook Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.WEBHOOK,
        description=(
            "Passive inbound HTTP ingress gateway receiving multiplexed DATA sync pushes "
            "and COMMAND workflow triggers."
        ),
        default_auth_type=ConnectionAuthType.HMAC,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_webhook_ingress=True,
            supported_sync_modes=(SyncMode.WEBHOOK,),
        ),
        sample_endpoint_url="https://api.cell.internal/api/v1/ingress/partner",
    ),
)

__all__ = ["PLATFORM_CONNECTOR_CATALOG"]
