"""Manifest for the passive inbound Webhook Gateway connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
    SyncMode,
)
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveryStrategy,
    OnboardingCapabilityProfile,
)
from connectors.contracts import ConnectorKind, ConnectorManifest

MANIFEST = ConnectorManifest(
    kind=ConnectorKind.PROTOCOL,
    catalog_item=ConnectorCatalogItemDto(
        vendor="webhook",
        name="Webhook Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.WEBHOOK,
        description=(
            "Passive inbound HTTP ingress gateway receiving multiplexed data pushes "
            "and command workflow triggers."
        ),
        default_auth_type=ConnectionAuthType.HMAC,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_webhook_ingress=True,
            supported_sync_modes=(SyncMode.WEBHOOK,),
        ),
        sample_endpoint_url="https://api.partner.internal/api/v1/ingress/partner",
    ),
    supports_egress_queue=False,
)

__all__ = ["MANIFEST"]
