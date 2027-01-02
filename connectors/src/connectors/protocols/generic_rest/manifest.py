"""Declarative manifest for the generic HTTP / REST API connector."""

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
from connectors.contracts import (
    ConnectorKind,
    ConnectorManifest,
    DeclarativeHttpSpec,
    HttpActionSpec,
)

MANIFEST = ConnectorManifest(
    kind=ConnectorKind.PROTOCOL,
    catalog_item=ConnectorCatalogItemDto(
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
        sample_endpoint_url="https://api.partner.internal",
    ),
    supports_egress_queue=True,
    declarative_http=DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health", method="GET"),
        default_entity_path_template="/discovery/entities/{entity_name}",
    ),
)

__all__ = ["MANIFEST"]
