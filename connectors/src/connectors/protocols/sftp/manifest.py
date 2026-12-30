"""Manifest for the SFTP File Gateway connector."""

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
from seedwork import CallableRef

MANIFEST = ConnectorManifest(
    kind=ConnectorKind.PROTOCOL,
    catalog_item=ConnectorCatalogItemDto(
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
        sample_endpoint_url="sftp://files.partner.internal:22/drops",
    ),
    supports_egress_queue=True,
    client_factory_ref=CallableRef("connectors.protocols.sftp.client", "build_client"),
)

__all__ = ["MANIFEST"]
