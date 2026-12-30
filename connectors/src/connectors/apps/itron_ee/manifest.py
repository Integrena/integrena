"""Declarative manifest for Itron Enterprise Edition (IEE) SOAP MDM connector."""

from __future__ import annotations

from connections.domain import ConnectionAuthType, ConnectionProtocol, SyncMode
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    DiscoveryStrategy,
    OnboardingCapabilityProfile,
)
from connectors.contracts import ConnectorManifest
from seedwork import CallableRef

_FALLBACK_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    DiscoveredEntitySchema(
        name="IntervalReadings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="SOAP/XML time-series reading import batches.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("interval_start_utc", "datetime", False),
            DiscoveredEntityField("value", "number", False),
            DiscoveredEntityField("quality_flag", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="itron_ee",
        name="Itron Enterprise Edition (IEE) MDM",
        category="MDM",
        protocol=ConnectionProtocol.SOAP,
        description="SOAP/XML reading import delivery and validation acknowledgments.",
        default_auth_type=ConnectionAuthType.MTLS,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.CURATED_CATALOG,
            supports_webhook_ingress=False,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED,),
        ),
        sample_endpoint_url="https://itron-ee.enterprise.internal/soap",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    supports_egress_queue=True,
    default_max_rps=25.0,
    client_factory_ref=CallableRef("connectors.apps.itron_ee.client", "build_client"),
)

__all__ = ["MANIFEST"]
