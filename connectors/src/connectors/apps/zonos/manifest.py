"""Declarative manifest for Zonos HES REST connector."""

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
        name="EndpointBindings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="Endpoint routing bindings in Zonos HES.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("endpoint_id", "string", False),
            DiscoveredEntityField("protocol", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="IntervalReadings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="High-throughput REST interval telemetry exports from Zonos HES.",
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
        vendor="zonos",
        name="Zonos Head-End System",
        category="HES",
        protocol=ConnectionProtocol.REST,
        description="High-throughput REST HES for fleet interval telemetry and remote commands.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        capabilities=OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.GENERIC_REST,
            supports_webhook_ingress=True,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED, SyncMode.WEBHOOK, SyncMode.MANUAL),
        ),
        sample_endpoint_url="https://zonos.enterprise.internal/api",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    supports_egress_queue=True,
    default_max_rps=40.0,
    client_factory_ref=CallableRef("connectors.apps.zonos.client", "build_client"),
    parser_factory_ref=CallableRef("connectors.apps.zonos.parsers", "build_parser"),
)

__all__ = ["MANIFEST"]
