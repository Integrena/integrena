"""Composable capability contracts and discovery strategies for external connections."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType

from connections.domain import ConnectionProtocol, SyncMode


class DiscoveryStrategy(StrEnum):
    """Single source of truth for how a connector surfaces syncable entities."""

    GENERIC_REST = "generic_rest"
    ODATA = "odata"
    SOAP = "soap"
    OPENAPI = "openapi"
    CURATED_CATALOG = "curated_catalog"
    NONE = "none"


class DiscoverySource(StrEnum):
    """Provenance returned by entity discovery operations."""

    LIVE_METADATA = "LIVE_METADATA"
    CURATED_CATALOG = "CURATED_CATALOG"


class ResourceInspectionKind(StrEnum):
    """Native onboarding and inspection tabs rendered by the Connections UI."""

    ENTITIES = "ENTITIES"
    WEBHOOKS = "WEBHOOKS"
    TOPICS = "TOPICS"
    PATHS = "PATHS"


class WebhookSampleMatchStatus(StrEnum):
    """Route match outcome on a captured inbound webhook sample."""

    MATCHED = "MATCHED"
    UNROUTED = "UNROUTED"


@dataclass(frozen=True, slots=True)
class OnboardingCapabilityProfile:
    """Composable onboarding capabilities declared by every ConnectorManifest."""

    discovery_strategy: DiscoveryStrategy = DiscoveryStrategy.GENERIC_REST
    supports_webhook_ingress: bool = False
    supports_topic_inspection: bool = False
    supports_path_inspection: bool = False
    supports_outbound_delivery: bool = False
    supported_sync_modes: tuple[SyncMode, ...] = (
        SyncMode.SCHEDULED,
        SyncMode.WEBHOOK,
        SyncMode.MANUAL,
    )

    @property
    def supports_entity_discovery(self) -> bool:
        return self.discovery_strategy is not DiscoveryStrategy.NONE

    @property
    def inspection_tabs(self) -> tuple[ResourceInspectionKind, ...]:
        tabs: list[ResourceInspectionKind] = []
        if self.supports_entity_discovery:
            tabs.append(ResourceInspectionKind.ENTITIES)
        if self.supports_webhook_ingress:
            tabs.append(ResourceInspectionKind.WEBHOOKS)
        if self.supports_topic_inspection:
            tabs.append(ResourceInspectionKind.TOPICS)
        if self.supports_path_inspection:
            tabs.append(ResourceInspectionKind.PATHS)
        return tuple(tabs)


_DEFAULT_REST_CAPABILITIES = OnboardingCapabilityProfile(
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_webhook_ingress=True,
    supports_topic_inspection=False,
    supports_path_inspection=False,
    supports_outbound_delivery=True,
    supported_sync_modes=(SyncMode.SCHEDULED, SyncMode.WEBHOOK, SyncMode.MANUAL),
)

_DEFAULT_CAPABILITIES_BY_PROTOCOL: MappingProxyType[
    ConnectionProtocol, OnboardingCapabilityProfile
] = MappingProxyType(
    {
        ConnectionProtocol.KAFKA: OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_webhook_ingress=False,
            supports_topic_inspection=True,
            supports_path_inspection=False,
            supports_outbound_delivery=True,
            supported_sync_modes=(),
        ),
        ConnectionProtocol.SFTP: OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_webhook_ingress=False,
            supports_topic_inspection=False,
            supports_path_inspection=True,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED,),
        ),
        ConnectionProtocol.WEBHOOK: OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.NONE,
            supports_webhook_ingress=True,
            supports_topic_inspection=False,
            supports_path_inspection=False,
            supports_outbound_delivery=False,
            supported_sync_modes=(SyncMode.WEBHOOK,),
        ),
        ConnectionProtocol.SOAP: OnboardingCapabilityProfile(
            discovery_strategy=DiscoveryStrategy.SOAP,
            supports_webhook_ingress=True,
            supports_topic_inspection=False,
            supports_path_inspection=False,
            supports_outbound_delivery=True,
            supported_sync_modes=(SyncMode.SCHEDULED, SyncMode.WEBHOOK, SyncMode.MANUAL),
        ),
        ConnectionProtocol.REST: _DEFAULT_REST_CAPABILITIES,
    }
)


def default_capabilities_for_protocol(protocol: ConnectionProtocol) -> OnboardingCapabilityProfile:
    """Return canonical protocol-level capability defaults for unregistered custom vendors."""
    return _DEFAULT_CAPABILITIES_BY_PROTOCOL.get(protocol, _DEFAULT_REST_CAPABILITIES)


__all__ = [
    "DiscoverySource",
    "DiscoveryStrategy",
    "OnboardingCapabilityProfile",
    "ResourceInspectionKind",
    "WebhookSampleMatchStatus",
    "default_capabilities_for_protocol",
]
