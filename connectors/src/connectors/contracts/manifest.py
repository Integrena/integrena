"""Lightweight API-safe ConnectorManifest contract (zero heavy I/O dependencies)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum

from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveryStrategy,
    OnboardingCapabilityProfile,
)
from connectors.contracts.declarative import ConnectorPropertySchema, DeclarativeHttpSpec
from seedwork import CallableRef


class ConnectorKind(StrEnum):
    """Distinguishes generic transport protocols from external application drivers."""

    PROTOCOL = "PROTOCOL"
    EXTERNAL_APP = "EXTERNAL_APP"


@dataclass(frozen=True)
class ConnectorManifest:
    """Single manifest-first contract owned by every connector in ``connectors/``.

    Invariants:
    - ``catalog_item.capabilities`` is the single source of truth for discovery strategy
      and native onboarding capabilities (zero duplicated booleans or parallel enums).
    - If ``discovery_strategy`` is ``CURATED_CATALOG``, ``catalog_item.fallback_entities``
      MUST be non-empty so operators never receive a silent empty catalog.
    - All ``catalog_item.fallback_entities`` MUST leave ``canonical_entity_type=None`` so
      connectors stay 100% domain-agnostic (cells/apps map vendor entities via overlays).
    - Heavy worker clients and parsers are referenced lazily via ``CallableRef`` so API
      containers can load the entire catalog without importing worker SDKs.
    """

    catalog_item: ConnectorCatalogItemDto
    kind: ConnectorKind = ConnectorKind.EXTERNAL_APP
    supports_egress_queue: bool = False
    default_max_rps: float | None = None
    property_schema: ConnectorPropertySchema | None = None
    declarative_http: DeclarativeHttpSpec | None = None
    client_factory_ref: CallableRef | None = None
    parser_factory_ref: CallableRef | None = None

    def __post_init__(self) -> None:
        if not self.catalog_item.vendor.strip():
            raise ValueError("ConnectorManifest.catalog_item.vendor must be non-empty.")
        if self.default_max_rps is not None and (
            isinstance(self.default_max_rps, bool)
            or not math.isfinite(self.default_max_rps)
            or self.default_max_rps <= 0.0
        ):
            raise ValueError("ConnectorManifest.default_max_rps must be a positive finite float.")
        if (
            self.catalog_item.capabilities.discovery_strategy is DiscoveryStrategy.CURATED_CATALOG
            and not self.catalog_item.fallback_entities
        ):
            raise ValueError(
                f"Connector '{self.catalog_item.vendor}' uses CURATED_CATALOG discovery "
                "and must declare at least one entity in catalog_item.fallback_entities."
            )
        for entity in self.catalog_item.fallback_entities:
            if entity.canonical_entity_type is not None:
                raise ValueError(
                    f"Connector '{self.catalog_item.vendor}' fallback entity '{entity.name}' "
                    "must declare canonical_entity_type=None; vertical modules supply mappings."
                )

    @property
    def vendor(self) -> str:
        return self.catalog_item.vendor

    @property
    def capabilities(self) -> OnboardingCapabilityProfile:
        return self.catalog_item.capabilities

    @property
    def discovery_strategy(self) -> DiscoveryStrategy:
        return self.catalog_item.capabilities.discovery_strategy


__all__ = ["ConnectorKind", "ConnectorManifest", "DiscoveryStrategy"]
