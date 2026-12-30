"""Open-Closed entity metadata discovery strategies (LIVE_METADATA vs CURATED_CATALOG)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from types import MappingProxyType
from typing import Protocol

import structlog

from connections.capabilities import DiscoverySource, DiscoveryStrategy
from connections.discovery.parsing import (
    normalize_base_endpoint_url,
    parse_discovered_entities,
    sanitize_fallback_schemas,
)
from connections.discovery.ports import DiscoveredEntitiesResult
from connections.manifests import EntityDiscoveryCatalogPort
from http_client import (
    HttpClientPort,
    InvalidResponsePayloadError,
    build_http_domain_error,
)
from security import sanitize_url_for_logging
from seedwork import DomainError, Result, ValidationError

logger = structlog.get_logger(__name__)


class EntityMetadataStrategyPort(Protocol):
    """Strategy contract for discovering syncable entities under one DiscoveryStrategy."""

    async def discover(
        self,
        *,
        endpoint_url: str,
        vendor: str,
        headers: Mapping[str, str] | None,
        http_client: HttpClientPort,
        catalog: EntityDiscoveryCatalogPort,
    ) -> Result[DiscoveredEntitiesResult, DomainError]: ...


class CuratedCatalogMetadataStrategy:
    """Zero-hop discovery serving curated connector manifest entities without an HTTP 404 probe."""

    async def discover(
        self,
        *,
        endpoint_url: str,
        vendor: str,
        headers: Mapping[str, str] | None,
        http_client: HttpClientPort,
        catalog: EntityDiscoveryCatalogPort,
    ) -> Result[DiscoveredEntitiesResult, DomainError]:
        _ = (endpoint_url, headers, http_client)
        entities = sanitize_fallback_schemas(catalog.fallback_entities_for_vendor(vendor))
        return Result.ok(
            DiscoveredEntitiesResult(source=DiscoverySource.CURATED_CATALOG, entities=entities)
        )


class LiveHttpMetadataStrategy:
    """Probes live external metadata endpoint, falling back to curated catalog only on 404/405/501."""

    async def discover(
        self,
        *,
        endpoint_url: str,
        vendor: str,
        headers: Mapping[str, str] | None,
        http_client: HttpClientPort,
        catalog: EntityDiscoveryCatalogPort,
    ) -> Result[DiscoveredEntitiesResult, DomainError]:
        base_res = normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        discovery_url = f"{base}/discovery/entities"
        safe_discovery_url = sanitize_url_for_logging(discovery_url)
        res = await http_client.request("GET", discovery_url, headers=headers)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        if 200 <= snap.status_code < 300:
            try:
                decoded = json.loads(snap.text)
            except ValueError:
                decoded = None
            parsed = parse_discovered_entities(decoded, vendor=vendor, catalog=catalog)
            if parsed is not None:
                return Result.ok(
                    DiscoveredEntitiesResult(source=DiscoverySource.LIVE_METADATA, entities=parsed)
                )
            return Result.fail(
                InvalidResponsePayloadError(
                    code="DISCOVERY_INVALID_PAYLOAD",
                    message=(
                        f"Discovery endpoint '{safe_discovery_url}' returned an invalid "
                        "entities payload."
                    ),
                    remediation_hint="Return a JSON object containing an 'entities' list.",
                    target_url=safe_discovery_url,
                )
            )
        if snap.status_code in (404, 405, 501):
            logger.info(
                "entity_discovery_using_vendor_catalog_fallback",
                vendor=vendor,
                discovery_url=safe_discovery_url,
                status_code=snap.status_code,
            )
            return Result.ok(
                DiscoveredEntitiesResult(
                    source=DiscoverySource.CURATED_CATALOG,
                    entities=sanitize_fallback_schemas(
                        catalog.fallback_entities_for_vendor(vendor)
                    ),
                )
            )
        http_err = build_http_domain_error(
            snap.status_code,
            operation="Entity discovery",
            target_url=safe_discovery_url,
            headers=snap.headers,
        )
        if http_err is None:
            return Result.ok(
                DiscoveredEntitiesResult(source=DiscoverySource.LIVE_METADATA, entities=())
            )
        return Result.fail(http_err)


class UnsupportedDiscoveryStrategy:
    """Explicit guardrail rejecting entity discovery on broker/file/webhook-only connectors."""

    async def discover(
        self,
        *,
        endpoint_url: str,
        vendor: str,
        headers: Mapping[str, str] | None,
        http_client: HttpClientPort,
        catalog: EntityDiscoveryCatalogPort,
    ) -> Result[DiscoveredEntitiesResult, DomainError]:
        _ = (endpoint_url, headers, http_client, catalog)
        return Result.fail(
            ValidationError(
                code="DISCOVERY_NOT_SUPPORTED",
                message=f"Entity discovery is not supported for vendor '{vendor}'.",
                remediation_hint=(
                    "Use topic inspection (/inspect/topics), path inspection (/inspect/paths), "
                    "or webhook event routes for this connector."
                ),
            )
        )


class EntityMetadataStrategyRegistry:
    """Immutable OCP registry mapping every DiscoveryStrategy to its handler."""

    def __init__(
        self,
        strategies: Mapping[DiscoveryStrategy, EntityMetadataStrategyPort] | None = None,
    ) -> None:
        if strategies is None:
            live = LiveHttpMetadataStrategy()
            default_map: dict[DiscoveryStrategy, EntityMetadataStrategyPort] = {
                DiscoveryStrategy.GENERIC_REST: live,
                DiscoveryStrategy.ODATA: live,
                DiscoveryStrategy.SOAP: live,
                DiscoveryStrategy.OPENAPI: live,
                DiscoveryStrategy.CURATED_CATALOG: CuratedCatalogMetadataStrategy(),
                DiscoveryStrategy.NONE: UnsupportedDiscoveryStrategy(),
            }
            self._strategies: Mapping[DiscoveryStrategy, EntityMetadataStrategyPort] = (
                MappingProxyType(default_map)
            )
        else:
            self._strategies = MappingProxyType(dict(strategies))

    def resolve(self, strategy: DiscoveryStrategy) -> EntityMetadataStrategyPort:
        return self._strategies.get(strategy, UnsupportedDiscoveryStrategy())


__all__ = [
    "CuratedCatalogMetadataStrategy",
    "EntityMetadataStrategyPort",
    "EntityMetadataStrategyRegistry",
    "LiveHttpMetadataStrategy",
    "UnsupportedDiscoveryStrategy",
]
