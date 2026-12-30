"""Use case for capability-driven entity discovery on an external connection."""

from __future__ import annotations

from types import MappingProxyType

from api.application.connections._shared import (
    run_with_oauth2_retry,
    store_unavailable,
    translate_outbound_error,
)
from api.application.connections.responses import (
    DiscoveredEntitySelectionDto,
    DiscoverEntitiesOutcomeDto,
)
from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    DiscoveryStrategy,
    EntityDiscoveryCatalogPort,
    EntityDiscoveryPort,
    default_capabilities_for_protocol,
    resolve_connection_auth,
)
from http_client import OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError

_UNSUPPORTED_REMEDIATION_HINTS: MappingProxyType[ConnectionProtocol, str] = MappingProxyType(
    {
        ConnectionProtocol.KAFKA: (
            "Use POST /api/v1/connections/{connection_id}/inspect/topics to browse Kafka topics."
        ),
        ConnectionProtocol.SFTP: (
            "Use POST /api/v1/connections/{connection_id}/inspect/paths to inspect drop-zone files."
        ),
        ConnectionProtocol.WEBHOOK: (
            "Use webhook endpoints and GET /api/v1/webhook-endpoints/{id}/recent-samples "
            "to inspect push events."
        ),
    }
)
_DEFAULT_UNSUPPORTED_REMEDIATION_HINT = (
    "Configure native topic, path, or webhook inspection for this connection instead."
)


def _unsupported_remediation_hint(protocol: ConnectionProtocol) -> str:
    return _UNSUPPORTED_REMEDIATION_HINTS.get(protocol, _DEFAULT_UNSUPPORTED_REMEDIATION_HINT)


class DiscoverConnectionEntitiesUseCase:
    """Discover syncable entities using manifest capabilities (live probe or curated catalog)."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        discovery_connector: EntityDiscoveryPort | None,
        discovery_catalog: EntityDiscoveryCatalogPort | None = None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._repo = connection_repo
        self._discovery = discovery_connector
        self._catalog = discovery_catalog
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def execute(self, connection_id: str) -> Result[DiscoverEntitiesOutcomeDto, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        capabilities = (
            self._catalog.resolve_capabilities_for_vendor(conn.vendor, protocol=conn.protocol)
            if self._catalog is not None
            else default_capabilities_for_protocol(conn.protocol)
        )
        strategy = capabilities.discovery_strategy
        if strategy is DiscoveryStrategy.NONE:
            return Result.fail(
                ValidationError(
                    code="DISCOVERY_NOT_SUPPORTED",
                    message=(
                        f"Entity discovery is not supported for '{conn.protocol.value}' connections."
                    ),
                    remediation_hint=_unsupported_remediation_hint(conn.protocol),
                )
            )
        if self._discovery is None:
            return Result.fail(
                TransientError(
                    code="DISCOVERY_CONNECTOR_UNAVAILABLE",
                    message="Entity discovery HTTP client is not configured on this runtime.",
                    remediation_hint="Wire EntityDiscoveryPort on ApiRuntime.",
                )
            )

        discovery = self._discovery
        if strategy is DiscoveryStrategy.CURATED_CATALOG:
            disc_res = await discovery.discover_entities(
                conn.endpoint_url,
                vendor=conn.vendor,
                strategy=DiscoveryStrategy.CURATED_CATALOG,
            )
        else:
            auth_res = await resolve_connection_auth(
                connection_id=conn.id,
                auth_type=conn.auth_type,
                secret_ref=conn.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
            )
            if auth_res.is_err:
                return Result.fail(translate_outbound_error(auth_res.unwrap_err()))
            resolved_auth = auth_res.unwrap()
            disc_res = await run_with_oauth2_retry(
                resolved_auth=resolved_auth,
                oauth2_tokens=self._oauth2_tokens,
                operation=lambda h: discovery.discover_entities(
                    conn.endpoint_url,
                    vendor=conn.vendor,
                    headers=h,
                    strategy=strategy,
                ),
            )

        if disc_res.is_err:
            return Result.fail(translate_outbound_error(disc_res.unwrap_err()))

        discovered = disc_res.unwrap()
        existing = await self._repo.list_entities(conn.id)
        selected_names = {e.source_entity_name.lower() for e in existing}
        return Result.ok(
            DiscoverEntitiesOutcomeDto(
                discovery_source=discovered.source,
                items=tuple(
                    DiscoveredEntitySelectionDto(
                        schema=schema,
                        already_selected=schema.name.lower() in selected_names,
                    )
                    for schema in discovered.entities
                ),
            )
        )
