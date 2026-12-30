"""Industry-agnostic unit tests for platform/connections REST schema discovery & security."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    DiscoverySource,
    EmptyDiscoveryCatalog,
    GenericRestDiscoveryConnector,
    OnboardingCapabilityProfile,
    ResolvedConnectionAuth,
    SyncMode,
    default_capabilities_for_protocol,
)
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result, ValidationError


class _StubHttpClient:
    def __init__(self, responses: dict[str, Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, str, Mapping[str, str] | None]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (headers, json_body, content, content_factory)
        self.calls.append((method, url, params))
        res = self._responses.get(url)
        if res is None:
            return Result.ok(
                HttpResponseSnapshot(
                    status_code=404,
                    headers={},
                    body_bytes=b"not found",
                    url=url,
                    attempts=1,
                )
            )
        return res


class _CustomCatalog:
    def __init__(self, *, return_malformed: bool = False) -> None:
        self._return_malformed = return_malformed

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        if self._return_malformed:
            return "invalid-lower-token!"
        cleaned = raw_type.strip().upper()
        return cleaned if cleaned in ("WIDGET_ASSET", "BILLING_ACCOUNT") else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        if vendor.strip().lower() == "acme_erp":
            return (
                DiscoveredEntitySchema(
                    name="Widgets",
                    canonical_entity_type="WIDGET_ASSET",
                    primary_key="widget_id",
                    fields=(DiscoveredEntityField("widget_id", "string", False),),
                ),
            )
        return ()

    def resolve_source_entity_mapping(self, vendor: str, source_entity_name: str) -> str | None:
        _ = (vendor, source_entity_name)
        return None

    def resolve_capabilities_for_vendor(
        self, vendor: str, *, protocol: ConnectionProtocol = ConnectionProtocol.REST
    ) -> OnboardingCapabilityProfile:
        _ = vendor
        return default_capabilities_for_protocol(protocol)


def _json_snap(url: str, payload: object, status_code: int = 200) -> HttpResponseSnapshot:
    return HttpResponseSnapshot(
        status_code=status_code,
        headers={"content-type": "application/json"},
        body_bytes=json.dumps(payload).encode("utf-8"),
        url=url,
        attempts=1,
    )


@pytest.mark.unit
async def test_discover_entities_fails_closed_with_empty_default_catalog() -> None:
    url = "http://localhost:9100/api/discovery/entities"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entities": [
                            {
                                "name": "Widgets",
                                "canonical_entity_type": "WIDGET_ASSET",
                                "primary_key": "widget_id",
                            }
                        ]
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.discover_entities("http://localhost:9100/api", vendor="acme_erp")
    assert res.is_ok
    result = res.unwrap()
    assert result.source is DiscoverySource.LIVE_METADATA
    items = result.entities
    assert len(items) == 1
    assert items[0].canonical_entity_type is None
    assert items[0].to_schema_json()["primary_key"] == "widget_id"

    empty_catalog = EmptyDiscoveryCatalog()
    assert empty_catalog.normalize_canonical_entity_type("WIDGET_ASSET") is None
    assert empty_catalog.fallback_entities_for_vendor("acme_erp") == ()


@pytest.mark.unit
async def test_discover_entities_uses_injected_catalog_normalization() -> None:
    url = "http://localhost:9100/api/discovery/entities"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entities": [
                            {
                                "name": "Widgets",
                                "canonical_entity_type": "widget_asset",
                                "primary_key": "widget_id",
                                "fields": [
                                    {"name": "widget_id", "type": "string", "nullable": False}
                                ],
                            }
                        ]
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client, catalog=_CustomCatalog())
    res = await connector.discover_entities("http://localhost:9100/api", vendor="acme_erp")
    assert res.is_ok
    assert res.unwrap().entities[0].canonical_entity_type == "WIDGET_ASSET"


@pytest.mark.unit
async def test_discover_entities_drops_malformed_catalog_canonical_token() -> None:
    url = "http://localhost:9100/api/discovery/entities"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entities": [
                            {
                                "name": "Widgets",
                                "canonical_entity_type": "WIDGET_ASSET",
                                "primary_key": "widget_id",
                            }
                        ]
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client, catalog=_CustomCatalog(return_malformed=True))
    res = await connector.discover_entities("http://localhost:9100/api", vendor="acme_erp")
    assert res.is_ok
    assert res.unwrap().entities[0].canonical_entity_type is None


@pytest.mark.unit
async def test_discover_entities_uses_catalog_vendor_fallback_on_404() -> None:
    client = _StubHttpClient({})
    connector = GenericRestDiscoveryConnector(client, catalog=_CustomCatalog())
    res = await connector.discover_entities("https://acme.example.com/soap", vendor="acme_erp")
    assert res.is_ok
    assert res.unwrap().source is DiscoverySource.CURATED_CATALOG
    assert [item.name for item in res.unwrap().entities] == ["Widgets"]


@pytest.mark.unit
def test_resolved_connection_auth_redacts_headers_from_repr() -> None:
    auth = ResolvedConnectionAuth(
        headers={"Authorization": "Bearer super-secret-token-value"},
        access_token="super-secret-token-value",
    )
    rendered = repr(auth)
    assert "super-secret-token-value" not in rendered
    assert "Authorization" not in rendered


@pytest.mark.unit
def test_connection_entity_config_rejects_uri_traversal_source_name() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="../../admin/keys",
        canonical_entity_type="WIDGET_ASSET",
        sync_mode=SyncMode.MANUAL,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == "INVALID_SOURCE_ENTITY_NAME"


@pytest.mark.unit
async def test_discover_entities_strips_query_fragment_from_endpoint_url() -> None:
    expected_url = "https://erp.example.com/api/discovery/entities"
    client = _StubHttpClient(
        {
            expected_url: Result.ok(
                _json_snap(
                    expected_url,
                    {"entities": [{"name": "Widgets", "primary_key": "widget_id"}]},
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.discover_entities(
        "https://erp.example.com/api/?debug=true#frag",
        vendor="acme_erp",
    )
    assert res.is_ok
    assert client.calls[0][1] == expected_url


@pytest.mark.unit
async def test_discover_entities_sanitizes_malformed_fallback_schema_token() -> None:
    class _BadFallbackCatalog(_CustomCatalog):
        def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
            _ = raw_type
            return None

        def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
            _ = vendor
            return (
                DiscoveredEntitySchema(
                    name="Widgets",
                    canonical_entity_type="bad-lowercase!",
                    primary_key="id",
                ),
            )

    connector = GenericRestDiscoveryConnector(_StubHttpClient({}), catalog=_BadFallbackCatalog())
    res = await connector.discover_entities("https://acme.example.com/api", vendor="acme")
    assert res.is_ok
    assert res.unwrap().entities[0].canonical_entity_type is None


@pytest.mark.unit
async def test_discover_entities_fails_on_http_auth_rejection() -> None:
    url = "https://erp.example.com/api/discovery/entities"
    auth_client = _StubHttpClient(
        {
            url: Result.ok(
                HttpResponseSnapshot(
                    status_code=403,
                    headers={},
                    body_bytes=b"forbidden",
                    url=url,
                    attempts=1,
                )
            )
        }
    )
    auth_res = await GenericRestDiscoveryConnector(auth_client).discover_entities(
        "https://erp.example.com/api",
        vendor="acme",
    )
    assert auth_res.is_err
    assert auth_res.unwrap_err().code == "HTTP_403"


@pytest.mark.unit
async def test_discover_entities_fails_on_invalid_json_payload() -> None:
    url = "https://erp.example.com/api/discovery/entities"
    bad_json_client = _StubHttpClient(
        {
            url: Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b"{not-json",
                    url=url,
                    attempts=1,
                )
            )
        }
    )
    bad_json_res = await GenericRestDiscoveryConnector(bad_json_client).discover_entities(
        "https://erp.example.com/api",
        vendor="acme",
    )
    assert bad_json_res.is_err
    assert bad_json_res.unwrap_err().code == "DISCOVERY_INVALID_PAYLOAD"


@pytest.mark.unit
async def test_discover_entities_drops_traversal_entity_names() -> None:
    url = "https://erp.example.com/api/discovery/entities"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entities": [
                            {"name": "../../admin/secrets", "primary_key": "id"},
                            {"name": "Widgets", "primary_key": "widget_id"},
                        ]
                    },
                )
            )
        }
    )
    res = await GenericRestDiscoveryConnector(client).discover_entities(
        "https://erp.example.com/api",
        vendor="acme",
    )
    assert res.is_ok
    assert [e.name for e in res.unwrap().entities] == ["Widgets"]
