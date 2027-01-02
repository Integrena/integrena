"""Layer-1 pure unit tests for OnboardingCapabilityProfile, discovery strategies, and path guards."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import (
    ConnectionProtocol,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    DiscoverySource,
    DiscoveryStrategy,
    GenericRestDiscoveryConnector,
    ManifestDiscoveryCatalog,
    OnboardingCapabilityProfile,
    ResourceInspectionKind,
    default_capabilities_for_protocol,
    filter_keys_by_glob,
    validate_filename_glob,
    validate_inspection_directory,
)
from connections.domain import ConnectionAuthType
from connections.manifests import ConnectorCatalogItemDto
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result


class _CountingHttpClient:
    def __init__(self, status_code: int = 200, payload: object = None) -> None:
        self._status = status_code
        self._payload = payload if payload is not None else {"entities": []}
        self.call_count = 0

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
        _ = (method, headers, json_body, content, content_factory, params)
        self.call_count += 1
        return Result.ok(
            HttpResponseSnapshot(
                status_code=self._status,
                headers={"content-type": "application/json"},
                body_bytes=json.dumps(self._payload).encode("utf-8"),
                url=url,
                attempts=1,
            )
        )


def _curated_catalog() -> ManifestDiscoveryCatalog:
    schema = DiscoveredEntitySchema(
        name="IntervalReadings",
        canonical_entity_type="INTERVAL_READING",
        primary_key="reading_id",
        fields=(DiscoveredEntityField("reading_id", "string", False),),
    )
    return ManifestDiscoveryCatalog(
        connectors=(
            ConnectorCatalogItemDto(
                vendor="oracle_mdm",
                name="Oracle MDM",
                category="MDM",
                protocol=ConnectionProtocol.REST,
                description="Curated MDM",
                default_auth_type=ConnectionAuthType.OAUTH2_CC,
                capabilities=OnboardingCapabilityProfile(
                    discovery_strategy=DiscoveryStrategy.CURATED_CATALOG,
                    supports_webhook_ingress=True,
                ),
                fallback_entities=(schema,),
            ),
            ConnectorCatalogItemDto(
                vendor="sap_isu",
                name="SAP IS-U",
                category="ERP",
                protocol=ConnectionProtocol.REST,
                description="Live OData ERP",
                default_auth_type=ConnectionAuthType.OAUTH2_CC,
                capabilities=OnboardingCapabilityProfile(
                    discovery_strategy=DiscoveryStrategy.ODATA,
                    supports_webhook_ingress=True,
                ),
                fallback_entities=(schema,),
            ),
        ),
        canonical_entity_types=frozenset({"INTERVAL_READING"}),
    )


@pytest.mark.unit
def test_onboarding_capability_profile_derives_tabs_in_canonical_order() -> None:
    full = OnboardingCapabilityProfile(
        discovery_strategy=DiscoveryStrategy.ODATA,
        supports_webhook_ingress=True,
        supports_topic_inspection=True,
        supports_path_inspection=True,
    )
    assert full.supports_entity_discovery is True
    assert full.inspection_tabs == (
        ResourceInspectionKind.ENTITIES,
        ResourceInspectionKind.WEBHOOKS,
        ResourceInspectionKind.TOPICS,
        ResourceInspectionKind.PATHS,
    )


@pytest.mark.unit
def test_default_capabilities_for_protocol_maps_native_inspection_tabs() -> None:
    assert default_capabilities_for_protocol(ConnectionProtocol.KAFKA).inspection_tabs == (
        ResourceInspectionKind.TOPICS,
    )
    assert default_capabilities_for_protocol(ConnectionProtocol.SFTP).inspection_tabs == (
        ResourceInspectionKind.PATHS,
    )
    assert default_capabilities_for_protocol(ConnectionProtocol.WEBHOOK).inspection_tabs == (
        ResourceInspectionKind.WEBHOOKS,
    )
    rest_caps = default_capabilities_for_protocol(ConnectionProtocol.REST)
    assert rest_caps.discovery_strategy is DiscoveryStrategy.GENERIC_REST
    assert rest_caps.inspection_tabs == (
        ResourceInspectionKind.ENTITIES,
        ResourceInspectionKind.WEBHOOKS,
    )


@pytest.mark.unit
async def test_curated_catalog_strategy_skips_http_probe_entirely() -> None:
    client = _CountingHttpClient(status_code=503)
    connector = GenericRestDiscoveryConnector(client, catalog=_curated_catalog())
    res = await connector.discover_entities("https://mdm.utility.internal/api", vendor="oracle_mdm")
    assert res.is_ok
    result = res.unwrap()
    assert result.source is DiscoverySource.CURATED_CATALOG
    assert [e.name for e in result.entities] == ["IntervalReadings"]
    assert client.call_count == 0


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [401, 403, 500, 502, 503])
async def test_live_discovery_never_masks_outage_or_auth_failure_with_catalog(
    status_code: int,
) -> None:
    client = _CountingHttpClient(status_code=status_code)
    connector = GenericRestDiscoveryConnector(client, catalog=_curated_catalog())
    res = await connector.discover_entities("https://sap.utility.internal/odata", vendor="sap_isu")
    assert res.is_err
    assert client.call_count == 1


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [404, 405, 501])
async def test_live_discovery_falls_back_to_curated_catalog_on_unimplemented_endpoint(
    status_code: int,
) -> None:
    client = _CountingHttpClient(status_code=status_code)
    connector = GenericRestDiscoveryConnector(client, catalog=_curated_catalog())
    res = await connector.discover_entities("https://sap.utility.internal/odata", vendor="sap_isu")
    assert res.is_ok
    assert res.unwrap().source is DiscoverySource.CURATED_CATALOG


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_dir",
    ["../etc/passwd", "inbound/../../secret", "foo\\bar", "s3://evil/bucket", "a\x00b", "a/./b"],
)
def test_validate_inspection_directory_blocks_cwe22_traversal(bad_dir: str) -> None:
    res = validate_inspection_directory(bad_dir)
    assert res.is_err
    assert res.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_validate_inspection_directory_normalizes_safe_relative_paths() -> None:
    assert validate_inspection_directory("").unwrap() == ""
    assert validate_inspection_directory("/").unwrap() == ""
    assert validate_inspection_directory("/inbound/ami/").unwrap() == "inbound/ami"


@pytest.mark.unit
def test_validate_filename_glob_filters_safely() -> None:
    assert validate_filename_glob("*.xml").unwrap() == "*.xml"
    assert validate_filename_glob("../evil.xml").is_err
    assert validate_filename_glob("sub/*.xml").is_err
    matched = filter_keys_by_glob(
        ("inbound/a.xml", "inbound/b.csv", "inbound/c.xml"),
        filename_glob="*.xml",
    )
    assert matched == ("inbound/a.xml", "inbound/c.xml")
