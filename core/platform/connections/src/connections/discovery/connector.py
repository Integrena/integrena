"""HTTP-backed generic REST discovery & batch extraction adapter."""

from __future__ import annotations

import json
from collections.abc import Mapping
from urllib.parse import quote

import structlog

from connections.discovery.parsing import (
    normalize_base_endpoint_url,
    parse_discovered_entities,
    sanitize_fallback_schemas,
    validate_entity_segment,
)
from connections.discovery.ports import EntityBatchPage
from connections.manifests import (
    DiscoveredEntitySchema,
    EmptyDiscoveryCatalog,
    EntityDiscoveryCatalogPort,
)
from http_client import (
    HttpClientPort,
    InvalidResponsePayloadError,
    build_http_domain_error,
)
from security import sanitize_url_for_logging
from seedwork import DomainError, JsonDict, Result, TransientError

logger = structlog.get_logger(__name__)


class GenericRestDiscoveryConnector:
    """HTTP-backed discovery & master-data extraction connector implementing ``EntityDiscoveryPort``."""

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        catalog: EntityDiscoveryCatalogPort | None = None,
    ) -> None:
        self._http = http_client
        self._catalog: EntityDiscoveryCatalogPort = (
            catalog if catalog is not None else EmptyDiscoveryCatalog()
        )

    async def test_connection(
        self,
        endpoint_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Result[str, DomainError]:
        base_res = normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        probe_candidates = (f"{base}/health", base)
        seen: set[str] = set()
        last_error: DomainError | None = None
        for url in probe_candidates:
            if url in seen:
                continue
            seen.add(url)
            res = await self._http.request("GET", url, headers=headers)
            if res.is_err:
                return Result.fail(res.unwrap_err())
            snap = res.unwrap()
            safe_url = sanitize_url_for_logging(url)
            http_err = build_http_domain_error(
                snap.status_code,
                operation="Connection probe",
                target_url=safe_url,
                headers=snap.headers,
            )
            if http_err is None:
                return Result.ok(f"HTTP {snap.status_code} OK ({safe_url})")
            if snap.status_code not in (404, 405):
                return Result.fail(http_err)
            last_error = http_err
        if last_error is not None:
            return Result.fail(last_error)
        return Result.fail(
            TransientError(
                code="CONNECTION_PROBE_FAILED",
                message=f"Unable to probe endpoint '{sanitize_url_for_logging(endpoint_url)}'.",
                remediation_hint="Verify endpoint URL and network connectivity.",
            )
        )

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: Mapping[str, str] | None = None,
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        base_res = normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        discovery_url = f"{base}/discovery/entities"
        safe_discovery_url = sanitize_url_for_logging(discovery_url)
        res = await self._http.request("GET", discovery_url, headers=headers)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        if 200 <= snap.status_code < 300:
            try:
                decoded = json.loads(snap.text)
            except ValueError:
                decoded = None
            parsed = parse_discovered_entities(decoded, vendor=vendor, catalog=self._catalog)
            if parsed is not None:
                return Result.ok(parsed)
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
                sanitize_fallback_schemas(self._catalog.fallback_entities_for_vendor(vendor))
            )
        http_err = build_http_domain_error(
            snap.status_code,
            operation="Entity discovery",
            target_url=safe_discovery_url,
            headers=snap.headers,
        )
        if http_err is None:
            return Result.ok(())
        return Result.fail(http_err)

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        base_res = normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        entity_res = validate_entity_segment(entity_name)
        if entity_res.is_err:
            return Result.fail(entity_res.unwrap_err())
        clean_entity = entity_res.unwrap()
        url = f"{base}/discovery/entities/{quote(clean_entity, safe='')}"
        safe_url = sanitize_url_for_logging(url)
        clean_cursor = cursor.strip() if cursor and cursor.strip() else None
        params: dict[str, str] | None = {"cursor": clean_cursor} if clean_cursor else None
        res = await self._http.request("GET", url, headers=headers, params=params)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        http_err = build_http_domain_error(
            snap.status_code,
            operation=f"Fetching entity '{clean_entity}'",
            target_url=safe_url,
            headers=snap.headers,
        )
        if http_err is not None:
            return Result.fail(http_err)
        try:
            decoded = json.loads(snap.text)
        except ValueError as exc:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_INVALID_JSON",
                    message=f"Entity '{clean_entity}' response was not valid JSON: {exc}",
                    remediation_hint="Ensure the external endpoint returns a JSON object with a 'records' array.",
                    target_url=safe_url,
                )
            )
        if not isinstance(decoded, dict):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_INVALID_PAYLOAD",
                    message=f"Entity '{clean_entity}' response must be a JSON object.",
                    remediation_hint="Return {'records': [...], 'next_cursor': '...'} from the endpoint.",
                    target_url=safe_url,
                )
            )
        raw_records = decoded.get("records")
        if not isinstance(raw_records, list):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_MISSING_RECORDS",
                    message=f"Entity '{clean_entity}' response is missing a 'records' list.",
                    remediation_hint="Return a JSON list under the 'records' field.",
                    target_url=safe_url,
                )
            )
        records: list[JsonDict] = []
        dropped_non_dict = 0
        for rec in raw_records:
            if isinstance(rec, dict):
                records.append(rec)
            else:
                dropped_non_dict += 1
        if dropped_non_dict > 0:
            logger.error(
                "discovery_entity_batch_dropped_non_object_records",
                entity_name=clean_entity,
                dropped_count=dropped_non_dict,
                total_received=len(raw_records),
                target_url=safe_url,
            )
        next_cursor_raw = decoded.get("next_cursor")
        next_cursor = (
            next_cursor_raw.strip()
            if isinstance(next_cursor_raw, str) and next_cursor_raw.strip()
            else None
        )
        has_more_raw = decoded.get("has_more")
        can_advance = next_cursor is not None and next_cursor != clean_cursor
        has_more = (
            (has_more_raw and can_advance)
            if isinstance(has_more_raw, bool)
            else (can_advance and len(records) > 0)
        )
        return Result.ok(
            EntityBatchPage(
                entity_name=clean_entity,
                records=tuple(records),
                next_cursor=next_cursor,
                has_more=has_more,
            )
        )
