"""URL validation and schema-parsing helpers for generic REST entity discovery."""

from __future__ import annotations

import re
from dataclasses import replace
from urllib.parse import urlsplit, urlunsplit

import structlog

from connections.manifests import (
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EntityDiscoveryCatalogPort,
)
from seedwork import DomainError, Result, ValidationError

logger = structlog.get_logger(__name__)

_CANONICAL_ENTITY_TOKEN_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")
ENTITY_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def normalize_base_endpoint_url(endpoint_url: str) -> Result[str, DomainError]:
    stripped = endpoint_url.strip()
    try:
        parsed = urlsplit(stripped)
        _ = parsed.port
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"Endpoint URL is malformed: {exc}",
                remediation_hint="Provide a valid HTTP or HTTPS endpoint URL.",
            )
        )
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message="Endpoint URL must be an absolute HTTP or HTTPS URL with a valid host.",
                remediation_hint="Provide a full HTTP or HTTPS endpoint URL.",
            )
        )
    if parsed.username is not None or parsed.password is not None:
        return Result.fail(
            ValidationError(
                code="EMBEDDED_URL_CREDENTIALS",
                message="Endpoint URL must not contain embedded userinfo credentials.",
                remediation_hint="Store credentials in secret_store instead of URL userinfo.",
            )
        )
    clean_path = parsed.path.rstrip("/")
    return Result.ok(urlunsplit((parsed.scheme.lower(), parsed.netloc, clean_path, "", "")))


def validate_entity_segment(entity_name: str) -> Result[str, DomainError]:
    clean_entity = entity_name.strip()
    if not clean_entity or ".." in clean_entity or not ENTITY_SEGMENT_RE.fullmatch(clean_entity):
        return Result.fail(
            ValidationError(
                code="INVALID_ENTITY_NAME",
                message=f"Entity name '{clean_entity}' is not a valid URL path segment.",
                remediation_hint=(
                    "Provide a single entity identifier matching "
                    "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$ without '..'."
                ),
            )
        )
    return Result.ok(clean_entity)


def sanitize_fallback_schemas(
    schemas: tuple[DiscoveredEntitySchema, ...],
) -> tuple[DiscoveredEntitySchema, ...]:
    sanitized: list[DiscoveredEntitySchema] = []
    for schema in schemas:
        raw_type = schema.canonical_entity_type
        if raw_type is not None and not _CANONICAL_ENTITY_TOKEN_RE.fullmatch(raw_type):
            logger.error(
                "discovery_catalog_fallback_malformed_canonical_type",
                entity_name=schema.name,
                returned_type=raw_type,
            )
            sanitized.append(replace(schema, canonical_entity_type=None))
        else:
            sanitized.append(schema)
    return tuple(sanitized)


def _normalize_with_catalog(
    raw: object,
    *,
    entity_name: str,
    catalog: EntityDiscoveryCatalogPort,
) -> str | None:
    if not isinstance(raw, str):
        return None
    normalized = catalog.normalize_canonical_entity_type(raw)
    if normalized is None:
        return None
    if not _CANONICAL_ENTITY_TOKEN_RE.fullmatch(normalized):
        logger.error(
            "discovery_catalog_returned_malformed_canonical_type",
            entity_name=entity_name,
            returned_type=normalized,
        )
        return None
    return normalized


def parse_discovered_entities(
    raw_payload: object,
    *,
    vendor: str,
    catalog: EntityDiscoveryCatalogPort,
) -> tuple[DiscoveredEntitySchema, ...] | None:
    if not isinstance(raw_payload, dict):
        return None
    raw_entities = raw_payload.get("entities")
    if not isinstance(raw_entities, list):
        return None
    parsed: list[DiscoveredEntitySchema] = []
    for item in raw_entities:
        if not isinstance(item, dict):
            continue
        name_val = item.get("name")
        if not isinstance(name_val, str) or not name_val.strip():
            continue
        clean_name = name_val.strip()
        if ".." in clean_name or not ENTITY_SEGMENT_RE.fullmatch(clean_name):
            logger.error("discovery_dropped_invalid_entity_name", entity_name=clean_name)
            continue
        pk_val = item.get("primary_key")
        desc_val = item.get("description")
        raw_fields = item.get("fields")
        fields_list: list[DiscoveredEntityField] = []
        if isinstance(raw_fields, list):
            for field_item in raw_fields:
                if not isinstance(field_item, dict):
                    continue
                f_name = field_item.get("name")
                f_type = field_item.get("field_type") or field_item.get("type")
                f_nullable = field_item.get("nullable")
                if isinstance(f_name, str) and f_name.strip():
                    fields_list.append(
                        DiscoveredEntityField(
                            name=f_name.strip(),
                            field_type=f_type.strip()
                            if isinstance(f_type, str) and f_type.strip()
                            else "string",
                            nullable=bool(f_nullable) if isinstance(f_nullable, bool) else True,
                        )
                    )
        resolved_canonical = _normalize_with_catalog(
            item.get("canonical_entity_type"),
            entity_name=clean_name,
            catalog=catalog,
        )
        if resolved_canonical is None:
            overlay_candidate = catalog.resolve_source_entity_mapping(vendor, clean_name)
            if overlay_candidate is not None:
                clean_overlay = overlay_candidate.strip().upper()
                if _CANONICAL_ENTITY_TOKEN_RE.fullmatch(clean_overlay):
                    resolved_canonical = clean_overlay
                else:
                    logger.error(
                        "discovery_catalog_overlay_malformed_canonical_type",
                        entity_name=clean_name,
                        returned_type=overlay_candidate,
                    )
        parsed.append(
            DiscoveredEntitySchema(
                name=clean_name,
                canonical_entity_type=resolved_canonical,
                primary_key=pk_val.strip() if isinstance(pk_val, str) and pk_val.strip() else "id",
                description=desc_val.strip() if isinstance(desc_val, str) else "",
                fields=tuple(fields_list),
            )
        )
    return tuple(parsed)
