"""Focused helpers for PlatformEntityCatalogService: descriptors, filters, IDOR, and PII audit."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from enum import StrEnum

from audit import PlatformAuditAction, append_operator_audit
from connections import ConnectionRepositoryPort
from http_api.audit_helpers import require_aware_now
from http_api.entity_ports import EntityColumnDescriptorDto, EntityDescriptorDto
from http_api.ports import AuthenticatedOperator, PlatformOpsStorePort
from runtime.entity_specs import EntityTableSpec, PiiVisibilityMode
from seedwork import (
    AuthorizationError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

DATA_RESOURCE_PREFIX = "data:"
PII_LIST_RESOURCE_ID = "*list"


class PiiAccessMode(StrEnum):
    """Audited PII access mode for entity explorer queries."""

    LIST = "list"
    DETAIL = "detail"


def to_entity_descriptor(spec: EntityTableSpec) -> EntityDescriptorDto:
    """Project a declarative EntityTableSpec into its Layer-1 API EntityDescriptorDto."""
    return EntityDescriptorDto(
        entity_key=spec.entity_key,
        label=spec.label,
        canonical_entity_type=spec.canonical_entity_type,
        primary_key=spec.primary_key,
        storage_tier=spec.storage_tier.value,
        pii_protected=spec.pii_protected,
        columns=tuple(
            EntityColumnDescriptorDto(
                key=col.key,
                label=col.label,
                data_type=col.data_type.value,
                primary=col.primary,
                pii=col.pii,
                filterable=col.filterable,
                sortable=col.sortable,
                hidden_by_default=col.hidden_by_default,
            )
            for col in spec.columns
        ),
    )


def validate_extra_filters(
    spec: EntityTableSpec,
    extra_filters: Mapping[str, str],
) -> DomainError | None:
    """Validate declared enum constraints on inbound query-parameter extra filters."""
    for filter_spec in spec.extra_filters:
        if not filter_spec.allowed_values:
            continue
        raw = extra_filters.get(filter_spec.param_name)
        if raw is None or not raw.strip():
            continue
        candidate = raw.strip()
        if candidate not in filter_spec.allowed_values:
            code = filter_spec.error_code or f"INVALID_{filter_spec.param_name.upper()}"
            return ValidationError(
                code=code,
                message=f"Unsupported {filter_spec.param_name} filter value '{raw}'.",
                remediation_hint=f"Pass a valid {filter_spec.param_name} enum value.",
            )
    return None


async def resolve_connection_entity_target(
    *,
    connections: ConnectionRepositoryPort | None,
    by_canonical: Mapping[str, EntityTableSpec],
    connection_id: str,
    entity_id: str,
) -> Result[tuple[str, EntityTableSpec], DomainError]:
    """Validate (connection_id, entity_id) ownership and resolve its EntityTableSpec."""
    if connections is None:
        return Result.fail(
            TransientError(
                code="CONNECTIONS_STORE_UNAVAILABLE",
                message="Connections persistence store is not configured on this API runtime.",
                remediation_hint="Wire ConnectionRepositoryPort before serving requests.",
            )
        )
    conn = await connections.get_by_id(connection_id)
    if conn is None:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_NOT_FOUND",
                message=f"Connection '{connection_id}' was not found.",
                remediation_hint="Verify connection_id.",
            )
        )
    entity = await connections.get_entity_by_id(entity_id)
    if entity is None or entity.connection_id != conn.id:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=f"Entity '{entity_id}' was not found on connection '{connection_id}'.",
                remediation_hint="Verify connection_id and entity_id.",
            )
        )
    spec = by_canonical.get(entity.canonical_entity_type.strip().upper())
    if spec is None:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_ENTITY",
                message=(
                    f"Canonical entity type '{entity.canonical_entity_type}' is not "
                    "supported for record inspection."
                ),
                remediation_hint="Use /api/v1/data/entities to inspect supported canonical types.",
            )
        )
    return Result.ok((conn.id, spec))


def preflight_pii_audit(
    *,
    spec: EntityTableSpec,
    visibility_mode: PiiVisibilityMode,
    operator: AuthenticatedOperator | None,
    audit_store: PlatformOpsStorePort | None,
    clock: Callable[[], datetime],
    access_mode: PiiAccessMode,
) -> Result[datetime | None, DomainError]:
    """Fail closed BEFORE querying storage whenever unmasked PII cannot be audited."""
    if not (spec.pii_protected and visibility_mode is PiiVisibilityMode.UNMASKED):
        return Result.ok(None)
    if operator is None:
        return Result.fail(
            AuthorizationError(
                code="PII_AUDIT_OPERATOR_REQUIRED",
                message="Authenticated operator context is required for unmasked PII access.",
                remediation_hint="Pass AuthenticatedOperator when requesting UNMASKED PII.",
            )
        )
    if audit_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message=(
                    f"Audit log store is unavailable; refusing unaudited PII {access_mode.value} access."
                ),
                remediation_hint=(
                    "Wire PlatformOpsStorePort on app.state.api_host before executing "
                    "audited actions."
                ),
            )
        )
    now_res = require_aware_now(clock)
    if now_res.is_err:
        return Result.fail(now_res.unwrap_err())
    return Result.ok(now_res.unwrap())


async def record_pii_view_audit(
    *,
    audit_store: PlatformOpsStorePort | None,
    operator: AuthenticatedOperator,
    spec: EntityTableSpec,
    access_mode: PiiAccessMode,
    resource_id: str,
    reason: str,
    metadata: Mapping[str, str],
    now: datetime,
) -> DomainError | None:
    """Append an immutable PlatformAuditAction.PII_RECORD_VIEW audit record."""
    audit_res = await append_operator_audit(
        audit_store,
        operator=operator,
        action=PlatformAuditAction.PII_RECORD_VIEW,
        resource_type=f"{DATA_RESOURCE_PREFIX}{spec.entity_key}",
        resource_id=resource_id,
        reason=reason,
        metadata=metadata,
        now=now,
        failure_event="data_explorer_pii_audit_append_failed",
        unavailable_message=(
            f"Audit log store is unavailable; refusing unaudited PII {access_mode.value} access."
        ),
    )
    return audit_res.unwrap_err() if audit_res.is_err else None


def build_list_audit_metadata(
    *,
    entity_key: str,
    safe_limit: int,
    safe_offset: int,
    row_count: int,
    connection_id: str | None,
) -> dict[str, str]:
    """Build structured audit metadata for an unmasked PII entity list page."""
    meta: dict[str, str] = {
        "entity_key": entity_key,
        "access_mode": PiiAccessMode.LIST.value,
        "limit": str(safe_limit),
        "offset": str(safe_offset),
        "row_count": str(row_count),
    }
    if connection_id and connection_id.strip():
        meta["connection_id"] = connection_id.strip()
    return meta


def build_detail_audit_metadata(
    *,
    entity_key: str,
    expected_connection_id: str | None,
) -> dict[str, str]:
    """Build structured audit metadata for an unmasked PII single-record detail view."""
    meta: dict[str, str] = {"entity_key": entity_key, "access_mode": PiiAccessMode.DETAIL.value}
    if expected_connection_id is not None:
        meta["connection_id"] = expected_connection_id
    return meta


def validate_entity_specs(
    specs: tuple[EntityTableSpec, ...],
) -> tuple[dict[str, EntityTableSpec], dict[str, EntityTableSpec]]:
    """Index EntityTableSpecs by entity_key and connection-scoped canonical_entity_type."""
    by_key: dict[str, EntityTableSpec] = {}
    by_canonical: dict[str, EntityTableSpec] = {}
    for spec in specs:
        norm_key = spec.entity_key.strip().lower()
        if norm_key in by_key:
            raise ValueError(f"Duplicate EntityTableSpec entity_key '{spec.entity_key}'.")
        by_key[norm_key] = spec
        if spec.connection_scoped:
            norm_canonical = spec.canonical_entity_type.strip().upper()
            if norm_canonical in by_canonical:
                raise ValueError(
                    f"Duplicate EntityTableSpec canonical_entity_type '{spec.canonical_entity_type}'."
                )
            by_canonical[norm_canonical] = spec
    return by_key, by_canonical


__all__ = [
    "DATA_RESOURCE_PREFIX",
    "PII_LIST_RESOURCE_ID",
    "PiiAccessMode",
    "build_detail_audit_metadata",
    "build_list_audit_metadata",
    "preflight_pii_audit",
    "record_pii_view_audit",
    "resolve_connection_entity_target",
    "to_entity_descriptor",
    "validate_entity_specs",
    "validate_extra_filters",
]
